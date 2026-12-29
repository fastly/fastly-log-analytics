// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["ttl", "resp_header_content_encoding"]),
}));
import { queryAssetsAggregates } from "./assets";
import { parquetMetadata } from "hyparquet";
import { parquetWriteBuffer } from "hyparquet-writer";
import { ASSETS_RESIDUAL, ASSETS_STATUS_RESIDUAL } from "./assets-residual";
import { fixtureSourceMarker } from "./dashboard/parquet-fixture";
import { ASSETS_SUMMARY_SPEC, assetsAggregatesFromRollup, assetsFromRollup, assetsRollupEligible } from "./assets-rollup";
import { wholeReadLimits } from "./dashboard/parquet-projection";
import { effectiveProjectedColumnCount, WIDE_PROJECTION_MIN_COLUMNS } from "./dashboard/projected-read";
import { readSummaryProjection } from "./dashboard/summary-projection";
import { DuckDBAnalyticalEngine as ParquetEngine } from "./dashboard/duckdb";
import type { ManifestFile } from "./dashboard/manifest";
import { MissingCloudFileError } from "./dashboard/file-errors";
import { decodeRollup, mergeRollups, type Rollup, type RollupResult, type RollupTelemetry } from "./dashboard/rollup-query";
import { FIXTURE_START, fixturePage, loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { fixtureSource } from "./dashboard/test-fixtures";
import { addFixtureCapture, editSummaryRows, withAssetRecipe, withSummaryLayout } from "./dashboard/summary-layout-fixture";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const FIXTURES = {
  origin: loadSummaryFixtures("origin-summaries"),
  dashboard: loadSummaryFixtures("../dashboard/__fixtures__/summaries"),
};
type Fixture = keyof typeof FIXTURES;
const captured = ["ttl", "resp_header_content_encoding"];

beforeAll(async () => {
  const { files, buffers } = FIXTURES.origin;
  const summaries = [...files("window"), ...files("hour").filter(f => f.key.includes("-c4-")), ...files("day")];
  await addFixtureCapture(buffers, files("raw"), summaries, captured);
  for (const fixture of Object.values(FIXTURES)) {
    for (const entry of fixture.fixtures) {
      if (entry.kind === "raw") continue;
      fixture.buffers[entry.key] = await withSummaryLayout(await editSummaryRows(fixture.buffers[entry.key], withAssetRecipe));
      entry.size = fixture.buffers[entry.key].byteLength;
    }
  }
}, 60_000);

async function rollupOf(fixture: Fixture, list: ManifestFile[], stepMs = 300_000): Promise<RollupResult> {
  const parts = await Promise.all(list.map((f) => decodeRollup(FIXTURES[fixture].buffers[f.key], stepMs)));
  return { rollup: mergeRollups(parts.map((p) => p!)), dataFromMs: T0, dataThroughMs: T1 };
}

const body = (extra: Record<string, unknown> = {}) => ({
  start_time: new Date(T0).toISOString(),
  end_time: new Date(T1).toISOString(),
  sections: ["summary"],
  ...extra,
});

const canonical = (out: Record<string, unknown>) => Object.fromEntries(Object.entries(out).map(([key, value]) =>
  [key, Array.isArray(value) ? [...value].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))) : value]));

describe("assets rollup vs raw DuckDB over the same rows", () => {
  const engines = {} as Record<Fixture, ParquetEngine>;
  const leases = {} as Record<Fixture, ReturnType<ParquetEngine["lease"]>>;

  beforeAll(async () => {
    for (const fixture of Object.keys(FIXTURES) as Fixture[]) {
      engines[fixture] = new ParquetEngine();
      const lease = engines[fixture].lease([]);
      leases[fixture] = lease;
      for (const file of FIXTURES[fixture].files("raw")) {
        await lease.ingestFile(file.key, `${fixture}-${file.key}.parquet`, FIXTURES[fixture].buffers[file.key],
          undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
    }
  }, 60_000);

  afterAll(async () => {
    for (const lease of Object.values(leases)) lease.release();
    for (const engine of Object.values(engines)) await engine.reset();
  });

  const raw = (fixture: Fixture, filters?: unknown) => queryAssetsAggregates({
    start_time: body().start_time,
    end_time: body().end_time,
    sections: ["summary"],
    filters: filters as never,
    engine: leases[fixture].readContext(),
  });

  const bundles = (fixture: Fixture) => {
    const { files } = FIXTURES[fixture];
    const hours = files("hour").filter((f) => f.key.includes("-c4-"));
    expect(hours).toHaveLength(2);
    return [[files("window"), 300_000], [hours, 300_000], [files("day"), HOUR]] as const;
  };

  it("matches the raw totals and breakdowns exactly from windows, hour and day bundles", async () => {
    for (const fixture of Object.keys(FIXTURES) as Fixture[]) {
      const want = await raw(fixture);
      expect(want.summary?.total_requests).toBeGreaterThan(1000);
      expect(Object.keys(want).sort()).toEqual(
        ["asset_type_breakdown", "cache_performance", "compression_performance", "missing_fields", "summary"]);
      for (const [list, step] of bundles(fixture)) {
        const { rollup, ...got } = assetsAggregatesFromRollup(await rollupOf(fixture, [...list], step), body())!;
        expect(canonical(got), `${fixture} ${list[0].key}`).toEqual(canonical(want));
        expect(rollup).toEqual({
          data_from: new Date(T0).toISOString(), data_through: new Date(T1).toISOString(), approximate: [], lower_bound: [],
        });
      }
    }
  });

  it("applies an exact cache filter to the keys like the raw scan's filter on cache", async () => {
    for (const filters of [
      { cache: { mode: "include", values: ["MISS", "HIT-STALE", "OTHER"] } },
      { cache: { mode: "exclude", values: ["HIT", "PASS", "OTHER"] } },
      { cache: { mode: "include", values: ["hit"] } },
      { cache: { mode: "exclude", values: ["MISS"] }, pop: { mode: "include", values: [] } },
    ]) {
      const want = await raw("origin", filters);
      for (const [list, step] of bundles("origin")) {
        const { rollup: _meta, ...got } = assetsAggregatesFromRollup(await rollupOf("origin", [...list], step), body({ filters }))!;
        expect(canonical(got), JSON.stringify(filters)).toEqual(canonical(want));
      }
    }
  });

  it("leaves a cache filter to the raw scan when the logged cache values aren't all upper case", async () => {
    const filters = { cache: { mode: "include", values: ["HIT-STALE"] } };
    const want = await raw("dashboard", filters);
    expect(want.summary?.total_requests).toBe(0);
    expect(assetsAggregatesFromRollup(await rollupOf("dashboard", FIXTURES.dashboard.files("window")), body({ filters })))
      .toBeNull();
  });
});

describe("assetsAggregatesFromRollup", () => {
  it("does not attribute a whole-service capture gap to the filtered subset", async () => {
    const data = await rollupOf("origin", FIXTURES.origin.files("window"));
    data.rollup.present = new Set(["assets/asset", "ins_source/ttl"]);
    const filtered = body({ filters: { cache: { mode: "include", values: ["MISS"] } } });
    expect(assetsAggregatesFromRollup(data, filtered)).toBeNull();
    data.rollup.present.add("ins_source/resp_header_content_encoding");
    expect(assetsAggregatesFromRollup(data, filtered)?.summary.total_requests).toBeGreaterThan(0);
  });

  it("does not treat present-day settings as proof of past compression capture", async () => {
    const data = await rollupOf("origin", FIXTURES.origin.files("window"));
    data.rollup.present = new Set(["assets/asset", "ins_source/ttl"]);
    const result = assetsAggregatesFromRollup(data, body({ active_log_field_ids: ["ttl", "resp_header_content_encoding"] }));
    expect(result?.missing_fields).toEqual(["resp_header_content_encoding"]);
    expect(result?.compression_performance).toEqual([]);
  });

  const empty = (): Rollup => ({ dims: new Map(), series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set() });
  const result = (rollup: Rollup): RollupResult => ({ rollup, dataFromMs: T0, dataThroughMs: T1 });

  it("uses the path, not the query or fragment, and counts zstd in residual files", async () => {
    const residual = ASSETS_RESIDUAL.accumulate(T0, T1);
    await residual.add(parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(T0), new Date(T0 + 1)] },
      { name: "url", type: "STRING", data: ["/app.JS?build=2", "/dynamic#app.css"] },
      { name: "resp_header_content_encoding", type: "STRING", data: ["ZSTD", null] },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(2).fill(fixtureSourceMarker(captured)) },
    ] }));
    const out = assetsAggregatesFromRollup(result(residual.finish()), body());
    expect(out?.asset_type_breakdown).toEqual(expect.arrayContaining([
      expect.objectContaining({ asset_type: "JavaScript/CSS", compression_rate: 1 }),
      expect.objectContaining({ asset_type: "API/Dynamic", requests: 1 }),
    ]));
    expect(out?.compression_performance).toContainEqual(expect.objectContaining({ content_encoding: "zstd" }));
  });

  it("excludes status from ASSETS_RESIDUAL (below wide-projection threshold) and keeps it on ASSETS_STATUS_RESIDUAL", async () => {
    expect(ASSETS_RESIDUAL.id).not.toBe(ASSETS_STATUS_RESIDUAL.id);
    expect(ASSETS_RESIDUAL.columns).not.toContain("status");
    expect(ASSETS_RESIDUAL.keys.has("assets/asset_status")).toBe(false);
    expect(effectiveProjectedColumnCount(ASSETS_RESIDUAL.columns)).toBeLessThan(WIDE_PROJECTION_MIN_COLUMNS);

    expect(ASSETS_STATUS_RESIDUAL.columns).toContain("status");
    expect(ASSETS_STATUS_RESIDUAL.keys.has("assets/asset_status")).toBe(true);

    const legacyFile = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(T0), new Date(T0 + 1)] },
      { name: "status", type: "INT32", data: [200, 404] },
      { name: "path", type: "STRING", data: ["/bundle.js?v=1", "/missing.png"] },
      { name: "cache_status", type: "STRING", data: ["hit", "miss"] },
      { name: "content_encoding", type: "STRING", data: ["gzip", null] },
      { name: "resp_body_size", type: "INT64", data: [BigInt(1200), BigInt(300)] },
      { name: "ttfb_ms", type: "DOUBLE", data: [20, 40] },
      { name: "origin_time_ms", type: "DOUBLE", data: [0, 35] },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(2).fill(fixtureSourceMarker(captured)) },
    ] });

    const baseAcc = ASSETS_RESIDUAL.accumulate(T0, T1);
    await baseAcc.add(legacyFile);
    const baseOut = baseAcc.finish();
    expect(baseOut.assetsByStatus).toBeUndefined();
    expect(baseOut.present?.has("assets/asset_status")).toBe(false);
    const baseAgg = assetsAggregatesFromRollup(result(baseOut), body())!;
    expect(baseAgg.summary).toMatchObject({ total_requests: 2, total_bytes: 1500, avg_ttfb_ms: 30, avg_origin_ms: 35 });
    expect(baseAgg.asset_type_breakdown).toEqual(expect.arrayContaining([
      expect.objectContaining({ asset_type: "JavaScript/CSS", requests: 1 }),
      expect.objectContaining({ asset_type: "Images", requests: 1 }),
    ]));
    expect(baseAgg.compression_performance).toContainEqual(expect.objectContaining({ content_encoding: "gzip" }));

    const statusAcc = ASSETS_STATUS_RESIDUAL.accumulate(T0, T1);
    await statusAcc.add(legacyFile);
    const statusOut = statusAcc.finish();
    expect(statusOut.present?.has("assets/asset_status")).toBe(true);
    const statusAgg = assetsAggregatesFromRollup(
      result(statusOut),
      body({ filters: { status: { mode: "include", values: ["404"] } } }),
    )!;
    expect(statusAgg.summary).toMatchObject({ total_requests: 1, total_bytes: 300, avg_ttfb_ms: 40, avg_origin_ms: 35 });
    expect(statusAgg.asset_type_breakdown).toEqual([expect.objectContaining({ asset_type: "Images", requests: 1 })]);
  });

  it("skips reading the status column chunk on unfiltered and cache-filtered residual range reads", async () => {
    const rowCount = 512;
    let seed = 0x12345678;
    const nextNoise = (len: number) => {
      let s = "";
      for (let j = 0; j < len; j++) {
        seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
        s += String.fromCharCode(33 + (seed % 90));
      }
      return s;
    };
    const rawBuf = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(T0 + i)) },
      { name: "url", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => (i % 2 === 0 ? "/a.js" : "/b.png")) },
      { name: "cache", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => (i % 2 === 0 ? "HIT" : "MISS")) },
      { name: "resp_header_content_encoding", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => (i % 2 === 0 ? "br" : null)) },
      { name: "resp_bytes", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt(i % 2 === 0 ? 100 : 200)) },
      { name: "ttfb", type: "DOUBLE", data: Array.from({ length: rowCount }, (_, i) => (i % 2 === 0 ? 0.01 : 0.02)) },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(rowCount).fill(fixtureSourceMarker(captured)) },
      // Keep status past the range coalesce gap and ahead of the footer tail probe.
      { name: "unused_wide_before", type: "STRING", data: Array.from({ length: rowCount }, () => nextNoise(160)) },
      { name: "status", type: "INT32", data: Array.from({ length: rowCount }, (_, i) => (i % 2 === 0 ? 200 : 404)) },
      { name: "unused_wide_after", type: "STRING", data: Array.from({ length: rowCount }, () => nextNoise(720)) },
    ] });
    const meta = parquetMetadata(rawBuf);
    const statusCol = meta.row_groups[0].columns.find((c) => c.meta_data?.path_in_schema[0] === "status")!;
    const sStart = Number(statusCol.meta_data!.dictionary_page_offset ?? statusCol.meta_data!.data_page_offset);
    const sEnd = sStart + Number(statusCol.meta_data!.total_compressed_size);
    const rawFile: ManifestFile = {
      key: "processed/request/year=2026/month=01/day=01/hour=00/window=0-3600-r1-n400.parquet",
      kind: "window",
      start: new Date(T0).toISOString(),
      end: new Date(T1).toISOString(),
      size: rawBuf.byteLength,
      rows: rowCount,
      etag: '"etag-assets-status-skip"',
    };
    const savedLimits = { ...wholeReadLimits };
    try {
      Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
      const runWithFilter = async (cacheScope: string, filters?: unknown) => {
        const fetchedRanges: [number, number][] = [];
        const base = fixtureSource([fixturePage([rawFile])], { [rawFile.key]: rawBuf }, { json: [], files: [] }, [fixturePage([])]);
        const res = await assetsFromRollup("/api/assets/aggregates", body(filters ? { filters } : {}), {
          ...base,
          cacheScope,
          fetchRange: async (_file, start, end) => {
            fetchedRanges.push([start, end]);
            return rawBuf.slice(start, end);
          },
        });
        expect(res).not.toBeNull();
        return { res, overlapsStatus: fetchedRanges.some(([start, end]) => start < sEnd && end > sStart) };
      };
      const unfiltered = await runWithFilter("assets-skip-status-unfiltered");
      expect(unfiltered.res!.summary.total_requests).toBe(rowCount);
      expect(unfiltered.overlapsStatus).toBe(false);

      const cacheFiltered = await runWithFilter("assets-skip-status-cache", { cache: { mode: "include", values: ["HIT"] } });
      expect(cacheFiltered.res!.summary.total_requests).toBe(rowCount / 2);
      expect(cacheFiltered.overlapsStatus).toBe(false);

      const statusFiltered = await runWithFilter("assets-skip-status-exact", { status: { mode: "include", values: ["200"] } });
      expect(statusFiltered.res!.summary.total_requests).toBe(rowCount / 2);
      expect(statusFiltered.overlapsStatus).toBe(true);
    } finally {
      Object.assign(wholeReadLimits, savedLimits);
    }
  });

  it("rejects a mixed range containing an old five-part key even if the request total matches", async () => {
    const asset = { requests: 1, respBytes: 2, ttfbSum: 3, originWaitSum: 0, originRequests: 0 };
    const full = await rollupOf("origin", FIXTURES.origin.files("window"));
    const data = result({
      ...empty(), overview: { ...full.rollup.overview!, requests: 2 },
      assets: new Map([
        [JSON.stringify(["API/Dynamic", "HIT", "zstd", 0, 0]), asset],
        [JSON.stringify(["JavaScript/CSS", "HIT", "zstd", 1, 1, 2]), asset],
      ]),
    });
    expect(assetsAggregatesFromRollup(data, body())).toBeNull();
    data.rollup.assets!.delete(JSON.stringify(["JavaScript/CSS", "HIT", "zstd", 1, 1, 2]));
    data.rollup.overview!.requests = 1;
    expect(assetsAggregatesFromRollup(data, body())).toBeNull();
  });

  it("falls back when a summary cut the keys, lacks them, or folds non-ASCII text", async () => {
    const full = await rollupOf("origin", FIXTURES.origin.files("window"));
    const cut = { ...full.rollup, truncated: new Set(["assets/asset"]) };
    expect(assetsAggregatesFromRollup(result(cut), body())).toBeNull();
    expect(assetsAggregatesFromRollup(result({ ...full.rollup, assets: undefined }), body())).toBeNull();
    const asset = { requests: 1, respBytes: 2, ttfbSum: 3, originWaitSum: 0, originRequests: 0 };
    const accented: Rollup = {
      ...empty(), overview: { ...full.rollup.overview!, requests: 1 },
      assets: new Map([[JSON.stringify(["API/Dynamic", "HÍT", "uncompressed", 0, 0, 2]), asset]]),
    };
    expect(assetsAggregatesFromRollup(result(accented), body())).toBeNull();
    const caught: Rollup = { ...full.rollup, fields: new Map([...full.rollup.fields, ["cache_status", new Map([["HIT", 1]])]]) };
    expect(assetsAggregatesFromRollup(result(caught), body({ filters: { cache: { mode: "include", values: ["HIT"] } } })))
      .toBeNull();
    expect(assetsAggregatesFromRollup(result(caught), body())).not.toBeNull();
  });

  it("treats the UNKNOWN key as a null cache, which an include drops and an exclude keeps", async () => {
    const asset = (requests: number) => ({ requests, respBytes: 10 * requests, ttfbSum: 0, originWaitSum: 0, originRequests: 0 });
    const rollup: Rollup = {
      ...empty(), overview: { ...(await rollupOf("origin", FIXTURES.origin.files("window"))).rollup.overview!, requests: 5 },
      fields: new Map([["cache", new Map([["HIT", 2]])]]),
      present: new Set(captured.map(field => `ins_source/${field}`)),
      assets: new Map([[JSON.stringify(["API/Dynamic", "HIT", "uncompressed", 0, 0, 2]), asset(2)], [JSON.stringify(["API/Dynamic", "UNKNOWN", "uncompressed", 0, 0, 2]), asset(3)]]),
    };
    const total = (filters: unknown) => assetsAggregatesFromRollup(result(rollup), body({ filters }))?.summary.total_requests;
    expect(total(undefined)).toBe(5);
    expect(total({ cache: { mode: "include", values: ["HIT", "UNKNOWN"] } })).toBe(2);
    expect(total({ cache: { mode: "exclude", values: ["UNKNOWN"] } })).toBe(5);
    expect(total({ cache: { mode: "exclude", values: ["HIT"] } })).toBe(3);
    expect(assetsAggregatesFromRollup(result(rollup), body())?.cache_performance)
      .toEqual(expect.arrayContaining([expect.objectContaining({ cache_status: "UNKNOWN", requests: 3 })]));
    expect(assetsAggregatesFromRollup(result(rollup), body())?.summary.overall_hit_ratio).toBe(100);
    const logsUnknown = { ...rollup, fields: new Map([["cache", new Map([["HIT", 2], ["UNKNOWN", 1]])]]) };
    expect(assetsAggregatesFromRollup(result(logsUnknown), body({ filters: { cache: { mode: "exclude", values: ["HIT"] } } })))
      .toBeNull();
  });

  it("leaves summaries keyed before High-Scale's rules to the raw scan", async () => {
    const asset = { requests: 1, respBytes: 2, ttfbSum: 3, originWaitSum: 0, originRequests: 0 };
    const full = await rollupOf("origin", FIXTURES.origin.files("window"));
    const older: Rollup = {
      ...empty(), overview: { ...full.rollup.overview!, requests: 1 },
      assets: new Map([[JSON.stringify(["Other", "HIT", "unknown"]), asset]]),
    };
    expect(assetsAggregatesFromRollup(result(older), body())).toBeNull();
  });

  it("answers an empty range like the raw scan's empty response", () => {
    const out = assetsAggregatesFromRollup(result(empty()), body())!;
    expect(out.summary).toEqual({
      total_requests: 0, total_bytes: 0, overall_hit_ratio: 0, overall_hit_ratio_pct: 0, avg_ttfb_ms: 0, avg_origin_ms: 0,
    });
    expect(Object.keys(out).sort())
      .toEqual(["asset_type_breakdown", "cache_performance", "compression_performance", "missing_fields", "rollup", "summary"]);
  });
});

describe("assetsFromRollup", () => {
  const { buffers, files } = FIXTURES.origin;
  const source = () => fixtureSource([fixturePage(files("raw"))], buffers, { json: [], files: [] }, [fixturePage(files("window"))]);

  it("answers the summary section from summaries without reading raw files", async () => {
    const s = source();
    const served = await assetsFromRollup("/api/assets/aggregates", body(), s);
    expect(served).toEqual(assetsAggregatesFromRollup(await rollupOf("origin", files("window")), body()));
    expect(s.log.files.every((key) => files("window").some((f) => f.key === key))).toBe(true);
    const filtered = body({ filters: { cache: { mode: "include", values: ["HIT"] } } });
    expect(await assetsFromRollup("/api/assets/aggregates", filtered, source())).not.toBeNull();
  });

  it("leaves other filters, URL sections, unnamed sections and other routes to the raw scan", async () => {
    for (const params of [
      body({ custom_filters: { response_1: { values: ["IAD"], mode: "include" } } }),
      body({ filters: { pop: { values: ["IAD"], mode: "include" } } }),
      body({ filters: { cache: { values: ["HIT"], mode: "include" }, pop: { values: ["IAD"], mode: "include" } } }),
      body({ filters: { cache: { values: ["HIT*"], mode: "include" } } }),
      body({ filters: { cache: { values: [""], mode: "include" } } }),
      body({ filters: [{ column: "cache_status", operator: "=", value: "HIT" }] }),
      body({ sections: ["summary", "low_ttl_assets"] }),
      body({ sections: ["large_uncompressed_assets"] }),
      body({ sections: undefined }),
      body({ sections: [] }),
      body({ start_time: undefined }),
    ]) {
      expect(assetsRollupEligible("/api/assets/aggregates", params) &&
        await assetsFromRollup("/api/assets/aggregates", params, source()), JSON.stringify(params)).toBeFalsy();
    }
    expect(assetsRollupEligible("/api/assets/other", body())).toBe(false);
  });

  it("rolls up unsummarized tail raw files via ASSETS_RESIDUAL to match full summaries", async () => {
    const net = FIXTURES.origin;
    const allWindows = net.files("window");
    const full = await assetsFromRollup("/api/assets/aggregates", body(), source());
    expect(full).not.toBeNull();
    // Drop the last two window summaries so their raw files must be rolled up via ASSETS_RESIDUAL.
    const partialSource = fixtureSource(
      [fixturePage(net.files("raw"))],
      net.buffers,
      { json: [], files: [] },
      [fixturePage(allWindows.slice(0, -2))],
    );
    const partial = await assetsFromRollup("/api/assets/aggregates", body(), partialSource);
    expect(partial).not.toBeNull();
    expect(partial!.summary).toEqual(full!.summary);
    expect(partial!.asset_type_breakdown).toEqual(full!.asset_type_breakdown);
    expect(partial!.cache_performance).toEqual(full!.cache_performance);
    expect(partial!.compression_performance).toEqual(full!.compression_performance);
  });

  it("repairs just the old recipe interval when current and old summaries overlap a query", async () => {
    const windows = files("window");
    const old = windows[0];
    const legacy = await withSummaryLayout(await editSummaryRows(buffers[old.key], rows => rows.map(row =>
      row.bundle === "assets" ? { ...row, value: JSON.stringify(JSON.parse(String(row.value)).slice(0, 5)) } : row,
    )));
    const mixed = fixtureSource(
      [fixturePage(files("raw"))],
      { ...buffers, [old.key]: legacy },
      { json: [], files: [] },
      [fixturePage([{ ...old, size: legacy.byteLength }, ...windows.slice(1)])],
    );
    const current = await assetsFromRollup("/api/assets/aggregates", body(), source());
    const repaired = await assetsFromRollup("/api/assets/aggregates", body(), mixed);
    expect(repaired).toEqual(current);
    expect(files("raw").filter(file => mixed.log.files.includes(file.key)).map(file => file.start)).toEqual([old.start]);
  });

  it("falls back to ASSETS_RESIDUAL only for a summary slice stripped of ins_source field claims", async () => {
    const net = FIXTURES.origin;
    const allWindows = net.files("window");
    const strippedWin = allWindows[0];
    const buffers = { ...net.buffers };
    buffers[strippedWin.key] = await withSummaryLayout(await editSummaryRows(
      buffers[strippedWin.key],
      (rows) => [
        ...rows.filter((row) => !(row.bundle === "dim_totals" && row.value === "ins_source" && !String(row.field).startsWith("!"))),
        { ...rows[0], bundle: "dim_totals", field: "!sampling:unsampled_v2", value: "ins_source", requests: BigInt(0), truncated: false },
      ],
    ));
    const mixedWindows = allWindows.map((file, idx) =>
      idx === 0 ? { ...file, size: buffers[file.key].byteLength } : file,
    );
    const full = await assetsFromRollup("/api/assets/aggregates", body({ active_log_field_ids: ["ttl", "resp_header_content_encoding"] }), source());
    const mixedSource = fixtureSource(
      [fixturePage(net.files("raw"))],
      buffers,
      { json: [], files: [] },
      [fixturePage(mixedWindows)],
    );
    const served = await assetsFromRollup("/api/assets/aggregates", body({ active_log_field_ids: ["ttl", "resp_header_content_encoding"] }), mixedSource);
    expect(served).not.toBeNull();
    expect(served!.missing_fields).toEqual([]);
    expect(served!.summary).toEqual(full!.summary);
    expect(served!.compression_performance).toEqual(full!.compression_performance);

    const omittedFieldsSource = fixtureSource(
      [fixturePage(net.files("raw"))],
      buffers,
      { json: [], files: [] },
      [fixturePage(mixedWindows)],
    );
    const servedOmitted = await assetsFromRollup("/api/assets/aggregates", body(), omittedFieldsSource);
    expect(servedOmitted).not.toBeNull();
    expect(servedOmitted!.missing_fields).toEqual([]);
    expect(servedOmitted!.summary).toEqual(full!.summary);
    expect(servedOmitted!.compression_performance).toEqual(full!.compression_performance);
    const strippedStart = Date.parse(strippedWin.start);
    const strippedEnd = Date.parse(strippedWin.end);
    const rawFiles = net.files("raw");
    const readRawFiles = omittedFieldsSource.log.files.filter((key) => rawFiles.some((f) => f.key === key));
    expect(readRawFiles.length).toBeGreaterThan(0);
    expect(readRawFiles.every((key) => {
      const f = rawFiles.find((r) => r.key === key)!;
      return Date.parse(f.start) < strippedEnd && Date.parse(f.end) > strippedStart;
    })).toBe(true);
  });

  it("skips redundant assets-v3:strict-src retry when all slices carry !capture:bounded_v1", async () => {
    const rollupQuery = await import("./dashboard/rollup-query");
    const spy = vi.spyOn(rollupQuery, "queryRollup");
    try {
      const net = FIXTURES.origin;
      const allWindows = net.files("window");
      const buffers = { ...net.buffers };
      const boundedWindows = await Promise.all(allWindows.map(async (file, idx) => {
        // Leave one slice missing ins_source/ttl so missingRanges is non-empty, while carrying !capture:bounded_v1.
        buffers[file.key] = await withSummaryLayout(await editSummaryRows(
          buffers[file.key],
          (rows) => [
            ...rows.filter((row) => !(idx === 0 && row.bundle === "dim_totals" && row.value === "ins_source" && row.field === "ttl")),
            { ...rows[0], bundle: "dim_totals", field: "!capture:bounded_v1", value: "ins_source", requests: BigInt(0), truncated: false },
          ],
        ));
        return { ...file, size: buffers[file.key].byteLength };
      }));
      const boundedSource = fixtureSource(
        [fixturePage(net.files("raw"))],
        buffers,
        { json: [], files: [] },
        [fixturePage(boundedWindows)],
      );
      const served = await assetsFromRollup("/api/assets/aggregates", body(), boundedSource);
      expect(served).not.toBeNull();
      expect(spy).toHaveBeenCalledTimes(1);
      expect(spy.mock.calls[0][1].acceptPartId).toBe("assets-v3");
    } finally {
      spy.mockRestore();
    }
  });

  it("reports asset_recipe, source_coverage, and missing_parts rejection reasons via onRollupTelemetry", async () => {
    const net = FIXTURES.origin;
    const allWindows = net.files("window");
    const targetWin = allWindows[0];

    const recipeBuffers = { ...net.buffers };
    recipeBuffers[targetWin.key] = await withSummaryLayout(await editSummaryRows(recipeBuffers[targetWin.key], (rows) =>
      rows.map((row) =>
        row.bundle === "assets" ? { ...row, value: JSON.stringify(JSON.parse(String(row.value)).slice(0, 5)) } : row,
      ),
    ));
    const recipeEvents: RollupTelemetry[] = [];
    const recipeSource = {
      ...fixtureSource(
        [fixturePage(net.files("raw"))],
        recipeBuffers,
        { json: [], files: [] },
        [fixturePage([{ ...targetWin, size: recipeBuffers[targetWin.key].byteLength }, ...allWindows.slice(1)])],
      ),
      cacheScope: "assets-telemetry-recipe",
      onRollupTelemetry: (t: RollupTelemetry) => recipeEvents.push(t),
    };
    await assetsFromRollup("/api/assets/aggregates", body(), recipeSource);
    expect(
      recipeEvents.some(
        (e) =>
          e.rejectedReason === "asset_recipe" &&
          e.rejectedCount >= 1 &&
          e.replanCount >= 1 &&
          (e.rejectedCounts?.asset_recipe ?? 0) >= 1 &&
          (e.rejectedKinds?.summary ?? 0) >= 1,
      ),
    ).toBe(true);

    const statusRecipeBuffers = { ...net.buffers };
    statusRecipeBuffers[targetWin.key] = await withSummaryLayout(await editSummaryRows(
      statusRecipeBuffers[targetWin.key],
      (rows) => rows.filter((row) => !(
        row.field === "asset_status" && (row.bundle === "assets" || (row.bundle === "dim_totals" && row.value === "assets"))
      )),
    ));
    const statusRecipeEvents: RollupTelemetry[] = [];
    const statusRecipeSource = {
      ...fixtureSource(
        [fixturePage(net.files("raw"))],
        statusRecipeBuffers,
        { json: [], files: [] },
        [fixturePage([{ ...targetWin, size: statusRecipeBuffers[targetWin.key].byteLength }, ...allWindows.slice(1)])],
      ),
      cacheScope: "assets-telemetry-status-recipe",
      onRollupTelemetry: (t: RollupTelemetry) => statusRecipeEvents.push(t),
    };
    await assetsFromRollup(
      "/api/assets/aggregates",
      body({ filters: { status: { mode: "include", values: ["200"] } } }),
      statusRecipeSource,
    );
    expect(
      statusRecipeEvents.some(
        (e) =>
          e.rejectedReason === "asset_status_recipe" &&
          e.rejectedCount >= 1 &&
          e.replanCount >= 1 &&
          (e.rejectedCounts?.asset_status_recipe ?? 0) >= 1 &&
          (e.rejectedKinds?.summary ?? 0) >= 1,
      ),
    ).toBe(true);

    const coverageBuffers = { ...net.buffers };
    coverageBuffers[targetWin.key] = await withSummaryLayout(await editSummaryRows(coverageBuffers[targetWin.key], (rows) => [
      ...rows.filter((row) => !(row.bundle === "dim_totals" && row.value === "ins_source" && !String(row.field).startsWith("!"))),
      { ...rows[0], bundle: "dim_totals", field: "!sampling:unsampled_v2", value: "ins_source", requests: BigInt(0), truncated: false },
    ]));
    const coverageEvents: RollupTelemetry[] = [];
    const coverageSource = {
      ...fixtureSource(
        [fixturePage(net.files("raw"))],
        coverageBuffers,
        { json: [], files: [] },
        [fixturePage([{ ...targetWin, size: coverageBuffers[targetWin.key].byteLength }, ...allWindows.slice(1)])],
      ),
      cacheScope: "assets-telemetry-coverage",
      onRollupTelemetry: (t: RollupTelemetry) => coverageEvents.push(t),
    };
    await assetsFromRollup("/api/assets/aggregates", body({ active_log_field_ids: ["ttl", "resp_header_content_encoding"] }), coverageSource);
    expect(
      coverageEvents.some(
        (e) =>
          e.rejectedReason === "source_coverage" &&
          e.rejectedCount >= 1 &&
          e.replanCount >= 1 &&
          (e.rejectedCounts?.source_coverage ?? 0) >= 1 &&
          (e.rejectedKinds?.summary ?? 0) >= 1,
      ),
    ).toBe(true);

    const missingBase = fixtureSource(
      [fixturePage(net.files("raw"))],
      { ...net.buffers },
      { json: [], files: [] },
      [fixturePage(allWindows)],
    );
    const missingEvents: RollupTelemetry[] = [];
    const missingSource = {
      ...missingBase,
      cacheScope: "assets-telemetry-missing",
      fetchFile: async (key: string, signal?: AbortSignal, options?: Parameters<typeof missingBase.fetchFile>[2]) => {
        if (key === targetWin.key) throw new MissingCloudFileError(key);
        return missingBase.fetchFile(key, signal, options);
      },
      onRollupTelemetry: (t: RollupTelemetry) => missingEvents.push(t),
    };
    await assetsFromRollup("/api/assets/aggregates", body(), missingSource);
    expect(
      missingEvents.some(
        (e) =>
          e.rejectedReason === "missing_parts" &&
          e.rejectedCount >= 1 &&
          e.replanCount >= 1 &&
          (e.rejectedCounts?.missing_parts ?? 0) >= 1 &&
          (e.rejectedKinds?.summary ?? 0) >= 1,
      ),
    ).toBe(true);
  });

  it("answers uniform pre-capture summaries without raw scans when active_log_field_ids is omitted", async () => {
    const dash = FIXTURES.dashboard;
    const summaryOnlyDashboardSource = fixtureSource(
      [fixturePage(dash.files("raw"))],
      dash.buffers,
      { json: [], files: [] },
      [fixturePage(dash.files("window"))],
    );
    const served = await assetsFromRollup("/api/assets/aggregates", body(), summaryOnlyDashboardSource);
    expect(served).not.toBeNull();
    expect(served!.missing_fields).toEqual(["ttl", "resp_header_content_encoding"]);
    expect(served!.summary?.total_requests).toBeGreaterThan(1000);
    const rawKeys = new Set(dash.files("raw").map((f) => f.key));
    expect(summaryOnlyDashboardSource.log.files.filter((key) => rawKeys.has(key))).toEqual([]);
  });

  it("answers exact status include filters from assets/asset_status and rejects mixed/truncated/exclude", async () => {
    const net = FIXTURES.origin;
    const windows = net.files("window");
    const statusMap = new Map([
      [JSON.stringify([200, "JavaScript/CSS", "HIT", "br", 1, 1, 2]), { requests: 10, respBytes: 2000, ttfbSum: 100, originWaitSum: 0, originRequests: 0 }],
      [JSON.stringify([404, "API/Dynamic", "MISS", "uncompressed", 0, 0, 2]), { requests: 3, respBytes: 300, ttfbSum: 60, originWaitSum: 30, originRequests: 3 }],
      [JSON.stringify([null, "API/Dynamic", "UNKNOWN", "uncompressed", 0, 0, 2]), { requests: 2, respBytes: 100, ttfbSum: 10, originWaitSum: 0, originRequests: 0 }],
    ]);
    const baseResult: RollupResult = {
      rollup: {
        dims: new Map(),
        series: new Map(),
        seriesStepMs: 300_000,
        fields: new Map(),
        truncated: new Set(),
        groups: new Map(),
        present: new Set(["assets/asset", "assets/asset_status", "ins_source/ttl", "ins_source/resp_header_content_encoding"]),
        overview: { requests: 15, totalBandwidth: 2400, threatsBlocked: 0, hitElapsedSum: 0, hitElapsedCount: 0, missElapsedSum: 0, missElapsedCount: 0, cacheV2Requests: 0 },
        assets: new Map(),
        assetsByStatus: statusMap,
      },
      dataFromMs: T0,
      dataThroughMs: T1,
    };
    const status200 = body({ filters: { status: { mode: "include", values: ["200"] } } });
    expect(assetsRollupEligible("/api/assets/aggregates", status200)).toBe(true);
    const out = assetsAggregatesFromRollup(baseResult, status200)!;
    expect(out.summary?.total_requests).toBe(10);
    expect(out.summary?.total_bytes).toBe(2000);
    expect(out.summary?.overall_hit_ratio_pct).toBe(100);
    expect(out.asset_type_breakdown).toEqual([expect.objectContaining({ asset_type: "JavaScript/CSS", requests: 10 })]);

    expect(assetsAggregatesFromRollup({ ...baseResult, rollup: { ...baseResult.rollup, truncated: new Set(["assets/asset_status"]) } }, status200)).toBeNull();
    expect(assetsAggregatesFromRollup({ ...baseResult, rollup: { ...baseResult.rollup, present: new Set(["assets/asset", "ins_source/ttl", "ins_source/resp_header_content_encoding"]) } }, status200)).toBeNull();
    expect(assetsRollupEligible("/api/assets/aggregates", body({ filters: { status: { mode: "exclude", values: ["200"] } } }))).toBe(false);
    expect(assetsRollupEligible("/api/assets/aggregates", body({ filters: { status: { mode: "include", values: ["2*"] } } }))).toBe(false);
    expect(assetsRollupEligible("/api/assets/aggregates", body({ filters: { status: { mode: "include", values: ["200"] }, cache: { mode: "include", values: ["HIT"] } } }))).toBe(false);

    // Current summaries carrying assets/asset_status serve exact status filters without reading raw files.
    const rawFiles = net.files("raw");
    const rawKeys = new Set(rawFiles.map((f) => f.key));
    const currentSource = fixtureSource([fixturePage(rawFiles)], net.buffers, { json: [], files: [] }, [fixturePage(windows)]);
    const currentServed = await assetsFromRollup("/api/assets/aggregates", status200, currentSource);
    expect(currentServed).not.toBeNull();
    expect(currentServed!.summary?.total_requests).toBeGreaterThan(0);
    expect(currentSource.log.files.filter((key) => rawKeys.has(key))).toEqual([]);

    // Older summaries lacking assets/asset_status fall back to ASSETS_RESIDUAL / raw instead of undercounting.
    const legacyBuffers = { ...net.buffers };
    const legacyWindows = await Promise.all(windows.map(async (file) => {
      legacyBuffers[file.key] = await withSummaryLayout(await editSummaryRows(
        legacyBuffers[file.key],
        (rows) => rows.filter((row) => !(
          row.field === "asset_status" && (row.bundle === "assets" || (row.bundle === "dim_totals" && row.value === "assets"))
        )),
      ));
      return { ...file, size: legacyBuffers[file.key].byteLength };
    }));
    const legacySource = fixtureSource([fixturePage(rawFiles)], legacyBuffers, { json: [], files: [] }, [fixturePage(legacyWindows)]);
    const legacyServed = await assetsFromRollup("/api/assets/aggregates", status200, legacySource);
    expect(legacyServed).not.toBeNull();
    expect(legacyServed!.summary).toEqual(currentServed!.summary);
    expect(legacySource.log.files.some((key) => rawKeys.has(key))).toBe(true);
  });

  it("scopes ASSETS_SUMMARY_SPEC columns, preserves cache_status fallback detection, and inherits the 256 KiB whole-file threshold", async () => {
    expect([...(ASSETS_SUMMARY_SPEC.only.get("requests") ?? [])]).toEqual(["assets", "overview"]);
    expect([...(ASSETS_SUMMARY_SPEC.only.get("resp_bytes_sum") ?? [])]).toEqual(["assets"]);
    expect([...(ASSETS_SUMMARY_SPEC.only.get("ttfb_sum") ?? [])]).toEqual(["assets"]);
    expect([...(ASSETS_SUMMARY_SPEC.only.get("origin_wait_sum") ?? [])]).toEqual(["assets"]);
    expect([...(ASSETS_SUMMARY_SPEC.only.get("origin_requests") ?? [])]).toEqual(["assets"]);
    expect([...(ASSETS_SUMMARY_SPEC.fields?.get("all_fields") ?? [])].sort()).toEqual(["cache", "cache_status"]);
    expect(ASSETS_SUMMARY_SPEC.wholeBelowBytes).toBeUndefined();

    const net = FIXTURES.origin;
    const win = net.files("window")[0];
    const wholeCalls: string[] = [];
    const rangeCalls: [number, number][] = [];
    const read = await readSummaryProjection(
      {
        cacheScope: "assets-threshold-test",
        fetchFile: async (key) => {
          wholeCalls.push(key);
          return { bytes: net.buffers[win.key].slice(0), cached: false };
        },
        fetchRange: async (_file, start, end) => {
          rangeCalls.push([start, end]);
          return net.buffers[win.key].slice(start, end);
        },
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      },
      { ...win, size: 200 * 1024 },
      ASSETS_SUMMARY_SPEC,
    );
    expect(read.whole).toBe(true);
    expect(wholeCalls).toEqual([win.key]);
    expect(rangeCalls).toEqual([]);

    const projRanges: [number, number][] = [];
    await expect(
      readSummaryProjection(
        {
          cacheScope: "assets-threshold-proj-test",
          fetchFile: async () => ({ bytes: net.buffers[win.key].slice(0), cached: false }),
          fetchRange: async (_file, start, end) => {
            projRanges.push([start, end]);
            throw new Error("expected footer probe");
          },
          readDerivedFile: async () => null,
          writeDerivedFile: async () => {},
        },
        { ...win, size: 768 * 1024 },
        ASSETS_SUMMARY_SPEC,
      ),
    ).rejects.toThrow("expected footer probe");
    expect(projRanges).toHaveLength(1);

    const withCacheStatus = await withSummaryLayout(await editSummaryRows(
      net.buffers[win.key],
      (rows) => [
        ...rows,
        { ...rows[0], bundle: "all_fields", field: "cache_status", value: "HIT", count: BigInt(1) },
      ],
    ));
    const decoded = (await decodeRollup(withCacheStatus, 300_000, ASSETS_SUMMARY_SPEC))!;
    expect(decoded.fields.has("cache_status")).toBe(true);
    expect(assetsAggregatesFromRollup(
      { rollup: decoded, dataFromMs: T0, dataThroughMs: T1 },
      body({ filters: { cache: { mode: "include", values: ["HIT"] } } }),
    )).toBeNull();
  });
});

describe("queryAssetsAggregates sections", () => {
  const engine = new ParquetEngine();
  const lease = engine.lease([]);
  const { buffers, files } = FIXTURES.origin;

  beforeAll(async () => {
    for (const file of files("raw")) {
      await lease.ingestFile(file.key, `${file.key}.parquet`, buffers[file.key], undefined, undefined, "request", { deferView: true });
    }
    await lease.publishView();
  }, 60_000);

  afterAll(async () => {
    lease.release();
    await engine.reset();
  });

  it("answers only the named sections, each as the full response has it", async () => {
    const range = { start_time: body().start_time, end_time: body().end_time, engine: lease.readContext() };
    const full = await queryAssetsAggregates(range);
    expect(Object.keys(full).sort()).toEqual([
      "asset_type_breakdown", "cache_performance", "compression_performance", "large_uncompressed_assets",
      "low_ttl_assets", "missing_fields", "summary",
    ]);
    // The fixture URLs carry no extension, so High-Scale's rules find no static low-TTL hotspot.
    expect(full.low_ttl_assets).toEqual([]);
    const hotspots = await queryAssetsAggregates({ ...range, sections: ["large_uncompressed_assets", "low_ttl_assets"] });
    expect(hotspots).toEqual({
      large_uncompressed_assets: full.large_uncompressed_assets,
      low_ttl_assets: full.low_ttl_assets,
      ...(full.missing_fields.length ? { missing_fields: full.missing_fields } : {}),
    });
    const summary = await queryAssetsAggregates({ ...range, sections: ["summary"] });
    expect(Object.keys(summary).sort())
      .toEqual(["asset_type_breakdown", "cache_performance", "compression_performance", "missing_fields", "summary"]);
    expect(full).toMatchObject(summary);
    expect(await queryAssetsAggregates({ ...range, sections: [] })).toEqual(full);
    const none = { ...range, end_time: range.start_time };
    expect(await queryAssetsAggregates({ ...none, sections: ["low_ttl_assets"] })).toEqual({ low_ttl_assets: [] });
  });
});

describe("round 9 assets sampling propagation", () => {
  it("propagates sampling when minSampleProb < 1 on non-empty and empty results", () => {
    const baseResult = (minSampleProb?: number, empty = false): RollupResult => ({
      rollup: {
        dims: new Map(),
        series: new Map(),
        seriesStepMs: 300_000,
        fields: new Map(),
        truncated: new Set(),
        groups: new Map(),
        present: new Set(["assets/asset", "ins_source/ttl", "ins_source/resp_header_content_encoding"]),
        overview: { requests: empty ? 0 : 10, totalBandwidth: empty ? 0 : 2000, threatsBlocked: 0, hitElapsedSum: 0, hitElapsedCount: 0, missElapsedSum: 0, missElapsedCount: 0, cacheV2Requests: 0 },
        assets: empty
          ? new Map()
          : new Map([[JSON.stringify(["JavaScript/CSS", "HIT", "br", 1, 1, 2]), { requests: 10, respBytes: 2000, ttfbSum: 100, originWaitSum: 0, originRequests: 0 }]]),
        ...(minSampleProb !== undefined ? { minSampleProb } : {}),
      },
      dataFromMs: T0,
      dataThroughMs: T1,
    });
    const req = body();
    const sampled = assetsAggregatesFromRollup(baseResult(0.25), req)!;
    expect((sampled as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    const sampledEmpty = assetsAggregatesFromRollup(baseResult(0.5, true), req)!;
    expect((sampledEmpty as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.5 });

    const unsampled = assetsAggregatesFromRollup(baseResult(), req)!;
    expect((unsampled as { sampling?: unknown }).sampling).toBeUndefined();
  });
});
