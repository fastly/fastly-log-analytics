// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { DuckDBAnalyticalEngine as ParquetEngine } from "./dashboard/duckdb";
import type { ManifestFile } from "./dashboard/manifest";
import {
  decodeRollup, deserializeDecodedRollup, markCacheClassified, mergeRollups, serializeDecodedRollup,
  type RollupResult, type RollupTelemetry, type RollupValue,
} from "./dashboard/rollup-query";
import { FIXTURE_START, fixturePage, loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { editSummaryRows } from "./dashboard/summary-layout-fixture";
import { fixtureSource, fixtureSourceMarker, manifestEntry } from "./dashboard/test-fixtures";
import { VALUE_SUMMARY_TAB_RESIDUAL } from "./value-residual";
import { fnv1a64 } from "./parquet-key";
import { queryValueSummary } from "./value";
import { VALUE_ROLLUP_SECTIONS } from "./rollup-sections";
import {
  VALUE_FILTERED_SUMMARY_SPEC,
  VALUE_SUMMARY_SPEC,
  VALUE_SUMMARY_TAB_SPEC,
  valueFromRollup,
  valueRollupEligible,
  valueSummaryFromRollup,
} from "./value-rollup";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const FIXTURES = {
  network: loadSummaryFixtures("network-summaries"),
  origin: loadSummaryFixtures("origin-summaries"),
  dashboard: loadSummaryFixtures("../dashboard/__fixtures__/summaries"),
  securityValue: loadSummaryFixtures("security-value-summaries"),
};
type Fixture = keyof typeof FIXTURES;

async function rollupOf(fixture: Fixture, list: ManifestFile[], stepMs = 300_000): Promise<RollupResult> {
  const parts = await Promise.all(list.map((f) => decodeRollup(FIXTURES[fixture].buffers[f.key], stepMs)));
  return { rollup: mergeRollups(parts.map((p) => p!)), dataFromMs: T0, dataThroughMs: T1 };
}

const ALL_SECTIONS = ["overview", "caching", "performance", "security", "bots", "network", "io"] as const;

const body = (extra: Record<string, unknown> = {}) => ({
  start_time: new Date(T0).toISOString(),
  end_time: new Date(T1).toISOString(),
  sections: ["overview", "network"] as (typeof ALL_SECTIONS)[number][],
  chart_interval: "1 day",
  ...extra,
});

type Summary = Awaited<ReturnType<typeof queryValueSummary>>;

/**
 * A summary with the parts that may differ from the raw scan set aside: the p99 latency (an
 * estimate, checked apart), latency averages' last float bits, and the order of tied counts.
 */
function comparable(summary: Summary) {
  const out = structuredClone(summary);
  const byCount = <T extends { count: number }>(rows: T[] | undefined, key: (row: T) => string) =>
    rows?.sort((a, b) => b.count - a.count || (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0));
  if (out.performance) {
    out.performance.p99_latency_ms = null;
    for (const point of out.performance.latency_time_series ?? []) point.value = Number(point.value.toFixed(6));
  }
  byCount(out.security?.top_waf_signals, (row) => String(row.signal));
  byCount(out.bots?.top_bots, (row) => String(row.name));
  byCount(out.io?.format_distribution, (row) => row.format);
  byCount(out.io?.io_format_conversion_pairs, (row) => `${row.input_format}|${row.output_format}`);
  return out;
}

const bundles = (fixture: Fixture) => {
  const { files } = FIXTURES[fixture];
  const hours = files("hour").filter((f) => f.key.includes("-c4-"));
  expect(hours).toHaveLength(2);
  return [[files("window"), 300_000], [hours, 300_000], [files("day"), HOUR]] as const;
};

describe("value rollup vs raw DuckDB over the same rows", () => {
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

  const raw = (fixture: Fixture, params: ReturnType<typeof body>) =>
    queryValueSummary({ ...params, engine: leases[fixture].readContext() });

  it("matches the raw network section exactly from windows, hour and day bundles", async () => {
    for (const fixture of Object.keys(FIXTURES) as Fixture[]) {
      for (const chart_interval of ["1 day", "1 hour", "5 minutes"]) {
        const params = body({ sections: ["network"], chart_interval });
        const want = await raw(fixture, params);
        expect(want.network!.total_requests).toBeGreaterThan(1000);
        for (const [list, step] of bundles(fixture)) {
          const result = await rollupOf(fixture, [...list], step);
          const got = valueSummaryFromRollup(result, params);
          const label = `${fixture} ${chart_interval} ${list[0].key}`;
          if (chart_interval === "5 minutes" && step === HOUR && want.network!.protocol_time_series!.length) {
            expect(got, label).toBeNull();
            continue;
          }
          const { rollup, ...sections } = got!;
          const expected = structuredClone(want);
          if (!result.rollup.present?.has("ins_source/!sampling:unsampled_v2")) expected.network!.ipv6_pct = null;
          expect(sections, label).toEqual(expected);
          expect(rollup.data_through).toBe(new Date(T1).toISOString());
        }
      }
    }
    const network = await raw("network", body({ sections: ["network"] }));
    expect(network.network!.http3_pct).toBeGreaterThan(0);
    expect(network.network!.protocol_time_series!.map((p) => p.category))
      .toEqual(expect.arrayContaining(["HTTP/3", "HTTP/2", "HTTP/1.1", "Other"]));
    expect((await raw("dashboard", body({ sections: ["network"] }))).network!.ipv6_pct).toBeGreaterThan(0);
  });

  it("matches the raw overview cards exactly where every cache state is one the summaries' latency sums take", async () => {
    for (const fixture of ["network", "origin"] as const) {
      const want = await raw(fixture, body());
      expect(want.overview!.edge_hit_requests).toBeGreaterThan(0);
      for (const [list, step] of bundles(fixture)) {
        const { rollup: _meta, ...got } = valueSummaryFromRollup(await rollupOf(fixture, [...list], step), body())!;
        expect(got, `${fixture} ${list[0].key}`).toEqual(want);
      }
    }
    expect((await raw("origin", body())).overview!.cache_acceleration_factor).toBeGreaterThan(0);
  });

  it("matches every raw section from the per-day value rows, with the p99 latency estimated", async () => {
    for (const fixture of Object.keys(FIXTURES) as Fixture[]) {
      const params = body({ sections: [...ALL_SECTIONS] });
      const want = await raw(fixture, params);
      for (const [list, step] of bundles(fixture)) {
        const label = `${fixture} ${list[0].key}`;
        const result = await rollupOf(fixture, [...list], step);
        const got = valueSummaryFromRollup(result, params);
        expect(got, label).not.toBeNull();
        const { rollup: meta, ...sections } = got!;
        const expected = structuredClone(want);
        if (!result.rollup.present?.has("ins_source/!sampling:unsampled_v2")) expected.network!.ipv6_pct = null;
        expect(comparable(sections), label).toEqual(comparable(expected));
        expect(meta.lower_bound, label).toEqual([]);
        const p99 = want.performance!.p99_latency_ms;
        if (p99 == null) {
          expect(sections.performance!.p99_latency_ms, label).toBeNull();
          expect(meta.approximate, label).toEqual([]);
        } else {
          expect(meta.approximate, label).toEqual(["performance.p99_latency_ms"]);
          expect(Math.abs(sections.performance!.p99_latency_ms! - p99) / p99, label).toBeLessThan(0.1);
        }
      }
    }
    const want = await raw("securityValue", body({ sections: [...ALL_SECTIONS] }));
    expect(want.caching!.shield_effectiveness_pct).not.toBeNull();
    expect(want.caching!.cache_state_time_series!.map((p) => p.category)).toContain("OTHER");
    expect(want.performance!.latency_time_series!.length).toBeGreaterThan(1);
    expect(want.performance!.p99_latency_ms).not.toBeNull();
    expect(want.security!.top_waf_signals!.length).toBeGreaterThan(2);
    expect(want.bots!.top_bots!.length).toBeGreaterThan(1);
    expect(want.io!.io_format_conversion_pairs!.some((pair) => pair.avg_ratio !== null)).toBe(true);
    expect(want.io!.format_distribution!.length).toBeGreaterThan(1);
    expect(want.io!.io_actual_compression_ratio).not.toBeNull();
    expect(want.io!.io_shield_bandwidth_bytes).not.toBeNull();
  });

  it("leaves day-series sections to the raw scan on a chart interval under a day", async () => {
    const result = await rollupOf("securityValue", FIXTURES.securityValue.files("window"));
    for (const section of ["caching", "performance", "io"] as const) {
      expect(valueSummaryFromRollup(result, body({ sections: [section], chart_interval: "1 hour" })), section).toBeNull();
    }
    for (const section of ["security", "bots"] as const) {
      expect(valueSummaryFromRollup(result, body({ sections: [section], chart_interval: "1 hour" })), section).not.toBeNull();
    }
  });

  it("marks cut top lists as lower bounds and leaves summaries without value rows to the raw scan", async () => {
    const result = await rollupOf("securityValue", FIXTURES.securityValue.files("window"));
    const { rollup } = result;
    const with_ = (patch: Partial<typeof rollup>) => ({ ...result, rollup: { ...rollup, ...patch } });
    const cut = new Set(["value/waf_signal", "value/bot_name", "value/io_pair"]);
    expect(valueSummaryFromRollup(with_({ truncated: cut }), body({ sections: ["security", "bots", "io"] }))!.rollup.lower_bound)
      .toEqual(["security.top_waf_signals", "bots.top_bots", "io.io_format_conversion_pairs"]);
    for (const field of ["cache", "io"]) {
      expect(valueSummaryFromRollup(with_({ truncated: new Set([`value/${field}`]) }), body({ sections: ["caching"] })), field)
        .toBeNull();
    }
    expect(valueSummaryFromRollup(with_({ truncated: new Set(["all_fields/io_output_format"]) }), body({ sections: ["io"] })))
      .toBeNull();
    const old = new Set([...rollup.present!].filter((key) => !key.startsWith("value/")));
    for (const section of ["caching", "performance", "security", "bots", "io"] as const) {
      expect(valueSummaryFromRollup(with_({ present: old }), body({ sections: [section] })), section).toBeNull();
    }
    for (const alias of ["is_bot", "ngwaf_bot_name"]) {
      const aliased = new Map([...rollup.fields, [alias, new Map([["x", 1]])]]);
      expect(valueSummaryFromRollup(with_({ fields: aliased }), body({ sections: ["bots"] })), alias).toBeNull();
    }
    for (const alias of ["fastly_is_shield", "ofmt", "content_type"]) {
      const aliased = new Map([...rollup.fields, [alias, new Map([["x", 1]])]]);
      expect(valueSummaryFromRollup(with_({ fields: aliased }), body({ sections: ["io"] })), alias).toBeNull();
    }
    expect(
      valueSummaryFromRollup(
        with_({ fields: new Map([...rollup.fields, ["fastly_is_shield", new Map([["x", 1]])]]) }),
        body({ sections: ["caching"] }),
      ),
    ).toBeNull();
  });

  it("leaves the overview to the raw scan in summaries without value rows when a cache state's case or variant isn't in the overview row's latency sums", async () => {
    const legacy = (r: RollupResult["rollup"]) => ({ ...r.overview!, cacheV2Requests: 0 });
    const full = await rollupOf("dashboard", FIXTURES.dashboard.files("window"));
    const present = new Set([...full.rollup.present!].filter((key) => !key.startsWith("value/")));
    const result = { ...full, rollup: { ...full.rollup, present, overview: legacy(full.rollup) } };
    expect(valueSummaryFromRollup(result, body())).toBeNull();
    expect(valueSummaryFromRollup(result, body({ sections: ["network"] }))).not.toBeNull();
    const variant = await rollupOf("origin", FIXTURES.origin.files("window"));
    const cache = new Map(variant.rollup.fields.get("cache"));
    cache.set("MISS-CLUSTER", 1);
    expect(valueSummaryFromRollup({ ...variant, rollup: { ...variant.rollup, present, overview: legacy(variant.rollup), fields: new Map([["cache", cache]]) } }, body()))
      .toBeNull();
  });
});

describe("valueSummaryFromRollup", () => {
  it.each([
    ["sampled summary and unsampled tail", 10, false, 1, true, null],
    ["unsampled summary and sampled tail", 1, true, 0.1, true, null],
    ["unknown legacy summary", 1, false, 1, true, null],
    ["unknown legacy tail", 1, true, 1, false, null],
    ["invalid tail probability", 1, true, 0, true, null],
    ["missing enabled tail probability", 1, true, null, true, null],
    ["proven unsampled", 1, true, 1, true, 50],
  ])("does not mix sampled counts for IPv6: %s", async (
    _name, summaryCount, summaryProof, tailProbability, tailProof, expected,
  ) => {
    const bucket = new Date(T0);
    const rows = [
      { bundle: "overview", field: "", value: "", requests: summaryCount, count: null },
      { bundle: "all_fields", field: "is_ipv6", value: "true", requests: null, count: summaryCount },
      ...(summaryProof ? [{ bundle: "dim_totals", field: "!sampling:unsampled_v2", value: "ins_source", requests: null, count: null }] : []),
    ];
    const summary = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((row) => row.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map(() => bucket) },
        { name: "field", type: "STRING", data: rows.map((row) => row.field) },
        { name: "value", type: "STRING", data: rows.map((row) => row.value) },
        { name: "requests", type: "INT64", data: rows.map((row) => row.requests === null ? null : BigInt(row.requests)) },
        { name: "count", type: "INT64", data: rows.map((row) => row.count === null ? null : BigInt(row.count)) },
      ],
    });
    const marker = fixtureSourceMarker(["is_ipv6", "sample_prob"], { completeProbability: true });
    const tail = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(T0 + 1000)] },
      { name: "is_ipv6", type: "BOOLEAN", data: [false] },
      { name: "sample_prob", type: "DOUBLE", data: [tailProbability] },
      { name: "_fla_source_fields_v1", type: "STRING", data: [tailProof ? marker : null] },
    ] });
    const accumulator = VALUE_SUMMARY_TAB_RESIDUAL.accumulate(T0, T1);
    await accumulator.add(tail);
    const decoded = (await decodeRollup(summary, 300_000, VALUE_SUMMARY_TAB_SPEC))!;
    const merged = mergeRollups([decoded, accumulator.finish()]);
    expect(merged.overview?.requests).toBe(summaryCount + 1);
    const answer = valueSummaryFromRollup(
      { rollup: merged, dataFromMs: T0, dataThroughMs: T1 }, body({ sections: ["network"] }),
    );
    expect(answer!.network!.ipv6_pct).toBe(expected);
  });

  it.each([true, false])("matches decimal protocol and TLS coverage in summaries (complete: %s)", async (complete) => {
    const accumulator = VALUE_SUMMARY_TAB_RESIDUAL.accumulate(T0, T1);
    await accumulator.add(parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(T0), new Date(T0 + 1000)] },
      { name: "proto", type: "STRING", data: ["2.0", complete ? "3.0" : null] },
      { name: "tls", type: "STRING", data: ["TLSv1.3", complete ? "" : "-"] },
    ] }));
    const result = valueSummaryFromRollup(
      { rollup: mergeRollups([accumulator.finish()]), dataFromMs: T0, dataThroughMs: T1 },
      body({ sections: ["network"] }),
    );
    expect(result?.network).toMatchObject({
      http3_pct: complete ? 50 : 0, h2_pct: 50, tls_pct: complete ? 50 : null,
    });
    expect(result?.network?.protocol_time_series?.map((p) => p.category)).toEqual(
      complete ? ["HTTP/3", "HTTP/2"] : ["HTTP/2", "Other"],
    );
  });

  it("falls back rather than returning zero security blocks when the summary records blocked requests", async () => {
    const result = await rollupOf("securityValue", FIXTURES.securityValue.files("window"));
    result.rollup.fields.set("waf", new Map([["false", 20]]));
    result.rollup.overview!.threatsBlocked = 2;
    expect(valueSummaryFromRollup(result, body({ sections: ["overview"] }))).toBeNull();
    expect(valueSummaryFromRollup(result, body({ sections: ["security"] }))).toBeNull();
  });

  it("accepts a trusted residual with sampling disabled and no probability column", async () => {
    const tail = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(T0)] },
      { name: "is_ipv6", type: "BOOLEAN", data: [false] },
      { name: "_fla_source_fields_v1", type: "STRING", data: [
        fixtureSourceMarker(["is_ipv6"], { completeProbability: true }),
      ] },
    ] });
    const accumulator = VALUE_SUMMARY_TAB_RESIDUAL.accumulate(T0, T1);
    await accumulator.add(tail);
    const result = valueSummaryFromRollup(
      { rollup: mergeRollups([accumulator.finish()]), dataFromMs: T0, dataThroughMs: T1 },
      body({ sections: ["network"] }),
    );
    expect(result!.network!.ipv6_pct).toBe(0);
  });

  it.each([
    ["complete zero", ["false", "false"], 0],
    ["complete mixed", ["true", "false"], 50],
    ["partial", ["true", null], null],
    ["missing", [null, null], null],
  ])("requires complete IPv6 coverage in merged summaries: %s", async (_label, values, expected) => {
    const parts = await Promise.all(values.map(async (value) => {
      const field = value !== null;
      const bytes = parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", data: field ? ["overview", "all_fields", "dim_totals"] : ["overview", "dim_totals"], type: "STRING" },
          { name: "field", data: field ? ["", "is_ipv6", "!sampling:unsampled_v2"] : ["", "!sampling:unsampled_v2"], type: "STRING" },
          { name: "value", data: field ? ["", value, "ins_source"] : ["", "ins_source"], type: "STRING" },
          { name: "requests", data: field ? [BigInt(1), null, null] : [BigInt(1), null], type: "INT64" },
          { name: "count", data: field ? [null, BigInt(1), null] : [null, null], type: "INT64" },
        ],
      });
      return (await decodeRollup(bytes, 300_000))!;
    }));
    const got = valueSummaryFromRollup(
      { rollup: mergeRollups(parts), dataFromMs: T0, dataThroughMs: T1 },
      body({ sections: ["network"] }),
    );
    expect(got!.network!.ipv6_pct).toBe(expected);
  });

  it("falls back on cut value counts or series, alias columns, unknown byte totals, or no overview row", async () => {
    const result = await rollupOf("network", FIXTURES.network.files("window"));
    const { rollup } = result;
    const with_ = (patch: Partial<typeof rollup>) => ({ ...result, rollup: { ...rollup, ...patch } });
    expect(valueSummaryFromRollup(result, body())).not.toBeNull();
    for (const cut of ["all_fields/proto", "all_fields/tls", "all_fields/is_ipv6", "series5/proto"]) {
      expect(valueSummaryFromRollup(with_({ truncated: new Set([cut]) }), body({ sections: ["network"] })), cut).toBeNull();
      expect(valueSummaryFromRollup(with_({ truncated: new Set([cut]) }), body({ sections: ["overview"] })), cut).not.toBeNull();
    }
    const old = new Set([...rollup.present!].filter((key) => !key.startsWith("value/")));
    expect(valueSummaryFromRollup(with_({ truncated: new Set(["all_fields/cache"]) }), body({ sections: ["overview"] }))).not.toBeNull();
    expect(valueSummaryFromRollup(with_({ present: old, truncated: new Set(["all_fields/cache"]) }), body({ sections: ["overview"] })))
      .toBeNull();
    const aliased = new Map([...rollup.fields, ["protocol", new Map([["HTTP/2", 1]])]]);
    expect(valueSummaryFromRollup(with_({ fields: aliased }), body())).toBeNull();
    expect(valueSummaryFromRollup(with_({ present: old, overview: { ...rollup.overview!, totalBandwidth: 0 } }), body({ sections: ["overview"] })))
      .toBeNull();
    expect(valueSummaryFromRollup(with_({ overview: undefined }), body())).toBeNull();
  });

  it("carries the overview's logged requests and bytes per UTC hour for the Fastly Stats comparison", async () => {
    const result = await rollupOf("network", FIXTURES.network.files("window"));
    const out = valueSummaryFromRollup(result, body())!;
    const hours = out.rollup.logged_hours!;
    expect(hours.length).toBeGreaterThan(0);
    expect(hours.every(([at]) => at % HOUR === 0)).toBe(true);
    expect(hours.reduce((n, [, requests]) => n + requests, 0)).toBe(out.overview!.total_requests);
    expect(hours.reduce((n, [, , bytes]) => n + bytes, 0)).toBeCloseTo(out.overview!.total_bandwidth_bytes!, 1);
    expect(valueSummaryFromRollup(result, body({ sections: ["network"] }))!.rollup).not.toHaveProperty("logged_hours");
  });

  it("leaves cache-class sections to raw when an older producer wrote any cache or shield value row", async () => {
    const windows = FIXTURES.securityValue.files("window");
    const classified = async () => {
      const result = await rollupOf("securityValue", windows);
      markCacheClassified(result.rollup);
      return result;
    };
    const firstDay = (result: RollupResult, field: string) => [...[...result.rollup.value!.get(field)!.values()][0].values()][0];
    for (const section of ["overview", "caching", "performance", "io"] as const) {
      const pure = await classified();
      expect(valueSummaryFromRollup(pure, body({ sections: [section] })), section).not.toBeNull();
      firstDay(pure, "cache").cacheV2Requests -= 1;
      expect(valueSummaryFromRollup(pure, body({ sections: [section] })), section).toBeNull();
    }
    const shield = await classified();
    firstDay(shield, "shield").cacheV2Requests -= 1;
    expect(valueSummaryFromRollup(shield, body({ sections: ["caching"] }))).toBeNull();
    firstDay(shield, "cache").cacheV2Requests -= 1;
    expect(valueSummaryFromRollup(shield, body({ sections: ["network", "security", "bots"] }))).not.toBeNull();
  });

  it("answers the overview from a classified overview row whatever cache states it summed", async () => {
    const full = await rollupOf("origin", FIXTURES.origin.files("window"));
    const present = new Set([...full.rollup.present!].filter((key) => !key.startsWith("value/")));
    const cache = new Map(full.rollup.fields.get("cache"));
    cache.set("MISS-WAIT", 1);
    const variant = { ...full, rollup: { ...full.rollup, present, fields: new Map([...full.rollup.fields, ["cache", cache]]) } };
    variant.rollup.overview = { ...variant.rollup.overview!, cacheV2Requests: variant.rollup.overview!.requests - 1 };
    expect(valueSummaryFromRollup(variant, body({ sections: ["overview"] }))).toBeNull();
    variant.rollup.overview = { ...variant.rollup.overview!, cacheV2Requests: variant.rollup.overview!.requests };
    expect(valueSummaryFromRollup(variant, body({ sections: ["overview"] }))?.overview?.total_requests)
      .toBe(full.rollup.overview!.requests);
  });

  it("classes raw tail rows into the same value/cache classes the summary writer emits", async () => {
    const states = ["HIT", "MISS-CLUSTER", "PASS", "HIT-SYNTH", "ERROR", "ERROR-LOSTHDR", "BG-ERROR-PASS", "SYNTH", "NONE", "", "\u00a0", "\u000b"];
    const tail = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: states.map((_, i) => new Date(T0 + 1000 * (i + 1))) },
      { name: "cache", type: "STRING", data: states },
    ] });
    const accumulator = VALUE_SUMMARY_TAB_RESIDUAL.accumulate(T0, T1);
    await accumulator.add(tail);
    const classes = new Map([...accumulator.finish().value!.get("cache")!].map(([cls, days]) =>
      [cls, [...days.values()].reduce((n, v) => n + v.requests, 0)]));
    expect(Object.fromEntries(classes)).toEqual({ HIT: 1, MISS: 1, PASS: 1, SYNTH: 1, ERROR: 3, OTHER: 3, "": 2 });
  });

  it("rolls the regenerated raw rows into the summary writer's exact cache and shield class totals", async () => {
    const fixture = FIXTURES.securityValue;
    const summaries = await rollupOf("securityValue", fixture.files("window"));
    const accumulator = VALUE_SUMMARY_TAB_RESIDUAL.accumulate(T0, T1);
    for (const file of fixture.files("raw")) await accumulator.add(fixture.buffers[file.key]);
    const residual = accumulator.finish();
    const totals = (rollup: typeof residual, field: string) => Object.fromEntries([...rollup.value?.get(field) ?? []]
      .map(([cls, days]) => [cls, [...days.values()].reduce((n, v) => n + v.requests, 0)]));
    for (const field of ["cache", "shield"]) {
      expect(totals(residual, field), field).toEqual(totals(summaries.rollup, field));
    }
    expect(totals(summaries.rollup, "cache").ERROR).toBeGreaterThan(0);
    expect(totals(summaries.rollup, "cache").OTHER).toBeGreaterThan(0);
  });

  it("answers an empty range with the raw scan's empty sections", () => {
    const overview = { requests: 0, totalBandwidth: 0, hitElapsedSum: 0, hitElapsedCount: 0, missElapsedSum: 0, missElapsedCount: 0, threatsBlocked: 0, cacheV2Requests: 0 };
    const out = valueSummaryFromRollup({
      rollup: { dims: new Map(), series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set(), overview },
      dataFromMs: T0, dataThroughMs: T1,
    }, body())!;
    expect(out.overview?.total_requests).toBe(0);
    expect(out.network?.protocol_time_series).toEqual([]);
    expect(Object.keys(out).sort()).toEqual(["network", "overview", "rollup"]);
  });
});

describe("valueFromRollup", () => {
  const { buffers, files } = FIXTURES.network;
  const source = () => fixtureSource([fixturePage(files("raw"))], buffers, { json: [], files: [] }, [fixturePage(files("window"))]);

  it.each([
    ["sampled mixed", true, [true, false], 50],
    ["sampled zero", true, [false, false], 0],
    ["sampled missing", true, [true, null], null],
    ["sampled all missing", true, [null, null], null],
    ["legacy mixed", false, [true, false], 50],
    ["legacy zero", false, [false, false], 0],
    ["legacy missing", false, [true, null], null],
    ["legacy all missing", false, [null, null], null],
  ])("returns observed IPv6 counts for residual-only %s", async (_label, sampled, flags, expected) => {
    const key = "processed/request/window=raw-ipv6.parquet";
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(T0 + 1000), new Date(T0 + 2000)] },
      { name: "is_ipv6", type: "BOOLEAN", data: flags },
      ...(sampled ? [
        { name: "sample_prob", type: "DOUBLE" as const, data: [0.1, 1] },
        { name: "_fla_source_fields_v1", type: "STRING" as const, data: [
          fixtureSourceMarker(["is_ipv6", "sample_prob"], { completeProbability: true }),
          fixtureSourceMarker(["is_ipv6", "sample_prob"], { completeProbability: true }),
        ] },
      ] : []),
    ] });
    const raw = { ...manifestEntry(key, new Date(T0).toISOString(), new Date(T1).toISOString(), 2), size: bytes.byteLength };
    const src = fixtureSource([fixturePage([raw])], { [key]: bytes });
    const result = await valueFromRollup("/api/value/summary", body({ sections: ["network"] }), src);
    expect(src.log.files).toEqual([key]);
    expect(result!.network!.total_requests).toBe(2);
    expect(result!.network!.ipv6_pct).toBe(expected);
  });

  it("keeps raw-only provenance when multiple residual files are merged", async () => {
    const raw = [true, false].map((ipv6, i) => {
      const start = T0 + i * 300_000;
      const key = `processed/request/window=raw-ipv6-${i}.parquet`;
      const bytes = parquetWriteBuffer({ columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(start + 1000)] },
        { name: "is_ipv6", type: "BOOLEAN", data: [ipv6] },
      ] });
      return {
        key,
        bytes,
        file: { ...manifestEntry(key, new Date(start).toISOString(), new Date(start + 300_000).toISOString(), 1), size: bytes.byteLength },
      };
    });
    const src = fixtureSource([fixturePage(raw.map(({ file }) => file))], Object.fromEntries(raw.map(({ key, bytes }) => [key, bytes])));
    const result = await valueFromRollup("/api/value/summary", body({ sections: ["network"] }), src);
    expect(src.log.files.sort()).toEqual(raw.map(({ key }) => key).sort());
    expect(result!.network!.ipv6_pct).toBe(50);
  });

  it("answers every section from summaries without reading raw files", async () => {
    const s = source();
    const all = body({ sections: [...ALL_SECTIONS] });
    const served = await valueFromRollup("/api/value/summary", all, s);
    expect(served).toEqual(valueSummaryFromRollup(await rollupOf("network", files("window")), all));
    expect(served).not.toBeNull();
    expect(s.log.files.every((key) => files("window").some((f) => f.key === key))).toBe(true);
  });

  it("every value section is served from rollups when value is covered", async () => {
    expect([...VALUE_ROLLUP_SECTIONS]).toEqual([...ALL_SECTIONS]);
    const sv = FIXTURES.securityValue;
    const s = fixtureSource([fixturePage(sv.files("raw"))], sv.buffers, { json: [], files: [] }, [fixturePage(sv.files("window"))]);
    const all = body({ sections: [...VALUE_ROLLUP_SECTIONS] });
    const served = await valueFromRollup("/api/value/summary", all, s);
    expect(served).not.toBeNull();
    expect(s.log.files.every((key) => sv.files("window").some((f) => f.key === key))).toBe(true);
    expect(served!.performance!.p99_latency_ms).not.toBeNull();
    expect(served!.rollup.approximate).toContain("performance.p99_latency_ms");
    expect(served!.io!.format_distribution!.length).toBeGreaterThan(1);
    expect(served!.io!.optimization_opportunities).toEqual([]);
    expect(served!.io!.image_request_count).toBe(0);
    expect(served!.io!.image_bandwidth_bytes).toBeNull();
    expect(served!.security!.waf_blocked).toBeNull();
    expect(served!.security!.waf_logged).toBeNull();
    expect(served!.security!.waf_passed).toBeNull();
    expect(served!.security!.threat_time_series).toEqual([]);
    expect(served!.bots!.verified_bots).toBe(1028);

    const full = await rollupOf("securityValue", sv.files("window"));
    for (const [alias, section] of [
      ["content_type", "io"],
      ["resp_header_content_type", "io"],
      ["waf_action", "security"],
      ["ngwaf_decision", "security"],
      ["bot_verified", "bots"],
      ["verified_bot", "bots"],
    ] as const) {
      const aliased = new Map([...full.rollup.fields, [alias, new Map([["x", 1]])]]);
      expect(valueSummaryFromRollup({ ...full, rollup: { ...full.rollup, fields: aliased } }, body({ sections: [section] })), alias)
        .toBeNull();
    }
  });

  it("leaves filters, other sections, unnamed sections and other routes to the raw scan", async () => {
    for (const params of [
      body({ filters: { pop: { values: ["IAD"], mode: "include" } } }),
      body({ custom_filters: { tenant: { values: ["a"], mode: "include" } } }),
      body({ sections: ["overview", "caching"], chart_interval: "1 hour" }),
      body({ sections: ["overview", "assets" as "overview"] }),
      body({ sections: undefined }),
      body({ sections: [] }),
      body({ start_time: undefined }),
    ]) {
      expect(valueRollupEligible("/api/value/summary", params) &&
        await valueFromRollup("/api/value/summary", params, source()), JSON.stringify(params)).toBeFalsy();
    }
    expect(valueRollupEligible("/api/value/summary", body({ filters: { pop: { values: [], mode: "include" } } }))).toBe(true);
    expect(valueRollupEligible("/api/value/other", body())).toBe(false);
  });

  it("serves filtered /api/value/summary overview from filtered_rollups for hour-aligned single low-card filters", async () => {
    const hour = FIXTURES.origin.files("hour")[0];
    const hourStart = Date.parse(hour.start);
    const t = new Date(hourStart);
    const sourceWith = (v2Requests: number | null, rawSize?: number) => fixtureSource(
      [fixturePage(rawSize === undefined ? FIXTURES.origin.files("raw") : FIXTURES.origin.files("raw").map((f) => ({ ...f, size: rawSize })))],
      { [hour.key]: summaryOf(v2Requests) },
      { json: [], files: [] },
      [fixturePage([hour])],
    );
    const summaryOf = (v2Requests: number | null) => parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["overview", "dim_totals", "filtered_rollups"], type: "STRING" },
        { name: "bucket", data: [t, t, t], type: "TIMESTAMP" },
        { name: "field", data: ["", "status", "status"], type: "STRING" },
        { name: "value", data: ["", "filtered_rollups", "200"], type: "STRING" },
        { name: "requests", data: [BigInt(100), BigInt(100), BigInt(80)], type: "INT64" },
        { name: "hit_requests", data: [null, null, BigInt(60)], type: "INT64" },
        { name: "miss_requests", data: [null, null, BigInt(15)], type: "INT64" },
        { name: "pass_requests", data: [null, null, BigInt(5)], type: "INT64" },
        { name: "error_requests", data: [null, null, BigInt(3)], type: "INT64" },
        ...(v2Requests === null
          ? []
          : [{ name: "cache_state_v2_requests", data: [BigInt(100), null, BigInt(v2Requests)], type: "INT64" as const }]),
        { name: "resp_bytes_sum", data: [BigInt(10000), null, BigInt(8000)], type: "INT64" },
        { name: "truncated", data: [null, false, null], type: "BOOLEAN" },
      ],
    });
    const reqBody = {
      start_time: hour.start,
      end_time: hour.end,
      sections: ["overview"] as ("overview" | "caching")[],
      filters: { status: { mode: "include", values: ["200"] } },
    };
    expect(valueRollupEligible("/api/value/summary", reqBody)).toBe(true);
    // Legacy cache_state_v2_requests fails acceptPart; when residual exceeds budget, returns null.
    const overBudget = 256 * 1024 * 1024 + 1;
    expect(await valueFromRollup("/api/value/summary", reqBody, sourceWith(79, overBudget))).toBeNull();
    expect(await valueFromRollup("/api/value/summary", reqBody, sourceWith(null, overBudget))).toBeNull();
    const served = await valueFromRollup("/api/value/summary", reqBody, sourceWith(80));
    expect(served).not.toBeNull();
    expect(served!.overview).toEqual({
      total_requests: 80,
      total_bandwidth_bytes: 8000,
      origin_offload_pct: 75,
      threats_blocked: null,
      cache_acceleration_factor: null,
      edge_hit_requests: 60,
      origin_requests: 23,
    });
    expect(served!.rollup.lower_bound).toEqual([]);

    expect(valueRollupEligible("/api/value/summary", { ...reqBody, start_time: new Date(hourStart + 60_000).toISOString() })).toBe(true);
    expect(valueRollupEligible("/api/value/summary", { ...reqBody, start_time: reqBody.end_time })).toBe(false);
    expect(valueRollupEligible("/api/value/summary", { ...reqBody, start_time: undefined })).toBe(false);
    expect(valueRollupEligible("/api/value/summary", { ...reqBody, sections: ["overview", "caching", "network"] })).toBe(true);
    expect(await valueFromRollup("/api/value/summary", { ...reqBody, sections: ["overview", "caching", "network"] }, sourceWith(80))).toBeNull();
    expect(await valueFromRollup("/api/value/summary", { ...reqBody, sections: ["caching"] }, sourceWith(80))).toBeNull();
    expect(await valueFromRollup("/api/value/summary", { ...reqBody, sections: ["network"] }, sourceWith(80))).toBeNull();
    expect(valueRollupEligible("/api/value/summary", { ...reqBody, sections: ["overview", "security"] })).toBe(false);
    expect(valueRollupEligible("/api/value/summary", { ...reqBody, custom_filters: { tenant: { mode: "include", values: ["a"] } } })).toBe(false);
  });

  it("matches raw queryValueSummary for +status:200 on overview, caching, and network via filtered_value", async () => {
    const startMs = Date.UTC(2027, 0, 15, 8, 0, 0);
    const endMs = startMs + HOUR;
    const dayMs = Date.UTC(2027, 0, 15, 0, 0, 0);
    const step0 = startMs;
    const step1 = startMs + 300_000;
    const marker = fixtureSourceMarker(["status", "cache", "edge", "resp_bytes", "elapsed", "proto", "tls", "is_ipv6", "sample_prob"], {
      completeProbability: true,
    });
    const rawRows = [
      { ts: step0 + 1_000, status: 200, cache: "HIT", edge: true, resp_bytes: 100, elapsed: 1_000, proto: "HTTP/3", tls: "TLSv1.3", is_ipv6: true },
      { ts: step0 + 2_000, status: 200, cache: "HIT-STALE", edge: false, resp_bytes: 200, elapsed: 3_000, proto: "h2", tls: "", is_ipv6: false },
      { ts: step0 + 3_000, status: 200, cache: "MISS-CLUSTER", edge: false, resp_bytes: 0, elapsed: 10_000, proto: "1.1", tls: "TLSv1.2", is_ipv6: true },
      { ts: step1 + 1_000, status: 200, cache: "PASS", edge: true, resp_bytes: null, elapsed: null, proto: "HTTP/1.0", tls: "", is_ipv6: false },
      { ts: step1 + 2_000, status: 200, cache: "ERROR", edge: true, resp_bytes: 50, elapsed: 500, proto: "-", tls: "TLSv1.3", is_ipv6: true },
      { ts: step1 + 3_000, status: 200, cache: "HIT-SYNTH", edge: true, resp_bytes: 25, elapsed: 200, proto: null, tls: "TLSv1.3", is_ipv6: false },
      { ts: step1 + 4_000, status: 404, cache: "MISS", edge: true, resp_bytes: 9_999, elapsed: 50_000, proto: "HTTP/2", tls: "TLSv1.3", is_ipv6: true },
    ];
    const rawBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rawRows.map((r) => new Date(r.ts)) },
        { name: "ts_ms", type: "INT64", data: rawRows.map((r) => BigInt(r.ts)) },
        { name: "status", type: "INT64", data: rawRows.map((r) => BigInt(r.status)) },
        { name: "cache", type: "STRING", data: rawRows.map((r) => r.cache) },
        { name: "edge", type: "BOOLEAN", data: rawRows.map((r) => r.edge) },
        { name: "resp_bytes", type: "INT64", data: rawRows.map((r) => (r.resp_bytes === null ? null : BigInt(r.resp_bytes))) },
        { name: "elapsed", type: "INT64", data: rawRows.map((r) => (r.elapsed === null ? null : BigInt(r.elapsed))) },
        { name: "proto", type: "STRING", data: rawRows.map((r) => r.proto) },
        { name: "tls", type: "STRING", data: rawRows.map((r) => r.tls) },
        { name: "is_ipv6", type: "BOOLEAN", data: rawRows.map((r) => r.is_ipv6) },
        { name: "sample_prob", type: "DOUBLE", data: rawRows.map(() => 1) },
        { name: "_fla_source_fields_v1", type: "STRING", data: rawRows.map(() => marker) },
      ],
    });
    const rawSuffix = `${Math.floor(startMs / 1000)}-${Math.floor(endMs / 1000)}-fv-n${rawRows.length}`;
    const rawKey = `processed/request/year=2027/month=01/day=15/hour=08/window=${rawSuffix}.parquet`;
    const hourName = `hour_bundle=08-c1-n${rawRows.length}-h${fnv1a64([`summary=${rawSuffix}.parquet`]).toString(16).padStart(16, "0")}.parquet`;
    const dayName = `day_bundle=c1-n${rawRows.length}-h${fnv1a64([hourName]).toString(16).padStart(16, "0")}.parquet`;
    const rawFile = { ...manifestEntry(rawKey, new Date(startMs).toISOString(), new Date(endMs).toISOString(), rawRows.length), size: rawBytes.byteLength };

    const engine = new ParquetEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile(rawKey, "fv-parity.parquet", rawBytes, undefined, undefined, "request", { deferView: true });
      await lease.publishView();
      const baseReq = {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        filters: { status: { mode: "include" as const, values: ["200"] } },
        sections: ["overview", "caching", "network"] as ("overview" | "caching" | "network")[],
        chart_interval: "1 day",
      };
      const want = await queryValueSummary({ ...baseReq, engine: lease.readContext() });

      type SummaryRow = {
        bundle: string;
        bucket: Date;
        field: string;
        value: string;
        requests: bigint;
        v2: bigint | null;
        bytes: bigint | null;
        count: bigint | null;
        esum: number | null;
        ecnt: bigint | null;
        truncated: boolean | null;
      };
      const buildSummary = (opts: {
        includeFv?: boolean;
        includeUnsampled?: boolean;
        truncatedFields?: ReadonlySet<string>;
        badV2Field?: string;
        dayBundle?: boolean;
      } = {}) => {
        const { includeFv = true, includeUnsampled = true, truncatedFields = new Set(), badV2Field } = opts;
        const rows: SummaryRow[] = [];
        const bkt = new Date(dayMs);
        const s0 = new Date(step0);
        const s1 = new Date(opts.dayBundle ? startMs : step1);
        rows.push({ bundle: "overview", bucket: new Date(startMs), field: "", value: "", requests: BigInt(7), v2: BigInt(7), bytes: null, count: null, esum: null, ecnt: null, truncated: null });
        if (includeUnsampled) {
          rows.push({ bundle: "dim_totals", bucket: new Date(startMs), field: "!sampling:unsampled_v2", value: "ins_source", requests: BigInt(0), v2: null, bytes: null, count: null, esum: null, ecnt: null, truncated: false });
        }
        if (includeFv) {
          const pushTotal = (field: string, reqs: number) =>
            rows.push({ bundle: "dim_totals", bucket: new Date(startMs), field, value: "filtered_value", requests: BigInt(reqs), v2: null, bytes: null, count: null, esum: null, ecnt: null, truncated: truncatedFields.has(field) });
          const pushFv = (field: string, at: Date, val: string, reqs: number, extra?: { bytes: number; count: number; esum: number; ecnt: number }) =>
            rows.push({
              bundle: "filtered_value",
              bucket: at,
              field,
              value: val,
              requests: BigInt(reqs),
              v2: BigInt(badV2Field === field ? reqs - 1 : reqs),
              bytes: extra ? BigInt(extra.bytes) : null,
              count: extra ? BigInt(extra.count) : null,
              esum: extra ? extra.esum : null,
              ecnt: extra ? BigInt(extra.ecnt) : null,
              truncated: null,
            });
          pushTotal("status:cache", 7);
          pushFv("status:cache", bkt, '["200","HIT"]', 2, { bytes: 300, count: 2, esum: 4_000, ecnt: 2 });
          pushFv("status:cache", bkt, '["200","MISS"]', 1, { bytes: 0, count: 1, esum: 10_000, ecnt: 1 });
          pushFv("status:cache", bkt, '["200","PASS"]', 1, { bytes: 0, count: 0, esum: 0, ecnt: 0 });
          pushFv("status:cache", bkt, '["200","ERROR"]', 1, { bytes: 50, count: 1, esum: 500, ecnt: 1 });
          pushFv("status:cache", bkt, '["200","SYNTH"]', 1, { bytes: 25, count: 1, esum: 200, ecnt: 1 });
          pushTotal("status:shield", 2);
          pushFv("status:shield", bkt, '["200","HIT"]', 1);
          pushFv("status:shield", bkt, '["200","MISS"]', 1);
          pushTotal("status:proto", 7);
          pushFv("status:proto", s0, '["200","HTTP/3"]', 1);
          pushFv("status:proto", s0, '["200","HTTP/2"]', 1);
          pushFv("status:proto", s0, '["200","HTTP/1.1"]', 1);
          pushFv("status:proto", s1, '["200","Other"]', 1);
          pushFv("status:proto", s1, '["200",""]', 2);
          pushTotal("status:tls", 7);
          pushFv("status:tls", bkt, '["200","true"]', 4);
          pushFv("status:tls", bkt, '["200","false"]', 2);
          pushTotal("status:is_ipv6", 7);
          pushFv("status:is_ipv6", bkt, '["200","true"]', 3);
          pushFv("status:is_ipv6", bkt, '["200","false"]', 3);
        }
        return parquetWriteBuffer({
          kvMetadata: [{ key: "flp_summary", value: "3" }],
          columnData: [
            { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
            { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket) },
            { name: "field", type: "STRING", data: rows.map((r) => r.field) },
            { name: "value", type: "STRING", data: rows.map((r) => r.value) },
            { name: "requests", type: "INT64", data: rows.map((r) => r.requests) },
            { name: "hit_requests", type: "INT64", data: rows.map(() => null) },
            { name: "miss_requests", type: "INT64", data: rows.map(() => null) },
            { name: "pass_requests", type: "INT64", data: rows.map(() => null) },
            { name: "error_requests", type: "INT64", data: rows.map(() => null) },
            { name: "cache_state_v2_requests", type: "INT64", data: rows.map((r) => r.v2) },
            { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => r.bytes) },
            { name: "count", type: "INT64", data: rows.map((r) => r.count) },
            { name: "elapsed_sum", type: "DOUBLE", data: rows.map((r) => r.esum) },
            { name: "elapsed_count", type: "INT64", data: rows.map((r) => r.ecnt) },
            { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          ],
        });
      };

      let fvSeq = 0;
      const makeSrc = (bytes: ArrayBuffer, key = `processed/summary_bundle/request/year=2027/month=01/day=15/${hourName}`) => {
        const sumFile = {
          ...manifestEntry(key, new Date(startMs).toISOString(), new Date(endMs).toISOString(), rawRows.length),
          size: bytes.byteLength,
          etag: `"fv-${++fvSeq}"`,
          kind: key.includes("/day_bundle=") ? ("day" as const) : ("hour" as const),
        };
        return fixtureSource([fixturePage([rawFile])], { [rawKey]: rawBytes, [key]: bytes }, { json: [], files: [] }, [fixturePage([sumFile])]);
      };

      const got = await valueFromRollup("/api/value/summary", baseReq, makeSrc(buildSummary()));
      expect(got).not.toBeNull();
      const { rollup: meta, ...sections } = got!;
      expect(sections).toEqual(want);
      expect(meta.lower_bound).toEqual([]);
      expect(sections.overview!.cache_acceleration_factor).toBe(5);
      expect(sections.caching!.bandwidth_saved_bytes).toBe(300);
      expect(sections.caching!.shield_effectiveness_pct).toBe(50);
      expect(sections.network!.http3_pct).toBe(16.7);
      expect(sections.network!.h2_pct).toBe(16.7);
      expect(sections.network!.tls_pct).toBe(66.7);
      expect(sections.network!.ipv6_pct).toBe(50);

      // Sub-day network series stays exact; sub-day caching falls back to raw.
      const net5mReq = { ...baseReq, sections: ["network"] as ("network")[], chart_interval: "5 minutes" };
      const wantNet5m = await queryValueSummary({ ...net5mReq, engine: lease.readContext() });
      const { rollup: _m5, ...gotNet5m } = (await valueFromRollup("/api/value/summary", net5mReq, makeSrc(buildSummary())))!;
      expect(gotNet5m).toEqual(wantNet5m);
      expect(await valueFromRollup("/api/value/summary", { ...baseReq, chart_interval: "1 hour" }, makeSrc(buildSummary()))).toBeNull();

      // Day bundle (1-hour step) cannot answer 5-minute protocol_time_series.
      expect(await valueFromRollup(
        "/api/value/summary",
        net5mReq,
        makeSrc(buildSummary({ dayBundle: true }), `processed/summary_bundle/request/year=2027/month=01/day=15/${dayName}`),
      )).toBeNull();

      // Absent filtered_value or truncated metric falls back to null; legacy cache_state_v2_requests replans via residual.
      expect(await valueFromRollup("/api/value/summary", baseReq, makeSrc(buildSummary({ includeFv: false })))).toBeNull();
      expect(await valueFromRollup("/api/value/summary", baseReq, makeSrc(buildSummary({ truncatedFields: new Set(["status:proto"]) })))).toBeNull();
      for (const badV2Field of ["status:cache", "status:shield"] as const) {
        const telemetry: RollupTelemetry[] = [];
        const badSrc = Object.assign(makeSrc(buildSummary({ badV2Field })), {
          onRollupTelemetry: (t: RollupTelemetry) => telemetry.push(t),
        });
        const recovered = await valueFromRollup("/api/value/summary", baseReq, badSrc);
        expect(recovered).not.toBeNull();
        const { rollup: _rm, ...recoveredSections } = recovered!;
        expect(recoveredSections).toEqual(want);
        expect(badSrc.log.files).toContain(rawKey);
        expect(telemetry[0]).toMatchObject({ rejectedCount: 1, replanCount: 1 });
      }

      // Without unsampled proof, ipv6_pct is null while other network metrics stay exact.
      const noProof = await valueFromRollup("/api/value/summary", baseReq, makeSrc(buildSummary({ includeUnsampled: false })));
      expect(noProof!.network!.ipv6_pct).toBeNull();
      expect(noProof!.network!.tls_pct).toBe(66.7);

      // Unmatched value with uncut filtered_value matches empty raw result.
      const emptyReq = { ...baseReq, filters: { status: { mode: "include" as const, values: ["418"] } } };
      const wantEmpty = await queryValueSummary({ ...emptyReq, engine: lease.readContext() });
      const { rollup: _me, ...gotEmpty } = (await valueFromRollup("/api/value/summary", emptyReq, makeSrc(buildSummary())))!;
      expect(gotEmpty).toEqual(wantEmpty);

      // Decoded rollup cache serialization preserves filteredValue.
      const decoded = (await decodeRollup(buildSummary(), 300_000, VALUE_FILTERED_SUMMARY_SPEC))!;
      const roundtripped = deserializeDecodedRollup(serializeDecodedRollup(decoded), VALUE_FILTERED_SUMMARY_SPEC)!;
      expect(roundtripped.filteredValue).toEqual(decoded.filteredValue);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it.each([
    ["proto", "bad-json"],
    ["tls", "bad-json"],
    ["is_ipv6", "bad-json"],
    ["proto", "bad-v2"],
    ["tls", "bad-v2"],
    ["is_ipv6", "bad-v2"],
  ] as const)(
    "rejects invalid filtered_value/%s (%s) via acceptPart when network is requested without colliding with overview-only cache",
    async (badMetric, mode) => {
      const startMs = Date.UTC(2027, 0, 16, 8, 0, 0);
      const endMs = startMs + HOUR;
      const dayMs = Date.UTC(2027, 0, 16, 0, 0, 0);
      const rawSuffix = `${Math.floor(startMs / 1000)}-${Math.floor(endMs / 1000)}-fv-rej-${badMetric}-${mode}-n1`;
      const rawKey = `processed/request/year=2027/month=01/day=16/hour=08/window=${rawSuffix}.parquet`;
      const hourName = `hour_bundle=08-c1-n1-h${fnv1a64([`summary=${rawSuffix}.parquet`]).toString(16).padStart(16, "0")}.parquet`;
      const sumKey = `processed/summary_bundle/request/year=2027/month=01/day=16/${hourName}`;
      const start = new Date(startMs);
      const day = new Date(dayMs);
      const mkRow = (
        bundle: string,
        bucket: Date,
        field: string,
        value: string,
        requests: number,
        v2: number | null,
        extra?: { bytes?: number; count?: number; esum?: number; ecnt?: number; truncated?: boolean },
      ) => ({
        bundle,
        bucket,
        field,
        value,
        requests: BigInt(requests),
        v2: v2 === null ? null : BigInt(v2),
        bytes: extra?.bytes === undefined ? null : BigInt(extra.bytes),
        count: extra?.count === undefined ? null : BigInt(extra.count),
        esum: extra?.esum ?? null,
        ecnt: extra?.ecnt === undefined ? null : BigInt(extra.ecnt),
        truncated: extra?.truncated ?? null,
      });
      const rows = [
        mkRow("overview", start, "", "", 1, 1),
        mkRow("dim_totals", start, "!sampling:unsampled_v2", "ins_source", 0, null, { truncated: false }),
        mkRow("dim_totals", start, "status:cache", "filtered_value", 1, null, { truncated: false }),
        mkRow("filtered_value", day, "status:cache", '["200","HIT"]', 1, 1, { bytes: 100, count: 1, esum: 1_000, ecnt: 1 }),
        ...(["proto", "tls", "is_ipv6"] as const).flatMap((metric) => {
          const dimVal = metric === "proto" ? "HTTP/2" : "true";
          const field = `status:${metric}`;
          const invalid = metric === badMetric;
          return [
            mkRow("dim_totals", start, field, "filtered_value", 1, null, { truncated: false }),
            mkRow(
              "filtered_value",
              day,
              field,
              invalid && mode === "bad-json" ? "{bad-json" : `["200","${dimVal}"]`,
              1,
              invalid && mode === "bad-v2" ? 0 : 1,
            ),
          ];
        }),
      ];
      const sumBytes = parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "requests", type: "INT64", data: rows.map((r) => r.requests) },
          { name: "hit_requests", type: "INT64", data: rows.map(() => null) },
          { name: "miss_requests", type: "INT64", data: rows.map(() => null) },
          { name: "pass_requests", type: "INT64", data: rows.map(() => null) },
          { name: "error_requests", type: "INT64", data: rows.map(() => null) },
          { name: "cache_state_v2_requests", type: "INT64", data: rows.map((r) => r.v2) },
          { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => r.bytes) },
          { name: "count", type: "INT64", data: rows.map((r) => r.count) },
          { name: "elapsed_sum", type: "DOUBLE", data: rows.map((r) => r.esum) },
          { name: "elapsed_count", type: "INT64", data: rows.map((r) => r.ecnt) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        ],
      });
      const rawBytes = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [start] },
          { name: "status", type: "INT64", data: [BigInt(200)] },
          { name: "cache", type: "STRING", data: ["HIT"] },
          { name: "edge", type: "BOOLEAN", data: [true] },
          { name: "resp_bytes", type: "INT64", data: [BigInt(100)] },
          { name: "elapsed", type: "INT64", data: [BigInt(1_000)] },
          { name: "proto", type: "STRING", data: ["HTTP/2"] },
          { name: "tls", type: "STRING", data: ["TLSv1.3"] },
          { name: "is_ipv6", type: "BOOLEAN", data: [true] },
          { name: "sample_prob", type: "DOUBLE", data: [1] },
          {
            name: "_fla_source_fields_v1",
            type: "STRING",
            data: [fixtureSourceMarker(["status", "cache", "edge", "resp_bytes", "elapsed", "proto", "tls", "is_ipv6", "sample_prob"], { completeProbability: true })],
          },
        ],
      });
      const rawFile = { ...manifestEntry(rawKey, start.toISOString(), new Date(endMs).toISOString(), 1), size: rawBytes.byteLength };
      const sumFile = {
        ...manifestEntry(sumKey, start.toISOString(), new Date(endMs).toISOString(), 1),
        size: sumBytes.byteLength,
        etag: `"fv-rej-${badMetric}-${mode}"`,
        kind: "hour" as const,
      };
      const telemetry: RollupTelemetry[] = [];
      const src = Object.assign(
        fixtureSource([fixturePage([rawFile])], { [sumKey]: sumBytes, [rawKey]: rawBytes }, { json: [], files: [] }, [fixturePage([sumFile])]),
        { onRollupTelemetry: (t: RollupTelemetry) => telemetry.push(t) },
      );
      const base = {
        start_time: start.toISOString(),
        end_time: new Date(endMs).toISOString(),
        filters: { status: { mode: "include" as const, values: ["200"] } },
        chart_interval: "1 day",
      };

      const ov = await valueFromRollup("/api/value/summary", { ...base, sections: ["overview"] }, src);
      expect(ov?.overview?.total_requests).toBe(1);
      expect(telemetry[0]).toMatchObject({ rejectedCount: 0, replanCount: 0 });

      const ovNet = await valueFromRollup("/api/value/summary", { ...base, sections: ["overview", "network"] }, src);
      expect(ovNet?.overview?.total_requests).toBe(1);
      expect(ovNet?.network?.total_requests).toBe(1);
      expect(telemetry[1]).toMatchObject({ rejectedCount: 1, replanCount: 1 });
      expect(src.log.files).toContain(rawKey);

      const net = await valueFromRollup("/api/value/summary", { ...base, sections: ["network"] }, src);
      expect(net?.network?.total_requests).toBe(1);
      expect(telemetry[2]).toMatchObject({ rejectedCount: 1, replanCount: 1 });
    },
  );

  it("reads overview.threats_blocked and UA bots from rollups when waf/ua are logged, leaving active waf security to raw scan", async () => {
    const net = FIXTURES.network;
    const windowFiles = net.files("window");
    const editedBuffers: Record<string, ArrayBuffer> = { ...net.buffers };
    const editedWindows = await Promise.all(windowFiles.map(async (f, idx) => {
      const bytes = await editSummaryRows(net.buffers[f.key], (rows) => {
        const next = rows.map((row) =>
          row.bundle === "overview" ? { ...row, threats_blocked: BigInt(idx === 0 ? 7 : 0) } : { ...row },
        );
        const bucket = rows.find((row) => row.bundle === "overview")?.bucket ?? BigInt(T0 * 1000);
        next.push(
          { bundle: "all_fields", bucket, field: "waf", value: "true", count: BigInt(7) },
          { bundle: "all_fields", bucket, field: "waf", value: "false", count: BigInt(10) },
          { bundle: "all_fields", bucket, field: "ua", value: "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", count: BigInt(5) },
          { bundle: "all_fields", bucket, field: "ua", value: "Mozilla/5.0", count: BigInt(20) },
        );
        return next;
      });
      editedBuffers[f.key] = bytes;
      return { ...f, size: bytes.byteLength };
    }));
    const src = fixtureSource([fixturePage(net.files("raw"))], editedBuffers, { json: [], files: [] }, [fixturePage(editedWindows)]);

    const ov = await valueFromRollup("/api/value/summary", body({ sections: ["overview"] }), src);
    expect(ov?.overview?.threats_blocked).toBe(7);

    const bots = await valueFromRollup("/api/value/summary", body({ sections: ["bots"] }), src);
    expect(bots?.bots).toMatchObject({
      bot_requests: 40,
      top_bots: [{ name: "Google Crawler", count: 40 }],
    });

    const sec = await valueFromRollup("/api/value/summary", body({ sections: ["security"] }), src);
    expect(sec).toBeNull();
  });

  it("scopes value summary spec columns to only their owning row groups", () => {
    expect([...(VALUE_SUMMARY_SPEC.only.get("elapsed_hist") ?? [])]).toEqual(["series5"]);
    expect([...(VALUE_SUMMARY_SPEC.only.get("io_in_sum") ?? [])]).toEqual(["value"]);
    expect([...(VALUE_SUMMARY_SPEC.only.get("total_bandwidth_bytes") ?? [])]).toEqual(["overview"]);
    expect([...(VALUE_SUMMARY_SPEC.only.get("count") ?? [])].sort()).toEqual(["all_fields", "value"]);
    expect([...(VALUE_FILTERED_SUMMARY_SPEC.only.get("requests") ?? [])]).toEqual(["filtered_rollups", "filtered_value"]);
    expect([...(VALUE_FILTERED_SUMMARY_SPEC.only.get("resp_bytes_sum") ?? [])]).toEqual(["filtered_rollups", "filtered_value"]);
    expect([...(VALUE_FILTERED_SUMMARY_SPEC.only.get("count") ?? [])]).toEqual(["filtered_value"]);
    expect([...(VALUE_FILTERED_SUMMARY_SPEC.only.get("elapsed_sum") ?? [])]).toEqual(["filtered_value"]);
    expect([...(VALUE_FILTERED_SUMMARY_SPEC.only.get("elapsed_count") ?? [])]).toEqual(["filtered_value"]);
    expect(VALUE_FILTERED_SUMMARY_SPEC.groups.has("filtered_value")).toBe(true);
    expect([...(VALUE_FILTERED_SUMMARY_SPEC.fields?.get("ins_source") ?? [])]).toEqual(["!sampling:unsampled_v2"]);
    expect(VALUE_FILTERED_SUMMARY_SPEC.wholeBelowBytes).toBe(512 * 1024);
    expect(VALUE_SUMMARY_SPEC.groups.has("assets")).toBe(true);
    expect([...(VALUE_SUMMARY_SPEC.only.get("resp_bytes_sum") ?? [])]).toContain("assets");
    expect([...(VALUE_SUMMARY_SPEC.only.get("requests") ?? [])].sort()).toEqual(["assets", "bins", "overview", "series5", "value"]);
    expect([...(VALUE_SUMMARY_SPEC.only.get("requests") ?? [])]).not.toContain("dim_totals");
    expect(VALUE_SUMMARY_SPEC.wholeBelowBytes).toBe(512 * 1024);
    expect([...(VALUE_SUMMARY_SPEC.fields?.get("series5") ?? [])].sort()).toEqual(["overall", "proto"]);
    expect([...(VALUE_SUMMARY_SPEC.fields?.get("bins") ?? [])]).toEqual(["verified_bot"]);
    expect(VALUE_SUMMARY_SPEC.fields?.get("all_fields")?.has("ua")).toBe(true);

    expect(VALUE_SUMMARY_TAB_SPEC.columns.has("elapsed_hist")).toBe(false);
    expect(VALUE_SUMMARY_TAB_SPEC.groups.has("bins")).toBe(false);
    expect(VALUE_SUMMARY_TAB_SPEC.groups.has("assets")).toBe(false);
    expect([...(VALUE_SUMMARY_TAB_SPEC.only.get("requests") ?? [])].sort()).toEqual(["overview", "series5", "value"]);
    expect([...(VALUE_SUMMARY_TAB_SPEC.only.get("resp_bytes_sum") ?? [])].sort()).toEqual(["series5", "value"]);
    expect(VALUE_SUMMARY_TAB_SPEC.wholeBelowBytes).toBe(512 * 1024);
    expect(VALUE_SUMMARY_TAB_SPEC.fields?.get("all_fields")?.has("ua")).toBe(false);
    for (const trimmed of [
      "content_type", "resp_header_content_type", "bot_verified", "verified_bot",
      "ngwaf_bot_name", "bot_category", "is_bot", "ofmt", "ifmt", "io_output_format",
    ]) {
      expect(VALUE_SUMMARY_TAB_SPEC.fields?.get("all_fields")?.has(trimmed), trimmed).toBe(false);
    }
    for (const kept of [
      "cache_status", "resp_body_size", "resp_body_bytes", "time_elapsed_usec",
      "protocol", "is_ssl", "tls_version", "ipv6", "waf_action", "ngwaf_decision",
      "fastly_is_shield", "is_shield", "waf", "cache", "proto", "tls", "is_ipv6",
    ]) {
      expect(VALUE_SUMMARY_TAB_SPEC.fields?.get("all_fields")?.has(kept), kept).toBe(true);
    }
    expect([...(VALUE_SUMMARY_TAB_SPEC.fields?.get("value") ?? [])].sort()).toEqual(["cache", "shield"]);
  });

  it("FV-07: falls back io section to raw scan when rollup.assets has Images or is truncated", async () => {
    const sv = await rollupOf("securityValue", FIXTURES.securityValue.files("window"));
    const withAssets = (assets: Map<string, { requests: number; respBytes: number; ttfbSum: number; originWaitSum: number; originRequests: number }>) => ({
      ...sv,
      rollup: { ...sv.rollup, assets },
    });
    expect(
      valueSummaryFromRollup(
        withAssets(new Map([['["Images","HIT","uncompressed",0,0]', { requests: 1, respBytes: 500, ttfbSum: 1, originWaitSum: 0, originRequests: 0 }]])),
        body({ sections: ["io"] }),
      ),
    ).toBeNull();
    expect(
      valueSummaryFromRollup(
        { ...sv, rollup: { ...sv.rollup, truncated: new Set([...sv.rollup.truncated, "assets/asset"]) } },
        body({ sections: ["io"] }),
      ),
    ).toBeNull();
    const zeroImages = valueSummaryFromRollup(
      withAssets(new Map([['["Images","HIT","uncompressed",0,0]', { requests: 0, respBytes: 0, ttfbSum: 0, originWaitSum: 0, originRequests: 0 }]])),
      body({ sections: ["io"] }),
    );
    expect(zeroImages?.io?.image_request_count).toBe(0);
    expect(zeroImages?.io?.image_bandwidth_bytes).toBeNull();
  });

  it("preserves observed zero IO transforms in totals and daily buckets", async () => {
    const result = await rollupOf("securityValue", FIXTURES.securityValue.files("window"));
    const days = new Set<number>();
    for (const values of result.rollup.value?.get("cache")?.values() ?? []) {
      for (const day of values.keys()) days.add(day);
    }
    const zero = (): RollupValue => ({
      requests: 0,
      respBytes: 0,
      bytesCount: 0,
      elapsedSum: 0,
      elapsedCount: 0,
      ioIn: 0,
      ioOut: 0,
      ratioSum: 0,
      ratioCount: 0,
      cacheV2Requests: 0,
    });
    result.rollup.value?.set("io", new Map([["false", new Map([...days].map((day) => [day, zero()]))]]));
    result.rollup.value?.set("io_both", new Map([["", new Map([...days].map((day) => [day, zero()]))]]));
    const out = valueSummaryFromRollup(result, body({ sections: ["io"] }))!;
    expect(out.io?.io_transforms).toBe(0);
    expect(out.io?.io_pct_of_traffic).toBe(0);
    expect(out.io?.io_time_series).toEqual(
      [...days].sort().map((day) => ({ time: new Date(day).toISOString(), value: 0 })),
    );
  });

  it("serves Summary-tab sections when non-Summary-tab raw aliases such as content_type are present", async () => {
    const net = FIXTURES.network;
    const result = await rollupOf("network", net.files("window"));
    const nonSummaryAliases = [
      "content_type", "resp_header_content_type", "bot_verified", "verified_bot",
      "ngwaf_bot_name", "bot_category", "is_bot", "ofmt", "ifmt",
    ];
    const aliased = new Map([
      ...result.rollup.fields,
      ...nonSummaryAliases.map((alias) => [alias, new Map([["text/html", 1]])] as const),
    ]);
    const tab = valueSummaryFromRollup(
      { ...result, rollup: { ...result.rollup, fields: aliased } },
      body({ sections: ["overview", "caching", "network"] }),
    );
    expect(tab).not.toBeNull();
    expect(tab!.overview!.total_requests).toBeGreaterThan(0);

    // Also verify end-to-end through valueFromRollup when summary Parquet carries all_fields/content_type.
    const editedBuffers: Record<string, ArrayBuffer> = { ...net.buffers };
    const editedWindows = await Promise.all(net.files("window").map(async (f) => {
      const bytes = await editSummaryRows(net.buffers[f.key], (rows) => {
        const bucket = rows.find((row) => row.bundle === "overview")?.bucket ?? BigInt(T0 * 1000);
        return [
          ...rows,
          { bundle: "all_fields", bucket, field: "content_type", value: "text/html", count: BigInt(10) },
        ];
      });
      editedBuffers[f.key] = bytes;
      return { ...f, size: bytes.byteLength };
    }));
    const src = fixtureSource([fixturePage(net.files("raw"))], editedBuffers, { json: [], files: [] }, [fixturePage(editedWindows)]);
    const servedTab = await valueFromRollup("/api/value/summary", body({ sections: ["overview", "caching", "network"] }), src);
    expect(servedTab).not.toBeNull();
    expect(servedTab!.overview!.total_requests).toBeGreaterThan(0);
    const servedIo = await valueFromRollup("/api/value/summary", body({ sections: ["io"] }), src);
    expect(servedIo).toBeNull();
  });

  it("uses VALUE_SUMMARY_TAB_SPEC by default for unfiltered Summary-tab section subsets", async () => {
    const net = FIXTURES.network;
    const windowFiles = net.files("window");
    const editedBuffers: Record<string, ArrayBuffer> = { ...net.buffers };
    const editedWindows = await Promise.all(windowFiles.map(async (f) => {
      const bytes = await editSummaryRows(net.buffers[f.key], (rows) => {
        const bucket = rows.find((row) => row.bundle === "overview")?.bucket ?? BigInt(T0 * 1000);
        return [
          ...rows,
          { bundle: "all_fields", bucket, field: "ua", value: "Mozilla/5.0", count: BigInt(10) },
          { bundle: "assets", bucket, field: "asset", value: '["Images","HIT","uncompressed",0,0]', requests: BigInt(5), resp_bytes_sum: BigInt(1000) },
        ];
      });
      editedBuffers[f.key] = bytes;
      return { ...f, size: bytes.byteLength };
    }));
    const src = fixtureSource([fixturePage(net.files("raw"))], editedBuffers, { json: [], files: [] }, [fixturePage(editedWindows)]);
    const tabRes = await valueFromRollup("/api/value/summary", body({ sections: ["overview", "caching", "network"] }), src);
    expect(tabRes?.overview?.total_requests).toBeGreaterThan(0);
    const ioRes = await valueFromRollup("/api/value/summary", body({ sections: ["io"] }), src);
    expect(ioRes).toBeNull();
  });

  it("rolls up unsummarized tail raw files via VALUE_SUMMARY_TAB_RESIDUAL to match full summaries", async () => {
    const net = FIXTURES.network;
    const allWindows = net.files("window");
    const req = body({ sections: ["overview", "caching", "network"] });
    const fullSource = fixtureSource(
      [fixturePage(net.files("raw"))],
      net.buffers,
      { json: [], files: [] },
      [fixturePage(allWindows)],
    );
    const full = await valueFromRollup("/api/value/summary", req, fullSource);
    expect(full).not.toBeNull();
    // Drop the last two window summaries so their raw files must be rolled up via VALUE_SUMMARY_TAB_RESIDUAL.
    const partialSource = fixtureSource(
      [fixturePage(net.files("raw"))],
      net.buffers,
      { json: [], files: [] },
      [fixturePage(allWindows.slice(0, -2))],
    );
    const partial = await valueFromRollup("/api/value/summary", req, partialSource);
    expect(partial).not.toBeNull();
    expect(partial!.overview).toEqual(full!.overview);
    expect(partial!.caching).toEqual(full!.caching);
    expect(partial!.network).toEqual(full!.network);
  });

  it("counts threats_blocked in VALUE_SUMMARY_TAB_RESIDUAL only when waf is true and waf_resp is 406", async () => {
    const { VALUE_SUMMARY_TAB_RESIDUAL } = await import("./value-residual");
    const ts = BigInt(T0 + 60_000);
    const bytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(Number(ts)), new Date(Number(ts) + 1000), new Date(Number(ts) + 2000)] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(100), BigInt(200), BigInt(300)] },
        { name: "elapsed", type: "INT64", data: [BigInt(10), BigInt(20), BigInt(30)] },
        { name: "edge", type: "BOOLEAN", data: [true, true, true] },
        { name: "cache", type: "STRING", data: ["MISS", "MISS", "HIT"] },
        { name: "proto", type: "STRING", data: ["HTTP/1.1", "HTTP/1.1", "HTTP/1.1"] },
        { name: "waf", type: "BOOLEAN", data: [true, true, false] },
        { name: "waf_resp", type: "INT64", data: [BigInt(406), BigInt(200), BigInt(200)] },
      ],
    });
    const acc = VALUE_SUMMARY_TAB_RESIDUAL.accumulate(T0, T1);
    await acc.add(bytes);
    const res = acc.finish();
    expect(res.overview?.requests).toBe(3);
    expect(res.overview?.threatsBlocked).toBe(1);
  });

  it("serves minute-aligned 24h +status:200 from interior hour bundles plus head/tail residuals without reading interior raw files", async () => {
    const startMs = Date.UTC(2026, 11, 24, 22, 17, 0);
    const endMs = startMs + 24 * HOUR;
    const firstWholeHour = Date.UTC(2026, 11, 24, 23, 0, 0);
    const marker = fixtureSourceMarker(
      ["status", "cache", "edge", "resp_bytes", "elapsed", "proto", "tls", "is_ipv6", "sample_prob"],
      { completeProbability: true },
    );
    type Row = {
      ts: number;
      status: number;
      cache: string;
      edge: boolean;
      resp_bytes: number | null;
      elapsed: number | null;
      proto: string | null;
      tls: string | null;
      is_ipv6: boolean | null;
    };
    const writeRaw = (rows: Row[]) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
        { name: "ts_ms", type: "INT64", data: rows.map((r) => BigInt(r.ts)) },
        { name: "status", type: "INT64", data: rows.map((r) => BigInt(r.status)) },
        { name: "cache", type: "STRING", data: rows.map((r) => r.cache) },
        { name: "edge", type: "BOOLEAN", data: rows.map((r) => r.edge) },
        { name: "resp_bytes", type: "INT64", data: rows.map((r) => (r.resp_bytes === null ? null : BigInt(r.resp_bytes))) },
        { name: "elapsed", type: "INT64", data: rows.map((r) => (r.elapsed === null ? null : BigInt(r.elapsed))) },
        { name: "proto", type: "STRING", data: rows.map((r) => r.proto) },
        { name: "tls", type: "STRING", data: rows.map((r) => r.tls) },
        { name: "is_ipv6", type: "BOOLEAN", data: rows.map((r) => r.is_ipv6) },
        { name: "sample_prob", type: "DOUBLE", data: rows.map(() => 1) },
        { name: "_fla_source_fields_v1", type: "STRING", data: rows.map(() => marker) },
      ],
    });
    const writeHourSummary = (hourStartMs: number, rows: Row[]) => {
      const dayMs = Math.floor(hourStartMs / (24 * HOUR)) * 24 * HOUR;
      const bkt = new Date(dayMs);
      const start = new Date(hourStartMs);
      const matched = rows.filter((r) => r.status === 200);
      const byCache = new Map<string, { reqs: number; bytes: number; bcnt: number; esum: number; ecnt: number; hit: number; miss: number; pass: number; err: number }>();
      const byShield = new Map<string, number>();
      const byProto = new Map<string, number>();
      const byTls = new Map<string, number>();
      const byIp6 = new Map<string, number>();
      const clsOf = (c: string) =>
        c.startsWith("HIT") ? "HIT" : c.startsWith("MISS") ? "MISS" : c === "PASS" ? "PASS" : "OTHER";
      for (const r of matched) {
        const cls = clsOf(r.cache);
        const cur = byCache.get(cls) ?? { reqs: 0, bytes: 0, bcnt: 0, esum: 0, ecnt: 0, hit: 0, miss: 0, pass: 0, err: 0 };
        cur.reqs += 1;
        if (r.resp_bytes !== null) { cur.bytes += r.resp_bytes; cur.bcnt += 1; }
        if (r.elapsed !== null) { cur.esum += r.elapsed; cur.ecnt += 1; }
        if (cls === "HIT") cur.hit += 1;
        if (cls === "MISS") cur.miss += 1;
        if (cls === "PASS") cur.pass += 1;
        byCache.set(cls, cur);
        if (!r.edge) byShield.set(cls, (byShield.get(cls) ?? 0) + 1);
        const step = Math.floor(r.ts / 300_000) * 300_000;
        const p = !r.proto || r.proto.trim() === "" || r.proto.trim() === "-" ? "" : r.proto;
        const pk = `${step}\0${p}`;
        byProto.set(pk, (byProto.get(pk) ?? 0) + 1);
        if (r.tls !== null) {
          const tv = r.tls === "" ? "false" : r.tls.trim() === "-" ? null : "true";
          if (tv) byTls.set(tv, (byTls.get(tv) ?? 0) + 1);
        }
        if (r.is_ipv6 !== null) {
          const iv = r.is_ipv6 ? "true" : "false";
          byIp6.set(iv, (byIp6.get(iv) ?? 0) + 1);
        }
      }
      const sRows: Array<{
        bundle: string; bucket: Date; field: string; value: string; reqs: number;
        hit: number | null; miss: number | null; pass: number | null; err: number | null;
        v2: number | null; bytes: number | null; count: number | null; esum: number | null; ecnt: number | null; trunc: boolean | null;
      }> = [
        { bundle: "overview", bucket: start, field: "", value: "", reqs: rows.length, hit: null, miss: null, pass: null, err: null, v2: rows.length, bytes: null, count: null, esum: null, ecnt: null, trunc: null },
        { bundle: "dim_totals", bucket: start, field: "!sampling:unsampled_v2", value: "ins_source", reqs: 0, hit: null, miss: null, pass: null, err: null, v2: null, bytes: null, count: null, esum: null, ecnt: null, trunc: false },
        { bundle: "dim_totals", bucket: start, field: "status", value: "filtered_rollups", reqs: rows.length, hit: null, miss: null, pass: null, err: null, v2: null, bytes: null, count: null, esum: null, ecnt: null, trunc: false },
        {
          bundle: "filtered_rollups", bucket: start, field: "status", value: "200", reqs: matched.length,
          hit: [...byCache.values()].reduce((n, v) => n + v.hit, 0),
          miss: [...byCache.values()].reduce((n, v) => n + v.miss, 0),
          pass: [...byCache.values()].reduce((n, v) => n + v.pass, 0),
          err: 0, v2: matched.length,
          bytes: [...byCache.values()].reduce((n, v) => n + v.bytes, 0),
          count: matched.length, esum: null, ecnt: null, trunc: null,
        },
      ];
      for (const metric of ["cache", "shield", "proto", "tls", "is_ipv6"]) {
        sRows.push({ bundle: "dim_totals", bucket: start, field: `status:${metric}`, value: "filtered_value", reqs: rows.length, hit: null, miss: null, pass: null, err: null, v2: null, bytes: null, count: null, esum: null, ecnt: null, trunc: false });
      }
      for (const [cls, v] of byCache) {
        sRows.push({ bundle: "filtered_value", bucket: bkt, field: "status:cache", value: JSON.stringify(["200", cls]), reqs: v.reqs, hit: null, miss: null, pass: null, err: null, v2: v.reqs, bytes: v.bytes, count: v.bcnt, esum: v.esum, ecnt: v.ecnt, trunc: null });
      }
      for (const [cls, n] of byShield) {
        sRows.push({ bundle: "filtered_value", bucket: bkt, field: "status:shield", value: JSON.stringify(["200", cls]), reqs: n, hit: null, miss: null, pass: null, err: null, v2: n, bytes: null, count: null, esum: null, ecnt: null, trunc: null });
      }
      for (const [pk, n] of byProto) {
        const [stepStr, protoVal] = pk.split("\0");
        sRows.push({ bundle: "filtered_value", bucket: new Date(Number(stepStr)), field: "status:proto", value: JSON.stringify(["200", protoVal]), reqs: n, hit: null, miss: null, pass: null, err: null, v2: n, bytes: null, count: null, esum: null, ecnt: null, trunc: null });
      }
      for (const [tv, n] of byTls) {
        sRows.push({ bundle: "filtered_value", bucket: bkt, field: "status:tls", value: JSON.stringify(["200", tv]), reqs: n, hit: null, miss: null, pass: null, err: null, v2: n, bytes: null, count: null, esum: null, ecnt: null, trunc: null });
      }
      for (const [iv, n] of byIp6) {
        sRows.push({ bundle: "filtered_value", bucket: bkt, field: "status:is_ipv6", value: JSON.stringify(["200", iv]), reqs: n, hit: null, miss: null, pass: null, err: null, v2: n, bytes: null, count: null, esum: null, ecnt: null, trunc: null });
      }
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: sRows.map((r) => r.bundle) },
          { name: "bucket", type: "TIMESTAMP", data: sRows.map((r) => r.bucket) },
          { name: "field", type: "STRING", data: sRows.map((r) => r.field) },
          { name: "value", type: "STRING", data: sRows.map((r) => r.value) },
          { name: "requests", type: "INT64", data: sRows.map((r) => BigInt(r.reqs)) },
          { name: "hit_requests", type: "INT64", data: sRows.map((r) => (r.hit === null ? null : BigInt(r.hit))) },
          { name: "miss_requests", type: "INT64", data: sRows.map((r) => (r.miss === null ? null : BigInt(r.miss))) },
          { name: "pass_requests", type: "INT64", data: sRows.map((r) => (r.pass === null ? null : BigInt(r.pass))) },
          { name: "error_requests", type: "INT64", data: sRows.map((r) => (r.err === null ? null : BigInt(r.err))) },
          { name: "cache_state_v2_requests", type: "INT64", data: sRows.map((r) => (r.v2 === null ? null : BigInt(r.v2))) },
          { name: "resp_bytes_sum", type: "INT64", data: sRows.map((r) => (r.bytes === null ? null : BigInt(r.bytes))) },
          { name: "count", type: "INT64", data: sRows.map((r) => (r.count === null ? null : BigInt(r.count))) },
          { name: "elapsed_sum", type: "DOUBLE", data: sRows.map((r) => r.esum) },
          { name: "elapsed_count", type: "INT64", data: sRows.map((r) => (r.ecnt === null ? null : BigInt(r.ecnt))) },
          { name: "truncated", type: "BOOLEAN", data: sRows.map((r) => r.trunc) },
        ],
      });
    };

    const rawFiles: ManifestFile[] = [];
    const sumFiles: ManifestFile[] = [];
    const buffers: Record<string, ArrayBuffer> = {};
    const allRawRows: Row[] = [];
    const interiorRawKeys = new Set<string>();
    const pad2 = (n: number) => String(n).padStart(2, "0");
    const hourPath = (ms: number) => {
      const d = new Date(ms);
      return `year=${d.getUTCFullYear()}/month=${pad2(d.getUTCMonth() + 1)}/day=${pad2(d.getUTCDate())}`;
    };

    // Head partial hour [22:00, 23:00): includes row before 22:17 (must be excluded) and after 22:17 (must be included).
    const headStart = Date.UTC(2026, 11, 24, 22, 0, 0);
    const headRows: Row[] = [
      { ts: headStart + 5 * 60_000, status: 200, cache: "HIT", edge: true, resp_bytes: 99_999, elapsed: 5_000, proto: "HTTP/3", tls: "TLSv1.3", is_ipv6: true },
      { ts: headStart + 20 * 60_000, status: 200, cache: "HIT", edge: false, resp_bytes: 400, elapsed: 2_000, proto: "HTTP/3", tls: "TLSv1.3", is_ipv6: true },
      { ts: headStart + 35 * 60_000, status: 404, cache: "MISS", edge: true, resp_bytes: 7_777, elapsed: 9_000, proto: "HTTP/2", tls: "TLSv1.3", is_ipv6: false },
    ];
    const headSuffix = `${Math.floor(headStart / 1000)}-${Math.floor((headStart + HOUR) / 1000)}-head-n${headRows.length}`;
    const headKey = `processed/request/${hourPath(headStart)}/hour=22/window=${headSuffix}.parquet`;
    const headBytes = writeRaw(headRows);
    rawFiles.push({ ...manifestEntry(headKey, new Date(headStart).toISOString(), new Date(headStart + HOUR).toISOString(), headRows.length), size: headBytes.byteLength });
    buffers[headKey] = headBytes;
    allRawRows.push(...headRows);

    // 23 closed interior hours covered by hour_bundles.
    for (let h = 0; h < 23; h++) {
      const hStart = firstWholeHour + h * HOUR;
      const hEnd = hStart + HOUR;
      const hh = pad2(new Date(hStart).getUTCHours());
      const rows: Row[] = [
        { ts: hStart + 60_000, status: 200, cache: h % 2 === 0 ? "HIT" : "MISS", edge: h % 3 !== 0, resp_bytes: 100 + h, elapsed: h % 2 === 0 ? 1_000 : 4_000, proto: h % 2 === 0 ? "HTTP/2" : "HTTP/3", tls: "TLSv1.3", is_ipv6: h % 2 === 0 },
        { ts: hStart + 120_000, status: 500, cache: "MISS", edge: true, resp_bytes: 500, elapsed: 20_000, proto: "HTTP/1.1", tls: "", is_ipv6: false },
      ];
      const suffix = `${Math.floor(hStart / 1000)}-${Math.floor(hEnd / 1000)}-h${h}-n${rows.length}`;
      const rKey = `processed/request/${hourPath(hStart)}/hour=${hh}/window=${suffix}.parquet`;
      const sName = `hour_bundle=${hh}-c1-n${rows.length}-h${fnv1a64([`summary=${suffix}.parquet`]).toString(16).padStart(16, "0")}.parquet`;
      const sKey = `processed/summary_bundle/request/${hourPath(hStart)}/${sName}`;
      const rBytes = writeRaw(rows);
      const sBytes = writeHourSummary(hStart, rows);
      rawFiles.push({ ...manifestEntry(rKey, new Date(hStart).toISOString(), new Date(hEnd).toISOString(), rows.length), size: rBytes.byteLength });
      sumFiles.push({ ...manifestEntry(sKey, new Date(hStart).toISOString(), new Date(hEnd).toISOString(), rows.length), size: sBytes.byteLength, etag: `"h-${h}"`, kind: "hour" });
      buffers[rKey] = rBytes;
      buffers[sKey] = sBytes;
      interiorRawKeys.add(rKey);
      allRawRows.push(...rows);
    }

    // Open tail hour [22:00, 22:20): includes rows before 22:17 (included) and after 22:17 (excluded), NO summary file.
    const tailStart = Date.UTC(2026, 11, 25, 22, 0, 0);
    const tailRows: Row[] = [
      { ts: tailStart + 10 * 60_000, status: 200, cache: "MISS", edge: false, resp_bytes: 250, elapsed: 6_000, proto: "HTTP/1.1", tls: "", is_ipv6: false },
      { ts: tailStart + 18 * 60_000, status: 200, cache: "HIT", edge: true, resp_bytes: 88_888, elapsed: 1_000, proto: "HTTP/3", tls: "TLSv1.3", is_ipv6: true },
    ];
    const tailSuffix = `${Math.floor(tailStart / 1000)}-${Math.floor((tailStart + 20 * 60_000) / 1000)}-tail-n${tailRows.length}`;
    const tailKey = `processed/request/${hourPath(tailStart)}/hour=22/window=${tailSuffix}.parquet`;
    const tailBytes = writeRaw(tailRows);
    rawFiles.push({ ...manifestEntry(tailKey, new Date(tailStart).toISOString(), new Date(tailStart + 20 * 60_000).toISOString(), tailRows.length), size: tailBytes.byteLength });
    buffers[tailKey] = tailBytes;
    allRawRows.push(...tailRows);

    const engine = new ParquetEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile("all.parquet", "all.parquet", writeRaw(allRawRows), undefined, undefined, "request", { deferView: true });
      await lease.publishView();
      const req = {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        filters: { status: { mode: "include" as const, values: ["200"] } },
        sections: ["overview", "caching", "network"] as ("overview" | "caching" | "network")[],
        chart_interval: "1 day",
      };
      const want = await queryValueSummary({ ...req, engine: lease.readContext() });
      const src = fixtureSource([fixturePage(rawFiles)], buffers, { json: [], files: [] }, [fixturePage(sumFiles)]);
      const got = await valueFromRollup("/api/value/summary", req, src);
      expect(got).not.toBeNull();
      const { rollup: meta, ...sections } = got!;
      expect(sections).toEqual(want);
      expect(meta.data_from).toBe(new Date(startMs).toISOString());
      expect(meta.data_through).toBe(new Date(endMs).toISOString());
      // All 23 interior hours hit hour_bundles; only head and tail raw files are read.
      expect(src.log.files.filter((k) => interiorRawKeys.has(k))).toEqual([]);
      expect(src.log.files).toContain(headKey);
      expect(src.log.files).toContain(tailKey);
      expect(src.log.files.filter((k) => k.includes("/hour_bundle="))).toHaveLength(23);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it("keeps non-Summary tabs (performance, security, bots, io) on summaries with an unsummarized raw residual tail", async () => {
    const sv = FIXTURES.securityValue;
    const svWindows = sv.files("window");
    const svRaw = sv.files("raw");
    expect(svWindows.length).toBeGreaterThan(1);
    const partialWindows = svWindows.slice(0, -1);
    const partialEnd = Date.parse(partialWindows[partialWindows.length - 1].end);
    const tailRaw = svRaw.filter((f) => Date.parse(f.end) > partialEnd);
    expect(tailRaw.length).toBeGreaterThan(0);

    const src = fixtureSource([fixturePage(svRaw)], sv.buffers, { json: [], files: [] }, [fixturePage(partialWindows)]);
    const req = body({ sections: ["performance", "security", "bots", "io"] });
    const served = await valueFromRollup("/api/value/summary", req, src);
    expect(served).not.toBeNull();
    expect(served!.performance!.p99_latency_ms).not.toBeNull();
    expect(served!.rollup.approximate).toContain("performance.p99_latency_ms");
    expect(served!.security!.total_requests).toBeGreaterThan(0);
    expect(served!.bots!.total_requests).toBeGreaterThan(0);
    expect(served!.io!.total_requests).toBeGreaterThan(0);
    const readRaw = src.log.files.filter((key) => svRaw.some((f) => f.key === key));
    expect(readRaw.length).toBeGreaterThan(0);
    expect(readRaw.every((key) => Date.parse(svRaw.find((f) => f.key === key)!.end) > partialEnd)).toBe(true);
    expect(src.log.files.some((key) => partialWindows.some((f) => f.key === key))).toBe(true);
  });
});

describe("round 9 value epsilon coverage and sampling propagation", () => {
  const makeNetResult = (
    tlsSamples: number,
    ipv6Samples: number,
    opts: { unsampled?: boolean; minSampleProb?: number } = {},
  ): RollupResult => ({
    rollup: {
      dims: new Map(),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map([
        ["tls", new Map([["TLSv1.3", tlsSamples]])],
        ["is_ipv6", new Map([["true", ipv6Samples]])],
      ]),
      truncated: new Set(),
      present: new Set(opts.unsampled === false ? [] : ["ins_source/!sampling:unsampled_v2"]),
      overview: {
        requests: 10,
        totalBandwidth: 1000,
        threatsBlocked: 0,
        hitElapsedSum: 0,
        hitElapsedCount: 0,
        missElapsedSum: 0,
        missElapsedCount: 0,
        cacheV2Requests: 10,
      },
      ...(opts.minSampleProb !== undefined ? { minSampleProb: opts.minSampleProb } : {}),
    },
    dataFromMs: T0,
    dataThroughMs: T1,
  });

  it("uses epsilon for tls_pct and ipv6_pct, keeps VALUE_UNSAMPLED_COVERAGE strict, and propagates sampling", async () => {
    const req = {
      start_time: new Date(T0).toISOString(),
      end_time: new Date(T1).toISOString(),
      sections: ["network"],
      chart_interval: "1 day",
    };
    const within = valueSummaryFromRollup(makeNetResult(10 - 5e-10, 10 - 5e-10, { minSampleProb: 0.25 }), req)!;
    expect(within.network?.tls_pct).toBe(100);
    expect(within.network?.ipv6_pct).toBe(100);
    expect((within as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    const noUnsampled = valueSummaryFromRollup(makeNetResult(10 - 5e-10, 10 - 5e-10, { unsampled: false }), req)!;
    expect(noUnsampled.network?.tls_pct).toBe(100);
    expect(noUnsampled.network?.ipv6_pct).toBeNull();
    expect((noUnsampled as { sampling?: unknown }).sampling).toBeUndefined();

    const outside = valueSummaryFromRollup(makeNetResult(9.99, 9.99), req)!;
    expect(outside.network?.tls_pct).toBeNull();
    expect(outside.network?.ipv6_pct).toBeNull();

    // Filtered status network path also uses epsilon, keeps VALUE_UNSAMPLED_COVERAGE strict, and propagates sampling.
    const w0 = FIXTURES.network.files("window")[0];
    const startMs = Date.parse(w0.start);
    const k200 = (dim: string) => JSON.stringify(["200", dim]);
    const filteredBuf = parquetWriteBuffer({
      kvMetadata: [
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_min_sample_prob", value: "0.4" },
        { key: "flp_summary_weights_exact", value: "1" },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: [
          "dim_totals", "dim_totals", "dim_totals", "dim_totals",
          "filtered_value", "filtered_value", "filtered_value",
        ] },
        { name: "bucket", type: "TIMESTAMP", data: Array.from({ length: 7 }, () => new Date(startMs)) },
        { name: "field", type: "STRING", data: [
          "!sampling:unsampled_v2", "status:proto", "status:tls", "status:is_ipv6",
          "status:proto", "status:tls", "status:is_ipv6",
        ] },
        { name: "value", type: "STRING", data: [
          "ins_source", "filtered_value", "filtered_value", "filtered_value",
          k200(""), k200("true"), k200("true"),
        ] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, false, null, null, null] },
        { name: "requests", type: "DOUBLE", data: [0, 0, 0, 0, 10, 10 - 5e-10, 10 - 5e-10] },
        { name: "cache_state_v2_requests", type: "DOUBLE", data: [0, 0, 0, 0, 10, 10 - 5e-10, 10 - 5e-10] },
        { name: "resp_bytes_sum", type: "DOUBLE", data: [0, 0, 0, 0, 0, 0, 0] },
        { name: "count", type: "DOUBLE", data: [0, 0, 0, 0, 0, 0, 0] },
        { name: "elapsed_sum", type: "DOUBLE", data: [0, 0, 0, 0, 0, 0, 0] },
        { name: "elapsed_count", type: "DOUBLE", data: [0, 0, 0, 0, 0, 0, 0] },
      ],
    });
    const src = fixtureSource(
      [fixturePage(FIXTURES.network.files("raw").slice(0, 1))],
      { [w0.key]: filteredBuf },
      { json: [], files: [] },
      [fixturePage([{ ...w0, size: filteredBuf.byteLength }])],
    );
    const filtered = await valueFromRollup(
      "/api/value/summary",
      {
        start_time: w0.start,
        end_time: w0.end,
        sections: ["network"],
        chart_interval: "1 day",
        filters: { status: { mode: "include", values: ["200"] } },
      },
      { ...src, cacheScope: "r9-val-filtered-eps" },
    );
    expect(filtered?.network?.tls_pct).toBe(100);
    expect(filtered?.network?.ipv6_pct).toBe(100);
    expect((filtered as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.4 });
  });
});
