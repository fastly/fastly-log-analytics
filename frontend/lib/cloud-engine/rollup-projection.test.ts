// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { ASSETS_SUMMARY_SPEC, assetsFromRollup, type AssetsRollupBody } from "./assets-rollup";
import { Histogram } from "./dashboard/histogram";
import type { ManifestFile } from "./dashboard/manifest";
import { CACHE_V2_COLUMN, decodeRollup, mergeRollups, rollupGroup } from "./dashboard/rollup-query";
import { FIXTURE_START, fixturePage, loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { editSummaryRows, withAssetRecipe, withSummaryLayout } from "./dashboard/summary-layout-fixture";
import {
  defineSummarySpec, readSummaryColumns, readSummaryProjection, summaryProjectionLimits, type SummarySpec,
} from "./dashboard/summary-projection";
import { fixtureSource, projectingSource } from "./dashboard/test-fixtures";
import type { InsightsRequest } from "./insights";
import {
  INSIGHTS_SUMMARY_SPEC, insightsBaselineFromRollup, insightsBaselineRollup, rollupInsightsBaseline,
} from "./insights-rollup";
import { NETWORK_SUMMARY_SPEC, networkFromRollup } from "./network-rollup";
import {
  ORIGIN_SUMMARY_SPEC, originFromRollup, type OriginRollupBody,
} from "./origin-rollup";
import {
  PERFORMANCE_SUMMARY_SPEC, performanceAggregatesFromRollup, performanceFromRollup, type PerformanceRollupBody,
} from "./performance-rollup";
import type { RollupAnswerSource } from "./rollup-answer";
import { SECURITY_ROLLUP_SECTIONS, VALUE_ROLLUP_SECTIONS } from "./rollup-sections";
import {
  SECURITY_THREAT_INTEL_SUMMARY_SPEC, securityFromRollup, type SecurityRollupBody, securitySummarySpec,
} from "./security-rollup";
import { VALUE_SUMMARY_SPEC, VALUE_SUMMARY_TAB_SPEC, valueFromRollup, type ValueRollupBody } from "./value-rollup";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const range = { start_time: new Date(T0).toISOString(), end_time: new Date(T1).toISOString() };
const securityValue = loadSummaryFixtures("security-value-summaries");
const FIXTURES = {
  network: loadSummaryFixtures("network-summaries"),
  origin: loadSummaryFixtures("origin-summaries"),
  dashboard: loadSummaryFixtures("../dashboard/__fixtures__/summaries"),
  securityValue,
  completeProxy: securityValue,
  preValue: loadSummaryFixtures("network-summaries"),
  ttlBuckets: loadSummaryFixtures("origin-summaries"),
  preTtlBuckets: loadSummaryFixtures("origin-summaries"),
};
type FixtureName = keyof typeof FIXTURES;
const EDITS: Partial<Record<FixtureName, (rows: Record<string, unknown>[]) => Record<string, unknown>[]>> = {
  completeProxy: (rows) => {
    // Only complete p_type coverage lets a zero proxy count mean false instead of unknown.
    const requests = rows.find((row) => row.bundle === "overview")?.requests;
    if (requests == null) throw new Error("Missing overview requests");
    return rows.map((row) => row.bundle === "field_totals" && row.field === "p_type"
      ? { ...row, count: requests } : row);
  },
  dashboard: (rows) => [
    ...withAssetRecipe(rows).map((row) =>
      row.bundle === "series5" && row.field === "origin" && row.miss_requests == null
        ? { ...row, miss_requests: BigInt(0) }
        : row),
    { ...rows[0], bundle: "dim_totals", field: "!sampling:unsampled_v2", value: "ins_source", requests: BigInt(0), truncated: false },
    { ...rows[0], bundle: "dim_totals", field: "!source_coverage:complete_v1", value: "ins_source", requests: BigInt(0), truncated: false },
  ],
  origin: (rows) => [
    ...withAssetRecipe(rows),
    ...["ottfb", "ottlb", "cache", "elapsed", "obytes", "ost", "url", "edge", "pop", "oip", "ttl", "resp_header_content_encoding"]
      .map(field => ({ ...rows[0], bundle: "dim_totals", field, value: "ins_source", requests: BigInt(0), truncated: false })),
    { ...rows[0], bundle: "dim_totals", field: "!sampling:unsampled_v2", value: "ins_source", requests: BigInt(0), truncated: false },
  ],
  preValue: (rows) => rows.filter((row) => row.bundle !== "value" && !(row.bundle === "dim_totals" && row.value === "value")),
  ttlBuckets: (rows) => {
    const bucket = rows.find((row) => row.bundle === "urls")?.bucket ?? BigInt(0);
    return [
      ...rows,
      { bundle: "dim_totals", bucket, field: "ttl_bucket", value: "urls", requests: BigInt(10), truncated: false },
      { bundle: "urls", bucket, field: "ttl_bucket", value: "< 60s", requests: BigInt(10), cache_state_v2_requests: BigInt(10) },
    ];
  },
  preTtlBuckets: (rows) => rows.filter(
    (row) =>
      !(row.bundle === "urls" && row.field === "ttl_bucket") &&
      !(row.bundle === "dim_totals" && row.field === "ttl_bucket" && row.value === "urls"),
  ),
};

type Answer = (source: RollupAnswerSource, spec: SummarySpec | null) => Promise<unknown>;
/**
 * `inert`: columns the page reads that every fixture leaves null or zero in the
 * named groups, so no answer here can tell them missing; the test checks that.
 * `fixtureInert`: columns whose populated fixture values do not affect these
 * fixture answers; the needs test proves that classification remains true.
 * `elsewhere`: spec groups or columns (as the needs test names them) only rows
 * no fixture here holds can show missing, each shown by its own test.
 */
type Page = {
  spec: SummarySpec;
  fixtures: FixtureName[];
  answers: Answer[];
  inert?: Record<string, string[]>;
  fixtureInert?: string[];
  elsewhere?: string[];
};

const HEALTH = ["summary", "leaderboard", "metro_leaderboard", "heatmap", "buckets"];
const network = (path: string, params: Record<string, unknown>): Answer => (source, spec) =>
  networkFromRollup(path, { ...range, bucket_seconds: 900, top_n: 30, ...params }, source, undefined, spec);
const origin = (body: Partial<OriginRollupBody>): Answer => (source, spec) =>
  originFromRollup("/api/origin/aggregates", {
    ...range, bucket_minutes: 60, timeseries_metric: "ttlb", timeseries_percentile: "p95", ip_health_limit: 30,
    sections: ["summary", "timeseries", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"],
    ...body,
  } as OriginRollupBody, source, undefined, spec);
const performance = (body: Partial<PerformanceRollupBody>): Answer => (source, spec) =>
  performanceFromRollup("/api/performance/aggregates", {
    ...range, sections: ["ttl_dist", "waterfall", "top_urls", "top_asns"], ...body,
  } as PerformanceRollupBody, source, undefined, spec);
const assets = (body: Partial<AssetsRollupBody>): Answer => (source, spec) =>
  assetsFromRollup("/api/assets/aggregates", { ...range, sections: ["summary"], ...body } as AssetsRollupBody,
    source, undefined, spec);
const value = (body: Partial<ValueRollupBody>): Answer => (source, spec) =>
  valueFromRollup("/api/value/summary", {
    ...range, sections: ["overview", "network"], chart_interval: "1 day", ...body,
  } as ValueRollupBody, source, undefined, spec);
const security = (path: string, body: Partial<SecurityRollupBody> = {}): Answer => (source, spec) =>
  securityFromRollup(path, { ...range, ...body }, source, undefined, spec);
const SECURITY_ALL = { sections: [...SECURITY_ROLLUP_SECTIONS], bucket_seconds: 3600 };
const insights: Answer = async (source, spec) => {
  const body = { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(T1).toISOString() };
  vi.useFakeTimers({ toFake: ["Date"], now: T1 });
  const result = await insightsBaselineFromRollup(body as InsightsRequest, [], source, undefined, spec)
    .finally(() => vi.useRealTimers());
  if (!result) return null;
  const city = [...(result.rollup.dims.get("city")?.keys() ?? [])].map((key) => {
    const [country, name] = JSON.parse(key) as [string, string];
    return { country, city: name };
  });
  const asn = [...(result.rollup.fields.get("asn")?.keys() ?? [])].map((value) => ({ asn: value }));
  const url = [...(result.rollup.groups?.get("ins_url")?.get("url")?.keys() ?? [])].map((value) => ({ url: value }));
  const ip = [...(result.rollup.groups?.get("ins_ip")?.get("ip")?.keys() ?? [])].map((value) => ({ ip: value }));
  const geo = [...(result.rollup.groups?.get("ins_lat")?.get("pop")?.keys() ?? [])].map((value) => ({ pop: value }));
  return rollupInsightsBaseline(insightsBaselineRollup(result), { url, ip, city, dimension: [], asn, geo, scalar: [{}] });
};

const PAGES: Record<string, Page> = {
  network: {
    spec: NETWORK_SUMMARY_SPEC,
    fixtures: ["network", "dashboard"],
    inert: {
      cwnd_sum: ["dims"],
      cwnd_count: ["dims"],
      label: ["dims", "series5"],
    },
    elsewhere: ["group ins_source", "group shield_routes", "column count", "column overhead_hist"],
    answers: [
      network("/api/network/bundle", { sections: [...HEALTH, "pop_health", "transport"] }),
      network("/api/network-health", { sections: [...HEALTH, "cities", "map_buckets"] }),
      network("/api/network-health", { sections: ["cities", "map_buckets"] }),
      network("/api/network-health", { sections: ["shielding_analysis"] }),
      network("/api/network-quality", { region_country: "US" }),
      network("/api/network/bundle", { sections: ["pop_health"] }),
    ],
  },
  origin: {
    spec: ORIGIN_SUMMARY_SPEC,
    fixtures: ["origin", "dashboard"],
    answers: [
      origin({ timeseries_metric: "ttfb" }),
      origin({ timeseries_metric: "ttfb", timeseries_percentile: "p50", split_by_leg: true, bucket_minutes: 5 }),
      origin({ slow_urls_min_requests: 1, slow_urls_limit: 100, sections: ["slow_urls", "summary"] }),
    ],
  },
  performance: {
    spec: PERFORMANCE_SUMMARY_SPEC,
    fixtures: ["origin", "dashboard", "ttlBuckets", "preTtlBuckets"],
    answers: [performance({}), performance({ sort_by: "avg" } as Partial<PerformanceRollupBody>)],
    elsewhere: [
      "column edge_processing_sum",
      "column origin_wait_sum",
      "column origin_download_sum",
      "column client_download_sum",
      "column waterfall_first_byte_count",
      "column waterfall_last_byte_count",
    ],
  },
  assets: {
    spec: ASSETS_SUMMARY_SPEC,
    fixtures: ["origin", "dashboard"],
    inert: { origin_wait_sum: ["assets"], origin_requests: ["assets"] },
    answers: [assets({}), assets({ filters: { cache: { mode: "include", values: ["HIT"] } } } as Partial<AssetsRollupBody>)],
  },
  value: {
    spec: VALUE_SUMMARY_SPEC,
    fixtures: ["network", "origin", "securityValue", "preValue"],
    inert: { threats_blocked: ["overview"] },
    answers: [
      value({}),
      value({ chart_interval: "1 hour" } as Partial<ValueRollupBody>),
      value({ sections: [...VALUE_ROLLUP_SECTIONS] }),
    ],
  },
  security: {
    spec: securitySummarySpec(SECURITY_ROLLUP_SECTIONS),
    fixtures: ["securityValue"],
    answers: [
      security("/api/security/aggregates", SECURITY_ALL),
      security("/api/security/bundle", { ...SECURITY_ALL, mask_ips: true }),
    ],
    elsewhere: ["group field_ip_totals"],
  },
  threatIntel: {
    spec: SECURITY_THREAT_INTEL_SUMMARY_SPEC,
    fixtures: ["securityValue", "completeProxy"],
    answers: [security("/api/security/threat-intel")],
  },
  insights: {
    spec: INSIGHTS_SUMMARY_SPEC,
    fixtures: ["network", "dashboard", "origin"],
    answers: [insights],
    elsewhere: [
      "group ins_source",
      "group series5",
      "column ploss_count",
      "column ploss_sum",
      "column retrans_count",
      "column retrans_sum",
      "column rttvar_count",
      "column rttvar_sum",
    ],
    fixtureInert: [
      "auth_attempts",
      "auth_path_sketch",
      "elapsed_sum",
      "ip_sketch",
      "ip_total_reqs",
      "not_found_path_sketch",
      "ost_5xx_count",
      "ost_total_count",
      "overhead_hist",
      "resp_bytes_sum",
    ],
  },
};

type Listing = { raw: ManifestFile[]; summaries: ManifestFile[]; buffers: Record<string, ArrayBuffer> };

async function listing(name: FixtureName, set: "window" | "hour", layout: boolean): Promise<Listing> {
  const fixture = FIXTURES[name];
  const hours = new Map<string, ManifestFile>();
  for (const file of fixture.files("hour")) {
    const held = hours.get(file.start);
    if (!held || (file.sources ?? 0) > (held.sources ?? 0)) hours.set(file.start, file);
  }
  const chosen = set === "window" ? fixture.files("window") : [...hours.values()];
  const buffers = { ...fixture.buffers };
  const edit = EDITS[name];
  const summaries = await Promise.all(chosen.map(async (file) => {
    if (!layout && !edit) return file;
    const bytes = edit ? await editSummaryRows(fixture.buffers[file.key], edit) : fixture.buffers[file.key];
    buffers[file.key] = layout ? await withSummaryLayout(bytes) : bytes;
    return { ...file, size: buffers[file.key].byteLength };
  }));
  return { raw: fixture.files("raw"), summaries, buffers };
}

const sourceOf = (listing: Listing) => projectingSource(
  fixtureSource([fixturePage(listing.raw)], listing.buffers, { json: [], files: [] }, [fixturePage(listing.summaries)]),
  listing.buffers,
);

type Outcome = { value?: unknown; error?: string; wholeFiles: string[] };

async function answer(page: Page, listing: Listing, spec: SummarySpec | null): Promise<Outcome[]> {
  const out: Outcome[] = [];
  for (const run of page.answers) {
    const source = sourceOf(listing);
    try {
      out.push({ value: await run(source, spec), wholeFiles: source.log.files });
    } catch (error) {
      out.push({ error: String(error), wholeFiles: source.log.files });
    }
  }
  return out;
}

const same = (a: unknown, b: unknown) => {
  try {
    expect(a).toEqual(b);
    return true;
  } catch {
    return false;
  }
};

const LISTINGS: Record<string, Listing> = {};
beforeAll(async () => {
  for (const name of Object.keys(FIXTURES) as FixtureName[]) {
    for (const set of ["window", "hour"] as const) {
      for (const layout of [false, true]) LISTINGS[`${name}/${set}/${layout ? "layout" : "legacy"}`] = await listing(name, set, layout);
    }
  }
  // The fixtures are a few KiB and mostly footer, which a projection would otherwise read whole.
  Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: Infinity });
}, 120_000);
const LIMITS = { ...summaryProjectionLimits };
afterAll(() => Object.assign(summaryProjectionLimits, LIMITS));

const BASE = new Set(["bundle", "bucket", "field", "value", "truncated"]);

it("projects corrected waterfall sums and their independent coverage counts", async () => {
  const buf = parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: ["overview"] },
      { name: "bucket", type: "TIMESTAMP", data: [new Date(T0)] },
      { name: "field", type: "STRING", data: [""] },
      { name: "value", type: "STRING", data: [""] },
      { name: "truncated", type: "BOOLEAN", data: [false] },
      { name: "waterfall_count", type: "INT64", data: [BigInt(2)] },
      { name: "waterfall_first_byte_count", type: "INT64", data: [BigInt(2)] },
      { name: "waterfall_last_byte_count", type: "INT64", data: [BigInt(2)] },
      { name: "edge_processing_sum", type: "DOUBLE", data: [50] },
      { name: "origin_wait_sum", type: "DOUBLE", data: [100] },
      { name: "origin_download_sum", type: "DOUBLE", data: [200] },
      { name: "client_download_sum", type: "DOUBLE", data: [300] },
    ],
  });
  const bytes = await withSummaryLayout(buf);
  const file = { ...FIXTURES.origin.files("hour")[0], key: "corrected-waterfall", size: bytes.byteLength };
  const buffers = { [file.key]: bytes };
  const source = projectingSource(fixtureSource([], buffers), buffers);
  const body = { sections: ["waterfall"] } as PerformanceRollupBody;
  const response = async (spec: SummarySpec) => {
    const projection = await readSummaryProjection(source, file, spec);
    const rollup = (await decodeRollup(projection.parts, 300_000, spec))!;
    return performanceAggregatesFromRollup({ rollup, dataFromMs: T0, dataThroughMs: T1 }, body)?.waterfall?.avg;
  };
  const full = await response(PERFORMANCE_SUMMARY_SPEC);
  expect(full).toEqual({ edge_processing: 25, origin_wait: 50, origin_download: 100, client_download: 150 });
  const missingResults = {
    edge_processing_sum: { edge_processing: NaN, origin_wait: 50, origin_download: 100, client_download: 150 },
    origin_wait_sum: { edge_processing: 25, origin_wait: NaN, origin_download: 100, client_download: 150 },
    origin_download_sum: { edge_processing: 25, origin_wait: 50, origin_download: NaN, client_download: 150 },
    client_download_sum: { edge_processing: 25, origin_wait: 50, origin_download: 100, client_download: NaN },
    waterfall_first_byte_count: { edge_processing: null, origin_wait: null, origin_download: 100, client_download: 150 },
    waterfall_last_byte_count: { edge_processing: 25, origin_wait: 50, origin_download: null, client_download: null },
  };
  for (const [column, expected] of Object.entries(missingResults)) {
    const reduced = defineSummarySpec({
      groups: [...PERFORMANCE_SUMMARY_SPEC.groups],
      columns: [...PERFORMANCE_SUMMARY_SPEC.columns].filter((name) => name !== column),
      only: Object.fromEntries([...PERFORMANCE_SUMMARY_SPEC.only].filter(([name]) => name !== column).map(
        ([name, groups]) => [name, [...groups]],
      )),
    });
    expect(await response(reduced), column).toEqual(expected);
  }
});

it("omits the sample group and ottfb_us column from performance summary projection", () => {
  expect(PERFORMANCE_SUMMARY_SPEC.groups.has("sample")).toBe(false);
  expect(PERFORMANCE_SUMMARY_SPEC.columns.has("ottfb_us")).toBe(false);
  expect(NETWORK_SUMMARY_SPEC.wholeBelowBytes).toBe(512 * 1024);
  expect([...(NETWORK_SUMMARY_SPEC.fields?.get("dims") ?? [])].sort()).toEqual(
    ["asn", "city", "country", "metro", "pop", "proto"],
  );
});

it("scopes every NETWORK_SUMMARY_SPEC column to the groups that emit and read it", () => {
  const nonBase = [...NETWORK_SUMMARY_SPEC.columns].filter((column) => !BASE.has(column)).sort();
  expect([...NETWORK_SUMMARY_SPEC.only.keys()].sort()).toEqual(nonBase);
  const onlyObj = Object.fromEntries(
    [...NETWORK_SUMMARY_SPEC.only.entries()].map(([col, groups]) => [col, [...groups].sort()]),
  );
  expect(onlyObj).toEqual({
    [CACHE_V2_COLUMN]: ["dims"],
    cache_hits: ["dims"],
    count: ["transport"],
    cwnd_count: ["dims"],
    cwnd_sum: ["dims"],
    delivery_rate_count: ["transport"],
    delivery_rate_sum: ["transport"],
    geo_count: ["series5"],
    label: ["dims", "series5"],
    lat_sum: ["series5"],
    lon_sum: ["series5"],
    miss_requests: ["dims"],
    overhead_hist: ["shield_routes"],
    ploss_count: ["dims", "series5", "transport"],
    ploss_sum: ["dims", "series5", "transport"],
    requests: ["dims", "quality", "series5", "shield_routes", "transport"],
    resp_bytes_sum: ["dims", "transport"],
    retrans_count: ["dims", "transport"],
    rtt_count: ["dims", "quality", "series5"],
    rtt_hist: ["dims", "series5", "transport"],
    rtt_sum: ["dims", "quality", "sample", "series5"],
    rttvar_count: ["dims", "quality"],
    rttvar_sum: ["dims", "quality"],
    sample_key: ["sample"],
    status_5xx: ["dims", "series5"],
    throughput_count: ["quality"],
    throughput_sum: ["quality"],
    ttfb_hist: ["dims"],
    ttfb_sum: ["sample"],
  });
  expect([...(NETWORK_SUMMARY_SPEC.fields?.get("shield_routes") ?? [])].sort()).toEqual(["!complete_v2", "route"]);
});

it("reuses NETWORK_SUMMARY_SPEC projection for standalone shielding without a second range read", async () => {
  const hour = FIXTURES.network.files("hour").find((f) => f.key.includes("-c4-"))!;
  const hourStart = Date.parse(hour.start);
  const hourEnd = Date.parse(hour.end);
  const overhead = new Histogram();
  overhead.add(20_000, 5);
  const overheadBytes = overhead.toBytes()!;
  const rtt = new Histogram();
  rtt.add(10_000, 5);
  const rttBytes = rtt.toBytes()!;
  const t = new Date(hourStart);
  const rows = [
    ["dim_totals", "country", "dims", 5, false, null, null],
    ["dim_totals", "asn", "dims", 5, false, null, null],
    ["dim_totals", "overall", "series5", 5, false, null, null],
    ["dim_totals", "asn", "series5", 5, false, null, null],
    ["dim_totals", "origin", "series5", 10, false, null, null],
    ["dim_totals", "route", "shield_routes", 5, false, null, null],
    ["dim_totals", "!complete_v2", "shield_routes", 5, false, null, null],
    ["dims", "country", "US", 5, null, rttBytes, null],
    ["dims", "asn", "64500", 5, null, rttBytes, null],
    ["series5", "overall", "", 5, null, rttBytes, null],
    ["series5", "asn", "64500", 5, null, rttBytes, null],
    ["series5", "origin", "true", 5, null, null, null],
    ["series5", "origin", "false", 5, null, null, null],
    ["shield_routes", "route", JSON.stringify(["EWR", "IAD"]), 5, null, null, overheadBytes],
  ] as const;
  const buf = parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: rows.map((r) => r[0]) },
      { name: "bucket", type: "TIMESTAMP", data: rows.map(() => t) },
      { name: "field", type: "STRING", data: rows.map((r) => r[1]) },
      { name: "value", type: "STRING", data: rows.map((r) => r[2]) },
      { name: "requests", type: "INT64", data: rows.map((r) => BigInt(r[3])) },
      { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r[4]) },
      { name: "rtt_hist", type: "BYTE_ARRAY", data: rows.map((r) => r[5]) },
      { name: "overhead_hist", type: "BYTE_ARRAY", data: rows.map((r) => r[6]) },
    ],
  });
  const bytes = await withSummaryLayout(buf);
  const file: ManifestFile = { ...hour, size: bytes.byteLength };
  const buffers = { ...FIXTURES.network.buffers, [file.key]: bytes };
  const rawFiles = FIXTURES.network.files("raw").filter((f) => Date.parse(f.start) >= hourStart && Date.parse(f.end) <= hourEnd);
  const makeSource = (cacheScope: string) => Object.assign(
    projectingSource(fixtureSource([fixturePage(rawFiles)], buffers, { json: [], files: [] }, [fixturePage([file])]), buffers),
    { cacheScope },
  );
  const shieldingParams = {
    start_time: file.start,
    end_time: file.end,
    sections: ["shielding_analysis"],
    active_log_field_ids: ["edge", "rid", "prid", "pop", "ottfb"],
  };

  const whole = await networkFromRollup("/api/network-health", shieldingParams, makeSource("shield-whole"), undefined, null) as {
    shielding_analysis: { has_data: boolean; rows: { edge_pop: string; shield_pop: string; requests: number; p50_ms: number }[] };
  };
  expect(whole.shielding_analysis.has_data).toBe(true);
  expect(whole.shielding_analysis.rows).toMatchObject([{ edge_pop: "EWR", shield_pop: "IAD", requests: 5 }]);
  expect(whole.shielding_analysis.rows[0].p50_ms).toBeGreaterThan(0);

  const shared = makeSource("shield-shared");
  const bundle = await networkFromRollup(
    "/api/network/bundle",
    { start_time: file.start, end_time: file.end, bucket_seconds: 300, sections: ["summary", "leaderboard", "buckets"] },
    shared,
  );
  expect(bundle).not.toBeNull();
  const rangesAfterBundle = shared.ranges.length;
  const filesAfterBundle = shared.log.files.length;
  expect(rangesAfterBundle).toBeGreaterThan(0);
  const projected = await networkFromRollup("/api/network-health", shieldingParams, shared);
  expect(projected).toEqual(whole);
  expect(shared.ranges.length).toBe(rangesAfterBundle);
  expect(shared.log.files.length).toBe(filesAfterBundle);

  for (const drop of ["group:shield_routes", "column:overhead_hist"] as const) {
    const reduced = defineSummarySpec({
      groups: [...NETWORK_SUMMARY_SPEC.groups].filter((g) => !(drop === "group:shield_routes" && g === "shield_routes")),
      columns: [...NETWORK_SUMMARY_SPEC.columns].filter((c) => !(drop === "column:overhead_hist" && c === "overhead_hist")),
      only: Object.fromEntries(
        [...NETWORK_SUMMARY_SPEC.only]
          .filter(([c]) => !(drop === "column:overhead_hist" && c === "overhead_hist"))
          .map(([c, g]) => [c, [...g]]),
      ),
      fields: Object.fromEntries([...NETWORK_SUMMARY_SPEC.fields!].map(([g, f]) => [g, [...f]])),
    });
    const src = makeSource(`shield-drop-${drop}`);
    if (drop === "group:shield_routes") {
      expect(await networkFromRollup("/api/network-health", shieldingParams, src, undefined, reduced)).toBeNull();
    } else {
      const got = await networkFromRollup("/api/network-health", shieldingParams, src, undefined, reduced) as typeof whole;
      expect(got.shielding_analysis.rows[0].p50_ms).toBeNull();
    }
  }
});

it("projects source coverage from its layout row group", async () => {
  const fixture = FIXTURES.network;
  const original = fixture.files("hour")[0];
  const bytes = await withSummaryLayout(await editSummaryRows(fixture.buffers[original.key], (rows) => [
    ...rows,
    { ...rows[0], bundle: "dim_totals", field: "status", value: "ins_source", truncated: false },
  ]));
  const buffers = { [original.key]: bytes };
  const source = projectingSource(fixtureSource([], buffers), buffers);
  const file = { ...original, size: bytes.byteLength };
  const result = await readSummaryProjection(source, file, INSIGHTS_SUMMARY_SPEC);
  const decoded = (await decodeRollup(result.parts, 300_000, INSIGHTS_SUMMARY_SPEC))!;
  expect(decoded.present!.has("ins_source/status")).toBe(true);

  const reduced = defineSummarySpec({
    groups: [...INSIGHTS_SUMMARY_SPEC.groups].filter((group) => group !== "ins_source"),
    columns: [...INSIGHTS_SUMMARY_SPEC.columns],
    only: Object.fromEntries([...INSIGHTS_SUMMARY_SPEC.only].map(([column, groups]) => [column, [...groups]])),
    ...(INSIGHTS_SUMMARY_SPEC.fields
      ? { fields: Object.fromEntries([...INSIGHTS_SUMMARY_SPEC.fields].map(([group, fields]) => [group, [...fields]])) }
      : {}),
  });
  const reducedResult = await readSummaryProjection(source, file, reduced);
  const reducedRollup = (await decodeRollup(reducedResult.parts, 300_000, reduced))!;
  expect(() => reducedRollup.present!.has("ins_source/status")).toThrow(/ins_source/);
});

it("projects ins_asn health metrics from its layout row group", async () => {
  const buf = parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: ["dim_totals", "dims", "ins_asn"] },
      { name: "bucket", type: "TIMESTAMP", data: [new Date(T0), new Date(T0), new Date(T0)] },
      { name: "field", type: "STRING", data: ["health", "asn", "health"] },
      { name: "value", type: "STRING", data: ["ins_asn", "15169", "15169"] },
      { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
      { name: "requests", type: "INT64", data: [BigInt(0), BigInt(10), BigInt(10)] },
      { name: "count", type: "INT64", data: [BigInt(0), BigInt(0), BigInt(10)] },
      { name: "ploss_sum", type: "DOUBLE", data: [null, null, 0.5] },
      { name: "ploss_count", type: "INT64", data: [null, null, BigInt(10)] },
      { name: "rttvar_sum", type: "DOUBLE", data: [null, null, 100] },
      { name: "rttvar_count", type: "INT64", data: [null, null, BigInt(10)] },
      { name: "retrans_sum", type: "DOUBLE", data: [null, null, 2] },
      { name: "retrans_count", type: "INT64", data: [null, null, BigInt(10)] },
    ],
  });
  const bytes = await withSummaryLayout(buf);
  const file = { ...FIXTURES.network.files("hour")[0], key: "ins-asn-health", size: bytes.byteLength };
  const buffers = { [file.key]: bytes };
  const source = projectingSource(fixtureSource([], buffers), buffers);
  const projection = await readSummaryProjection(source, file, INSIGHTS_SUMMARY_SPEC);
  const decoded = (await decodeRollup(projection.parts, 300_000, INSIGHTS_SUMMARY_SPEC))!;
  expect(decoded.present?.has("ins_asn/health")).toBe(true);
  const full = decoded.groups?.get("ins_asn")?.get("health")?.get("15169");
  expect(full).toMatchObject({
    plossSum: 0.5,
    plossCount: 10,
    rttvarSum: 100,
    rttvarCount: 10,
    retransSum: 2,
    retrans: 10,
  });

  for (const column of ["ploss_sum", "ploss_count", "rttvar_sum", "rttvar_count", "retrans_sum", "retrans_count"]) {
    const reduced = defineSummarySpec({
      groups: [...INSIGHTS_SUMMARY_SPEC.groups],
      columns: [...INSIGHTS_SUMMARY_SPEC.columns].filter((c) => c !== column),
      only: Object.fromEntries([...INSIGHTS_SUMMARY_SPEC.only].filter(([c]) => c !== column).map(([c, g]) => [c, [...g]])),
      ...(INSIGHTS_SUMMARY_SPEC.fields
        ? { fields: Object.fromEntries([...INSIGHTS_SUMMARY_SPEC.fields].map(([g, f]) => [g, [...f]])) }
        : {}),
    });
    const reducedProjection = await readSummaryProjection(source, file, reduced);
    const reducedDecoded = (await decodeRollup(reducedProjection.parts, 300_000, reduced))!;
    const reducedEntry = reducedDecoded.groups?.get("ins_asn")?.get("health")?.get("15169");
    expect(reducedEntry, column).not.toEqual(full);
  }
});

describe.each(Object.entries(PAGES))("%s from projected summaries", (_name, page) => {
  const listings = page.fixtures.flatMap((name) => ["window", "hour"].flatMap((set) =>
    ["legacy", "layout"].map((layout) => `${name}/${set}/${layout}`)));

  it.each(listings)(
    "equals the whole-file answer on %s",
    async (key) => {
      const whole = await answer(page, LISTINGS[key], null);
      expect(whole.map((outcome) => outcome.error)).toEqual(whole.map(() => undefined));
      expect(whole.some((outcome) => outcome.value !== null)).toBe(true);
      const projected = await answer(page, LISTINGS[key], page.spec);
      expect(projected.map((outcome) => outcome.error)).toEqual(whole.map(() => undefined));
      expect(projected.map((outcome) => outcome.value)).toEqual(whole.map((outcome) => outcome.value));
      expect(projected.flatMap((outcome) => outcome.wholeFiles)).toEqual([]);
    },
    30_000,
  );

  it("needs every group and column of its spec", async () => {
    const differs: Record<string, boolean> = {};
    const reduced = [
      ...[...page.spec.groups].map((group) => ({
        name: `group ${group}`,
        spec: defineSummarySpec({
          groups: [...page.spec.groups].filter((g) => g !== group),
          columns: [...page.spec.columns],
          only: Object.fromEntries([...page.spec.only].map(([column, of]) => [column, [...of]])),
          ...(page.spec.fields
            ? { fields: Object.fromEntries([...page.spec.fields].map(([g, names]) => [g, [...names]])) }
            : {}),
        }),
      })),
      ...[...page.spec.columns].filter((column) => !BASE.has(column) && !(column in (page.inert ?? {}))).map((column) => ({
        name: `column ${column}`,
        spec: defineSummarySpec({
          groups: [...page.spec.groups],
          columns: [...page.spec.columns].filter((c) => c !== column),
          only: Object.fromEntries([...page.spec.only].filter(([c]) => c !== column).map(([c, of]) => [c, [...of]])),
          ...(page.spec.fields
            ? { fields: Object.fromEntries([...page.spec.fields].map(([g, names]) => [g, [...names]])) }
            : {}),
        }),
      })),
    ];
    for (const { name } of reduced) differs[name] = page.elsewhere?.includes(name) ?? false;
    expect((page.elsewhere ?? []).filter((name) => !(name in differs))).toEqual([]);
    for (const fixture of page.fixtures) {
      for (const set of ["window", "hour"]) {
        const listing = LISTINGS[`${fixture}/${set}/legacy`];
        const whole = await answer(page, listing, null);
        for (const { name, spec } of reduced) {
          if (differs[name]) continue;
          const got = await answer(page, listing, spec);
          differs[name] = got.some((outcome, i) => outcome.error !== undefined || !same(outcome.value, whole[i].value));
        }
      }
    }
    const fixtureInert = new Set((page.fixtureInert ?? []).map((column) => `column ${column}`));
    expect(Object.entries(differs)
      .filter(([name, changed]) => !changed && !fixtureInert.has(name))
      .map(([name]) => name)).toEqual([]);
    expect(Object.entries(differs)
      .filter(([name, changed]) => changed && fixtureInert.has(name))
      .map(([name]) => name)).toEqual([]);
  }, 120_000);

  it.runIf(page.inert)("holds only null or zero in its inert columns", async () => {
    for (const fixture of page.fixtures) {
      for (const set of ["window", "hour"]) {
        const listing = LISTINGS[`${fixture}/${set}/legacy`];
        for (const file of listing.summaries) {
          const inert = Object.entries(page.inert!);
          const { rows, columns } = await readSummaryColumns([listing.buffers[file.key]], ["bundle", ...Object.keys(page.inert!)]);
          for (const [column, groups] of inert) {
            const values = new Set(Array.from({ length: rows }, (_, i) => i)
              .filter((i) => groups.includes(String(columns.get("bundle")![i])))
              .map((i) => columns.get(column)?.[i] ?? null));
            expect([...values].filter((v) => v !== null && Number(v) !== 0), `${file.key} ${column}`).toEqual([]);
          }
        }
      }
    }
  });
});

describe("a rollup decoded for a spec", () => {
  const fixture = FIXTURES.network;
  const file = fixture.files("hour")[0];
  const spec = defineSummarySpec({ groups: ["dims", "dim_totals"], columns: ["requests"] });

  it("throws on any group it did not load, and reads the ones it did", async () => {
    const source = projectingSource(fixtureSource([], fixture.buffers), fixture.buffers);
    const { parts } = await readSummaryProjection(source, file, spec);
    const decoded = (await decodeRollup(parts, 300_000, spec))!;
    const whole = (await decodeRollup(fixture.buffers[file.key], 300_000))!;
    for (const rollup of [decoded, mergeRollups([decoded, decoded])]) {
      expect(rollup.dims.get("country")?.size).toBe(whole.dims.get("country")?.size);
      expect(rollup.present!.has("dims/country")).toBe(true);
      expect(() => rollup.series.get("overall")).toThrow(/series5/);
      expect(() => [...rollup.fields]).toThrow(/all_fields/);
      expect(() => rollup.present!.has("series5/city")).toThrow(/series5/);
      expect(() => rollup.truncated.has("all_fields/ua")).toThrow(/all_fields/);
      expect(() => rollupGroup(rollup, "quality", "overall")).toThrow(/quality/);
      expect(() => rollup.overview).toThrow(/overview/);
      expect(() => rollup.samples).toThrow(/sample/);
      expect(() => rollup.assets).toThrow(/assets/);
      expect(() => rollup.waterfall).toThrow(/overview/);
      expect(rollup.dims.get("country")!.values().next().value!.errors).toBeNaN();
      expect(() => structuredClone(rollup)).not.toThrow();
    }
  });
});

describe("VALUE_SUMMARY_TAB_SPEC projection", () => {
  it.each(["network", "origin", "securityValue", "preValue"] as const)(
    "equals the whole-file answer for Summary-tab sections on %s",
    async (name) => {
      for (const set of ["window", "hour"] as const) {
        for (const layout of ["legacy", "layout"] as const) {
          const listing = LISTINGS[`${name}/${set}/${layout}`];
          const whole = await valueFromRollup(
            "/api/value/summary",
            { ...range, sections: ["overview", "caching", "network"], chart_interval: "1 day" },
            sourceOf(listing),
            undefined,
            null,
          );
          const src = sourceOf(listing);
          const projected = await valueFromRollup(
            "/api/value/summary",
            { ...range, sections: ["overview", "caching", "network"], chart_interval: "1 day" },
            src,
            undefined,
            VALUE_SUMMARY_TAB_SPEC,
          );
          const defaulted = await valueFromRollup(
            "/api/value/summary",
            { ...range, sections: ["overview", "caching", "network"], chart_interval: "1 day" },
            sourceOf(listing),
          );
          expect(projected).toEqual(whole);
          expect(defaulted).toEqual(whole);
          expect(src.log.files).toEqual([]);
        }
      }
    },
    30_000,
  );
});
