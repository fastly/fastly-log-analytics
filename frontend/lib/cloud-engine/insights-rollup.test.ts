// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";

const settings = vi.hoisted(() => ({ off: new Set<string>(), extra: new Set<string>() }));
const withSettings = <T extends object>(request: T) => ({
  ...request,
  enabled_log_fields: [...new Set(INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields))]
    .filter((field) => !settings.off.has(field)),
});
vi.mock("./active-log-fields", async () => {
  const { INSIGHT_DEFINITIONS } = await import("./insights");
  const every = INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields);
  return { cloudActiveLogFieldIds: async () => new Set([...every, ...settings.extra].filter((field) => !settings.off.has(field))) };
});
import { DuckDBAnalyticalEngine as ParquetEngine, type DuckDBReadContext } from "./dashboard/duckdb";
import { MissingCloudFileError } from "./dashboard/file-errors";
import { BOUNDS, Histogram } from "./dashboard/histogram";
import { Hll } from "./dashboard/hll";
import { clearRollupQueryCache, flushIdleWrites, decodeRollup, deserializeDecodedRollup, emptyAgg, mergeRollups, serializeDecodedRollup, SHIELD_ROUTE_PROOF, type RollupResult } from "./dashboard/rollup-query";
import { fetchManifest, invalidateManifestRecent, type Manifest } from "./dashboard/manifest";
import {
  FIXTURE_START,
  SUMMARY_FIXTURE_BUFFERS as BUFFERS,
  fixtureFiles,
  fixturePage,
} from "./dashboard/summary-fixtures";
import {
  readSummaryProjection,
  summaryProjectionLimits,
} from "./dashboard/summary-projection";
import { fixtureSource, projectingSource, rangedReadsOnly } from "./dashboard/test-fixtures";
import { insightFollowUpChunks, queryCloudInsights } from "./insight-scans";
import {
  _coalesced_asn_aggregates,
  _coalesced_city_aggregates,
  _coalesced_dim_aggregates,
  _coalesced_scalar_aggregates,
  handleInsights,
} from "./insights";
import { INSIGHTS_BASELINE_RESIDUAL, INSIGHTS_RESIDUAL, INSIGHTS_RESIDUAL_FIELDS } from "./insights-residual";
import {
  INSIGHTS_BASELINE_SUMMARY_SPEC,
  INSIGHTS_SUMMARY_SPEC,
  coalesceUncoveredIntervals,
  insightsBaselineFromRollup,
  insightsBaselineRollup,
  insightsDeferredDetectors,
  insightsFromRollup,
  insightsSchemaUnevaluatedDetectors,
  ipDetectorsRuledOut,
  rawDetectorsRuledOut,
  rollupInsightsBaseline,
} from "./insights-rollup";
import { parquetWriteBuffer } from "hyparquet-writer";
import { _coalesced_ip_security_aggregates, INSIGHT_DEFINITIONS } from "./insights";
import { GENERATED_CLOUD_WIRE_SLOTS, GENERATED_INSIGHT_SUMMARY_CONTRACT } from "../generated/catalogMeta.generated";
import type { Rollup } from "./dashboard/rollup-query";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const WINDOW_START = T0 + HOUR;
const T1 = T0 + 2 * HOUR;
const RAW = fixtureFiles("raw");
const BASELINE_WINDOWS = fixtureFiles("window", (e) => e.end <= FIXTURE_START + 3600);
const body = { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(T1).toISOString() };
const signal = new AbortController().signal;

const fullCoverageFields = [...new Set(Object.values(GENERATED_INSIGHT_SUMMARY_CONTRACT)
  .flatMap((spec) => [...spec.required_fields, ...spec.any?.map(({ field }) => field) ?? []]))];

function sourceMarker(fields: readonly string[]): string {
  const slots = GENERATED_CLOUD_WIRE_SLOTS as Record<string, number>;
  const bytes = new Uint8Array(32);
  bytes[31] = 128;
  const custom: string[] = [];
  for (const field of fields) {
    const slot = slots[field];
    if (slot === undefined) custom.push(field);
    else bytes[Math.floor(slot / 8)] |= 1 << (slot % 8);
  }
  return `${[...bytes].map((value) => value.toString(16).padStart(2, "0")).join("")}:${custom.join(",")}`;
}

async function baselineRollup(): Promise<RollupResult> {
  const parts = await Promise.all(BASELINE_WINDOWS.map((f) => decodeRollup(BUFFERS[f.key], 300_000)));
  return { rollup: mergeRollups(parts.map((p) => p!)), dataFromMs: T0, dataThroughMs: WINDOW_START };
}

type Row = Record<string, unknown>;
const byKey = (rows: readonly Row[], key: (row: Row) => string, value: string) =>
  Object.fromEntries(rows.map((row) => [key(row), Number(row[value] ?? 0)]));
const cityKey = (row: Row) => `${row.city}|${row.region}|${row.country}`;

it("defers connection abuse when a legacy aggregate has no source-field coverage", async () => {
  const { rollup } = await baselineRollup();
  const legacy = { ...rollup, present: new Set([...(rollup.present ?? []), "ins_ip/ip_ca"]) };
  expect(insightsDeferredDetectors(legacy).has("connection_abuse")).toBe(true);

  const knownEmpty = {
    ...legacy,
    present: new Set([...legacy.present, "ins_source/ip", "ins_source/conn_requests"]),
  };
  expect(insightsDeferredDetectors(knownEmpty).has("connection_abuse")).toBe(false);
});

it("defers low-and-slow when the baseline IP summary is truncated", async () => {
  const { rollup } = await baselineRollup();
  const truncated = {
    ...rollup,
    present: new Set([
      ...rollup.present ?? [], "ins_ip/ip_ls", "ins_source/ip", "ins_source/url", "ins_source/timestamp",
    ]),
    truncated: new Set(["ins_ip/ip_ls"]),
  };
  expect(insightsDeferredDetectors(truncated).has("low_and_slow")).toBe(true);
});

it.each([
  ["new_asn_traffic", "all_fields/asn"],
  ["new_country_traffic", "all_fields/country"],
  ["new_city_traffic", "dims/city"],
] as const)("defers %s when %s is cut", async (id, group) => {
  const { rollup } = await baselineRollup();
  rollup.present = new Set([
    ...rollup.present ?? [], group,
    ...GENERATED_INSIGHT_SUMMARY_CONTRACT[id].required_fields.map((field) => `ins_source/${field}`),
  ]);
  rollup.uncutGroups = new Set([group]);
  rollup.truncated.delete(group);
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(false);
  rollup.truncated.add(group);
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(true);
  expect(insightsDeferredDetectors(rollup, "window").has(id)).toBe(true);
});

it.each(["missing", "null"] as const)(
  "does not treat %s ASN truncation evidence as uncut after decoding and merging",
  async (missing) => {
    const summary = (flag: boolean | null | "missing", count = BigInt(1)) => {
      const bundles = ["dim_totals", ...(count ? ["all_fields"] : []), ...(flag === "missing" ? [] : ["field_totals"])];
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: bundles },
          { name: "field", type: "STRING", data: bundles.map(() => "asn") },
          { name: "value", type: "STRING", data: ["ins_source", ...(count ? ["64512"] : []), ...(flag === "missing" ? [] : [null])] },
          { name: "count", type: "INT64", data: [null, ...(count ? [count] : []), ...(flag === "missing" ? [] : [count])] },
          { name: "truncated", type: "BOOLEAN", data: [false, ...(count ? [null] : []), ...(flag === "missing" ? [] : [flag])] },
        ],
      });
    };
    const complete = (await decodeRollup(summary(false), 300_000))!;
    const empty = (await decodeRollup(summary(false, BigInt(0)), 300_000))!;
    const unknown = (await decodeRollup(summary(missing === "missing" ? "missing" : null), 300_000))!;
    expect(insightsDeferredDetectors(complete).has("new_asn_traffic")).toBe(false);
    expect(insightsDeferredDetectors(mergeRollups([complete, empty])).has("new_asn_traffic")).toBe(false);
    expect(insightsDeferredDetectors(mergeRollups([complete, unknown])).has("new_asn_traffic")).toBe(true);
  },
);

it("defers when one of two represented category buckets lacks a truncation total", async () => {
  const bytes = parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: ["dim_totals", "field_totals", "all_fields", "all_fields"] },
      { name: "bucket", type: "INT64", data: [BigInt(1000), BigInt(1000), BigInt(1000), BigInt(2000)] },
      { name: "field", type: "STRING", data: ["asn", "asn", "asn", "asn"] },
      { name: "value", type: "STRING", data: ["ins_source", null, "100", "200"] },
      { name: "count", type: "INT64", data: [null, BigInt(1), BigInt(1), BigInt(1)] },
      { name: "truncated", type: "BOOLEAN", data: [false, false, null, null] },
    ],
  });
  const rollup = (await decodeRollup(bytes, 300_000))!;
  expect(insightsDeferredDetectors(rollup).has("new_asn_traffic")).toBe(true);
});

it("does not treat a null city truncation flag as uncut", async () => {
  const bytes = parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: ["dim_totals", "dim_totals", "dim_totals"] },
      { name: "field", type: "STRING", data: ["city", "city", "country"] },
      { name: "value", type: "STRING", data: ["dims", "ins_source", "ins_source"] },
      { name: "truncated", type: "BOOLEAN", data: [null, false, false] },
    ],
  });
  const rollup = (await decodeRollup(bytes, 300_000))!;
  expect(insightsDeferredDetectors(rollup).has("new_city_traffic")).toBe(true);
});

it("preserves uncut evidence in cached rollups and defers old cache entries", async () => {
  const baseline = (await baselineRollup()).rollup;
  baseline.present!.add("ins_source/asn");
  baseline.uncutGroups = new Set(["all_fields/asn"]);
  baseline.truncated.delete("all_fields/asn");
  const bytes = serializeDecodedRollup(baseline);
  expect(insightsDeferredDetectors(deserializeDecodedRollup(bytes)!).has("new_asn_traffic")).toBe(false);
  const legacy = JSON.parse(new TextDecoder().decode(bytes));
  delete legacy.uncutGroups;
  const legacyBytes = new TextEncoder().encode(JSON.stringify(legacy));
  expect(insightsDeferredDetectors(deserializeDecodedRollup(legacyBytes.buffer)!).has("new_asn_traffic")).toBe(true);
});

it("defers connection-type mix when either category aggregate is cut or lacks exact-speed proof", async () => {
  const { rollup } = await baselineRollup();
  const present = new Set([
    "ins_asn/c_type_mix", "ins_source/c_type", "ins_source/c_speed",
    "ins_source/!c_type_mix:exact_v1",
  ]);
  const complete = { ...rollup, present, truncated: new Set<string>() };
  expect(insightsDeferredDetectors(complete).has("connection_type_mix")).toBe(false);
  for (const field of ["ins_source/c_type", "ins_source/c_speed"]) {
    const incomplete = new Set(present);
    incomplete.delete(field);
    expect(insightsDeferredDetectors({ ...complete, present: incomplete }).has("connection_type_mix")).toBe(true);
  }
  expect(insightsDeferredDetectors({
    ...complete, truncated: new Set(["ins_asn/c_type_mix"]),
  }).has("connection_type_mix")).toBe(true);
  present.delete("ins_source/!c_type_mix:exact_v1");
  expect(insightsDeferredDetectors(complete).has("connection_type_mix")).toBe(true);
});

it("joins baseline connection categories without merging empty and null speeds", async () => {
  const baseline = await baselineRollup();
  const nullKey = JSON.stringify(["cellular", null]);
  const emptyKey = JSON.stringify(["cellular", ""]);
  baseline.rollup.present = new Set([
    ...baseline.rollup.present ?? [], "ins_asn/c_type_mix", "ins_source/c_type", "ins_source/c_speed",
    "ins_source/!c_type_mix:exact_v1",
  ]);
  baseline.rollup.groups ??= new Map();
  baseline.rollup.groups.set("ins_asn", new Map([["c_type_mix", new Map([
    [nullKey, { ...emptyAgg(), requests: 11 }],
    [emptyKey, { ...emptyAgg(), requests: 19 }],
  ])]]));
  const filled = rollupInsightsBaseline(baseline, {
    city: [], asn: [], scalar: [],
    dimension: [
      { dimension: "connection_type", c_type: "cellular", c_speed: null, w_cnt: 1 },
      { dimension: "connection_type", c_type: "cellular", c_speed: "", w_cnt: 2 },
    ],
  });
  const rows = filled.rows.dimension.filter((row) => row.dimension === "connection_type");
  expect(rows.map((row) => [row.c_speed, row.b_cnt])).toEqual([[null, 11], ["", 19]]);
});

it("defers connection mix when its category counts or typed total exceed safe integer precision", async () => {
  const { rollup } = await baselineRollup();
  const present = new Set([
    ...rollup.present ?? [], "ins_asn/c_type_mix", "ins_source/c_type", "ins_source/c_speed",
    "ins_source/!c_type_mix:exact_v1",
  ]);
  for (const counts of [[Number.MAX_SAFE_INTEGER + 1], [2 ** 52, 2 ** 52]]) {
    const groups = new Map(rollup.groups ?? []);
    groups.set("ins_asn", new Map([["c_type_mix", new Map(counts.map((requests, i) => [
      JSON.stringify(["cellular", String(i)]), { ...emptyAgg(), requests },
    ]))]]));
    expect(insightsDeferredDetectors({ ...rollup, present, groups, truncated: new Set() })
      .has("connection_type_mix")).toBe(true);
  }
});

it.each([
  ["false clean", [
    { dimension: "connection_type", c_type: "cellular", c_speed: "mobile", w_cnt: 20, b_cnt: 0 },
    { dimension: "connection_type", c_type: "broadband", c_speed: "fast", w_cnt: 80, b_cnt: 100 },
  ], [
    { dimension: "connection_type", c_type: "broadband", c_speed: "fast", w_cnt: 80, b_cnt: 100 },
  ], 1, 0],
  ["false firing", [
    { dimension: "connection_type", c_type: "cellular", c_speed: "mobile", w_cnt: 20, b_cnt: 10 },
    { dimension: "connection_type", c_type: "broadband", c_speed: "fast", w_cnt: 80, b_cnt: 90 },
  ], [
    { dimension: "connection_type", c_type: "cellular", c_speed: "mobile", w_cnt: 20, b_cnt: 10 },
    { dimension: "connection_type", c_type: "broadband", c_speed: "fast", w_cnt: 0, b_cnt: 90 },
  ], 0, 1],
] as const)("a cut category set can cause %s", async (_name, rows, cutRows, expectedFull, expectedCut) => {
  const evaluate = async (dimensionAggregateRows: readonly Row[]) => {
    const result = await handleInsights(
      { window_size_hrs: 1, baseline_hours: 1, end_time: new Date(T1).toISOString() },
      {
        now: new Date(T1), availableHistoryHours: 2,
        availableColumns: new Set(["c_type", "c_speed"]),
        dimensionAggregateRows: [...dimensionAggregateRows],
      },
    );
    return result.insights.find((card) => card.id === "connection_type_mix")!.items.length;
  };
  expect(await evaluate(rows)).toBe(expectedFull);
  expect(await evaluate(cutRows)).toBe(expectedCut);
  const { rollup } = await baselineRollup();
  const present = new Set([
    "ins_asn/c_type_mix", "ins_source/c_type", "ins_source/c_speed",
    "ins_source/!c_type_mix:exact_v1",
  ]);
  expect(insightsDeferredDetectors({
    ...rollup, present, truncated: new Set(["ins_asn/c_type_mix"]),
  }).has("connection_type_mix")).toBe(true);
});

it("uses detector-specific source fields instead of the group's union", async () => {
  const { rollup } = await baselineRollup();
  const covered = {
    ...rollup,
    present: new Set(["ins_url/url", "urls/url", "ins_source/url", "ins_source/status", "ins_source/!status:positive_v1"]),
  };
  expect(insightsDeferredDetectors(covered).has("error_spikes")).toBe(false);
  expect(insightsDeferredDetectors(covered).has("cache_collapse")).toBe(true);
});

it("defers per-URL cache detectors when an older producer classified any ins_url row", async () => {
  const cacheDetectors = ["cache_collapse", "cacheability_regression"];
  const base = await baselineRollup();
  const withInsUrl = (cacheV2Requests: number): RollupResult => ({
    ...base,
    rollup: {
      ...base.rollup,
      groups: new Map([...base.rollup.groups ?? [], ["ins_url", new Map([["url", new Map([
        ["/a", { ...emptyAgg(), requests: 10, cacheV2Requests: 10, hitRequests: 6, missRequests: 4 }],
        ["/b", { ...emptyAgg(), requests: 5, cacheV2Requests, passRequests: 5 }],
      ])]])]]),
      present: new Set([...base.rollup.present ?? [], "ins_url/url", "urls/url", "ins_source/url", "ins_source/cache"]),
    },
  });
  const pure = withInsUrl(5);
  for (const rollup of [pure.rollup, insightsBaselineRollup(pure).rollup]) {
    for (const id of cacheDetectors) expect(insightsDeferredDetectors(rollup).has(id), id).toBe(false);
  }
  const mixed = withInsUrl(4);
  for (const rollup of [mixed.rollup, insightsBaselineRollup(mixed).rollup]) {
    for (const id of cacheDetectors) expect(insightsDeferredDetectors(rollup).has(id), id).toBe(true);
  }
});

it("defers status-dependent detectors without usable-status proof", async () => {
  const { rollup } = await baselineRollup();
  const legacy = {
    ...rollup,
    present: new Set(["ins_url/url", "urls/url", "ins_source/url", "ins_source/status"]),
  };
  expect(insightsDeferredDetectors(legacy).has("error_spikes")).toBe(true);
  legacy.present.add("ins_source/!status:positive_v1");
  expect(insightsDeferredDetectors(legacy).has("error_spikes")).toBe(false);
});

it("requires per-URL error-count proof before evaluating new probe URLs", async () => {
  const { rollup } = await baselineRollup();
  const present = new Set([
    "ins_url/url", "urls/url", "ins_source/url", "ins_source/status",
    "ins_source/!status:positive_v1",
  ]);
  const covered = { ...rollup, present, truncated: new Set<string>() };
  expect(insightsDeferredDetectors(covered, "window").has("new_probe_urls")).toBe(true);
  present.add("ins_source/!probe_url:errors_v1");
  expect(insightsDeferredDetectors(covered, "window").has("new_probe_urls")).toBe(false);
  expect(insightsDeferredDetectors({
    ...covered, truncated: new Set(["ins_url/url"]),
  }, "window").has("new_probe_urls")).toBe(true);
});

it("requires a covered fingerprint alternative and an uncut session group", async () => {
  const { rollup } = await baselineRollup();
  const covered = {
    ...rollup,
    present: new Set([
      "ins_ip/rfd_ja3", "ins_ip/ip_sh", "ins_source/ja3", "ins_source/ip",
      "ins_source/asn", "ins_source/p_type", "ins_source/timestamp", "ins_source/edge_sid",
    ]),
    truncated: new Set<string>(),
  };
  expect(insightsDeferredDetectors(covered).has("residential_fingerprint_dispersion")).toBe(false);
  expect(insightsDeferredDetectors(covered, "baseline", "ja4").has("residential_fingerprint_dispersion")).toBe(true);
  expect(insightsDeferredDetectors(covered, "baseline", "ja3").has("residential_fingerprint_dispersion")).toBe(false);
  expect(insightsDeferredDetectors({ ...covered, truncated: new Set(["ins_ip/ip_sh"]) }).has("session_harvesting")).toBe(true);
  covered.present.delete("ins_source/ja3");
  expect(insightsDeferredDetectors(covered).has("residential_fingerprint_dispersion")).toBe(true);
});

it("requires the IP window group only for window coverage", async () => {
  const { rollup } = await baselineRollup();
  const covered = {
    ...rollup,
    present: new Set(["ins_ip/ip", "ins_source/ip", "ins_source/url", "ins_source/status", "ins_source/!status:positive_v1"]),
  };
  expect(insightsDeferredDetectors(covered).has("credential_enumeration")).toBe(false);
  expect(insightsDeferredDetectors(covered, "window").has("credential_enumeration")).toBe(true);
  covered.present.add("ins_ip/ip_win");
  const cut = { ...covered, truncated: new Set(["ins_ip/ip_win"]) };
  for (const id of ["credential_enumeration", "content_discovery"]) {
    expect(insightsDeferredDetectors(cut, "window").has(id)).toBe(true);
    expect(insightsDeferredDetectors(cut, "baseline").has(id)).toBe(false);
  }
});

it("keeps the shield schema fallback when source fields are not covered", async () => {
  const { rollup } = await baselineRollup();
  const shield = { ...rollup, present: new Set(["shield_routes/route"]) };
  expect(insightsSchemaUnevaluatedDetectors(shield).has("shield_path_degradation")).toBe(true);
  for (const field of ["rid", "prid", "edge", "pop", "ottfb"]) shield.present.add(`ins_source/${field}`);
  expect(insightsSchemaUnevaluatedDetectors(shield).has("shield_path_degradation")).toBe(true);
  shield.present.add("series5/origin");
  shield.uncutGroups = new Set([SHIELD_ROUTE_PROOF]);
  shield.series = new Map();
  shield.groups = new Map();
  expect(insightsSchemaUnevaluatedDetectors(shield).has("shield_path_degradation")).toBe(false);
});

it.each([
  ["method_drift", "method"], ["proxy_surge", "p_type"], ["ua_monoculture", "ua"], ["referer_monoculture", "referer"],
])("does not infer empty %s counts from source markers alone", async (id, field) => {
  const { rollup } = await baselineRollup();
  rollup.present = new Set([`ins_source/${field}`]);
  rollup.fields.delete(field);
  rollup.fieldTotals?.delete(field);
  rollup.uncutGroups?.delete(`all_fields/${field}`);
  expect(insightsDeferredDetectors(rollup, "window").has(id)).toBe(true);
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(true);
  const missing = { ...rollup, fieldTotals: undefined };
  rollup.fieldTotals = new Map([[field, 0]]);
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(false);
  for (const parts of [[missing, rollup], [rollup, missing]]) {
    expect(insightsDeferredDetectors(mergeRollups(parts)).has(id)).toBe(true);
  }
  expect(insightsDeferredDetectors(mergeRollups([rollup, rollup])).has(id)).toBe(false);
  rollup.fieldTotals.set(field, 50);
  rollup.fields.set(field, new Map([["example", 20]]));
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(true);
});

it("loads a PCR-only baseline without unrelated URL counts or latency", async () => {
  const result = await baselineRollup();
  result.rollup.present = new Set(["ins_url/pcr", "ins_source/!status:positive_v1",
    ...GENERATED_INSIGHT_SUMMARY_CONTRACT.payload_compression_regression.required_fields.map((field) => `ins_source/${field}`)]);
  result.rollup.groups = new Map([["ins_url", new Map([["pcr", new Map([
    ["/app.js", { ...emptyAgg(), requests: 80, count: 1 }],
  ])]])]]);
  const baseline = rollupInsightsBaseline(insightsBaselineRollup(result), {
    city: [], dimension: [], asn: [], scalar: [], url: [{ url: "/app.js", pcr_w_total: 20, pcr_w_uncomp: 18 }],
  });
  expect(baseline.rows.url).toMatchObject([{ pcr_b_total: 80, pcr_b_uncomp: 1 }]);
});

it("requires source coverage for the selected botnet fingerprint even when sketches are present", async () => {
  const { rollup } = await baselineRollup();
  rollup.present = new Set(["all_fields_ip/ja3", "all_fields_ip/ja4", "ins_source/ip", "ins_source/ja3"]);
  expect(insightsSchemaUnevaluatedDetectors(rollup, "ja4").has("botnet_grouping")).toBe(true);
  expect(insightsSchemaUnevaluatedDetectors(rollup, "ja3").has("botnet_grouping")).toBe(false);
  rollup.present.add("ins_source/ja4");
  expect(insightsSchemaUnevaluatedDetectors(rollup, "ja4").has("botnet_grouping")).toBe(false);
  rollup.present.delete("ins_source/ip");
  expect(insightsSchemaUnevaluatedDetectors(rollup, "ja4").has("botnet_grouping")).toBe(true);
});

it.each([
  ["city_surges", ["city", "country"], ["dims/city"]],
  ["city_error_spikes", ["city", "country", "status"], ["dims/city"]],
  ["new_city_traffic", ["city", "country"], ["dims/city"]],
  ["new_country_traffic", ["country"], []],
  ["asn_concentration", ["asn"], []],
  ["proxy_surge", ["p_type"], []],
  ["ua_monoculture", ["ua"], []],
  ["waf_signal_spikes", ["waf_sig"], []],
  ["cipher_spread", ["tls_ciphers_sha", "ip"], ["all_fields_ip/tls_ciphers_sha"]],
  ["origin_error_rate", ["ost"], []],
  ["referer_monoculture", ["referer"], []],
  ["method_drift", ["method"], []],
  ["new_asn_traffic", ["asn"], []],
  ["http3_fallback", ["transport"], []],
  ["cache_hit_cliff", ["cache"], []],
] as const)("%s needs historical source coverage, including valid-empty fields", async (id, fields, groups) => {
  const { rollup } = await baselineRollup();
  rollup.present = new Set(groups);
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(true);
  for (const field of fields) rollup.present.add(`ins_source/${field}`);
  if ((fields as readonly string[]).includes("status")) rollup.present.add("ins_source/!status:positive_v1");
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(false);
  rollup.present.delete(`ins_source/${fields[0]}`);
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(true);
});

it.each([
  ["tail_latency", ["url", "elapsed"], ["ins_url/url", "urls/url"]],
  ["origin_ip_failure", ["oip", "ost"], ["dims/oip"]],
] as const)("%s requires window coverage but not unrelated historical coverage", async (id, fields, groups) => {
  const { rollup } = await baselineRollup();
  rollup.present = new Set();
  expect(insightsDeferredDetectors(rollup, "baseline").has(id)).toBe(false);
  expect(insightsDeferredDetectors(rollup, "window").has(id)).toBe(true);
  for (const field of fields) rollup.present.add(`ins_source/${field}`);
  for (const group of groups) rollup.present.add(group);
  expect(insightsDeferredDetectors(rollup, "window").has(id)).toBe(false);
  if (id === "origin_ip_failure") {
    expect(insightsDeferredDetectors({ ...rollup, truncated: new Set(["dims/oip"]) }, "window").has(id)).toBe(true);
    expect(insightsDeferredDetectors({ ...rollup, uncutGroups: new Set() }, "window").has(id)).toBe(true);
  }
});

it.each([
  "request_size_anomaly", "network_asn_health", "region_latency",
  "origin_latency_spike", "timeout_split", "payload_compression_regression", "crawler_disparity",
])("%s keeps its full raw baseline when summaries lack its aggregates", async (id) => {
  const { rollup } = await baselineRollup();
  const aggregates = new Set<string>(
    (GENERATED_INSIGHT_SUMMARY_CONTRACT as Record<string, { all?: readonly string[] }>)[id].all ?? [],
  );
  rollup.present = new Set([
    ...[...rollup.present ?? []].filter((key) => !aggregates.has(key)),
    "all_fields_ip/_ref_stem", ...fullCoverageFields.map((f) => `ins_source/${f}`),
  ]);
  expect(insightsDeferredDetectors(rollup).has(id)).toBe(true);
});

it("retains source coverage when the baseline is transferred", async () => {
  const baseline = await baselineRollup();
  baseline.rollup.present!.add("ins_source/conn_requests");
  const copy = insightsBaselineRollup(baseline);
  expect(copy.rollup.present?.has("ins_source/conn_requests")).toBe(true);
});

it("retains complete category evidence when the baseline is transferred", async () => {
  const baseline = await baselineRollup();
  for (const id of ["new_asn_traffic", "new_country_traffic", "new_city_traffic"] as const) {
    const requirement = GENERATED_INSIGHT_SUMMARY_CONTRACT[id];
    for (const field of requirement.required_fields) baseline.rollup.present!.add(`ins_source/${field}`);
    for (const group of requirement.uncut ?? []) {
      baseline.rollup.present!.add(group);
      (baseline.rollup.uncutGroups ??= new Set()).add(group);
      baseline.rollup.truncated.delete(group);
    }
    expect(insightsDeferredDetectors(baseline.rollup).has(id)).toBe(false);
    expect(insightsDeferredDetectors(insightsBaselineRollup(baseline).rollup).has(id)).toBe(false);
  }
});

describe("insights baseline from summaries vs raw DuckDB over the same rows", () => {
  const engine = new ParquetEngine();
  const lease = engine.lease([]);
  let read: DuckDBReadContext;

  beforeAll(async () => {
    for (const file of RAW) {
      await lease.ingestFile(file.key, `${file.key}.parquet`, BUFFERS[file.key], undefined, undefined, "request", {
        deferView: true,
      });
    }

    await lease.publishView();
    read = lease.readContext();
    await read.executeSql(`
      ALTER VIEW requests RENAME TO requests_orig;
      CREATE VIEW requests AS SELECT * EXCLUDE (_fla_source_fields_v1),
        '${sourceMarker(fullCoverageFields)}' AS _fla_source_fields_v1,
        0 AS req_header_bytes,
        0 AS ttl,
        0 AS hits,
        0 AS age,
        0 AS oretries,
        0 AS oconnect_ms,
        0 AS ottfb,
        0.0 AS ploss,
        0 AS rtt_var,
        0.0 AS retrans,
        'tcp' AS transport,
        '' AS resp_header_content_encoding
      FROM requests_orig
    `);

  }, 60_000);

  afterAll(async () => {
    lease.release();
    await engine.reset();
  });

  const scan = (fromMs: number, builder: (table: string, start: string) => string) =>
    read.executeSql(`WITH s AS (SELECT * FROM requests WHERE ts_ms >= ${fromMs} AND ts_ms < ${T1})
      SELECT * FROM (${builder("s", new Date(WINDOW_START).toISOString())})`, [], signal);

  it("does not claim an ASN is new when its baseline top-K is cut", async () => {
    const baseline = await baselineRollup();
    baseline.rollup.present!.add("ins_source/asn");
    baseline.rollup.fields.set("asn", new Map(Array.from({ length: 2000 }, (_, i) => [String(100000 + i), 2])));
    baseline.rollup.dims.set("proto", new Map([["HTTP/2", { ...emptyAgg(), requests: 4001 }]]));
    baseline.rollup.truncated.add("all_fields/asn");
    await read.executeSql(`ALTER VIEW requests RENAME TO requests_prior_asn;
      CREATE VIEW requests AS SELECT * EXCLUDE (asn, timestamp, ts_ms),
        CASE WHEN i < 4000 THEN 100000 + CAST(i // 2 AS INTEGER) ELSE 64512 END AS asn,
        epoch_ms(CASE WHEN i < 4001 THEN ${T0} + 1000 ELSE ${WINDOW_START} + 1000 END) AS timestamp,
        CASE WHEN i < 4001 THEN ${T0} + 1000 ELSE ${WINDOW_START} + 1000 END AS ts_ms
      FROM (SELECT * FROM requests_prior_asn LIMIT 1) CROSS JOIN range(4021) AS r(i)`);
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const request = { ...body, detectors: ["new_asn_traffic"] };
      const options = { signal, maskIps: false, filters: [], engine: read };
      const raw = await queryCloudInsights(request, options);
      const hybrid = await queryCloudInsights(request, { ...options, baseline });
      expect(raw.insights[0].items).toEqual([]);
      expect(hybrid.insights[0]).toMatchObject({ placeholder: true, items: [] });
    } finally {
      vi.useRealTimers();
      await read.executeSql(`DROP VIEW requests; ALTER VIEW requests_prior_asn RENAME TO requests`);
    }
  });

  it("does not compare raw fingerprint findings against an unproven summary baseline", async () => {
    const baseline = await baselineRollup();
    baseline.rollup.present = new Set([
      ...baseline.rollup.present ?? [], "ins_source/ip", "ins_source/ja4", "all_fields_ip/ja4",
    ]);
    baseline.rollup.fields.delete("ja4");
    await read.executeSql(`ALTER VIEW requests RENAME TO requests_prior_fingerprint;
      CREATE VIEW requests AS SELECT * EXCLUDE (ja4), 'fp' AS ja4 FROM requests_prior_fingerprint`);
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, {
        signal, maskIps: false, filters: [], engine: read, baseline,
      });
      expect(result.insights[0].summary).toBe("Computing baseline…");
      expect(result.insights[0]).toMatchObject({ severity: "info", items: [], placeholder: true });
      expect(result.deferred_detectors).toContain("botnet_grouping");
    } finally {
      vi.useRealTimers();
      await read.executeSql(`DROP VIEW requests; ALTER VIEW requests_prior_fingerprint RENAME TO requests`);
    }
  });

  it.each(["values", "source"] as const)("keeps a fingerprint follow-up when hybrid window %s is missing", async (missing) => {
    const baseline = await baselineRollup();
    const fields = fullCoverageFields.filter((field) => missing !== "source" || field !== "ja4");
    settings.extra.add("ja3");
    await read.executeSql(`ALTER VIEW requests RENAME TO requests_prior_fingerprint;
      CREATE VIEW requests AS SELECT * EXCLUDE (ja3, ja4, _fla_source_fields_v1),
        'fp' AS ja3, NULL::VARCHAR AS ja4,
        '${sourceMarker(fields)}' AS _fla_source_fields_v1 FROM requests_prior_fingerprint`);
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, {
        signal, maskIps: false, filters: [], engine: read, baseline,
      });
      expect(result.insights[0]).toMatchObject({ placeholder: true, items: [] });
      expect(result.deferred_detectors).toContain("botnet_grouping");
    } finally {
      settings.extra.delete("ja3");
      vi.useRealTimers();
      await read.executeSql(`DROP VIEW requests; ALTER VIEW requests_prior_fingerprint RENAME TO requests`);
    }
  });

  it("fills each window row's baseline from summaries as the raw scan counts it", async () => {
    const [raw, windowOnly] = await Promise.all([T0, WINDOW_START].map(async (from) => ({
      city: await scan(from, _coalesced_city_aggregates),
      dimension: await scan(from, _coalesced_dim_aggregates),
      asn: await scan(from, _coalesced_asn_aggregates),
      scalar: await scan(from, _coalesced_scalar_aggregates),
    })));
    const [rawTotal] = await read.executeSql(
      `SELECT COUNT(*) AS n FROM requests WHERE ts_ms >= ${T0} AND ts_ms < ${WINDOW_START}`, [], signal);
    const baseline = rollupInsightsBaseline(await baselineRollup(), windowOnly);

    expect(baseline.baselineRequests).toBe(Number(rawTotal.n));

    expect(byKey(baseline.rows.city, cityKey, "b_cnt")).toEqual(byKey(raw.city, cityKey, "b_cnt"));
    const rawErrors = byKey(raw.city, cityKey, "b_errors_4xx");
    const errors = byKey(baseline.rows.city, cityKey, "b_errors_4xx");
    for (const [key, n] of Object.entries(rawErrors)) expect(errors[key], key).toBeGreaterThanOrEqual(n);
    expect(Object.values(errors).reduce((a, b) => a + b, 0))
      .toBeGreaterThan(Object.values(rawErrors).reduce((a, b) => a + b, 0));

    const country = (rows: readonly Row[]) => rows.filter((r) => r.dimension === "country");
    const countryKey = (row: Row) => String(row.country);
    expect(byKey(country(baseline.rows.dimension), countryKey, "b_cnt"))
      .toEqual(byKey(country(raw.dimension), countryKey, "b_cnt"));
    expect(byKey(country(baseline.rows.dimension), countryKey, "w_cnt"))
      .toEqual(byKey(country(raw.dimension), countryKey, "w_cnt"));

    const asnKey = (row: Row) => String(row.asn);
    const asns = (rows: readonly Row[]) => rows.filter((r) => r.asn != null);
    expect(byKey(asns(baseline.rows.asn), asnKey, "b_cnt")).toEqual(byKey(asns(raw.asn), asnKey, "b_cnt"));

    for (const column of ["b_hits", "b_miss", "b_quic", "b_tr_total", "w_hits", "w_miss"]) {
      expect(Number(baseline.rows.scalar[0][column] ?? 0), column).toBe(Number(raw.scalar[0][column] ?? 0));
    }
    expect(Number(raw.scalar[0].b_hits)).toBeGreaterThan(0);
  });

  it("evaluates the summarized detectors as the raw path does, with summary labels and data-through", async () => {
    const options = { signal, maskIps: false, filters: [], engine: read };
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    const baseline = await baselineRollup();
    const [raw, rolled] = await (async () => {
      try {
        return [
          await queryCloudInsights(body, options),
          await queryCloudInsights(body, { ...options, baseline }),
        ];
      } finally {
        vi.useRealTimers();
      }
    })();

    expect(raw).not.toHaveProperty("rollup");
    expect(raw).not.toHaveProperty("deferred_detectors");
    expect(rolled.rollup).toMatchObject({
      data_from: new Date(T0).toISOString(),
      data_through: new Date(WINDOW_START).toISOString(),
      lower_bound: [],
    });
    expect(rolled.rollup!.approximate).toEqual(expect.arrayContaining(["city_surges", "city_error_spikes", "new_city_traffic"]));
    expect(rolled.window_total_requests).toBe(raw.window_total_requests);
    expect(rolled.insights.map((c) => c.id)).toEqual(raw.insights.map((c) => c.id));
    expect(raw.insights.filter((c) => c.not_evaluated?.reason === "value_coverage").map((c) => c.id)).toEqual([
      "error_spikes", "botnet_grouping", "credential_enumeration", "content_discovery", "city_error_spikes", "repeated_patterns_fp",
      "new_probe_urls", "impossible_distance",
      "image_optimization_opportunities", "payload_compression_regression", "residential_fingerprint_dispersion",
    ]);
    const ids = raw.insights.map((c) => c.id);
    const deferredSet = insightsDeferredDetectors(baseline.rollup);
    const schemaUnevaluatedSet = insightsSchemaUnevaluatedDetectors(baseline.rollup);
    const deferred = ids.filter((id) => deferredSet.has(id));
    expect(deferred).toEqual([
      "error_spikes",
      "low_and_slow",
      "credential_enumeration",
      "content_discovery",
      "city_surges",
      "city_error_spikes",
      "city_latency_regressions",
      "new_city_traffic",
      "new_country_traffic",
      "latency_regression",
      "asn_concentration",
      "proxy_surge",
      "ua_monoculture",
      "request_size_anomaly",
      "waf_signal_spikes",
      "network_asn_health",
      "region_latency",
      "new_probe_urls",
      "cipher_spread",
      "connection_abuse",
      "origin_latency_spike",
      "origin_error_rate",
      "cache_collapse",
      "cacheability_regression",
      "asn_metro_performance",
      "referer_monoculture",
      "method_drift",
      "new_asn_traffic",
      "asn_hosting_shift",
      "metro_delivery_degradation",
      "connection_type_mix",
      "pop_latency_regression",
      "http3_fallback",
      "cache_hit_cliff",
      "payload_compression_regression",
      "session_harvesting",
      "timeout_split",
      "crawler_disparity",
      "stale_browser_version",
      "orphaned_deep_crawl",
      "residential_fingerprint_dispersion",
      "fastly_error_spike",
    ]);
    expect([...schemaUnevaluatedSet]).toEqual(["shield_path_degradation", "botnet_grouping"]);
    expect(rolled.deferred_detectors).toEqual(ids.filter((id) =>
      ["botnet_grouping", "residential_fingerprint_dispersion"].includes(id)
      || (deferred.includes(id) && raw.insights.find((card) => card.id === id)?.not_evaluated?.reason !== "value_coverage"),
    ));
    expect((rolled as { unevaluated_detectors?: { id: string; reason: string }[] })
      .unevaluated_detectors?.filter((item) => item.reason === "summary_schema")).toEqual([
      { id: "shield_path_degradation", reason: "summary_schema" },
    ]);
    expect(ids).toEqual(expect.arrayContaining(["city_surges", "new_country_traffic", "asn_concentration", "cache_hit_cliff"]));
    const strip = (items: { baseline_val: number | null; baseline_label?: string }[], dropBaseline: boolean) =>
      items.map(({ baseline_label: _, baseline_val, ...rest }) => (dropBaseline ? rest : { ...rest, baseline_val }));
    for (const card of rolled.insights) {
      const rawCard = raw.insights.find((c) => c.id === card.id)!;
      if (rolled.deferred_detectors?.includes(card.id)) {
        expect(card, card.id).toMatchObject({ severity: "info", summary: "Computing baseline…", items: [], placeholder: true });
        continue;
      }
      if (rawCard.not_evaluated?.reason === "value_coverage") {
        expect(card, card.id).toMatchObject({ not_evaluated: { reason: "value_coverage" }, items: [] });
        continue;
      }
      if (deferred.includes(card.id)) {
        expect(card, card.id).toMatchObject({ severity: "info", summary: "Computing baseline…", items: [], placeholder: true });
        continue;
      }
      if ("not_evaluated" in card && card.not_evaluated) {
        expect(card, card.id).toMatchObject({
          severity: "info",
          items: [],
          placeholder: false,
          not_evaluated: { reason: "summary_schema" },
        });
        expect(card.summary, card.id).toMatch(/^Not evaluated:/);
        continue;
      }
      const approximate = rolled.rollup!.approximate.includes(card.id);
      expect(card.severity, card.id).toBe(rawCard.severity);
      expect(strip(card.items, approximate), card.id).toEqual(strip(rawCard.items, approximate));
      for (const item of card.items) {
        const wantLabel = card.id === "tail_latency"
          ? (approximate ? "≈ P50" : "P50")
          : (approximate ? "≈ baseline" : undefined);
        expect(item.baseline_label, card.id).toBe(wantLabel);
      }
    }
    expect(rolled.insights.find((c) => c.id === "city_error_spikes")!.not_evaluated)
      .toEqual({ reason: "value_coverage" });
  });

  it("labels detectors over cut top-K counts as lower bounds, or estimates for ratios", async () => {
    const result = await baselineRollup();
    const truncated: RollupResult = {
      ...result,
      rollup: { ...result.rollup, truncated: new Set(["all_fields/ua", "all_fields/cache", "dims/city"]),
        present: new Set([...result.rollup.present ?? [], "all_fields_ip/tls_ciphers_sha",
          ...["ua", "cache", "city", "country", "status", "ip", "tls_ciphers_sha"].map((f) => `ins_source/${f}`)]),
      },
    };
    const { meta, source } = rollupInsightsBaseline(truncated, { city: [], dimension: [], asn: [], scalar: [] });
    expect(meta.lower_bound).toEqual(["ua_monoculture"]);
    expect(meta.approximate.toSorted()).toEqual([
      "cache_hit_cliff",
      "cipher_spread",
      "city_error_spikes",
      "city_surges",
      "new_city_traffic",
    ]);

    const ua = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["ua"]),
      availableHistoryHours: 1,
      dimensionAggregateRows: [
        { dimension: "ua", ua: "bot", w_cnt: 90, b_cnt: 1 },
        { dimension: "ua", ua: null, w_cnt: 10, b_cnt: 99 },
      ],
      windowTotalRequests: 100,
      baselineTotalRequests: 100,
      baselineSource: source,
    });
    expect(ua.insights.find((c) => c.id === "ua_monoculture")!.items)
      .toMatchObject([{ label: "bot", baseline_val: 1, baseline_label: "≥ baseline" }]);
  });

  it("reads the unfiltered baseline range from summaries, never the window's", async () => {
    const log = { json: [] as string[], files: [] as string[] };
    const source = fixtureSource([fixturePage(RAW)], BUFFERS, log, [fixturePage(fixtureFiles("window"))]);
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    const result = await insightsBaselineFromRollup(body, [], source, signal).finally(() => vi.useRealTimers());
    expect(result).toMatchObject({ dataFromMs: T0, dataThroughMs: WINDOW_START });
    const none = { city: [], dimension: [], asn: [], scalar: [] };
    expect(rollupInsightsBaseline(result!, none).baselineRequests)
      .toBe(rollupInsightsBaseline(await baselineRollup(), none).baselineRequests);
    expect(log.files.toSorted()).toEqual(BASELINE_WINDOWS.map((f) => f.key).toSorted());

    const filtered = { json: [] as string[], files: [] as string[] };
    const country = [{ field: "country", operator: "eq", value: "US" }] as never;
    expect(await insightsBaselineFromRollup(body, country,
      fixtureSource([fixturePage(RAW)], BUFFERS, filtered, [fixturePage(fixtureFiles("window"))]), signal)).toBeNull();
    expect(filtered).toEqual({ json: [], files: [] });
  });

  it("url detectors read ins_url baselines and match raw, skipping absent URLs when truncated", async () => {
    const base = await baselineRollup();
    const h = new Histogram();
    h.min = 50_000;
    h.max = 50_000;
    h.buckets.set(BOUNDS.findIndex((b) => b > 50_000) - 1, 25);

    const insUrlMap = new Map([
      ["/err", { ...emptyAgg(), requests: 100, cacheV2Requests: 100, status5xx: 1, hitRequests: 0, missRequests: 0, passRequests: 0 }],
      ["/collapse", { ...emptyAgg(), requests: 100, cacheV2Requests: 100, status5xx: 0, hitRequests: 90, missRequests: 10, passRequests: 0 }],
      ["/pass", { ...emptyAgg(), requests: 100, cacheV2Requests: 100, status5xx: 0, hitRequests: 0, missRequests: 0, passRequests: 5 }],
      ["/slow", { ...emptyAgg(), requests: 50, cacheV2Requests: 50, status5xx: 0, hitRequests: 0, missRequests: 0, passRequests: 0 }],
    ]);
    const urlsMap = new Map([
      ["/slow", { ...emptyAgg(), requests: 50, elapsedCount: 25, hists: { ...emptyAgg().hists, elapsed: h } }],
    ]);
    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([
          ["ins_url", new Map([["url", insUrlMap]])],
          ["urls", new Map([["url", urlsMap]])],
        ]),
        present: new Set([...(base.rollup.present ?? []), "ins_url/url", "urls/url",
          "ins_source/url", "ins_source/status", "ins_source/!status:positive_v1", "ins_source/cache", "ins_source/elapsed"]),
      },
    };
    const urlRows = [
      { url: "/err", w_total: 20, w_5xx: 10, w_hits: 0, w_miss: 0, w_pass: 0, w_lat_total: 0, w_p95: 0, w_p99: 0, w_p50: 0 },
      { url: "/collapse", w_total: 20, w_5xx: 0, w_hits: 2, w_miss: 18, w_pass: 0, w_lat_total: 0, w_p95: 0, w_p99: 0, w_p50: 0 },
      { url: "/pass", w_total: 20, w_5xx: 0, w_hits: 0, w_miss: 0, w_pass: 18, w_lat_total: 0, w_p95: 0, w_p99: 0, w_p50: 0 },
      { url: "/slow", w_total: 20, w_5xx: 0, w_hits: 0, w_miss: 0, w_pass: 0, w_lat_total: 20, w_p95: 500, w_p99: 600, w_p50: 100 },
    ];

    const { rows, source, meta } = rollupInsightsBaseline(covered, {
      url: urlRows,
      city: [],
      dimension: [],
      asn: [],
      scalar: [],
    });

    for (const id of ["error_spikes", "cache_collapse", "cacheability_regression", "latency_regression"]) {
      expect(source.deferred.has(id), id).toBe(false);
    }
    expect(meta.approximate).toContain("latency_regression");
    expect(meta.approximate).not.toContain("error_spikes");

    const env = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["url", "status", "cache", "elapsed"]),
      availableHistoryHours: 1,
      urlAggregateRows: rows.url,
      scalarAggregateRows: rows.scalar,
      windowTotalRequests: 80,
      baselineTotalRequests: 350,
      baselineSource: source,
    });
    expect(env.insights.find((c) => c.id === "error_spikes")!.items).toMatchObject([{ label: "/err", baseline_val: 1 }]);
    expect(env.insights.find((c) => c.id === "cache_collapse")!.items).toMatchObject([{ label: "/collapse", baseline_val: 90 }]);
    expect(env.insights.find((c) => c.id === "cacheability_regression")!.items).toMatchObject([{ label: "/pass", baseline_val: 5 }]);
    expect(env.insights.find((c) => c.id === "latency_regression")!.items).toMatchObject([
      { label: "/slow", baseline_label: "≈ baseline" },
    ]);

    // Truncated baseline: absent URL must be skipped by error_spikes, while tail_latency still runs.
    const truncated: RollupResult = {
      ...covered,
      rollup: { ...covered.rollup, truncated: new Set([...covered.rollup.truncated, "ins_url/url"]) },
    };
    const truncRes = rollupInsightsBaseline(truncated, {
      url: [{ url: "/absent-5xx", w_total: 25, w_5xx: 20, w_hits: 0, w_miss: 0, w_pass: 0, w_lat_total: 25, w_p95: 100, w_p99: 600, w_p50: 50 }],
      city: [],
      dimension: [],
      asn: [],
      scalar: [],
    });
    const truncEnv = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["url", "status", "cache", "elapsed"]),
      availableHistoryHours: 1,
      urlAggregateRows: truncRes.rows.url,
      scalarAggregateRows: truncRes.rows.scalar,
      windowTotalRequests: 25,
      baselineTotalRequests: 350,
      baselineSource: truncRes.source,
    });
    expect(truncEnv.insights.find((c) => c.id === "error_spikes")!.items).toEqual([]);
    expect(truncEnv.insights.find((c) => c.id === "tail_latency")!.items).toMatchObject([{ label: "/absent-5xx" }]);
  });

  it("ip detectors read ins_ip baselines and label lower bounds when truncated", async () => {
    const base = await baselineRollup();
    const insIpMap = new Map([
      ["1.2.3.4", { ...emptyAgg(), requests: 5, errors: 2, count: 3 }],
    ]);
    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([["ins_ip", new Map([["ip", insIpMap]])]]),
        present: new Set([...(base.rollup.present ?? []), "ins_ip/ip", "ins_source/ip", "ins_source/status", "ins_source/!status:positive_v1", "ins_source/url"]),
      },
    };
    const ipRows = [
      { ip: "1.2.3.4", ce_w_denied: 30, ce_w_attempts: 40, ce_w_paths: 5, w_total: 40, cd_w_404: 35, cd_distinct_404: 20 },
    ];

    const { rows, source } = rollupInsightsBaseline(covered, {
      ip: ipRows,
      city: [],
      dimension: [],
      asn: [],
      scalar: [],
    });
    expect(source.deferred.has("credential_enumeration")).toBe(false);
    expect(source.deferred.has("content_discovery")).toBe(false);

    const env = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["ip", "url", "status"]),
      availableHistoryHours: 1,
      urlAggregateRows: [],
      ipSecurityRows: rows.ip,
      repeatedPatternsRows: [],
      repeatedPatternsFpRows: [],
      windowTotalRequests: 40,
      baselineTotalRequests: 100,
      baselineSource: source,
    });
    expect(env.insights.find((c) => c.id === "credential_enumeration")!.items).toMatchObject([
      { label: "1.2.3.4", baseline_val: 2 },
    ]);
    expect(env.insights.find((c) => c.id === "content_discovery")!.items).toMatchObject([
      { label: "1.2.3.4", baseline_val: 3 },
    ]);

    const truncated: RollupResult = {
      ...covered,
      rollup: { ...covered.rollup, truncated: new Set([...covered.rollup.truncated, "ins_ip/ip"]) },
    };
    const truncRes = rollupInsightsBaseline(truncated, {
      ip: [{ ip: "9.9.9.9", ce_w_denied: 30, ce_w_attempts: 40, ce_w_paths: 5, w_total: 40, cd_w_404: 35, cd_distinct_404: 20 }],
      city: [],
      dimension: [],
      asn: [],
      scalar: [],
    });
    expect(truncRes.meta.lower_bound).toEqual(expect.arrayContaining(["credential_enumeration", "content_discovery"]));
    const truncEnv = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["ip", "url", "status"]),
      availableHistoryHours: 1,
      urlAggregateRows: [],
      ipSecurityRows: truncRes.rows.ip,
      repeatedPatternsRows: [],
      repeatedPatternsFpRows: [],
      windowTotalRequests: 40,
      baselineTotalRequests: 100,
      baselineSource: truncRes.source,
    });
    expect(truncEnv.insights.find((c) => c.id === "credential_enumeration")!.items).toMatchObject([
      { label: "9.9.9.9", baseline_val: 0, baseline_label: "≥ baseline" },
    ]);
  });

  it("city and pop latency regressions from ins_lat", async () => {
    const base = await baselineRollup();
    const h = new Histogram();
    h.min = 50_000;
    h.max = 50_000;
    h.buckets.set(BOUNDS.findIndex((b) => b > 50_000) - 1, 60);

    const insLatCity = new Map([
      [JSON.stringify(["Springfield", "IL", "US"]), { ...emptyAgg(), requests: 60, elapsedCount: 60, hists: { ...emptyAgg().hists, elapsed: h } }],
    ]);
    const insLatPop = new Map([
      ["ORD", { ...emptyAgg(), requests: 60, elapsedCount: 60, hists: { ...emptyAgg().hists, elapsed: h } }],
    ]);
    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([
          ["ins_lat", new Map([["city", insLatCity], ["pop", insLatPop]])],
        ]),
        present: new Set([...(base.rollup.present ?? []), "ins_lat/city", "ins_lat/pop",
          "ins_source/city", "ins_source/region", "ins_source/country", "ins_source/pop", "ins_source/elapsed"]),
      },
    };
    const cityRows = [
      { city: "Springfield", region: "IL", country: "US", w_cnt: 20, w_errors_4xx: 0, w_lat_total: 20, w_p95: 700 },
      { city: "Springfield", region: "MO", country: "US", w_cnt: 20, w_errors_4xx: 0, w_lat_total: 20, w_p95: 700 },
    ];
    const geoRows = [
      { pop: "ORD", server_region: null, metro: null, w_lat_total: 30, w_p95: 250 },
      { pop: null, server_region: "US-Central", metro: null, w_lat_total: 30, w_p95: 250 },
    ];

    const { rows, source, meta } = rollupInsightsBaseline(covered, {
      city: cityRows,
      dimension: [],
      asn: [],
      geo: geoRows,
      scalar: [],
    });

    expect(source.deferred.has("city_latency_regressions")).toBe(false);
    expect(source.deferred.has("pop_latency_regression")).toBe(false);
    expect(meta.approximate).toEqual(expect.arrayContaining(["city_latency_regressions", "pop_latency_regression"]));

    const env = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["city", "region", "country", "pop", "elapsed"]),
      availableHistoryHours: 1,
      cityAggregateRows: rows.city,
      dimensionAggregateRows: rows.dimension,
      geoLatencyRows: rows.geo,
      windowTotalRequests: 40,
      baselineTotalRequests: 120,
      baselineSource: source,
    });
    expect(env.insights.find((c) => c.id === "city_latency_regressions")!.items).toMatchObject([
      { label: "Springfield, IL, US", baseline_label: "≈ baseline" },
    ]);
    expect(env.insights.find((c) => c.id === "pop_latency_regression")!.items).toMatchObject([
      { label: "ORD", baseline_label: "≈ baseline" },
    ]);
  });

  it("region_latency from ins_lat", async () => {
    const base = await baselineRollup();
    const bHist = new Histogram();
    for (let i = 0; i < 30; i++) bHist.add(50_000);
    const bAgg = emptyAgg();
    const insLatRegion = new Map([
      ["US-Central", { ...bAgg, requests: 30, elapsedCount: 30, hists: { ...bAgg.hists, elapsed: bHist }, elapsedHist: bHist.toBytes() }],
    ]);
    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([
          ["ins_lat", new Map([["server_region", insLatRegion]])],
        ]),
        present: new Set([
          ...(base.rollup.present ?? []),
          "ins_lat/server_region",
          "ins_source/server_region",
          "ins_source/elapsed",
        ]),
      },
    };
    const geoRows = [
      { pop: null, server_region: "US-Central", metro: null, w_lat_total: 30, w_p95: 300 },
    ];
    const transferred = insightsBaselineRollup(covered);
    expect(transferred.rollup.present?.has("ins_lat/server_region")).toBe(true);

    const { rows, source, meta } = rollupInsightsBaseline(transferred, {
      city: [],
      dimension: [],
      asn: [],
      geo: geoRows,
      scalar: [],
    });
    expect(source.deferred.has("region_latency")).toBe(false);
    expect(meta.approximate).toContain("region_latency");

    const env = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["server_region", "elapsed"]),
      availableHistoryHours: 1,
      cityAggregateRows: rows.city,
      dimensionAggregateRows: rows.dimension,
      geoLatencyRows: rows.geo,
      windowTotalRequests: 30,
      baselineTotalRequests: 30,
      baselineSource: source,
    });
    expect(env.insights.find((c) => c.id === "region_latency")!.items).toMatchObject([
      { label: "US-Central", baseline_label: "≈ baseline" },
    ]);

    const legacy = {
      ...transferred,
      rollup: {
        ...transferred.rollup,
        present: new Set([...(transferred.rollup.present ?? [])].filter((k) => k !== "ins_lat/server_region")),
      },
    };
    expect(insightsDeferredDetectors(legacy.rollup).has("region_latency")).toBe(true);
  });

  it("origin_latency_spike and timeout_split from ins_lat", async () => {
    const base = await baselineRollup();
    const ottfbHist = new Histogram();
    const connectHist = new Histogram();
    const readHist = new Histogram();
    for (let i = 0; i < 120; i++) {
      ottfbHist.add(500_000);
      connectHist.add(500_000);
      readHist.add(500_000);
    }
    const bAgg = emptyAgg();
    const insLatOttfb = new Map([
      ["all", { ...bAgg, requests: 120, elapsedCount: 120, hists: { ...bAgg.hists, elapsed: ottfbHist }, elapsedHist: ottfbHist.toBytes() }],
    ]);
    const insLatTs = new Map([
      ["connect", { ...bAgg, requests: 120, elapsedCount: 120, hists: { ...bAgg.hists, elapsed: connectHist }, elapsedHist: connectHist.toBytes() }],
      ["read", { ...bAgg, requests: 120, elapsedCount: 120, hists: { ...bAgg.hists, elapsed: readHist }, elapsedHist: readHist.toBytes() }],
    ]);
    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([
          ["ins_lat", new Map([["ottfb", insLatOttfb], ["timeout_split", insLatTs]])],
        ]),
        present: new Set([
          ...(base.rollup.present ?? []),
          "ins_lat/ottfb",
          "ins_lat/timeout_split",
          "ins_source/ottfb",
          "ins_source/oconnect_ms",
        ]),
      },
    };
    const scalarRows = [
      {
        w_quic: 0,
        w_tr_total: 0,
        w_hits: 0,
        w_miss: 0,
        ottfb_w_cnt: 20,
        ottfb_w_p95: 2_000_000,
        oconnect_w_cnt: 60,
        oconnect_ms_w_p95: 2_000_000,
        read_ms_w_p95: 2_000_000,
      },
    ];
    const transferred = insightsBaselineRollup(covered);
    expect(transferred.rollup.present?.has("ins_lat/ottfb")).toBe(true);
    expect(transferred.rollup.present?.has("ins_lat/timeout_split")).toBe(true);

    const { rows, source, meta } = rollupInsightsBaseline(transferred, {
      city: [],
      dimension: [],
      asn: [],
      geo: [],
      scalar: scalarRows,
    });
    expect(source.deferred.has("origin_latency_spike")).toBe(false);
    expect(source.deferred.has("timeout_split")).toBe(false);
    expect(meta.approximate).toContain("origin_latency_spike");
    expect(meta.approximate).toContain("timeout_split");

    const env = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["ottfb", "oconnect_ms"]),
      availableHistoryHours: 1,
      cityAggregateRows: rows.city,
      dimensionAggregateRows: rows.dimension,
      scalarAggregateRows: rows.scalar,
      windowTotalRequests: 60,
      baselineTotalRequests: 120,
      baselineSource: source,
    });
    expect(env.insights.find((c) => c.id === "origin_latency_spike")!.items).toMatchObject([
      { label: "All origins", baseline_label: "≈ baseline" },
    ]);
    expect(env.insights.find((c) => c.id === "timeout_split")!.items).toEqual([
      expect.objectContaining({
        label: "Origin connect P95",
        unit: "ms (P95)",
        baseline_label: "≈ baseline",
        severity: "critical",
        meta: expect.objectContaining({ phase: "connect", window_requests: 60 }),
      }),
    ]);

    const legacy = {
      ...transferred,
      rollup: {
        ...transferred.rollup,
        present: new Set(
          [...(transferred.rollup.present ?? [])].filter(
            (k) => k !== "ins_lat/ottfb" && k !== "ins_lat/timeout_split",
          ),
        ),
      },
    };
    expect(insightsDeferredDetectors(legacy.rollup).has("origin_latency_spike")).toBe(true);
    expect(insightsDeferredDetectors(legacy.rollup).has("timeout_split")).toBe(true);
  });

  it("network_asn_health from ins_asn", async () => {
    const base = await baselineRollup();
    const insAsnHealth = new Map([
      ["15169", {
        ...emptyAgg(),
        requests: 60,
        plossSum: 0.6,
        plossCount: 60,
        rttvarSum: 600,
        rttvarCount: 60,
        retransSum: 60,
        retrans: 60,
      }],
    ]);
    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([
          ["ins_asn", new Map([["health", insAsnHealth]])],
        ]),
        present: new Set([
          ...(base.rollup.present ?? []),
          "ins_asn/health",
          "ins_source/asn",
          "ins_source/ploss",
          "ins_source/rtt_var",
          "ins_source/retrans",
        ]),
      },
    };
    const asnRows = [
      { asn: 15169, w_cnt: 20, b_cnt: 60, w_ploss_sum: 4.0, w_ploss_count: 20, w_rttvar_sum: 200, w_rttvar_count: 20, w_retrans_sum: 20, w_retrans_count: 20 },
    ];
    const transferred = insightsBaselineRollup(covered);
    expect(transferred.rollup.present?.has("ins_asn/health")).toBe(true);

    const { rows, source } = rollupInsightsBaseline(transferred, {
      city: [],
      dimension: [],
      asn: asnRows,
      scalar: [],
    });
    expect(source.deferred.has("network_asn_health")).toBe(false);

    const env = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["asn", "ploss", "rtt_var", "retrans"]),
      availableHistoryHours: 1,
      cityAggregateRows: rows.city,
      dimensionAggregateRows: rows.dimension,
      asnAggregateRows: rows.asn,
      windowTotalRequests: 20,
      baselineTotalRequests: 60,
      baselineSource: source,
    });
    expect(env.insights.find((c) => c.id === "network_asn_health")!.items).toMatchObject([
      { label: "AS15169", unit: "% packet loss" },
    ]);

    const legacy = {
      ...transferred,
      rollup: {
        ...transferred.rollup,
        present: new Set([...(transferred.rollup.present ?? [])].filter((k) => k !== "ins_asn/health")),
      },
    };
    expect(insightsDeferredDetectors(legacy.rollup).has("network_asn_health")).toBe(true);
  });

  it("asn_hosting_shift from ins_asn", async () => {
    const base = await baselineRollup();
    const insAsnMap = new Map([
      ["15169", { ...emptyAgg(), requests: 100, count: 5 }],
    ]);
    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([["ins_asn", new Map([["asn", insAsnMap]])]]),
        present: new Set([...(base.rollup.present ?? []), "ins_asn/asn", "ins_source/asn", "ins_source/p_type",
          "ins_source/resp_header_content_encoding"]),
      },
    };
    const asnRows = [
      { asn: 15169, w_cnt: 80, w_proxy_total: 60, w_hosting: 48 },
    ];

    const { rows, source, meta } = rollupInsightsBaseline(covered, {
      city: [],
      dimension: [],
      asn: asnRows,
      scalar: [],
    });

    expect(source.deferred.has("asn_hosting_shift")).toBe(false);
    expect(meta.approximate).not.toContain("asn_hosting_shift");

    const env = await handleInsights(body, {
      now: new Date(T1),
      availableColumns: new Set(["asn", "p_type", "resp_header_content_encoding"]),
      availableHistoryHours: 1,
      asnAggregateRows: rows.asn,
      dimensionAggregateRows: rows.dimension,
      windowTotalRequests: 80,
      baselineTotalRequests: 100,
      baselineSource: source,
    });
    expect(env.insights.find((c) => c.id === "asn_hosting_shift")!.items).toMatchObject([
      { label: "AS15169", current_val: 80, baseline_val: 5 },
    ]);
  });

  it("keeps urls and ins_lat elapsed histograms clone-safe across structuredClone", async () => {
    const base = await baselineRollup();
    const h = new Histogram();
    h.min = 50_000;
    h.max = 50_000;
    h.buckets.set(BOUNDS.findIndex((b) => b > 50_000) - 1, 25);

    const covered: RollupResult = {
      ...base,
      rollup: {
        ...base.rollup,
        groups: new Map([
          ["ins_url", new Map([["url", new Map([["/slow", { ...emptyAgg(), requests: 25 }]])]])],
          ["urls", new Map([["url", new Map([["/slow", { ...emptyAgg(), elapsedCount: 25, hists: { ...emptyAgg().hists, elapsed: h } }]])]])],
          ["ins_lat", new Map([
            ["city", new Map([[JSON.stringify(["Springfield", "IL", "US"]), { ...emptyAgg(), elapsedCount: 25, hists: { ...emptyAgg().hists, elapsed: h } }]])],
            ["pop", new Map([["ORD", { ...emptyAgg(), elapsedCount: 25, hists: { ...emptyAgg().hists, elapsed: h } }]])],
          ])],
        ]),
        present: new Set([...(base.rollup.present ?? []), "ins_url/url", "urls/url", "ins_lat/city", "ins_lat/pop"]),
      },
    };
    const cut = insightsBaselineRollup(covered);
    expect([...cut.rollup.fields.keys()].every((k) => (INSIGHTS_RESIDUAL_FIELDS as readonly string[]).includes(k))).toBe(true);
    expect(cut.rollup.fields.has("status")).toBe(false);
    const cloned = structuredClone(cut);
    expect(cloned).toStrictEqual(cut);

    const rows = {
      url: [{ url: "/slow", w_total: 10, w_5xx: 0, w_hits: 0, w_miss: 0, w_pass: 0, w_lat_total: 10 }],
      city: [{ city: "Springfield", region: "IL", country: "US", w_cnt: 10, w_errors_4xx: 0 }],
      dimension: [],
      asn: [],
      geo: [{ pop: "ORD", w_lat_total: 10 }],
      scalar: [],
    };
    const fromCloned = rollupInsightsBaseline(cloned, rows);
    const fromFull = rollupInsightsBaseline(covered, rows);
    expect(fromCloned).toStrictEqual(fromFull);
    expect(fromCloned.rows.url?.[0].b_p95).toBeGreaterThan(0);
    expect(fromCloned.rows.city[0].b_p95).toBeGreaterThan(0);
    expect(fromCloned.rows.geo?.[0].b_p95).toBeGreaterThan(0);
  });

  it("matches auth paths ASCII case-insensitively, as the summaries' ins_ip does", async () => {
    const rows = await read.executeSql(`WITH t AS (SELECT * FROM (VALUES
      ('9.9.9.9', '/TOKEN', 401, TIMESTAMPTZ '2030-01-01 00:00:00+00', 1024),
      ('9.9.9.9', '/to\u{212A}en', 401, TIMESTAMPTZ '2030-01-01 00:00:00+00', 1024),
      ('9.9.9.9', '/\u{17F}ession', 403, TIMESTAMPTZ '2030-01-01 00:00:00+00', 1024),
      ('9.9.9.9', '/Sign-In', 403, TIMESTAMPTZ '2030-01-01 00:00:00+00', 1024),
      ('9.9.9.9', '/x', 200, TIMESTAMPTZ '2030-01-01 00:00:00+00', 1024)
    ) v(ip, url, status, timestamp, req_header_bytes))
    SELECT * FROM (${_coalesced_ip_security_aggregates("t", "2029-12-31T00:00:00Z", new Set(["ip", "url", "status", "timestamp", "req_header_bytes"]))})`, [], signal);
    expect(rows.map((r) => Number(r.ce_w_denied))).toEqual([2]);
  });

  it("preserves low-and-slow paths split across a summary baseline and raw window", async () => {
    const split = new Date(WINDOW_START).toISOString();
    const data = `SELECT * FROM (VALUES
      ('192.0.2.1', '/.env', epoch_ms(${T0 + 100_000})),
      ('192.0.2.1', '/.git/config', epoch_ms(${T0 + 200_000})),
      ('192.0.2.1', '/.env', epoch_ms(${T0 + 300_000})),
      ('192.0.2.1', '/wp-admin', epoch_ms(${WINDOW_START + 100_000})),
      ('192.0.2.1', '/admin', epoch_ms(${WINDOW_START + 200_000})),
      ('192.0.2.1', '/wp-admin', epoch_ms(${WINDOW_START + 300_000}))
    ) v(ip, url, timestamp)`;
    const columns = new Set(["ip", "url", "timestamp"]);
    const sql = _coalesced_ip_security_aggregates("t", split, columns, true);
    const allRows = await read.executeSql(`WITH t AS (${data}) SELECT * FROM (${sql})`, [], signal);
    const windowRows = await read.executeSql(
      `WITH raw AS (${data}), t AS (SELECT * FROM raw WHERE timestamp >= TIMESTAMPTZ '${split}')
       SELECT * FROM (${sql})`, [], signal,
    );
    const baseline = await baselineRollup();
    const sketch = new Hll();
    sketch.add("/.env");
    sketch.add("/.git/config");
    const hist = new Histogram();
    for (const ms of [T0 + 100_000, T0 + 200_000, T0 + 300_000]) hist.add(ms / 1000);
    const agg = emptyAgg();
    agg.requests = 3;
    agg.sketches.authPath = sketch;
    agg.hists.elapsed = hist;
    baseline.rollup.groups ??= new Map();
    baseline.rollup.groups.set("ins_ip", new Map([["ip_ls", new Map([["192.0.2.1", agg]])]]));
    baseline.rollup.present = new Set([
      ...baseline.rollup.present ?? [], "ins_ip/ip_ls", "ins_source/ip", "ins_source/url", "ins_source/timestamp",
    ]);
    const hybrid = rollupInsightsBaseline(baseline, {
      ip: windowRows, city: [], dimension: [], asn: [], scalar: [],
    });
    const ctx = {
      now: new Date(T1), availableColumns: columns, availableHistoryHours: 1,
      windowTotalRequests: 3, baselineTotalRequests: 3,
    };
    const req = { ...body, detectors: ["low_and_slow"] };
    const raw = await handleInsights(req, { ...ctx, ipSecurityRows: allRows });
    const mixed = await handleInsights(req, { ...ctx, ipSecurityRows: hybrid.rows.ip, baselineSource: hybrid.source });
    expect(raw.insights[0].items).toMatchObject([{ label: "192.0.2.1", current_val: 4 }]);
    expect(mixed.insights[0]).toMatchObject({ placeholder: true, items: [] });

    const disjoint = rollupInsightsBaseline(baseline, {
      ip: windowRows.map((row) => ({ ...row, ip: "192.0.2.2" })),
      city: [], dimension: [], asn: [], scalar: [],
    });
    expect(disjoint.source.deferred.has("low_and_slow")).toBe(false);
  });

  it("serves from summaries only the detectors the log field settings enable, as the raw path does", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    settings.off = new Set(["url"]);
    try {
      const src = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
      const [raw, rolled] = await Promise.all([
        queryCloudInsights(body, { signal, maskIps: false, filters: [], engine: read }),
        insightsFromRollup(withSettings(body), [], src, signal),
      ]);
      expect(raw.insights.map((c) => c.id)).not.toContain("error_spikes");
      expect(rolled!.insights.map((c) => c.id)).toEqual(raw.insights.map((c) => c.id));
    } finally {
      settings.off = new Set();
      vi.useRealTimers();
    }
  });

  it.each([
    [["ip", "ja3"], true],
    [["ip", "ja4"], true],
    [["ip"], false],
  ])("honors alternative enabled inputs in summary-backed availability", async (fields, available) => {
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const src = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
      const rolled = await insightsFromRollup({ ...body, enabled_log_fields: fields }, [], src, signal);
      expect(rolled).not.toBeNull();
      expect(rolled!.insights.some((card) => card.id === "botnet_grouping")).toBe(available);
    } finally {
      vi.useRealTimers();
    }
  });

  it("defers detectors whose legacy summaries lack source provenance", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const src = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
      const [raw, rolled] = await Promise.all([
        queryCloudInsights(body, { signal, maskIps: false, filters: [], engine: read }),
        insightsFromRollup(withSettings(body), [], src, signal),
      ]);
      expect(rolled).not.toBeNull();
      expect(rolled!.rollup).toMatchObject({
        data_from: new Date(T0).toISOString(),
        data_through: new Date(T1).toISOString(),
      });
      expect(rolled!.window_total_requests).toBe(raw.window_total_requests);
      expect(rolled!.deferred_detectors).toEqual([
        "error_spikes",
        "botnet_grouping",
        "low_and_slow",
        "credential_enumeration",
        "content_discovery",
        "city_surges",
        "city_error_spikes",
        "city_latency_regressions",
        "new_city_traffic",
        "new_country_traffic",
        "latency_regression",
        "asn_concentration",
        "proxy_surge",
        "ua_monoculture",
        "request_size_anomaly",
        "cache_ttl_mismatch",
        "waf_signal_spikes",
        "network_asn_health",
        "region_latency",
        "repeated_patterns",
        "repeated_patterns_fp",
        "new_probe_urls",
        "cipher_spread",
        "impossible_distance",
        "connection_abuse",
        "origin_latency_spike",
        "origin_error_rate",
        "origin_retries",
        "origin_ip_failure",
        "cache_collapse",
        "cacheability_regression",
        "tail_latency",
        "image_optimization_opportunities",
        "asn_metro_performance",
        "referer_monoculture",
        "method_drift",
        "new_asn_traffic",
        "asn_hosting_shift",
        "metro_delivery_degradation",
        "connection_type_mix",
        "pop_latency_regression",
        "http3_fallback",
        "cache_hit_cliff",
        "payload_compression_regression",
        "session_harvesting",
        "timeout_split",
        "crawler_disparity",
        "stale_browser_version",
        "orphaned_deep_crawl",
        "residential_fingerprint_dispersion",
        "vary_fragmentation",
        "ddos_detection_events",
        "fastly_error_spike",
      ]);
      expect((rolled as { unevaluated_detectors?: unknown }).unevaluated_detectors).toEqual([
        { id: "shield_path_degradation", reason: "summary_schema" },
      ]);
      expect(rolled!.insights.map((c) => c.id)).toEqual(raw.insights.map((c) => c.id));
      expect(rolled!.unsupported_detectors).toEqual(raw.unsupported_detectors);

      const strip = (items: { baseline_val: number | null; baseline_label?: string }[], dropBaseline: boolean) =>
        items.map(({ baseline_label: _, baseline_val, ...rest }) => (dropBaseline ? rest : { ...rest, baseline_val }));
      for (const card of rolled!.insights) {
        const rawCard = raw.insights.find((c) => c.id === card.id)!;
        if (rolled!.deferred_detectors.includes(card.id)) {
          expect(card, card.id).toMatchObject({ severity: "info", summary: "Computing baseline…", items: [], placeholder: true });
          continue;
        }
        if ("not_evaluated" in card && card.not_evaluated) {
          expect(card, card.id).toMatchObject({
            severity: "info",
            items: [],
            placeholder: false,
            not_evaluated: { reason: "summary_schema" },
          });
          continue;
        }
        const approximate = rolled!.rollup.approximate.includes(card.id);
        if (card.id === "city_error_spikes") {
          expect(["warning", "critical"]).toContain(card.severity);
          expect(card.items.length).toBeGreaterThan(0);
          continue;
        }
        expect(card.severity, card.id).toBe(rawCard.severity);
        expect(strip(card.items, approximate), card.id).toEqual(strip(rawCard.items, approximate));
      }

      expect(await insightsFromRollup(body, [{ field: "country", mode: "include", value: "US" }], src, signal)).toBeNull();
      expect(await insightsFromRollup({ ...body, detectors: ["error_spikes"] }, [], src, signal)).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it("answers an end inside a summarized window by rolling up the edge raw files, matching raw", async () => {
    rangedReadsOnly();
    const end = T1 - 7 * 60_000;
    const earliestLogAtMs = end - 2 * HOUR;
    const cut = { ...body, clamp_end: new Date(end).toISOString() };
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const plain = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
      const src = projectingSource(
        fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]),
        BUFFERS,
      );
      const [raw, rolled] = await Promise.all([
        queryCloudInsights(cut, { signal, maskIps: false, filters: [], engine: read, earliestLogAtMs }),
        insightsFromRollup(withSettings({ ...cut, earliest_log_at: new Date(earliestLogAtMs).toISOString() }), [], src, signal),
      ]);
      expect(plain.fetchRange).toBeUndefined();
      expect(rolled).not.toBeNull();
      expect(rolled!.rollup).toMatchObject({
        data_from: new Date(T0).toISOString(),
        data_through: new Date(end).toISOString(),
      });
      expect(rolled!.window_total_requests).toBe(raw.window_total_requests);
      expect(src.ranges.length).toBeGreaterThan(0);
      expect(src.ranges.length).toBeLessThanOrEqual(3);
      for (const card of rolled!.insights) {
        if (rolled!.deferred_detectors.includes(card.id) || card.id === "city_error_spikes") continue;
        if (card.id === "shield_path_degradation" || card.id === "botnet_grouping") {
          expect(card.not_evaluated).toEqual({ reason: "summary_schema" });
          continue;
        }
        const rawCard = raw.insights.find((c) => c.id === card.id)!;
        const approximate = rolled!.rollup.approximate.includes(card.id);
        expect(card.severity, card.id).toBe(rawCard.severity);
        expect(
          card.items.map(({ baseline_label: _, baseline_val, ...rest }) => (approximate ? rest : { ...rest, baseline_val })),
          card.id,
        ).toEqual(rawCard.items.map(({ baseline_label: _, baseline_val, ...rest }) => (approximate ? rest : { ...rest, baseline_val })));
      }
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("IP detectors from the window's ins_ip", () => {
  const ipRollup = (ips: [string, number, number][], extra: Partial<Rollup> = {}): Rollup => ({
    dims: new Map(),
    series: new Map(),
    seriesStepMs: 300_000,
    fields: new Map(),
    truncated: new Set(),
    groups: new Map([
      ["ins_ip", new Map([["ip", new Map(ips.map(([ip, errors, count]) => [ip, { ...emptyAgg(), requests: errors + count, errors, count }]))]])],
      ["ins_url", new Map([["url", new Map([["/x", { ...emptyAgg(), requests: 1 }]])]])],
    ]),
    present: new Set(["ins_ip/ip", "ins_url/url", "ins_source/ip", "ins_source/url", "ins_source/status"]),
    ...extra,
  });

  it.each([
    ["ip", "session_harvesting"],
    ["ja4", "repeated_patterns_fp"],
    ["asn", "asn_metro_performance"],
    ["country", "asn_metro_performance"],
    ["metro", "metro_delivery_degradation"],
    ["c_type", "connection_type_mix"],
    ["ua", "stale_browser_version"],
  ])("does not use partial %s counts to rule out %s", (field, detector) => {
    const rollup: Rollup = {
      dims: new Map([["proto", new Map([["HTTP/2", { ...emptyAgg(), requests: 1000 }]])]]),
      series: new Map(), seriesStepMs: 300_000, fields: new Map([[field, new Map([["x", 1]])]]),
      truncated: new Set(), groups: new Map(), present: new Set(),
    };
    expect(rawDetectorsRuledOut(rollup, rollup, "ja4").has(detector)).toBe(false);
    rollup.present!.add(`ins_source/${field}`);
    expect(rawDetectorsRuledOut(rollup, rollup, "ja4").has(detector)).toBe(true);
  });

  it("requires URL provenance before using either window or baseline URL bounds", () => {
    const rollup = (): Rollup => ({
      dims: new Map([["proto", new Map([["HTTP/2", { ...emptyAgg(), requests: 1000 }]])]]),
      series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set(),
      groups: new Map([["ins_url", new Map([["url", new Map([["/.env", { ...emptyAgg(), requests: 10 }]])]])]]),
      present: new Set(["ins_url/url"]),
    });
    const window = rollup();
    const baseline = rollup();
    expect(rawDetectorsRuledOut(window, baseline, "ja4").has("new_probe_urls")).toBe(false);
    window.present!.add("ins_source/url");
    expect(rawDetectorsRuledOut(window, baseline, "ja4").has("new_probe_urls")).toBe(false);
    baseline.present!.add("ins_source/url");
    expect(rawDetectorsRuledOut(window, baseline, "ja4").has("new_probe_urls")).toBe(true);
  });

  it("does not use cache or origin-status counts to rule out independent TTL and retry inputs", () => {
    const rollup: Rollup = {
      dims: new Map([["proto", new Map([["HTTP/2", { ...emptyAgg(), requests: 1000 }]])]]),
      series: new Map(), seriesStepMs: 300_000,
      fields: new Map([["cache", new Map([["MISS", 1000]])], ["ost", new Map([["200", 1]])]]),
      truncated: new Set(), groups: new Map(), present: new Set(["ins_source/cache", "ins_source/ost"]),
    };
    const ruled = rawDetectorsRuledOut(rollup, rollup, "ja4");
    expect(ruled.has("cache_ttl_mismatch")).toBe(false);
    expect(ruled.has("origin_retries")).toBe(false);
    rollup.dims.get("proto")!.get("HTTP/2")!.requests = 5;
    expect(rawDetectorsRuledOut(rollup, rollup, "ja4").has("origin_retries")).toBe(false);
  });

  it("does not rule out a JA3-selected detector from unrelated JA4 counts", () => {
    const rollup: Rollup = {
      dims: new Map([["proto", new Map([["HTTP/2", { ...emptyAgg(), requests: 1000 }]])]]),
      series: new Map(), seriesStepMs: 300_000,
      fields: new Map([["ja3", new Map([["active", 100]])], ["ja4", new Map([["other", 1]])]]),
      truncated: new Set(), groups: new Map(), present: new Set(["ins_source/ja3", "ins_source/ja4"]),
    };
    expect(rawDetectorsRuledOut(rollup, rollup, "ja3").has("residential_fingerprint_dispersion")).toBe(false);
  });

  const IP_IDS = ["content_discovery", "credential_enumeration"];
  const ruledOut = (window: Rollup, baseline: Rollup = ipRollup([])) => [...ipDetectorsRuledOut(window, baseline, 1, 1)].sort();
  const withIpCounts = (rollup: Rollup, counts: [string, number][]): Rollup =>
    ({ ...rollup, fields: new Map([["ip", new Map(counts)]]) });

  it("does not rule detectors out from a partially covered window", () => {
    const window = ipRollup([["1.1.1.1", 1, 1]]);
    window.present!.delete("ins_source/status");
    expect(ruledOut(window)).toEqual([]);
  });

  it("rules both out only when every IP's denials and 404s are under the 20 either needs", () => {
    expect(ruledOut(ipRollup([["1.1.1.1", 19, 19], ["2.2.2.2", 0, 3]]))).toEqual(IP_IDS);
    expect(ruledOut(ipRollup([["1.1.1.1", 20, 0]]))).toEqual(["content_discovery"]);
    expect(ruledOut(ipRollup([["1.1.1.1", 0, 20]]))).toEqual(["credential_enumeration"]);
  });

  it("rules content discovery out when an IP's window requests keep its 404s under 70%", () => {
    expect(ruledOut(withIpCounts(ipRollup([["1.1.1.1", 0, 20]]), [["1.1.1.1", 29]]))).toEqual(IP_IDS);
    expect(ruledOut(withIpCounts(ipRollup([["1.1.1.1", 0, 20]]), [["1.1.1.1", 28]]))).toEqual(["credential_enumeration"]);
    expect(ruledOut(withIpCounts(ipRollup([["1.1.1.1", 0, 20]]), [["9.9.9.9", 1000]]))).toEqual(["credential_enumeration"]);
  });

  it("rules credential enumeration out when an IP's baseline denials keep its spike under 3x + 5", () => {
    // 20 denials against a baseline of 5 is not above 5 * 3 + 5; against 4 it is.
    expect(ruledOut(ipRollup([["1.1.1.1", 20, 0]]), ipRollup([["1.1.1.1", 5, 0]]))).toEqual(IP_IDS);
    expect(ruledOut(ipRollup([["1.1.1.1", 20, 0]]), ipRollup([["1.1.1.1", 4, 0]]))).toEqual(["content_discovery"]);
    expect([...ipDetectorsRuledOut(ipRollup([["1.1.1.1", 20, 0]]), ipRollup([["1.1.1.1", 5, 0]]), 1, 2)])
      .toEqual(["content_discovery"]);
  });

  it("rules both out over an uncut empty ins_ip once all_fields shows ip values", () => {
    expect(ruledOut(withIpCounts(ipRollup([]), [["1.1.1.1", 500]]))).toEqual(IP_IDS);
    expect(ruledOut(withIpCounts(ipRollup([], { truncated: new Set(["ins_ip/ip"]) }), [["1.1.1.1", 500]]))).toEqual([]);
    expect(ruledOut(withIpCounts(ipRollup([], { present: new Set(["ins_url/url"]) }), [["1.1.1.1", 500]]))).toEqual([]);
    expect(ruledOut(withIpCounts(ipRollup([]), []))).toEqual([]);
  });

  it("never rules out over cut, missing or empty ins_ip, which can't show the ip column exists", () => {
    expect(ruledOut(ipRollup([["1.1.1.1", 1, 1]], { truncated: new Set(["ins_ip/ip"]) }))).toEqual([]);
    expect(ruledOut(ipRollup([["1.1.1.1", 1, 1]], { present: new Set(["ins_url/url"]) }))).toEqual([]);
    expect(ruledOut(ipRollup([]))).toEqual([]);
    expect(ruledOut(ipRollup([["1.1.1.1", 1, 1]], { groups: new Map([["ins_ip", new Map([["ip", new Map([["1.1.1.1", { ...emptyAgg(), requests: 2, errors: 1, count: 1 }]])]])]]) }))).toEqual([]);
  });

  const END = Date.UTC(2030, 0, 1);
  const rawFile = (fromMs: number, n404: number, n200 = 0) => {
    const rows = [
      ...Array.from({ length: n404 }, (_, i) => ["7.7.7.7", 404, `/probe/${i}`] as const),
      ...Array.from({ length: n200 }, () => ["7.7.7.7", 200, "/"] as const),
      ...Array.from({ length: 30 }, () => ["8.8.8.8", 200, "/"] as const),
    ];
    return parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((_, i) => new Date(fromMs + i * 1000)) },
        { name: "ip", type: "STRING", data: rows.map((r) => r[0]) },
        { name: "status", type: "INT64", data: rows.map((r) => BigInt(r[1])) },
        { name: "url", type: "STRING", data: rows.map((r) => r[2]) },
        { name: "_fla_source_fields_v1", type: "STRING", data: rows.map(() => sourceMarker(["timestamp", "ip", "status", "url"])) },
      ],
    });
  };
  const answer = async (n404: number, n200 = 0) => {
    const files = [END - 2 * HOUR, END - HOUR].map((fromMs, i) => ({
      key: `raw-${i}`,
      start: new Date(fromMs).toISOString(),
      end: new Date(fromMs + HOUR).toISOString(),
      size: 1,
      rows: 1,
      bytes: rawFile(fromMs, i ? n404 : 0, i ? n200 : 0),
    }));
    const page = { files: files.map(({ bytes: _, ...f }) => f), next_cursor: null, complete: true };
    const src = fixtureSource([page], Object.fromEntries(files.map((f) => [f.key, f.bytes])), { json: [], files: [] }, []);
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    try {
      return (await insightsFromRollup(withSettings({ ...body, clamp_end: new Date(END).toISOString() }), [], src, signal))!;
    } finally {
      vi.useRealTimers();
    }
  };

  const expectedIpFixtureDeferred = (crawler: boolean) => [
    "botnet_grouping", "city_surges", "city_error_spikes", "city_latency_regressions", "new_city_traffic", "new_country_traffic",
    "latency_regression", "asn_concentration", "proxy_surge", "ua_monoculture", "request_size_anomaly",
    "cache_ttl_mismatch", "waf_signal_spikes", "network_asn_health", "region_latency",
    "repeated_patterns", "repeated_patterns_fp", "cipher_spread", "impossible_distance", "connection_abuse",
    "origin_latency_spike", "origin_error_rate", "origin_retries", "origin_ip_failure", "cache_collapse",
    "cacheability_regression", "tail_latency", "referer_monoculture", "method_drift", "new_asn_traffic",
    "asn_hosting_shift", "connection_type_mix", "pop_latency_regression", "http3_fallback", "cache_hit_cliff",
    "payload_compression_regression", "session_harvesting", "timeout_split",
    ...(crawler ? ["crawler_disparity"] : []),
    "residential_fingerprint_dispersion",
    "vary_fragmentation",
    "ddos_detection_events",
    "fastly_error_spike",
  ];

  it.each([19, 0])("evaluates them clean without the raw follow-up when no IP reaches 20 (%i 404s)", async (n404) => {
    const result = await answer(n404);
    expect(result.deferred_detectors).toEqual(expectedIpFixtureDeferred(false));
    expect(result.deferred_detectors).not.toContain("credential_enumeration");
    expect(result.deferred_detectors).not.toContain("content_discovery");
    for (const id of ["credential_enumeration", "content_discovery"]) {
      const card = result.insights.find((c) => c.id === id)!;
      expect(card.placeholder, id).toBeFalsy();
      expect(card.items, id).toEqual([]);
    }
  });

  it("evaluates content_discovery in Tier 1 without deferring when raw residual builds ins_ip/ip_win, and skips when 404s are under 70%", async () => {
    const expectedRawDeferred = expectedIpFixtureDeferred(true);
    const detected = await answer(20);
    expect(detected.deferred_detectors).toEqual(expectedRawDeferred);
    const cd = detected.insights.find((c) => c.id === "content_discovery")!;
    expect(cd.placeholder).toBeFalsy();
    expect(cd.items).toHaveLength(1);
    expect(cd.items[0]).toMatchObject({ label: "7.7.7.7", current_val: 20 });

    const skipped = await answer(20, 9);
    expect(skipped.deferred_detectors).toEqual(expectedRawDeferred);
    expect(skipped.insights.find((c) => c.id === "content_discovery")!.items).toEqual([]);
  });
});

describe("1h + 1h Insights over fresh Parquet residuals", () => {
  const start = Date.UTC(2025, 0, 1, 0, 15);
  const fields = ["timestamp", "ua", "referer", "ip", "resp_bytes", "url", "status", "resp_header_content_encoding", "sample_prob"];
  const detectors = ["crawler_disparity", "payload_compression_regression"];
  const request = { ...body, enabled_log_fields: fields, clamp_end: new Date(start + 2 * HOUR).toISOString() };

  function rawPair(gap?: string) {
    const buffers: Record<string, ArrayBuffer> = {};
    const files = [start, start + HOUR].map((from, hour) => {
      const rows = Array.from({ length: 101 }, (_, i) => i);
      const marker = sourceMarker(fields);
      const bytes = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: rows.map((i) => new Date(from + i * 1000)) },
          { name: "ua", type: "STRING", data: rows.map((i) => i < (hour ? 51 : 11)
            ? `ExampleBot/${i % 2}` : i === 100 ? null : "Mozilla/5.0") },
          { name: "referer", type: "STRING", data: rows.map((i) => i === 90 ? "https://example.test/" : null) },
          { name: "ip", type: "STRING", data: rows.map((i) => i === 1 ? null : "192.0.2.1") },
          { name: "resp_bytes", type: "INT64", data: rows.map((i) => i === 0 ? null : BigInt(32768)) },
          { name: "status", type: "INT64", data: rows.map(() => BigInt(200)) },
          { name: "url", type: "STRING", data: rows.map(() => "/main.js") },
          { name: "resp_header_content_encoding", type: "STRING", data: rows.map((i) => i === 1 ? null : i <= (hour ? 80 : 10) ? "" : "Br") },
          { name: "sample_prob", type: "DOUBLE", data: rows.map((i) => !hour && i === 3 && (gap === "sampled" || gap === "exact_sampled") ? 0.5 : 1) },
          { name: "_fla_source_fields_v1", type: "STRING", data: rows.map((i) =>
            !hour && i === 3 ? sourceMarker(fields.filter((field) => field !== (gap === "sampled" ? "sample_prob" : gap))) : marker) },
        ],
      });
      const key = `processed/request/residual-${hour}.parquet`;
      buffers[key] = bytes;
      return { key, start: new Date(from).toISOString(), end: new Date(from + HOUR).toISOString(),
        size: bytes.byteLength, rows: rows.length };
    });
    return { src: fixtureSource([fixturePage(files)], buffers), buffers };
  }

  it("matches DuckDB findings including crawler site-byte share and compression percentages", async () => {
    const { src, buffers } = rawPair();
    const rolled = (await insightsFromRollup(request, [], src, signal))!;
    expect(rolled.deferred_detectors.filter((id) => detectors.includes(id))).toEqual([]);
    const engine = new ParquetEngine();
    const lease = engine.lease([]);
    try {
      for (const [key, bytes] of Object.entries(buffers)) {
        await lease.ingestFile(key, key, bytes, undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
      const raw = await queryCloudInsights({ ...request, detectors }, {
        engine: lease.readContext(), filters: [], maskIps: false, signal,
      });
      for (const id of detectors) {
        const expected = raw.insights.find((card) => card.id === id)!.items;
        expect(expected, id).toHaveLength(1);
        const actual = rolled.insights.find((card) => card.id === id)!.items;
        expect(actual, id).toMatchObject(expected);
      }
      expect(rolled.insights.find((card) => card.id === "crawler_disparity")!.items).toMatchObject([
        { current_val: 51, baseline_val: 11, meta: { referrals: 1, w_bytes: 1_638_400, bandwidth_share_pct: 50 } },
      ]);
      expect(rolled.insights.find((card) => card.id === "payload_compression_regression")!.items).toMatchObject([
        { current_val: 80, baseline_val: 10, meta: { window_requests: 100, baseline_requests: 100 } },
      ]);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it.each([
    ["referer", ["crawler_disparity"]],
    ["resp_header_content_encoding", ["payload_compression_regression"]],
    ["sampled", detectors],
  ] as const)("retains deferral for one baseline row with a %s gap", async (gap, deferred) => {
    const result = (await insightsFromRollup(request, [], rawPair(gap).src, signal))!;
    for (const id of detectors) {
      const card = result.insights.find((candidate) => candidate.id === id)!;
      if (deferred.some((name) => name === id)) expect(card).toMatchObject({ placeholder: true, items: [] });
      else expect(card.items, id).toHaveLength(1);
    }
    if (gap === "sampled") {
      expect(result.sampling).toBeUndefined();
      for (const id of detectors) {
        expect(result.deferred_reasons?.[id]).toBe("sampling_unknown");
      }
    }
  });

  it("marks SAMPLED_UNEVALUATED detectors not_evaluated for exact-weighted sampled residuals without deferring as sampling_unknown", async () => {
    const result = (await insightsFromRollup(request, [], rawPair("exact_sampled").src, signal))!;
    expect(result.sampling).toEqual({ weighted: true, min_sample_prob: 0.5 });
    expect(Object.values(result.deferred_reasons ?? {})).not.toContain("sampling_unknown");
    expect(result.insights.find((c) => c.id === "crawler_disparity")).toMatchObject({
      severity: "info",
      items: [],
      placeholder: false,
      not_evaluated: { reason: "sampling" },
    });
    expect(result.rollup.approximate).not.toContain("crawler_disparity");
    expect(result.rollup.lower_bound).not.toContain("crawler_disparity");
    expect(result.unevaluated_detectors).toContainEqual({ id: "crawler_disparity", reason: "sampling" });
    expect(result.insights.find((c) => c.id === "payload_compression_regression")?.items).toHaveLength(1);
  });
});

describe("INSIGHTS_SUMMARY_SPEC column scoping and exact live window bounds", () => {
  it("projects only origin series and scopes expensive columns in INSIGHTS_SUMMARY_SPEC to their owning groups", () => {
    expect([...(INSIGHTS_SUMMARY_SPEC.fields?.get("series5") ?? [])]).toEqual(["origin"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("requests") ?? [])].sort()).toEqual(["crawler_ua", "dims", "ins_asn", "ins_ip", "ins_url", "series5", "shield_routes"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("resp_bytes_sum") ?? [])].sort()).toEqual(["crawler_ua", "dims"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("errors") ?? [])].sort()).toEqual(["dims", "ins_ip", "ins_url"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("elapsed_hist") ?? [])].sort()).toEqual(["ins_ip", "ins_lat", "urls"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("elapsed_count") ?? [])].sort()).toEqual(["ins_lat", "urls"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("overhead_hist") ?? [])]).toEqual(["shield_routes"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("ip_sketch") ?? [])]).toEqual(["all_fields_ip"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("auth_attempts") ?? [])]).toEqual(["ins_ip"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("ip_total_reqs") ?? [])]).toEqual(["ins_ip"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("auth_path_sketch") ?? [])]).toEqual(["ins_ip"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("not_found_path_sketch") ?? [])]).toEqual(["ins_ip"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("status_5xx") ?? [])]).toEqual(["ins_url"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("hit_requests") ?? [])]).toEqual(["ins_url"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("miss_requests") ?? [])]).toEqual(["ins_url"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("pass_requests") ?? [])]).toEqual(["ins_url"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("ost_5xx_count") ?? [])]).toEqual(["dims"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("ost_total_count") ?? [])]).toEqual(["dims"]);
    expect([...(INSIGHTS_SUMMARY_SPEC.only.get("count") ?? [])].sort()).toEqual(["all_fields", "field_totals", "ins_asn", "ins_ip", "ins_url"]);
    expect(INSIGHTS_SUMMARY_SPEC.wholeBelowBytes).toBe(256 * 1024);
    expect(INSIGHTS_BASELINE_SUMMARY_SPEC.wholeBelowBytes).toBe(256 * 1024);
    expect(INSIGHTS_RESIDUAL.patchMaxBytes).toBe(16 * 1024 * 1024);
    expect(INSIGHTS_RESIDUAL.forKeys?.(new Set(["ins_ip/ip"]))?.patchMaxBytes).toBe(16 * 1024 * 1024);
  });

  it("reads 200 KiB bundles whole on /insights without a footer range probe and projects 512 KiB and 1.5 MiB bundles", async () => {
    const prevLimit = summaryProjectionLimits.wholeBelowBytes;
    summaryProjectionLimits.wholeBelowBytes = 1024 * 1024;
    try {
      const hourFile = fixtureFiles("hour", (e) => e.sources === 4)[0];
      const hourBytes = BUFFERS[hourFile.key];
      for (const spec of [INSIGHTS_SUMMARY_SPEC, INSIGHTS_BASELINE_SUMMARY_SPEC]) {
        const smallFile = { ...hourFile, size: 200 * 1024 };
        const smallFetchFile = vi.fn(async () => ({ bytes: hourBytes.slice(0), cached: false }));
        const smallFetchRange = vi.fn(async () => {
          throw new Error("unexpected footer probe on 200 KiB bundle");
        });
        const smallRead = await readSummaryProjection(
          {
            cacheScope: `ins-whole-${Math.random().toString(36).slice(2)}`,
            fetchFile: smallFetchFile,
            fetchRange: smallFetchRange,
            readDerivedFile: async () => null,
            writeDerivedFile: async () => {},
          },
          smallFile,
          spec,
        );
        expect(smallRead.whole).toBe(true);
        expect(smallFetchFile).toHaveBeenCalledTimes(1);
        expect(smallFetchRange).not.toHaveBeenCalled();

        for (const projectedSize of [512 * 1024, 1.5 * 1024 * 1024]) {
          const projFile = { ...hourFile, size: projectedSize };
          const projFetchRange = vi.fn(async () => {
            throw new Error("expected footer probe");
          });
          await expect(
            readSummaryProjection(
              {
                cacheScope: `ins-proj-${Math.random().toString(36).slice(2)}`,
                fetchFile: async () => ({ bytes: hourBytes.slice(0), cached: false }),
                fetchRange: projFetchRange,
                readDerivedFile: async () => null,
                writeDerivedFile: async () => {},
              },
              projFile,
              spec,
            ),
          ).rejects.toThrow("expected footer probe");
          expect(projFetchRange).toHaveBeenCalledTimes(1);
        }
      }
    } finally {
      summaryProjectionLimits.wholeBelowBytes = prevLimit;
    }
  });

  it("starts uncovered window raw listing concurrently with derived baseline cache read when baseline is fully bundled", async () => {
    const startMs = Date.parse("2026-01-15T00:00:00Z");
    const windowStartMs = Date.parse("2026-01-15T08:00:00Z");
    const endMs = Date.parse("2026-01-15T09:00:00Z");
    const hourBundles = Array.from({ length: 8 }, (_, h) => {
      const hh = String(h).padStart(2, "0");
      return {
        key: `processed/summary_bundle/request/year=2026/month=01/day=15/hour_bundle=${hh}-c1-n1-h${String(h).padStart(16, "0")}.parquet`,
        start: new Date(startMs + h * 3_600_000).toISOString(),
        end: new Date(startMs + (h + 1) * 3_600_000).toISOString(),
        size: 1024,
        rows: 1,
        kind: "hour" as const,
        etag: `"hb-${hh}"`,
      };
    });
    let releaseDerived!: () => void;
    let derivedStarted = false;
    let derivedResolved = false;
    let rawStartedWhileDerivedPending = false;
    const derivedGate = new Promise<void>((resolve) => {
      releaseDerived = resolve;
    });
    let rawSeen!: () => void;
    const rawStarted = new Promise<void>((resolve) => {
      rawSeen = resolve;
    });
    const fetchJson = vi.fn(async (url: string) => {
      const params = new URL(url, "http://x").searchParams;
      if (params.get("view") === "summary") {
        return { files: hourBundles, next_cursor: null, complete: true };
      }
      if (!derivedResolved) {
        rawStartedWhileDerivedPending = true;
      }
      rawSeen();
      return { files: [], next_cursor: null, complete: true };
    });
    await expect(
      insightsFromRollup(
        { window_size_hrs: 1, baseline_hours: 8, clamp_end: new Date(endMs).toISOString() },
        [],
        {
          cacheScope: `ins-overlap-${Math.random().toString(36).slice(2)}`,
          fetchJson,
          fetchFile: async () => {
            throw new Error("stop-at-fetchFile");
          },
          readDerivedFile: async (key) => {
            if (key === "processed/summary_bundle/request/insights-baseline.bin") {
              derivedStarted = true;
              await Promise.race([
                rawStarted.then(() => derivedGate),
                new Promise<void>((resolve) => setTimeout(resolve, 100)),
              ]);
              derivedResolved = true;
            }
            return null;
          },
          writeDerivedFile: async () => {},
        },
      ),
    ).rejects.toThrow("stop-at-fetchFile");
    releaseDerived();
    expect(derivedStarted).toBe(true);
    expect(rawStartedWhileDerivedPending).toBe(true);
    expect(fetchJson.mock.calls.some(([url]) => {
      const params = new URL(url, "http://x").searchParams;
      return params.get("view") !== "summary" && Date.parse(params.get("from")!) === windowStartMs;
    })).toBe(true);
  });

  const makeHourlyFixture = (alignedEnd: number, extraFiles: { fromMs: number; toMs: number; key: string }[] = []) => {
    const summaryFiles: { key: string; start: string; end: string; size: number; rows: number }[] = [];
    const bufs: Record<string, ArrayBuffer> = {};
    const addFile = (key: string, fromMs: number, toMs: number) => {
      const raw = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(fromMs + 60_000), new Date(fromMs + 120_000)] },
          { name: "status", type: "INT64", data: [BigInt(200), BigInt(200)] },
          { name: "url", type: "STRING", data: ["/ok", "/ok"] },
          { name: "ip", type: "STRING", data: ["1.1.1.1", "1.1.1.1"] },
            { name: "req_header_bytes", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "ttl", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "hits", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "age", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "oretries", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "oconnect_ms", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "ottfb", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "ploss", type: "DOUBLE", data: [0.0, 0.0] },
            { name: "rtt_var", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "retrans", type: "DOUBLE", data: [0.0, 0.0] },
            { name: "transport", type: "STRING", data: ["tcp", "tcp"] },
            { name: "cache", type: "STRING", data: ["MISS", "MISS"] },
            { name: "p_type", type: "STRING", data: ["", ""] },
            { name: "resp_header_content_encoding", type: "STRING", data: ["", ""] },

        ],
      });
      bufs[key] = raw;
      summaryFiles.push({
        key,
        start: new Date(fromMs).toISOString(),
        end: new Date(toMs).toISOString(),
        size: raw.byteLength,
        rows: 2,
      });
    };
    for (let h = 12; h >= 1; h--) {
      const fromMs = alignedEnd - h * HOUR;
      addFile(`raw-h${h}`, fromMs, fromMs + HOUR);
    }
    for (const f of extraFiles) addFile(f.key, f.fromMs, f.toMs);
    const calls = { json: [] as string[], files: [] as string[] };
    const src = fixtureSource([fixturePage(summaryFiles)], bufs, calls, []);
    return { src, calls };
  };

  it.each([6, 4])("keeps exact mid-hour live bounds for %ih windows and includes the open hour", async (windowHours) => {
    const HOUR_END = Date.UTC(2030, 0, 2, 17, 0, 0);
    const MID_HOUR_NOW = HOUR_END + 36 * 60_000;
    const { src, calls } = makeHourlyFixture(HOUR_END, [
      { key: "raw-open", fromMs: HOUR_END, toMs: MID_HOUR_NOW },
    ]);
    vi.useFakeTimers({ toFake: ["Date"], now: MID_HOUR_NOW });
    try {
      const result = await insightsFromRollup(
        withSettings({
          ...body,
          clamp_end: new Date(MID_HOUR_NOW).toISOString(),
          window_size_hrs: windowHours,
          baseline_hours: windowHours,
          earliest_log_at: new Date(HOUR_END - 24 * HOUR).toISOString(),
        }),
        [],
        src,
        signal,
      );
      expect(result).not.toBeNull();
      expect(result!.window_end).toBe(new Date(MID_HOUR_NOW).toISOString());
      expect(result!.window_start).toBe(new Date(MID_HOUR_NOW - windowHours * HOUR).toISOString());
      expect(calls.json.some((u) => u.includes("17%3A36") || u.includes("17:36"))).toBe(true);
      expect(calls.files.some((k) => k.includes("raw-open"))).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it("serializes straddling raw residual reads favoring the larger-overlap side", async () => {
    for (const { splitMin, expectFirst } of [
      { splitMin: 20, expectFirst: "window" as const },
      { splitMin: 40, expectFirst: "baseline" as const },
    ]) {
      const H0 = Date.UTC(2030, 0, 3, 7, 0, 0);
      const H1 = H0 + HOUR;
      const SPLIT = H0 + splitMin * 60_000;
      const END = H1 + HOUR;
      const marker = sourceMarker(fullCoverageFields);
      const makeRaw = (key: string, startMs: number, endMs: number, tag: string) => {
        const buf = parquetWriteBuffer({
          columnData: [
            { name: "timestamp", type: "TIMESTAMP", data: [new Date(startMs + 60_000), new Date(endMs - 60_000)] },
            { name: "sample_prob", type: "DOUBLE", data: [1.0, 1.0] },
            { name: "status", type: "INT64", data: [BigInt(200), BigInt(200)] },
            { name: "url", type: "STRING", data: ["/", "/"] },
            { name: "_fla_source_fields_v1", type: "STRING", data: [marker, marker] },
          ],
        });
        return {
          buf,
          file: {
            key,
            start: new Date(startMs).toISOString(),
            end: new Date(endMs).toISOString(),
            size: buf.byteLength,
            rows: 2,
            etag: `"${tag}-${splitMin}"`,
          },
        };
      };
      const baseOnly = makeRaw(`processed/request/year=2030/month=01/day=03/compact=06-${splitMin}.parquet`, H0 - HOUR, H0, "base");
      const shared = makeRaw(`processed/request/year=2030/month=01/day=03/compact=07-${splitMin}.parquet`, H0, H1, "shared");
      const winOnly = makeRaw(`processed/request/year=2030/month=01/day=03/compact=08-${splitMin}.parquet`, H1, END, "win");
      const bufs = new Map<string, ArrayBuffer>([
        [baseOnly.file.key, baseOnly.buf],
        [shared.file.key, shared.buf],
        [winOnly.file.key, winOnly.buf],
      ]);
      const rawCalls: string[] = [];
      const order: string[] = [];
      let inFlightRaw = 0;
      let maxInFlightRaw = 0;
      const src = {
        cacheScope: `straddle-order-${splitMin}-${Math.random().toString(36).slice(2)}`,
        async fetchJson(url: string) {
          const p = new URL(url, "http://x").searchParams;
          if (p.get("view") === "summary") {
            return { files: [], complete: true, next_cursor: null };
          }
          return { files: [baseOnly.file, shared.file, winOnly.file], complete: true, next_cursor: null };
        },
        async fetchFile(key: string) {
          if (key === baseOnly.file.key && !order.includes("baseline")) order.push("baseline");
          if (key === winOnly.file.key && !order.includes("window")) order.push("window");
          if (key === shared.file.key) {
            rawCalls.push(key);
            inFlightRaw += 1;
            maxInFlightRaw = Math.max(maxInFlightRaw, inFlightRaw);
            await new Promise((r) => setTimeout(r, 15));
            inFlightRaw -= 1;
          }
          const buf = bufs.get(key);
          if (!buf) throw new Error(`unexpected key: ${key}`);
          return { bytes: buf.slice(0), cached: false };
        },
      };
      vi.useFakeTimers({ toFake: ["Date"], now: END });
      try {
        const res = await insightsFromRollup(
          withSettings({
            ...body,
            clamp_end: undefined,
            window_size_hrs: (END - SPLIT) / HOUR,
            baseline_hours: (SPLIT - (H0 - HOUR)) / HOUR,
            end_time: new Date(END).toISOString(),
            earliest_log_at: new Date(H0 - 2 * HOUR).toISOString(),
          }),
          [],
          src,
          signal,
        );
        expect(res).not.toBeNull();
        expect(maxInFlightRaw).toBe(1);
        expect(order[0]).toBe(expectFirst);
        expect(order).toHaveLength(2);
        expect(rawCalls.length).toBeGreaterThanOrEqual(1);
      } finally {
        vi.useRealTimers();
      }
    }
  });

  it("preserves exact mid-hour window when end_time is explicitly requested", async () => {
    const ALIGNED_END = Date.UTC(2030, 0, 2, 17, 0, 0);
    const MID_HOUR_END = ALIGNED_END + 32 * 60_000;
    const { src, calls } = makeHourlyFixture(ALIGNED_END, [
      { key: "raw-open", fromMs: ALIGNED_END, toMs: MID_HOUR_END },
    ]);
    vi.useFakeTimers({ toFake: ["Date"], now: MID_HOUR_END });
    try {
      const result = await insightsFromRollup(
        withSettings({
          ...body,
          clamp_end: undefined,
          end_time: new Date(MID_HOUR_END).toISOString(),
          window_size_hrs: 6,
          baseline_hours: 6,
          earliest_log_at: new Date(ALIGNED_END - 24 * HOUR).toISOString(),
        }),
        [],
        src,
        signal,
      );
      expect(result).not.toBeNull();
      expect(result!.window_end).toBe(new Date(MID_HOUR_END).toISOString());
      expect(result!.window_start).toBe(new Date(MID_HOUR_END - 6 * HOUR).toISOString());
      expect(calls.json.some((u) => u.includes("17%3A32") || u.includes("17:32"))).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it("lists baseline and current window in a single superset /api/files request", async () => {
    const ALIGNED_END = Date.UTC(2030, 0, 2, 17, 0, 0);
    const MID_HOUR_NOW = ALIGNED_END + 32 * 60_000;
    const { src, calls } = makeHourlyFixture(ALIGNED_END);
    vi.useFakeTimers({ toFake: ["Date"], now: MID_HOUR_NOW });
    try {
      const result = await insightsFromRollup(
        withSettings({
          ...body,
          clamp_end: new Date(MID_HOUR_NOW).toISOString(),
          window_size_hrs: 6,
          baseline_hours: 6,
          earliest_log_at: new Date(ALIGNED_END - 24 * HOUR).toISOString(),
        }),
        [],
        src,
        signal,
      );
      expect(result).not.toBeNull();
      const fileCalls = calls.json.filter((u) => u.startsWith("/api/files"));
      expect(fileCalls).toHaveLength(1);
      const params = new URL(fileCalls[0], "http://localhost").searchParams;
      expect(params.get("from")).toBe(new Date(MID_HOUR_NOW - 12 * HOUR).toISOString());
      expect(params.get("to")).toBe(new Date(MID_HOUR_NOW).toISOString());
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("insightsFromRollup summary-first multi-day manifest handling", () => {
  const DAY = 24 * HOUR;
  const sampleDayBuf = BUFFERS[fixtureFiles("day")[0].key];
  const sampleHourBuf = BUFFERS[fixtureFiles("hour", (e) => e.sources === 4)[0].key];

  it("does not use legacy unmarked summaries as an exact sampling baseline", async () => {
    const END = Date.UTC(2025, 0, 9);
    const { src } = makeMultiDayServer({ endMs: END, legacy: true });
    const req = withSettings({
      ...body, clamp_end: new Date(END).toISOString(),
      window_size_hrs: 24, baseline_hours: 168,
      earliest_log_at: new Date(END - 14 * DAY).toISOString(),
    });
    expect(await insightsBaselineFromRollup(req, [], src, signal)).toBeNull();
    await insightsFromRollup(req, [], src, signal);
    expect(await insightsBaselineFromRollup(req, [], src, signal)).toBeNull();
  });

  it("defers sampling-sensitive detectors rather than trusting legacy window and baseline counts", async () => {
    const END = Date.UTC(2025, 0, 9);
    const { src } = makeMultiDayServer({ endMs: END, legacy: true });
    const result = await insightsFromRollup(withSettings({
      ...body, clamp_end: new Date(END).toISOString(),
      window_size_hrs: 24, baseline_hours: 168,
      earliest_log_at: new Date(END - 14 * DAY).toISOString(),
    }), [], src, signal);
    expect(result!.deferred_detectors).toContain("new_country_traffic");
    expect(result!.deferred_detectors).toContain("stale_browser_version");
    expect(result!.deferred_detectors).toContain("tail_latency");
    expect(result!._approx_note).toMatch(/unverified/i);
  });

  function makeMultiDayServer(options: {
    endMs: number;
    dayCount?: number;
    missingLastHourBundle?: boolean;
    missingHourStartsMs?: number[];
    unbundledHourStartsMs?: number[];
    omitInlineSummaries?: boolean;
    rawTruncatedOverMs?: number;
    overlappingDayBundlesOnSuperset?: boolean;
    summaryIncomplete?: boolean;
    tailRawIncomplete?: boolean;
    legacy?: boolean;
  }) {
    const dayCount = options.dayCount ?? 8;
    const startMs = options.endMs - dayCount * DAY;
    const dayBundles: { key: string; start: string; end: string; size: number; rows: number; kind: "day"; sources: number }[] = [];
    const hourBundles: { key: string; start: string; end: string; size: number; rows: number; kind: "hour"; sources: number }[] = [];
    const bufs: Record<string, ArrayBuffer> = {};
    const legacyBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["dims", "dim_totals"] },
        { name: "field", type: "STRING", data: ["proto", "proto"] },
        { name: "value", type: "STRING", data: ["HTTP/2", "dims"] },
        { name: "requests", type: "INT64", data: [BigInt(3), BigInt(3)] },
      ],
    });
    const tailStartMs = options.endMs - HOUR;
    const missingHours = new Set(options.missingHourStartsMs ?? []);
    const unbundledHours = new Set(options.unbundledHourStartsMs ?? []);
    if (options.missingLastHourBundle) missingHours.add(tailStartMs);

    const dayHasMissingHour = (dayStart: number) => {
      for (const h of missingHours) {
        if (h >= dayStart && h < dayStart + DAY) return true;
      }
      for (const h of unbundledHours) {
        if (h >= dayStart && h < dayStart + DAY) return true;
      }
      return false;
    };

    const firstDay = Math.floor(startMs / DAY) * DAY;
    const lastDay = Math.floor((options.endMs - 1) / DAY) * DAY;
    const rawFiles: { key: string; start: string; end: string; size: number; rows: number }[] = [];
    for (let d = firstDay; d <= lastDay; d += DAY) {
      const dt = new Date(d);
      const y = dt.getUTCFullYear();
      const m = String(dt.getUTCMonth() + 1).padStart(2, "0");
      const day = String(dt.getUTCDate()).padStart(2, "0");
      const dayKey = `processed/summary_bundle/request/year=${y}/month=${m}/day=${day}/day_bundle=c24-n1600-h0000000000000001.parquet`;
      dayBundles.push({
        key: dayKey,
        start: new Date(d).toISOString(),
        end: new Date(d + DAY).toISOString(),
        size: sampleDayBuf.byteLength,
        rows: 1600,
        kind: "day",
        sources: 24,
      });
      bufs[dayKey] = options.legacy ? legacyBuf : sampleDayBuf;
      for (let h = 0; h < 24; h++) {
        const hStart = d + h * HOUR;
        if (missingHours.has(hStart)) {
          const rawKey = `processed/request/raw-${hStart}.parquet`;
          const rawBuf = parquetWriteBuffer({
            columnData: [
              { name: "timestamp", type: "TIMESTAMP", data: [new Date(hStart + 60_000), new Date(hStart + 120_000)] },
              { name: "status", type: "INT64", data: [BigInt(200), BigInt(200)] },
              { name: "url", type: "STRING", data: ["/ok", "/ok"] },
              { name: "ip", type: "STRING", data: ["1.1.1.1", "1.1.1.1"] },
            { name: "req_header_bytes", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "ttl", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "hits", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "age", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "oretries", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "oconnect_ms", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "ottfb", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "ploss", type: "DOUBLE", data: [0.0, 0.0] },
            { name: "rtt_var", type: "INT64", data: [BigInt(0), BigInt(0)] },
            { name: "retrans", type: "DOUBLE", data: [0.0, 0.0] },
            { name: "transport", type: "STRING", data: ["tcp", "tcp"] },
            { name: "cache", type: "STRING", data: ["MISS", "MISS"] },
            { name: "p_type", type: "STRING", data: ["", ""] },
            { name: "resp_header_content_encoding", type: "STRING", data: ["", ""] },

            ],
          });
          bufs[rawKey] = rawBuf;
          rawFiles.push({
            key: rawKey,
            start: new Date(hStart).toISOString(),
            end: new Date(hStart + HOUR).toISOString(),
            size: rawBuf.byteLength,
            rows: 2,
          });
          continue;
        }
        if (unbundledHours.has(hStart)) continue;
        const hh = String(h).padStart(2, "0");
        const hKey = `processed/summary_bundle/request/year=${y}/month=${m}/day=${day}/hour_bundle=${hh}-c4-n800-h0000000000000002.parquet`;
        hourBundles.push({
          key: hKey,
          start: new Date(hStart).toISOString(),
          end: new Date(hStart + HOUR).toISOString(),
          size: sampleHourBuf.byteLength,
          rows: 800,
          kind: "hour",
          sources: 4,
        });
        bufs[hKey] = options.legacy ? legacyBuf : sampleHourBuf;
      }
    }

    const rawCalls: string[] = [];
    const summaryCalls: string[] = [];
    const fetchedKeys: string[] = [];

    // Simulates compute/cloud discovery.rs `enter_day`: emits a day_bundle whenever
    // the full UTC day fits inside [from, to], otherwise emits hour_bundles for that day.
    const summariesForRange = (fromMs: number, toMs: number, allowOverlappingDays = false) => {
      const coveredDays = new Set<number>();
      const out = [];
      for (const db of dayBundles) {
        const s = Date.parse(db.start);
        const e = Date.parse(db.end);
        const matches = allowOverlappingDays ? e > fromMs && s < toMs : s >= fromMs && e <= toMs;
        if (matches && !dayHasMissingHour(s)) {
          out.push(db);
          coveredDays.add(s);
        }
      }
      for (const hb of hourBundles) {
        const s = Date.parse(hb.start);
        const e = Date.parse(hb.end);
        const dayStart = Math.floor(s / DAY) * DAY;
        if (coveredDays.has(dayStart)) continue;
        if (e > fromMs && s < toMs) out.push(hb);
      }
      return out;
    };

    const src = {
      cacheScope: `multi-day-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        const fromMs = Date.parse(params.get("from")!);
        const toMs = Date.parse(params.get("to")!);
        if (params.get("view") === "summary") {
          summaryCalls.push(url);
          if (options.summaryIncomplete) {
            return { files: [], next_cursor: null, complete: false };
          }
          return {
            files: summariesForRange(fromMs, toMs, options.overlappingDayBundlesOnSuperset && toMs - fromMs > DAY),
            next_cursor: null,
            complete: true,
          };
        }
        rawCalls.push(url);
        if (options.rawTruncatedOverMs !== undefined && toMs - fromMs > options.rawTruncatedOverMs) {
          return {
            files: [],
            ...(!options.omitInlineSummaries && params.get("summaries") === "1"
              ? { summary_files: summariesForRange(fromMs, toMs) }
              : {}),
            next_cursor: null,
            complete: false,
          };
        }
        if (options.tailRawIncomplete && toMs > tailStartMs) {
          return { files: [], next_cursor: null, complete: false };
        }
        const files = rawFiles.filter(
          (f) => Date.parse(f.end) > fromMs && Date.parse(f.start) < toMs,
        );
        return {
          files,
          ...(!options.omitInlineSummaries && params.get("summaries") === "1"
            ? { summary_files: summariesForRange(fromMs, toMs) }
            : {}),
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile(key: string) {
        fetchedKeys.push(key);
        return { bytes: bufs[key], cached: false };
      },
    };
    return { src, rawCalls, summaryCalls, fetchedKeys };
  }

  it("answers 8-day insights from view=summary without listing 8 days of raw files when raw would truncate", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(result!.window_total_requests).toBeGreaterThan(0);
    expect(summaryCalls).toHaveLength(1);
    expect(rawCalls).toHaveLength(0);
  });

  it("handles mid-day window/baseline split and fetches raw only for the uncovered residual tail", async () => {
    const END = Date.UTC(2025, 0, 9, 3, 0, 0);
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      missingLastHourBundle: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(result!.window_total_requests).toBeGreaterThan(0);
    // 1 superset call detects the straddling Jan 8 day_bundle, then replaces just Jan 8 with 2 partial-day slices.
    expect(summaryCalls).toHaveLength(3);
    const leftParams = new URL(summaryCalls[1], "http://x").searchParams;
    const rightParams = new URL(summaryCalls[2], "http://x").searchParams;
    expect(leftParams.get("from")).toBe(new Date(Date.UTC(2025, 0, 8, 0, 0, 0)).toISOString());
    expect(leftParams.get("to")).toBe(new Date(Date.UTC(2025, 0, 8, 3, 0, 0)).toISOString());
    expect(rightParams.get("from")).toBe(new Date(Date.UTC(2025, 0, 8, 3, 0, 0)).toISOString());
    expect(rightParams.get("to")).toBe(new Date(Date.UTC(2025, 0, 9, 0, 0, 0)).toISOString());
    expect(rawCalls).toHaveLength(1);
    const rawParams = new URL(rawCalls[0], "http://x").searchParams;
    expect(rawParams.get("from")).toBe(new Date(END - HOUR).toISOString());
    expect(rawParams.get("to")).toBe(new Date(END).toISOString());
  });

  it("uses a single view=summary call when fromWindow splits a UTC day with no straddling day_bundle", async () => {
    const END = Date.UTC(2025, 0, 9, 3, 0, 0);
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs: [Date.UTC(2025, 0, 8, 12, 0, 0)],
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(result!.window_total_requests).toBeGreaterThan(0);
    expect(summaryCalls).toHaveLength(1);
    expect(rawCalls).toHaveLength(1);
    const rawParams = new URL(rawCalls[0], "http://x").searchParams;
    expect(rawParams.get("from")).toBe(new Date(Date.UTC(2025, 0, 8, 12, 0, 0)).toISOString());
    expect(rawParams.get("to")).toBe(new Date(Date.UTC(2025, 0, 8, 13, 0, 0)).toISOString());
  });

  it("splits only the straddling day bundle at its midpoint when fromWindow is within 1s of UTC midnight", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0, 500);
    const { src, summaryCalls } = makeMultiDayServer({
      endMs: END,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        end_time: new Date(END).toISOString(),
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    // 1 superset call + 2 midpoint slices for Jan 8 (fromWindow) + 2 midpoint slices for Jan 1 (sub-second isoFloor(effectiveFromStart)).
    expect(summaryCalls).toHaveLength(5);
    const sliceRanges = summaryCalls.slice(1).map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort();
    expect(sliceRanges).toEqual([
      [new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 8, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 8, 12, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 8, 12, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 9, 0, 0, 0)).toISOString()],
    ]);
  });

  it("fetches only active sub-day halves for rolling multi-day boundary day bundles", async () => {
    const END = Date.UTC(2025, 0, 9, 6, 0, 0);
    const { src, rawCalls, summaryCalls, fetchedKeys } = makeMultiDayServer({
      endMs: END,
      dayCount: 9,
      overlappingDayBundlesOnSuperset: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        end_time: new Date(END).toISOString(),
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(Date.UTC(2025, 0, 1, 6, 0, 0)).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(rawCalls).toHaveLength(0);
    // 1 superset + [Jan 1 06:00Z, Jan 2 00:00Z] + 2 halves for Jan 8 + [Jan 9 00:00Z, Jan 9 06:00Z].
    const sliceRanges = summaryCalls.slice(1).map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort();
    expect(sliceRanges).toEqual([
      [new Date(Date.UTC(2025, 0, 1, 6, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 8, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 8, 6, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 8, 6, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 9, 0, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 9, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 9, 6, 0, 0)).toISOString()],
    ]);
    for (let h = 6; h < 24; h++) {
      const hh = String(h).padStart(2, "0");
      expect(fetchedKeys.some((k) => k.includes(`day=01/hour_bundle=${hh}-`))).toBe(true);
      expect(fetchedKeys.some((k) => k.includes(`day=08/hour_bundle=${hh}-`))).toBe(true);
    }
    for (let h = 0; h < 6; h++) {
      const hh = String(h).padStart(2, "0");
      expect(fetchedKeys.some((k) => k.includes(`day=01/hour_bundle=${hh}-`))).toBe(false);
      expect(fetchedKeys.some((k) => k.includes(`day=08/hour_bundle=${hh}-`))).toBe(true);
      expect(fetchedKeys.some((k) => k.includes(`day=09/hour_bundle=${hh}-`))).toBe(true);
    }
  });

  it("replaces day bundles safely when boundaries fall inside the first or last hour or second", async () => {
    // Subcase A: 00:15 on day 1 and 23:45 on day 2 each produce a single strictly sub-day slice.
    const END_MIN = Date.UTC(2025, 0, 2, 23, 45, 0);
    const serverMin = makeMultiDayServer({
      endMs: END_MIN,
      dayCount: 2,
      overlappingDayBundlesOnSuperset: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const resMin = await insightsFromRollup(
      withSettings({
        ...body,
        end_time: new Date(END_MIN).toISOString(),
        clamp_end: new Date(END_MIN).toISOString(),
        window_size_hrs: 23.75,
        baseline_hours: 23.75,
        earliest_log_at: new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(),
      }),
      [],
      serverMin.src,
      signal,
    );
    expect(resMin).not.toBeNull();
    expect(serverMin.summaryCalls.slice(1).map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort()).toEqual([
      [new Date(Date.UTC(2025, 0, 1, 0, 15, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 23, 45, 0)).toISOString()],
    ]);
    for (let h = 1; h < 24; h++) {
      const hh = String(h).padStart(2, "0");
      expect(serverMin.fetchedKeys.some((k) => k.includes(`day=01/hour_bundle=${hh}-`))).toBe(true);
    }
    for (let h = 0; h < 23; h++) {
      const hh = String(h).padStart(2, "0");
      expect(serverMin.fetchedKeys.some((k) => k.includes(`day=02/hour_bundle=${hh}-`))).toBe(true);
    }
    expect(serverMin.fetchedKeys.some((k) => k.includes("day=01/hour_bundle=00-"))).toBe(false);
    expect(serverMin.fetchedKeys.some((k) => k.includes("day=02/hour_bundle=23-"))).toBe(false);
    expect(serverMin.rawCalls.map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort()).toEqual([
      [new Date(Date.UTC(2025, 0, 1, 0, 15, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 1, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 2, 23, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 23, 45, 0)).toISOString()],
    ]);

    // Subcase B: boundaries within 1s before UTC midnight split safely without re-returning day bundles.
    const END_SEC = Date.UTC(2025, 0, 2, 23, 59, 59, 500);
    const serverSec = makeMultiDayServer({
      endMs: END_SEC,
      dayCount: 3,
      overlappingDayBundlesOnSuperset: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const resSec = await insightsFromRollup(
      withSettings({
        ...body,
        end_time: new Date(END_SEC).toISOString(),
        clamp_end: new Date(END_SEC).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 24,
        earliest_log_at: new Date(Date.UTC(2024, 11, 31, 0, 0, 0)).toISOString(),
      }),
      [],
      serverSec.src,
      signal,
    );
    expect(resSec).not.toBeNull();
    const secSlices = serverSec.summaryCalls.slice(1).map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort();
    expect(secSlices).toEqual([
      [new Date(Date.UTC(2024, 11, 31, 23, 59, 59)).toISOString(), new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 12, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 2, 12, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 3, 0, 0, 0)).toISOString()],
    ]);
    for (let h = 0; h < 23; h++) {
      const hh = String(h).padStart(2, "0");
      expect(serverSec.fetchedKeys.some((k) => k.includes(`day=01/hour_bundle=${hh}-`))).toBe(true);
      expect(serverSec.fetchedKeys.some((k) => k.includes(`day=02/hour_bundle=${hh}-`))).toBe(true);
    }
    expect(serverSec.fetchedKeys.some((k) => k.includes("day=01/hour_bundle=23-"))).toBe(false);
    expect(serverSec.fetchedKeys.some((k) => k.includes("day=02/hour_bundle=23-"))).toBe(false);
  });

  it("merges multiple boundaries inside the same day bundle without dropping needed hours", async () => {
    // All 3 boundaries inside Jan 1 when superset returned a day_bundle: split at fromWindow inside [06:00Z, 18:00Z] to avoid reusing the exact superset listing.
    const END_SAME = Date.UTC(2025, 0, 1, 18, 0, 0);
    const serverForced = makeMultiDayServer({
      endMs: END_SAME,
      dayCount: 1,
      rawTruncatedOverMs: 2 * HOUR,
    });
    let firstSummary = true;
    const forcedSrc = {
      ...serverForced.src,
      async fetchJson(url: string) {
        const p = new URL(url, "http://x").searchParams;
        if (p.get("view") === "summary" && firstSummary) {
          firstSummary = false;
          serverForced.summaryCalls.push(url);
          return {
            files: [{
              key: "processed/summary_bundle/request/year=2025/month=01/day=01/day_bundle=c24-n1600-h0000000000000001.parquet",
              start: new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(),
              end: new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString(),
              size: sampleDayBuf.byteLength,
              rows: 1600,
              kind: "day" as const,
              sources: 24,
            }],
            next_cursor: null,
            complete: true,
          };
        }
        return serverForced.src.fetchJson(url);
      },
    };
    const resForced = await insightsFromRollup(
      withSettings({
        ...body,
        end_time: new Date(END_SAME).toISOString(),
        clamp_end: new Date(END_SAME).toISOString(),
        window_size_hrs: 6,
        baseline_hours: 6,
        earliest_log_at: new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(),
      }),
      [],
      forcedSrc,
      signal,
    );
    expect(serverForced.summaryCalls.slice(1).map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort()).toEqual([
      [new Date(Date.UTC(2025, 0, 1, 6, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 18, 0, 0)).toISOString()],
    ]);
    expect(serverForced.rawCalls).toEqual([]);
    expect(resForced).not.toBeNull();
    for (let h = 6; h < 18; h++) {
      const hh = String(h).padStart(2, "0");
      expect(serverForced.fetchedKeys.some((k) => k.includes(`day=01/hour_bundle=${hh}-`))).toBe(true);
    }
    for (const h of [0, 1, 2, 3, 4, 5, 18, 19, 20, 21, 22, 23]) {
      const hh = String(h).padStart(2, "0");
      expect(serverForced.fetchedKeys.some((k) => k.includes(`day=01/hour_bundle=${hh}-`))).toBe(false);
    }

    // Two boundaries in Jan 1 where the active span rounds to the full day: splits cleanly at fromWindow.
    const END_FULL = Date.UTC(2025, 0, 2, 0, 0, 0, 500);
    const serverFull = makeMultiDayServer({
      endMs: END_FULL,
      dayCount: 2,
      overlappingDayBundlesOnSuperset: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const resFull = await insightsFromRollup(
      withSettings({
        ...body,
        end_time: new Date(END_FULL).toISOString(),
        clamp_end: new Date(END_FULL).toISOString(),
        window_size_hrs: 12,
        baseline_hours: 12,
        earliest_log_at: new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(),
      }),
      [],
      serverFull.src,
      signal,
    );
    expect(resFull).not.toBeNull();
    expect(serverFull.rawCalls.map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort()).toEqual([
      [new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 1, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 13, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 0, 0, 1)).toISOString()],
    ]);
    expect(serverFull.summaryCalls.slice(1).map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort()).toEqual([
      [new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 1, 12, 0, 1)).toISOString()],
      [new Date(Date.UTC(2025, 0, 1, 12, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString()],
      [new Date(Date.UTC(2025, 0, 2, 0, 0, 0)).toISOString(), new Date(Date.UTC(2025, 0, 2, 0, 0, 1)).toISOString()],
    ]);
    for (let h = 1; h < 24; h++) {
      if (h === 12) continue;
      const hh = String(h).padStart(2, "0");
      expect(serverFull.fetchedKeys.some((k) => k.includes(`day=01/hour_bundle=${hh}-`))).toBe(true);
    }
  });

  it("falls back cleanly to null when the uncovered residual tail raw listing is truncated", async () => {
    const END = Date.UTC(2025, 0, 9, 3, 0, 0);
    const { src } = makeMultiDayServer({
      endMs: END,
      missingLastHourBundle: true,
      tailRawIncomplete: true,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).toBeNull();
  });

  it("falls back cleanly to null when view=summary is incomplete", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const { src, rawCalls } = makeMultiDayServer({
      endMs: END,
      summaryIncomplete: true,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).toBeNull();
    expect(rawCalls).toHaveLength(0);
  });

  it("coalesces scattered uncovered intervals within 24h spans without splitting contiguous ranges", () => {
    const base = Date.UTC(2025, 0, 2, 0, 0, 0);
    const groups = coalesceUncoveredIntervals([
      { startMs: base + 1 * HOUR, endMs: base + 2 * HOUR },
      { startMs: base + 5 * HOUR, endMs: base + 6 * HOUR },
      { startMs: base + 22 * HOUR, endMs: base + 23 * HOUR },
      { startMs: base + 3 * DAY + 2 * HOUR, endMs: base + 3 * DAY + 3 * HOUR },
      { startMs: base + 3 * DAY + 13 * HOUR, endMs: base + 3 * DAY + 14 * HOUR },
    ]);
    expect(groups).toHaveLength(2);
    expect(groups[0]).toEqual({
      startMs: base + 1 * HOUR,
      endMs: base + 23 * HOUR,
      intervals: [
        { startMs: base + 1 * HOUR, endMs: base + 2 * HOUR },
        { startMs: base + 5 * HOUR, endMs: base + 6 * HOUR },
        { startMs: base + 22 * HOUR, endMs: base + 23 * HOUR },
      ],
    });
    expect(groups[1]).toEqual({
      startMs: base + 3 * DAY + 2 * HOUR,
      endMs: base + 3 * DAY + 14 * HOUR,
      intervals: [
        { startMs: base + 3 * DAY + 2 * HOUR, endMs: base + 3 * DAY + 3 * HOUR },
        { startMs: base + 3 * DAY + 13 * HOUR, endMs: base + 3 * DAY + 14 * HOUR },
      ],
    });
    const single = coalesceUncoveredIntervals([{ startMs: base, endMs: base + 8 * DAY }]);
    expect(single).toHaveLength(1);
    expect(single[0].endMs - single[0].startMs).toBe(8 * DAY);

    // Adjacent uncovered spans crossing 24h with a 1h gap coalesce into 1 group, while a 3h gap stays split.
    const bridged = coalesceUncoveredIntervals(
      [
        { startMs: base, endMs: base + 23 * HOUR },
        { startMs: base + 24 * HOUR, endMs: base + 28 * HOUR },
      ],
      DAY,
      12 * HOUR,
      2 * HOUR,
    );
    expect(bridged).toHaveLength(1);
    expect(bridged[0].startMs).toBe(base);
    expect(bridged[0].endMs).toBe(base + 28 * HOUR);

    const widerGap = coalesceUncoveredIntervals(
      [
        { startMs: base, endMs: base + 21 * HOUR },
        { startMs: base + 24 * HOUR, endMs: base + 28 * HOUR },
      ],
      DAY,
      12 * HOUR,
      2 * HOUR,
    );
    expect(widerGap).toHaveLength(2);

    // Never bridge uncovered intervals across a covered day_bundle (even with large maxSpanMs/unbounded maxGapMs).
    const acrossDayBundle = coalesceUncoveredIntervals(
      [
        { startMs: base + 23 * HOUR, endMs: base + DAY },
        { startMs: base + 2 * DAY, endMs: base + 2 * DAY + HOUR },
      ],
      48 * HOUR,
      Number.POSITIVE_INFINITY,
      2 * HOUR,
      [{ startMs: base + DAY, endMs: base + 2 * DAY }],
    );
    expect(acrossDayBundle).toHaveLength(2);
    expect(acrossDayBundle.map((g) => [g.startMs, g.endMs])).toEqual([
      [base + 23 * HOUR, base + DAY],
      [base + 2 * DAY, base + 2 * DAY + HOUR],
    ]);

    // Never bridge across a covered hour_bundle, while truly adjacent unbundled intervals still coalesce.
    const acrossHourBundle = coalesceUncoveredIntervals(
      [
        { startMs: base, endMs: base + 23 * HOUR },
        { startMs: base + DAY, endMs: base + DAY + 4 * HOUR },
      ],
      DAY,
      12 * HOUR,
      2 * HOUR,
      [{ startMs: base + 23 * HOUR, endMs: base + DAY }],
    );
    expect(acrossHourBundle).toHaveLength(2);
    expect(acrossHourBundle.map((g) => [g.startMs, g.endMs])).toEqual([
      [base, base + 23 * HOUR],
      [base + DAY, base + DAY + 4 * HOUR],
    ]);

    const touchingWithAdjacentBundle = coalesceUncoveredIntervals(
      [
        { startMs: base, endMs: base + 2 * HOUR },
        { startMs: base + 2 * HOUR, endMs: base + 4 * HOUR },
      ],
      DAY,
      12 * HOUR,
      2 * HOUR,
      [{ startMs: base + 4 * HOUR, endMs: base + 5 * HOUR }],
    );
    expect(touchingWithAdjacentBundle).toHaveLength(1);
    expect(touchingWithAdjacentBundle[0].startMs).toBe(base);
    expect(touchingWithAdjacentBundle[0].endMs).toBe(base + 4 * HOUR);
  });

  it("coalesces near-adjacent uncovered raw intervals across an unbundled 24h boundary into one listing", async () => {
    const END = Date.UTC(2025, 0, 5, 0, 0, 0);
    const day2 = Date.UTC(2025, 0, 2, 0, 0, 0);
    const day3 = Date.UTC(2025, 0, 3, 0, 0, 0);
    const missingHourStartsMs = [
      ...Array.from({ length: 23 }, (_, h) => day2 + h * HOUR),
      ...Array.from({ length: 4 }, (_, h) => day3 + h * HOUR),
    ];
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      dayCount: 4,
      missingHourStartsMs,
      unbundledHourStartsMs: [day2 + 23 * HOUR],
      omitInlineSummaries: true,
      rawTruncatedOverMs: 48 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 72,
        earliest_log_at: new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(summaryCalls).toHaveLength(1);
    expect(rawCalls).toHaveLength(1);
    const p = new URL(rawCalls[0], "http://x").searchParams;
    expect(p.get("from")).toBe(new Date(day2).toISOString());
    expect(p.get("to")).toBe(new Date(day3 + 4 * HOUR).toISOString());
  });

  it("does not bridge uncovered raw intervals across a covered hour_bundle into a >26h raw listing", async () => {
    const END = Date.UTC(2025, 0, 5, 0, 0, 0);
    const day2 = Date.UTC(2025, 0, 2, 0, 0, 0);
    const day3 = Date.UTC(2025, 0, 3, 0, 0, 0);
    const missingHourStartsMs = [
      ...Array.from({ length: 23 }, (_, h) => day2 + h * HOUR),
      ...Array.from({ length: 4 }, (_, h) => day3 + h * HOUR),
    ];
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      dayCount: 4,
      missingHourStartsMs,
      omitInlineSummaries: true,
      rawTruncatedOverMs: 48 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 72,
        earliest_log_at: new Date(Date.UTC(2025, 0, 1, 0, 0, 0)).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(summaryCalls).toHaveLength(1);
    expect(rawCalls).toHaveLength(2);
    const ranges = rawCalls.map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort();
    expect(ranges).toEqual([
      [new Date(day2).toISOString(), new Date(day2 + 23 * HOUR).toISOString()],
      [new Date(day3).toISOString(), new Date(day3 + 4 * HOUR).toISOString()],
    ]);
  });

  it("does not bridge uncovered gaps across covered hour_bundle or day_bundle ranges", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const day2 = Date.UTC(2025, 0, 2, 0, 0, 0);
    const day8 = Date.UTC(2025, 0, 8, 0, 0, 0);
    const missingHourStartsMs = [
      day2 + 1 * HOUR,
      day2 + 3 * HOUR,
      day2 + 18 * HOUR,
      day8 + 2 * HOUR,
      day8 + 16 * HOUR,
    ];
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs,
      omitInlineSummaries: true,
      rawTruncatedOverMs: DAY,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    const hourReq = (await decodeRollup(sampleHourBuf, 300_000))!.dims.get("proto")!;
    let perHourReqs = 0;
    for (const agg of hourReq.values()) perHourReqs += agg.requests;
    expect(result!.window_total_requests).toBe(22 * perHourReqs + 2 * 2);

    expect(summaryCalls).toHaveLength(1);
    // [day2+1h..2h), [day2+3h..4h), [day2+18h..19h), [day8+2h..3h), [day8+16h..17h) -> 5 bounded listings, never bridging covered bundles.
    expect(rawCalls).toHaveLength(5);
    const ranges = rawCalls.map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    }).sort();
    expect(ranges).toEqual([
      [new Date(day2 + 1 * HOUR).toISOString(), new Date(day2 + 2 * HOUR).toISOString()],
      [new Date(day2 + 3 * HOUR).toISOString(), new Date(day2 + 4 * HOUR).toISOString()],
      [new Date(day2 + 18 * HOUR).toISOString(), new Date(day2 + 19 * HOUR).toISOString()],
      [new Date(day8 + 2 * HOUR).toISOString(), new Date(day8 + 3 * HOUR).toISOString()],
      [new Date(day8 + 16 * HOUR).toISOString(), new Date(day8 + 17 * HOUR).toISOString()],
    ]);
  });

  it("falls back to individual gap listings when a coalesced span truncates, and to null if a single gap truncates", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const day8 = Date.UTC(2025, 0, 8, 0, 0, 0);
    const { src: baseSrc, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs: [day8 + 3 * HOUR],
      omitInlineSummaries: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const corruptSrc = {
      ...baseSrc,
      async fetchFile(key: string) {
        if (key.includes("hour_bundle=02-") || key.includes("hour_bundle=04-")) {
          throw new MissingCloudFileError(key);
        }
        return baseSrc.fetchFile(key);
      },
    };
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      corruptSrc,
      signal,
    );
    expect(result).not.toBeNull();
    expect(summaryCalls).toHaveLength(1);
    // 1 initial missing-hour fetch ([03..04)) + 1 coalesced retry ([02..05), truncated) + 2 individual 1h fallbacks = 4 raw calls.
    expect(rawCalls).toHaveLength(4);
    expect(rawCalls.slice(1).map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    })).toEqual([
      [new Date(day8 + 2 * HOUR).toISOString(), new Date(day8 + 5 * HOUR).toISOString()],
      [new Date(day8 + 2 * HOUR).toISOString(), new Date(day8 + 3 * HOUR).toISOString()],
      [new Date(day8 + 4 * HOUR).toISOString(), new Date(day8 + 5 * HOUR).toISOString()],
    ]);

    const { src: truncSrc } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs: [day8 + 2 * HOUR, day8 + 4 * HOUR],
      omitInlineSummaries: true,
      rawTruncatedOverMs: 30 * 60_000,
    });
    const truncResult = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      truncSrc,
      signal,
    );
    expect(truncResult).toBeNull();
  });

  it("clips uncovered pre-history before earliest_log_at so raw listings do not bridge bundled hours", async () => {
    const END = Date.UTC(2025, 0, 4, 0, 0, 0);
    const earliestMs = Date.UTC(2025, 0, 2, 18, 0, 0);
    const preHistoryHours: number[] = [];
    for (let h = Date.UTC(2025, 0, 1, 0, 0, 0); h < earliestMs; h += HOUR) {
      preHistoryHours.push(h);
    }
    const gapHour = Date.UTC(2025, 0, 3, 4, 0, 0);
    const { src, rawCalls } = makeMultiDayServer({
      endMs: END,
      dayCount: 3,
      missingHourStartsMs: [...preHistoryHours, gapHour],
      omitInlineSummaries: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 48,
        earliest_log_at: new Date(earliestMs + 12_000).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(rawCalls).toHaveLength(1);
    const p = new URL(rawCalls[0], "http://x").searchParams;
    expect(p.get("from")).toBe(new Date(gapHour).toISOString());
    expect(p.get("to")).toBe(new Date(gapHour + HOUR).toISOString());
  });

  it("coalesces multiple uncovered gaps into one since_generation delta listing and filters client-side", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const day8 = Date.UTC(2025, 0, 8, 0, 0, 0);
    const missingHourStartsMs = [
      day8 + 1 * HOUR,
      day8 + 5 * HOUR,
      day8 + 12 * HOUR,
      day8 + 20 * HOUR,
    ];
    const coveredDecoyHour = day8 + 8 * HOUR;
    const { src: baseSrc, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs,
      omitInlineSummaries: true,
      rawTruncatedOverMs: DAY,
    });
    const decoyRawKey = `processed/request/decoy-covered-${coveredDecoyHour}.parquet`;
    const decoyBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(coveredDecoyHour + 60_000), new Date(coveredDecoyHour + 120_000), new Date(coveredDecoyHour + 180_000)] },
        { name: "status", type: "INT64", data: [BigInt(200), BigInt(200), BigInt(200)] },
        { name: "url", type: "STRING", data: ["/decoy", "/decoy", "/decoy"] },
        { name: "ip", type: "STRING", data: ["2.2.2.2", "2.2.2.2", "2.2.2.2"] },
      ],
    });
    const decoyFile = {
      key: decoyRawKey,
      start: new Date(coveredDecoyHour).toISOString(),
      end: new Date(coveredDecoyHour + HOUR).toISOString(),
      size: decoyBuf.byteLength,
      rows: 3,
    };
    const deltaCalls: string[] = [];
    const scopeId = `delta-coalesce-${Math.random().toString(36).slice(2)}`;
    const fetchJson = Object.assign(
      async (url: string) => {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "summary") return baseSrc.fetchJson(url);
        const fromMs = Date.parse(params.get("from")!);
        const toMs = Date.parse(params.get("to")!);
        if (params.has("since_generation")) {
          deltaCalls.push(url);
          const includesDecoy = fromMs < coveredDecoyHour + HOUR && toMs > coveredDecoyHour;
          return {
            files: [],
            changes: includesDecoy
              ? [{ generation: 101, files: [decoyFile], replaces: [] }]
              : [],
            summary_partitions: [],
            base_generation: Number(params.get("since_generation")),
            catalog_generation: 101,
            next_cursor: null,
            complete: true,
          };
        }
        const initial = (await baseSrc.fetchJson(url)) as { files: unknown[]; next_cursor: null; complete: boolean };
        return { ...initial, catalog_generation: 100 };
      },
      { manifestCacheScope: () => scopeId },
    );
    const src = {
      ...baseSrc,
      fetchJson,
      async fetchFile(key: string) {
        if (key === decoyRawKey) return { bytes: decoyBuf, cached: false };
        return baseSrc.fetchFile(key);
      },
    };
    // Seed a covering 24h raw snapshot at generation 100, then expire recent so delta runs.
    await fetchManifest(fetchJson, new Date(day8).toISOString(), new Date(END).toISOString());
    invalidateManifestRecent();
    rawCalls.length = 0;

    const emitted: Array<{ from: string; to: string; manifest: Manifest }> = [];
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      src,
      signal,
      undefined,
      { onRawManifest: (entry) => emitted.push(entry) },
    );
    expect(result).not.toBeNull();
    expect(summaryCalls).toHaveLength(1);
    expect(deltaCalls).toHaveLength(1);
    const dp = new URL(deltaCalls[0], "http://x").searchParams;
    expect(dp.get("from")).toBe(new Date(day8).toISOString());
    expect(dp.get("to")).toBe(new Date(END).toISOString());
    expect(dp.get("since_generation")).toBe("100");
    // Decoy raw file inside the covered hour must be filtered out (only 20 bundled hours + 4 uncovered hours * 2 rows).
    const hourReq = (await decodeRollup(sampleHourBuf, 300_000))!.dims.get("proto")!;
    let perHourReqs = 0;
    for (const agg of hourReq.values()) perHourReqs += agg.requests;
    expect(result!.window_total_requests).toBe(20 * perHourReqs + 4 * 2);
    expect(emitted).toHaveLength(1);
    expect(emitted[0]).toMatchObject({
      from: new Date(day8 + 1 * HOUR).toISOString(),
      to: new Date(day8 + 21 * HOUR).toISOString(),
      manifest: { complete: true, catalogGeneration: 101 },
    });
  });

  it("only delta-coalesces gaps covered by the base snapshot without bridging outside-base covered bundles", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const day2 = Date.UTC(2025, 0, 2, 0, 0, 0);
    const day8 = Date.UTC(2025, 0, 8, 0, 0, 0);
    const missingHourStartsMs = [
      day2 + 2 * HOUR,
      day8 + 1 * HOUR,
      day8 + 5 * HOUR,
      day8 + 12 * HOUR,
    ];
    const { src: baseSrc, rawCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs,
      omitInlineSummaries: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const deltaCalls: string[] = [];
    const scopeId = `delta-mixed-${Math.random().toString(36).slice(2)}`;
    const fetchJson = Object.assign(
      async (url: string) => {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "summary") return baseSrc.fetchJson(url);
        if (params.has("since_generation")) {
          deltaCalls.push(url);
          return {
            files: [],
            changes: [],
            summary_partitions: [],
            base_generation: Number(params.get("since_generation")),
            catalog_generation: 51,
            next_cursor: null,
            complete: true,
          };
        }
        const initial = (await baseSrc.fetchJson(url)) as { files: unknown[]; next_cursor: null; complete: boolean };
        return { ...initial, catalog_generation: 50 };
      },
      { manifestCacheScope: () => scopeId },
    );
    const seedSrc = {
      ...baseSrc,
      fetchJson: Object.assign(
        async (url: string) => ({
          files: [],
          next_cursor: null,
          complete: true,
          catalog_generation: 50,
        }),
        { manifestCacheScope: fetchJson.manifestCacheScope },
      ),
    };
    await fetchManifest(seedSrc.fetchJson, new Date(day8).toISOString(), new Date(END).toISOString());
    invalidateManifestRecent();
    rawCalls.length = 0;

    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      { ...baseSrc, fetchJson },
      signal,
    );
    expect(result).not.toBeNull();
    // 1 standalone call for day2+2h (outside base) + 1 coalesced delta call for the 3 day8 gaps.
    expect(rawCalls).toHaveLength(1);
    expect(new URL(rawCalls[0], "http://x").searchParams.get("from")).toBe(new Date(day2 + 2 * HOUR).toISOString());
    expect(new URL(rawCalls[0], "http://x").searchParams.get("to")).toBe(new Date(day2 + 3 * HOUR).toISOString());
    expect(deltaCalls).toHaveLength(1);
    expect(new URL(deltaCalls[0], "http://x").searchParams.get("from")).toBe(new Date(day8).toISOString());
    expect(new URL(deltaCalls[0], "http://x").searchParams.get("to")).toBe(new Date(END).toISOString());
  });

  it("falls back to individual gap listings if a delta-coalesced span resyncs and truncates", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const day8 = Date.UTC(2025, 0, 8, 0, 0, 0);
    const missingHourStartsMs = [
      day8 + 1 * HOUR,
      day8 + 5 * HOUR,
      day8 + 9 * HOUR,
    ];
    const { src: baseSrc, rawCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs,
      omitInlineSummaries: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const scopeId = `delta-fallback-${Math.random().toString(36).slice(2)}`;
    const fetchJson = Object.assign(
      async (url: string) => {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "summary") return baseSrc.fetchJson(url);
        if (params.has("since_generation")) {
          throw Object.assign(new Error("catalog_resync_required"), { status: 409 });
        }
        const initial = (await baseSrc.fetchJson(url)) as { files: unknown[]; next_cursor: null; complete: boolean };
        return { ...initial, catalog_generation: 80 };
      },
      { manifestCacheScope: () => scopeId },
    );
    const seedJson = Object.assign(
      async () => ({ files: [], next_cursor: null, complete: true, catalog_generation: 79 }),
      { manifestCacheScope: fetchJson.manifestCacheScope },
    );
    await fetchManifest(seedJson, new Date(day8).toISOString(), new Date(END).toISOString());
    invalidateManifestRecent();
    rawCalls.length = 0;

    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      { ...baseSrc, fetchJson },
      signal,
    );
    expect(result).not.toBeNull();
    // 1 truncated resync snapshot for [01..10) + 3 individual 1h fallbacks.
    expect(rawCalls.map((url) => {
      const p = new URL(url, "http://x").searchParams;
      return [p.get("from"), p.get("to")];
    })).toEqual([
      [new Date(day8 + 1 * HOUR).toISOString(), new Date(day8 + 10 * HOUR).toISOString()],
      [new Date(day8 + 1 * HOUR).toISOString(), new Date(day8 + 2 * HOUR).toISOString()],
      [new Date(day8 + 5 * HOUR).toISOString(), new Date(day8 + 6 * HOUR).toISOString()],
      [new Date(day8 + 9 * HOUR).toISOString(), new Date(day8 + 10 * HOUR).toISOString()],
    ]);
  });

  it("avoids splitting a mid-day boundary when earliest_log_at starts after splitDay", async () => {
    const END = Date.UTC(2025, 0, 9, 3, 0, 0);
    const earliestHourMs = Date.UTC(2025, 0, 8, 1, 0, 0);
    const preHistoryHours: number[] = [];
    for (let h = Date.UTC(2025, 0, 1, 0, 0, 0); h < earliestHourMs; h += HOUR) {
      preHistoryHours.push(h);
    }
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs: preHistoryHours,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(earliestHourMs + 15 * 60_000).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(result!.window_total_requests).toBeGreaterThan(0);
    expect(result!.rollup.data_from).toBe(new Date(earliestHourMs).toISOString());
    expect(summaryCalls).toHaveLength(1);
    expect(rawCalls).toHaveLength(0);
    const params = new URL(summaryCalls[0], "http://x").searchParams;
    expect(params.get("from")).toBe(new Date(earliestHourMs).toISOString());
    expect(params.get("to")).toBe(new Date(END).toISOString());
  });

  it("skips baseline view=summary listing when earliest_log_at is at or after windowStart", async () => {
    const END = Date.UTC(2025, 0, 9, 3, 0, 0);
    const windowStartMs = END - 24 * HOUR;
    const preHistoryHours: number[] = [];
    for (let h = Date.UTC(2025, 0, 1, 0, 0, 0); h < windowStartMs; h += HOUR) {
      preHistoryHours.push(h);
    }
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      missingHourStartsMs: preHistoryHours,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(windowStartMs).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(result!.window_total_requests).toBeGreaterThan(0);
    expect(result!.rollup.data_from).toBe(new Date(windowStartMs).toISOString());
    expect(summaryCalls).toHaveLength(1);
    expect(rawCalls).toHaveLength(0);
    const params = new URL(summaryCalls[0], "http://x").searchParams;
    expect(params.get("from")).toBe(new Date(windowStartMs).toISOString());
    expect(params.get("to")).toBe(new Date(END).toISOString());
  });

  it("decodeRollup with INSIGHTS_SUMMARY_SPEC skips non-insights dims and all_fields", async () => {
    const full = await decodeRollup(sampleHourBuf, 300_000);
    const filtered = await decodeRollup(sampleHourBuf, 300_000, INSIGHTS_SUMMARY_SPEC);
    expect(full).not.toBeNull();
    expect(filtered).not.toBeNull();
    expect(full!.dims.size).toBeGreaterThan(2);
    expect([...filtered!.dims.keys()].sort()).toEqual(["city", "proto"]);
    for (const key of filtered!.fields.keys()) {
      expect(["country", "p_type", "method", "referer", "ua", "asn", "cache", "transport", "ip", "ost", "waf_sig_ind", "tls_ciphers_sha", "ja4", "ja3"]).toContain(key);
    }
  });

  it("prefetches covered summary bundles concurrently while uncovered raw /api/files listings are in flight", async () => {
    const END = Date.UTC(2025, 0, 9, 3, 0, 0);
    const { src } = makeMultiDayServer({
      endMs: END,
      missingLastHourBundle: true,
      rawTruncatedOverMs: 2 * HOUR,
    });
    let releaseRawListing!: () => void;
    const rawListingGate = new Promise<void>((resolve) => {
      releaseRawListing = resolve;
    });
    let summaryFetchesBeforeRawResolved = 0;
    let rawListingResolved = false;
    const baseFetchJson = src.fetchJson.bind(src);
    const baseFetchFile = src.fetchFile.bind(src);
    const trackedSrc = {
      ...src,
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") !== "summary") {
          await rawListingGate;
          rawListingResolved = true;
        }
        return baseFetchJson(url);
      },
      async fetchFile(key: string) {
        if (!rawListingResolved && key.includes("/summary_bundle/")) {
          summaryFetchesBeforeRawResolved += 1;
        }
        return baseFetchFile(key);
      },
    };

    const pending = insightsFromRollup(
      withSettings({
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
        earliest_log_at: new Date(END - 14 * DAY).toISOString(),
      }),
      [],
      trackedSrc,
      signal,
    );

    await vi.waitFor(() => expect(summaryFetchesBeforeRawResolved).toBeGreaterThan(0));
    releaseRawListing();
    const result = await pending;
    expect(result).not.toBeNull();
    expect(result!.window_total_requests).toBeGreaterThan(0);
  });

  it("uses view=summary in insightsBaselineFromRollup without calling ?summaries=1", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const result = await insightsBaselineFromRollup(
      {
        ...body,
        clamp_end: new Date(END).toISOString(),
        window_size_hrs: 24,
        baseline_hours: 168,
      },
      [],
      src,
      signal,
    );
    expect(result).not.toBeNull();
    expect(summaryCalls).toHaveLength(1);
    expect(rawCalls).toHaveLength(0);
  });

  it("reuses the baseline cached by insightsFromRollup in insightsBaselineFromRollup with zero extra manifest requests", async () => {
    const END = Date.UTC(2025, 0, 9, 0, 0, 0);
    const { src, rawCalls, summaryCalls } = makeMultiDayServer({
      endMs: END,
      rawTruncatedOverMs: 2 * HOUR,
    });
    const req = withSettings({
      ...body,
      clamp_end: new Date(END).toISOString(),
      window_size_hrs: 24,
      baseline_hours: 168,
      earliest_log_at: new Date(END - 14 * DAY).toISOString(),
    });
    const rollupAnswer = await insightsFromRollup(req, [], src, signal);
    expect(rollupAnswer).not.toBeNull();
    const callsAfterTier1 = summaryCalls.length + rawCalls.length;
    const baseline = await insightsBaselineFromRollup(req, [], src, signal);
    expect(baseline).not.toBeNull();
    expect(summaryCalls.length + rawCalls.length).toBe(callsAfterTier1);
  });

  it("evaluates IP summaries and defers botnet sketches without truncation proof", async () => {
    const { Hll } = await import("./dashboard/hll");
    const END = Date.UTC(2030, 0, 2, 2, 0, 0);
    const W0 = END - 2 * HOUR;
    const W1 = END - HOUR;

    const mkFullInsightsSummary = async (opts: {
      fromMs: number;
      toMs: number;
      ip: string;
      denied: number;
      authAttempts: number;
      c404: number;
      totalReqs: number;
      nfUrls: number;
      ja4Ips: number;
      ja4Reqs?: number;
      includeBotnetSketch?: boolean;
      includeShieldRoutes?: boolean;
      shieldReqs?: number;
      fingerprint?: "ja3" | "ja4";
      sourceCoverage?: boolean;
      unsampled?: boolean;
      nullFingerprint?: boolean;
      fingerprintValue?: string;
      truncatedIpSketch?: boolean;
    }) => {
      const authHll = new Hll();
      authHll.add("/login");
      authHll.add("/oauth/token");
      const nfHll = new Hll();
      for (let i = 0; i < opts.nfUrls; i++) nfHll.add(`/missing/${i}`);
      const ja4Hll = new Hll();
      for (let i = 0; i < opts.ja4Ips; i++) ja4Hll.add(`192.0.2.${i}`);
      const includeBotnet = opts.includeBotnetSketch ?? true;
      const includeShield = opts.includeShieldRoutes ?? true;
      const fingerprint = opts.fingerprint ?? "ja4";
      const shieldHist = new Histogram();
      shieldHist.add(50_000);
      const ja4Reqs = opts.ja4Reqs ?? opts.totalReqs;

      const rows = [
        { bundle: "dims", bucket: null, field: "proto", value: "HTTP/2", truncated: false, count: opts.totalReqs, requests: opts.totalReqs, errors: 0, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "proto", value: "dims", truncated: false, count: null, requests: opts.totalReqs, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "city", value: "dims", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "oip", value: "dims", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "url", value: "ins_url", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "url", value: "urls", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "city", value: "ins_lat", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "pop", value: "ins_lat", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "asn", value: "ins_asn", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        ...(includeShield ? [
          { bundle: "dim_totals", bucket: null, field: "route", value: "shield_routes", truncated: false, count: null, requests: opts.shieldReqs ?? 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
          ...(opts.shieldReqs ? [
            { bundle: "shield_routes", bucket: opts.fromMs, field: "route", value: JSON.stringify(["SJC", "IAD"]), truncated: null, count: opts.shieldReqs, requests: opts.shieldReqs, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: shieldHist.toBytes(), elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
          ] : []),
        ] : []),
        { bundle: "dim_totals", bucket: null, field: "ip", value: "ins_ip", truncated: false, count: null, requests: opts.denied + opts.c404, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "dim_totals", bucket: null, field: "ip_win", value: "ins_ip", truncated: false, count: null, requests: opts.totalReqs, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        { bundle: "ins_ip", bucket: opts.fromMs, field: "ip", value: opts.ip, truncated: null, count: opts.c404, requests: opts.denied + opts.c404, errors: opts.denied, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        ...(opts.denied || opts.c404 || opts.totalReqs ? [
          { bundle: "ins_ip", bucket: opts.fromMs, field: "ip_win", value: opts.ip, truncated: null, count: opts.c404, requests: opts.denied + opts.c404, errors: opts.denied, auth_attempts: opts.authAttempts, ip_total_reqs: opts.totalReqs, auth_path_sketch: authHll.toBytes(), not_found_path_sketch: nfHll.toBytes(), ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        ] : []),
        { bundle: "all_fields", bucket: opts.fromMs, field: fingerprint, value: opts.nullFingerprint ? null : opts.fingerprintValue ?? "t13d_spike", truncated: null, count: ja4Reqs, requests: null, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        ...(includeBotnet ? [
          { bundle: "field_ip_totals", bucket: opts.fromMs, field: fingerprint, value: null, truncated: opts.truncatedIpSketch ?? false, count: opts.ja4Ips, requests: null, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
          { bundle: "all_fields_ip", bucket: opts.fromMs, field: fingerprint, value: opts.nullFingerprint ? null : opts.fingerprintValue ?? "t13d_spike", truncated: null, count: ja4Reqs, requests: null, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: ja4Hll.toBytes(), ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null, elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null },
        ] : []),
        ...["asn", "country", "method", "ua", "p_type", "referer"].map((field) => ({
        bundle: "field_totals", bucket: null, field, value: null, truncated: false, count: 0, requests: null,
        errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null,
        ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null,
        elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null,
        })),
      ];
      rows.push(...[
        ...fullCoverageFields.filter((field) =>
          (!opts.fingerprint || field !== (fingerprint === "ja3" ? "ja4" : "ja3"))
          && (opts.sourceCoverage !== false || field !== fingerprint)),
        ...(opts.unsampled === false ? [] : ["!sampling:unsampled_v2"]), "!status:positive_v1",
      ].map((field) => ({
        bundle: "dim_totals", bucket: null, field, value: "ins_source", truncated: false, count: null, requests: 0,
        errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null,
        ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null, elapsed_count: null,
        elapsed_hist: null, status_5xx: null, hit_requests: null, miss_requests: null, pass_requests: null,
      })));
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
          { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
          { name: "errors", type: "INT64", data: rows.map((r) => (r.errors == null ? null : BigInt(r.errors))) },
          { name: "auth_attempts", type: "INT64", data: rows.map((r) => (r.auth_attempts == null ? null : BigInt(r.auth_attempts))) },
          { name: "ip_total_reqs", type: "INT64", data: rows.map((r) => (r.ip_total_reqs == null ? null : BigInt(r.ip_total_reqs))) },
          { name: "auth_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.auth_path_sketch) },
          { name: "not_found_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.not_found_path_sketch) },
          { name: "ip_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.ip_sketch) },
          { name: "ost_total_count", type: "INT64", data: rows.map((r) => r.ost_total_count) },
          { name: "ost_5xx_count", type: "INT64", data: rows.map((r) => r.ost_5xx_count) },
          { name: "overhead_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.overhead_hist) },
          { name: "elapsed_count", type: "INT64", data: rows.map((r) => r.elapsed_count) },
          { name: "elapsed_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.elapsed_hist) },
          { name: "status_5xx", type: "INT64", data: rows.map((r) => r.status_5xx) },
          { name: "hit_requests", type: "INT64", data: rows.map((r) => r.hit_requests) },
          { name: "miss_requests", type: "INT64", data: rows.map((r) => r.miss_requests) },
          { name: "pass_requests", type: "INT64", data: rows.map((r) => r.pass_requests) },
        ],
      });
    };

    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n60-h1.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n80-h2.parquet";
    const bufs = {
      [bKey]: await mkFullInsightsSummary({ fromMs: W0, toMs: W1, ip: "198.51.100.44", denied: 2, authAttempts: 2, c404: 1, totalReqs: 60, nfUrls: 1, ja4Ips: 2 }),
      [wKey]: await mkFullInsightsSummary({ fromMs: W1, toMs: END, ip: "198.51.100.44", denied: 30, authAttempts: 35, c404: 50, totalReqs: 65, nfUrls: 20, ja4Ips: 20 }),
    };
    const sumFiles = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bufs[bKey].byteLength, rows: 60, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: bufs[wKey].byteLength, rows: 65, kind: "hour" as const, sources: 1 },
    ];
    const src = fixtureSource([], bufs, { json: [], files: [] }, [fixturePage(sumFiles)]);
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    try {
      const res = (await insightsFromRollup(
        withSettings({
          ...body,
          mask_ips: true,
          clamp_end: new Date(END).toISOString(),
          earliest_log_at: new Date(W0).toISOString(),
        }),
        [],
        src,
        signal,
      ))!;
      expect(res.rollup.approximate).toContain("credential_enumeration");
      expect(res.rollup.approximate).toContain("content_discovery");
      expect(res.deferred_detectors).toEqual([
        "botnet_grouping",
        "low_and_slow",
        "request_size_anomaly",
        "cache_ttl_mismatch",
        "network_asn_health",
        "region_latency",
        "repeated_patterns",
        "repeated_patterns_fp",
        "new_probe_urls",
        "cipher_spread",
        "impossible_distance",
        "connection_abuse",
        "origin_latency_spike",
        "origin_retries",
        "image_optimization_opportunities",
        "asn_metro_performance",
        "metro_delivery_degradation",
        "connection_type_mix",
        "payload_compression_regression",
        "session_harvesting",
        "timeout_split",
        "crawler_disparity",
        "orphaned_deep_crawl",
        "residential_fingerprint_dispersion",
        "vary_fragmentation",
        "ddos_detection_events",
        "fastly_error_spike",
      ]);
      const cred = res.insights.find((c) => c.id === "credential_enumeration")!;
      expect(cred.placeholder).toBeFalsy();
      expect(cred.items[0]).toMatchObject({ label: "198.51.100.xxx", current_val: 30, baseline_val: 2 });
      const cd = res.insights.find((c) => c.id === "content_discovery")!;
      expect(cd.placeholder).toBeFalsy();
      expect(cd.items[0]).toMatchObject({ label: "198.51.100.xxx", current_val: 50 });
      expect(cd.items[0].meta.distinct_404_urls).toBe(20);
      const botnet = res.insights.find((c) => c.id === "botnet_grouping")!;
      expect(botnet).toMatchObject({ placeholder: true, items: [] });

      for (const fingerprint of ["ja3", "ja4"] as const) {
        const run = async (variant: { missingSource?: boolean; missingSketch?: boolean; sampled?: boolean; bothEnabled?: boolean; nullFingerprint?: boolean; nullPeriod?: "baseline" | "window"; disjoint?: boolean; truncatedBaseline?: boolean; detector?: "residential_fingerprint_dispersion" } = {}) => {
          const nullBaseline = variant.nullFingerprint || variant.nullPeriod === "baseline";
          const nullWindow = variant.nullFingerprint || variant.nullPeriod === "window";
          const pair: Record<string, ArrayBuffer> = {
            [bKey]: await mkFullInsightsSummary({
              fromMs: W0, toMs: W1, ip: "198.51.100.44", denied: 0, authAttempts: 0, c404: 0,
              totalReqs: 60, nfUrls: 0, ja4Ips: nullBaseline ? 0 : 2,
              ja4Reqs: nullBaseline ? 0 : undefined, fingerprint,
              sourceCoverage: !variant.missingSource, includeBotnetSketch: !variant.missingSketch,
              nullFingerprint: nullBaseline, fingerprintValue: variant.disjoint ? "baseline_fp" : undefined,
              truncatedIpSketch: variant.truncatedBaseline,
            }),
            [wKey]: await mkFullInsightsSummary({
              fromMs: W1, toMs: END, ip: "198.51.100.44", denied: 0, authAttempts: 0, c404: 0,
              totalReqs: 65, nfUrls: 0, ja4Ips: nullWindow ? 0 : 20,
              ja4Reqs: nullWindow ? 0 : undefined, fingerprint, unsampled: !variant.sampled,
              nullFingerprint: nullWindow,
            }),
          };
          const files = sumFiles.map((file) => ({ ...file, size: pair[file.key].byteLength }));
          const source = fixtureSource([], pair, { json: [], files: [] }, [fixturePage(files)]);
          const request = {
            ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
            enabled_log_fields: variant.detector
              ? ["timestamp", "ip", "ja4", "asn", "p_type"]
              : variant.bothEnabled ? ["ip", "ja3", "ja4"] : ["ip", fingerprint],
          };
          const result = await insightsFromRollup(request, [], source, signal);
          const card = result!.insights.find((item) => item.id === (variant.detector ?? "botnet_grouping"))!;
          return card;
        };
        expect(await run()).toMatchObject({ placeholder: true, items: [] });
        for (const variant of [{ missingSource: true }, { missingSketch: true }]) {
          expect(await run(variant)).toMatchObject({ placeholder: true, items: [] });
        }
        expect(await run({ sampled: true })).toMatchObject({ placeholder: true, items: [] });
        expect(await run({ disjoint: true })).toMatchObject({ placeholder: true, items: [] });
        expect(await run({ disjoint: true, truncatedBaseline: true })).toMatchObject({ placeholder: true, items: [] });
        expect(await run({ nullFingerprint: true })).toMatchObject({ placeholder: true, items: [] });
        for (const nullPeriod of ["baseline", "window"] as const) {
          expect(await run({ nullPeriod })).toMatchObject({ placeholder: true, items: [] });
        }
        if (fingerprint === "ja4") {
          for (const nullPeriod of ["baseline", "window"] as const) {
            expect(await run({ nullPeriod, detector: "residential_fingerprint_dispersion" }))
              .toMatchObject({ placeholder: true, items: [] });
          }
        }
        expect(await run({ bothEnabled: true })).toMatchObject({ placeholder: true, items: [] });
      }
    } finally {
      vi.useRealTimers();
    }
  });

  const makeLegacyMixedHelper = () => {
    const END = Date.UTC(2030, 0, 2, 2, 0, 0);
    const W0 = END - 2 * HOUR;
    const W1 = END - HOUR;
    const buildBuf = async (opts: {
      fromMs: number;
      toMs: number;
      ja4Ips: number;
      ja4Reqs: number;
      includeBotnetSketch: boolean;
      includeShieldRoutes: boolean;
      shieldReqs: number;
    }) => {
      const ja4Hll = new Hll();
      for (let i = 0; i < opts.ja4Ips; i++) ja4Hll.add(`192.0.2.${i}`);
      const shieldHist = new Histogram();
      shieldHist.add(50_000);
      const rows = [
        { bundle: "dim_totals", bucket: null, field: "!sampling:unsampled_v2", value: "ins_source", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, ost_total_count: null, ost_5xx_count: null, overhead_hist: null },
        { bundle: "dims", bucket: null, field: "proto", value: "HTTP/2", truncated: false, count: 60, requests: 60, errors: 0, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "proto", value: "dims", truncated: false, count: null, requests: 60, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "city", value: "dims", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "oip", value: "dims", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "url", value: "ins_url", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "url", value: "urls", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "city", value: "ins_lat", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "pop", value: "ins_lat", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "asn", value: "ins_asn", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "ip", value: "ins_ip", truncated: false, count: null, requests: 0, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "dim_totals", bucket: null, field: "ip_win", value: "ins_ip", truncated: false, count: null, requests: 60, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        { bundle: "all_fields", bucket: opts.fromMs, field: "ja4", value: "t13d_spike", truncated: null, count: opts.ja4Reqs, requests: null, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
        ...(opts.includeBotnetSketch ? [
          { bundle: "field_ip_totals", bucket: opts.fromMs, field: "ja4", value: null, truncated: null, count: opts.ja4Ips, requests: null, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
          { bundle: "field_ip_totals", bucket: opts.fromMs, field: "ja3", value: null, truncated: null, count: 0, requests: null, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
          { bundle: "all_fields_ip", bucket: opts.fromMs, field: "ja4", value: "t13d_spike", truncated: null, count: opts.ja4Reqs, requests: null, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: ja4Hll.toBytes(), overhead_hist: null },
        ] : []),
        ...(opts.includeShieldRoutes ? [
          { bundle: "dim_totals", bucket: null, field: "route", value: "shield_routes", truncated: false, count: null, requests: opts.shieldReqs, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: null },
          ...(opts.shieldReqs > 0 ? [
            { bundle: "shield_routes", bucket: opts.fromMs, field: "route", value: JSON.stringify(["SJC", "IAD"]), truncated: null, count: opts.shieldReqs, requests: opts.shieldReqs, errors: null, auth_attempts: null, ip_total_reqs: null, auth_path_sketch: null, not_found_path_sketch: null, ip_sketch: null, overhead_hist: shieldHist.toBytes() },
          ] : []),
        ] : []),
      ];
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
          { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
          { name: "errors", type: "INT64", data: rows.map((r) => (r.errors == null ? null : BigInt(r.errors))) },
          { name: "auth_attempts", type: "INT64", data: rows.map((r) => r.auth_attempts) },
          { name: "ip_total_reqs", type: "INT64", data: rows.map((r) => r.ip_total_reqs) },
          { name: "auth_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.auth_path_sketch) },
          { name: "not_found_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.not_found_path_sketch) },
          { name: "ip_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.ip_sketch) },
          { name: "overhead_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.overhead_hist) },
        ],
      });
    };
    const runWithWindow = async (winOpts: { ja4Ips: number; ja4Reqs: number; shieldReqs: number }) => {
      const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n60-h1.parquet";
      const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n60-h2.parquet";
      const bufs = {
        [bKey]: await buildBuf({ fromMs: W0, toMs: W1, ja4Ips: 0, ja4Reqs: 4, includeBotnetSketch: false, includeShieldRoutes: false, shieldReqs: 0 }),
        [wKey]: await buildBuf({ fromMs: W1, toMs: END, ...winOpts, includeBotnetSketch: true, includeShieldRoutes: true }),
      };
      const sumFiles = [
        { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bufs[bKey].byteLength, rows: 60, kind: "hour" as const, sources: 1 },
        { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: bufs[wKey].byteLength, rows: 60, kind: "hour" as const, sources: 1 },
      ];
      const src = fixtureSource([], bufs, { json: [], files: [] }, [fixturePage(sumFiles)]);
      vi.useFakeTimers({ toFake: ["Date"], now: END });
      try {
        return (await insightsFromRollup(
          withSettings({ ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString() }),
          [],
          src,
          signal,
        ))!;
      } finally {
        vi.useRealTimers();
      }
    };
    return runWithWindow;
  };

  const legacyMixedDeferred = [
    "error_spikes", "botnet_grouping", "low_and_slow", "credential_enumeration", "content_discovery",
    "city_surges", "city_error_spikes", "city_latency_regressions", "new_city_traffic", "new_country_traffic",
    "latency_regression", "asn_concentration", "proxy_surge", "ua_monoculture", "request_size_anomaly",
    "cache_ttl_mismatch", "waf_signal_spikes", "network_asn_health", "region_latency",
    "repeated_patterns", "repeated_patterns_fp", "new_probe_urls", "cipher_spread", "impossible_distance",
    "connection_abuse", "origin_latency_spike", "origin_error_rate", "origin_retries", "origin_ip_failure",
    "cache_collapse", "cacheability_regression", "tail_latency", "image_optimization_opportunities",
    "asn_metro_performance", "referer_monoculture", "method_drift", "new_asn_traffic", "asn_hosting_shift",
    "metro_delivery_degradation", "connection_type_mix", "pop_latency_regression", "http3_fallback",
    "cache_hit_cliff", "payload_compression_regression", "session_harvesting", "timeout_split",
    "crawler_disparity", "orphaned_deep_crawl", "residential_fingerprint_dispersion",
    "vary_fragmentation", "ddos_detection_events", "fastly_error_spike",
  ];

  it("defers botnet and preserves the shield schema fallback when source provenance is unavailable", async () => {
    const res = await makeLegacyMixedHelper()({ ja4Ips: 2, ja4Reqs: 4, shieldReqs: 0 });
    expect(res.deferred_detectors).toEqual(legacyMixedDeferred);
    expect((res as { unevaluated_detectors?: unknown }).unevaluated_detectors).toEqual([
      { id: "shield_path_degradation", reason: "summary_schema" },
    ]);
    expect(res.insights.find((c) => c.id === "botnet_grouping")).toMatchObject({ placeholder: true });
    expect(res.insights.find((c) => c.id === "shield_path_degradation")?.not_evaluated)
      .toEqual({ reason: "summary_schema" });
  });

  it("defers botnet but marks shield summary_schema when the baseline lacks fields", async () => {
    const res = await makeLegacyMixedHelper()({ ja4Ips: 20, ja4Reqs: 30, shieldReqs: 10 });
    expect(res.deferred_detectors).toEqual(legacyMixedDeferred);
    expect((res as { unevaluated_detectors?: unknown }).unevaluated_detectors).toEqual([
      { id: "shield_path_degradation", reason: "summary_schema" },
    ]);
    expect(res.insights.find((c) => c.id === "botnet_grouping")).toMatchObject({ placeholder: true, items: [] });
    for (const id of ["shield_path_degradation"]) {
      const card = res.insights.find((c) => c.id === id)!;
      expect(card.severity, id).toBe("info");
      expect(card.placeholder, id).toBe(false);
      expect(card.items, id).toEqual([]);
      expect((card as { not_evaluated?: unknown }).not_evaluated, id).toEqual({ reason: "summary_schema" });
    }
  });

  it("persists and reloads the merged baseline Rollup in derived cache on warm reloads with zero summary reads", async () => {
    const startMs = T0;
    const endMs = T0 + 2 * HOUR;
    const allBuffers = { ...BUFFERS };
    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const makeSource = (cacheScope: string) => {
      const rawSrc = fixtureSource([fixturePage(RAW)], allBuffers, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
      const proj = projectingSource(rawSrc, allBuffers);
      return Object.assign(proj, {
        cacheScope,
        async readDerivedFile(key: string, identity: string) {
          const hit = sharedDerived.get(`${key}|${identity}`);
          return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
        },
        async writeDerivedFile(key: string, identity: string, bytes: ArrayBuffer, meta: string) {
          sharedDerived.set(`${key}|${identity}`, { bytes: bytes.slice(0), meta });
        },
      });
    };

    vi.useFakeTimers({ toFake: ["Date"], now: endMs });
    try {
      const req = {
        service_id: "example",
        window_size_hrs: 1,
        baseline_hours: 1,
        clamp_end: new Date(endMs).toISOString(),
        earliest_log_at: new Date(startMs).toISOString(),
      };
      const coldSource = makeSource("warm-reload-scope");
      const coldBaseline = await insightsBaselineFromRollup(req, [], coldSource, signal);
      expect(coldBaseline).not.toBeNull();
      expect(coldSource.ranges.length + coldSource.log.files.length).toBeGreaterThan(0);
      await flushIdleWrites();

      // Simulate full reload: drop in-memory rollup caches and keep only the merged insights-baseline derived entry.
      clearRollupQueryCache();
      vi.advanceTimersByTime(35_000);
      const baselineEntries = [...sharedDerived.entries()].filter(([k]) => k.includes("insights-baseline"));
      expect(baselineEntries).toHaveLength(1);
      sharedDerived.clear();
      for (const [k, v] of baselineEntries) {
        sharedDerived.set(k.replace(`|${INSIGHTS_BASELINE_RESIDUAL.id}-p2-5`, ""), v);
      }
      const staleSource = makeSource("warm-reload-scope");
      const refreshedBaseline = await insightsBaselineFromRollup(req, [], staleSource, signal);
      expect(refreshedBaseline).not.toBeNull();
      expect(staleSource.ranges.length + staleSource.log.files.length).toBeGreaterThan(0);

      clearRollupQueryCache();
      vi.advanceTimersByTime(35_000);
      sharedDerived.clear();
      for (const [k, v] of baselineEntries) sharedDerived.set(k, v);

      const warmSource = makeSource("warm-reload-scope");
      const warmBaseline = await insightsBaselineFromRollup(req, [], warmSource, signal);
      expect(warmBaseline).not.toBeNull();
      expect(warmBaseline!.dataFromMs).toBe(coldBaseline!.dataFromMs);
      expect(warmBaseline!.dataThroughMs).toBe(coldBaseline!.dataThroughMs);
      expect(warmSource.ranges).toEqual([]);
      expect(warmSource.log.files).toEqual([]);

      clearRollupQueryCache();
      vi.advanceTimersByTime(35_000);
      const warmPairSource = makeSource("warm-reload-scope");
      const baselineKeys = new Set(BASELINE_WINDOWS.map((f) => f.key));
      const fullRes = await insightsFromRollup(withSettings(req), [], warmPairSource, signal);
      expect(fullRes).not.toBeNull();
      const readKeys = [...warmPairSource.ranges, ...warmPairSource.log.files];
      expect(readKeys.some((k) => baselineKeys.has(k))).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("New Cloud Insights Detectors Logic", () => {
  const req = { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date("2026-11-20T00:00:00Z").toISOString() };
const defaultCtx = {
    now: new Date("2026-11-20T00:00:00Z"),
    availableColumns: new Set(["url", "status", "cache", "elapsed", "ttfb", "resp_bytes", "req_bytes", "ttl", "hits", "age", "oretries", "server_region", "req_header_bytes", "ottfb", "oconnect_ms", "asn", "ploss", "rtt_var", "retrans", "ip", "p_type", "resp_header_content_encoding"]),
    availableHistoryHours: 1,
    windowTotalRequests: 100,
    baselineTotalRequests: 100,
    urlAggregateRows: [],
    ipSecurityAggregateRows: [],
    asnAggregateRows: [],
    geoLatencyRows: [],
    scalarAggregateRows: [],
    dimensionAggregateRows: [],
    cityAggregateRows: [],
    wafSignalRows: [],
    originStatusRows: [],
    originIpRows: [],
    shieldRouteRows: [],
    ipSecurityRows: [],
    repeatedPatternsRows: [],
    repeatedPatternsFpRows: [],
  };

  it("cache_ttl_mismatch", async () => {
    const trigger = { url: "/a", ttl_w_cnt: 10, ttl_w_avg_ttl: 61, ttl_w_avg_hits: 1, ttl_w_avg_age: 10 };
    const noSample = { url: "/b", ttl_w_cnt: 9, ttl_w_avg_ttl: 61, ttl_w_avg_hits: 1, ttl_w_avg_age: 10 };
    const noFloor = { url: "/c", ttl_w_cnt: 10, ttl_w_avg_ttl: 60, ttl_w_avg_hits: 1, ttl_w_avg_age: 10 };
    const noHits = { url: "/d", ttl_w_cnt: 10, ttl_w_avg_ttl: 61, ttl_w_avg_hits: 2, ttl_w_avg_age: 10 };
    const env = await handleInsights(req, { ...defaultCtx, urlAggregateRows: [trigger, noSample, noFloor, noHits] });
    const items = env.insights.find((c) => c.id === "cache_ttl_mismatch")?.items ?? [];
    expect(items).toMatchObject([{ label: "/a", current_val: 1, baseline_val: null, unit: "avg hits" }]);
  });

  it("origin_retries", async () => {
    const trigger = { url: "/a", oret_w_cnt: 5, oret_w_avg: 2, oret_w_max: 3 };
    const noSample = { url: "/b", oret_w_cnt: 4, oret_w_avg: 2, oret_w_max: 3 };
    const env = await handleInsights(req, { ...defaultCtx, urlAggregateRows: [trigger, noSample] });
    const items = env.insights.find((c) => c.id === "origin_retries")?.items ?? [];
    expect(items).toMatchObject([{ label: "/a", current_val: 2 }]);
  });

  it("orders and limits retry findings by their two-decimal average with deterministic ties", async () => {
    const urlAggregateRows = Array.from({ length: 17 }, (_, i) => ({
      url: `/a${String(16 - i).padStart(2, "0")}`,
      oret_w_cnt: 8,
      oret_w_avg: 2.344,
      oret_w_max: 3,
    }));
    const env = await handleInsights(req, { ...defaultCtx, urlAggregateRows });
    const items = env.insights.find((card) => card.id === "origin_retries")!.items;
    expect(items.map((item) => item.label)).toEqual(
      Array.from({ length: 10 }, (_, i) => `/a${String(i).padStart(2, "0")}`),
    );
    expect(items.map((item) => item.current_val)).toEqual(Array(10).fill(2.34));
  });

  it("retains two decimal places for a fractional retry average", async () => {
    const env = await handleInsights(req, {
      ...defaultCtx,
      urlAggregateRows: [{ url: "/fractional", oret_w_cnt: 8, oret_w_avg: 1.125, oret_w_max: 2 }],
    });
    expect(env.insights.find((card) => card.id === "origin_retries")?.items)
      .toMatchObject([{ label: "/fractional", current_val: 1.12 }]);
  });

  it("breaks rounded retry ties in Unicode code-point order", async () => {
    const env = await handleInsights(req, {
      ...defaultCtx,
      urlAggregateRows: [
        { url: "/😀", oret_w_cnt: 8, oret_w_avg: 2.344, oret_w_max: 3 },
        { url: "/\ue000", oret_w_cnt: 8, oret_w_avg: 2.341, oret_w_max: 3 },
      ],
    });
    expect(env.insights.find((card) => card.id === "origin_retries")?.items.map((item) => item.label))
      .toEqual(["/\ue000", "/😀"]);
  });

  it("places empty URL before null when retry groups tie at the limit", async () => {
    const urlAggregateRows = [
      { url: null, oret_w_cnt: 5, oret_w_avg: 1, oret_w_max: 1 },
      { url: "", oret_w_cnt: 5, oret_w_avg: 1, oret_w_max: 2 },
      ...Array.from({ length: 9 }, (_, i) => ({ url: `/${i}`, oret_w_cnt: 5, oret_w_avg: 2, oret_w_max: 2 })),
    ];
    const env = await handleInsights(req, { ...defaultCtx, urlAggregateRows });
    const items = env.insights.find((card) => card.id === "origin_retries")!.items;
    expect(items).toHaveLength(10);
    expect(items[9].meta.filters).toEqual({ url: "" });
  });

  it("region_latency", async () => {
    const trigger = { dimension: "server_region", server_region: "US", w_lat_total: 5, b_lat_total: 20, w_p95: 1000, b_p95: 400 };
    const noFloor = { dimension: "server_region", server_region: "EU", w_lat_total: 5, b_lat_total: 20, w_p95: 500, b_p95: 400 };
    const noSample = { dimension: "server_region", server_region: "AP", w_lat_total: 4, b_lat_total: 20, w_p95: 1000, b_p95: 400 };
    const env = await handleInsights(req, { ...defaultCtx, geoLatencyRows: [trigger, noFloor, noSample] });
    const items = env.insights.find((c) => c.id === "region_latency")?.items ?? [];
    expect(items).toMatchObject([{ label: "US" }]);
  });

  it("origin_latency_spike", async () => {
    const trigger = { ottfb_w_cnt: 10, ottfb_b_cnt: 50, ottfb_w_p95: 2000, ottfb_b_p95: 500 };
    const noFloor = { ottfb_w_cnt: 10, ottfb_b_cnt: 50, ottfb_w_p95: 1400, ottfb_b_p95: 500 };
    const env = await handleInsights(req, { ...defaultCtx, scalarAggregateRows: [trigger, noFloor] });
    const items = env.insights.find((c) => c.id === "origin_latency_spike")?.items ?? [];
    expect(items).toMatchObject([{ label: "All origins" }]);
  });

  describe("timeout_split", () => {
    const ms = (value: number) => value * 1000;
    const row = (overrides: Record<string, number> = {}) => ({
      oconnect_w_cnt: 50,
      oconnect_b_cnt: 100,
      oconnect_ms_w_p95: ms(300),
      oconnect_ms_b_p95: ms(100),
      read_ms_w_p95: ms(50),
      read_ms_b_p95: ms(50),
      ...overrides,
    });
    const split = async (scalar: Record<string, number>) => {
      const env = await handleInsights(req, { ...defaultCtx, scalarAggregateRows: [scalar] });
      return env.insights.find((c) => c.id === "timeout_split")?.items ?? [];
    };

    it("needs 50 window and 100 baseline samples", async () => {
      expect(await split(row())).toHaveLength(1);
      expect(await split(row({ oconnect_w_cnt: 49 }))).toEqual([]);
      expect(await split(row({ oconnect_b_cnt: 99 }))).toEqual([]);
    });

    it("needs a 50 ms connect or 100 ms read regression", async () => {
      expect(await split(row({ oconnect_ms_w_p95: ms(2), oconnect_ms_b_p95: ms(0.5) }))).toEqual([]);
      expect(await split(row({ oconnect_ms_w_p95: ms(99.9), oconnect_ms_b_p95: ms(50) }))).toEqual([]);
      expect(await split(row({ oconnect_ms_w_p95: ms(100), oconnect_ms_b_p95: ms(50) })))
        .toMatchObject([{ label: "Origin connect P95", current_val: 100, baseline_val: 50 }]);
      const readOnly = { oconnect_ms_w_p95: ms(50), oconnect_ms_b_p95: ms(50), read_ms_b_p95: ms(100) };
      expect(await split(row({ ...readOnly, read_ms_w_p95: ms(199.9) }))).toEqual([]);
      expect(await split(row({ ...readOnly, read_ms_w_p95: ms(200) })))
        .toMatchObject([{ label: "Origin read P95", current_val: 200, baseline_val: 100 }]);
      expect(await split(row({ oconnect_ms_w_p95: ms(60), oconnect_ms_b_p95: 0 })))
        .toMatchObject([{ label: "Origin connect P95", baseline_val: 0, severity: "warning" }]);
    });

    it("reports one item for the phase with the larger regression, connect on a tie", async () => {
      expect(await split(row({ oconnect_ms_w_p95: ms(200), oconnect_ms_b_p95: ms(50), read_ms_w_p95: ms(600), read_ms_b_p95: ms(200) })))
        .toEqual([expect.objectContaining({
          label: "Origin read P95",
          current_val: 600,
          baseline_val: 200,
          unit: "ms (P95)",
          severity: "critical",
          meta: {
            phase: "read",
            connect_p95_ms: 200,
            baseline_connect_p95_ms: 50,
            read_p95_ms: 600,
            baseline_read_p95_ms: 200,
            window_requests: 50,
          },
        })]);
      expect(await split(row({ oconnect_ms_w_p95: ms(250), oconnect_ms_b_p95: ms(100), read_ms_w_p95: ms(300), read_ms_b_p95: ms(150) })))
        .toEqual([expect.objectContaining({ label: "Origin connect P95", meta: expect.objectContaining({ phase: "connect" }) })]);
    });

    it("is critical from 3x the baseline", async () => {
      expect(await split(row())).toMatchObject([{ severity: "critical" }]);
      expect(await split(row({ oconnect_ms_w_p95: ms(299.9) }))).toMatchObject([{ severity: "warning" }]);
    });
  });

  it("payload_compression_regression", async () => {
    const trigger = { url: "/a", pcr_w_total: 10, pcr_b_total: 50, pcr_w_uncomp: 6, pcr_b_uncomp: 1 };
    const noFloor = { url: "/b", pcr_w_total: 10, pcr_b_total: 50, pcr_w_uncomp: 4, pcr_b_uncomp: 1 };
    const env = await handleInsights(req, { ...defaultCtx, urlAggregateRows: [trigger, noFloor] });
    const items = env.insights.find((c) => c.id === "payload_compression_regression")?.items ?? [];
    expect(items).toMatchObject([{ label: "/a" }]);
  });

  it("request_size_anomaly", async () => {
    const trigger = { ip: "1.1.1.1", w_total: 10, b_total: 50, rsa_w_avg: 8192, rsa_b_avg: 1024 };
    const noFloor = { ip: "1.1.1.2", w_total: 10, b_total: 50, rsa_w_avg: 4096, rsa_b_avg: 1024 };
    const env = await handleInsights(req, { ...defaultCtx, ipSecurityRows: [trigger, noFloor] });
    const items = env.insights.find((c) => c.id === "request_size_anomaly")?.items ?? [];
    expect(items).toMatchObject([{ label: "1.1.1.1" }]);
  });

  it("network_asn_health", async () => {
    const triggerPloss = { asn: "123", w_cnt: 10, b_cnt: 50, w_ploss_sum: 0.1 * 10, w_ploss_count: 10, b_ploss_sum: 0.01 * 50, b_ploss_count: 50 };
    const noFloor = { asn: "124", w_cnt: 10, b_cnt: 50, w_ploss_sum: 0.02 * 10, w_ploss_count: 10, b_ploss_sum: 0.01 * 50, b_ploss_count: 50 };
    const env = await handleInsights(req, { ...defaultCtx, asnAggregateRows: [triggerPloss, noFloor] });
    const items = env.insights.find((c) => c.id === "network_asn_health")?.items ?? [];
    expect(items).toMatchObject([{ label: "AS123" }]);
  });

  it("rawDetectorsRuledOut rules out quiet windows and keeps candidate windows deferred", () => {
    const mkRollup = (total: number, overrides: Partial<Rollup> = {}): Rollup => ({
      dims: new Map([["proto", new Map([["h2", { ...emptyAgg(), requests: total }]])]]),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map(),
      truncated: new Set(),
      groups: new Map(),
      present: new Set([
        ...[...(overrides.fields?.keys() ?? [])].map((field) => `ins_source/${field}`),
      ]),
      ...overrides,
    });
    const quiet = rawDetectorsRuledOut(mkRollup(1), mkRollup(0), "ja4");
    expect([...quiet].sort()).toEqual([
      "asn_metro_performance",
      "cache_ttl_mismatch",
      "connection_abuse",
      "connection_type_mix",
      "crawler_disparity",
      "impossible_distance",
      "low_and_slow",
      "metro_delivery_degradation",
      "origin_retries",
      "orphaned_deep_crawl",
      "repeated_patterns",
      "repeated_patterns_fp",
      "residential_fingerprint_dispersion",
      "session_harvesting",
      "stale_browser_version",
    ]);

    const busy = rawDetectorsRuledOut(
      mkRollup(600, {
        fields: new Map([
          ["ip", new Map([["198.51.100.1", 60]])],
          ["ja4", new Map([["t13_fp", 40]])],
          ["asn", new Map([["1", 20], ["2", 10], ["3", 10], ["4", 10], ["5", 10]])],
          ["country", new Map([["US", 25]])],
          ["metro", new Map([["501", 25]])],
          ["c_type", new Map([["broadband", 25]])],
          ["ua", new Map([
            ["Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36", 500],
            ["GPTBot/1.0", 60],
          ])],
        ]),
        groups: new Map([[
          "ins_url",
          new Map([["url", new Map([
            ["/.env", { ...emptyAgg(), requests: 10 }],
            ["/img/hero.jpg", { ...emptyAgg(), requests: 5 }],
            ...Array.from({ length: 10 }, (_, i) => [`/a/b/${i}`, { ...emptyAgg(), requests: 6 }] as const),
          ])]]),
        ]]),
      }),
      mkRollup(100, {
        fields: new Map([["metro", new Map([["501", 60]])]]),
        groups: new Map([["ins_url", new Map([["url", new Map([["/home", { ...emptyAgg(), requests: 100 }]])]])]]),
      }),
      "ja4",
    );
    expect([...busy]).toEqual([]);

    const lowMetroAndCtype = rawDetectorsRuledOut(
      mkRollup(600, {
        fields: new Map([
          ["ip", new Map([["198.51.100.1", 60]])],
          ["ja4", new Map([["t13_fp", 40]])],
          ["asn", new Map([["1", 20], ["2", 10], ["3", 10], ["4", 10], ["5", 10]])],
          ["country", new Map([["US", 25]])],
          ["metro", new Map([["501", 5]])],
          ["c_type", new Map([["broadband", 5]])],
          ["ua", new Map([
            ["Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36", 500],
            ["GPTBot/1.0", 60],
          ])],
        ]),
        groups: new Map([[
          "ins_url",
          new Map([["url", new Map([
            ["/.env", { ...emptyAgg(), requests: 10 }],
            ["/img/hero.jpg", { ...emptyAgg(), requests: 5 }],
            ...Array.from({ length: 10 }, (_, i) => [`/a/b/${i}`, { ...emptyAgg(), requests: 6 }] as const),
          ])]]),
        ]]),
      }),
      mkRollup(100, {
        fields: new Map([["metro", new Map([["501", 60]])]]),
        groups: new Map([["ins_url", new Map([["url", new Map([["/home", { ...emptyAgg(), requests: 100 }]])]])]]),
      }),
      "ja4",
    );
    expect([...lowMetroAndCtype].sort()).toEqual([
      "asn_metro_performance",
      "connection_type_mix",
      "metro_delivery_degradation",
    ]);
  });

  it("uses edge_sid natively for session_harvesting and marks it unavailable when omitted in insightsFromRollup", async () => {
    const src = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
    const fields = [...new Set(INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields))];
    expect(fields).toContain("edge_sid");
    expect(fields).not.toContain("cookie_session");
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const res = await insightsFromRollup({ ...body, enabled_log_fields: fields }, [], src, signal);
      expect(res).not.toBeNull();
      expect(res!.unavailable_detectors.map((d) => d.id)).not.toContain("session_harvesting");
      expect(res!.insights.some((c) => c.id === "session_harvesting")).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it("uses narrower INSIGHTS_BASELINE_SUMMARY_SPEC without dropping any baseline signals", async () => {
    expect([...(INSIGHTS_BASELINE_SUMMARY_SPEC.fields?.get("dims") ?? [])].sort()).toEqual(["city", "proto"]);
    expect(INSIGHTS_BASELINE_SUMMARY_SPEC.columns.has("auth_attempts")).toBe(false);
    expect(INSIGHTS_BASELINE_SUMMARY_SPEC.columns.has("ip_total_reqs")).toBe(false);
    expect(INSIGHTS_BASELINE_SUMMARY_SPEC.columns.has("ost_5xx_count")).toBe(false);
    expect(INSIGHTS_BASELINE_SUMMARY_SPEC.columns.has("ost_total_count")).toBe(false);
    expect([...(INSIGHTS_BASELINE_SUMMARY_SPEC.only.get("resp_bytes_sum") ?? [])]).toEqual(["crawler_ua"]);
    expect(INSIGHTS_BASELINE_SUMMARY_SPEC.columns.has("auth_path_sketch")).toBe(true);
    expect(INSIGHTS_BASELINE_SUMMARY_SPEC.columns.has("not_found_path_sketch")).toBe(true);

    const srcFull = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
    const srcOpt = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(fixtureFiles("window"))]);
    const fields = [...new Set(INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields))];
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    try {
      const fullRes = await insightsFromRollup({ ...body, enabled_log_fields: fields }, [], srcFull, signal, null);
      const optRes = await insightsFromRollup({ ...body, enabled_log_fields: fields }, [], srcOpt, signal);
      expect(optRes).toEqual(fullRes);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("P2-5 summary-backed Insights detectors", () => {
  const END = Date.UTC(2030, 0, 2, 2, 0, 0);
  const W0 = END - 2 * HOUR;
  const W1 = END - HOUR;
  const makeHll = (vals: string[]) => {
    const h = new Hll();
    for (const v of vals) h.add(v);
    return h.toBytes();
  };
  const makeHist = (vals: number[]) => {
    const h = new Histogram();
    for (const v of vals) h.add(v);
    return h.toBytes();
  };

  type SummaryRow = {
    bundle: string;
    bucket: number | null;
    field: string;
    value: string | null;
    truncated?: boolean | null;
    count?: number | null;
    requests?: number | null;
    errors?: number | null;
    elapsed_sum?: number | null;
    elapsed_count?: number | null;
    elapsed_hist?: Uint8Array | null;
    resp_bytes_sum?: number;
    ploss_sum?: number;
    ploss_count?: number;
    overhead_hist?: Uint8Array | null;
    auth_path_sketch?: Uint8Array | null;
    not_found_path_sketch?: Uint8Array | null;
    ip_sketch?: Uint8Array | null;
    auth_attempts?: number | null;
    ip_total_reqs?: number | null;
    ost_total_count?: number | null;
    ost_5xx_count?: number | null;
    status_5xx?: number | null;
    hit_requests?: number | null;
    miss_requests?: number | null;
    pass_requests?: number | null;
  };

  const writeSummaryParquet = (rows: SummaryRow[]) => {
    const start = rows.find((row) => row.bucket != null)?.bucket ?? 0;
    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "INT64", data: rows.map((r) => BigInt(r.bucket ?? start)) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated ?? null) },
        { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
        { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
        { name: "errors", type: "INT64", data: rows.map((r) => (r.errors == null ? null : BigInt(r.errors))) },
        { name: "elapsed_sum", type: "DOUBLE", data: rows.map((r) => r.elapsed_sum ?? null) },
        { name: "elapsed_count", type: "INT64", data: rows.map((r) => (r.elapsed_count == null ? null : BigInt(r.elapsed_count))) },
        { name: "elapsed_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.elapsed_hist ?? null) },
        { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => r.resp_bytes_sum == null ? null : BigInt(r.resp_bytes_sum)) },
        { name: "ploss_sum", type: "DOUBLE", data: rows.map((r) => r.ploss_sum ?? null) },
        { name: "ploss_count", type: "INT64", data: rows.map((r) => r.ploss_count == null ? null : BigInt(r.ploss_count)) },
        { name: "overhead_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.overhead_hist ?? null) },
        { name: "auth_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.auth_path_sketch ?? null) },
        { name: "not_found_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.not_found_path_sketch ?? null) },
        { name: "ip_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.ip_sketch ?? null) },
        { name: "auth_attempts", type: "INT64", data: rows.map((r) => (r.auth_attempts == null ? null : BigInt(r.auth_attempts))) },
        { name: "ip_total_reqs", type: "INT64", data: rows.map((r) => (r.ip_total_reqs == null ? null : BigInt(r.ip_total_reqs))) },
        { name: "ost_total_count", type: "INT64", data: rows.map((r) => (r.ost_total_count == null ? null : BigInt(r.ost_total_count))) },
        { name: "ost_5xx_count", type: "INT64", data: rows.map((r) => (r.ost_5xx_count == null ? null : BigInt(r.ost_5xx_count))) },
        { name: "status_5xx", type: "INT64", data: rows.map((r) => (r.status_5xx == null ? null : BigInt(r.status_5xx))) },
        { name: "hit_requests", type: "INT64", data: rows.map((r) => (r.hit_requests == null ? null : BigInt(r.hit_requests))) },
        { name: "miss_requests", type: "INT64", data: rows.map((r) => (r.miss_requests == null ? null : BigInt(r.miss_requests))) },
        { name: "pass_requests", type: "INT64", data: rows.map((r) => (r.pass_requests == null ? null : BigInt(r.pass_requests))) },
      ],
    });

  };

  const basePresenceRows = (totalReqs: number, truncFlags: { insUrl?: boolean; ipSh?: boolean } = {}): SummaryRow[] => [
    { bundle: "dim_totals", bucket: null, field: "!sampling:unsampled_v2", value: "ins_source" },
    { bundle: "dim_totals", bucket: null, field: "!status:positive_v1", value: "ins_source" },
    { bundle: "dim_totals", bucket: null, field: "!probe_url:errors_v1", value: "ins_source" },
    ...fullCoverageFields.map((field) => ({ bundle: "dim_totals", bucket: null, field, value: "ins_source" })),
    { bundle: "dims", bucket: null, field: "proto", value: "HTTP/2", requests: totalReqs, errors: 0 },
    { bundle: "dim_totals", bucket: null, field: "proto", value: "dims", truncated: false, requests: totalReqs },
    { bundle: "dim_totals", bucket: null, field: "city", value: "dims", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "oip", value: "dims", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "url", value: "ins_url", truncated: Boolean(truncFlags.insUrl), requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "url", value: "urls", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "city", value: "ins_lat", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "pop", value: "ins_lat", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "asn", value: "ins_asn", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "route", value: "shield_routes", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "ip", value: "ins_ip", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "ip_win", value: "ins_ip", truncated: false, requests: totalReqs },
    { bundle: "dim_totals", bucket: null, field: "stale_browser", value: "ins_ip", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "ip_ls", value: "ins_ip", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "ip_odc", value: "ins_ip", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "ip_ca", value: "ins_ip", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "ip_sh", value: "ins_ip", truncated: Boolean(truncFlags.ipSh), requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "rfd_ja4", value: "ins_ip", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "rfd_ja3", value: "ins_ip", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "metro_dr", value: "ins_lat", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "asn_metro", value: "ins_lat", truncated: false, requests: 0 },
    { bundle: "dim_totals", bucket: null, field: "c_type_mix", value: "ins_asn", truncated: false, requests: 0 },
    { bundle: "field_ip_totals", bucket: null, field: "_ref_stem", value: null, count: 0 },
    { bundle: "field_ip_totals", bucket: null, field: "ja4", value: null, count: 0 },
    { bundle: "field_ip_totals", bucket: null, field: "ja3", value: null, count: 0 },
  ];

  const exactConnectionMix: SummaryRow = {
    bundle: "dim_totals", bucket: null, field: "!c_type_mix:exact_v1", value: "ins_source",
  };
  const exactStaleBrowser: SummaryRow = {
    bundle: "dim_totals", bucket: null, field: "!stale_browser:exact_v1", value: "ins_source",
  };

  it.each(["cut IP window", "quiet fingerprint", "missing fingerprint", "partial fingerprint", "short history"])(
    "respects the evidence for each summary detector: %s", async (scenario) => {
      const buffers: Record<string, ArrayBuffer> = {};
      const files = [W0, W1].map((bucket, index) => {
        const key = `processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=0${index}-c1-n100-hproof${index}.parquet`;
        const rows = basePresenceRows(100).filter((row) =>
          row.field !== "is_shield" && row.field !== "rfd_ja4" && !(row.bundle === "field_ip_totals" && row.field === "ja4"));
        if (index && scenario === "cut IP window") {
          rows.find((row) => row.field === "ip_win")!.truncated = true;
          rows.push(
            { bundle: "ins_ip", bucket, field: "ip", value: "192.0.2.1", count: 30, errors: 20, requests: 50 },
            { bundle: "ins_ip", bucket, field: "ip_win", value: "192.0.2.1", count: 0, errors: 0, requests: 0, ip_total_reqs: 10 },
          );
        }
        if (scenario !== "missing fingerprint") {
          const requests = index && scenario === "partial fingerprint" ? 100 : 1;
          rows.push(
            { bundle: "dim_totals", bucket, field: "fp_cov", value: "ins_ip", truncated: false, requests },
            { bundle: "ins_ip", bucket, field: "fp_cov", value: "ja4", requests },
            { bundle: "field_totals", bucket, field: "ja4", value: null, count: requests, truncated: false },
            { bundle: "all_fields", bucket, field: "ja4", value: "browser", count: 1 },
          );
        }
        const bytes = writeSummaryParquet(rows);
        buffers[key] = bytes;
        return { key, start: new Date(bucket).toISOString(), end: new Date(bucket + HOUR).toISOString(),
          size: bytes.byteLength, rows: 100, kind: "hour" as const, sources: 1 };
      });
      const src = { ...fixtureSource([], buffers, { json: [], files: [] }, [fixturePage(files)]), cacheScope: scenario };
      vi.useFakeTimers({ toFake: ["Date"], now: END });
      const result = await insightsFromRollup(withSettings({
        ...body, baseline_hours: scenario === "short history" ? 2 : 1,
        clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
      }), [], src, signal).finally(() => vi.useRealTimers());
      const card = (id: string) => result!.insights.find((entry) => entry.id === id)!;
      if (scenario === "cut IP window") {
        expect(result!.deferred_detectors).toEqual(expect.arrayContaining(["content_discovery", "credential_enumeration"]));
      } else if (scenario === "short history") {
        expect(card("credential_enumeration").summary).toContain("1h available. Not evaluated.");
      } else {
        for (const id of ["repeated_patterns_fp", "impossible_distance", "residential_fingerprint_dispersion", "botnet_grouping"]) {
          expect(card(id), id).toMatchObject(scenario === "quiet fingerprint"
            ? { severity: "clean", items: [] } : { placeholder: true, items: [] });
        }
      }
    },
  );

  it.each(["complete", "missing one baseline day's connect evidence"] as const)(
    "evaluates a 24h window over 168h of daily summaries: %s",
    async (coverage) => {
      const ids = [
        "region_latency", "origin_latency_spike", "timeout_split", "network_asn_health",
        "crawler_disparity", "payload_compression_regression",
      ];
      const fields = [
        "timestamp", "server_region", "elapsed", "ottfb", "oconnect_ms", "asn", "ploss", "rtt_var",
        "retrans", "ua", "referer", "ip", "resp_bytes", "url", "status", "resp_header_content_encoding",
      ];
      const sources = [...fields, "!source_coverage:complete_v1", "!sampling:unsampled_v2", "!status:positive_v1"];
      const buffers: Record<string, ArrayBuffer> = {};
      const files = Array.from({ length: 8 }, (_, day) => {
        const start = Date.UTC(2025, 0, 1 + day);
        const window = day === 7;
        const crawlerRequests = window ? 5 : 1;
        const hist = (us: number) => makeHist(Array(10).fill(us));
        const rows: SummaryRow[] = [];
        for (let hour = 0; hour < 24; hour++) {
          const bucket = start + hour * HOUR;
          for (const field of sources) {
            if (day === 3 && coverage !== "complete" && field === "oconnect_ms") continue;
            rows.push({ bundle: "dim_totals", bucket, field, value: "ins_source", truncated: false });
          }
          const group = (bundle: string, field: string, value: string, requests: number, metrics: Partial<SummaryRow>) => {
            rows.push(
              { bundle: "dim_totals", bucket, field, value: bundle, truncated: false, requests },
              { bundle, bucket, field, value, requests, ...metrics },
            );
          };
          group("dims", "proto", "HTTP/2", 100, { resp_bytes_sum: 1_000_000 });
          group("ins_lat", "server_region", "EU", 10, { elapsed_count: 10, elapsed_hist: hist(window ? 900_000 : 150_000) });
          group("ins_lat", "ottfb", "all", 10, { elapsed_count: 10, elapsed_hist: hist(window ? 600_000 : 100_000) });
          group("ins_lat", "timeout_split", "connect", 10, { elapsed_count: 10, elapsed_hist: hist(window ? 180_000 : 20_000) });
          rows.push({ bundle: "ins_lat", bucket, field: "timeout_split", value: "read", elapsed_count: 10, elapsed_hist: hist(window ? 420_000 : 80_000) });
          group("ins_asn", "health", "64512", 100, { ploss_count: 100, ploss_sum: window ? 12 : 1 });
          group("ins_url", "pcr", "/app.js", 10, { count: window ? 8 : 1 });
          group("crawler_ua", "ua", "ExampleBot/1.0", crawlerRequests, { resp_bytes_sum: crawlerRequests * 20_000 });
          rows.push(
            { bundle: "field_totals", bucket, field: "asn", value: null, count: 100, truncated: false },
            { bundle: "all_fields", bucket, field: "asn", value: "64512", count: 100 },
            { bundle: "field_totals", bucket, field: "ua", value: null, count: crawlerRequests, truncated: false },
            { bundle: "all_fields", bucket, field: "ua", value: "ExampleBot/1.0", count: crawlerRequests },
            { bundle: "field_ip_totals", bucket, field: "_ref_stem", value: null, count: 1, truncated: false },
            { bundle: "all_fields_ip", bucket, field: "_ref_stem", value: "example", count: 1, ip_sketch: makeHll(["192.0.2.1"]) },
          );
        }
        const key = `processed/summary_bundle/request/year=2025/month=01/day=0${day + 1}/day_bundle=c24-n2400-h0000000000000001.parquet`;
        const bytes = writeSummaryParquet(rows);
        buffers[key] = bytes;
        return { key, start: new Date(start).toISOString(), end: new Date(start + 24 * HOUR).toISOString(),
          size: bytes.byteLength, rows: 2400, kind: "day" as const, sources: 24 };
      });
      const src = projectingSource(fixtureSource([], buffers, { json: [], files: [] }, [fixturePage(files)]), buffers);
      const request = {
        service_id: "example", enabled_log_fields: fields, earliest_log_at: files[0].start,
        window_size_hrs: 24, baseline_hours: 168, clamp_end: files[7].end,
      };
      const result = (await insightsFromRollup(request, [], src, signal))!;
      expect(result).toMatchObject({
        baseline_start: files[0].start, baseline_end: files[7].start,
        window_start: files[7].start, window_end: files[7].end, window_total_requests: 2400,
      });
      const raw = coverage === "complete" ? [] : ["timeout_split"];
      expect(result.deferred_detectors.filter((id) => ids.includes(id))).toEqual(raw);
      const card = (id: string) => result.insights.find((item) => item.id === id)!;
      expect(card("region_latency").items).toMatchObject([{ label: "EU", current_val: 900, baseline_val: 150 }]);
      expect(card("origin_latency_spike").items).toMatchObject([
        { unit: "ms P95", current_val: 600, baseline_val: 100, meta: { requests: 240 } },
      ]);
      if (coverage === "complete") {
        expect(card("timeout_split").items).toEqual([
          expect.objectContaining({
            label: "Origin read P95", current_val: 420, baseline_val: 80, unit: "ms (P95)", severity: "critical",
            meta: {
              phase: "read", connect_p95_ms: 180, baseline_connect_p95_ms: 20,
              read_p95_ms: 420, baseline_read_p95_ms: 80, window_requests: 240,
            },
          }),
        ]);
      } else {
        expect(card("timeout_split")).toMatchObject({ placeholder: true, items: [] });
      }
      expect(card("network_asn_health").items).toMatchObject([
        { unit: "% packet loss", current_val: 12, baseline_val: 1, meta: { asn: 64512, ploss_samples: 2400 } },
      ]);
      expect(card("crawler_disparity").items).toMatchObject([
        { current_val: 120, baseline_val: 168, meta: { referrals: 1, w_bytes: 2_400_000, bandwidth_share_pct: 10 } },
      ]);
      expect(card("payload_compression_regression").items).toMatchObject([
        { label: "/app.js", current_val: 80, baseline_val: 10, meta: { window_requests: 240, baseline_requests: 1680 } },
      ]);
      const baseline = (await insightsBaselineFromRollup(request, [], src, signal))!;
      const { rollup } = structuredClone(insightsBaselineRollup(baseline));
      const chunks = insightFollowUpChunks(ids, {
        deferred: insightsDeferredDetectors(rollup),
        schemaUnevaluated: insightsSchemaUnevaluatedDetectors(rollup),
      });
      expect(chunks.filter((chunk) => chunk.summaryCovered).flatMap((chunk) => chunk.ids).sort())
        .toEqual(ids.filter((id) => !raw.includes(id)).sort());
      expect(chunks.filter((chunk) => !chunk.summaryCovered).flatMap((chunk) => chunk.ids)).toEqual(raw);
      expect(src.log.json).toEqual([]);
      expect(src.log.summary).toHaveLength(1);
      expect(new Set([...src.log.files, ...src.ranges])).toEqual(new Set(files.map((file) => file.key)));
    },
  );

  it.each(["complete", "legacy baseline", "legacy window", "short join", "missing source", "missing histogram"])(
    "requires certified shield route counts in both ranges: %s", async (kind) => {
      const buffers: Record<string, ArrayBuffer> = {};
      const files = [W0, W1].map((bucket, index) => {
        const key = `processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=0${index}-c1-n100-hshield${index}.parquet`;
        const rows = basePresenceRows(100).filter((row) =>
          !(kind === "missing source" && index === 0 && row.value === "ins_source" && row.field === "prid"));
        rows.push(
          { bundle: "dim_totals", bucket, field: "!source_coverage:complete_v1", value: "ins_source" },
          { bundle: "dim_totals", bucket, field: "origin", value: "series5", truncated: false },
          { bundle: "series5", bucket, field: "origin", value: "false", requests: kind === "short join" && index ? 7 : 6 },
          { bundle: "shield_routes", bucket, field: "route", value: '["IAD","DCA"]', requests: 6,
            overhead_hist: kind === "missing histogram" && index ? null : makeHist(Array(6).fill(index ? 100_000 : 20_000)) },
        );
        if (kind !== (index ? "legacy window" : "legacy baseline")) {
          rows.push({ bundle: "dim_totals", bucket, field: SHIELD_ROUTE_PROOF.split("/")[1], value: "shield_routes", truncated: false });
        }
        const bytes = writeSummaryParquet(rows);
        buffers[key] = bytes;
        return { key, start: new Date(bucket).toISOString(), end: new Date(bucket + HOUR).toISOString(),
          size: bytes.byteLength, rows: 100, kind: "hour" as const, sources: 1 };
      });
      const src = fixtureSource([], buffers, { json: [], files: [] }, [fixturePage(files)]);
      vi.useFakeTimers({ toFake: ["Date"], now: END });
      const result = await insightsFromRollup(withSettings({
        ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
      }), [], src, signal).finally(() => vi.useRealTimers());
      const card = result!.insights.find((entry) => entry.id === "shield_path_degradation")!;
      if (kind === "complete") expect(card.items).toMatchObject([{ label: "IAD → DCA", current_val: 100, baseline_val: 20 }]);
      else expect(card).toMatchObject({ items: [], not_evaluated: { reason: "summary_schema" } });
    },
  );

  it("carries generated coverage requirements past quiet bounds without disabling independent bounds", async () => {
    const contracts = [
      GENERATED_INSIGHT_SUMMARY_CONTRACT.stale_browser_version,
      GENERATED_INSIGHT_SUMMARY_CONTRACT.orphaned_deep_crawl,
    ];
    for (const contract of contracts) Object.assign(contract, { retain_if_missing: "coverage" });
    const make = () => basePresenceRows(1).filter((row) =>
      !(row.value === "ins_ip" && (row.field === "stale_browser" || row.field === "ip_odc")),
    );
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n1-hgenericb.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n1-hgenericw.parquet";
    const bBuf = writeSummaryParquet(make());
    const wBuf = writeSummaryParquet(make());
    const files = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 1, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 1, kind: "hour" as const, sources: 1 },
    ];
    const src = fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]);
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    try {
      const result = await insightsFromRollup(withSettings({
        ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
      }), [], src, signal);
      expect.soft(result!.deferred_detectors).toContain("stale_browser_version");
      expect.soft(result!.deferred_detectors).toContain("orphaned_deep_crawl");
      expect(result!.deferred_detectors).not.toContain("crawler_disparity");
    } finally {
      for (const contract of contracts) Reflect.deleteProperty(contract, "retain_if_missing");
      vi.useRealTimers();
    }
  });

  it.each([
    ["complete", false],
    ["legacy baseline", true],
    ["legacy window", true],
    ["cut baseline", true],
    ["cut window", true],
    ["missing URL source", true],
    ["missing positive status", true],
    ["unknown sampling", true],
  ])("requires complete probe URL proof: %s", async (kind, deferred) => {
    const make = (timestamp: number, baseline: boolean): SummaryRow[] => [
      ...basePresenceRows(100, { insUrl: kind === (baseline ? "cut baseline" : "cut window") })
        .filter((row) =>
          !(row.field === "!probe_url:errors_v1" && kind === (baseline ? "legacy baseline" : "legacy window"))
          && !(baseline && kind === "missing URL source" && row.field === "url" && row.value === "ins_source")
          && !(!baseline && kind === "missing positive status" && row.field === "!status:positive_v1")
          && !(!baseline && kind === "unknown sampling" && row.field === "!sampling:unsampled_v2"),
        ),
      ...baseline ? [] : [
        { bundle: "ins_url", bucket: timestamp, field: "url", value: "/.env", requests: 5, errors: 3, status_5xx: 1 },
        { bundle: "ins_url", bucket: timestamp, field: "url", value: "/.git", requests: 4, errors: 0, status_5xx: 0 },
      ],
    ];
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n100-hprobeb.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n100-hprobew.parquet";
    const bBuf = writeSummaryParquet(make(W0, true));
    const wBuf = writeSummaryParquet(make(W1, false));
    const files = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
    ];
    const src = fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]);
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    try {
      const result = await insightsFromRollup(withSettings({
        ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
      }), [], src, signal);
      expect(result!.deferred_detectors.includes("new_probe_urls")).toBe(deferred);
      if (!deferred) {
        expect(result!.insights.find((card) => card.id === "new_probe_urls")!.items).toMatchObject([
          { label: "/.env", current_val: 5, severity: "critical", meta: { error_pct: 60 } },
          { label: "/.git", current_val: 4, severity: "warning", meta: { error_pct: 0 } },
        ]);
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it.each(["complete", "cut baseline", "cut window", "legacy baseline", "unknown baseline sampling"])(
    "handles %s low-and-slow summary coverage honestly",
    async (kind) => {
      const make = (timestamp: number, baseline: boolean): SummaryRow[] => [
        ...basePresenceRows(100).filter((row) =>
          !(baseline && kind === "legacy baseline" && row.value === "ins_source" && row.field === "url")
          && !(baseline && kind === "unknown baseline sampling" && row.field === "!sampling:unsampled_v2"),
        ).map((row) => row.value === "ins_ip" && row.field === "ip_ls"
          ? { ...row, truncated: kind === (baseline ? "cut baseline" : "cut window") }
          : row),
        { bundle: "ins_ip", bucket: timestamp, field: "ip_ls", value: "192.0.2.1", requests: 3,
          auth_path_sketch: makeHll(baseline ? ["/.env", "/.git/config"] : ["/wp-admin", "/admin"]),
          elapsed_hist: makeHist([timestamp / 1000 + 100, timestamp / 1000 + 300]) },
      ];
      const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n100-hlsb.parquet";
      const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n100-hlsw.parquet";
      const bBuf = writeSummaryParquet(make(W0, true));
      const wBuf = writeSummaryParquet(make(W1, false));
      const files = [
        { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
        { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
      ];
      const src = { ...fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]),
        cacheScope: `low-and-slow-${kind}` };
      vi.useFakeTimers({ toFake: ["Date"], now: END });
      try {
        const result = await insightsFromRollup(withSettings({
          ...body, mask_ips: false, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
        }), [], src, signal);
        const card = result!.insights.find((item) => item.id === "low_and_slow");
        if (kind === "complete") {
          expect(card?.items).toMatchObject([{ label: "192.0.2.1", current_val: 4 }]);
          expect(result!.deferred_detectors).not.toContain("low_and_slow");
        } else {
          expect(card).toMatchObject({ placeholder: true, items: [] });
          expect(result!.deferred_detectors).toContain("low_and_slow");
        }
      } finally {
        vi.useRealTimers();
      }
    },
  );

  it.each(["complete", "missing baseline", "missing window"])(
    "preserves connection reuse source coverage for %s",
    async (kind) => {
      const make = (timestamp: number, baseline: boolean): SummaryRow[] => [
        ...basePresenceRows(100).filter((row) =>
          !(row.value === "ins_source" && row.field === "conn_requests"
            && kind === (baseline ? "missing baseline" : "missing window"))),
        { bundle: "dim_totals", bucket: null, field: "ip", value: "all_fields", truncated: false, count: 100 },
        { bundle: "all_fields", bucket: timestamp, field: "ip", value: "192.0.2.1", count: 3 },
        { bundle: "all_fields", bucket: timestamp, field: "ip", value: "", count: 97 },
      ];
      const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n100-hconn-b.parquet";
      const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n100-hconn-w.parquet";
      const bBuf = writeSummaryParquet(make(W0, true));
      const wBuf = writeSummaryParquet(make(W1, false));
      const files = [
        { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
        { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
      ];
      const src = { ...fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]),
        cacheScope: `connection-abuse-coverage-${kind}` };
      vi.useFakeTimers({ toFake: ["Date"], now: END });
      const result = await insightsFromRollup(withSettings({
        ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
      }), [], src, signal).finally(() => vi.useRealTimers());
      const card = result!.insights.find((item) => item.id === "connection_abuse");
      expect(card).toBeDefined();
      expect(Boolean(card?.placeholder)).toBe(kind !== "complete");
      expect(result!.deferred_detectors.includes("connection_abuse")).toBe(kind !== "complete");
    },
  );

  it.each([
    ["legacy baseline", true, false, false, false, false, false, false],
    ["legacy window", false, true, false, false, false, false, false],
    ["cut baseline", false, false, true, false, false, false, false],
    ["cut window", false, false, false, true, false, false, false],
    ["legacy small window", false, true, false, false, true, false, false],
    ["unverified baseline sampling", false, false, false, false, false, true, false],
    ["unverified window sampling", false, false, false, false, false, false, true],
  ])("defers connection mix for %s without deferring an independent detector", async (
    _name, legacyBaseline, legacyWindow, cutBaseline, cutWindow, small, sampledBaseline, sampledWindow,
  ) => {
    const total = small ? 10 : 100;
    const cellular = small ? 5 : 20;
    const make = (timestamp: number, legacy: boolean, cut: boolean, unverifiedSampling: boolean) => [
      ...basePresenceRows(total).filter((row) => !unverifiedSampling || row.field !== "!sampling:unsampled_v2").map((row) =>
        row.value === "ins_asn" && row.field === "c_type_mix" ? { ...row, truncated: cut } : row,
      ),
      ...legacy ? [] : [exactConnectionMix],
      { bundle: "ins_asn", bucket: timestamp, field: "c_type_mix",
        value: JSON.stringify(["cellular", null]), requests: cellular },
      { bundle: "ins_asn", bucket: timestamp, field: "c_type_mix",
        value: JSON.stringify(["broadband", "fast"]), requests: total - cellular },
      { bundle: "dims", bucket: null, field: "oip", value: "192.0.2.1",
        requests: total, ost_total_count: total, ost_5xx_count: total * 0.6 },
    ] satisfies SummaryRow[];
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n100-hmixb.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n100-hmixw.parquet";
    const bBuf = writeSummaryParquet(make(W0, legacyBaseline, cutBaseline, sampledBaseline));
    const wBuf = writeSummaryParquet(make(W1, legacyWindow, cutWindow, sampledWindow));
    const files = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
    ];
    const src = { ...fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]),
      cacheScope: `connection-mix-${_name}` };
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    const result = await insightsFromRollup(withSettings({
      ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
    }), [], src, signal).finally(() => vi.useRealTimers());
    expect(result!.deferred_detectors).toContain("connection_type_mix");
    expect(result!.insights.find((card) => card.id === "connection_type_mix")).toMatchObject({ placeholder: true, items: [] });
    if (!sampledWindow) expect(result!.deferred_detectors).not.toContain("origin_ip_failure");
  });

  it("defers status-dependent cards when legacy baseline has no usable-value proof", async () => {
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n100-hlegacy-status.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n100-hstatus.parquet";
    const bBuf = writeSummaryParquet(basePresenceRows(100).filter((row) => row.field !== "!status:positive_v1"));
    const wBuf = writeSummaryParquet(basePresenceRows(100));
    const files = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
    ];
    const src = fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]);
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    const result = await insightsFromRollup(withSettings({
      ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
    }), [], src, signal).finally(() => vi.useRealTimers());
    expect(result!.insights.find((card) => card.id === "error_spikes")).toMatchObject({ placeholder: true, items: [] });
    expect(result!.deferred_detectors).toContain("error_spikes");
    expect(result!.deferred_detectors).not.toContain("origin_ip_failure");
  });

  it.each([
    ["fractional p=0.4", 3],
    ["small p=0.005", 300],
  ])("defers threshold-sensitive detectors for an unverified sampled window (%s)", async (_, count) => {
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n1000-hp04b.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n1000-hp04w.parquet";
    const bBuf = writeSummaryParquet([
      ...basePresenceRows(1000),
      { bundle: "all_fields", bucket: W0, field: "country", value: "US", count: 1000 },
    ]);
    const wBuf = writeSummaryParquet([
      ...basePresenceRows(count).filter((row) => row.field !== "!sampling:unsampled_v2"),
      { bundle: "all_fields", bucket: W1, field: "country", value: "CA", count },
      { bundle: "ins_ip", bucket: W1, field: "stale_browser", value: "Chrome 118", requests: count },
    ]);
    const files = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 1000, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: count, kind: "hour" as const, sources: 1 },
    ];
    const src = fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]);
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    const result = await insightsFromRollup(withSettings({
      ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString(),
    }), [], src, signal).finally(() => vi.useRealTimers());
    for (const id of ["new_country_traffic", "stale_browser_version"]) {
      expect(result!.insights.find((card) => card.id === id)).toMatchObject({ placeholder: true, items: [] });
    }
  });

  it("keeps window-only detectors available when only baseline sampling is unverified", async () => {
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n100-hlegacy.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n100-hcurrent.parquet";
    const bBuf = writeSummaryParquet(basePresenceRows(100).map((row) =>
      row.field === "!sampling:unsampled_v2" ? { ...row, field: "!sampling:unsampled_v1" } : row,
    ));
    const wBuf = writeSummaryParquet([
      ...basePresenceRows(100),
      { bundle: "dims", bucket: null, field: "oip", value: "192.0.2.1", requests: 100, ost_total_count: 100, ost_5xx_count: 60 },
    ]);
    const files = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
    ];
    const src = fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(files)]);
    const req = withSettings({ ...body, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString() });
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    try {
      const result = await insightsFromRollup(req, [], src, signal);
      expect(result!.deferred_detectors).toContain("new_country_traffic");
      expect(result!.deferred_detectors).not.toContain("origin_ip_failure");
      expect(await insightsBaselineFromRollup(req, [], src, signal)).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it("evaluates covered P2-5 detectors while deferring crawler bandwidth to raw", async () => {
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n1000-hp25b.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n1000-hp25w.parquet";
    const bBuf = writeSummaryParquet([
      ...basePresenceRows(1000),
      exactConnectionMix,
      exactStaleBrowser,
      { bundle: "ins_asn", bucket: W0, field: "c_type_mix", value: JSON.stringify(["residential", "broadband"]), requests: 90 },
      { bundle: "ins_asn", bucket: W0, field: "c_type_mix", value: JSON.stringify(["cellular", "mobile"]), requests: 10 },
      { bundle: "ins_lat", bucket: W0, field: "metro_dr", value: "501", requests: 60, elapsed_count: 60, elapsed_hist: makeHist(Array(60).fill(10_000_000)) },
      { bundle: "ins_lat", bucket: W0, field: "asn_metro", value: JSON.stringify([15169, 501]), requests: 60, elapsed_count: 60, elapsed_hist: makeHist(Array(60).fill(20_000)) },
      { bundle: "ins_ip", bucket: W0, field: "stale_browser", value: "Chrome 118", requests: 100, auth_path_sketch: makeHll(["10.0.0.1"]) },
      { bundle: "ins_ip", bucket: W0, field: "ip_ca", value: "198.51.100.4", requests: 60, elapsed_sum: 600, elapsed_hist: makeHist(Array(60).fill(10)) },
      { bundle: "ins_ip", bucket: W0, field: "ip_sh", value: "198.51.100.5", requests: 10, auth_path_sketch: makeHll(["s0", "s1"]) },
      { bundle: "ins_ip", bucket: W0, field: "rfd_ja4", value: "t13_rfd", requests: 20, auth_path_sketch: makeHll(["10.1.0.1", "10.1.0.2"]), not_found_path_sketch: makeHll(["7018"]) },
      { bundle: "all_fields", bucket: W0, field: "ua", value: "BadScraper/1.0", count: 10 },
      { bundle: "all_fields_ip", bucket: W0, field: "_ref_stem", value: "badscraper", count: 1, ip_sketch: makeHll(["10.2.0.1"]) },
    ]);
    const wBuf = writeSummaryParquet([
      ...basePresenceRows(1000),
      exactConnectionMix,
      exactStaleBrowser,
      { bundle: "ins_url", bucket: W1, field: "url", value: "/.env", requests: 8, errors: 8 },
      { bundle: "all_fields", bucket: W1, field: "ua", value: "BadScraper/1.0", count: 150 },
      { bundle: "all_fields_ip", bucket: W1, field: "_ref_stem", value: "badscraper", count: 1, ip_sketch: makeHll(["10.2.0.2"]) },
      { bundle: "ins_asn", bucket: W1, field: "c_type_mix", value: JSON.stringify(["residential", "broadband"]), requests: 50 },
      { bundle: "ins_asn", bucket: W1, field: "c_type_mix", value: JSON.stringify(["cellular", "mobile"]), requests: 50 },
      { bundle: "ins_lat", bucket: W1, field: "metro_dr", value: "501", requests: 30, elapsed_count: 30, elapsed_hist: makeHist(Array(30).fill(1_000_000)) },
      { bundle: "ins_lat", bucket: W1, field: "asn_metro", value: JSON.stringify([15169, 501]), requests: 30, elapsed_count: 30, elapsed_hist: makeHist(Array(30).fill(80_000)) },
      { bundle: "ins_ip", bucket: W1, field: "stale_browser", value: "Chrome 118", requests: 600, auth_path_sketch: makeHll(["10.0.0.1", "10.0.0.2"]) },
      { bundle: "ins_ip", bucket: W1, field: "ip_ls", value: "198.51.100.2", requests: 6, auth_path_sketch: makeHll(["/.env", "/.git", "/admin"]), elapsed_hist: makeHist([W1 / 1000, W1 / 1000 + 1200]) },
      { bundle: "ins_ip", bucket: W1, field: "ip_odc", value: "198.51.100.3", requests: 60, auth_path_sketch: makeHll(Array.from({ length: 12 }, (_, i) => `/a/b/${i}`)) },
      { bundle: "ins_ip", bucket: W1, field: "ip_ca", value: "198.51.100.4", requests: 10, elapsed_sum: 800, elapsed_hist: makeHist([20, 40, 60, 80, 120]) },
      { bundle: "ins_ip", bucket: W1, field: "ip_sh", value: "198.51.100.5", requests: 30, auth_path_sketch: makeHll(Array.from({ length: 25 }, (_, i) => `s${i}`)) },
      { bundle: "ins_ip", bucket: W1, field: "rfd_ja4", value: "t13_rfd", requests: 50, auth_path_sketch: makeHll(Array.from({ length: 35 }, (_, i) => `192.0.2.${i}`)), not_found_path_sketch: makeHll(["1", "2", "3", "4", "5", "6"]) },
    ]);

    const bufs = { [bKey]: bBuf, [wKey]: wBuf };
    const sumFiles = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 1000, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 1000, kind: "hour" as const, sources: 1 },
    ];
    const src = {
      ...fixtureSource([], bufs, { json: [], files: [] }, [fixturePage(sumFiles)]),
      cacheScope: "p2-5-full",
    };
    vi.useFakeTimers({ toFake: ["Date"], now: END });
    try {
      const res = (await insightsFromRollup(
        withSettings({ ...body, mask_ips: false, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString() }),
        [],
        src,
        signal,
      ))!;
      for (const id of [
        "new_probe_urls",
        "connection_type_mix",
        "metro_delivery_degradation",
        "asn_metro_performance",
        "stale_browser_version",
        "low_and_slow",
        "orphaned_deep_crawl",
        "connection_abuse",
        "session_harvesting",
      ]) {
        expect(res.deferred_detectors, id).not.toContain(id);
        const card = res.insights.find((c) => c.id === id)!;
        expect(card.placeholder, id).toBeFalsy();
        expect(card.items.length, id).toBeGreaterThan(0);
      }
      expect(res.insights.find((card) => card.id === "residential_fingerprint_dispersion"))
        .toMatchObject({ placeholder: true, items: [] });
      expect(res.deferred_detectors).toContain("crawler_disparity");

      // Truncated baseline ins_ip/ip_sh or ins_url/url falls back to deferred cleanly.
      const truncBBuf = writeSummaryParquet(basePresenceRows(1000, { insUrl: true, ipSh: true }));
      const truncBKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n1000-hp25bt.parquet";
      const truncFiles = [
        { key: truncBKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: truncBBuf.byteLength, rows: 1000, kind: "hour" as const, sources: 1 },
        sumFiles[1],
      ];
      const truncSrc = {
        ...fixtureSource([], { [truncBKey]: truncBBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(truncFiles)]),
        cacheScope: "p2-5-trunc",
      };
      const truncRes = (await insightsFromRollup(
        withSettings({ ...body, mask_ips: false, clamp_end: new Date(END).toISOString(), earliest_log_at: new Date(W0).toISOString() }),
        [],
        truncSrc,
        signal,
      ))!;
      expect(truncRes.deferred_detectors).toContain("session_harvesting");
      expect(truncRes.deferred_detectors).toContain("new_probe_urls");
    } finally {
      vi.useRealTimers();
    }
  });

  it("preserves covered P2-5 keys across residual merging and Tier 2", async () => {
    const W2 = END + HOUR;
    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=00-c1-n1000-hp25m.parquet";
    const wSumKey = "processed/summary_bundle/request/year=2030/month=01/day=02/hour_bundle=01-c1-n1000-hp25mw.parquet";
    const openRawKey = "processed/request/year=2030/month=01/day=02/hour=02/window=open.parquet";

    const bBuf = writeSummaryParquet([
      ...basePresenceRows(1000),
      exactConnectionMix,
      exactStaleBrowser,
      { bundle: "ins_asn", bucket: W0, field: "c_type_mix", value: JSON.stringify(["residential", "broadband"]), requests: 90 },
      { bundle: "ins_asn", bucket: W0, field: "c_type_mix", value: JSON.stringify(["cellular", "mobile"]), requests: 10 },
      { bundle: "ins_lat", bucket: W0, field: "metro_dr", value: "501", requests: 60, elapsed_count: 60, elapsed_hist: makeHist(Array(60).fill(10_000_000)) },
      { bundle: "ins_lat", bucket: W0, field: "asn_metro", value: JSON.stringify([15169, 501]), requests: 60, elapsed_count: 60, elapsed_hist: makeHist(Array(60).fill(20_000)) },
      { bundle: "ins_ip", bucket: W0, field: "stale_browser", value: "Chrome 118", requests: 100, auth_path_sketch: makeHll(["10.0.0.1"]) },
      { bundle: "ins_ip", bucket: W0, field: "ip_ca", value: "198.51.100.4", requests: 60, elapsed_sum: 600, elapsed_hist: makeHist(Array(60).fill(10)) },
      { bundle: "ins_ip", bucket: W0, field: "ip_sh", value: "198.51.100.5", requests: 10, auth_path_sketch: makeHll(["s0", "s1"]) },
      { bundle: "ins_ip", bucket: W0, field: "rfd_ja4", value: "t13_rfd", requests: 20, auth_path_sketch: makeHll(["10.1.0.1", "10.1.0.2"]), not_found_path_sketch: makeHll(["7018"]) },
      { bundle: "all_fields", bucket: W0, field: "ua", value: "BadScraper/1.0", count: 10 },
      { bundle: "all_fields_ip", bucket: W0, field: "_ref_stem", value: "badscraper", count: 1, ip_sketch: makeHll(["10.2.0.1"]) },
    ]);
    const wSumBuf = writeSummaryParquet([
      ...basePresenceRows(100),
      exactConnectionMix,
      exactStaleBrowser,
      { bundle: "ins_asn", bucket: W1, field: "c_type_mix", value: JSON.stringify(["residential", "broadband"]), requests: 10 },
    ]);
    const rawRows: Array<{
      ts: number; ip: string; status: number; url: string; ua: string; ref: string | null;
      ja4: string; p_type: string | null; asn: number; country: string; metro: number;
      dr: number; rtt: number; cr: number; sid: string; c_type: string; c_speed: string;
    }> = [];
    for (let i = 0; i < 60; i++) {
      const isLs = i >= 35 && i < 41;
      rawRows.push({
        ts: isLs ? END + (i - 35) * 300_000 : END + i * 30_000,
        ip: i < 35 ? `192.0.2.${i}` : "198.51.100.2",
        status: 200,
        url: isLs ? ["/.env", "/.git", "/admin", "/.env", "/.git", "/admin"][i - 35] : "/home",
        ua: "BadScraper/1.0",
        ref: null,
        ja4: "t13_rfd",
        p_type: null,
        asn: 15169,
        country: "US",
        metro: 501,
        dr: 1_000_000,
        rtt: 80_000,
        cr: i === 0 ? 120 : 10,
        sid: `sess_${i}`,
        c_type: "cellular",
        c_speed: "mobile",
      });
    }
    for (let i = 0; i < 600; i++) {
      rawRows.push({
        ts: END + 1000 + i,
        ip: i % 2 === 0 ? "10.0.0.1" : "10.0.0.2",
        status: 200,
        url: "/index",
        ua: "Mozilla/5.0 Chrome/118.0.0.0",
        ref: "https://www.google.com/",
        ja4: "t13_other",
        p_type: null,
        asn: 7018 + (i % 6),
        country: "US",
        metro: 501,
        dr: 1_000_000,
        rtt: 80_000,
        cr: 5,
        sid: "s_norm",
        c_type: "cellular",
        c_speed: "mobile",
      });
    }
    const openRawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rawRows.map((r) => new Date(r.ts)) },
        { name: "ip", type: "STRING", data: rawRows.map((r) => r.ip) },
        { name: "status", type: "INT64", data: rawRows.map((r) => BigInt(r.status)) },
        { name: "url", type: "STRING", data: rawRows.map((r) => r.url) },
        { name: "ua", type: "STRING", data: rawRows.map((r) => r.ua) },
        { name: "referer", type: "STRING", data: rawRows.map((r) => r.ref) },
        { name: "ja4", type: "STRING", data: rawRows.map((r) => r.ja4) },
        { name: "p_type", type: "STRING", data: rawRows.map((r) => r.p_type) },
        { name: "asn", type: "INT64", data: rawRows.map((r) => BigInt(r.asn)) },
        { name: "country", type: "STRING", data: rawRows.map((r) => r.country) },
        { name: "metro", type: "INT64", data: rawRows.map((r) => BigInt(r.metro)) },
        { name: "delivery_rate", type: "INT64", data: rawRows.map((r) => BigInt(r.dr)) },
        { name: "tcp_rtt", type: "INT64", data: rawRows.map((r) => BigInt(r.rtt)) },
        { name: "conn_requests", type: "INT64", data: rawRows.map((r) => BigInt(r.cr)) },
        { name: "edge_sid", type: "STRING", data: rawRows.map((r) => r.sid) },
        { name: "c_type", type: "STRING", data: rawRows.map((r) => r.c_type) },
        { name: "c_speed", type: "STRING", data: rawRows.map((r) => r.c_speed) },
        { name: "resp_bytes", type: "INT64", data: rawRows.map(() => BigInt(100)) },
        { name: "_fla_source_fields_v1", type: "STRING", data: rawRows.map(() => sourceMarker([
          "timestamp", "ip", "status", "url", "ua", "referer", "ja4", "p_type", "asn", "country",
          "metro", "delivery_rate", "tcp_rtt", "conn_requests", "edge_sid", "c_type", "c_speed", "resp_bytes",
        ])) },
      ],
    });

    const sumFiles = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 1000, kind: "hour" as const, sources: 1 },
      { key: wSumKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wSumBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
    ];
    const rawFiles = [
      { key: openRawKey, start: new Date(END).toISOString(), end: new Date(W2).toISOString(), size: openRawBuf.byteLength, rows: rawRows.length },
    ];
    const bufs = { [bKey]: bBuf, [wSumKey]: wSumBuf, [openRawKey]: openRawBuf };
    const src = {
      ...fixtureSource([fixturePage(rawFiles)], bufs, { json: [], files: [] }, [fixturePage(sumFiles)]),
      cacheScope: "p2-5-open-residual",
    };

    vi.useFakeTimers({ toFake: ["Date"], now: W2 });
    try {
      const tier1 = (await insightsFromRollup(
        withSettings({ service_id: "example", window_size_hrs: 2, baseline_hours: 1, mask_ips: false, clamp_end: new Date(W2).toISOString(), earliest_log_at: new Date(W0).toISOString() }),
        [],
        src,
        signal,
      ))!;
      for (const id of [
        "connection_type_mix",
        "metro_delivery_degradation",
        "asn_metro_performance",
        "stale_browser_version",
        "low_and_slow",
      ]) {
        expect(tier1.deferred_detectors, id).not.toContain(id);
        const card = tier1.insights.find((c) => c.id === id)!;
        expect(card.placeholder, id).toBeFalsy();
        expect(card.items.length, id).toBeGreaterThan(0);
      }
      expect(tier1.deferred_detectors).toContain("crawler_disparity");

      const baselineRes = (await insightsBaselineFromRollup(
        { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(END).toISOString() },
        [],
        src,
        signal,
      ))!;
      const tier2Direct = rollupInsightsBaseline(insightsBaselineRollup(baselineRes), {
        ip: [{ ip: "198.51.100.2", ls_hits: 6, ls_distinct: 3, ls_min_sec: END / 1000, ls_max_sec: END / 1000 + 1200 }],
        city: [],
        dimension: [],
        asn: [],
        scalar: [],
        asnMetro: [{ asn: 15169, metro: 501, w_med: 80, w_total: 30 }],
        staleBrowser: [{ label: "Chrome 118", w_reqs: 500, w_ips: 2 }],
        crawlerDisparity: [{ label: "badscraper", sample_ua: "BadScraper/1.0", w_crawls: 60, w_referrals: 0, w_bytes: 0, crawls_per_referral: 60, baseline_crawls_per_referral: 0, bytes_per_referral: 0, baseline_bytes_per_referral: 0, bandwidth_share_pct: 0 }],
      });
      expect(tier2Direct.source.deferred.has("crawler_disparity")).toBe(true);
      for (const id of ["asn_metro_performance", "stale_browser_version", "low_and_slow"]) {
        expect(tier2Direct.source.deferred.has(id), id).toBe(false);
      }
      expect(tier2Direct.rows.asnMetro?.[0]).toMatchObject({ b_total: 60, b_med: 20 });
      expect(tier2Direct.rows.staleBrowser?.[0]).toMatchObject({ b_reqs: 100 });
      expect(tier2Direct.rows.crawlerDisparity?.[0]).toMatchObject({ baseline_crawls_per_referral: 10 });

      const engine = new ParquetEngine();
      const lease = engine.lease([]);
      try {
        await lease.ingestFile(openRawKey, `${openRawKey}.parquet`, openRawBuf);
        const tier2 = await queryCloudInsights(
          { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(W2).toISOString() },
          { signal, maskIps: false, filters: [], engine: lease.readContext(), baseline: baselineRes },
        );
        expect(tier2.deferred_detectors).toContain("crawler_disparity");
        for (const id of ["asn_metro_performance", "stale_browser_version", "low_and_slow"]) {
          expect(tier2.deferred_detectors, id).not.toContain(id);
          const card = tier2.insights.find((c) => c.id === id)!;
          expect(card.placeholder, id).toBeFalsy();
          expect(card.items.length, id).toBeGreaterThan(0);
        }
      } finally {
        lease.release();
        await engine.reset();
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it("computes crawler_disparity byte metrics when both window and baseline carry crawler_ua/ua and falls back for legacy v3", async () => {
    const mkRollup = (opts: {
      crawlerReqs: number;
      crawlerBytes?: number;
      totalBytes: number;
      refIps: string[];
      hasCrawlerUa: boolean;
    }) => {
      const refHll = new Hll();
      for (const ip of opts.refIps) refHll.add(ip);
      const groups = new Map<string, Map<string, Map<string, ReturnType<typeof emptyAgg>>>>();
      if (opts.hasCrawlerUa) {
        groups.set(
          "crawler_ua",
          new Map([
            [
              "ua",
              new Map([
                [
                  "GPTBot/1.0",
                  {
                    ...emptyAgg(),
                    requests: opts.crawlerReqs,
                    respBytes: opts.crawlerBytes ?? 0,
                  },
                ],
              ]),
            ],
          ]),
        );
      }
      const present = new Set<string>([
        "ins_source/ua",
        "ins_source/referer",
        "ins_source/ip",
        "ins_source/resp_bytes",
        "ins_source/timestamp",
        "all_fields_ip/_ref_stem",
        ...(opts.hasCrawlerUa ? ["crawler_ua/ua"] : []),
      ]);
      return {
        dims: new Map([
          ["proto", new Map([["HTTP/2", { ...emptyAgg(), requests: 500, respBytes: opts.totalBytes }]])],
        ]),
        series: new Map(),
        seriesStepMs: 300_000,
        fields: new Map([["ua", new Map([["GPTBot/1.0", opts.crawlerReqs]])]]),
        fieldIpSketches: new Map([["_ref_stem", new Map([["gpt", refHll]])]]),
        truncated: new Set<string>(),
        groups,
        present,
      };
    };

    const bNew = mkRollup({ crawlerReqs: 100, crawlerBytes: 1_500_000, totalBytes: 10_000_000, refIps: ["3.3.3.3"], hasCrawlerUa: true });
    const bLegacy = mkRollup({ crawlerReqs: 100, totalBytes: 10_000_000, refIps: ["3.3.3.3"], hasCrawlerUa: false });

    const tier2Joint = rollupInsightsBaseline(
      { rollup: bNew, dataFromMs: 0, dataThroughMs: 1_000_000 },
      {
        ip: [],
        city: [],
        dimension: [],
        asn: [],
        scalar: [],
        crawlerDisparity: [
          {
            label: "gptbot",
            sample_ua: "GPTBot/1.0",
            w_crawls: 200,
            w_referrals: 2,
            w_bytes: 4_000_000,
            crawls_per_referral: 100,
            baseline_crawls_per_referral: 0,
            bytes_per_referral: 2_000_000,
            baseline_bytes_per_referral: 0,
            bandwidth_share_pct: 40,
          },
        ],
      },
    );
    expect(tier2Joint.rows.crawlerDisparity?.[0]).toMatchObject({
      baseline_crawls_per_referral: 100,
      baseline_bytes_per_referral: 1_500_000,
    });

    const tier2Legacy = rollupInsightsBaseline(
      { rollup: bLegacy, dataFromMs: 0, dataThroughMs: 1_000_000 },
      {
        ip: [],
        city: [],
        dimension: [],
        asn: [],
        scalar: [],
        crawlerDisparity: [
          {
            label: "gptbot",
            sample_ua: "GPTBot/1.0",
            w_crawls: 200,
            w_referrals: 2,
            w_bytes: 4_000_000,
            crawls_per_referral: 100,
            baseline_crawls_per_referral: 0,
            bytes_per_referral: 2_000_000,
            baseline_bytes_per_referral: 0,
            bandwidth_share_pct: 40,
          },
        ],
      },
    );
    expect(tier2Legacy.rows.crawlerDisparity?.[0]).toMatchObject({
      baseline_crawls_per_referral: 100,
      baseline_bytes_per_referral: 0,
    });

    const W0 = Date.UTC(2030, 0, 3, 0, 0, 0);
    const W1 = W0 + 3_600_000;
    const W2 = W1 + 3_600_000;
    const mkSummaryBuf = (opts: {
      startMs: number;
      crawlerReqs: number;
      crawlerBytes: number;
      totalBytes: number;
      refIps: string[];
      includeCrawlerUa: boolean;
    }) => {
      const refHll = new Hll();
      for (const ip of opts.refIps) refHll.add(ip);
      const rows = [
        { bundle: "overview", bucket: opts.startMs, field: null as string | null, value: null as string | null, requests: 500, resp_bytes_sum: null as number | null, count: null as number | null, truncated: null as boolean | null, ip_sketch: null as Uint8Array | null },
        { bundle: "dims", bucket: opts.startMs, field: "proto", value: "HTTP/2", requests: 500, resp_bytes_sum: opts.totalBytes, count: null, truncated: null, ip_sketch: null },
        { bundle: "dim_totals", bucket: opts.startMs, field: "proto", value: "dims", requests: 500, resp_bytes_sum: null, count: null, truncated: false, ip_sketch: null },
        { bundle: "all_fields", bucket: opts.startMs, field: "ua", value: "GPTBot/1.0", requests: opts.crawlerReqs, resp_bytes_sum: null, count: opts.crawlerReqs, truncated: null, ip_sketch: null },
        { bundle: "field_totals", bucket: opts.startMs, field: "ua", value: null, requests: null, resp_bytes_sum: null, count: 500, truncated: false, ip_sketch: null },
        { bundle: "all_fields_ip", bucket: opts.startMs, field: "_ref_stem", value: "gpt", requests: null, resp_bytes_sum: null, count: opts.refIps.length, truncated: null, ip_sketch: refHll.toBytes() },
        { bundle: "field_ip_totals", bucket: opts.startMs, field: "_ref_stem", value: null, requests: null, resp_bytes_sum: null, count: opts.refIps.length, truncated: false, ip_sketch: null },
        { bundle: "dim_totals", bucket: opts.startMs, field: "_unsampled", value: "ins_source", requests: 0, resp_bytes_sum: null, count: null, truncated: false, ip_sketch: null },
        ...(["ua", "referer", "ip", "resp_bytes", "timestamp"].map((f) => ({
          bundle: "dim_totals", bucket: opts.startMs, field: f, value: "ins_source", requests: 0, resp_bytes_sum: null, count: null, truncated: false, ip_sketch: null,
        }))),
        ...(opts.includeCrawlerUa
          ? [
              { bundle: "dim_totals", bucket: opts.startMs, field: "ua", value: "crawler_ua", requests: opts.crawlerReqs, resp_bytes_sum: null, count: null, truncated: false, ip_sketch: null },
              { bundle: "crawler_ua", bucket: opts.startMs, field: "ua", value: "GPTBot/1.0", requests: opts.crawlerReqs, resp_bytes_sum: opts.crawlerBytes, count: null, truncated: null, ip_sketch: null },
            ]
          : []),
      ];
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => BigInt(r.bucket)) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
          { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => (r.resp_bytes_sum == null ? null : BigInt(r.resp_bytes_sum))) },
          { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          { name: "ip_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.ip_sketch) },
        ],
      });
    };

    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=03/hour_bundle=00-c1-n500-h1.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=03/hour_bundle=01-c1-n500-h2.parquet";
    const jointBufs = {
      [bKey]: mkSummaryBuf({ startMs: W0, crawlerReqs: 100, crawlerBytes: 1_500_000, totalBytes: 10_000_000, refIps: ["3.3.3.3"], includeCrawlerUa: true }),
      [wKey]: mkSummaryBuf({ startMs: W1, crawlerReqs: 200, crawlerBytes: 4_000_000, totalBytes: 10_000_000, refIps: ["1.1.1.1", "2.2.2.2"], includeCrawlerUa: true }),
    };
    const mixedBufs = {
      [bKey]: mkSummaryBuf({ startMs: W0, crawlerReqs: 100, crawlerBytes: 1_500_000, totalBytes: 10_000_000, refIps: ["3.3.3.3"], includeCrawlerUa: false }),
      [wKey]: jointBufs[wKey],
    };
    const mkSumFiles = (bufs: Record<string, ArrayBuffer>) => [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bufs[bKey].byteLength, rows: 500, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(W2).toISOString(), size: bufs[wKey].byteLength, rows: 500, kind: "hour" as const, sources: 1 },
    ];
    vi.useFakeTimers({ toFake: ["Date"], now: W2 });
    try {
      const jointSrc = fixtureSource([], jointBufs, { json: [], files: [] }, [fixturePage(mkSumFiles(jointBufs))]);
      jointSrc.cacheScope = "crawler-disparity-joint";
      const jointRes = (await insightsFromRollup(
        withSettings({ service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(W2).toISOString(), earliest_log_at: new Date(W0).toISOString() }),
        [],
        jointSrc,
        new AbortController().signal,
      ))!;
      const jointCard = jointRes.insights.find((c) => c.id === "crawler_disparity")!;
      expect(jointCard).toMatchObject({ placeholder: true });
      expect(jointRes.deferred_detectors).toContain("crawler_disparity");

      const mixedSrc = fixtureSource([], mixedBufs, { json: [], files: [] }, [fixturePage(mkSumFiles(mixedBufs))]);
      mixedSrc.cacheScope = "crawler-disparity-mixed";
      const mixedRes = (await insightsFromRollup(
        withSettings({ service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(W2).toISOString(), earliest_log_at: new Date(W0).toISOString() }),
        [],
        mixedSrc,
        new AbortController().signal,
      ))!;
      const mixedCard = mixedRes.insights.find((c) => c.id === "crawler_disparity")!;
      expect(mixedCard).toMatchObject({ placeholder: true });
      expect(mixedRes.deferred_detectors).toContain("crawler_disparity");

      const baselineSnapshot = insightsBaselineRollup({
        rollup: bNew,
        dataFromMs: 0,
        dataThroughMs: 1_000_000,
      });
      expect(baselineSnapshot.rollup.present?.has("crawler_ua/ua")).toBe(true);
      expect(baselineSnapshot.rollup.groups?.get("crawler_ua")?.get("ua")?.get("GPTBot/1.0")).toMatchObject({
        requests: 100,
        respBytes: 1_500_000,
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("defers stale_browser_version on legacy v3 summaries lacking exact_v1 marker", async () => {
    const { rollup } = await baselineRollup();
    const present = new Set([
      "ins_ip/stale_browser",
      "ins_source/ua",
      "ins_source/ip",
      "ins_source/timestamp",
      "ins_source/!stale_browser:exact_v1",
    ]);
    expect(insightsDeferredDetectors({ ...rollup, present, truncated: new Set<string>() }).has("stale_browser_version")).toBe(false);
    present.delete("ins_source/!stale_browser:exact_v1");
    expect(insightsDeferredDetectors({ ...rollup, present, truncated: new Set<string>() }).has("stale_browser_version")).toBe(true);
  });

  it("uses ins_source/!source_coverage:complete_v1 to distinguish unlogged optional fields from legacy missing schema", async () => {
    const { rollup } = await baselineRollup();
    const completeOnly = {
      ...rollup,
      present: new Set(["ins_source/!source_coverage:complete_v1", "ins_source/ip", "ins_source/timestamp"]),
      truncated: new Set<string>(),
    };
    // With complete_v1 present and no ins_source/ja4 or ins_source/ja3, the field was unlogged rather than missing legacy schema.
    expect(insightsSchemaUnevaluatedDetectors(completeOnly, "ja4").has("botnet_grouping")).toBe(false);
    // Without complete_v1, missing ins_source/ja4 + all_fields_ip/ja4 still reports summary_schema unevaluated.
    const legacy = {
      ...rollup,
      present: new Set(["ins_source/ip", "ins_source/timestamp"]),
      truncated: new Set<string>(),
    };
    expect(insightsSchemaUnevaluatedDetectors(legacy, "ja4").has("botnet_grouping")).toBe(true);
  });

  it("graduates crawler_disparity, payload_compression_regression (ins_url/pcr), request_size_anomaly (ins_ip/ip_rsa), and proof-gated fp_cov detectors to Tier 1", async () => {
    const END = Date.UTC(2030, 0, 4, 2, 0, 0);
    const W1 = END - 3_600_000;
    const W0 = W1 - 3_600_000;
    const ja4Hll = (ips: string[]) => {
      const h = new Hll();
      for (const ip of ips) h.add(ip);
      return h.toBytes();
    };
    const mkTier1Buf = (opts: {
      fromMs: number;
      toMs: number;
      totalReqs: number;
      crawlerReqs: number;
      crawlerBytes: number;
      pcrTotal: number;
      pcrUncomp: number;
      rsaReqs: number;
      rsaSum: number;
      fpReqs: number;
      fpIps: string[];
      rfdAsnList: string[];
      withFpCov?: boolean;
      truncatedFp?: boolean;
    }) => {
      const refHll = new Hll();
      refHll.add("9.9.9.9");
      const rfdIpHll = new Hll();
      for (const ip of opts.fpIps) rfdIpHll.add(ip);
      const rfdAsnHll = new Hll();
      for (const a of opts.rfdAsnList) rfdAsnHll.add(a);
      const baseRow = (over: Partial<{
        bundle: string; bucket: number | null; field: string; value: string | null; truncated: boolean | null;
        requests: number | null; count: number | null; errors: number | null; elapsed_sum: number | null;
        resp_bytes_sum: number | null; total_bandwidth_bytes: number | null; ip_sketch: Uint8Array | null;
        auth_path_sketch: Uint8Array | null; not_found_path_sketch: Uint8Array | null;
        status_5xx: number | null; hit_requests: number | null; miss_requests: number | null;
        pass_requests: number | null; cache_state_v2_requests: number | null;
      }>) => ({
        bundle: over.bundle ?? "dim_totals",
        bucket: over.bucket ?? null,
        field: over.field ?? "",
        value: over.value ?? null,
        truncated: over.truncated ?? null,
        requests: over.requests ?? null,
        count: over.count ?? null,
        errors: over.errors ?? null,
        elapsed_sum: over.elapsed_sum ?? null,
        resp_bytes_sum: over.resp_bytes_sum ?? null,
        total_bandwidth_bytes: over.total_bandwidth_bytes ?? null,
        ip_sketch: over.ip_sketch ?? null,
        auth_path_sketch: over.auth_path_sketch ?? null,
        not_found_path_sketch: over.not_found_path_sketch ?? null,
        status_5xx: over.status_5xx ?? null,
        hit_requests: over.hit_requests ?? null,
        miss_requests: over.miss_requests ?? null,
        pass_requests: over.pass_requests ?? null,
        cache_state_v2_requests: over.cache_state_v2_requests ?? null,
      });
      const sourceFields = [
        "timestamp", "url", "status", "resp_header_content_encoding", "ip", "req_header_bytes",
        "ua", "referer", "resp_bytes", "ja4", "asn", "p_type", "!sampling:unsampled_v2",
        "!status:positive_v1", "!source_coverage:complete_v1",
      ];
      const rows = [
        baseRow({ bundle: "overview", bucket: opts.fromMs, requests: opts.totalReqs, total_bandwidth_bytes: 10_000_000 }),
        baseRow({ bundle: "dims", bucket: opts.fromMs, field: "proto", value: "HTTP/2", requests: opts.totalReqs, resp_bytes_sum: 10_000_000 }),
        baseRow({ bundle: "dim_totals", field: "proto", value: "dims", truncated: false, requests: opts.totalReqs }),
        baseRow({ bundle: "dim_totals", field: "url", value: "ins_url", truncated: false, requests: opts.totalReqs }),
        baseRow({ bundle: "dim_totals", field: "pcr", value: "ins_url", truncated: false, requests: opts.pcrTotal }),
        baseRow({ bundle: "dim_totals", field: "ip", value: "ins_ip", truncated: false, requests: 0 }),
        baseRow({ bundle: "dim_totals", field: "ip_win", value: "ins_ip", truncated: false, requests: opts.rsaReqs }),
        baseRow({ bundle: "dim_totals", field: "ip_rsa", value: "ins_ip", truncated: false, requests: opts.rsaReqs }),
        baseRow({ bundle: "dim_totals", field: "rfd_ja4", value: "ins_ip", truncated: false, requests: opts.fpReqs }),
        ...(opts.withFpCov !== false ? [baseRow({ bundle: "dim_totals", field: "fp_cov", value: "ins_ip", truncated: false, requests: opts.fpReqs })] : []),
        baseRow({ bundle: "dim_totals", field: "ua", value: "crawler_ua", truncated: false, requests: opts.crawlerReqs }),
        baseRow({ bundle: "dim_totals", field: "url", value: "urls", truncated: false, requests: opts.totalReqs }),
        baseRow({ bundle: "field_totals", bucket: opts.fromMs, field: "ua", value: null, truncated: false, count: opts.crawlerReqs }),
        baseRow({ bundle: "field_totals", bucket: opts.fromMs, field: "_ref_stem", value: null, truncated: false, count: 1 }),
        baseRow({ bundle: "field_totals", bucket: opts.fromMs, field: "ja4", value: null, truncated: Boolean(opts.truncatedFp), count: opts.fpReqs }),
        baseRow({ bundle: "field_ip_totals", bucket: opts.fromMs, field: "_ref_stem", value: null, truncated: false, count: 1 }),
        baseRow({ bundle: "field_ip_totals", bucket: opts.fromMs, field: "ja4", value: null, truncated: Boolean(opts.truncatedFp), count: opts.fpIps.length }),
        baseRow({ bundle: "ins_url", bucket: opts.fromMs, field: "url", value: "/app.js", requests: opts.pcrTotal, status_5xx: 0, hit_requests: 0, miss_requests: opts.pcrTotal, pass_requests: 0, cache_state_v2_requests: opts.pcrTotal }),
        baseRow({ bundle: "ins_url", bucket: opts.fromMs, field: "pcr", value: "/app.js", requests: opts.pcrTotal, count: opts.pcrUncomp }),
        baseRow({ bundle: "ins_ip", bucket: opts.fromMs, field: "ip", value: "198.51.100.7", requests: opts.rsaReqs, count: 0, errors: 0 }),
        baseRow({ bundle: "ins_ip", bucket: opts.fromMs, field: "ip_win", value: "198.51.100.7", requests: 0, count: 0, errors: 0 }),
        baseRow({ bundle: "ins_ip", bucket: opts.fromMs, field: "ip_rsa", value: "198.51.100.7", requests: opts.rsaReqs, count: opts.rsaReqs, elapsed_sum: opts.rsaSum }),
        baseRow({ bundle: "ins_ip", bucket: opts.fromMs, field: "rfd_ja4", value: "fp_bot", requests: opts.fpReqs, auth_path_sketch: rfdIpHll.toBytes(), not_found_path_sketch: rfdAsnHll.toBytes() }),
        ...(opts.withFpCov !== false ? [baseRow({ bundle: "ins_ip", bucket: opts.fromMs, field: "fp_cov", value: "ja4", requests: opts.fpReqs })] : []),
        baseRow({ bundle: "crawler_ua", bucket: opts.fromMs, field: "ua", value: "BadBot/1.0", requests: opts.crawlerReqs, resp_bytes_sum: opts.crawlerBytes }),
        baseRow({ bundle: "all_fields", bucket: opts.fromMs, field: "ua", value: "BadBot/1.0", count: opts.crawlerReqs }),
        baseRow({ bundle: "all_fields", bucket: opts.fromMs, field: "_ref_stem", value: "other", count: 1 }),
        baseRow({ bundle: "all_fields", bucket: opts.fromMs, field: "ja4", value: "fp_bot", count: opts.fpReqs }),
        baseRow({ bundle: "all_fields_ip", bucket: opts.fromMs, field: "_ref_stem", value: "other", count: 1, ip_sketch: refHll.toBytes() }),
        baseRow({ bundle: "all_fields_ip", bucket: opts.fromMs, field: "ja4", value: "fp_bot", count: opts.fpReqs, ip_sketch: ja4Hll(opts.fpIps) }),
        ...sourceFields.map((field) => baseRow({ bundle: "dim_totals", field, value: "ins_source", truncated: false, requests: 0 })),
      ];
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
          { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
          { name: "field", type: "STRING", data: rows.map((r) => r.field) },
          { name: "value", type: "STRING", data: rows.map((r) => r.value) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
          { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
          { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
          { name: "errors", type: "INT64", data: rows.map((r) => (r.errors == null ? null : BigInt(r.errors))) },
          { name: "elapsed_sum", type: "DOUBLE", data: rows.map((r) => r.elapsed_sum) },
          { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => (r.resp_bytes_sum == null ? null : BigInt(r.resp_bytes_sum))) },
          { name: "total_bandwidth_bytes", type: "INT64", data: rows.map((r) => (r.total_bandwidth_bytes == null ? null : BigInt(r.total_bandwidth_bytes))) },
          { name: "status_5xx", type: "INT64", data: rows.map((r) => (r.status_5xx == null ? null : BigInt(r.status_5xx))) },
          { name: "hit_requests", type: "INT64", data: rows.map((r) => (r.hit_requests == null ? null : BigInt(r.hit_requests))) },
          { name: "miss_requests", type: "INT64", data: rows.map((r) => (r.miss_requests == null ? null : BigInt(r.miss_requests))) },
          { name: "pass_requests", type: "INT64", data: rows.map((r) => (r.pass_requests == null ? null : BigInt(r.pass_requests))) },
          { name: "cache_state_v2_requests", type: "INT64", data: rows.map((r) => (r.cache_state_v2_requests == null ? null : BigInt(r.cache_state_v2_requests))) },
          { name: "ip_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.ip_sketch) },
          { name: "auth_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.auth_path_sketch) },
          { name: "not_found_path_sketch", type: "BYTE_ARRAY", data: rows.map((r) => r.not_found_path_sketch) },
        ],
      });
    };

    const bKey = "processed/summary_bundle/request/year=2030/month=01/day=04/hour_bundle=00-c1-n100-h1.parquet";
    const wKey = "processed/summary_bundle/request/year=2030/month=01/day=04/hour_bundle=01-c1-n100-h2.parquet";
    const bBuf = mkTier1Buf({
      fromMs: W0, toMs: W1, totalReqs: 100, crawlerReqs: 10, crawlerBytes: 10_000,
      pcrTotal: 60, pcrUncomp: 0, rsaReqs: 60, rsaSum: 60 * 512,
      fpReqs: 10, fpIps: ["10.0.0.1", "10.0.0.2"], rfdAsnList: ["15169", "7018"],
    });
    const wBuf = mkTier1Buf({
      fromMs: W1, toMs: END, totalReqs: 100, crawlerReqs: 120, crawlerBytes: 2_000_000,
      pcrTotal: 20, pcrUncomp: 18, rsaReqs: 15, rsaSum: 15 * 8192,
      fpReqs: 35, fpIps: Array.from({ length: 35 }, (_, i) => `10.1.0.${i + 1}`),
      rfdAsnList: Array.from({ length: 8 }, (_, i) => `${7000 + i}`),
    });
    const sumFiles = [
      { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(W1).toISOString(), end: new Date(END).toISOString(), size: wBuf.byteLength, rows: 100, kind: "hour" as const, sources: 1 },
    ];
    const src = {
      ...fixtureSource([], { [bKey]: bBuf, [wKey]: wBuf }, { json: [], files: [] }, [fixturePage(sumFiles)]),
      cacheScope: "tier1-graduated-all",
    };

    vi.useFakeTimers({ toFake: ["Date"], now: END });
    try {
      const res = (await insightsFromRollup(
        {
          service_id: "example",
          window_size_hrs: 1,
          baseline_hours: 1,
          mask_ips: false,
          clamp_end: new Date(END).toISOString(),
          earliest_log_at: new Date(W0).toISOString(),
          enabled_log_fields: ["timestamp", "url", "status", "resp_header_content_encoding", "ip", "req_header_bytes", "ua", "referer", "resp_bytes", "ja4", "asn", "p_type"],
        },
        [],
        src,
        signal,
      ))!;
      for (const id of [
        "crawler_disparity",
        "payload_compression_regression",
        "request_size_anomaly",
        "botnet_grouping",
        "residential_fingerprint_dispersion",
      ]) {
        expect(res.deferred_detectors, id).not.toContain(id);
        const card = res.insights.find((c) => c.id === id)!;
        expect(card.placeholder, id).toBeFalsy();
        expect(card.items.length, id).toBeGreaterThan(0);
      }

      const decodedBase = (await decodeRollup(bBuf, 300_000, INSIGHTS_BASELINE_SUMMARY_SPEC))!;
      expect(decodedBase).toBeTruthy();
      const roundTrippedSerialized = deserializeDecodedRollup(serializeDecodedRollup(decodedBase))!;
      const roundTripped = structuredClone(
        insightsBaselineRollup({
          rollup: roundTrippedSerialized,
          dataFromMs: W0,
          dataThroughMs: W1,
        }),
      ).rollup;
      expect(roundTripped.present?.has("ins_url/pcr")).toBe(true);
      expect(roundTripped.present?.has("ins_ip/ip_rsa")).toBe(true);
      expect(roundTripped.present?.has("ins_ip/fp_cov")).toBe(true);
      const baseDef = insightsDeferredDetectors(roundTripped, "baseline", "ja4");
      expect(baseDef.has("payload_compression_regression")).toBe(false);
      expect(baseDef.has("request_size_anomaly")).toBe(false);
      expect(baseDef.has("crawler_disparity")).toBe(false);
      const baselineFromWire = rollupInsightsBaseline(
        { rollup: roundTripped, dataFromMs: W0, dataThroughMs: W1 },
        {
          url: [{ url: "/app.js", w_total: 20, w_5xx: 0, w_hits: 0, w_miss: 20, w_pass: 0, w_lat_total: 0 }],
          ip: [{ ip: "198.51.100.7", w_total: 15, rsa_w_avg: 8192 }],
          city: [],
          dimension: [],
          asn: [],
          scalar: [],
        },
      );
      expect(baselineFromWire.rows.url?.[0]?.pcr_b_total).toBe(60);
      expect(baselineFromWire.rows.ip?.[0]?.b_total).toBe(60);
      expect(baselineFromWire.rows.ip?.[0]?.rsa_b_avg).toBe(512);
      expect(baselineFromWire.source.deferred.has("crawler_disparity")).toBe(false);

      // Truncated baseline fp_cov / sketch still preserves a6d11d1ae deferral.
      const truncBuf = mkTier1Buf({
        fromMs: W0, toMs: W1, totalReqs: 100, crawlerReqs: 10, crawlerBytes: 10_000,
        pcrTotal: 60, pcrUncomp: 0, rsaReqs: 60, rsaSum: 60 * 512,
        fpReqs: 10, fpIps: ["10.0.0.1", "10.0.0.2"], rfdAsnList: ["15169", "7018"],
        truncatedFp: true,
      });
      const truncSrc = {
        ...fixtureSource([], { [bKey]: truncBuf, [wKey]: wBuf }, { json: [], files: [] }, [
          fixturePage([
            { ...sumFiles[0], size: truncBuf.byteLength },
            sumFiles[1],
          ]),
        ]),
        cacheScope: "tier1-graduated-trunc",
      };
      const truncRes = (await insightsFromRollup(
        {
          service_id: "example",
          window_size_hrs: 1,
          baseline_hours: 1,
          clamp_end: new Date(END).toISOString(),
          earliest_log_at: new Date(W0).toISOString(),
          enabled_log_fields: ["timestamp", "url", "status", "resp_header_content_encoding", "ip", "req_header_bytes", "ua", "referer", "resp_bytes", "ja4", "asn", "p_type"],
        },
        [],
        truncSrc,
        signal,
      ))!;
      expect(truncRes.deferred_detectors).toContain("botnet_grouping");
    } finally {
      vi.useRealTimers();
    }
  });

  it("reuses baseline rollup cache across window-only file changes and invalidates when baseline revisions change", async () => {
    const W0 = Date.UTC(2025, 0, 1, 0, 0, 0);
    const W1 = W0 + 3_600_000;
    const W2 = W1 + 3_600_000;
    const mkMiniBuf = (requests: number, fromMs: number) =>
      parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: ["dims", "dim_totals", "dim_totals"] },
          { name: "bucket", type: "INT64", data: [BigInt(fromMs), null, null] },
          { name: "field", type: "STRING", data: ["proto", "proto", "!sampling:unsampled_v2"] },
          { name: "value", type: "STRING", data: ["HTTP/2", "dims", "ins_source"] },
          { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
          { name: "requests", type: "INT64", data: [BigInt(requests), BigInt(requests), BigInt(0)] },
        ],
      });
    const bKey = "processed/summary_bundle/request/year=2025/month=01/day=01/hour_bundle=00-c1-n10-h1.parquet";
    const wKey1 = "processed/summary_bundle/request/year=2025/month=01/day=01/hour_bundle=01-c1-n10-h1.parquet";
    const wKey2 = "processed/summary_bundle/request/year=2025/month=01/day=01/hour_bundle=01-c1-n20-h2.parquet";
    const bBuf1 = mkMiniBuf(10, W0);
    const bBuf2 = mkMiniBuf(42, W0);
    const wBuf = mkMiniBuf(5, W1);
    const bFile1 = { key: bKey, start: new Date(W0).toISOString(), end: new Date(W1).toISOString(), size: bBuf1.byteLength, rows: 10, etag: '"b-v1"', kind: "hour" as const, sources: 1 };
    const bFile2 = { ...bFile1, size: bBuf2.byteLength, rows: 42, etag: '"b-v2"' };
    const wFile1 = { key: wKey1, start: new Date(W1).toISOString(), end: new Date(W2).toISOString(), size: wBuf.byteLength, rows: 10, etag: '"w-v1"', kind: "hour" as const, sources: 1 };
    const wFile2 = { key: wKey2, start: new Date(W1).toISOString(), end: new Date(W2).toISOString(), size: wBuf.byteLength, rows: 20, etag: '"w-v2"', kind: "hour" as const, sources: 1 };
    const fetches: string[] = [];
    const bufs: Record<string, ArrayBuffer> = { [bKey]: bBuf1, [wKey1]: wBuf, [wKey2]: wBuf };
    const src = {
      cacheScope: `baseline-rev-reuse-${Math.random().toString(36).slice(2)}`,
      async fetchJson() {
        throw new Error("unexpected manifest fetch");
      },
      async fetchFile(key: string) {
        fetches.push(key);
        return { bytes: bufs[key], cached: false };
      },
    };
    const req = { service_id: "svc-rev", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(W2).toISOString() };

    const first = await insightsBaselineFromRollup(req, [], src, signal, undefined, {
      rollupManifest: { raw: { files: [], complete: true }, summaries: { files: [bFile1, wFile1], complete: true }, summaryFirst: true },
    });
    expect(first?.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(10);
    expect(fetches).toEqual([bKey]);

    // Adding/replacing newer window-only files must reuse the cached baseline with zero extra fetches.
    const second = await insightsBaselineFromRollup(req, [], src, signal, undefined, {
      rollupManifest: { raw: { files: [], complete: true }, summaries: { files: [bFile1, wFile2], complete: true }, summaryFirst: true },
    });
    expect(second?.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(10);
    expect(fetches).toEqual([bKey]);

    // Changing the baseline file revision (etag/size) must invalidate the cached baseline and re-read.
    bufs[bKey] = bBuf2;
    const third = await insightsBaselineFromRollup(req, [], src, signal, undefined, {
      rollupManifest: { raw: { files: [], complete: true }, summaries: { files: [bFile2, wFile2], complete: true }, summaryFirst: true },
    });
    expect(third?.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(42);
    expect(fetches).toEqual([bKey, bKey]);
  });

  it("answers from window summaries when the baseline interval is provably empty", async () => {
    const W0 = Date.UTC(2026, 11, 19, 16, 0, 0);
    const W1 = W0 + 3_600_000;
    const W2 = W1 + 4 * 3_600_000;
    const wKey = "processed/summary_bundle/request/year=2026/month=12/day=19/hour_bundle=18-c1-n100-h1.parquet";
    const wBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["dims", "dim_totals", "dim_totals"] },
        { name: "bucket", type: "INT64", data: [BigInt(W1 + 3_600_000), null, null] },
        { name: "field", type: "STRING", data: ["proto", "proto", "!sampling:unsampled_v2"] },
        { name: "value", type: "STRING", data: ["HTTP/2", "dims", "ins_source"] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(100), BigInt(100), BigInt(0)] },
      ],
    });
    const wFile = {
      key: wKey,
      start: new Date(W1 + 3_600_000).toISOString(),
      end: new Date(W1 + 2 * 3_600_000).toISOString(),
      size: wBuf.byteLength,
      rows: 100,
      etag: '"w-18"',
      kind: "hour" as const,
      sources: 1,
    };
    const src = {
      cacheScope: `empty-baseline-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        if (parsed.searchParams.get("view") === "summary") {
          const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
          const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
          const overlapping = Date.parse(wFile.start) < toMs && Date.parse(wFile.end) > fromMs ? [wFile] : [];
          return { files: overlapping, complete: true, next_cursor: null };
        }
        return { files: [], complete: true, next_cursor: null };
      },
      async fetchFile(key: string) {
        if (key !== wKey) throw new Error(`unexpected file fetch: ${key}`);
        return { bytes: wBuf, cached: false };
      },
    };
    const res = await insightsFromRollup(
      {
        service_id: "svc-gap",
        window_size_hrs: 4,
        baseline_hours: 1,
        clamp_end: new Date(W2).toISOString(),
        earliest_log_at: new Date(W0 - 16 * 3_600_000).toISOString(),
        enabled_log_fields: ["timestamp", "url", "status"],
      },
      [],
      src,
      signal,
    );
    expect(res).not.toBeNull();
    expect(res!.window_total_requests).toBe(100);
    expect(res!.rollup.data_from).toBe(wFile.start);
    const errorSpikes = res!.insights.find((card) => card.id === "error_spikes");
    expect(errorSpikes?.placeholder).not.toBe(true);
    expect(errorSpikes?.summary).toContain("Requires at least 1h of baseline history");
    expect(res!.deferred_detectors).not.toContain("error_spikes");
  });

  it("recovers a missing summary-first baseline hour_bundle by fetching raw only for that hour", async () => {
    const H0 = Date.UTC(2026, 11, 20, 10, 0, 0);
    const H1 = H0 + 3_600_000;
    const H2 = H1 + 3_600_000;
    const H3 = H2 + 3_600_000;
    const makeHour = (startMs: number, hourStr: string, reqs: number, certified = true) => {
      const fields = ["proto", "proto", ...(certified ? ["!sampling:unsampled_v2"] : [])];
      const buf = parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: fields.map((_, i) => (i === 0 ? "dims" : "dim_totals")) },
          { name: "bucket", type: "INT64", data: fields.map((_, i) => (i === 0 ? BigInt(startMs) : null)) },
          { name: "field", type: "STRING", data: fields },
          { name: "value", type: "STRING", data: ["HTTP/2", "dims", ...(certified ? ["ins_source"] : [])] },
          { name: "truncated", type: "BOOLEAN", data: fields.map(() => false) },
          { name: "requests", type: "INT64", data: [BigInt(reqs), BigInt(reqs), ...(certified ? [BigInt(0)] : [])] },
        ],
      });
      const file = {
        key: `processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=${hourStr}-c1-n${reqs}-h1.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: reqs,
        etag: `"h-${hourStr}"`,
        kind: "hour" as const,
        sources: 1,
      };
      return { file, buf };
    };
    const makeRaw = (startMs: number, hourStr: string, count: number) => {
      const buf = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(startMs + i * 1000)) },
          { name: "proto", type: "STRING", data: Array(count).fill("HTTP/2") },
          { name: "status", type: "INT32", data: Array(count).fill(200) },
          { name: "_fla_source_fields_v1", type: "STRING", data: Array(count).fill(sourceMarker(["timestamp", "proto", "status"])) },
        ],
      });
      const file = {
        key: `processed/request/year=2026/month=12/day=20/hour=${hourStr}/part-0.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: count,
        etag: `"raw-${hourStr}"`,
      };
      return { file, buf };
    };

    const b0 = makeHour(H0, "10", 10, true);
    const b1 = makeHour(H1, "11", 20, true);
    const w0 = makeHour(H2, "12", 5, true);
    const r0 = makeRaw(H0, "10", 10);
    const r1 = makeRaw(H1, "11", 7);

    const rawListings: Array<{ from: string; to: string }> = [];
    const fetchedFiles: string[] = [];
    const bufs: Record<string, ArrayBuffer> = {
      [b0.file.key]: b0.buf,
      [w0.file.key]: w0.buf,
      [r0.file.key]: r0.buf,
      [r1.file.key]: r1.buf,
    };
    const src = {
      cacheScope: `insights-recovery-missing-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const from = parsed.searchParams.get("from") ?? "";
        const to = parsed.searchParams.get("to") ?? "";
        const fromMs = Date.parse(from);
        const toMs = Date.parse(to);
        if (parsed.searchParams.get("view") === "summary") {
          const all = [b0.file, b1.file, w0.file];
          return {
            files: all.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
            complete: true,
            next_cursor: null,
          };
        }
        rawListings.push({ from, to });
        const allRaw = [r0.file, r1.file];
        return {
          files: allRaw.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        fetchedFiles.push(key);
        if (key === b1.file.key) throw new MissingCloudFileError(key);
        return { bytes: bufs[key], cached: false };
      },
    };
    const res = await insightsFromRollup(
      {
        service_id: "svc-rec",
        window_size_hrs: 1,
        baseline_hours: 2,
        clamp_end: new Date(H3).toISOString(),
        enabled_log_fields: ["timestamp", "status", "proto"],
      },
      [],
      src,
      signal,
    );
    expect(res).not.toBeNull();
    expect(res!.window_total_requests).toBe(5);
    expect(rawListings).toEqual([{ from: new Date(H1).toISOString(), to: new Date(H2).toISOString() }]);
    expect(fetchedFiles).toContain(r1.file.key);
    expect(fetchedFiles).not.toContain(r0.file.key);
    const recoveredBaseline = await insightsBaselineFromRollup(
      {
        service_id: "svc-rec",
        window_size_hrs: 1,
        baseline_hours: 2,
        clamp_end: new Date(H3).toISOString(),
      },
      [],
      src,
      signal,
    );
    // 10 requests from healthy b0 + 7 from raw r1 covering only the missing b1 hour.
    expect(recoveredBaseline?.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(17);
  });

  it("replans only the uncertified baseline hour when UNSAMPLED_INSIGHT_COVERAGE is mixed", async () => {
    const H0 = Date.UTC(2026, 11, 20, 14, 0, 0);
    const H1 = H0 + 3_600_000;
    const H2 = H1 + 3_600_000;
    const makeHour = (startMs: number, hourStr: string, reqs: number, certified: boolean) => {
      const fields = ["proto", "proto", ...(certified ? ["!sampling:unsampled_v2"] : [])];
      const buf = parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: fields.map((_, i) => (i === 0 ? "dims" : "dim_totals")) },
          { name: "bucket", type: "INT64", data: fields.map((_, i) => (i === 0 ? BigInt(startMs) : null)) },
          { name: "field", type: "STRING", data: fields },
          { name: "value", type: "STRING", data: ["HTTP/2", "dims", ...(certified ? ["ins_source"] : [])] },
          { name: "truncated", type: "BOOLEAN", data: fields.map(() => false) },
          { name: "requests", type: "INT64", data: [BigInt(reqs), BigInt(reqs), ...(certified ? [BigInt(0)] : [])] },
        ],
      });
      const file = {
        key: `processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=${hourStr}-c1-n${reqs}-h1.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: reqs,
        etag: `"h-${hourStr}"`,
        kind: "hour" as const,
        sources: 1,
      };
      return { file, buf };
    };
    const makeRaw = (startMs: number, hourStr: string, count: number) => {
      const buf = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(startMs + i * 1000)) },
          { name: "proto", type: "STRING", data: Array(count).fill("HTTP/2") },
          { name: "status", type: "INT32", data: Array(count).fill(200) },
          { name: "_fla_source_fields_v1", type: "STRING", data: Array(count).fill(sourceMarker(["timestamp", "proto", "status"])) },
        ],
      });
      const file = {
        key: `processed/request/year=2026/month=12/day=20/hour=${hourStr}/part-0.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: count,
        etag: `"raw-${hourStr}"`,
      };
      return { file, buf };
    };

    const b0 = makeHour(H0, "14", 10, true);
    const b1 = makeHour(H1, "15", 20, false);
    const r0 = makeRaw(H0, "14", 10);
    const r1 = makeRaw(H1, "15", 6);
    const fetchedFiles: string[] = [];
    const bufs: Record<string, ArrayBuffer> = {
      [b0.file.key]: b0.buf,
      [b1.file.key]: b1.buf,
      [r0.file.key]: r0.buf,
      [r1.file.key]: r1.buf,
    };
    const src = {
      cacheScope: `insights-recovery-unsampled-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const pool = parsed.searchParams.get("view") === "summary" ? [b0.file, b1.file] : [r0.file, r1.file];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        fetchedFiles.push(key);
        return { bytes: bufs[key], cached: false };
      },
    };
    const baseline = await insightsBaselineFromRollup(
      { service_id: "svc-unsampled", window_size_hrs: 1, baseline_hours: 2, clamp_end: new Date(H2 + 3_600_000).toISOString() },
      [],
      src,
      signal,
    );
    expect(baseline).not.toBeNull();
    expect(baseline!.rollup.present?.has("ins_source/!sampling:unsampled_v2")).toBe(true);
    expect(baseline!.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(16);
    expect(fetchedFiles).toContain(r1.file.key);
    expect(fetchedFiles).not.toContain(r0.file.key);
  });

  it("does not re-list already-fetched uncovered raw intervals during certification recovery", async () => {
    const H0 = Date.UTC(2026, 11, 20, 14, 0, 0);
    const H1 = H0 + 3_600_000;
    const H2 = H1 + 3_600_000;
    const H3 = H2 + 3_600_000;
    const makeHour = (startMs: number, hourStr: string, reqs: number, certified: boolean) => {
      const fields = ["proto", "proto", ...(certified ? ["!sampling:unsampled_v2"] : [])];
      const buf = parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: fields.map((_, i) => (i === 0 ? "dims" : "dim_totals")) },
          { name: "bucket", type: "INT64", data: fields.map((_, i) => (i === 0 ? BigInt(startMs) : null)) },
          { name: "field", type: "STRING", data: fields },
          { name: "value", type: "STRING", data: ["HTTP/2", "dims", ...(certified ? ["ins_source"] : [])] },
          { name: "truncated", type: "BOOLEAN", data: fields.map(() => false) },
          { name: "requests", type: "INT64", data: [BigInt(reqs), BigInt(reqs), ...(certified ? [BigInt(0)] : [])] },
        ],
      });
      const file = {
        key: `processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=${hourStr}-c1-n${reqs}-h1.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: reqs,
        etag: `"hc-${hourStr}"`,
        kind: "hour" as const,
        sources: 1,
      };
      return { file, buf };
    };
    const makeRaw = (startMs: number, hourStr: string, count: number) => {
      const buf = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(startMs + i * 1000)) },
          { name: "proto", type: "STRING", data: Array(count).fill("HTTP/2") },
          { name: "status", type: "INT32", data: Array(count).fill(200) },
          { name: "_fla_source_fields_v1", type: "STRING", data: Array(count).fill(sourceMarker(["timestamp", "proto", "status"])) },
        ],
      });
      const file = {
        key: `processed/request/year=2026/month=12/day=20/hour=${hourStr}/part-0.parquet`,
        start: new Date(startMs).toISOString(),
        end: new Date(startMs + 3_600_000).toISOString(),
        size: buf.byteLength,
        rows: count,
        etag: `"rc-${hourStr}"`,
      };
      return { file, buf };
    };

    // Baseline is [H0, H3): H0 is certified, H1 is uncertified, and H2 is uncovered (no hour_bundle).
    const b0 = makeHour(H0, "14", 10, true);
    const b1 = makeHour(H1, "15", 20, false);
    const w0 = makeHour(H3, "17", 15, true);
    const r1 = makeRaw(H1, "15", 6);
    const r2 = makeRaw(H2, "16", 8);
    const rawListings: string[] = [];
    const bufs: Record<string, ArrayBuffer> = {
      [b0.file.key]: b0.buf,
      [b1.file.key]: b1.buf,
      [w0.file.key]: w0.buf,
      [r1.file.key]: r1.buf,
      [r2.file.key]: r2.buf,
    };
    const src = {
      cacheScope: `insights-no-relist-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const from = parsed.searchParams.get("from") ?? "";
        const to = parsed.searchParams.get("to") ?? "";
        const fromMs = Date.parse(from);
        const toMs = Date.parse(to);
        const isSummary = parsed.searchParams.get("view") === "summary";
        if (!isSummary) rawListings.push(`${from}|${to}`);
        const pool = isSummary ? [b0.file, b1.file, w0.file] : [r1.file, r2.file];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key], cached: false };
      },
    };
    const res = await insightsFromRollup(
      withSettings({
        service_id: "svc-no-relist",
        window_size_hrs: 1,
        baseline_hours: 3,
        clamp_end: new Date(H3 + 3_600_000).toISOString(),
        earliest_log_at: new Date(H0).toISOString(),
      }),
      [],
      src,
      signal,
    );
    expect(res).not.toBeNull();
    // H2 raw range was fetched once during initial discovery and must NOT be re-listed when H1 recovers.
    const h2Listing = `${new Date(H2).toISOString()}|${new Date(H3).toISOString()}`;
    expect(rawListings.filter((entry) => entry === h2Listing)).toHaveLength(1);
    expect(rawListings).toContain(`${new Date(H1).toISOString()}|${new Date(H2).toISOString()}`);
  });
});

describe("fastly_error_spike summary rollup", () => {
  const H0 = Date.UTC(2026, 11, 20, 14, 0, 0);
  const H1 = H0 + HOUR;
  const H2 = H1 + HOUR;

  function makeSummaryBuf(
    startMs: number,
    entries: readonly [string, number][],
    opts: { truncated?: boolean; missingSource?: boolean } = {},
  ): ArrayBuffer {
    const totalReqs = entries.reduce((sum, [, n]) => sum + n, 0) || 1;
    const sourceFields = [
      ...(opts.missingSource ? [] : ["fastly_error"]),
      "!sampling:unsampled_v2",
      "!status:positive_v1",
      "!source_coverage:complete_v1",
    ];
    type SummaryRow = {
      bundle: string;
      bucket: number | null;
      field: string | null;
      value: string | null;
      truncated: boolean | null;
      requests: number | null;
      count: number | null;
    };
    const rows: SummaryRow[] = [
      { bundle: "dims", bucket: startMs, field: "proto", value: "HTTP/2", truncated: null, requests: totalReqs, count: null },
      { bundle: "dim_totals", bucket: null, field: "proto", value: "dims", truncated: false, requests: totalReqs, count: null },
      { bundle: "field_totals", bucket: startMs, field: "fastly_error", value: null, truncated: Boolean(opts.truncated), requests: null, count: entries.reduce((sum, [, n]) => sum + n, 0) },
      ...entries.map(([code, count]) => ({
        bundle: "all_fields",
        bucket: startMs,
        field: "fastly_error",
        value: code,
        truncated: null,
        requests: null,
        count,
      })),
      ...sourceFields.map((field) => ({
        bundle: "dim_totals",
        bucket: null,
        field,
        value: "ins_source",
        truncated: false,
        requests: 0,
        count: null,
      })),
    ];
    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
        { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
      ],
    });
  }

  function makeRawBuf(startMs: number, values: readonly (string | null)[]): ArrayBuffer {
    const marker = sourceMarker(["timestamp", "status", "fastly_error", "sample_prob"]);
    return parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: values.map((_, i) => new Date(startMs + i * 1000)) },
        { name: "status", type: "INT32", data: values.map(() => 200) },
        { name: "sample_prob", type: "DOUBLE", data: values.map(() => 1.0) },
        { name: "fastly_error", type: "STRING", data: [...values] },
        { name: "_fla_source_fields_v1", type: "STRING", data: values.map(() => marker) },
      ],
    });
  }

  function expandEntries(entries: readonly [string | null, number][]): (string | null)[] {
    const out: (string | null)[] = [];
    for (const [code, count] of entries) {
      for (let i = 0; i < count; i++) out.push(code);
    }
    return out;
  }

  async function runFromSummaries(
    bBuf: ArrayBuffer,
    wBuf: ArrayBuffer,
    enabled?: readonly string[],
  ) {
    const bKey = "processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=14-c1-n10-hfe1.parquet";
    const wKey = "processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=15-c1-n10-hfe2.parquet";
    const bufs: Record<string, ArrayBuffer> = { [bKey]: bBuf, [wKey]: wBuf };
    const files = [
      { key: bKey, start: new Date(H0).toISOString(), end: new Date(H1).toISOString(), size: bBuf.byteLength, rows: 10, etag: '"fe1"', kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: wBuf.byteLength, rows: 10, etag: '"fe2"', kind: "hour" as const, sources: 1 },
    ];
    const src = {
      cacheScope: `fastly-error-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const isSummary = parsed.searchParams.get("view") === "summary";
        return {
          files: isSummary ? files.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs) : [],
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key], cached: false };
      },
    };
    const req = {
      service_id: "example",
      window_size_hrs: 1,
      baseline_hours: 1,
      clamp_end: new Date(H2).toISOString(),
      earliest_log_at: new Date(H0).toISOString(),
    };
    return (await insightsFromRollup(
      enabled ? { ...req, enabled_log_fields: [...enabled] } : withSettings(req),
      [],
      src,
      signal,
    ))!;
  }

  it("matches raw DuckDB SQL for spikes, no-spikes, empty/null exclusion, and LIMIT 15, and serves follow-up baseline", async () => {
    const filler: [string, number][] = Array.from({ length: 12 }, (_, i) => [`err_fill_${String(i + 1).padStart(2, "0")}`, 6]);
    const bRawEntries: [string | null, number][] = [
      ...filler,
      ["err_spike_warn", 5],
      ["err_spike_crit", 10],
      ["err_no_spike", 5],
      ["", 10],
      [null, 5],
    ];
    const wRawEntries: [string | null, number][] = [
      ...filler,
      ["err_spike_warn", 15],
      ["err_spike_crit", 50],
      ["err_new_crit", 20],
      ["err_dropped_16th", 5],
      ["err_no_spike", 10],
      ["err_tiny", 4],
      ["", 25],
      [null, 5],
    ];
    const bSumEntries = bRawEntries.filter((e): e is [string, number] => e[0] !== null);
    const wSumEntries = wRawEntries.filter((e): e is [string, number] => e[0] !== null);
    const bBuf = makeSummaryBuf(H0, bSumEntries);
    const wBuf = makeSummaryBuf(H1, wSumEntries);
    const bRawBuf = makeRawBuf(H0, expandEntries(bRawEntries));
    const wRawBuf = makeRawBuf(H1, expandEntries(wRawEntries));

    const rolled = await runFromSummaries(bBuf, wBuf);
    expect(rolled.deferred_detectors).not.toContain("fastly_error_spike");
    expect(insightFollowUpChunks(["fastly_error_spike"])).toEqual([
      { ids: ["fastly_error_spike"], windowOnly: false, summaryCovered: true },
    ]);

    const engine = new ParquetEngine();
    const lease = engine.lease([]);
    vi.useFakeTimers({ toFake: ["Date"], now: H2 });
    try {
      await lease.ingestFile("fe-base.parquet", "fe-base.parquet", bRawBuf);
      await lease.ingestFile("fe-win.parquet", "fe-win.parquet", wRawBuf);
      const raw = await queryCloudInsights(
        { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(H2).toISOString(), detectors: ["fastly_error_spike"] },
        { signal, maskIps: false, filters: [], engine: lease.readContext() },
      );
      const rolledCard = rolled.insights.find((c) => c.id === "fastly_error_spike")!;
      const rawCard = raw.insights.find((c) => c.id === "fastly_error_spike")!;
      expect(rolledCard).toEqual(rawCard);
      expect(rolledCard.severity).toBe("critical");
      expect(rolledCard.items.map((item) => [item.label, item.severity, item.current_val, item.baseline_val])).toEqual([
        ["err_spike_crit", "critical", 50, 10],
        ["err_new_crit", "critical", 20, 0],
        ["err_spike_warn", "warning", 15, 5],
      ]);

      const baselineRes: RollupResult = {
        rollup: (await decodeRollup(bBuf, 300_000, INSIGHTS_BASELINE_SUMMARY_SPEC))!,
        dataFromMs: H0,
        dataThroughMs: H1,
      };
      const followUp = await queryCloudInsights(
        { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(H2).toISOString(), detectors: ["fastly_error_spike"] },
        { signal, maskIps: false, filters: [], engine: lease.readContext(), baseline: baselineRes },
      );
      expect(followUp.deferred_detectors).not.toContain("fastly_error_spike");
      expect(followUp.insights.find((c) => c.id === "fastly_error_spike")).toEqual(rawCard);
    } finally {
      vi.useRealTimers();
      lease.release();
      await engine.reset();
    }

    const residual = INSIGHTS_RESIDUAL.accumulate(H0, H1);
    await residual.add(bRawBuf);
    const residualRollup = residual.finish();
    expect(residualRollup.present?.has("ins_source/fastly_error")).toBe(true);
    expect(residualRollup.uncutGroups?.has("all_fields/fastly_error")).toBe(true);
    expect(residualRollup.fields.get("fastly_error")?.get("err_spike_warn")).toBe(5);
    expect(residualRollup.fields.get("fastly_error")?.get("")).toBe(10);
  });

  it("reports clean when no code spikes and defers when truncated or missing ins_source", async () => {
    const clean = await runFromSummaries(
      makeSummaryBuf(H0, [["err_steady", 10]]),
      makeSummaryBuf(H1, [["err_steady", 10], ["err_tiny", 4]]),
    );
    expect(clean.deferred_detectors).not.toContain("fastly_error_spike");
    expect(clean.insights.find((c) => c.id === "fastly_error_spike")).toMatchObject({
      severity: "clean",
      items: [],
    });

    const truncBase = await runFromSummaries(
      makeSummaryBuf(H0, [["err_spike", 5]], { truncated: true }),
      makeSummaryBuf(H1, [["err_spike", 25]]),
    );
    expect(truncBase.deferred_detectors).toContain("fastly_error_spike");

    const truncWin = await runFromSummaries(
      makeSummaryBuf(H0, [["err_spike", 5]]),
      makeSummaryBuf(H1, [["err_spike", 25]], { truncated: true }),
    );
    expect(truncWin.deferred_detectors).toContain("fastly_error_spike");

    const noSourceBase = await runFromSummaries(
      makeSummaryBuf(H0, [["err_spike", 5]], { missingSource: true }),
      makeSummaryBuf(H1, [["err_spike", 25]]),
    );
    expect(noSourceBase.deferred_detectors).toContain("fastly_error_spike");

    const noSourceWin = await runFromSummaries(
      makeSummaryBuf(H0, [["err_spike", 5]]),
      makeSummaryBuf(H1, [["err_spike", 25]], { missingSource: true }),
    );
    expect(noSourceWin.deferred_detectors).toContain("fastly_error_spike");

    settings.off.add("fastly_error");
    try {
      const disabled = await runFromSummaries(
        makeSummaryBuf(H0, [["err_spike", 5]]),
        makeSummaryBuf(H1, [["err_spike", 25]]),
        [...new Set(INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields))].filter((field) => field !== "fastly_error"),
      );
      expect(disabled.deferred_detectors).not.toContain("fastly_error_spike");
      expect(disabled.unavailable_detectors?.some((d) => d.id === "fastly_error_spike")).toBe(true);
    } finally {
      settings.off.delete("fastly_error");
    }
  });
});

describe("ddos_detection_events summary short-circuit and coverage preservation", () => {
  const H0 = Date.UTC(2026, 11, 20, 14, 0, 0);
  const H1 = H0 + HOUR;
  const H2 = H1 + HOUR;

  function makeDdosSummaryBuf(
    startMs: number,
    ddosEntries: readonly [string, number][],
    opts: { truncated?: boolean; missingSource?: boolean; omitFieldTotals?: boolean } = {},
  ): ArrayBuffer {
    const sources = [
      "!sampling:unsampled_v2",
      "!status:positive_v1",
      "!source_coverage:complete_v1",
      ...(opts.missingSource ? [] : ["ddos_detected"]),
      "waf_sig",
      "transport",
      "tls_ciphers_sha",
      "ip",
    ];
    const rows: Array<{
      bundle: string; bucket: number | null; field: string; value: string | null;
      truncated: boolean | null; requests: number | null; count: number | null;
    }> = [
      { bundle: "dims", bucket: null, field: "proto", value: "h2", truncated: null, requests: 100, count: null },
      ...sources.map((field) => ({
        bundle: "dim_totals", bucket: null, field, value: "ins_source",
        truncated: false, requests: 0, count: null,
      })),
      { bundle: "field_ip_totals", bucket: null, field: "tls_ciphers_sha", value: null, truncated: false, requests: null, count: 100 },
      ...(opts.omitFieldTotals ? [] : [{
        bundle: "field_totals", bucket: startMs, field: "ddos_detected", value: null,
        truncated: opts.truncated ?? false, requests: null,
        count: ddosEntries.reduce((sum, [, n]) => sum + n, 0),
      }]),
      ...ddosEntries.map(([value, count]) => ({
        bundle: "all_fields", bucket: startMs, field: "ddos_detected", value,
        truncated: null, requests: null, count,
      })),
    ];
    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
        { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
      ],
    });
  }

  function makeCoverageRawBuf(startMs: number, ddosFlags: readonly (boolean | null)[]): ArrayBuffer {
    const marker = sourceMarker(["timestamp", "status", "ddos_detected", "waf_sig", "transport", "tls_ciphers_sha", "ip", "sample_prob"]);
    return parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: ddosFlags.map((_, i) => new Date(startMs + i * 1000)) },
        { name: "status", type: "INT32", data: ddosFlags.map(() => 200) },
        { name: "sample_prob", type: "DOUBLE", data: ddosFlags.map(() => 1.0) },
        { name: "ddos_detected", type: "BOOLEAN", data: [...ddosFlags] },
        { name: "waf_sig", type: "STRING", data: ddosFlags.map(() => "") },
        { name: "transport", type: "STRING", data: ddosFlags.map(() => "quic") },
        { name: "tls_ciphers_sha", type: "STRING", data: ddosFlags.map(() => "sha-1") },
        { name: "ip", type: "STRING", data: ddosFlags.map(() => "192.0.2.1") },
        { name: "_fla_source_fields_v1", type: "STRING", data: ddosFlags.map(() => marker) },
      ],
    });
  }

  async function runMixed(bBuf: ArrayBuffer, wBuf: ArrayBuffer, wRawBuf?: ArrayBuffer) {
    const bKey = "processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=14-c1-n10-hddos1.parquet";
    const wKey = "processed/summary_bundle/request/year=2026/month=12/day=20/hour_bundle=15-c1-n10-hddos2.parquet";
    const wRawKey = "processed/request/year=2026/month=12/day=20/hour=15/part-0.parquet";
    const bufs: Record<string, ArrayBuffer> = { [bKey]: bBuf, [wKey]: wBuf, ...(wRawBuf ? { [wRawKey]: wRawBuf } : {}) };
    const summaryFiles = [
      { key: bKey, start: new Date(H0).toISOString(), end: new Date(H1).toISOString(), size: bBuf.byteLength, rows: 10, etag: '"dd1"', kind: "hour" as const, sources: 1 },
      ...(wRawBuf
        ? [{ key: wKey, start: new Date(H1).toISOString(), end: new Date(H1 + 30 * 60_000).toISOString(), size: wBuf.byteLength, rows: 10, etag: '"dd2"', kind: "hour" as const, sources: 1 }]
        : [{ key: wKey, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: wBuf.byteLength, rows: 10, etag: '"dd2"', kind: "hour" as const, sources: 1 }]),
    ];
    const rawFiles = wRawBuf
      ? [{ key: wRawKey, start: new Date(H1 + 30 * 60_000).toISOString(), end: new Date(H2).toISOString(), size: wRawBuf.byteLength, rows: 4, etag: '"dr1"' }]
      : [];
    const src = {
      cacheScope: `ddos-summary-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const isSummary = parsed.searchParams.get("view") === "summary";
        const pool = isSummary ? summaryFiles : rawFiles;
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key], cached: false };
      },
    };
    return (await insightsFromRollup(
      withSettings({
        service_id: "example",
        window_size_hrs: 1,
        baseline_hours: 1,
        clamp_end: new Date(H2).toISOString(),
        earliest_log_at: new Date(H0).toISOString(),
      }),
      [],
      src,
      signal,
    ))! as Awaited<ReturnType<typeof insightsFromRollup>> & { deferred_reasons?: Record<string, string> };
  }

  it("evaluates ddos_detection_events clean from summaries and preserves waf/http3/cipher across uncovered raw files", async () => {
    const clean = await runMixed(
      makeDdosSummaryBuf(H0, [["false", 100]]),
      makeDdosSummaryBuf(H1, [["false", 100]]),
      makeCoverageRawBuf(H1 + 30 * 60_000, [false, false, null, false]),
    );
    for (const id of ["ddos_detection_events", "waf_signal_spikes", "http3_fallback", "cipher_spread"]) {
      expect(clean.deferred_detectors, id).not.toContain(id);
    }
    expect(clean.insights.find((c) => c.id === "ddos_detection_events")).toMatchObject({
      severity: "clean",
      items: [],
    });
    expect(clean.insights.find((c) => c.id === "ddos_detection_events")?.placeholder).toBeFalsy();

    const allNull = await runMixed(
      makeDdosSummaryBuf(H0, []),
      makeDdosSummaryBuf(H1, []),
    );
    expect(allNull.deferred_detectors).not.toContain("ddos_detection_events");
    expect(allNull.insights.find((c) => c.id === "ddos_detection_events")).toMatchObject({
      severity: "clean",
      items: [],
    });
  });

  it("defers ddos_detection_events with a reason code when events exist, truncated, or missing coverage", async () => {
    const flagged = await runMixed(
      makeDdosSummaryBuf(H0, [["false", 100]]),
      makeDdosSummaryBuf(H1, [["false", 95], ["true", 5]]),
    );
    expect(flagged.deferred_detectors).toContain("ddos_detection_events");
    expect(flagged.deferred_reasons?.ddos_detection_events).toBe("ddos_events_present");

    const truncWin = await runMixed(
      makeDdosSummaryBuf(H0, [["false", 100]]),
      makeDdosSummaryBuf(H1, [["false", 100]], { truncated: true }),
    );
    expect(truncWin.deferred_detectors).toContain("ddos_detection_events");
    expect(truncWin.deferred_reasons?.ddos_detection_events).toBe("truncated:all_fields/ddos_detected");

    const noTotals = await runMixed(
      makeDdosSummaryBuf(H0, [["false", 100]]),
      makeDdosSummaryBuf(H1, [["false", 100]], { omitFieldTotals: true }),
    );
    expect(noTotals.deferred_detectors).toContain("ddos_detection_events");
    expect(noTotals.deferred_reasons?.ddos_detection_events).toBe("missing_uncut:all_fields/ddos_detected");

    const noSource = await runMixed(
      makeDdosSummaryBuf(H0, [["false", 100]]),
      makeDdosSummaryBuf(H1, [["false", 100]], { missingSource: true }),
    );
    expect(noSource.deferred_detectors).toContain("ddos_detection_events");
    expect(noSource.deferred_reasons?.ddos_detection_events).toBe("missing_source:ddos_detected");
    expect(noSource.deferred_reasons?.cache_ttl_mismatch).toBe("raw_only");
    for (const id of noSource.deferred_detectors) {
      expect(noSource.deferred_reasons?.[id], id).toBeTruthy();
    }
  });

  it("rules out content_discovery in ipDetectorsRuledOut using ins_ip/ip_win ipTotalReqs when all_fields/ip drops an IP", async () => {
    const windowRollup = (await baselineRollup()).rollup;
    windowRollup.present = new Set([
      "ins_source/ip", "ins_source/url", "ins_source/status",
      "ins_ip/ip", "ins_ip/ip_win", "ins_url/url",
    ]);
    windowRollup.truncated = new Set(["ins_ip/ip_win", "all_fields/ip"]);
    windowRollup.fields = new Map([["ip", new Map()]]);
    windowRollup.groups = new Map([
      ["ins_url", new Map([["url", new Map([["/a", { ...emptyAgg(), requests: 1000 }]])]])],
      ["ins_ip", new Map([
        ["ip", new Map([["198.51.100.9", { ...emptyAgg(), count: 25, errors: 0 }]])],
        ["ip_win", new Map([["198.51.100.9", { ...emptyAgg(), count: 25, ipTotalReqs: 100 }]])],
      ])],
    ]);
    const base = (await baselineRollup()).rollup;
    expect(ipDetectorsRuledOut(windowRollup, base, 24, 24).has("content_discovery")).toBe(true);

    // Still refuses to rule out when ipTotalReqs shows >= 70% 404s.
    windowRollup.groups.get("ins_ip")!.get("ip_win")!.set("198.51.100.9", { ...emptyAgg(), count: 25, ipTotalReqs: 30 });
    expect(ipDetectorsRuledOut(windowRollup, base, 24, 24).has("content_discovery")).toBe(false);
  });
});

  it("coalesces concurrent identical dataset=request listing calls to issue only 1 fetch per interval", async () => {
    let fetchCount = 0;
    const src = {
      fetchJson: async (path: string, options?: RequestInit) => {
        if (path.includes("/api/files") && !path.includes("view=summary")) {
          fetchCount++;
          await new Promise((resolve) => setTimeout(resolve, 50));
          return { files: [], complete: true };
        }
        return { complete: true, files: [] };
      },
      fetchFile: async () => ({ bytes: new ArrayBuffer(0), cached: false }),
      cacheScope: "test",
    };
    const req = {
      service_id: "s1",
      start: "2026-12-01T00:00:00Z",
      end: "2026-12-01T01:00:00Z",
    };
    const signal = new AbortController().signal;
    await Promise.all(
      Array.from({ length: 5 }).map(() => insightsFromRollup(withSettings(req), [], src, signal))
    );
    expect(fetchCount).toBe(1); // single coalesced superset fetch across all 5 callers
  });

  it("reuses shared raw manifest listings across exact live window and repeat baseline lookups", async () => {
    const DAY = 86_400_000;
    const MID_HOUR_END = Date.UTC(2025, 0, 9, 0, 30, 0);
    const rawIntervals: string[] = [];
    const src = {
      cacheScope: `raw-reuse-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const p = new URL(url, "http://x").searchParams;
        const from = p.get("from")!;
        const to = p.get("to")!;
        if (p.get("view") === "summary") {
          return { files: [], next_cursor: null, complete: true };
        }
        rawIntervals.push(`${from}|${to}`);
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() {
        return { bytes: new ArrayBuffer(0), cached: false };
      },
    };
    const req = {
      clamp_end: new Date(MID_HOUR_END).toISOString(),
      window_size_hrs: 24,
      baseline_hours: 24,
      earliest_log_at: new Date(MID_HOUR_END - 3 * DAY).toISOString(),
    };
    vi.useFakeTimers({ toFake: ["Date"], now: MID_HOUR_END });
    try {
      await insightsFromRollup(withSettings(req), [], src, new AbortController().signal);
      expect(rawIntervals).toEqual([
        `${new Date(MID_HOUR_END - 2 * DAY).toISOString()}|${new Date(MID_HOUR_END).toISOString()}`,
      ]);

      // Repeat lookup over an identical interval reuses the cached raw listing.
      const beforeRepeat = rawIntervals.length;
      await insightsFromRollup(withSettings(req), [], src, new AbortController().signal);
      expect(rawIntervals.length).toBe(beforeRepeat);
    } finally {
      vi.useRealTimers();
    }
  });

describe("round 9 exact-weighted v4 insights sampling", () => {
  const H0 = Date.UTC(2026, 11, 21, 10, 0, 0);
  const H1 = H0 + HOUR;
  const H2 = H1 + HOUR;

  function makeSamplingSummary(
    startMs: number,
    kvMetadata: { key: string; value: string }[],
    opts: { unsampled?: boolean } = {},
  ): ArrayBuffer {
    const sources = [
      ...(opts.unsampled ? ["!sampling:unsampled_v2"] : []),
      "!status:positive_v1",
      "!source_coverage:complete_v1",
      "ddos_detected",
      "waf_sig",
      "transport",
      "tls_ciphers_sha",
      "ip",
    ];
    const rows = [
      { bundle: "dims", bucket: null as number | null, field: "proto", value: "h2", truncated: null as boolean | null, requests: 100 as number | null, count: null as number | null },
      ...sources.map((field) => ({
        bundle: "dim_totals", bucket: null, field, value: "ins_source",
        truncated: false, requests: 0, count: null,
      })),
      { bundle: "field_ip_totals", bucket: null, field: "tls_ciphers_sha", value: null as string | null, truncated: false, requests: null, count: 100 },
      { bundle: "field_totals", bucket: startMs, field: "ddos_detected", value: null, truncated: false, requests: null, count: 100 },
      { bundle: "all_fields", bucket: startMs, field: "ddos_detected", value: "false", truncated: null, requests: null, count: 100 },
    ];
    return parquetWriteBuffer({
      kvMetadata,
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
        { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
      ],
    });
  }

  async function runPair(bBuf: ArrayBuffer, wBuf: ArrayBuffer) {
    const bKey = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=10-c1-n10-hsamp1.parquet";
    const wKey = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=11-c1-n10-hsamp2.parquet";
    const bufs: Record<string, ArrayBuffer> = { [bKey]: bBuf, [wKey]: wBuf };
    const summaryFiles = [
      { key: bKey, start: new Date(H0).toISOString(), end: new Date(H1).toISOString(), size: bBuf.byteLength, rows: 10, etag: '"sb1"', kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: wBuf.byteLength, rows: 10, etag: '"sw1"', kind: "hour" as const, sources: 1 },
    ];
    const src = {
      cacheScope: `r9-sampling-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const pool = parsed.searchParams.get("view") === "summary" ? summaryFiles : [];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key], cached: false };
      },
    };
    return (await insightsFromRollup(
      withSettings({
        service_id: "example",
        window_size_hrs: 1,
        baseline_hours: 1,
        clamp_end: new Date(H2).toISOString(),
        earliest_log_at: new Date(H0).toISOString(),
      }),
      [],
      src,
      new AbortController().signal,
    ))!;
  }

  it("emits sampling without deferring as sampling_unknown for exact-weighted v4 rollups", async () => {
    const exactV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
      { key: "flp_summary_weights_exact", value: "1" },
    ];
    const res = await runPair(makeSamplingSummary(H0, exactV4), makeSamplingSummary(H1, exactV4));
    expect(res.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    expect(Object.values(res.deferred_reasons ?? {})).not.toContain("sampling_unknown");
    expect(res._approx_note).toContain("inverse-probability");
    expect(res._approx_note).not.toContain("unverified");
  });

  it("keeps legacy v3 sampled and unverified v4 rollups deferred as sampling_unknown", async () => {
    const legacyV3 = [
      { key: "flp_summary", value: "3" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
      { key: "flp_summary_weights_exact", value: "1" },
    ];
    const v3Res = await runPair(makeSamplingSummary(H0, legacyV3), makeSamplingSummary(H1, legacyV3));
    expect(v3Res.sampling).toBeUndefined();
    expect(v3Res.deferred_reasons?.ddos_detection_events).toBe("sampling_unknown");
    expect(v3Res._approx).toBe(true);

    const v4Unverified = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
    ];
    const v4Res = await runPair(makeSamplingSummary(H0, v4Unverified), makeSamplingSummary(H1, v4Unverified));
    expect(v4Res.sampling).toBeUndefined();
    expect(v4Res.deferred_reasons?.ddos_detection_events).toBe("sampling_unknown");

    // Exact-weighted v4 window + legacy v3 sampled baseline emits window sampling and defers baseline-dependent detectors only.
    const exactV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
      { key: "flp_summary_weights_exact", value: "1" },
    ];
    const mixedRes = await runPair(makeSamplingSummary(H0, legacyV3), makeSamplingSummary(H1, exactV4));
    expect(mixedRes.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    expect(mixedRes.deferred_reasons?.ddos_detection_events).not.toBe("sampling_unknown");
    expect(mixedRes.deferred_reasons?.cache_hit_cliff).toBe("sampling_unknown");
  });

  it("reports sampling_untrusted via describeRejection and caches recovered baselines with raw-etag invalidation", async () => {
    const H3 = H2 + 3_600_000;
    const untrustedV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
    ];
    const exactV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
      { key: "flp_summary_weights_exact", value: "1" },
    ];
    const makeUnsampledSummary = (startMs: number) =>
      parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: ["dims", "dim_totals", "dim_totals"] },
          { name: "bucket", type: "INT64", data: [BigInt(startMs), null, null] },
          { name: "field", type: "STRING", data: ["proto", "proto", "!sampling:unsampled_v2"] },
          { name: "value", type: "STRING", data: ["h2", "dims", "ins_source"] },
          { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
          { name: "requests", type: "INT64", data: [BigInt(100), BigInt(100), BigInt(0)] },
          { name: "count", type: "INT64", data: [null, null, null] },
        ],
      });
    const b0Key = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=10-c1-n10-hsamprec0.parquet";
    const b1Key = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=11-c1-n10-hsamprec1.parquet";
    const wKey = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=12-c1-n10-hsamprec2.parquet";
    const rKey = "processed/request/year=2026/month=12/day=21/hour=11/window=1797850800-1797854400-rrec1-n2.parquet";
    const b0Buf = makeUnsampledSummary(H0);
    const b1Buf = makeSamplingSummary(H1, untrustedV4);
    const wBuf = makeSamplingSummary(H2, exactV4);
    const rawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(H1 + 60_000), new Date(H1 + 120_000)] },
        { name: "status", type: "INT64", data: [BigInt(200), BigInt(200)] },
        { name: "cache", type: "STRING", data: ["HIT", "MISS"] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(100), BigInt(200)] },
      ],
    });
    const summaryFiles = [
      { key: b0Key, start: new Date(H0).toISOString(), end: new Date(H1).toISOString(), size: b0Buf.byteLength, rows: 10, etag: '"srec-b0"', kind: "hour" as const, sources: 1 },
      { key: b1Key, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: b1Buf.byteLength, rows: 10, etag: '"srec-b1"', kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(H2).toISOString(), end: new Date(H3).toISOString(), size: wBuf.byteLength, rows: 10, etag: '"srec-w1"', kind: "hour" as const, sources: 1 },
    ];
    let rawEtag = '"rrec-v1"';
    const bufs: Record<string, ArrayBuffer> = { [b0Key]: b0Buf, [b1Key]: b1Buf, [wKey]: wBuf, [rKey]: rawBuf };
    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const makeSource = (cacheScope: string, telemetry: unknown[], fetched: string[]) => ({
      cacheScope,
      onRollupTelemetry: (sample: unknown) => telemetry.push(sample),
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const isSummary = parsed.searchParams.get("view") === "summary";
        const pool = isSummary
          ? summaryFiles
          : [{ key: rKey, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: rawBuf.byteLength, rows: 2, etag: rawEtag }];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        fetched.push(key);
        return { bytes: bufs[key].slice(0), cached: false };
      },
      async readDerivedFile(key: string, identity: string) {
        const hit = sharedDerived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      async writeDerivedFile(key: string, identity: string, bytes: ArrayBuffer, meta: string) {
        sharedDerived.set(`${key}|${identity}`, { bytes: bytes.slice(0), meta });
      },
    });
    const req = withSettings({
      service_id: "example",
      window_size_hrs: 1,
      baseline_hours: 2,
      clamp_end: new Date(H3).toISOString(),
      earliest_log_at: new Date(H0).toISOString(),
    });
    const scope = `r21-rec-${Math.random().toString(36).slice(2)}`;
    clearRollupQueryCache();
    const coldTelemetry: { rejectedReason?: string | null; rejectedCounts?: Record<string, number> }[] = [];
    const coldFetched: string[] = [];
    const coldRes = await insightsFromRollup(req, [], makeSource(scope, coldTelemetry, coldFetched), new AbortController().signal);
    expect(coldRes).not.toBeNull();
    expect(coldTelemetry.some((t) => t.rejectedReason === "sampling_untrusted" || (t.rejectedCounts?.sampling_untrusted ?? 0) > 0)).toBe(true);
    expect(coldFetched).toContain(rKey);
    await flushIdleWrites();
    const baselineEntry = [...sharedDerived.entries()].find(([k]) => k.includes("insights-baseline"));
    expect(baselineEntry).toBeDefined();
    expect(JSON.parse(baselineEntry![1].meta).recoveredIntervals).toHaveLength(1);
    expect(JSON.parse(baselineEntry![1].meta).resolvedRaw).toEqual([[rKey, rawBuf.byteLength, '"rrec-v1"', ""]]);

    // Warm reload: must hit the derived baseline cache without re-reading baseline summaries or recovered raw file.
    clearRollupQueryCache();
    const warmTelemetry: unknown[] = [];
    const warmFetched: string[] = [];
    const warmRes = await insightsFromRollup(req, [], makeSource(scope, warmTelemetry, warmFetched), new AbortController().signal);
    expect(warmRes).not.toBeNull();
    expect(warmFetched).not.toContain(b0Key);
    expect(warmFetched).not.toContain(b1Key);
    expect(warmFetched).not.toContain(rKey);

    // Mutating the recovered raw file's etag must invalidate the derived baseline cache and re-read raw.
    clearRollupQueryCache();
    rawEtag = '"rrec-v2"';
    const staleFetched: string[] = [];
    const staleRes = await insightsFromRollup(req, [], makeSource(scope, [], staleFetched), new AbortController().signal);
    expect(staleRes).not.toBeNull();
    expect(staleFetched).toContain(rKey);

    // Same-epoch repeat after computing a recovered baseline must hit the verified in-memory cache
    // without re-reading baseline summaries or insights-baseline.bin.
    const sameEpochDerivedReads: string[] = [];
    const sameEpochFetched: string[] = [];
    const trackingSource = {
      ...makeSource(scope, [], sameEpochFetched),
      async readDerivedFile(key: string, identity: string) {
        if (key.includes("insights-baseline")) sameEpochDerivedReads.push(key);
        const hit = sharedDerived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
    };
    const sameEpochRes = await insightsFromRollup(req, [], trackingSource, new AbortController().signal);
    expect(sameEpochRes).not.toBeNull();
    expect(sameEpochFetched).not.toContain(b0Key);
    expect(sameEpochFetched).not.toContain(b1Key);
    expect(sameEpochFetched).not.toContain(rKey);
    expect(sameEpochDerivedReads).toHaveLength(0);

    // After a warm reload populates the in-memory cache from a verifiedRecovered derived hit,
    // a subsequent call in the same epoch must hit memory without re-reading insights-baseline.bin.
    await flushIdleWrites();
    clearRollupQueryCache();
    const reloadDerivedReads: string[] = [];
    const reloadFetched: string[] = [];
    const reloadSource = {
      ...makeSource(scope, [], reloadFetched),
      async readDerivedFile(key: string, identity: string) {
        if (key.includes("insights-baseline")) reloadDerivedReads.push(key);
        const hit = sharedDerived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
    };
    expect(await insightsFromRollup(req, [], reloadSource, new AbortController().signal)).not.toBeNull();
    expect(reloadDerivedReads).toHaveLength(1);
    reloadDerivedReads.length = 0;
    reloadFetched.length = 0;
    expect(await insightsFromRollup(req, [], reloadSource, new AbortController().signal)).not.toBeNull();
    expect(reloadDerivedReads).toHaveLength(0);
    expect(reloadFetched).not.toContain(b0Key);
    expect(reloadFetched).not.toContain(b1Key);
  });

  it("reuses decoded per-file summaries across baselineManifestRevision shifts when a 2m file arrives", async () => {
    const startMs = H0;
    const midMs = H1;
    const endMs = H2;
    const b0Key = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=10-c1-n10-hrev1.parquet";
    const s1Key = "processed/summary/request/year=2026/month=12/day=21/hour=11/summary=1797850800-1797850920-w1-n2.parquet";
    const s2Key = "processed/summary/request/year=2026/month=12/day=21/hour=11/summary=1797850920-1797851040-w2-n2.parquet";
    const r1Key = "processed/request/year=2026/month=12/day=21/hour=11/window=1797850800-1797850920-w1-n2.parquet";
    const r2Key = "processed/request/year=2026/month=12/day=21/hour=11/window=1797850920-1797851040-w2-n2.parquet";
    const exactV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
      { key: "flp_summary_weights_exact", value: "1" },
    ];
    const b0Buf = makeSamplingSummary(startMs, exactV4, { unsampled: true });
    const s1Buf = makeSamplingSummary(midMs, exactV4, { unsampled: true });
    const s2Buf = makeSamplingSummary(midMs + 120_000, exactV4, { unsampled: true });
    const makeRaw = (ts: number) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(ts)] },
          { name: "status", type: "INT64", data: [BigInt(200)] },
          { name: "cache", type: "STRING", data: ["HIT"] },
          { name: "resp_bytes", type: "INT64", data: [BigInt(100)] },
        ],
      });
    const r1Buf = makeRaw(midMs + 10_000);
    const r2Buf = makeRaw(midMs + 130_000);
    const bufs: Record<string, ArrayBuffer> = { [b0Key]: b0Buf, [s1Key]: s1Buf, [s2Key]: s2Buf, [r1Key]: r1Buf, [r2Key]: r2Buf };
    const b0File = { key: b0Key, start: new Date(startMs).toISOString(), end: new Date(midMs).toISOString(), size: b0Buf.byteLength, rows: 10, etag: '"rev-b0"', kind: "hour" as const, sources: 1 };
    const s1File = { key: s1Key, start: new Date(midMs).toISOString(), end: new Date(midMs + 120_000).toISOString(), size: s1Buf.byteLength, rows: 2, etag: '"rev-s1"' };
    const s2File = { key: s2Key, start: new Date(midMs + 120_000).toISOString(), end: new Date(midMs + 240_000).toISOString(), size: s2Buf.byteLength, rows: 2, etag: '"rev-s2"' };
    const r1File = { key: r1Key, start: s1File.start, end: s1File.end, size: r1Buf.byteLength, rows: 1, etag: '"rev-r1"' };
    const r2File = { key: r2Key, start: s2File.start, end: s2File.end, size: r2Buf.byteLength, rows: 1, etag: '"rev-r2"' };
    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const makeSrc = (scope: string, fetched: string[]) => ({
      cacheScope: scope,
      fetchJson: async () => ({ files: [], next_cursor: null, complete: true }),
      fetchFile: async (key: string) => {
        fetched.push(key);
        return { bytes: bufs[key].slice(0), cached: false };
      },
      readDerivedFile: async (key: string, identity: string) => {
        const hit = sharedDerived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      writeDerivedFile: async (key: string, identity: string, bytes: ArrayBuffer, meta: string) => {
        sharedDerived.set(`${key}|${identity}`, { bytes: bytes.slice(0), meta });
      },
    });
    const req = withSettings({
      service_id: "example",
      window_size_hrs: 1,
      baseline_hours: 2,
      clamp_end: new Date(endMs + 3_600_000).toISOString(),
      earliest_log_at: new Date(startMs).toISOString(),
    });
    const scope = `r24-delta-${Math.random().toString(36).slice(2)}`;
    clearRollupQueryCache();
    const fetched1: string[] = [];
    await insightsBaselineFromRollup(
      req,
      [],
      makeSrc(scope, fetched1),
      undefined,
      INSIGHTS_BASELINE_SUMMARY_SPEC,
      { rollupManifest: { raw: { files: [r1File], complete: true }, summaries: { files: [b0File, s1File], complete: true }, summaryFirst: true } },
    );
    expect(fetched1).toContain(b0Key);
    expect(fetched1).toContain(s1Key);
    await flushIdleWrites();

    // Same epoch with a new 2-minute summary file: only the new delta file is fetched.
    const fetched2: string[] = [];
    await insightsBaselineFromRollup(
      req,
      [],
      makeSrc(scope, fetched2),
      undefined,
      INSIGHTS_BASELINE_SUMMARY_SPEC,
      { rollupManifest: { raw: { files: [r1File, r2File], complete: true }, summaries: { files: [b0File, s1File, s2File], complete: true }, summaryFirst: true } },
    );
    expect(fetched2).toEqual([s2Key]);
    await flushIdleWrites();

    // Warm reload (cleared RAM) with the shifted manifest still reuses persisted per-file rollups.
    clearRollupQueryCache();
    const fetched3: string[] = [];
    await insightsBaselineFromRollup(
      req,
      [],
      makeSrc(scope, fetched3),
      undefined,
      INSIGHTS_BASELINE_SUMMARY_SPEC,
      { rollupManifest: { raw: { files: [r1File, r2File], complete: true }, summaries: { files: [b0File, s1File, s2File], complete: true }, summaryFirst: true } },
    );
    expect(fetched3).not.toContain(b0Key);
    expect(fetched3).not.toContain(s1Key);
    expect(fetched3).not.toContain(s2Key);
  });

  it("replaces only the uncertified hour in a 6h exact-weighted v4 window and keeps summary-backed detectors evaluated", async () => {
    const startMs = H0;
    const windowStartMs = startMs + HOUR;
    const endMs = windowStartMs + 6 * HOUR;
    const exactV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
      { key: "flp_summary_weights_exact", value: "1" },
    ];
    const unverifiedV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
    ];
    const summaryFiles: {
      key: string; start: string; end: string; size: number; rows: number; etag: string; kind: "hour"; sources: number;
    }[] = [];
    const rawFiles: {
      key: string; start: string; end: string; size: number; rows: number; etag: string;
    }[] = [];
    const bufs: Record<string, ArrayBuffer> = {};
    for (let i = 0; i < 7; i++) {
      const sMs = startMs + i * HOUR;
      const eMs = sMs + HOUR;
      const hh = String(10 + i).padStart(2, "0");
      const sKey = `processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=${hh}-c1-n10-h6ew${i}.parquet`;
      const sBuf = makeSamplingSummary(sMs, i === 6 ? unverifiedV4 : exactV4);
      bufs[sKey] = sBuf;
      summaryFiles.push({
        key: sKey, start: new Date(sMs).toISOString(), end: new Date(eMs).toISOString(),
        size: sBuf.byteLength, rows: 10, etag: `"h6ew-s${i}"`, kind: "hour", sources: 1,
      });
      const rKey = `processed/request/year=2026/month=12/day=21/hour=${hh}/window=${Math.floor(sMs / 1000)}-${Math.floor(eMs / 1000)}-r6ew${i}-n1.parquet`;
      const rBuf = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(sMs + 60_000)] },
          { name: "status", type: "INT64", data: [BigInt(200)] },
          { name: "cache", type: "STRING", data: ["HIT"] },
          { name: "resp_bytes", type: "INT64", data: [BigInt(100)] },
          { name: "ddos_detected", type: "BOOLEAN", data: [false] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [sourceMarker(["timestamp", "status", "cache", "resp_bytes", "ddos_detected"])] },
        ],
      });
      bufs[rKey] = rBuf;
      rawFiles.push({
        key: rKey, start: new Date(sMs).toISOString(), end: new Date(eMs).toISOString(),
        size: rBuf.byteLength, rows: 1, etag: `"h6ew-r${i}"`,
      });
    }
    const rawListings: Array<{ from: string; to: string }> = [];
    const fetchedFiles: string[] = [];
    const src = {
      cacheScope: `r25-6h-exact-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const from = parsed.searchParams.get("from") ?? "";
        const to = parsed.searchParams.get("to") ?? "";
        const fromMs = Date.parse(from);
        const toMs = Date.parse(to);
        const isSummary = parsed.searchParams.get("view") === "summary";
        if (!isSummary) rawListings.push({ from, to });
        const pool = isSummary ? summaryFiles : rawFiles;
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        fetchedFiles.push(key);
        return { bytes: bufs[key].slice(0), cached: false };
      },
    };
    const res = await insightsFromRollup(
      withSettings({
        service_id: "example",
        window_size_hrs: 6,
        baseline_hours: 1,
        clamp_end: new Date(endMs).toISOString(),
        earliest_log_at: new Date(startMs).toISOString(),
      }),
      [],
      src,
      new AbortController().signal,
    );
    expect(res).not.toBeNull();
    expect(rawListings).toEqual([{ from: new Date(startMs + 6 * HOUR).toISOString(), to: new Date(endMs).toISOString() }]);
    expect(fetchedFiles).toContain(rawFiles[6].key);
    for (let i = 0; i < 6; i++) expect(fetchedFiles).not.toContain(rawFiles[i].key);
    expect(res!.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    expect(Object.values(res!.deferred_reasons ?? {})).not.toContain("sampling_unknown");
    expect(res!.deferred_detectors).not.toContain("ddos_detection_events");
  });

  it("replaces only the uncertified hour in a 6h unsampled_v2 window and preserves unsampled_v2", async () => {
    const startMs = H0;
    const windowStartMs = startMs + HOUR;
    const endMs = windowStartMs + 6 * HOUR;
    const v3Meta = [{ key: "flp_summary", value: "3" }];
    const summaryFiles: {
      key: string; start: string; end: string; size: number; rows: number; etag: string; kind: "hour"; sources: number;
    }[] = [];
    const rawFiles: {
      key: string; start: string; end: string; size: number; rows: number; etag: string;
    }[] = [];
    const bufs: Record<string, ArrayBuffer> = {};
    for (let i = 0; i < 7; i++) {
      const sMs = startMs + i * HOUR;
      const eMs = sMs + HOUR;
      const hh = String(10 + i).padStart(2, "0");
      const sKey = `processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=${hh}-c1-n10-h6u${i}.parquet`;
      const sBuf = makeSamplingSummary(sMs, v3Meta, { unsampled: i !== 6 });
      bufs[sKey] = sBuf;
      summaryFiles.push({
        key: sKey, start: new Date(sMs).toISOString(), end: new Date(eMs).toISOString(),
        size: sBuf.byteLength, rows: 10, etag: `"h6u-s${i}"`, kind: "hour", sources: 1,
      });
      const rKey = `processed/request/year=2026/month=12/day=21/hour=${hh}/window=${Math.floor(sMs / 1000)}-${Math.floor(eMs / 1000)}-r6u${i}-n1.parquet`;
      const rBuf = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(sMs + 60_000)] },
          { name: "status", type: "INT64", data: [BigInt(200)] },
          { name: "cache", type: "STRING", data: ["HIT"] },
          { name: "resp_bytes", type: "INT64", data: [BigInt(100)] },
          { name: "ddos_detected", type: "BOOLEAN", data: [false] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [sourceMarker(["timestamp", "status", "cache", "resp_bytes", "ddos_detected"])] },
        ],
      });
      bufs[rKey] = rBuf;
      rawFiles.push({
        key: rKey, start: new Date(sMs).toISOString(), end: new Date(eMs).toISOString(),
        size: rBuf.byteLength, rows: 1, etag: `"h6u-r${i}"`,
      });
    }
    const rawListings: Array<{ from: string; to: string }> = [];
    const fetchedFiles: string[] = [];
    const src = {
      cacheScope: `r25-6h-unsampled-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const from = parsed.searchParams.get("from") ?? "";
        const to = parsed.searchParams.get("to") ?? "";
        const fromMs = Date.parse(from);
        const toMs = Date.parse(to);
        const isSummary = parsed.searchParams.get("view") === "summary";
        if (!isSummary) rawListings.push({ from, to });
        const pool = isSummary ? summaryFiles : rawFiles;
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        fetchedFiles.push(key);
        return { bytes: bufs[key].slice(0), cached: false };
      },
    };
    const res = await insightsFromRollup(
      withSettings({
        service_id: "example",
        window_size_hrs: 6,
        baseline_hours: 1,
        clamp_end: new Date(endMs).toISOString(),
        earliest_log_at: new Date(startMs).toISOString(),
      }),
      [],
      src,
      new AbortController().signal,
    );
    expect(res).not.toBeNull();
    expect(rawListings).toEqual([{ from: new Date(startMs + 6 * HOUR).toISOString(), to: new Date(endMs).toISOString() }]);
    expect(fetchedFiles).toContain(rawFiles[6].key);
    for (let i = 0; i < 6; i++) expect(fetchedFiles).not.toContain(rawFiles[i].key);
    expect(res!.sampling).toBeUndefined();
    expect(Object.values(res!.deferred_reasons ?? {})).not.toContain("sampling_unknown");
    expect(res!.deferred_detectors).not.toContain("ddos_detection_events");
  });

  it("bails out without listing raw files when every summary in a window is uncertified", async () => {
    const startMs = H0;
    const windowStartMs = startMs + HOUR;
    const endMs = windowStartMs + 6 * HOUR;
    const legacyV3 = [{ key: "flp_summary", value: "3" }];
    const summaryFiles: {
      key: string; start: string; end: string; size: number; rows: number; etag: string; kind: "hour"; sources: number;
    }[] = [];
    const bufs: Record<string, ArrayBuffer> = {};
    for (let i = 0; i < 7; i++) {
      const sMs = startMs + i * HOUR;
      const eMs = sMs + HOUR;
      const hh = String(10 + i).padStart(2, "0");
      const sKey = `processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=${hh}-c1-n10-h6all${i}.parquet`;
      const sBuf = makeSamplingSummary(sMs, legacyV3, { unsampled: false });
      bufs[sKey] = sBuf;
      summaryFiles.push({
        key: sKey, start: new Date(sMs).toISOString(), end: new Date(eMs).toISOString(),
        size: sBuf.byteLength, rows: 10, etag: `"h6all-s${i}"`, kind: "hour", sources: 1,
      });
    }
    const rawListings: string[] = [];
    const src = {
      cacheScope: `r25-6h-allbad-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const isSummary = parsed.searchParams.get("view") === "summary";
        if (!isSummary) rawListings.push(url);
        const pool = isSummary
          ? summaryFiles
          : [{ key: "processed/request/raw.parquet", start: new Date(startMs).toISOString(), end: new Date(endMs).toISOString(), size: 100, rows: 1, etag: '"r-allbad"' }];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key].slice(0), cached: false };
      },
    };
    const res = await insightsFromRollup(
      withSettings({
        service_id: "example",
        window_size_hrs: 6,
        baseline_hours: 1,
        clamp_end: new Date(endMs).toISOString(),
        earliest_log_at: new Date(startMs).toISOString(),
      }),
      [],
      src,
      new AbortController().signal,
    );
    expect(res).not.toBeNull();
    expect(rawListings).toEqual([]);
    expect(res!.sampling).toBeUndefined();
    expect(res!.deferred_reasons?.ddos_detection_events).toBe("sampling_unknown");
  });

  it("treats weightsExact === true with minSampleProb === 1 as exact without deferring as sampling_unknown", async () => {
    const H3 = H2 + HOUR;
    const bKey = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=10-c1-n10-hprob1b.parquet";
    const wKey = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=11-c1-n10-hprob1w.parquet";
    const v3Meta = [{ key: "flp_summary", value: "3" }];
    const bBuf = makeSamplingSummary(H0, v3Meta, { unsampled: false });
    const wBuf = makeSamplingSummary(H1, v3Meta, { unsampled: true });
    const decodedBase = (await decodeRollup(bBuf, 300_000, INSIGHTS_BASELINE_SUMMARY_SPEC))!;
    const exactProbOne = { ...decodedBase, weightsExact: true, minSampleProb: 1 };
    const serializedBase = serializeDecodedRollup(exactProbOne);
    const derivedMeta = JSON.stringify({ v: 2, from: H0, through: H1, missing: [] });
    const summaryFiles = [
      { key: bKey, start: new Date(H0).toISOString(), end: new Date(H1).toISOString(), size: bBuf.byteLength, rows: 10, etag: '"p1-b"', kind: "hour" as const, sources: 1 },
      { key: wKey, start: new Date(H1).toISOString(), end: new Date(H2).toISOString(), size: wBuf.byteLength, rows: 10, etag: '"p1-w"', kind: "hour" as const, sources: 1 },
    ];
    const bufs: Record<string, ArrayBuffer> = { [bKey]: bBuf, [wKey]: wBuf };
    const src = {
      cacheScope: `r25-prob1-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const pool = parsed.searchParams.get("view") === "summary" ? summaryFiles : [];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key].slice(0), cached: false };
      },
      async readDerivedFile(key: string) {
        if (key.includes("insights-baseline")) {
          return { byteLength: serializedBase.byteLength, meta: derivedMeta, bytes: async () => serializedBase.slice(0) };
        }
        return null;
      },
    };
    const res = await insightsFromRollup(
      withSettings({
        service_id: "example",
        window_size_hrs: 1,
        baseline_hours: 1,
        clamp_end: new Date(H3 - HOUR).toISOString(),
        earliest_log_at: new Date(H0).toISOString(),
      }),
      [],
      src,
      new AbortController().signal,
    );
    expect(res).not.toBeNull();
    expect(res!.sampling).toBeUndefined();
    expect(Object.values(res!.deferred_reasons ?? {})).not.toContain("sampling_unknown");
    expect(res!.deferred_reasons?.cache_hit_cliff).not.toBe("sampling_unknown");
  });

  it("accepts exact-weighted sampled v4 baselines in insightsBaselineFromRollup across caches and preserves sampling metadata in insightsBaselineRollup", async () => {
    const exactV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
      { key: "flp_summary_weights_exact", value: "1" },
    ];
    const bKey = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=10-c1-n10-hbwv4.parquet";
    const bBuf = makeSamplingSummary(H0, exactV4, { unsampled: false });
    const summaryFiles = [
      { key: bKey, start: new Date(H0).toISOString(), end: new Date(H1).toISOString(), size: bBuf.byteLength, rows: 10, etag: '"bwv4-1"', kind: "hour" as const, sources: 1 },
    ];
    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const fetched: string[] = [];
    const makeSrc = (cacheScope: string) => ({
      cacheScope,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
        const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
        const pool = parsed.searchParams.get("view") === "summary" ? summaryFiles : [];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        fetched.push(key);
        return { bytes: bBuf.slice(0), cached: false };
      },
      async readDerivedFile(key: string, identity: string) {
        const hit = sharedDerived.get(`${key}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      async writeDerivedFile(key: string, identity: string, bytes: ArrayBuffer, meta: string) {
        sharedDerived.set(`${key}|${identity}`, { bytes: bytes.slice(0), meta });
      },
    });
    const req = withSettings({
      service_id: "example",
      window_size_hrs: 1,
      baseline_hours: 1,
      clamp_end: new Date(H2).toISOString(),
      earliest_log_at: new Date(H0).toISOString(),
    });
    const scope = `r26-bwv4-${Math.random().toString(36).slice(2)}`;
    clearRollupQueryCache();
    const cold = await insightsBaselineFromRollup(req, [], makeSrc(scope), new AbortController().signal);
    expect(cold).not.toBeNull();
    expect(cold!.rollup.weightsExact).toBe(true);
    expect(cold!.rollup.minSampleProb).toBe(0.25);
    expect(cold!.rollup.dims.get("proto")?.get("h2")?.requests).toBe(100);
    const slim = insightsBaselineRollup(cold!);
    expect(slim.rollup.weightsExact).toBe(true);
    expect(slim.rollup.minSampleProb).toBe(0.25);
    await flushIdleWrites();

    // In-memory cache hit.
    const memHit = await insightsBaselineFromRollup(req, [], makeSrc(scope), new AbortController().signal);
    expect(memHit).not.toBeNull();
    expect(memHit!.rollup.weightsExact).toBe(true);
    expect(memHit!.rollup.minSampleProb).toBe(0.25);

    // Derived OPFS cache hit after RAM clear.
    clearRollupQueryCache();
    fetched.length = 0;
    const derivedHit = await insightsBaselineFromRollup(req, [], makeSrc(scope), new AbortController().signal);
    expect(derivedHit).not.toBeNull();
    expect(derivedHit!.rollup.weightsExact).toBe(true);
    expect(derivedHit!.rollup.minSampleProb).toBe(0.25);
    expect(fetched).toEqual([]);
  });

  it("aborts without whole-span raw recovery when every summary is uncertified despite an unsampled raw tail, and logs bundle diagnostics", async () => {
    const startMs = H0;
    const windowStartMs = startMs + HOUR;
    const endMs = windowStartMs + 2 * HOUR;
    const unverifiedV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
    ];
    const b0Key = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=10-c1-n10-hdiag0.parquet";
    const w0Key = "processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=11-c1-n10-hdiag1.parquet";
    const tailRawKey = "processed/request/year=2026/month=12/day=21/hour=12/window=open-tail-n1.parquet";
    const b0Buf = makeSamplingSummary(startMs, unverifiedV4, { unsampled: false });
    const w0Buf = makeSamplingSummary(windowStartMs, unverifiedV4, { unsampled: false });
    const tailBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(windowStartMs + HOUR + 60_000)] },
        { name: "status", type: "INT64", data: [BigInt(200)] },
        { name: "cache", type: "STRING", data: ["HIT"] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(100)] },
        { name: "ddos_detected", type: "BOOLEAN", data: [false] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [sourceMarker(["timestamp", "status", "cache", "resp_bytes", "ddos_detected"])] },
      ],
    });
    const summaryFiles = [
      { key: b0Key, start: new Date(startMs).toISOString(), end: new Date(windowStartMs).toISOString(), size: b0Buf.byteLength, rows: 10, etag: '"diag-b0"', kind: "hour" as const, sources: 1 },
      { key: w0Key, start: new Date(windowStartMs).toISOString(), end: new Date(windowStartMs + HOUR).toISOString(), size: w0Buf.byteLength, rows: 10, etag: '"diag-w0"', kind: "hour" as const, sources: 1 },
    ];
    const rawFiles = [
      { key: tailRawKey, start: new Date(windowStartMs + HOUR).toISOString(), end: new Date(endMs).toISOString(), size: tailBuf.byteLength, rows: 1, etag: '"diag-tail"' },
    ];
    const bufs: Record<string, ArrayBuffer> = { [b0Key]: b0Buf, [w0Key]: w0Buf, [tailRawKey]: tailBuf };
    const rawListings: Array<{ from: string; to: string }> = [];
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const src = {
        cacheScope: `r26-diag-${Math.random().toString(36).slice(2)}`,
        async fetchJson(url: string) {
          const parsed = new URL(url, "http://localhost");
          const from = parsed.searchParams.get("from") ?? "";
          const to = parsed.searchParams.get("to") ?? "";
          const fromMs = Date.parse(from);
          const toMs = Date.parse(to);
          const isSummary = parsed.searchParams.get("view") === "summary";
          if (!isSummary) rawListings.push({ from, to });
          const pool = isSummary ? summaryFiles : rawFiles;
          return {
            files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
            complete: true,
            next_cursor: null,
          };
        },
        async fetchFile(key: string) {
          return { bytes: bufs[key].slice(0), cached: false };
        },
      };
      const res = await insightsFromRollup(
        withSettings({
          service_id: "example",
          window_size_hrs: 2,
          baseline_hours: 1,
          clamp_end: new Date(endMs).toISOString(),
          earliest_log_at: new Date(startMs).toISOString(),
        }),
        [],
        src,
        new AbortController().signal,
      );
      expect(res).not.toBeNull();
      // Only the genuinely uncovered tail hour should be listed via view=raw; bundled hours must not trigger whole-span raw recovery.
      expect(rawListings).toEqual([{ from: new Date(windowStartMs + HOUR).toISOString(), to: new Date(endMs).toISOString() }]);
      expect(res!.sampling).toBeUndefined();
      expect(res!.deferred_reasons?.ddos_detection_events).toBe("sampling_unknown");
      const diagLogs = warnSpy.mock.calls
        .map((args) => args.join(" "))
        .filter((msg) => msg.includes("fla: rollup sampling_untrusted"));
      expect(diagLogs.some((msg) => msg.includes(b0Key) && msg.includes("v=4 exactMeta=0 minProb=0.25 unsampled=0"))).toBe(true);
      expect(diagLogs.some((msg) => msg.includes(w0Key) && msg.includes("v=4 exactMeta=0 minProb=0.25 unsampled=0"))).toBe(true);

      // insightsBaselineFromRollup must also fail closed on uncertified v4 and emit diagnostics.
      const baseRes = await insightsBaselineFromRollup(
        withSettings({
          service_id: "example",
          window_size_hrs: 2,
          baseline_hours: 1,
          clamp_end: new Date(endMs).toISOString(),
          earliest_log_at: new Date(startMs).toISOString(),
        }),
        [],
        src,
        new AbortController().signal,
      );
      expect(baseRes).toBeNull();
      const insightsDiagLogs = warnSpy.mock.calls
        .map((args) => args.join(" "))
        .filter((msg) => msg.includes("fla: insights diagnostics"));
      expect(insightsDiagLogs.length).toBeGreaterThanOrEqual(1);
      expect(insightsDiagLogs.some((msg) =>
        msg.includes("deferred_reasons=")
        && msg.includes("sampling_unknown")
        && msg.includes("excludedSummaryKeys=")
        && msg.includes("recoveredIntervals=")
        && msg.includes("windowSamplingUnknown=true")
        && msg.includes("baselineSamplingUnknown=true")
      )).toBe(true);
      const baselineDiagLogs = warnSpy.mock.calls
        .map((args) => args.join(" "))
        .filter((msg) => msg.includes("fla: insights baseline diagnostics"));
      expect(baselineDiagLogs.some((msg) =>
        msg.includes("excludedSummaryKeys=") && msg.includes("recoveredIntervals=") && msg.includes("trustedSampling=false")
      )).toBe(true);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("caps diagnostic excludedSummaryKeys/recoveredIntervals lists and stays silent on clean trusted positive-status summaries", async () => {
    const startMs = H0;
    const hourCount = 11;
    const endMs = startMs + hourCount * HOUR;
    const unverifiedV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "0.25" },
    ];
    const cleanV4 = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_min_sample_prob", value: "1" },
    ];
    const summaryFiles: Array<{
      key: string; start: string; end: string; size: number; rows: number; etag: string; kind: "hour"; sources: number;
    }> = [];
    const rawFiles: Array<{
      key: string; start: string; end: string; size: number; rows: number; etag: string;
    }> = [];
    const bufs: Record<string, ArrayBuffer> = {};
    for (let i = 0; i < hourCount; i++) {
      const s = startMs + i * HOUR;
      const e = s + HOUR;
      const sumKey = `processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=${String(10 + i).padStart(2, "0")}-c1-n10-hcap${i}.parquet`;
      const rawKey = `processed/request/year=2026/month=12/day=21/hour=${String(10 + i).padStart(2, "0")}/window=cap-${i}.parquet`;
      // Keep one clean hour in baseline (i=9) and one in window (i=10) so certification replaces the 9 uncertified hours.
      const sumBuf = makeSamplingSummary(s, i >= 9 ? cleanV4 : unverifiedV4, { unsampled: i >= 9 });
      const rawBuf = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(s + 60_000)] },
          { name: "status", type: "INT64", data: [BigInt(200)] },
          { name: "cache", type: "STRING", data: ["HIT"] },
          { name: "resp_bytes", type: "INT64", data: [BigInt(100)] },
          { name: "ddos_detected", type: "BOOLEAN", data: [false] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [sourceMarker(["timestamp", "status", "cache", "resp_bytes", "ddos_detected"])] },
        ],
      });
      summaryFiles.push({ key: sumKey, start: new Date(s).toISOString(), end: new Date(e).toISOString(), size: sumBuf.byteLength, rows: 10, etag: `"cap-s-${i}"`, kind: "hour", sources: 1 });
      rawFiles.push({ key: rawKey, start: new Date(s).toISOString(), end: new Date(e).toISOString(), size: rawBuf.byteLength, rows: 1, etag: `"cap-r-${i}"` });
      bufs[sumKey] = sumBuf;
      bufs[rawKey] = rawBuf;
    }
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const makeSrc = (poolSummaries: typeof summaryFiles, poolRaw: typeof rawFiles) => ({
        cacheScope: `r34-cap-${Math.random().toString(36).slice(2)}`,
        async fetchJson(url: string) {
          const parsed = new URL(url, "http://localhost");
          const fromMs = Date.parse(parsed.searchParams.get("from") ?? "");
          const toMs = Date.parse(parsed.searchParams.get("to") ?? "");
          const pool = parsed.searchParams.get("view") === "summary" ? poolSummaries : poolRaw;
          return {
            files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
            complete: true,
            next_cursor: null,
          };
        },
        async fetchFile(key: string) {
          return { bytes: bufs[key].slice(0), cached: false };
        },
      });
      await insightsFromRollup(
        withSettings({
          service_id: "example",
          window_size_hrs: 1,
          baseline_hours: 10,
          clamp_end: new Date(endMs).toISOString(),
          earliest_log_at: new Date(startMs).toISOString(),
        }),
        [],
        makeSrc(summaryFiles, rawFiles),
        new AbortController().signal,
      );
      const cappedLogs = warnSpy.mock.calls
        .map((args) => args.join(" "))
        .filter((msg) => msg.includes("fla: insights diagnostics"));
      expect(cappedLogs.some((msg) => msg.includes("excludedSummaryKeys=[") && msg.includes(",...](total=9)"))).toBe(true);

      // Clean positive-status unsampled summaries without recovery emit no diagnostic warning.
      warnSpy.mockClear();
      const cleanSummaries = summaryFiles.slice(0, 2).map((f, i) => {
        const s = startMs + i * HOUR;
        const buf = makeSamplingSummary(s, cleanV4, { unsampled: true });
        const key = `${f.key}.clean`;
        bufs[key] = buf;
        return { ...f, key, size: buf.byteLength, etag: `"clean-${i}"` };
      });
      await insightsFromRollup(
        withSettings({
          service_id: "example",
          window_size_hrs: 1,
          baseline_hours: 1,
          clamp_end: new Date(startMs + 2 * HOUR).toISOString(),
          earliest_log_at: new Date(startMs).toISOString(),
        }),
        [],
        makeSrc(cleanSummaries, []),
        new AbortController().signal,
      );
      expect(warnSpy.mock.calls.map((args) => args.join(" ")).filter((msg) => msg.includes("fla: insights diagnostics"))).toEqual([]);
    } finally {
      warnSpy.mockRestore();
    }
  });
});

describe("R37 gap-targeted partial insights residual and baseline edgeOnly propagation", () => {
  const H0 = Date.UTC(2026, 11, 21, 10, 0, 0);
  const H1 = H0 + HOUR;
  const H2 = H1 + HOUR;
  const H3 = H2 + HOUR;

  const makeFullSummary = (opts: {
    startMs: number;
    hourStr: string;
    protoReqs: number;
    omitGroups?: ReadonlySet<string>;
    ipCaReqs?: number;
    routeReqs?: number;
    asnHealthReqs?: number;
    certified?: boolean;
  }) => {
    const omit = opts.omitGroups ?? new Set<string>();
    const certified = opts.certified ?? true;
    const rows: Array<{
      bundle: string; bucket: number | null; field: string; value: string | null;
      truncated: boolean | null; requests: number | null; count: number | null;
      elapsed_sum: number | null; elapsed_hist: Uint8Array | null; overhead_hist: Uint8Array | null;
      ploss_sum: number | null; ploss_count: number | null;
    }> = [
      ...(certified ? [{ bundle: "dim_totals", bucket: null, field: "!sampling:unsampled_v2", value: "ins_source", truncated: false, requests: 0, count: null, elapsed_sum: null, elapsed_hist: null, overhead_hist: null, ploss_sum: null, ploss_count: null }] : []),
      { bundle: "dim_totals", bucket: null, field: "proto", value: "dims", truncated: false, requests: opts.protoReqs, count: null, elapsed_sum: null, elapsed_hist: null, overhead_hist: null, ploss_sum: null, ploss_count: null },
      { bundle: "dims", bucket: opts.startMs, field: "proto", value: "HTTP/2", truncated: null, requests: opts.protoReqs, count: opts.protoReqs, elapsed_sum: null, elapsed_hist: null, overhead_hist: null, ploss_sum: null, ploss_count: null },
    ];
    if (!omit.has("ins_ip/ip_ca")) {
      const h = new Histogram();
      h.add(10, opts.ipCaReqs ?? 1);
      rows.push(
        { bundle: "dim_totals", bucket: null, field: "ip_ca", value: "ins_ip", truncated: false, requests: opts.ipCaReqs ?? 0, count: null, elapsed_sum: null, elapsed_hist: null, overhead_hist: null, ploss_sum: null, ploss_count: null },
        ...(opts.ipCaReqs ? [{ bundle: "ins_ip", bucket: opts.startMs, field: "ip_ca", value: "198.51.100.5", truncated: null, requests: opts.ipCaReqs, count: null, elapsed_sum: 10 * opts.ipCaReqs, elapsed_hist: h.toBytes(), overhead_hist: null, ploss_sum: null, ploss_count: null }] : []),
      );
    }
    if (!omit.has("ins_asn/health")) {
      rows.push(
        { bundle: "dim_totals", bucket: null, field: "health", value: "ins_asn", truncated: false, requests: opts.asnHealthReqs ?? 0, count: null, elapsed_sum: null, elapsed_hist: null, overhead_hist: null, ploss_sum: null, ploss_count: null },
        ...(opts.asnHealthReqs ? [{ bundle: "ins_asn", bucket: opts.startMs, field: "health", value: "64512", truncated: null, requests: opts.asnHealthReqs, count: null, elapsed_sum: null, elapsed_hist: null, overhead_hist: null, ploss_sum: 0.25, ploss_count: 1 }] : []),
      );
    }
    if (!omit.has("shield_routes/route")) {
      const oh = new Histogram();
      oh.add(30_000, opts.routeReqs ?? 1);
      rows.push(
        { bundle: "dim_totals", bucket: null, field: "route", value: "shield_routes", truncated: false, requests: opts.routeReqs ?? 0, count: null, elapsed_sum: null, elapsed_hist: null, overhead_hist: null, ploss_sum: null, ploss_count: null },
        ...(opts.routeReqs ? [{ bundle: "shield_routes", bucket: opts.startMs, field: "route", value: JSON.stringify(["EWR", "IAD"]), truncated: null, requests: opts.routeReqs, count: null, elapsed_sum: null, elapsed_hist: null, overhead_hist: oh.toBytes(), ploss_sum: null, ploss_count: null }] : []),
      );
    }
    const buf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "INT64", data: rows.map((r) => (r.bucket == null ? null : BigInt(r.bucket))) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        { name: "requests", type: "INT64", data: rows.map((r) => (r.requests == null ? null : BigInt(r.requests))) },
        { name: "count", type: "INT64", data: rows.map((r) => (r.count == null ? null : BigInt(r.count))) },
        { name: "elapsed_sum", type: "INT64", data: rows.map((r) => (r.elapsed_sum == null ? null : BigInt(r.elapsed_sum))) },
        { name: "elapsed_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.elapsed_hist) },
        { name: "overhead_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.overhead_hist) },
        { name: "ploss_sum", type: "DOUBLE", data: rows.map((r) => r.ploss_sum) },
        { name: "ploss_count", type: "INT64", data: rows.map((r) => (r.ploss_count == null ? null : BigInt(r.ploss_count))) },
      ],
    });
    const file = {
      key: `processed/summary_bundle/request/year=2026/month=12/day=21/hour_bundle=${opts.hourStr}-c1-n${opts.protoReqs}-hr37.parquet`,
      start: new Date(opts.startMs).toISOString(),
      end: new Date(opts.startMs + HOUR).toISOString(),
      size: buf.byteLength,
      rows: opts.protoReqs,
      etag: `"r37-${opts.hourStr}"`,
      kind: "hour" as const,
      sources: 1,
    };
    return { file, buf };
  };

  it("propagates edgeOnly into insightsBaselineFromRollup, drops oip/ddos_detected/shield cols, keeps ost/fastly_error, and isolates caches", async () => {
    let seed = 7;
    const noise = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const rawBuf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 50,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 100 }, (_, i) => new Date(H0 + i * 1000)) },
        { name: "sample_prob", type: "DOUBLE", data: Array(100).fill(1.0) },
        { name: "proto", type: "STRING", data: Array(100).fill("HTTP/2") },
        { name: "ost", type: "INT64", data: Array.from({ length: 100 }, (_, i) => BigInt(i % 10 === 0 ? 502 : 200)) },
        { name: "fastly_error", type: "STRING", data: Array.from({ length: 100 }, (_, i) => (i < 5 ? "err_timeout" : "")) },
        { name: "pop", type: "STRING", data: Array.from({ length: 100 }, (_, i) => (i % 2 === 0 ? "EWR" : "IAD")) },
        { name: "ottfb", type: "INT64", data: Array.from({ length: 100 }, (_, i) => BigInt(i % 2 === 0 ? 50_000 : 20_000)) },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array(100).fill(sourceMarker(["timestamp", "sample_prob", "proto", "ost", "oip", "fastly_error", "ddos_detected", "edge", "rid", "prid", "pop", "ottfb", "ttfb"])) },
        { name: "resp_header_pad", type: "STRING", data: Array.from({ length: 100 }, () => noise(3000)) },
        { name: "oip", type: "STRING", data: Array(100).fill("203.0.113.10") },
        { name: "ddos_detected", type: "BOOLEAN", data: Array.from({ length: 100 }, (_, i) => i === 0) },
        { name: "resp_header_pad2", type: "STRING", data: Array.from({ length: 100 }, () => noise(3000)) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: 100 }, (_, i) => i % 2 === 0) },
        { name: "rid", type: "STRING", data: Array.from({ length: 100 }, (_, i) => (i % 2 === 0 ? `r${i}` : null)) },
        { name: "prid", type: "STRING", data: Array.from({ length: 100 }, (_, i) => (i % 2 === 1 ? `r${i - 1}` : null)) },
        { name: "ttfb", type: "DOUBLE", data: Array(100).fill(0.05) },
      ],
    });
    expect(rawBuf.byteLength).toBeGreaterThan(256 * 1024);
    const rawFile = {
      key: "processed/request/year=2026/month=12/day=21/hour=10/part-r37.parquet",
      start: new Date(H0).toISOString(),
      end: new Date(H1).toISOString(),
      size: rawBuf.byteLength,
      rows: 100,
      etag: '"r37-raw"',
    };
    const projectedRead = await import("./dashboard/projected-read");
    const realProjectedReader = projectedRead.projectedReader;
    const requestedColSets: string[][] = [];
    const projSpy = vi.spyOn(projectedRead, "projectedReader").mockImplementation((...args) => {
      requestedColSets.push([...args[1]]);
      return realProjectedReader(...args);
    });
    const makeSrc = (scope: string, rangeCalls: { count: number }) => ({
      cacheScope: scope,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const pool = parsed.searchParams.get("view") === "summary" ? [] : [rawFile];
        return { files: pool, complete: true, next_cursor: null };
      },
      async fetchFile() {
        return { bytes: rawBuf.slice(0), cached: false };
      },
      async fetchRange(_f: unknown, start: number, end: number) {
        rangeCalls.count++;
        return rawBuf.slice(start, end);
      },
    });

    try {
      const scopeShared = `r37-base-${Math.random().toString(36).slice(2)}`;
      const edgeRanges = { count: 0 };
      const edgeRes = await insightsBaselineFromRollup(
        { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(H2).toISOString(), edge_only: true },
        [],
        makeSrc(scopeShared, edgeRanges),
        signal,
      );
      expect(edgeRes).not.toBeNull();
      expect(edgeRanges.count).toBeGreaterThan(0);
      expect(edgeRes!.rollup.dims.has("oip")).toBe(false);
      expect(edgeRes!.rollup.fields.has("ddos_detected")).toBe(false);
      expect(edgeRes!.rollup.groups?.has("shield_routes")).toBe(false);
      expect(edgeRes!.rollup.fields.get("ost")?.get("502")).toBe(10);
      expect(edgeRes!.rollup.fields.get("ost")?.get("200")).toBe(90);
      expect(edgeRes!.rollup.fields.get("fastly_error")?.get("err_timeout")).toBe(5);
      expect(requestedColSets).toHaveLength(1);
      for (const dropped of ["oip", "ddos_detected", "rid", "prid", "edge", "ttfb"]) {
        expect(requestedColSets[0], `edgeOnly baseline must not read ${dropped}`).not.toContain(dropped);
      }
      expect(requestedColSets[0]).toContain("ost");
      expect(requestedColSets[0]).toContain("fastly_error");

      // Same cacheScope with edgeOnly=false must miss the edgeOnly cache and read shield columns (still skipping oip/ddos_detected).
      const nonEdgeRanges = { count: 0 };
      const fullBaseRes = await insightsBaselineFromRollup(
        { service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: new Date(H2).toISOString() },
        [],
        makeSrc(scopeShared, nonEdgeRanges),
        signal,
        undefined,
        { edgeOnly: false },
      );
      expect(fullBaseRes).not.toBeNull();
      expect(nonEdgeRanges.count).toBeGreaterThan(0);
      expect(fullBaseRes!.rollup.groups?.get("shield_routes")?.get("route")?.get(JSON.stringify(["EWR", "IAD"]))?.requests).toBe(50);
      expect(fullBaseRes!.rollup.dims.has("oip")).toBe(false);
      expect(fullBaseRes!.rollup.fields.has("ddos_detected")).toBe(false);
      expect(fullBaseRes!.rollup.fields.get("ost")?.get("502")).toBe(10);
      expect(fullBaseRes!.rollup.fields.get("fastly_error")?.get("err_timeout")).toBe(5);
      expect(requestedColSets).toHaveLength(2);
      for (const dropped of ["oip", "ddos_detected"]) {
        expect(requestedColSets[1], `baseline must not read ${dropped}`).not.toContain(dropped);
      }
      for (const kept of ["rid", "prid", "edge", "ttfb", "ost", "fastly_error"]) {
        expect(requestedColSets[1], `non-edgeOnly baseline must read ${kept}`).toContain(kept);
      }
    } finally {
      projSpy.mockRestore();
    }
  });

  it("patches only missing summary groups via minimal projected raw columns without discarding the summary bundle", async () => {
    const b0 = makeFullSummary({
      startMs: H0,
      hourStr: "10",
      protoReqs: 111,
      omitGroups: new Set(["ins_ip/ip_ca", "ins_asn/health"]),
    });
    const b1 = makeFullSummary({
      startMs: H1,
      hourStr: "11",
      protoReqs: 20,
      ipCaReqs: 3,
      asnHealthReqs: 4,
    });
    const r0Buf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(H0 + 1000), new Date(H0 + 2000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1.0, 1.0] },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.1"] },
        { name: "conn_requests", type: "INT64", data: [BigInt(12), BigInt(20)] },
        { name: "asn", type: "INT64", data: [BigInt(64512), BigInt(64512)] },
        { name: "ploss", type: "DOUBLE", data: [0.5, null] },
        { name: "rtt_var", type: "INT64", data: [BigInt(100), BigInt(200)] },
        { name: "retrans", type: "INT64", data: [BigInt(1), BigInt(3)] },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array(2).fill(sourceMarker(["timestamp", "sample_prob", "ip", "conn_requests", "asn", "ploss", "rtt_var", "retrans"])) },
        { name: "resp_header_big", type: "STRING", data: ["y".repeat(150_000), "y".repeat(150_000)] },
        { name: "proto", type: "STRING", data: ["RAW_SHOULD_NOT_REPLACE", "RAW_SHOULD_NOT_REPLACE"] },
        { name: "url", type: "STRING", data: ["/should-not-read", "/should-not-read"] },
        { name: "ua", type: "STRING", data: ["Mozilla/5.0", "Mozilla/5.0"] },
        { name: "oip", type: "STRING", data: ["203.0.113.1", "203.0.113.1"] },
        { name: "ddos_detected", type: "BOOLEAN", data: [false, false] },
      ],
    });
    expect(r0Buf.byteLength).toBeGreaterThan(256 * 1024);
    const r0File = {
      key: "processed/request/year=2026/month=12/day=21/hour=10/part-gap0.parquet",
      start: new Date(H0).toISOString(),
      end: new Date(H1).toISOString(),
      size: r0Buf.byteLength,
      rows: 2,
      etag: '"gap0"',
    };
    const r1File = {
      key: "processed/request/year=2026/month=12/day=21/hour=11/part-gap1.parquet",
      start: new Date(H1).toISOString(),
      end: new Date(H2).toISOString(),
      size: r0Buf.byteLength,
      rows: 2,
      etag: '"gap1"',
    };
    const projectedRead = await import("./dashboard/projected-read");
    const realProjectedReader = projectedRead.projectedReader;
    const requestedColSets: string[][] = [];
    const projSpy = vi.spyOn(projectedRead, "projectedReader").mockImplementation((...args) => {
      requestedColSets.push([...args[1]]);
      return realProjectedReader(...args);
    });
    const rawListings: Array<{ from: string; to: string }> = [];
    const fetchedFiles: string[] = [];
    let rangeCalls = 0;
    const bufs: Record<string, ArrayBuffer> = {
      [b0.file.key]: b0.buf,
      [b1.file.key]: b1.buf,
      [r0File.key]: r0Buf,
    };
    const src = {
      cacheScope: `r37-gap-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const from = parsed.searchParams.get("from") ?? "";
        const to = parsed.searchParams.get("to") ?? "";
        const fromMs = Date.parse(from);
        const toMs = Date.parse(to);
        const isSummary = parsed.searchParams.get("view") === "summary";
        if (!isSummary) rawListings.push({ from, to });
        const pool = isSummary ? [b0.file, b1.file] : [r0File, r1File];
        return {
          files: pool.filter((f) => Date.parse(f.start) < toMs && Date.parse(f.end) > fromMs),
          complete: true,
          next_cursor: null,
        };
      },
      async fetchFile(key: string) {
        fetchedFiles.push(key);
        return { bytes: bufs[key].slice(0), cached: false };
      },
      async fetchRange(file: { key: string }, start: number, end: number) {
        expect(file.key).toBe(r0File.key);
        rangeCalls++;
        return bufs[file.key].slice(start, end);
      },
    };

    try {
      const res = await insightsBaselineFromRollup(
        { service_id: "example", window_size_hrs: 1, baseline_hours: 2, clamp_end: new Date(H3).toISOString(), edge_only: true },
        [],
        src,
        signal,
      );
      expect(res).not.toBeNull();
      expect(rangeCalls).toBeGreaterThan(0);
      expect(rawListings).toEqual([{ from: new Date(H0).toISOString(), to: new Date(H1).toISOString() }]);
      expect(fetchedFiles).not.toContain(r1File.key);
      expect(res!.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(131);
      expect(res!.rollup.dims.get("proto")?.has("RAW_SHOULD_NOT_REPLACE")).toBe(false);
      expect(res!.rollup.present?.has("ins_ip/ip_ca")).toBe(true);
      expect(res!.rollup.present?.has("ins_asn/health")).toBe(true);
      expect(res!.rollup.present?.has("ins_source/!sampling:unsampled_v2")).toBe(true);
      expect([...(res!.missingRanges?.keys() ?? [])]).toEqual([]);
      expect(res!.rollup.groups?.get("ins_ip")?.get("ip_ca")?.get("198.51.100.1")).toMatchObject({
        requests: 2,
        elapsedSum: 32,
      });
      expect(res!.rollup.groups?.get("ins_ip")?.get("ip_ca")?.get("198.51.100.5")?.requests).toBe(3);
      expect(res!.rollup.groups?.get("ins_asn")?.get("health")?.get("64512")).toMatchObject({
        requests: 6,
        plossSum: 0.75,
        plossCount: 2,
        rttvarSum: 300,
        rttvarCount: 2,
        retransSum: 4,
        retrans: 2,
      });
      expect(requestedColSets).toHaveLength(1);
      expect(requestedColSets[0].toSorted()).toEqual(
        ["timestamp", "sample_prob", "_fla_source_fields_v1", "ip", "conn_requests", "asn", "ploss", "rtt_var", "retrans"].toSorted(),
      );
    } finally {
      projSpy.mockRestore();
    }
  });

  it("defers to full certification recovery instead of partial patching when a bundle lacks sampling certification", async () => {
    const b0 = makeFullSummary({
      startMs: H0,
      hourStr: "10",
      protoReqs: 999,
      omitGroups: new Set(["ins_ip/ip_ca"]),
      certified: false,
    });
    const b1 = makeFullSummary({
      startMs: H1,
      hourStr: "11",
      protoReqs: 20,
      ipCaReqs: 3,
      certified: true,
    });
    const r0Buf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(H0 + 1000), new Date(H0 + 2000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1.0, 1.0] },
        { name: "proto", type: "STRING", data: ["HTTP/2", "HTTP/2"] },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.1"] },
        { name: "conn_requests", type: "INT64", data: [BigInt(12), BigInt(20)] },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array(2).fill(sourceMarker(["timestamp", "sample_prob", "proto", "ip", "conn_requests"])) },
      ],
    });
    const r0File = {
      key: "processed/request/year=2026/month=12/day=21/hour=10/part-uncert.parquet",
      start: new Date(H0).toISOString(),
      end: new Date(H1).toISOString(),
      size: r0Buf.byteLength,
      rows: 2,
      etag: '"uncert0"',
    };
    const bufs: Record<string, ArrayBuffer> = { [b0.file.key]: b0.buf, [b1.file.key]: b1.buf, [r0File.key]: r0Buf };
    const src = {
      cacheScope: `r37-uncert-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const pool = parsed.searchParams.get("view") === "summary" ? [b0.file, b1.file] : [r0File];
        return { files: pool, complete: true, next_cursor: null };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key].slice(0), cached: false };
      },
    };
    const res = await insightsBaselineFromRollup(
      { service_id: "example", window_size_hrs: 1, baseline_hours: 2, clamp_end: new Date(H3).toISOString(), edge_only: true },
      [],
      src,
      signal,
    );
    expect(res).not.toBeNull();
    // Uncertified b0 (999) was replaced completely by raw r0 (2) + certified b1 (20) = 22.
    expect(res!.rollup.dims.get("proto")?.get("HTTP/2")?.requests).toBe(22);
    expect(res!.rollup.present?.has("ins_source/!sampling:unsampled_v2")).toBe(true);
  });

  it("leaves a summary part unpatched when raw files only partially cover the gap interval", async () => {
    const b0 = makeFullSummary({
      startMs: H0,
      hourStr: "10",
      protoReqs: 50,
      omitGroups: new Set(["ins_ip/ip_ca"]),
    });
    const b1 = makeFullSummary({
      startMs: H1,
      hourStr: "11",
      protoReqs: 20,
      ipCaReqs: 3,
    });
    const partialRawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(H0 + 1000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1.0] },
        { name: "ip", type: "STRING", data: ["198.51.100.1"] },
        { name: "conn_requests", type: "INT64", data: [BigInt(12)] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [sourceMarker(["timestamp", "sample_prob", "ip", "conn_requests"])] },
      ],
    });
    const halfRaw = {
      key: "processed/request/year=2026/month=12/day=21/hour=10/half.parquet",
      start: new Date(H0).toISOString(),
      end: new Date(H0 + 30 * 60_000).toISOString(),
      size: partialRawBuf.byteLength,
      rows: 1,
      etag: '"half"',
    };
    const bufs: Record<string, ArrayBuffer> = { [b0.file.key]: b0.buf, [b1.file.key]: b1.buf, [halfRaw.key]: partialRawBuf };
    const src = {
      cacheScope: `r37-half-${Math.random().toString(36).slice(2)}`,
      async fetchJson(url: string) {
        const parsed = new URL(url, "http://localhost");
        const pool = parsed.searchParams.get("view") === "summary" ? [b0.file, b1.file] : [halfRaw];
        return { files: pool, complete: true, next_cursor: null };
      },
      async fetchFile(key: string) {
        return { bytes: bufs[key].slice(0), cached: false };
      },
    };
    const res = await insightsBaselineFromRollup(
      { service_id: "example", window_size_hrs: 1, baseline_hours: 2, clamp_end: new Date(H3).toISOString(), edge_only: true },
      [],
      src,
      signal,
    );
    expect(res).not.toBeNull();
    expect(res!.rollup.present?.has("ins_ip/ip_ca")).toBe(false);
    expect(res!.missingRanges?.get("ins_ip/ip_ca")).toEqual({ startMs: H0, endMs: H1 });
    expect(res!.rollup.groups?.get("ins_ip")?.get("ip_ca")?.has("198.51.100.1")).toBe(false);
  });
});
