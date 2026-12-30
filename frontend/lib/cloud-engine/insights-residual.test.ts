// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it, vi } from "vitest";
import { Hll } from "./dashboard/hll";
import { decodeRollup, mergeRollups, type Rollup, type RollupAgg } from "./dashboard/rollup-query";
import { DuckDBAnalyticalEngine } from "./dashboard/duckdb";
import { fixtureSourceMarker } from "./dashboard/parquet-fixture";
import { loadSummaryFixtures } from "./dashboard/summary-fixtures";
import {
  COMPLETE_SOURCE_COVERAGE,
  INSIGHTS_BASE_COLUMNS,
  INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL,
  INSIGHTS_BASELINE_RESIDUAL,
  INSIGHTS_EDGE_ONLY_RESIDUAL,
  INSIGHTS_KEY_COLUMNS,
  INSIGHTS_RESIDUAL,
  INSIGHTS_RESIDUAL_FIELDS,
  POSITIVE_STATUS_COVERAGE,
  UNSAMPLED_INSIGHT_COVERAGE,
  createInsightsPartialResidual,
  insightsColumnsForKeys,
  rustF64,
} from "./insights-residual";
import { projectedReader } from "./dashboard/projected-read";
import { wholeReadLimits } from "./dashboard/parquet-projection";
import { INSIGHTS_SUMMARY_SPEC, insightsDeferredDetectors } from "./insights-rollup";
import { _coalesced_dim_aggregates, handleInsights } from "./insights";
import { GENERATED_CLOUD_WIRE_SLOTS } from "../generated/catalogMeta.generated";

const GROUPS = [["ins_url", "url"], ["ins_ip", "ip"], ["ins_lat", "city"], ["ins_lat", "pop"], ["ins_asn", "asn"], ["urls", "url"]];

const sums = (values: Map<string, RollupAgg> | undefined) =>
  Object.fromEntries(
    [...(values ?? [])].map(([value, a]) => [
      value,
      [a.requests, a.errors, a.count, a.status5xx, a.hitRequests, a.missRequests, a.passRequests, a.elapsedCount,
        a.hists.elapsed?.toBytes()?.join(",") ?? null],
    ]),
  );

function insightsView(rollup: Rollup) {
  const pick = (values: Map<string, RollupAgg> | undefined, keys: (keyof RollupAgg)[]) =>
    Object.fromEntries([...(values ?? [])].map(([v, a]) => [v, keys.map((k) => a[k])]));
  return {
    city: pick(rollup.dims.get("city"), ["requests", "errors"]),
    proto: pick(rollup.dims.get("proto"), ["requests"]),
    fields: Object.fromEntries(
      INSIGHTS_RESIDUAL_FIELDS.map((field) => [field, Object.fromEntries(rollup.fields.get(field) ?? [])]),
    ),
    groups: Object.fromEntries(
      GROUPS.map(([group, field]) => [`${group}/${field}`, sums(rollup.groups?.get(group)?.get(field))]),
    ),
    present: GROUPS.map(([group, field]) => rollup.present?.has(`${group}/${field}`)),
  };
}

async function residualOf(buffers: ArrayBuffer[], fromMs = -Infinity, toMs = Infinity) {
  const into = INSIGHTS_RESIDUAL.accumulate(fromMs, toMs);
  for (const buffer of buffers) await into.add(buffer);
  return into.finish();
}

describe("INSIGHTS_RESIDUAL", () => {
  it("hashes repeated IPs and ASNs once for independent fingerprint sketches", async () => {
    const ips = ["192.0.2.1", "2001:db8::1", "192.0.2.1", null];
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: ips.map((_, i) => new Date(i)) },
        { name: "ip", type: "STRING", data: ips },
        { name: "asn", type: "INT64", data: [64500, 64501, 64500, 64501].map(BigInt) },
        { name: "ja4", type: "STRING", data: ["a", "a", "b", "b"] },
        { name: "ja3", type: "STRING", data: ["c", "c", "c", null] },
        { name: "p_type", type: "STRING", data: [null, "hosting", null, null] },
      ],
    });
    const encode = vi.spyOn(TextEncoder.prototype, "encode");
    let result: Rollup;
    try {
      result = await residualOf([raw]);
      for (const item of ["192.0.2.1", "2001:db8::1", "64500", "64501"]) {
        expect(encode.mock.calls.filter(([value]) => value === item), item).toHaveLength(1);
      }
    } finally {
      encode.mockRestore();
    }
    const both = new Hll();
    both.add("192.0.2.1");
    both.add("2001:db8::1");
    expect(result.fieldIpSketches?.get("ja4")?.get("a")?.toBytes()).toEqual(both.toBytes());
    const residential = result.groups!.get("ins_ip")!.get("rfd_ja4")!;
    expect(residential.get("a")?.sketches.authPath?.count()).toBe(1);
    expect(residential.get("b")?.sketches.authPath?.count()).toBe(1);
    expect(residential.get("b")?.sketches.notFoundPath?.count()).toBe(2);
  });

  it("uses only the captured ASN health measurements, not custom network aliases", async () => {
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1000), new Date(2000)] },
        { name: "asn", type: "INT64", data: [64500, 64500].map(BigInt) },
        { name: "ploss", type: "DOUBLE", data: [0.1, null] },
        { name: "rtt_var", type: "INT64", data: [BigInt(50000), null] },
        { name: "retrans", type: "INT64", data: [BigInt(0), null] },
        { name: "client_ploss", type: "DOUBLE", data: [0.9, 0.5] },
        { name: "client_tcpi_rttvar", type: "DOUBLE", data: [10, null] },
        { name: "tcpi_rtt_var", type: "DOUBLE", data: [null, 30] },
        { name: "client_tcpi_delta_retrans", type: "DOUBLE", data: [20, 99] },
      ],
    });
    const result = await residualOf([raw]);
    expect(result.groups?.get("ins_asn")?.get("health")?.get("64500")).toMatchObject({
      requests: 2, plossSum: 0.1, plossCount: 1, rttvarSum: 50000, rttvarCount: 1, retransSum: 0, retrans: 1,
    });
  });

  it("keeps covered string method counters eligible and rejects numeric impostors", async () => {
    const marker = fixtureSourceMarker(["method"], { completeProbability: true });
    const raw = (numeric: boolean) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1000)] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
        numeric ? { name: "method", type: "INT64", data: [BigInt(1)] } : { name: "method", type: "STRING", data: ["POST"] },
      ],
    });
    const covered = await residualOf([raw(false)]);
    expect(covered.fields.get("method")?.get("POST")).toBe(1);
    expect(insightsDeferredDetectors(covered).has("method_drift")).toBe(false);
    expect(insightsDeferredDetectors(await residualOf([raw(true)])).has("method_drift")).toBe(true);
  });

  it("weights exact crawler UAs and site bytes, excluding clipped rows but not null IPs", async () => {
    const uas = ["ExampleBot", "EXAMPLEBOT", "python-", "Python-requests", "Mozilla", null, "curl"];
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: uas.map((_, i) => new Date(i * 1000)) },
        { name: "ua", type: "STRING", data: uas },
        { name: "resp_bytes", type: "INT64", data: [10, 20, 30, 40, 50, 60, 70].map(BigInt) },
        { name: "sample_prob", type: "DOUBLE", data: [1, 0.25, 1, 0.5, 1, 1, 1] },
      ],
    });
    const rollup = await residualOf([raw], 0, 6000);
    const crawlers = rollup.groups!.get("crawler_ua")!.get("ua")!;
    expect([...crawlers.keys()]).toEqual(["ExampleBot", "EXAMPLEBOT", "Python-requests"]);
    expect(crawlers.get("EXAMPLEBOT")).toMatchObject({ requests: 4, respBytes: 80 });
    expect(crawlers.get("Python-requests")).toMatchObject({ requests: 2, respBytes: 80 });
    expect(rollup.dims.get("proto")!.get("Other")!.respBytes).toBe(310);
    expect(insightsDeferredDetectors(rollup).has("crawler_disparity")).toBe(true);
  });

  it("coalesces non-empty encoding strings per row and requires typed, marked capture", async () => {
    const fields = ["url", "status", "resp_bytes", "resp_header_content_encoding"];
    const marker = fixtureSourceMarker(fields, { completeProbability: true });
    const raw = (encoding: Parameters<typeof parquetWriteBuffer>[0]["columnData"], proof = marker) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [1, 2, 3, 4].map((i) => new Date(i)) },
          { name: "url", type: "STRING", data: Array(4).fill("/static.js") },
          { name: "status", type: "INT64", data: Array(4).fill(BigInt(200)) },
          { name: "resp_bytes", type: "INT64", data: Array(4).fill(BigInt(1024)) },
          { name: "_fla_source_fields_v1", type: "STRING", data: Array(4).fill(proof) },
          ...encoding,
        ],
      });
    const alias = { name: "content_encoding", type: "STRING" as const, data: ["GZIP", "", null, "identity"] };
    const primary = { name: fields[3], type: "STRING" as const, data: [null, "br", null, "deflate"] };
    for (const [columns, uncompressed] of [[[alias, primary], 2], [[alias], 3]] as const) {
      const rollup = await residualOf([raw([...columns])]);
      expect(insightsDeferredDetectors(rollup).has("payload_compression_regression")).toBe(false);
      expect(rollup.groups!.get("ins_url")!.get("pcr")!.get("/static.js"))
        .toMatchObject({ requests: 4, count: uncompressed });
    }
    for (const incomplete of [
      raw([]),
      raw([{ ...primary, type: "INT64", data: Array(4).fill(BigInt(1)) }]),
      raw([{ ...primary, data: Array(4).fill(null) }]),
      raw([alias], fixtureSourceMarker(["url", "status", "resp_bytes", "content_encoding"], { completeProbability: true })),
    ]) {
      const mixed = await residualOf([raw([primary]), incomplete]);
      expect(insightsDeferredDetectors(mixed).has("payload_compression_regression")).toBe(true);
    }
  });

  it("counts clipped probe URL errors and drops proof when mixed with legacy summaries", async () => {
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [1_000, 2_000, 3_000, 4_000, 5_000].map((t) => new Date(t)) },
        { name: "url", type: "STRING", data: Array(5).fill("/.env") },
        { name: "status", type: "INT64", data: [404, 200, 404, 500, 600].map(BigInt) },
      ],
    });
    const rollup = await residualOf([raw], 2_000, 5_000);
    expect(rollup.groups!.get("ins_url")!.get("url")!.get("/.env")).toMatchObject({
      requests: 3, errors: 2, status5xx: 1,
    });
    const marker = "ins_source/!probe_url:errors_v1";
    expect(rollup.present?.has(marker)).toBe(true);
    const legacy = { ...rollup, present: new Set([...rollup.present!].filter((key) => key !== marker)) };
    expect(mergeRollups([rollup, legacy]).present?.has(marker)).toBe(false);
  });

  it("matches raw connection-type findings when null and empty speed values coexist", async () => {
    const baseline = 100;
    const speed = [...Array<string>(baseline).fill("fast"), ...Array<null>(10).fill(null),
      ...Array<string>(10).fill(""), ...Array<string>(80).fill("fast")];
    const type = [...Array<string>(baseline).fill("broadband"), ...Array<string>(20).fill("cellular"),
      ...Array<string>(80).fill("broadband")];
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: speed.map((_, i) => new Date(i < baseline ? 1_000 : 3_601_000)) },
        { name: "c_type", type: "STRING", data: type },
        { name: "c_speed", type: "STRING", data: speed },
      ],
    });
    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile("connection-mix", "connection-mix.parquet", file, undefined, undefined, "request");
      await lease.publishView();
      const read = lease.readContext();
      const rawRows = await read.executeSql(_coalesced_dim_aggregates(
        "requests", new Date(3_600_000).toISOString(), new Set(["c_type", "c_speed"]),
      ));
      const w = await residualOf([file], 3_600_000, 7_200_000);
      const b = await residualOf([file], 0, 3_600_000);
      const wg = w.groups!.get("ins_asn")!.get("c_type_mix")!;
      const bg = b.groups!.get("ins_asn")!.get("c_type_mix")!;
      const residualRows = [...new Set([...wg.keys(), ...bg.keys()])].map((key) => {
        const [c_type, c_speed] = JSON.parse(key) as [string, string | null];
        return { dimension: "connection_type", c_type, c_speed,
          w_cnt: wg.get(key)?.requests ?? 0, b_cnt: bg.get(key)?.requests ?? 0 };
      });
      const body = { window_size_hrs: 1, baseline_hours: 1, end_time: new Date(7_200_000).toISOString() };
      const card = async (rows: typeof residualRows) => (await handleInsights(body, {
        now: new Date(7_200_000), availableHistoryHours: 2,
        availableColumns: new Set(["c_type", "c_speed"]), dimensionAggregateRows: rows,
      })).insights.find((item) => item.id === "connection_type_mix")!;
      expect((await card(rawRows as typeof residualRows)).items).toEqual([]);
      expect((await card(residualRows)).items).toEqual([]);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it("only certifies connection-mix residuals with both string columns for every contributing row", async () => {
    const raw = (withSpeed: boolean) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "c_type", type: "STRING", data: ["cellular"] },
        ...(withSpeed ? [{ name: "c_speed", type: "STRING" as const, data: [""] }] : []),
      ],
    });
    const marker = "ins_source/!c_type_mix:exact_v1";
    const exact = await residualOf([raw(true)]);
    const missing = await residualOf([raw(false)]);
    expect(exact.present?.has(marker)).toBe(true);
    expect(exact.present?.has("ins_source/!sampling:unsampled_v2")).toBe(false);
    expect(missing.present?.has(marker)).toBe(false);
    expect(mergeRollups([exact, missing]).present?.has(marker)).toBe(false);
  });

  it("certifies positive status values only and intersects residual coverage", async () => {
    const raw = (statuses: Array<bigint | null>) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: statuses.map(() => new Date(1_000)) },
        { name: "status", type: "INT64", data: statuses },
      ],
    });
    const marker = "ins_source/!status:positive_v1";
    const complete = await residualOf([raw([100, 200, 599, 999].map(BigInt))]);
    expect(complete.present?.has(marker)).toBe(true);
    for (const status of [null, BigInt(0), BigInt(-1)]) {
      const incomplete = await residualOf([raw([BigInt(200), status])]);
      expect(incomplete.present?.has(marker)).toBe(false);
      expect(mergeRollups([complete, incomplete]).present?.has(marker)).toBe(false);
    }
  });

  it("only certifies unsampled residual rows and intersects coverage on merge", async () => {
    const bits = new Uint8Array(32);
    bits[31] = 128;
    const slot = GENERATED_CLOUD_WIRE_SLOTS.sample_prob;
    bits[Math.floor(slot / 8)] |= 1 << (slot % 8);
    const source = `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:`;
    const raw = (prob: number | null) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "sample_prob", type: "DOUBLE", data: [prob] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [source] },
      ],
    });
    const marker = "ins_source/!sampling:unsampled_v2";
    const unsampled = await residualOf([raw(1)]);
    const fractional = await residualOf([raw(0.4)]);
    const small = await residualOf([raw(0.005)]);
    expect(unsampled.present?.has(marker)).toBe(true);
    expect(fractional.present?.has(marker)).toBe(false);
    expect(small.present?.has(marker)).toBe(false);
    expect(mergeRollups([unsampled, fractional]).present?.has(marker)).toBe(false);
    for (const invalid of [null, 0, -1, 2, NaN, Infinity]) {
      expect((await residualOf([raw(invalid)])).present?.has(marker)).toBe(false);
    }
    const legacy = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1] },
      ],
    });
    expect((await residualOf([legacy])).present?.has(marker)).toBe(false);
  });

  it("does not certify residuals with an unsupported probability type", async () => {
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "sample_prob", type: "FLOAT", data: [0.4] },
      ],
    });
    expect((await residualOf([raw])).present?.has("ins_source/!sampling:unsampled_v2")).toBe(false);
  });

  it("preserves exact category completeness when merging a summary and raw residual", async () => {
    const { buffers, files } = loadSummaryFixtures("network-summaries");
    const summary = (await decodeRollup(buffers[files("window")[0].key], 300_000, INSIGHTS_SUMMARY_SPEC))!;
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "asn", type: "INT64", data: [BigInt(64512)] },
      ],
    });
    const residual = await residualOf([raw]);
    expect(mergeRollups([summary, residual]).uncutGroups?.has("all_fields/asn")).toBe(true);
  });

  it("weights sampled residuals when merged with summaries without weighting distinct IPs", async () => {
    const probabilities = [null, 1, 0, -0.5, NaN, Infinity, 2, 0.4, 0.001];
    const { buffers, files } = loadSummaryFixtures("network-summaries");
    const summary = (await decodeRollup(buffers[files("window")[0].key], 300_000, INSIGHTS_SUMMARY_SPEC))!;
    const [protoKey, summaryProto] = [...summary.dims.get("proto")!][0];
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: probabilities.map(() => new Date(1_000)) },
        { name: "sample_prob", type: "DOUBLE", data: probabilities },
        { name: "ip", type: "STRING", data: probabilities.map(() => "198.51.100.55") },
        { name: "url", type: "STRING", data: probabilities.map(() => "/admin/login") },
        { name: "protocol", type: "STRING", data: probabilities.map(() => protoKey) },
        { name: "status", type: "INT64", data: probabilities.map(() => BigInt(500)) },
        { name: "elapsed", type: "INT64", data: probabilities.map(() => BigInt(1000)) },
        { name: "conn_requests", type: "INT64", data: probabilities.map(() => BigInt(12)) },
        { name: "ja4", type: "STRING", data: probabilities.map(() => "weighted-fingerprint") },
        { name: "waf_sig", type: "STRING", data: probabilities.map(() => "SQLI") },
        { name: "_fla_source_fields_v1", type: "STRING", data: probabilities.map(() => "05000004:") },
      ],
    });
    const residual = await residualOf([file]);
    const merged = mergeRollups([summary, residual]);
    expect(residual.weightsExact).toBe(false);
    expect(residual.minSampleProb).toBe(0.001);
    expect(merged.weightsExact).toBe(false);
    expect(merged.dims.get("proto")?.get(protoKey)?.requests).toBe(summaryProto.requests + 1009.5);
    const url = merged.groups!.get("ins_url")!.get("url")!.get("/admin/login")!;
    expect(url).toMatchObject({ requests: 1009.5, status5xx: 1009.5 });
    const timed = merged.groups!.get("urls")!.get("url")!.get("/admin/login")!;
    expect(timed.elapsedCount).toBe(1009.5);
    expect(timed.elapsedSum).toBe(1_009_500);
    expect(timed.hists.elapsed?.count()).toBe(1009.5);
    const connection = merged.groups!.get("ins_ip")!.get("ip_ca")!.get("198.51.100.55")!;
    expect(connection).toMatchObject({ requests: 1009.5, elapsedSum: 12_114 });
    expect(connection.hists.elapsed?.count()).toBe(1009.5);
    expect(residual.fields.get("waf_sig_ind")?.get("SQLI")).toBe(1009.5);
    expect(residual.fieldIpSketches?.get("ja4")?.get("weighted-fingerprint")?.count()).toBe(1);
    expect(residual.present?.has("ins_source/ip")).toBe(true);
    expect(residual.present?.has("ins_source/conn_requests")).toBe(true);
    expect(residual.truncated.size).toBe(0);
  });

  it("uses exact f64 inverse-probability weights, tracks weightsExact/minSampleProb, and fails closed", async () => {
    const sampledMarker = fixtureSourceMarker(["url", "sample_prob"], { completeProbability: true });
    const unsampledMarker = fixtureSourceMarker(["url"], { completeProbability: true });
    const makeExact = (probs: Array<number | null>, marker = sampledMarker, timestamps = probs.map((_, i) => new Date(1_000 + i))) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: timestamps },
          { name: "url", type: "STRING", data: probs.map(() => "/exact") },
          { name: "sample_prob", type: "DOUBLE", data: probs },
          { name: "_fla_source_fields_v1", type: "STRING", data: probs.map(() => marker) },
        ],
      });

    const sampled = await residualOf([makeExact([0.3, 0.005])]);
    expect(sampled.weightsExact).toBe(true);
    expect(sampled.minSampleProb).toBe(0.005);
    expect(sampled.present?.has(UNSAMPLED_INSIGHT_COVERAGE)).toBe(false);
    expect(sampled.groups!.get("ins_url")!.get("url")!.get("/exact")!.requests).toBe(1 / 0.3 + 200);

    const v4Exact: Rollup = {
      dims: new Map(),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map(),
      truncated: new Set(),
      present: new Set(),
      weightsExact: true,
      minSampleProb: 0.25,
    };
    const mergedExact = mergeRollups([v4Exact, sampled]);
    expect(mergedExact.weightsExact).toBe(true);
    expect(mergedExact.minSampleProb).toBe(0.005);

    const v4LowerMin = { ...v4Exact, minSampleProb: 0.001 };
    const mergedLowerMin = mergeRollups([v4LowerMin, sampled]);
    expect(mergedLowerMin.weightsExact).toBe(true);
    expect(mergedLowerMin.minSampleProb).toBe(0.001);

    const unsampled = await residualOf([makeExact([null], unsampledMarker), makeExact([1])]);
    expect(unsampled.weightsExact).toBe(true);
    expect(unsampled.minSampleProb).toBe(1);
    expect(unsampled.present?.has(UNSAMPLED_INSIGHT_COVERAGE)).toBe(true);
    expect(mergeRollups([v4Exact, unsampled])).toMatchObject({ weightsExact: true, minSampleProb: 0.25 });

    const outOfRangeTainted = await residualOf(
      [makeExact([0.3, null], sampledMarker, [new Date(1_000), new Date(5_000)])],
      0,
      2_000,
    );
    expect(outOfRangeTainted.weightsExact).toBe(true);
    expect(outOfRangeTainted.minSampleProb).toBe(0.3);

    for (const invalid of [null, 0, -0.5, 2, NaN, Infinity, -Infinity, 1e-16]) {
      const bad = await residualOf([makeExact([0.3, invalid])]);
      expect(bad.weightsExact, String(invalid)).toBe(false);
      expect(bad.minSampleProb, String(invalid)).toBe(0.3);
      expect(bad.present?.has(UNSAMPLED_INSIGHT_COVERAGE), String(invalid)).toBe(false);
      expect(bad.groups!.get("ins_url")!.get("url")!.get("/exact")!.requests, String(invalid)).toBe(1 / 0.3 + 1);
      expect(mergeRollups([v4Exact, bad]).weightsExact, String(invalid)).toBe(false);
    }

    const allInvalid = await residualOf([makeExact([null])]);
    expect(allInvalid.weightsExact).toBe(false);
    expect(allInvalid.minSampleProb).toBeUndefined();

    const contradictory = await residualOf([makeExact([0.5], unsampledMarker)]);
    expect(contradictory.weightsExact).toBe(false);
    expect(contradictory.minSampleProb).toBe(0.5);

    const legacyProbOne = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "url", type: "STRING", data: ["/legacy"] },
        { name: "sample_prob", type: "DOUBLE", data: [1] },
      ],
    });
    const legacy = await residualOf([legacyProbOne]);
    expect(legacy.weightsExact).toBe(false);
    expect(legacy.minSampleProb).toBeUndefined();
    expect(mergeRollups([v4Exact, legacy]).weightsExact).toBe(false);

    const floatProb = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "url", type: "STRING", data: ["/float"] },
        { name: "sample_prob", type: "FLOAT", data: [0.5] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [sampledMarker] },
      ],
    });
    const wrongType = await residualOf([floatProb]);
    expect(wrongType.weightsExact).toBe(false);
    expect(wrongType.minSampleProb).toBeUndefined();
    expect(wrongType.groups!.get("ins_url")!.get("url")!.get("/float")!.requests).toBe(1);
    expect(mergeRollups([v4Exact, wrongType]).weightsExact).toBe(false);
  });

  it("weights each populated counter and histogram but leaves distinct sketches unchanged", async () => {
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000), new Date(2_000)] },
        { name: "sample_prob", type: "DOUBLE", data: [0.25, null] },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.1"] },
        { name: "url", type: "STRING", data: ["/admin/login", "/a/b/c"] },
        { name: "status", type: "INT64", data: [BigInt(403), BigInt(404)] },
        { name: "cache", type: "STRING", data: ["MISS", "HIT"] },
        { name: "elapsed", type: "INT64", data: [BigInt(1000), BigInt(2000)] },
        { name: "city", type: "STRING", data: ["Boston", "Boston"] },
        { name: "country", type: "STRING", data: ["US", "US"] },
        { name: "pop", type: "STRING", data: ["BOS", "BOS"] },
        { name: "asn", type: "INT64", data: [BigInt(12), BigInt(12)] },
        { name: "metro", type: "INT64", data: [BigInt(501), BigInt(501)] },
        { name: "delivery_rate", type: "INT64", data: [BigInt(100), BigInt(200)] },
        { name: "tcp_rtt", type: "INT64", data: [BigInt(50), BigInt(100)] },
        { name: "p_type", type: "STRING", data: ["hosting", "hosting"] },
        { name: "c_type", type: "STRING", data: ["cellular", "cellular"] },
        { name: "c_speed", type: "STRING", data: ["mobile", "mobile"] },
        { name: "ua", type: "STRING", data: ["Mozilla/5.0 Chrome/118.0", "Mozilla/5.0 Chrome/118.0"] },
        { name: "referer", type: "STRING", data: ["https://google.com/search", "-"] },
        { name: "edge_sid", type: "STRING", data: ["s1", "s1"] },
        { name: "oip", type: "STRING", data: ["10.0.0.1", "10.0.0.1"] },
        { name: "ost", type: "INT64", data: [BigInt(502), BigInt(200)] },
      ],
    });
    const r = await residualOf([file]);
    const group = (name: string, field: string, key: string) => r.groups!.get(name)!.get(field)!.get(key)!;
    expect(r.dims.get("city")?.get(JSON.stringify(["US", "Boston"]))).toMatchObject({ requests: 5, errors: 5 });
    expect(r.dims.get("oip")?.get("10.0.0.1")).toMatchObject({ requests: 5, ostTotal: 5, ost5xx: 4 });
    expect(r.fields.get("cache")?.get("MISS")).toBe(4);
    expect(r.fields.get("_ref_stem")?.get("google")).toBe(4);
    expect(group("ins_url", "url", "/admin/login")).toMatchObject({ requests: 4, missRequests: 4 });
    const ip = group("ins_ip", "ip_win", "198.51.100.1");
    expect(ip).toMatchObject({ ipTotalReqs: 5, authAttempts: 4, errors: 4, count: 1 });
    expect(ip.sketches.authPath?.count()).toBe(1);
    expect(group("ins_ip", "stale_browser", "Chrome 118").requests).toBe(5);
    expect(group("ins_ip", "ip_ls", "198.51.100.1").hists.elapsed?.count()).toBe(4);
    expect(group("ins_ip", "ip_odc", "198.51.100.1").requests).toBe(1);
    const session = group("ins_ip", "ip_sh", "198.51.100.1");
    expect(session.requests).toBe(5);
    expect(session.sketches.authPath?.count()).toBe(1);
    expect(group("ins_lat", "pop", "BOS")).toMatchObject({ requests: 5, elapsedCount: 5, elapsedSum: 6000 });
    expect(group("ins_lat", "metro_dr", "501").hists.elapsed?.count()).toBe(5);
    expect(group("ins_lat", "asn_metro", JSON.stringify([12, 501])).hists.elapsed?.count()).toBe(5);
    expect(group("ins_asn", "asn", "12")).toMatchObject({ requests: 5, count: 5 });
    expect(group("ins_asn", "c_type_mix", JSON.stringify(["cellular", "mobile"])).requests).toBe(5);
  });

  it("treats a non-double sampling column as absent, as the summary producer does", async () => {
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "sample_prob", type: "FLOAT", data: [0.25] },
        { name: "url", type: "STRING", data: ["/sample"] },
      ],
    });
    const url = (await residualOf([file])).groups!.get("ins_url")!.get("url")!.get("/sample")!;
    expect(url.requests).toBe(1);
  });

  it("weights both legs of sampled shield links and their negative overhead histogram", async () => {
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000), new Date(2_000)] },
        { name: "sample_prob", type: "DOUBLE", data: [0.25, 0.5] },
        { name: "edge", type: "BOOLEAN", data: [true, false] },
        { name: "rid", type: "STRING", data: ["r1", null] },
        { name: "prid", type: "STRING", data: [null, "r1"] },
        { name: "pop", type: "STRING", data: ["IAD", "DCA"] },
        { name: "ottfb", type: "INT64", data: [BigInt(10_000), BigInt(20_000)] },
      ],
    });
    const route = (await residualOf([file])).groups!.get("shield_routes")!.get("route")!
      .get(JSON.stringify(["IAD", "DCA"]))!;
    expect(route).toMatchObject({ requests: 8, errors: 8 });
    expect(route.hists.overhead?.count()).toBe(8);
    expect(route.hists.overhead?.min).toBe(-10_000);
  });

  it("intersects source coverage across raw files, even when values are empty", async () => {
    const raw = (marker: string | null) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000)] },
        { name: "ip", type: "STRING", data: [""] },
        { name: "conn_requests", type: "INT64", data: [null] },
        ...(marker === null ? [] : [{ name: "_fla_source_fields_v1", type: "STRING" as const, data: [marker] }]),
      ],
    });
    const covered = await residualOf([raw("05000004:")]);
    expect(covered.present?.has("ins_source/ip")).toBe(true);
    expect(covered.present?.has("ins_source/conn_requests")).toBe(true);
    const disabledCustom = await residualOf([raw("05000004:!edge_sid")]);
    expect(disabledCustom.present?.has("ins_source/ip")).toBe(true);
    expect(disabledCustom.present?.has("ins_source/conn_requests")).toBe(true);
    expect(disabledCustom.present?.has("ins_source/edge_sid")).toBe(false);
    const mixed = await residualOf([raw("05000004:"), raw("05000000:")]);
    expect(mixed.present?.has("ins_source/ip")).toBe(true);
    expect(mixed.present?.has("ins_source/conn_requests")).toBe(false);
    expect((await residualOf([raw(null)])).present?.has("ins_source/ip")).toBe(false);
  });

  for (const dir of ["network-summaries", "origin-summaries", "security-value-summaries"]) {
    it(`rolls up raw windows as summary.rs does (${dir})`, async () => {
      const { buffers, files } = loadSummaryFixtures(dir);
      const raw = files("raw");
      const summaries = files("window");
      expect(raw.length).toBeGreaterThan(0);
      for (const file of raw) {
        const summary = summaries.find((s) => s.start === file.start && s.end === file.end)!;
        const decoded = (await decodeRollup(buffers[summary.key], 300_000, INSIGHTS_SUMMARY_SPEC))!;
        for (const [group, field] of GROUPS) expect(decoded.truncated.has(`${group}/${field}`)).toBe(false);
      }
    });
  }

  it("counts 404s and auth-path denials per IP as ins_ip does", async () => {
    const rows: [string | null, number | null, string | null][] = [
      ["1.1.1.1", 404, "/x"],
      ["1.1.1.1", 403, "/API/OAuth/cb"],
      ["1.1.1.1", 401, "/public"],
      ["1.1.1.1", 403, ""],
      ["2.2.2.2", 401, "/wp/XMLRPC.php"],
      ["", 404, "/x"],
      [null, 404, "/x"],
      ["3.3.3.3", null, "/login"],
      ["3.3.3.3", 200, "/login"],
    ];
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map(() => new Date(1_000)) },
        { name: "ip", type: "STRING", data: rows.map((r) => r[0]) },
        { name: "status", type: "INT64", data: rows.map((r) => (r[1] === null ? null : BigInt(r[1]))) },
        { name: "url", type: "STRING", data: rows.map((r) => r[2]) },
      ],
    });
    const ips = (await residualOf([file])).groups!.get("ins_ip")!.get("ip")!;
    expect(Object.fromEntries([...ips].map(([ip, a]) => [ip, [a.requests, a.errors, a.count]]))).toEqual({
      "1.1.1.1": [2, 1, 1],
      "2.2.2.2": [1, 1, 0],
    });
  });

  it("counts only rows in the range, adding up across a split", async () => {
    const { buffers, files } = loadSummaryFixtures("network-summaries");
    const raw = files("raw").map((file) => buffers[file.key]);
    const cut = Date.parse(files("raw")[2].start) + 7 * 60_000;
    const whole = await residualOf(raw);
    const [head, tail] = await Promise.all([residualOf(raw, -Infinity, cut), residualOf(raw, cut, Infinity)]);
    const total = (r: Rollup) => [...r.dims.get("proto")!.values()].reduce((n, a) => n + a.requests, 0);
    expect(total(head)).toBeGreaterThan(0);
    expect(total(tail)).toBeGreaterThan(0);
    expect(total(head) + total(tail)).toBe(total(whole));
    expect(insightsView(mergeRollups([head, tail]))).toEqual(insightsView(whole));
  });

  it("renders floats as Rust's f64 Display", () => {
    expect([3, 0.1, 1e21, 1.5e-7, -2.5e22, 123.456].map(rustF64)).toEqual([
      "3", "0.1", "1000000000000000000000", "0.00000015", "-25000000000000000000000", "123.456",
    ]);
  });

  it("accumulates ins_ip/ip_win sketches, dims/oip, all_fields_ip, waf_sig_ind, and shield_routes", async () => {
    const t0 = 1_800_000_000_000;
    const rows = [
      { ts: t0 + 1000, ip: "9.9.9.1", status: 401, url: "/login", tls: "c1", ja4: "ja4_a", ja3: "ja3_a", oip: "10.0.0.1", ost: 502, waf_sig: "SQLI, XSS", edge: true, rid: "r1", prid: null, pop: "IAD", ottfb: 80_000 },
      { ts: t0 + 2000, ip: "9.9.9.1", status: 403, url: "/oauth/cb", tls: "c1", ja4: "ja4_a", ja3: "ja3_a", oip: "10.0.0.1", ost: 200, waf_sig: "SQLI", edge: false, rid: null, prid: "r1", pop: "DCA", ottfb: 20_000 },
      { ts: t0 + 3000, ip: "9.9.9.1", status: 404, url: "/missing/1", tls: "c2", ja4: "ja4_a", ja3: null, oip: "10.0.0.2", ost: 200, waf_sig: "", edge: null, rid: null, prid: null, pop: "IAD", ottfb: null },
      { ts: t0 + 4000, ip: "9.9.9.2", status: 200, url: "/login", tls: "c1", ja4: "ja4_a", ja3: "ja3_a", oip: null, ost: null, waf_sig: null, edge: null, rid: null, prid: null, pop: "IAD", ottfb: null },
    ];
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
        { name: "ip", type: "STRING", data: rows.map((r) => r.ip) },
        { name: "status", type: "INT64", data: rows.map((r) => BigInt(r.status)) },
        { name: "url", type: "STRING", data: rows.map((r) => r.url) },
        { name: "tls_ciphers_sha", type: "STRING", data: rows.map((r) => r.tls) },
        { name: "ja4", type: "STRING", data: rows.map((r) => r.ja4) },
        { name: "ja3", type: "STRING", data: rows.map((r) => r.ja3) },
        { name: "oip", type: "STRING", data: rows.map((r) => r.oip) },
        { name: "ost", type: "INT64", data: rows.map((r) => (r.ost == null ? null : BigInt(r.ost))) },
        { name: "waf_sig", type: "STRING", data: rows.map((r) => r.waf_sig) },
        { name: "edge", type: "BOOLEAN", data: rows.map((r) => r.edge) },
        { name: "rid", type: "STRING", data: rows.map((r) => r.rid) },
        { name: "prid", type: "STRING", data: rows.map((r) => r.prid) },
        { name: "pop", type: "STRING", data: rows.map((r) => r.pop) },
        { name: "ottfb", type: "INT64", data: rows.map((r) => (r.ottfb == null ? null : BigInt(r.ottfb))) },
      ],
    });
    const r = await residualOf([file]);
    const ipWin = r.groups!.get("ins_ip")!.get("ip_win")!.get("9.9.9.1")!;
    expect(ipWin.errors).toBe(2);
    expect(ipWin.count).toBe(1);
    expect(ipWin.ipTotalReqs).toBe(3);
    expect(ipWin.authAttempts).toBe(2);
    expect(ipWin.sketches.authPath?.count()).toBe(2);
    expect(ipWin.sketches.notFoundPath?.count()).toBe(1);

    expect(r.dims.get("oip")?.get("10.0.0.1")).toMatchObject({ requests: 2, ostTotal: 2, ost5xx: 1 });
    expect(r.fields.get("waf_sig_ind")?.get("SQLI")).toBe(2);
    expect(r.fields.get("waf_sig_ind")?.get("XSS")).toBe(1);
    expect(r.fieldIpSketches?.get("ja4")?.get("ja4_a")?.count()).toBe(2);
    expect(r.fieldIpSketches?.get("tls_ciphers_sha")?.get("c1")?.count()).toBe(2);
    expect(r.present?.has("all_fields_ip/ja4")).toBe(true);

    const route = r.groups!.get("shield_routes")!.get("route")!.get(JSON.stringify(["IAD", "DCA"]))!;
    expect(route.requests).toBe(1);
    expect(route.hists.overhead?.quantile(0.5)).toBeCloseTo(60_000, -3);
  });

  it("accumulates and marks present all 12 P2-5 keys from raw rows", async () => {
    const t0 = 1_800_000_000_000;
    const rows = [
      { ts: t0 + 1000, ip: "198.51.100.1", status: 200, url: "/.env", ua: "Mozilla/5.0 Chrome/118.0.0.0", ref: "https://www.google.com/search", ja4: "fp_res", ja3: "j3_res", p_type: null, asn: 15169, country: "US", metro: 501, dr: 5_000_000, rtt: 40_000, cr: 75, sid: "s1", c_type: "residential", c_speed: "broadband" },
      { ts: t0 + 1_201_000, ip: "198.51.100.1", status: 200, url: "/a/b/c", ua: "Mozilla/5.0 Chrome/118.0.0.0", ref: "-", ja4: "fp_res", ja3: "j3_res", p_type: "hosting", asn: 15169, country: "US", metro: 501, dr: 10_000_000, rtt: 60_000, cr: 120, sid: "s2", c_type: "cellular", c_speed: "mobile" },
    ];
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
        { name: "ip", type: "STRING", data: rows.map((r) => r.ip) },
        { name: "status", type: "INT64", data: rows.map((r) => BigInt(r.status)) },
        { name: "url", type: "STRING", data: rows.map((r) => r.url) },
        { name: "ua", type: "STRING", data: rows.map((r) => r.ua) },
        { name: "referer", type: "STRING", data: rows.map((r) => r.ref) },
        { name: "ja4", type: "STRING", data: rows.map((r) => r.ja4) },
        { name: "ja3", type: "STRING", data: rows.map((r) => r.ja3) },
        { name: "p_type", type: "STRING", data: rows.map((r) => r.p_type) },
        { name: "asn", type: "INT64", data: rows.map((r) => BigInt(r.asn)) },
        { name: "country", type: "STRING", data: rows.map((r) => r.country) },
        { name: "metro", type: "INT64", data: rows.map((r) => BigInt(r.metro)) },
        { name: "delivery_rate", type: "INT64", data: rows.map((r) => BigInt(r.dr)) },
        { name: "tcp_rtt", type: "INT64", data: rows.map((r) => BigInt(r.rtt)) },
        { name: "conn_requests", type: "INT64", data: rows.map((r) => BigInt(r.cr)) },
        { name: "edge_sid", type: "STRING", data: rows.map((r) => r.sid) },
        { name: "c_type", type: "STRING", data: rows.map((r) => r.c_type) },
        { name: "c_speed", type: "STRING", data: rows.map((r) => r.c_speed) },
      ],
    });
    const r = await residualOf([file]);
    for (const key of [
      "all_fields_ip/_ref_stem",
      "ins_ip/stale_browser", "ins_ip/ip_ls", "ins_ip/ip_odc", "ins_ip/ip_ca", "ins_ip/ip_sh",
      "ins_ip/rfd_ja4", "ins_ip/rfd_ja3",
      "ins_lat/metro_dr", "ins_lat/asn_metro", "ins_asn/c_type_mix",
    ]) {
      expect(r.present?.has(key), key).toBe(true);
    }
    expect(r.fields.get("_ref_stem")?.get("google")).toBe(1);
    expect(r.fieldIpSketches?.get("_ref_stem")?.get("google")?.count()).toBe(1);
    expect(r.groups!.get("ins_ip")!.get("stale_browser")!.get("Chrome 118")?.requests).toBe(2);
    expect(r.groups!.get("ins_ip")!.get("ip_ls")!.get("198.51.100.1")?.requests).toBe(1);
    expect(r.groups!.get("ins_ip")!.get("ip_odc")!.get("198.51.100.1")?.requests).toBe(1);
    expect(r.groups!.get("ins_ip")!.get("ip_ca")!.get("198.51.100.1")?.requests).toBe(2);
    expect(r.groups!.get("ins_ip")!.get("ip_sh")!.get("198.51.100.1")?.sketches.authPath?.count()).toBe(2);
    expect(r.groups!.get("ins_ip")!.get("rfd_ja4")!.get("fp_res")?.requests).toBe(1);
    expect(r.groups!.get("ins_ip")!.get("rfd_ja3")!.get("j3_res")?.requests).toBe(1);
    expect(r.groups!.get("ins_lat")!.get("metro_dr")!.get("501")?.elapsedCount).toBe(2);
    expect(r.groups!.get("ins_lat")!.get("asn_metro")!.get(JSON.stringify([15169, 501]))?.elapsedCount).toBe(2);
    expect(r.groups!.get("ins_asn")!.get("c_type_mix")!.get(JSON.stringify(["residential", "broadband"]))?.requests).toBe(1);
    expect(r.groups!.get("ins_asn")!.get("c_type_mix")!.get(JSON.stringify(["cellular", "mobile"]))?.requests).toBe(1);
  });

  it("only advertises all_fields_ip sketch keys whose source columns are read", () => {
    const readColumns = new Set<string>(INSIGHTS_RESIDUAL.columns);
    for (const key of INSIGHTS_RESIDUAL.keys) {
      if (!key.startsWith("all_fields_ip/")) continue;
      const field = key.slice("all_fields_ip/".length);
      if (field === "_ref_stem") continue;
      expect(readColumns.has(field), `${key} must have ${field} in INSIGHTS_RESIDUAL.columns`).toBe(true);
    }
  });

  it("keeps leading-zero Chrome major versions separate and advertises exact stale_browser marker", async () => {
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1_000), new Date(2_000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1.0, 1.0] },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.2"] },
        { name: "ua", type: "STRING", data: ["Mozilla/5.0 Chrome/01.0", "Mozilla/5.0 Chrome/1.0"] },
      ],
    });
    const r = await residualOf([file]);
    expect(r.present?.has("ins_source/!stale_browser:exact_v1")).toBe(true);
    const sb = r.groups!.get("ins_ip")!.get("stale_browser")!;
    expect(sb.get("Chrome 01")?.requests).toBe(1);
    expect(sb.get("Chrome 1")?.requests).toBe(1);
  });

  it("accumulates ins_source/!source_coverage:complete_v1, ins_url/pcr, ins_ip/ip_rsa, and ins_ip/fp_cov", async () => {
    const t0 = 1_800_000_000_000;
    const slots = GENERATED_CLOUD_WIRE_SLOTS as Record<string, number>;
    const bits = new Uint8Array(32);
    bits[31] = 128;
    for (const f of ["url", "status", "resp_bytes", "resp_header_content_encoding", "ip", "req_header_bytes", "ja4", "ja3"]) {
      const slot = slots[f];
      if (slot !== undefined) bits[Math.floor(slot / 8)] |= 1 << (slot % 8);
    }
    const marker = `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:`;
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1000), new Date(t0 + 2000), new Date(t0 + 3000), new Date(t0 + 4000), new Date(t0 + 5000)] },
        { name: "url", type: "STRING", data: ["/static/app.js", "/static/app.js", "/api/data", "/static/app.js", "/static/app.js"] },
        { name: "status", type: "INT64", data: [BigInt(200), BigInt(200), BigInt(200), BigInt(304), BigInt(200)] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(2048), BigInt(2048), BigInt(2048), BigInt(4096), BigInt(512)] },
        { name: "resp_header_content_encoding", type: "STRING", data: ["", "gzip", "", "", ""] },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.1", "198.51.100.2", "198.51.100.2", "198.51.100.2"] },
        { name: "req_header_bytes", type: "INT64", data: [BigInt(16384), BigInt(8192), BigInt(512), BigInt(512), BigInt(512)] },
        { name: "ja4", type: "STRING", data: ["fp1", "fp1", "fp2", null, null] },
        { name: "ja3", type: "STRING", data: ["j1", "j1", null, null, null] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [marker, marker, marker, marker, marker] },
      ],
    });
    const r = await residualOf([file]);
    expect(r.present?.has("ins_source/!source_coverage:complete_v1")).toBe(true);
    expect(r.present?.has("ins_url/pcr")).toBe(true);
    expect(r.present?.has("ins_ip/ip_rsa")).toBe(true);
    expect(r.present?.has("ins_ip/fp_cov")).toBe(true);

    const pcr = r.groups!.get("ins_url")!.get("pcr")!;
    expect(pcr.get("/static/app.js")?.requests).toBe(2);
    expect(pcr.get("/static/app.js")?.count).toBe(1);
    expect(pcr.has("/api/data")).toBe(false);

    const rsa = r.groups!.get("ins_ip")!.get("ip_rsa")!.get("198.51.100.1")!;
    expect(rsa.requests).toBe(2);
    expect(rsa.count).toBe(2);
    expect(rsa.elapsedSum).toBe(24576);

    const fpCov = r.groups!.get("ins_ip")!.get("fp_cov")!;
    expect(fpCov.get("ja4")?.requests).toBe(3);
    expect(fpCov.get("ja3")?.requests).toBe(2);
  });

  it("preserves string and boolean ins_source markers and counts all_fields/ddos_detected", async () => {
    const t0 = 1_800_000_000_000;
    const slots = GENERATED_CLOUD_WIRE_SLOTS as Record<string, number>;
    const fields = ["waf_sig", "transport", "tls_ciphers_sha", "oip", "resp_vary", "ddos_detected", "is_shield"] as const;
    const bits = new Uint8Array(32);
    bits[31] = 128;
    const custom: string[] = [];
    for (const f of fields) {
      const slot = slots[f];
      if (slot === undefined) custom.push(f);
      else bits[Math.floor(slot / 8)] |= 1 << (slot % 8);
    }
    const marker = `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:${custom.join(",")}`;
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1000), new Date(t0 + 2000), new Date(t0 + 3000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1.0, 1.0, 1.0] },
        { name: "waf_sig", type: "STRING", data: ["SQLI, XSS", null, ""] },
        { name: "transport", type: "STRING", data: ["quic", "tcp", "quic"] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["sha-a", "sha-b", "sha-a"] },
        { name: "oip", type: "STRING", data: ["203.0.113.10", "203.0.113.10", null] },
        { name: "resp_vary", type: "STRING", data: ["Accept-Encoding", null, ""] },
        { name: "ddos_detected", type: "BOOLEAN", data: [false, false, null] },
        { name: "is_shield", type: "BOOLEAN", data: [false, true, false] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [marker, marker, marker] },
      ],
    });
    const r = await residualOf([file]);
    for (const f of fields) {
      expect(r.present?.has(`ins_source/${f}`), `ins_source/${f}`).toBe(true);
    }
    expect(r.uncutGroups?.has("all_fields/ddos_detected")).toBe(true);
    expect(r.fields.get("ddos_detected")?.get("false")).toBe(2);
    expect(r.fields.get("ddos_detected")?.get("true") ?? 0).toBe(0);
  });

  it("avoids repeated JSON.stringify calls for duplicate composite keys while preserving exact keys", async () => {
    const t0 = 1_800_000_000_000;
    const count = 8;
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(t0 + i * 1000)) },
        { name: "sample_prob", type: "DOUBLE", data: Array(count).fill(1.0) },
        { name: "status", type: "INT64", data: Array(count).fill(BigInt(200)) },
        { name: "country", type: "STRING", data: Array.from({ length: count }, (_, i) => (i < 4 ? "US" : "CA")) },
        { name: "city", type: "STRING", data: Array.from({ length: count }, (_, i) => (i < 4 ? "NYC" : "YYZ")) },
        { name: "region", type: "STRING", data: Array.from({ length: count }, (_, i) => (i < 4 ? "NY" : null)) },
        { name: "asn", type: "INT64", data: Array.from({ length: count }, (_, i) => BigInt(i < 4 ? 15169 : 13335)) },
        { name: "metro", type: "INT64", data: Array(count).fill(BigInt(501)) },
        { name: "tcp_rtt", type: "DOUBLE", data: Array(count).fill(12.5) },
        { name: "c_type", type: "STRING", data: Array.from({ length: count }, (_, i) => (i < 4 ? "broadband" : "cellular")) },
        { name: "c_speed", type: "STRING", data: Array.from({ length: count }, (_, i) => (i < 4 ? "high" : null)) },
        { name: "pop", type: "STRING", data: Array.from({ length: count }, (_, i) => (i % 2 === 0 ? "EWR" : "IAD")) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: count }, (_, i) => i % 2 === 0) },
        { name: "rid", type: "STRING", data: Array.from({ length: count }, (_, i) => (i % 2 === 0 ? `r${i}` : null)) },
        { name: "prid", type: "STRING", data: Array.from({ length: count }, (_, i) => (i % 2 === 1 ? `r${i - 1}` : null)) },
        { name: "ottfb", type: "INT64", data: Array.from({ length: count }, (_, i) => BigInt(i % 2 === 0 ? 5000 : 2000)) },
      ],
    });
    const spy = vi.spyOn(JSON, "stringify");
    try {
      const r = await residualOf([file]);
      // 2 cities + 2 latCities + 1 asnMetro + 2 cTypeMix + 1 shieldRoute = 8 unique composite keys total.
      expect(spy).toHaveBeenCalledTimes(8);
      spy.mockRestore();
      expect(r.dims.get("city")?.get(JSON.stringify(["US", "NYC"]))?.requests).toBe(4);
      expect(r.dims.get("city")?.get(JSON.stringify(["CA", "YYZ"]))?.requests).toBe(4);
      expect(r.groups?.get("ins_lat")?.get("city")?.get(JSON.stringify(["NYC", "NY", "US"]))?.requests).toBe(4);
      expect(r.groups?.get("ins_lat")?.get("city")?.get(JSON.stringify(["YYZ", null, "CA"]))?.requests).toBe(4);
      expect(r.groups?.get("ins_lat")?.get("asn_metro")?.get(JSON.stringify([15169, 501]))?.requests).toBe(4);
      expect(r.groups?.get("ins_asn")?.get("c_type_mix")?.get(JSON.stringify(["broadband", "high"]))?.requests).toBe(4);
      expect(r.groups?.get("ins_asn")?.get("c_type_mix")?.get(JSON.stringify(["cellular", null]))?.requests).toBe(4);
      expect(r.groups?.get("shield_routes")?.get("route")?.get(JSON.stringify(["EWR", "IAD"]))?.requests).toBe(4);
    } finally {
      spy.mockRestore();
    }
  });

  it("omits IPs with no 401/403 denials or 404s from ins_ip/ip_win to match writer.rs", async () => {
    const t0 = 1_800_000_000_000;
    const file = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1000), new Date(t0 + 2000), new Date(t0 + 3000)] },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.2", "198.51.100.3"] },
        { name: "status", type: "INT64", data: [BigInt(200), BigInt(200), BigInt(404)] },
        { name: "url", type: "STRING", data: ["/home", "/login", "/missing"] },
      ],
    });
    const r = await residualOf([file]);
    const ipWin = r.groups!.get("ins_ip")!.get("ip_win")!;
    expect(ipWin.has("198.51.100.1")).toBe(false);
    expect(ipWin.has("198.51.100.2")).toBe(false);
    expect(ipWin.has("198.51.100.3")).toBe(true);
  });

  it("prefers range reads on wide request_compact files with exact parity, and omits shield columns for edge-only", async () => {
    expect(INSIGHTS_RESIDUAL.preferRanges).toBe(true);
    expect(INSIGHTS_EDGE_ONLY_RESIDUAL.preferRanges).toBe(true);
    for (const col of ["rid", "prid", "edge", "ttfb"]) {
      expect(INSIGHTS_RESIDUAL.columns).toContain(col);
      expect(INSIGHTS_EDGE_ONLY_RESIDUAL.columns).not.toContain(col);
    }
    expect(INSIGHTS_EDGE_ONLY_RESIDUAL.keys.has("shield_routes/route")).toBe(false);

    const t0 = Date.parse("2026-12-29T19:00:00Z");
    const rgRows = 250;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    let seed = 42;
    const noise = (len: number) => Array.from({ length: len }, () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return String.fromCharCode(33 + (seed % 90));
    }).join("");
    const file = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(t0 + i * 2000)) },
        { name: "sample_prob", type: "DOUBLE", data: Array(totalRows).fill(1.0) },
        { name: "status", type: "INT64", data: Array.from({ length: totalRows }, (_, i) => BigInt(i % 10 === 0 ? 404 : 200)) },
        { name: "cache", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => (i % 2 === 0 ? "HIT" : "MISS")) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `/item/${i % 11}`) },
        { name: "pop", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => (i % 2 === 0 ? "EWR" : "IAD")) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, (_, i) => i % 2 === 0) },
        { name: "rid", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => (i % 2 === 0 ? `r${i}` : null)) },
        { name: "prid", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => (i % 2 === 1 ? `r${i - 1}` : null)) },
        { name: "ottfb", type: "INT64", data: Array.from({ length: totalRows }, (_, i) => BigInt(i % 2 === 0 ? 5000 : 2000)) },
        { name: "resp_header_extra_payload", type: "STRING", data: Array.from({ length: totalRows }, () => noise(500)) },
      ],
    });
    expect(file.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    const endMs = t0 + totalRows * 2000;
    const windowFrom = t0;
    const windowTo = t0 + Math.floor(0.6 * (endMs - t0));
    const entry = {
      key: "processed/request/year=2026/month=12/day=29/hour=19/compact=ins-ranged.parquet",
      start: new Date(t0).toISOString(),
      end: new Date(endMs).toISOString(),
      size: file.byteLength,
      rows: totalRows,
      etag: '"etag-ins-ranged"',
    };
    let wholeCalls = 0;
    let rangeCalls = 0;
    let downloaded = 0;
    const source = {
      cacheScope: `ins-ranged-${Math.random()}`,
      fetchRange: async (_f: unknown, start: number, end: number) => {
        rangeCalls++;
        downloaded += end - start;
        return file.slice(start, end);
      },
      fetchFile: async () => {
        wholeCalls++;
        return { bytes: file.slice(0), cached: false };
      },
    };
    const projected = await (await projectedReader(
      source,
      INSIGHTS_RESIDUAL.columns,
      undefined,
      { fromMs: windowFrom, toMs: windowTo },
      "request",
      { preferRanges: INSIGHTS_RESIDUAL.preferRanges },
    )(entry)).read();
    expect(wholeCalls).toBe(0);
    expect(rangeCalls).toBeGreaterThan(0);
    expect(downloaded).toBeLessThan(file.byteLength);

    const direct = await residualOf([file], windowFrom, windowTo);
    const viaRange = await residualOf([projected.bytes], windowFrom, windowTo);
    expect(insightsView(viaRange)).toEqual(insightsView(direct));
    expect(viaRange.groups?.get("shield_routes")?.get("route")?.get(JSON.stringify(["EWR", "IAD"]))?.requests)
      .toBe(direct.groups?.get("shield_routes")?.get("route")?.get(JSON.stringify(["EWR", "IAD"]))?.requests);

    const edgeAcc = INSIGHTS_EDGE_ONLY_RESIDUAL.accumulate(windowFrom, windowTo);
    await edgeAcc.add(file);
    const edgeOnly = edgeAcc.finish();
    expect(edgeOnly.present?.has("shield_routes/route")).toBe(false);
    expect(edgeOnly.groups?.has("shield_routes")).toBe(false);
    expect(insightsView(edgeOnly)).toEqual(insightsView(direct));
  });

  it("defines exact column dependencies for every key and splits full/edgeOnly/baseline column sets", () => {
    expect(INSIGHTS_RESIDUAL.columns).toHaveLength(52);
    expect(INSIGHTS_EDGE_ONLY_RESIDUAL.columns).toHaveLength(48);
    expect(INSIGHTS_BASELINE_RESIDUAL.columns).toHaveLength(50);
    expect(INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.columns).toHaveLength(46);

    for (const key of INSIGHTS_RESIDUAL.keys) {
      expect(Object.hasOwn(INSIGHTS_KEY_COLUMNS, key), `missing INSIGHTS_KEY_COLUMNS entry for ${key}`).toBe(true);
    }
    expect(insightsColumnsForKeys(INSIGHTS_RESIDUAL.keys)).toEqual(INSIGHTS_RESIDUAL.columns);
    expect(insightsColumnsForKeys(INSIGHTS_EDGE_ONLY_RESIDUAL.keys, { edgeOnly: true })).toEqual(INSIGHTS_EDGE_ONLY_RESIDUAL.columns);
    expect(insightsColumnsForKeys(INSIGHTS_BASELINE_RESIDUAL.keys, { baseline: true })).toEqual(INSIGHTS_BASELINE_RESIDUAL.columns);
    expect(insightsColumnsForKeys(INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.keys, { baseline: true, edgeOnly: true }))
      .toEqual(INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.columns);

    // Baseline drops only provably window-only columns (oip, ddos_detected); ost and fastly_error remain.
    for (const col of ["oip", "ddos_detected"]) {
      expect(INSIGHTS_RESIDUAL.columns).toContain(col);
      expect(INSIGHTS_BASELINE_RESIDUAL.columns).not.toContain(col);
      expect(INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.columns).not.toContain(col);
    }
    for (const col of ["ost", "fastly_error", "resp_bytes", "status"]) {
      expect(INSIGHTS_BASELINE_RESIDUAL.columns).toContain(col);
      expect(INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.columns).toContain(col);
    }
    for (const col of ["rid", "prid", "edge", "ttfb"]) {
      expect(INSIGHTS_BASELINE_RESIDUAL.columns).toContain(col);
      expect(INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.columns).not.toContain(col);
    }
    for (const key of ["dims/oip", "all_fields/ddos_detected", "ins_ip/ip_win"]) {
      expect(INSIGHTS_RESIDUAL.keys.has(key)).toBe(true);
      expect(INSIGHTS_BASELINE_RESIDUAL.keys.has(key)).toBe(false);
    }
    expect(INSIGHTS_BASELINE_RESIDUAL.keys.has("all_fields/ost")).toBe(true);
    expect(INSIGHTS_BASELINE_RESIDUAL.keys.has("all_fields/fastly_error")).toBe(true);

    expect(INSIGHTS_RESIDUAL.forKeys!(new Set(["unknown/key"]))).toBeNull();
    expect(INSIGHTS_RESIDUAL.forKeys!(new Set(INSIGHTS_RESIDUAL.keys))).toBe(INSIGHTS_RESIDUAL);
    expect(INSIGHTS_EDGE_ONLY_RESIDUAL.forKeys!(new Set(["shield_routes/route"]))).toBeNull();
    expect(INSIGHTS_BASELINE_RESIDUAL.forKeys!(new Set(["dims/oip", "all_fields/ddos_detected", "ins_ip/ip_win"]))).toBeNull();

    expect(insightsColumnsForKeys(["shield_routes/route"])).toEqual(
      INSIGHTS_RESIDUAL.columns.filter((c) =>
        new Set([...INSIGHTS_BASE_COLUMNS, "edge", "rid", "prid", "pop", "ottfb", "ttfb"]).has(c)),
    );
    expect(insightsColumnsForKeys(["ins_ip/ip_ca"])).toEqual(
      INSIGHTS_RESIDUAL.columns.filter((c) =>
        new Set([...INSIGHTS_BASE_COLUMNS, "ip", "conn_requests"]).has(c)),
    );
    expect(insightsColumnsForKeys(["ins_asn/health"])).toEqual(
      INSIGHTS_RESIDUAL.columns.filter((c) =>
        new Set([...INSIGHTS_BASE_COLUMNS, "asn", "ploss", "rtt_var", "retrans"]).has(c)),
    );
  });

  it("matches full 52-column INSIGHTS_RESIDUAL bit-for-bit across every split key and baseline/edgeOnly variants", async () => {
    const t0 = 1_800_000_000_000;
    const fromMs = t0;
    const toMs = t0 + 10_000;
    const marker = fixtureSourceMarker(
      [
        "timestamp", "sample_prob", "status", "cache", "url", "elapsed", "ip", "country", "city", "region",
        "pop", "server_region", "asn", "p_type", "method", "referer", "ua", "transport", "protocol", "oip",
        "ost", "waf_sig", "tls_ciphers_sha", "ja4", "ja3", "rid", "prid", "edge", "ottfb", "oconnect_ms",
        "ttfb", "c_type", "c_speed", "metro", "conn_requests", "edge_sid", "delivery_rate", "tcp_rtt",
        "ploss", "rtt_var", "retrans", "resp_bytes", "resp_header_content_encoding", "req_header_bytes",
        "fastly_error", "ddos_detected",
      ],
      { completeProbability: true },
    );
    const fullFile = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [t0 + 1000, t0 + 2000, t0 + 3000, t0 + 4000, t0 + 12_000].map((t) => new Date(t)) },
        { name: "sample_prob", type: "DOUBLE", data: [1.0, 0.5, 0.25, 1.0, 0.1] },
        { name: "status", type: "INT64", data: [401, 404, 200, 502, 500].map(BigInt) },
        { name: "cache", type: "STRING", data: ["MISS", "HIT", "MISS", "PASS", "HIT"] },
        { name: "url", type: "STRING", data: ["/oauth/login", "/a/b/c", "/static/app.js", "/.env", "/ignored"] },
        { name: "elapsed", type: "INT64", data: [12000, 8000, 4500, 15000, 99999].map(BigInt) },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.2", "198.51.100.1", "198.51.100.3", "198.51.100.9"] },
        { name: "country", type: "STRING", data: ["US", "US", "CA", "US", "DE"] },
        { name: "geo_country", type: "STRING", data: ["US", null, "CA", "US", "DE"] },
        { name: "city", type: "STRING", data: ["NYC", "Boston", "Toronto", "NYC", "Berlin"] },
        { name: "geo_city", type: "STRING", data: ["New York", null, "Toronto", null, "Berlin"] },
        { name: "region", type: "STRING", data: ["NY", "MA", "ON", "NY", "BE"] },
        { name: "pop", type: "STRING", data: ["EWR", "IAD", "YYZ", "EWR", "FRA"] },
        { name: "server_region", type: "STRING", data: ["us-east", "us-east", "ca-east", "us-east", "eu"] },
        { name: "asn", type: "INT64", data: [15169, 13335, 15169, 7018, 9999].map(BigInt) },
        { name: "p_type", type: "STRING", data: [null, "hosting", null, "residential", "hosting"] },
        { name: "method", type: "STRING", data: ["POST", "GET", "GET", "HEAD", "DELETE"] },
        { name: "referer", type: "STRING", data: ["https://www.google.com/search", "-", "", "https://example.org/", "https://x.test"] },
        { name: "ua", type: "STRING", data: ["Mozilla/5.0 Chrome/118.0.0.0", "ExampleBot/1.0", "Mozilla/5.0 Chrome/01.0", "Python-requests/2.31", "curl/8.0"] },
        { name: "transport", type: "STRING", data: ["quic", "tcp", "quic", "tcp", "tcp"] },
        { name: "protocol", type: "STRING", data: ["h3", null, "h2", "h2", "h1"] },
        { name: "proto", type: "STRING", data: ["fallback", "h2", "fallback", "fallback", "fallback"] },
        { name: "oip", type: "STRING", data: ["203.0.113.10", "203.0.113.10", "203.0.113.20", null, "203.0.113.99"] },
        { name: "ost", type: "INT64", data: [502, 200, 200, 503, 500].map(BigInt) },
        { name: "waf_sig", type: "STRING", data: ["SQLI, XSS", "SQLI", "", null, "RCE"] },
        { name: "tls_ciphers_sha", type: "STRING", data: ["c1", "c2", "c1", "c3", "c9"] },
        { name: "ja4", type: "STRING", data: ["j4_a", "j4_b", "j4_a", null, "j4_z"] },
        { name: "ja3", type: "STRING", data: ["j3_a", null, "j3_a", "j3_c", "j3_z"] },
        { name: "rid", type: "STRING", data: ["r1", null, "r2", null, "r9"] },
        { name: "prid", type: "STRING", data: [null, "r1", null, "r2", "r9"] },
        { name: "edge", type: "BOOLEAN", data: [true, false, true, false, true] },
        { name: "ottfb", type: "INT64", data: [50_000, 20_000, null, 40_000, 90_000].map((v) => (v == null ? null : BigInt(v))) },
        { name: "oconnect_ms", type: "DOUBLE", data: [12.5, 4.0, null, 8.0, 99.0] },
        { name: "ttfb", type: "DOUBLE", data: [0.05, 0.02, 0.03, 0.06, 0.9] },
        { name: "c_type", type: "STRING", data: ["broadband", "cellular", "broadband", "cable", "dialup"] },
        { name: "c_speed", type: "STRING", data: ["high", "", null, "medium", "low"] },
        { name: "metro", type: "INT64", data: [501, 501, 506, 501, 999].map(BigInt) },
        { name: "conn_requests", type: "INT64", data: [12, 4, 20, null, 88].map((v) => (v == null ? null : BigInt(v))) },
        { name: "edge_sid", type: "STRING", data: ["s1", "s2", "s3", null, "s9"] },
        { name: "delivery_rate", type: "INT64", data: [5_000_000, null, 8_000_000, 2_000_000, 999].map((v) => (v == null ? null : BigInt(v))) },
        { name: "tcpi_delivery_rate", type: "INT64", data: [null, 3_000_000, null, null, 111].map((v) => (v == null ? null : BigInt(v))) },
        { name: "tcp_rtt", type: "DOUBLE", data: [25.4, 30.2, 40.0, 12.1, 999.0] },
        { name: "ploss", type: "DOUBLE", data: [0.01, 0.05, null, 0.0, 0.9] },
        { name: "rtt_var", type: "INT64", data: [1200, 2400, null, 800, 99999].map((v) => (v == null ? null : BigInt(v))) },
        { name: "retrans", type: "INT64", data: [1, 0, null, 3, 99].map((v) => (v == null ? null : BigInt(v))) },
        { name: "resp_bytes", type: "INT64", data: [2048, 512, 4096, 1024, 99999].map(BigInt) },
        { name: "resp_header_content_encoding", type: "STRING", data: ["", null, "gzip", null, "br"] },
        { name: "content_encoding", type: "STRING", data: [null, "br", "", null, "zstd"] },
        { name: "req_header_bytes", type: "INT64", data: [1024, 2048, 512, null, 9999].map((v) => (v == null ? null : BigInt(v))) },
        { name: "fastly_error", type: "STRING", data: ["err_a", "", null, "err_b", "err_z"] },
        { name: "ddos_detected", type: "BOOLEAN", data: [false, true, false, null, true] },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array(5).fill(marker) },
      ],
    });

    const snapAgg = (agg: RollupAgg) => ({
      requests: agg.requests,
      count: agg.count,
      errors: agg.errors,
      status5xx: agg.status5xx,
      hitRequests: agg.hitRequests,
      missRequests: agg.missRequests,
      passRequests: agg.passRequests,
      respBytes: agg.respBytes,
      ostTotal: agg.ostTotal,
      ost5xx: agg.ost5xx,
      elapsedCount: agg.elapsedCount,
      elapsedSum: agg.elapsedSum,
      plossSum: agg.plossSum,
      plossCount: agg.plossCount,
      rttvarSum: agg.rttvarSum,
      rttvarCount: agg.rttvarCount,
      retransSum: agg.retransSum,
      retrans: agg.retrans,
      authAttempts: agg.authAttempts,
      ipTotalReqs: agg.ipTotalReqs,
      elapsedHist: agg.hists.elapsed?.toBytes() ?? null,
      overheadHist: agg.hists.overhead?.toBytes() ?? null,
      authSketch: agg.sketches.authPath?.toBytes() ?? null,
      notFoundSketch: agg.sketches.notFoundPath?.toBytes() ?? null,
    });
    const snapAggMap = (map: Map<string, RollupAgg> | undefined) =>
      map ? Object.fromEntries([...map.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([k, v]) => [k, snapAgg(v)])) : undefined;
    const snapFieldMap = (map: Map<string, number> | undefined) =>
      map ? Object.fromEntries([...map.entries()].sort(([a], [b]) => a.localeCompare(b))) : undefined;
    const snapSketchMap = (map: Map<string, Hll> | undefined) =>
      map ? Object.fromEntries([...map.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([k, v]) => [k, v.toBytes()])) : undefined;
    const snapKey = (r: Rollup, key: string) => {
      if (key === "field_totals") return snapFieldMap(r.fieldTotals);
      const slash = key.indexOf("/");
      const group = key.slice(0, slash);
      const field = key.slice(slash + 1);
      if (group === "ins_source") return r.present?.has(key) ?? false;
      if (group === "dims") return snapAggMap(r.dims.get(field));
      if (group === "all_fields") return snapFieldMap(r.fields.get(field));
      if (group === "all_fields_ip") return snapSketchMap(r.fieldIpSketches?.get(field));
      return snapAggMap(r.groups?.get(group)?.get(field));
    };

    const run = async (res: typeof INSIGHTS_RESIDUAL, buf = fullFile) => {
      const acc = res.accumulate(fromMs, toMs);
      await acc.add(buf);
      return acc.finish();
    };

    const full = await run(INSIGHTS_RESIDUAL);
    for (const key of INSIGHTS_RESIDUAL.keys) {
      const partial = createInsightsPartialResidual([key]);
      expect(partial.columns, key).toEqual(insightsColumnsForKeys([key]));
      const got = await run(partial);
      expect(got.weightsExact, `${key} weightsExact`).toBe(full.weightsExact);
      expect(got.minSampleProb, `${key} minSampleProb`).toBe(full.minSampleProb);
      expect(got.present?.has(key), `${key} present`).toBe(full.present?.has(key));
      expect(got.uncutGroups?.has(key), `${key} uncut`).toBe(full.uncutGroups?.has(key));
      expect(got.truncated.has(key), `${key} truncated`).toBe(full.truncated.has(key));
      expect(snapKey(got, key), `${key} data`).toEqual(snapKey(full, key));

      if (key !== "field_totals") expect(got.fieldTotals, `${key} must not leak fieldTotals`).toBeUndefined();
      if (!key.startsWith("dims/")) expect(got.dims.size, `${key} must not leak dims`).toBe(0);
      if (!key.startsWith("all_fields/")) expect(got.fields.size, `${key} must not leak fields`).toBe(0);
      if (!key.startsWith("all_fields_ip/")) expect(got.fieldIpSketches?.size ?? 0, `${key} must not leak sketches`).toBe(0);
    }

    const base = await run(INSIGHTS_BASELINE_RESIDUAL);
    expect(base.dims.has("oip")).toBe(false);
    expect(base.fields.has("ddos_detected")).toBe(false);
    expect(base.groups?.get("ins_ip")?.has("ip_win")).toBe(false);
    for (const key of INSIGHTS_BASELINE_RESIDUAL.keys) {
      expect(base.present?.has(key), `baseline ${key} present`).toBe(full.present?.has(key));
      expect(base.uncutGroups?.has(key), `baseline ${key} uncut`).toBe(full.uncutGroups?.has(key));
      expect(snapKey(base, key), `baseline ${key} data`).toEqual(snapKey(full, key));
    }

    const baseEdge = await run(INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL);
    expect(baseEdge.groups?.has("shield_routes")).toBe(false);
    for (const key of INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.keys) {
      expect(baseEdge.present?.has(key), `baseline-edge ${key} present`).toBe(full.present?.has(key));
      expect(snapKey(baseEdge, key), `baseline-edge ${key} data`).toEqual(snapKey(full, key));
    }

    // All-null encoding column must drop ins_source/resp_header_content_encoding on partial reads too.
    const noEncFile = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1.0] },
        { name: "resp_header_content_encoding", type: "STRING", data: [null] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
      ],
    });
    const fullNoEnc = await run(INSIGHTS_RESIDUAL, noEncFile);
    const partialNoEnc = await run(createInsightsPartialResidual(["ins_source/resp_header_content_encoding"]), noEncFile);
    expect(partialNoEnc.present?.has("ins_source/resp_header_content_encoding"))
      .toBe(fullNoEnc.present?.has("ins_source/resp_header_content_encoding"));
    expect(partialNoEnc.present?.has("ins_source/resp_header_content_encoding")).toBe(false);

    // Status = 0 fails POSITIVE_STATUS_COVERAGE on partial reads just like full reads.
    const zeroStatusFile = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t0 + 1000)] },
        { name: "sample_prob", type: "DOUBLE", data: [1.0] },
        { name: "status", type: "INT64", data: [BigInt(0)] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
      ],
    });
    expect((await run(createInsightsPartialResidual([POSITIVE_STATUS_COVERAGE]), zeroStatusFile)).present?.has(POSITIVE_STATUS_COVERAGE)).toBe(false);
    expect((await run(createInsightsPartialResidual([UNSAMPLED_INSIGHT_COVERAGE, COMPLETE_SOURCE_COVERAGE]), zeroStatusFile)).present?.has(UNSAMPLED_INSIGHT_COVERAGE)).toBe(true);
    expect((await run(createInsightsPartialResidual([UNSAMPLED_INSIGHT_COVERAGE, COMPLETE_SOURCE_COVERAGE]), zeroStatusFile)).present?.has(COMPLETE_SOURCE_COVERAGE)).toBe(true);
  });
});
