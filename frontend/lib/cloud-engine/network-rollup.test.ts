// @vitest-environment node
import { randomBytes } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["client_rtt_us", "client_ploss", "client_tcpi_rtt", "client_tcpi_rttvar"]),
}));
import { parquetWriteBuffer } from "hyparquet-writer";
import { Histogram } from "./dashboard/histogram";
import { MissingCloudFileError } from "./dashboard/file-errors";
import { DuckDBAnalyticalEngine as ParquetEngine } from "./dashboard/duckdb";
import type { ManifestFile } from "./dashboard/manifest";
import {
  CACHE_V2_COLUMN,
  decodeRollup,
  deserializeDecodedRollup,
  hasCachedSummaryRollup,
  markCacheClassified,
  mergeRollups,
  serializeDecodedRollup,
  type Rollup,
  type RollupResult,
  type RollupTelemetry,
} from "./dashboard/rollup-query";
import {
  FIXTURE_START,
  SUMMARY_FIXTURE_BUFFERS as BUFFERS,
  fixtureFiles,
  fixturePage,
} from "./dashboard/summary-fixtures";
import { editSummaryRows, withSummaryLayout } from "./dashboard/summary-layout-fixture";
import { fixtureSource, projectingSource } from "./dashboard/test-fixtures";
import { fnv1a32 } from "./parquet-key";
import { handleNetworkRequest, queryNetworkHealth, queryNetworkQuality, queryPopHealth } from "./network";
import {
  createNetworkFilteredResidual,
  NETWORK_RESIDUAL,
  POP_HEALTH_RESIDUAL,
  SHIELDING_PREFLIGHT_RESIDUAL,
} from "./network-residual";
import {
  GENERATED_CLOUD_WIRE_SLOTS,
  GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT,
} from "../generated/catalogMeta.generated";
import {
  canServeHealthFromRollup,
  FILTERED_NETWORK_SUMMARY_SPEC,
  isNetworkPartial,
  isShieldingPartial,
  mapFromRollup,
  mergeNetworkPartial,
  NETWORK_SUMMARY_SPEC,
  networkFromRollup,
  networkHealthFromRollup,
  networkRollupEligible,
  POP_HEALTH_SUMMARY_SPEC,
  popHealthFromRollup,
  qualityFromRollup,
  SHIELDING_PREFLIGHT_SUMMARY_SPEC,
  transportFromRollup,
} from "./network-rollup";
import { shieldingFromRollup } from "./origin-rollup";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const RAW = fixtureFiles("raw");
const WINDOWS = fixtureFiles("window");
const HOURS = fixtureFiles("hour").filter((f) => f.key.includes("-c4-"));
const SECTIONS = ["summary", "leaderboard", "metro_leaderboard", "heatmap", "buckets"];
const MAP = ["buckets", "cities", "map_buckets"];

async function rollupOf(files: ManifestFile[], stepMs = 300_000): Promise<RollupResult> {
  const parts = await Promise.all(files.map((f) => decodeRollup(BUFFERS[f.key], stepMs)));
  return {
    rollup: mergeRollups(parts.map((p) => p!)),
    dataFromMs: T0,
    dataThroughMs: T1,
  };
}

const near = (actual: unknown, expected: number | null, rel = 0.1) => {
  if (expected == null) return expect(actual).toBeNull();
  expect(actual).not.toBeNull();
  expect(Math.abs(Number(actual) - expected)).toBeLessThanOrEqual(Math.abs(expected) * rel);
};

const withoutRows = (result: RollupResult, ...rows: string[]): RollupResult => {
  const present = new Set(result.rollup.present);
  for (const row of rows) present.delete(row);
  return { ...result, rollup: { ...result.rollup, present } };
};

type MapAnswer = NonNullable<ReturnType<typeof mapFromRollup>>;
const mapCells = (map: Pick<MapAnswer, "cities" | "map_buckets">) => new Map(map.map_buckets.flatMap((b) =>
  b.cities.map(({ city_idx, ...c }) => [`${b.bucket}|${b.bucket_idx}|${c.country}|${map.cities[city_idx as number].name}`, c]),
));

const byKey = <T extends Record<string, unknown>>(rows: readonly T[], key: (row: T) => string) =>
  new Map(rows.map((row) => [key(row), row]));

describe("network rollup vs raw DuckDB over the same rows", () => {
  const engine = new ParquetEngine();
  const lease = engine.lease([]);
  let raw: Awaited<ReturnType<typeof queryNetworkHealth>>;
  let rawPops: Awaited<ReturnType<typeof queryPopHealth>>;
  let rawBundle: Record<string, unknown>;
  let rawTransport: Record<string, unknown>;
  let rawMap: Awaited<ReturnType<typeof queryNetworkHealth>>;
  type QualityAsn = { asn: number; avg_ploss_pct: number; avg_rttvar_ms: number };
  let rawQuality: Awaited<ReturnType<typeof queryNetworkQuality>>;
  const rawAsns = () => rawQuality.by_asn as QualityAsn[];
  let rawParts: Record<string, unknown>;

  beforeAll(async () => {
    for (const file of RAW) {
      await lease.ingestFile(file.key, `${file.key}.parquet`, BUFFERS[file.key], undefined, undefined, "request", {
        deferView: true,
      });
    }
    await lease.publishView();
    const params = { engine: lease.readContext(), start_time: T0, end_time: T1, bucket_seconds: 900, top_n: 30 };
    raw = await queryNetworkHealth({ ...params, sections: SECTIONS });
    rawPops = await queryPopHealth(params);
    rawBundle = await handleNetworkRequest("/api/network/bundle", { ...params, sections: [...SECTIONS, "pop_health"] });
    rawTransport = (await handleNetworkRequest("/api/network/bundle", { ...params, sections: ["transport"] }) as {
      transport: Record<string, unknown>;
    }).transport;
    rawMap = await queryNetworkHealth({ ...params, sections: [...SECTIONS, "cities", "map_buckets"] });
    rawQuality = await queryNetworkQuality({ ...params, region_country: "US" });
    rawParts = await handleNetworkRequest("/api/network-quality", {
      ...params, region_country: "US", quality_parts: ["throughput", "region", "asn_client"],
      quality_asns: rawAsns().map((row) => row.asn),
    }) as Record<string, unknown>;
  }, 60_000);

  afterAll(async () => {
    lease.release();
    await engine.reset();
  });

  it("matches the raw summary counts exactly and its RTT quantiles approximately", async () => {
    const health = networkHealthFromRollup(await rollupOf(WINDOWS), { bucket_seconds: 900, top_n: 30 })!;
    expect(raw.has_data).toBe(true);
    expect(health.summary.total_requests).toBe(raw.summary.total_requests);
    expect(health.summary.avg_rtt_ms).toBe(raw.summary.avg_rtt_ms);
    expect(health.summary.avg_ploss_pct).toBe(raw.summary.avg_ploss_pct);
    near(health.summary.median_rtt_ms, raw.summary.median_rtt_ms);
    near(health.summary.p95_rtt_ms, raw.summary.p95_rtt_ms);
    // The score moves with the histogram median and p10, so allow a few points either way.
    expect(Math.abs(health.summary.global_health_score! - raw.summary.global_health_score!)).toBeLessThanOrEqual(5);
  });

  it("matches raw per-country, per-ASN and per-metro counts, loss and 5xx shares", async () => {
    const health = networkHealthFromRollup(await rollupOf(WINDOWS), { bucket_seconds: 900, top_n: 30 })!;
    const exact = (row: Record<string, unknown>) => [row.reqs, row.avg_ploss, row.error_pct];

    const countries = byKey(health.by_country, (r) => String(r.country));
    expect([...countries.keys()].toSorted()).toEqual(raw.by_country.map((r) => String(r.country)).toSorted());
    expect(countries.has("Unknown")).toBe(true);
    for (const row of raw.by_country) {
      const got = countries.get(String(row.country))!;
      expect(exact(got), String(row.country)).toEqual(exact(row));
      near(got.rtt_med_us, Number(row.rtt_med_us));
    }

    const asns = byKey(health.by_asn, (r) => String(r.asn));
    expect([...asns.keys()].toSorted()).toEqual(raw.by_asn.map((r) => String(r.asn)).toSorted());
    expect(asns.has("0")).toBe(false);
    for (const row of raw.by_asn) {
      const got = asns.get(String(row.asn))!;
      expect([...exact(got), got.as_name], String(row.asn)).toEqual([...exact(row), row.as_name]);
      if (row.p95_rtt_us != null) expect(got.p95_rtt_us, String(row.asn)).toEqual(expect.any(Number));
      if (row.p99_rtt_us != null) expect(got.p99_rtt_us, String(row.asn)).toEqual(expect.any(Number));
    }
    expect(health.leaderboard.map((r) => [r.asn, r.total_reqs]).toSorted())
      .toEqual(raw.leaderboard.map((r) => [r.asn, r.total_reqs]).toSorted());

    const metroKey = (r: Record<string, unknown>) => `${r.country}|${r.city}`;
    const metros = byKey(health.metro_leaderboard as Record<string, unknown>[], metroKey);
    const rawMetros = raw.metro_leaderboard as Record<string, unknown>[];
    expect([...metros.keys()].toSorted()).toEqual(rawMetros.map(metroKey).toSorted());
    for (const row of rawMetros) {
      expect(exact(metros.get(metroKey(row))!), metroKey(row)).toEqual(exact(row));
    }
    expect(health.has_metro).toBe(raw.has_metro);
  });

  it("matches the raw ASN heatmap cell counts and buckets", async () => {
    const health = networkHealthFromRollup(await rollupOf(WINDOWS), { bucket_seconds: 900, top_n: 30 })!;
    expect(health.buckets).toEqual(raw.buckets);
    expect(health.buckets).toHaveLength(8);
    type Row = { asn: number; label: string; total_reqs: number; buckets: Record<string, unknown>[] };
    const cells = (rows: readonly Row[]) =>
      Object.fromEntries(rows.map((row) => [
        row.asn,
        [row.label, row.total_reqs, row.buckets.map((b) => [
          b.bucket, b.bucket_idx, b.reqs, b.avg_ploss == null ? null : Number(Number(b.avg_ploss).toFixed(12)), b.error_pct,
        ])],
      ]));
    expect(cells(health.heatmap as Row[])).toEqual(cells(raw.heatmap as Row[]));
  });

  it("matches raw PoP counts, bytes and 5xx rates, with approximate latency", async () => {
    const pops = popHealthFromRollup(await rollupOf(WINDOWS))!;
    const exact = (row: Record<string, unknown>) =>
      [row.requests, row.errors, row.error_rate, row.error_pct, row.bandwidth_bytes, row.cache_hit_rate];
    const rawByPop = byKey(rawPops.data, (r) => String(r.pop));
    expect(pops.data.map((r) => String(r.pop)).toSorted()).toEqual([...rawByPop.keys()].toSorted());
    for (const row of pops.data) {
      const want = rawByPop.get(String(row.pop))!;
      expect(exact(row), String(row.pop)).toEqual(exact(want));
      near(row.p50_rtt_us, Number(want.p50_rtt_us));
      near(row.p95_ttfb_ms, Number(want.p95_ttfb_ms));
    }
    expect(pops.total_pops).toBe(rawPops.total_pops);
  });

  it("answers a health and PoP bundle like the raw bundle, from summaries alone", async () => {
    const source = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(WINDOWS)]);
    const served = await networkFromRollup("/api/network/bundle", {
      start_time: T0, end_time: T1, bucket_seconds: 900, top_n: 30, sections: [...SECTIONS, "pop_health"],
    }, source) as Record<string, unknown>;
    expect(source.log.files.every((key) => WINDOWS.some((f) => f.key === key))).toBe(true);
    const health = served.network_health as typeof raw;
    const rawHealth = rawBundle.network_health as typeof raw;
    expect(Object.keys(served).toSorted()).toEqual(Object.keys(rawBundle).toSorted());
    expect([served.available, served.quality, served.transport, served.network_quality])
      .toEqual([rawBundle.available, rawBundle.quality, rawBundle.transport, rawBundle.network_quality]);
    expect(served.missing_tcp_fields).toEqual(health.missing_tcp_fields);
    expect(rawBundle.missing_tcp_fields).toEqual(expect.arrayContaining(served.missing_tcp_fields as string[]));
    expect(served.health).toBe(served.network_health);
    expect([health.summary.total_requests, health.summary.avg_rtt_ms, health.summary.avg_ploss_pct])
      .toEqual([rawHealth.summary.total_requests, rawHealth.summary.avg_rtt_ms, rawHealth.summary.avg_ploss_pct]);
    near(health.summary.median_rtt_ms, rawHealth.summary.median_rtt_ms);
    expect(health.by_asn.map((r) => [r.asn, r.reqs, r.error_pct]).toSorted())
      .toEqual(rawHealth.by_asn.map((r) => [r.asn, r.reqs, r.error_pct]).toSorted());
    const pops = served.pop_health as typeof rawPops.data;
    const rawBundlePops = rawBundle.pop_health as typeof rawPops.data;
    expect(pops.map((r) => [r.pop, r.requests, r.errors, r.bandwidth_bytes]).toSorted())
      .toEqual(rawBundlePops.map((r) => [r.pop, r.requests, r.errors, r.bandwidth_bytes]).toSorted());
  });

  it("answers the map alone from a map-only raw pass exactly as the full pass does", async () => {
    const only = await queryNetworkHealth({ engine: lease.readContext(), start_time: T0, end_time: T1, bucket_seconds: 900, sections: MAP });
    expect(only.buckets).toEqual(rawMap.buckets);
    expect(only.cities.toSorted((a, b) => a.name.localeCompare(b.name)))
      .toEqual(rawMap.cities.toSorted((a, b) => a.name.localeCompare(b.name)));
    expect(mapCells(only as unknown as MapAnswer)).toEqual(mapCells(rawMap as unknown as MapAnswer));
    expect([only.heatmap, only.by_asn, only.summary.total_requests]).toEqual([[], [], 0]);
    expect(only.has_data).toBe(true);
  });

  it("matches the raw city map's counts, loss and 5xx shares, with approximate RTT and coordinates", async () => {
    for (const files of [WINDOWS, HOURS]) {
      const map = mapFromRollup(await rollupOf(files), { bucket_seconds: 900 })!;
      expect(map.buckets).toEqual(rawMap.buckets);
      const got = mapCells(map);
      const want = mapCells(rawMap as unknown as MapAnswer);
      expect(want.size).toBeGreaterThan(20);
      expect([...got.keys()].toSorted()).toEqual([...want.keys()].toSorted());
      for (const [key, row] of want) {
        const cell = got.get(key)!;
        const exact = (c: Record<string, unknown>) =>
          [c.reqs, c.error_pct, c.avg_ploss == null ? null : Number(Number(c.avg_ploss).toFixed(12)), c.country, c.metro_code];
        expect(exact(cell), key).toEqual(exact(row));
        if (row.rtt_med_us == null) expect(cell.rtt_med_us, key).toBeNull();
        else if (Number(row.reqs) >= 20) near(cell.rtt_med_us, Number(row.rtt_med_us), 0.15);
        else expect(cell.rtt_med_us, key).toEqual(expect.any(Number));
      }
      for (const city of rawMap.cities) {
        const mine = map.cities.find((c) => c.name === city.name)!;
        expect(mine.lat).toBeCloseTo(city.lat!, 9);
        expect(mine.lon).toBeCloseTo(city.lon!, 9);
      }
      for (const bucket of map.map_buckets) {
        const reqs = bucket.cities.map((c) => c.reqs as number);
        expect(reqs).toEqual(reqs.toSorted((x, y) => y - x));
      }
    }
  });

  it("matches the raw quality tables and summary, with an approximate scatter", async () => {
    const pick = (q: Record<string, unknown>) => {
      const rows = (name: string, key: string) =>
        (q[name] as Record<string, unknown>[]).map((row) => JSON.stringify(row, Object.keys(row).toSorted())).toSorted()
          .map((row) => JSON.parse(row)).toSorted((a, b) => String(a[key]).localeCompare(String(b[key])));
      return {
        available: q.available,
        summary: q.summary,
        by_country: rows("by_country", "value"),
        by_asn: rows("by_asn", "value"),
        by_pop: rows("by_pop", "value"),
        by_region: rows("by_region", "value"),
        countries: (q.countries as string[]).toSorted(),
        protocol_distribution: q.protocol_distribution,
        region_country: q.region_country,
      };
    };
    expect((rawQuality.by_region as unknown[]).length).toBeGreaterThan(1);
    expect(rawQuality.summary.avg_throughput_mbps).toBeGreaterThan(0);
    expect(rawAsns().some((row) => row.avg_ploss_pct > 0 && row.avg_rttvar_ms > 0)).toBe(true);
    for (const [files, step] of [[WINDOWS, 300_000], [HOURS, 300_000], [fixtureFiles("day"), HOUR]] as const) {
      const got = qualityFromRollup(await rollupOf([...files], step), { region_country: "US" }) as Record<string, unknown>;
      expect(isNetworkPartial(got)).toBe(false);
      expect(pick(got)).toEqual(pick(rawQuality as Record<string, unknown>));
      expect(rawQuality.missing_tcp_fields).toEqual(expect.arrayContaining(got.missing_tcp_fields as string[]));
      const scatter = got.scatter as { rtt_ms: number; ttfb_ms: number; cache: string }[];
      expect(scatter.length).toBeGreaterThan(100);
      expect(scatter.every((p) => p.rtt_ms > 0 && p.ttfb_ms >= 0 && typeof p.cache === "string")).toBe(true);
      expect((got.rollup as { approximate: string[] }).approximate).toEqual(["scatter"]);
    }
  });

  it("fills a summary answer that predates the quality rows from a raw read of only the missing parts", async () => {
    const full = qualityFromRollup(await rollupOf(WINDOWS), { region_country: "US" });
    for (const [rows, parts] of [
      [["quality/overall"], ["throughput"]],
      [["quality/region"], ["region"]],
      [["quality/asn"], ["asn_client"]],
      [["quality/overall", "quality/region", "quality/asn"], ["throughput", "region", "asn_client"]],
    ] as const) {
      const partial = qualityFromRollup(withoutRows(await rollupOf(WINDOWS), ...rows), { region_country: "US" });
      if (!isNetworkPartial(partial)) throw new Error(`not partial: ${rows}`);
      expect(partial.residual).toEqual({
        quality_parts: parts,
        ...parts.includes("asn_client" as never) ? { quality_asns: expect.any(Array) } : {},
        start_time: new Date(T0).toISOString(),
        end_time: new Date(T1).toISOString(),
      });
      const raw = await handleNetworkRequest("/api/network-quality", {
        engine: lease.readContext(), region_country: "US", ...partial.residual,
      });
      expect(Object.keys(raw)).toEqual(["quality_parts"]);
      expect(mergeNetworkPartial(partial, raw as never)).toEqual(full);
    }
    expect(Object.keys(rawParts.quality_parts as object).toSorted()).toEqual(["asn_client", "region", "throughput"]);
  });

  it("matches the raw transport counts, bytes, loss, delivery rate and protocol shares, with approximate RTT", async () => {
    expect(rawTransport.has_transport_data).toBe(true);
    expect((rawTransport.protocol_distribution as unknown[]).length).toBeGreaterThan(2);
    for (const [list, step] of [[WINDOWS, 300_000], [HOURS, 300_000], [fixtureFiles("day"), HOUR]] as const) {
      const got = transportFromRollup(await rollupOf([...list], step))! as Record<string, unknown>;
      const exact = ["total_requests", "has_transport_data", "missing_fields"];
      expect(Object.fromEntries(exact.map((k) => [k, got[k]]))).toEqual(Object.fromEntries(exact.map((k) => [k, rawTransport[k]])));
      expect(got.bandwidth_bytes).toBe(Number(String(rawTransport.bandwidth_bytes).replaceAll('"', "")));
      const shares = got.protocol_distribution as { protocol: string; requests: number }[];
      const byProtocol = (rows: unknown) => (rows as { protocol: string }[]).toSorted((x, y) => x.protocol.localeCompare(y.protocol));
      expect(byProtocol(shares)).toEqual(byProtocol(rawTransport.protocol_distribution));
      expect(shares.map((r) => r.requests)).toEqual(shares.map((r) => r.requests).toSorted((x, y) => y - x));
      expect(got.packet_loss_pct).toBeCloseTo(rawTransport.packet_loss_pct as number, 9);
      expect(got.delivery_rate_mbps).toBeCloseTo(rawTransport.delivery_rate_mbps as number, 9);
      for (const q of ["p50", "p90", "p95", "p99"]) near(got[`tcp_rtt_${q}_ms`], rawTransport[`tcp_rtt_${q}_ms`] as number);
      expect([got._approx, typeof got._approx_note]).toEqual([true, "string"]);
      const keys = (o: Record<string, unknown>) => Object.keys(o).filter((k) => !k.startsWith("_") && k !== "rollup").toSorted();
      expect(keys(got)).toEqual(keys(rawTransport));
    }
  });
});

describe("transportFromRollup", () => {
  it("returns null when a summary predates the transport rows, so raw answers", async () => {
    const result = await rollupOf(WINDOWS);
    for (const row of ["transport/overall", "transport/proto"]) {
      const present = new Set(result.rollup.present);
      present.delete(row);
      expect(transportFromRollup({ ...result, rollup: { ...result.rollup, present } }), row).toBeNull();
    }
  });

  it("labels RTT approximate and protocol counts lower bounds when protocols were cut to a top K", async () => {
    const result = await rollupOf(WINDOWS);
    const cut: Rollup = { ...result.rollup, truncated: new Set(["transport/proto"]) };
    expect(transportFromRollup(result)!.rollup.lower_bound).toEqual([]);
    expect(transportFromRollup({ ...result, rollup: cut })!.rollup).toMatchObject({
      approximate: ["tcp_rtt_p50_ms", "tcp_rtt_p90_ms", "tcp_rtt_p95_ms", "tcp_rtt_p99_ms"],
      lower_bound: ["protocol_distribution"],
    });
  });

  it("answers an empty span like the raw scan of no rows", () => {
    const empty: Rollup = {
      dims: new Map(), series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set(),
      present: new Set(["transport/overall", "transport/proto"]),
    };
    expect(transportFromRollup({ rollup: empty, dataFromMs: T0, dataThroughMs: T1 })).toMatchObject({
      total_requests: 0, bandwidth_bytes: null, tcp_rtt_p50_ms: null, packet_loss_pct: null, delivery_rate_mbps: null,
      has_transport_data: false, missing_fields: ["tcp_rtt"], protocol_distribution: [],
    });
  });
});

describe("networkHealthFromRollup", () => {
  it("omits quality bars without RTT samples but includes measured zero", async () => {
    const result = await rollupOf(WINDOWS);
    for (const field of ["country", "asn"]) {
      const rows = result.rollup.dims.get(field)!;
      for (const agg of rows.values()) {
        agg.rttCount = 0;
        agg.rttSum = 0;
      }
      const observed = [...rows].find(([key]) => key !== "0")!;
      observed[1].rttCount = 1;
    }
    expect(qualityFromRollup(result, {})).toMatchObject({
      by_country: [{ rtt_ms: 0 }], by_asn: [{ rtt_ms: 0 }],
    });
  });

  it("labels histogram percentiles and scores approximate and reports the data span", async () => {
    const health = networkHealthFromRollup(
      { ...(await rollupOf(WINDOWS)), dataThroughMs: T0 + HOUR + 45 * 60_000 },
      { bucket_seconds: 900 },
    )!;
    expect(health.rollup).toEqual({
      data_from: new Date(T0).toISOString(),
      data_through: new Date(T0 + HOUR + 45 * 60_000).toISOString(),
      approximate: expect.arrayContaining(["median_rtt_ms", "p95_rtt_ms", "health_score", "global_health_score"]),
      lower_bound: [],
    });
    expect(health.rollup.approximate).not.toContain("avg_rtt_ms");
  });

  it("marks the counts of top-K-truncated ASN and metro tables as lower bounds", async () => {
    const result = await rollupOf(WINDOWS);
    const truncated: Rollup = { ...result.rollup, truncated: new Set(["dims/asn", "series5/city", "series5/metro_city", "series5/asn"]) };
    const health = networkHealthFromRollup({ ...result, rollup: truncated }, { bucket_seconds: 900 })!;
    expect(health.rollup.lower_bound.toSorted()).toEqual(["by_asn", "cities", "heatmap", "leaderboard", "map_buckets", "metro_leaderboard"]);
  });

  it("returns null when the heatmap bucket is not a whole number of rollup steps", async () => {
    expect(networkHealthFromRollup(await rollupOf(WINDOWS), { bucket_seconds: 60 })).toBeNull();
    const day = await rollupOf(fixtureFiles("day"), HOUR);
    expect(networkHealthFromRollup(day, { bucket_seconds: 900 })).toBeNull();
    const hourly = networkHealthFromRollup(day, { bucket_seconds: 3600 })!;
    expect(hourly.buckets).toEqual([new Date(T0).toISOString(), new Date(T0 + HOUR).toISOString()]);
  });

  it("answers an empty rollup with the empty response, still carrying its span", () => {
    const empty: Rollup = { dims: new Map(), series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set() };
    const health = networkHealthFromRollup({ rollup: empty, dataFromMs: T0, dataThroughMs: T1 }, {})!;
    expect(health.has_data).toBe(false);
    expect(health.summary.total_requests).toBe(0);
    expect(health.rollup.data_through).toBe(new Date(T1).toISOString());
  });
});

describe("popHealthFromRollup", () => {
  it("leaves the PoP table to raw when an older producer wrote any PoP row", async () => {
    const pure = await rollupOf(WINDOWS);
    markCacheClassified(pure.rollup);
    const [, first] = [...pure.rollup.dims.get("pop")!][0];
    first.cacheV2Requests -= 1;
    expect(popHealthFromRollup(pure)).toBeNull();
  });

  it("serves an exact hit ratio from classified PoP rows, with only latency approximate", async () => {
    const pure = await rollupOf(WINDOWS);
    markCacheClassified(pure.rollup);
    const [pop, agg] = [...pure.rollup.dims.get("pop")!][0];
    agg.cacheHits = 3;
    agg.missRequests = 1;
    const pops = popHealthFromRollup(pure)!;
    expect(pops.rollup.approximate).toEqual(expect.arrayContaining(["p50_rtt_us", "p95_ttfb_ms"]));
    expect(pops.rollup.approximate).not.toContain("cache_hit_rate");
    expect(pops.rollup.lower_bound).toEqual([]);
    expect(pops.data.find((row) => row.pop === pop)).toMatchObject({ cache_hit_rate: 75, cache_hits: 3, cache_cacheable: 4 });
  });
});

describe("canServeHealthFromRollup", () => {
  it("accepts the rollup-served sections and the all-ASN map, never shielding or one ASN's map", () => {
    expect(canServeHealthFromRollup(SECTIONS)).toBe(true);
    expect(canServeHealthFromRollup(["summary"])).toBe(true);
    expect(canServeHealthFromRollup([...SECTIONS, "cities"])).toBe(true);
    expect(canServeHealthFromRollup(MAP, "all")).toBe(true);
    expect(canServeHealthFromRollup(MAP, "13335")).toBe(false);
    expect(canServeHealthFromRollup(["shielding_analysis"])).toBe(true);
    expect(canServeHealthFromRollup(["shielding_analysis"], "13335")).toBe(false);
    expect(canServeHealthFromRollup([...MAP, "shielding_analysis"])).toBe(true);
    expect(canServeHealthFromRollup(undefined)).toBe(false);
    expect(canServeHealthFromRollup([])).toBe(false);
  });
});

describe("networkFromRollup", () => {
  const source = (summaries: ManifestFile[] = WINDOWS, buffers = BUFFERS) =>
    fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(summaries)]);
  const health = { start_time: new Date(T0).toISOString(), end_time: new Date(T1).toISOString(), sections: SECTIONS };

  const shielding = { ...health, sections: ["shielding_analysis"], active_log_field_ids: ["edge", "rid", "prid", "pop", "ottfb"] };
  const routes = (win: ManifestFile, proof: boolean | null = false, cut = false, shields = 3) => {
    const h = new Histogram();
    h.add(30_000, 3);
    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["dim_totals", "series5", "dim_totals", "dim_totals", "shield_routes"], type: "STRING" },
        { name: "bucket", data: [null, new Date(win.start), null, null, null], type: "TIMESTAMP" },
        { name: "field", data: ["origin", "origin", "route", "!complete_v2", "route"], type: "STRING" },
        { name: "value", data: ["series5", "false", "shield_routes", "shield_routes", JSON.stringify(["EWR", "IAD"])], type: "STRING" },
        { name: "requests", data: [shields, shields, 3, 3, 3].map(BigInt), type: "INT64" },
        { name: "truncated", data: [false, null, cut, proof, null], type: "BOOLEAN" },
        { name: "overhead_hist", data: [null, null, null, null, h.toBytes()], type: "BYTE_ARRAY" },
      ],
    });
  };

  it.each(["uncertified", "missing"])("replans a Shielding day that is %s from certified hours", async (reason) => {
    const day = fixtureFiles("day")[0];
    const s = source([day, ...HOURS, ...WINDOWS], {
      [day.key]: routes(day, null),
      ...Object.fromEntries(HOURS.map(hour => [hour.key, routes(hour)])),
    });
    const read = s.fetchFile;
    s.fetchFile = async (key, ...args) => {
      if (key === day.key && reason === "missing") throw new MissingCloudFileError(key);
      return read(key, ...args);
    };
    expect(await networkFromRollup("/api/network-health", shielding, s)).toMatchObject({
      shielding_analysis: { rows: [{ requests: 6, p50_ms: 30 }] },
    });
    expect(s.log.files.filter(key => key !== day.key).sort()).toEqual(HOURS.map(hour => hour.key).sort());
  });

  it("fetches only view=raw (not summaries=1) in standaloneShielding when prefetched summaryFirst has loose summaries", async () => {
    const win = WINDOWS[0];
    const s = source([win], { [win.key]: routes(win) });
    const summaryFirstManifest = { raw: fixturePage([]), summaries: fixturePage([win]), summaryFirst: true };
    const served = await networkFromRollup(
      "/api/network-health",
      { ...shielding, end_time: win.end },
      s,
      undefined,
      undefined,
      { rollupManifest: summaryFirstManifest },
    );
    expect(served).toMatchObject({ shielding_analysis: { rows: [{ requests: 3 }] } });
    expect(s.log.json.some((u) => u.startsWith("/api/files"))).toBe(true);
    expect(s.log.json.some((u) => u.includes("summaries=1"))).toBe(false);
  });

  it("does not trust old shielding proofs that predate the stricter join", async () => {
    const win = WINDOWS[0];
    const legacy = await editSummaryRows(routes(win), rows => rows.map(row =>
      row.field === "!complete_v2" ? { ...row, field: "!complete_v1" } : row));
    expect(await networkFromRollup("/api/network-health", { ...shielding, end_time: win.end },
      source([win], { [win.key]: legacy }))).toBeNull();
  });

  it.each([0, 1])("isolates cancellation of Shielding reader %i sharing an in-flight file", async (cancel) => {
    const win = WINDOWS[0];
    const s = source([win], { [win.key]: routes(win) });
    const read = s.fetchFile;
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    s.fetchFile = async (key, signal, ...args) => {
      started.resolve();
      await release.promise;
      signal?.throwIfAborted();
      return read(key, signal, ...args);
    };
    const rollupManifest = { raw: fixturePage([RAW[0]]), summaries: fixturePage([win]) };
    const controllers = [new AbortController(), new AbortController()];
    const requests = controllers.map(controller => networkFromRollup("/api/network-health",
      { ...shielding, end_time: win.end }, s, controller.signal, undefined, { rollupManifest }));
    await started.promise;
    controllers[cancel].abort();
    release.resolve();
    const results = await Promise.allSettled(requests);
    expect(results[cancel]).toMatchObject({ status: "rejected", reason: { name: "AbortError" } });
    expect(results[1 - cancel]).toMatchObject({
      status: "fulfilled", value: { shielding_analysis: { rows: [{ requests: 3 }] } },
    });
    expect(s.log.files).toEqual([win.key]);
  });

  it("serves complete cross-shard shielding counts and histogram percentiles without raw reads", async () => {
    const buffers: Record<string, ArrayBuffer> = {};
    const span = await Promise.all(WINDOWS.slice(0, 2).map(async win => {
      const buf = await withSummaryLayout(await editSummaryRows(routes(win), rows => [
        ...rows, { bundle: "origin", field: "overall", overhead_hist: randomBytes(544 * 1024) },
      ]));
      buffers[win.key] = buf;
      return { ...win, size: buf.byteLength };
    }));
    const s = projectingSource(source(span, buffers), buffers);
    const params = { ...shielding, end_time: span[1].end };
    const answer = await networkFromRollup("/api/network-health", params, s);
    expect(answer).toMatchObject({
      shielding_analysis: {
        has_data: true, total_routes: 1, truncated: false, _approx_note: expect.stringContaining("summary histograms"),
        rows: [{ edge_pop: "EWR", shield_pop: "IAD", requests: 6, p50_ms: 30 }],
      },
    });
    expect(s.log.files).toEqual([]);
    expect(new Set(s.ranges)).toEqual(new Set(span.map(win => win.key)));
    expect(await networkFromRollup("/api/network-health", { ...params, active_log_field_ids: shielding.active_log_field_ids.slice(0, 4) }, s))
      .toMatchObject({ shielding_analysis: { has_data: false, requires_fields: ["ttfb"], rows: [] } });
    expect(await networkFromRollup("/api/network-health", {
      ...params, custom_filters: { tier: { mode: "include", values: ["paid"] } },
    }, s)).toBeNull();
  });

  it("retains disjoint raw edges and the unproven tail without reading them in the rollup worker", async () => {
    const span = WINDOWS.slice(0, 5);
    const buffers = { ...BUFFERS, ...Object.fromEntries(span.map((win, i) => [win.key, routes(win, i === 3 ? null : false)])) };
    const s = source(span, buffers);
    const from = T0 + 15_000;
    const to = Date.parse(span[4].end) - 15_000;
    const answer = await networkFromRollup("/api/network-health", { ...shielding, start_time: from, end_time: to }, s);
    expect(structuredClone(answer)).toMatchObject({
      shielding_partial: true,
      intervals: [{ startMs: from, endMs: Date.parse(span[0].end) }, { startMs: Date.parse(span[3].start), endMs: to }],
      routes: [[JSON.stringify(["EWR", "IAD"]), 6, expect.any(Uint8Array)]],
    });
    expect(s.log.files.sort()).toEqual(span.slice(1, 4).map(win => win.key).sort());
    const missing = await networkFromRollup("/api/network-health", {
      ...shielding, start_time: from, end_time: to, active_log_field_ids: ["edge", "rid", "pop", "ttfb"],
    }, s);
    expect(missing).toMatchObject({ shielding_analysis: { has_data: false, requires_fields: ["prid"] } });
  });

  it("reads only the uncovered interval when compaction retires a listed summary", async () => {
    const span = WINDOWS.slice(0, 3);
    const s = source(span, Object.fromEntries(span.map(win => [win.key, routes(win)])));
    const read = s.fetchFile;
    s.fetchFile = async (key, ...args) => {
      if (key === span[1].key) throw new MissingCloudFileError(key);
      return read(key, ...args);
    };
    expect(await networkFromRollup("/api/network-health", { ...shielding, end_time: span[2].end }, s)).toMatchObject({
      shielding_partial: true,
      intervals: [{ startMs: Date.parse(span[1].start), endMs: Date.parse(span[1].end) }],
      routes: [[JSON.stringify(["EWR", "IAD"]), 6, expect.any(Uint8Array)]],
    });
  });

  it("keeps non-overlapping certified windows when another shard overlaps an unproven window", async () => {
    const span = WINDOWS.slice(0, 3);
    const late = { ...RAW[1], key: RAW[1].key.replace("p1s0", "p2s1") };
    const s = fixtureSource([fixturePage([...RAW.slice(0, 3), late])],
      Object.fromEntries(span.map(win => [win.key, routes(win)])), undefined, [fixturePage(span)]);
    expect(await networkFromRollup("/api/network-health", { ...shielding, end_time: span[2].end }, s)).toMatchObject({
      shielding_partial: true,
      intervals: [{ startMs: Date.parse(span[1].start), endMs: Date.parse(span[1].end) }],
      routes: [[JSON.stringify(["EWR", "IAD"]), 6, expect.any(Uint8Array)]],
    });
  });

  it.each([
    [null, false, 3], [true, false, 3], [false, true, 3], [false, false, 4],
  ] as const)("rejects incomplete route evidence (proof truncated=%s, routes cut=%s, shields=%s)", async (proof, cut, shields) => {
    const win = WINDOWS[0];
    const s = source([win], { [win.key]: routes(win, proof, cut, shields) });
    expect(await networkFromRollup("/api/network-health", { ...shielding, end_time: win.end }, s)).toBeNull();
  });

  it("answers unfiltered health and PoP bundle reads from summaries without reading raw files", async () => {
    const s = source();
    const served = await networkFromRollup("/api/network-health", health, s) as { summary: { total_requests: number } };
    const direct = networkHealthFromRollup(await rollupOf(WINDOWS), {})!;
    expect(served.summary.total_requests).toBe(direct.summary.total_requests);
    const pops = await networkFromRollup("/api/network/bundle", { start_time: T0, end_time: T1, sections: ["pop_health"] }, s);
    expect(pops).toMatchObject({ pop_health: popHealthFromRollup(await rollupOf(WINDOWS))!.data });
    expect(await networkFromRollup("/api/network/pop-health", { start_time: T0, end_time: T1 }, s)).toBeNull();
    expect(s.log.files.every((key) => WINDOWS.some((f) => f.key === key))).toBe(true);
  });

  it("answers the transport card from summaries without reading raw files", async () => {
    const s = source();
    const served = await networkFromRollup("/api/network/bundle", { ...health, sections: ["transport"] }, s) as Record<string, unknown>;
    expect(served.transport).toEqual(transportFromRollup(await rollupOf(WINDOWS)));
    expect([served.network_health, served.pop_health, served.quality]).toEqual([null, null, null]);
    expect(s.log.files.length).toBeGreaterThan(0);
    expect(s.log.files.every((key) => WINDOWS.some((f) => f.key === key))).toBe(true);
    const both = await networkFromRollup("/api/network/bundle", { ...health, sections: ["summary", "transport"] }, source()) as unknown as
      Record<string, { total_requests?: number; summary?: { total_requests: number } }>;
    expect(both.transport.total_requests).toBe(both.network_health.summary!.total_requests);
  });

  it("answers the all-ASN map and quality from summaries without reading raw files", async () => {
    const s = source();
    const map = await networkFromRollup("/api/network-health", { ...health, sections: MAP, map_asn: "all", bucket_seconds: 3600 }, s) as
      Record<string, unknown>;
    expect(map).toMatchObject(mapFromRollup(await rollupOf(WINDOWS), { bucket_seconds: 3600 })!);
    expect([map.heatmap, map.by_asn]).toEqual([[], []]);
    const both = await networkFromRollup("/api/network-health", { ...health, sections: [...SECTIONS, "cities", "map_buckets"] }, s) as
      Record<string, unknown>;
    expect(both.cities).toEqual(mapFromRollup(await rollupOf(WINDOWS), {})!.cities);
    expect((both.summary as { total_requests: number }).total_requests).toBeGreaterThan(0);
    const quality = await networkFromRollup("/api/network-quality", { ...health, region_country: "US" }, s);
    expect(quality).toEqual(qualityFromRollup(await rollupOf(WINDOWS), { region_country: "US" }));
    expect(s.log.files.every((key) => WINDOWS.some((f) => f.key === key))).toBe(true);
  });

  it("leaves the map to raw when summaries predate its rows, and names only the missing quality parts", async () => {
    const result = await rollupOf(WINDOWS);
    expect(mapFromRollup(withoutRows(result, "series5/city"), {})).toBeNull();
    expect(mapFromRollup(result, { bucket_seconds: 60 })).toBeNull();
    expect(qualityFromRollup(withoutRows(result, "quality/region"), {})).toMatchObject({
      network_partial: true, residual: { quality_parts: ["region"] },
    });
    expect(networkRollupEligible("/api/network-quality", { network_residual: true })).toBe(false);
  });

  it.each([true, false])("merges only coded metro requests while retaining uncoded map cities (tail has metro: %s)", async (withMetro) => {
    const [win] = WINDOWS;
    const tail = RAW[1];
    const t = new Date(win.start);
    const denver = JSON.stringify(["US", "Denver"]);
    const summary = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["dim_totals", "dim_totals", "dim_totals", "series5", "series5", "series5"] },
        { name: "bucket", type: "TIMESTAMP", data: Array(6).fill(t) },
        { name: "field", type: "STRING", data: ["overall", "city", "metro_city", "overall", "city", "metro_city"] },
        { name: "value", type: "STRING", data: ["series5", "series5", "series5", "", denver, denver] },
        { name: "requests", type: "INT64", data: [2, 2, 1, 2, 2, 1].map(BigInt) },
        { name: "label", type: "STRING", data: [null, null, null, null, "751", "751"] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, null, null, null] },
      ],
    });
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array(5).fill(new Date(tail.start)) },
        { name: "country", type: "STRING", data: ["US", "US", "US", null, null] },
        { name: "city", type: "STRING", data: ["Denver", "Denver", "Denver", "Boulder", "Boulder"] },
        { name: "status", type: "INT32", data: [503, 200, 200, 200, 200] },
        { name: "tcp_rtt", type: "INT32", data: [12000, 45000, 55000, 10000, 20000] },
        ...(withMetro ? [{ name: "metro", type: "DOUBLE" as const, data: [751, null, 0, -1, 2.5] }] : []),
      ],
    });
    const s = source([win], { [win.key]: summary, [tail.key]: raw });
    const answer = await networkFromRollup("/api/network-health", {
      ...health, end_time: tail.end, bucket_seconds: 3600, sections: [...SECTIONS, "cities", "map_buckets"],
    }, s);
    expect(answer).toMatchObject({
      summary: { total_requests: 7 },
      metro_leaderboard: [{
        raw_city: "Denver", total_reqs: withMetro ? 2 : 1, error_pct: withMetro ? 50 : 0,
        rtt_med_us: withMetro ? 12000 : null,
      }],
      cities: [{ name: "Denver" }, { name: "Boulder" }],
      map_buckets: [{ cities: [{ reqs: 5, metro_code: 751 }, { reqs: 2, country: null, metro_code: null }] }],
    });
    expect(s.log.files.toSorted()).toEqual([win.key, tail.key].toSorted());
  });

  it("rolls up unsummarized tail raw files via NETWORK_RESIDUAL to match full summaries", async () => {
    const served = await networkFromRollup("/api/network-health", health, source(WINDOWS.slice(0, 6))) as {
      summary: { total_requests: number }; rollup: { data_through: string };
    };
    const full = networkHealthFromRollup(await rollupOf(WINDOWS), {})!;
    expect(served.summary.total_requests).toBe(full.summary.total_requests);
    expect(served.summary).toHaveProperty("avg_rtt_ms", full.summary.avg_rtt_ms);
    expect(served.rollup.data_through).toBe(WINDOWS[7].end);
  });

  it("leaves filtered reads, raw-only sections and non-v3 windows to the raw scan", async () => {
    for (const params of [
      { ...health, filter_pop: "IAD" },
      { ...health, filter_country: "US" },
      { ...health, filter_asn: 64512 },
      { ...health, filters: { proto: { values: ["2"], mode: "include" as const } } },
      { ...health, sections: MAP, map_asn: "13335" },
      { ...health, sections: undefined },
      { ...health, end_time: "not a time" },
    ]) {
      const s = source();
      expect(await networkFromRollup("/api/network-health", params, s), JSON.stringify(params)).toBeNull();
      expect(s.log.json).toEqual([]);
      expect(s.log.files).toEqual([]);
    }
    for (const params of [
      { ...health, filter_pop: "IAD" },
      { ...health, network_residual: true },
      { ...health, quality_parts: ["throughput" as const] },
    ]) {
      expect(await networkFromRollup("/api/network-quality", params, source()), JSON.stringify(params)).toBeNull();
    }
    for (const sections of [[], undefined]) {
      const s = source();
      expect(await networkFromRollup("/api/network/bundle", { ...health, sections }, s), String(sections)).toBeNull();
      expect(s.log.json).toEqual([]);
    }
    expect(await networkFromRollup("/api/network/bundle", { ...health, sections: ["pop_health"], filter_pop: "IAD" }, source()))
      .toBeNull();
    const stale = { ...BUFFERS, [WINDOWS[3].key]: BUFFERS[RAW[3].key] };
    expect(await networkFromRollup("/api/network-health", health, source(WINDOWS, stale))).toBeNull();
  });

  it("serves unified unfiltered /api/network/bundle (map + quality + health + pop_health + transport) and omits missing legacy parts gracefully", async () => {
    const unifiedSections = [
      "summary", "leaderboard", "metro_leaderboard", "heatmap", "buckets",
      "cities", "map_buckets", "pop_health", "quality", "transport",
    ];
    expect(networkRollupEligible("/api/network/bundle", { sections: unifiedSections })).toBe(true);
    const s = source();
    const served = await networkFromRollup(
      "/api/network/bundle",
      { ...health, sections: unifiedSections },
      s,
    ) as {
      health: { summary: { total_requests: number }; cities?: unknown[]; map_buckets?: unknown[] };
      pop_health: unknown[];
      quality: { summary: { total_requests: number } } | null;
      transport: { total_requests: number };
    };
    expect(served.health.summary.total_requests).toBeGreaterThan(0);
    expect(served.health.cities?.length).toBeGreaterThan(0);
    expect(served.health.map_buckets?.length).toBeGreaterThan(0);
    expect(served.pop_health.length).toBeGreaterThan(0);
    expect(served.quality?.summary.total_requests).toBe(served.health.summary.total_requests);
    expect(served.transport.total_requests).toBe(served.health.summary.total_requests);

    const legacyMap = await networkFromRollup(
      "/api/network/bundle",
      { ...health, sections: unifiedSections },
      source(WINDOWS, {
        ...BUFFERS,
      }),
    ) as { health: Record<string, unknown>; quality: unknown } | null;
    expect(legacyMap?.health).toBeDefined();

    // When summaries lack series5/city or quality/*, bundle still serves core sections and omits missing map/quality.
    const t = new Date(T0);
    const partialBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["overview", "dim_totals", "series5", "dims"], type: "STRING" },
        { name: "bucket", data: [t, t, t, t], type: "TIMESTAMP" },
        { name: "field", data: ["", "overall", "overall", "country"], type: "STRING" },
        { name: "value", data: ["", "series5", "", "US"], type: "STRING" },
        { name: "requests", data: [BigInt(10), BigInt(10), BigInt(10), BigInt(10)], type: "INT64" },
        { name: "truncated", data: [null, false, null, null], type: "BOOLEAN" },
      ],
    });
    const partialWin = WINDOWS[0];
    const partialBundle = await networkFromRollup(
      "/api/network/bundle",
      { start_time: partialWin.start, end_time: partialWin.end, bucket_seconds: 300, sections: ["summary", "cities", "map_buckets", "quality"] },
      source([partialWin], { [partialWin.key]: partialBuf }),
    ) as { health: { cities?: unknown; map_buckets?: unknown }; quality: unknown };
    expect(partialBundle.health.cities).toBeUndefined();
    expect(partialBundle.health.map_buckets).toBeUndefined();
    expect(partialBundle.quality).toBeNull();
    for (const path of ["/api/network/bundle", "/api/network-health"]) {
      const sections = path === "/api/network/bundle" ? ["summary", "metro_leaderboard", "cities"] : ["metro_leaderboard"];
      expect(await networkFromRollup(
        path,
        { start_time: partialWin.start, end_time: partialWin.end, sections },
        source([partialWin], { [partialWin.key]: partialBuf }),
      )).toBeNull();
    }
  });

  it("short-circuits shielding_analysis when series5/origin shows zero shield requests, and falls back to raw otherwise", async () => {
    const h = new Histogram();
    h.min = 30_000;
    h.max = 30_000;
    h.buckets.set(52, 10);
    const hBytes = h.toBytes()!;
    const t = new Date(T0);
    const summaryBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["overview", "dim_totals", "shield_routes"], type: "STRING" },
        { name: "bucket", data: [t, t, t], type: "TIMESTAMP" },
        { name: "field", data: ["", "route", "route"], type: "STRING" },
        { name: "value", data: ["", "shield_routes", JSON.stringify(["EWR", "IAD"])], type: "STRING" },
        { name: "requests", data: [BigInt(10), BigInt(10), BigInt(10)], type: "INT64" },
        { name: "errors", data: [null, null, BigInt(0)], type: "INT64" },
        { name: "truncated", data: [null, false, null], type: "BOOLEAN" },
        { name: "overhead_hist", data: [null, null, hBytes], type: "BYTE_ARRAY" },
      ],
    });
    const win = WINDOWS[0];
    const s = source([win], { [win.key]: summaryBuf });
    expect(
      await networkFromRollup(
        "/api/network-health",
        { start_time: win.start, end_time: win.end, sections: ["shielding_analysis"] },
        s,
      ),
    ).toBeNull();

    const makeOriginBuf = (shieldReqs: number) => parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["overview", "dim_totals", "series5", ...(shieldReqs > 0 ? ["series5"] : [])], type: "STRING" },
        { name: "bucket", data: [t, t, t, ...(shieldReqs > 0 ? [t] : [])], type: "TIMESTAMP" },
        { name: "field", data: ["", "origin", "origin", ...(shieldReqs > 0 ? ["origin"] : [])], type: "STRING" },
        { name: "value", data: ["", "series5", "true", ...(shieldReqs > 0 ? ["false"] : [])], type: "STRING" },
        { name: "requests", data: [BigInt(10), BigInt(10), BigInt(10), ...(shieldReqs > 0 ? [BigInt(shieldReqs)] : [])], type: "INT64" },
        { name: "truncated", data: [null, false, null, ...(shieldReqs > 0 ? [null] : [])], type: "BOOLEAN" },
      ],
    });
    const zeroShield = await networkFromRollup(
      "/api/network-health",
      { start_time: win.start, end_time: win.end, sections: ["shielding_analysis"] },
      source([win], { [win.key]: makeOriginBuf(0) }),
    ) as { shielding_analysis: { has_data: boolean; rows: unknown[]; total_routes: number } };
    expect(zeroShield.shielding_analysis).toMatchObject({ has_data: false, rows: [], total_routes: 0 });
    expect(
      await networkFromRollup(
        "/api/network-health",
        { start_time: win.start, end_time: win.end, sections: ["shielding_analysis"] },
        source([win], { [win.key]: makeOriginBuf(4) }),
      ),
    ).toBeNull();

    const rollup = await decodeRollup(summaryBuf, 300_000);
    expect(shieldingFromRollup(
      { rollup: rollup!, dataFromMs: Date.parse(win.start), dataThroughMs: Date.parse(win.end) },
      30,
    )).toBeNull();

    const edgeOnlyServed = shieldingFromRollup(
      { rollup: rollup!, dataFromMs: Date.parse(win.start), dataThroughMs: Date.parse(win.end) },
      30,
      { edge_only: true },
    )!;
    expect(edgeOnlyServed).toMatchObject({
      has_data: false,
      edge_only: true,
      rows: [],
      total_routes: 0,
      truncated: false,
    });
  });

  it("narrows quality residual start_time/end_time to only the uncovered sub-range", async () => {
    const makeSummary = (startIso: string, includeQuality: boolean) => {
      const t = new Date(startIso);
      const bundle = ["series5", ...(includeQuality ? ["dim_totals", "dim_totals", "dim_totals"] : [])];
      const bucket = bundle.map(() => t);
      const field = ["overall", ...(includeQuality ? ["overall", "region", "asn"] : [])];
      const value = ["", ...(includeQuality ? ["quality", "quality", "quality"] : [])];
      const requests = bundle.map(() => BigInt(10));
      const truncated = [null, ...(includeQuality ? [false, false, false] : [])];
      return parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", data: bundle, type: "STRING" },
          { name: "bucket", data: bucket, type: "TIMESTAMP" },
          { name: "field", data: field, type: "STRING" },
          { name: "value", data: value, type: "STRING" },
          { name: "requests", data: requests, type: "INT64" },
          { name: "truncated", data: truncated, type: "BOOLEAN" },
        ],
      });
    };

    const span = WINDOWS.slice(0, 3);
    const partialBuffers = {
      [span[0].key]: makeSummary(span[0].start, true),
      [span[1].key]: makeSummary(span[1].start, false),
      [span[2].key]: makeSummary(span[2].start, true),
    };
    const partial = await networkFromRollup(
      "/api/network-quality",
      { start_time: span[0].start, end_time: span[2].end, region_country: "US" },
      source(span, partialBuffers),
    );
    if (!isNetworkPartial(partial)) throw new Error("expected NetworkPartial");
    expect(partial.residual.quality_parts).toEqual(["throughput", "region", "asn_client"]);
    expect(partial.residual.start_time).toBe(span[1].start);
    expect(partial.residual.end_time).toBe(span[1].end);

    const noneBuffers = {
      [span[0].key]: makeSummary(span[0].start, false),
      [span[1].key]: makeSummary(span[1].start, false),
      [span[2].key]: makeSummary(span[2].start, false),
    };
    const fullFallback = await networkFromRollup(
      "/api/network-quality",
      { start_time: span[0].start, end_time: span[2].end, region_country: "US" },
      source(span, noneBuffers),
    );
    if (!isNetworkPartial(fullFallback)) throw new Error("expected NetworkPartial");
    expect(fullFallback.residual.start_time).toBe(span[0].start);
    expect(fullFallback.residual.end_time).toBe(span[2].end);
  });

  it("emits metro_code on mapFromRollup cities from series5/city label and preserves it when re-bucketing", async () => {
    const t0 = new Date(T0);
    const t1 = new Date(T0 + 300_000);
    const summaryBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["dim_totals", "dim_totals", "series5", "series5", "series5", "series5", "series5", "series5"], type: "STRING" },
        { name: "bucket", data: [t0, t0, t0, t1, t0, t1, t0, t0], type: "TIMESTAMP" },
        { name: "field", data: ["overall", "city", "overall", "overall", "city", "city", "city", "city"], type: "STRING" },
        {
          name: "value",
          data: [
            "series5",
            "series5",
            "",
            "",
            JSON.stringify(["US", "New York"]),
            JSON.stringify(["US", "New York"]),
            JSON.stringify(["GB", "London"]),
            JSON.stringify(["US", "BadMetro"]),
          ],
          type: "STRING",
        },
        { name: "requests", data: [10, 10, 6, 4, 3, 4, 2, 1].map((n) => BigInt(n)), type: "INT64" },
        { name: "status_5xx", data: [null, null, ...[0, 0, 0, 0, 0, 0].map((n) => BigInt(n))], type: "INT64" },
        { name: "lat_sum", data: [null, null, null, null, 122.13, 162.84, 103.02, 39.04], type: "DOUBLE" },
        { name: "lon_sum", data: [null, null, null, null, -222.03, -296.04, -0.26, -77.49], type: "DOUBLE" },
        { name: "geo_count", data: [null, null, null, null, ...[3, 4, 2, 1].map((n) => BigInt(n))], type: "INT64" },
        { name: "label", data: [null, null, null, null, null, "501", null, "0"], type: "STRING" },
        { name: "truncated", data: [false, false, null, null, null, null, null, null], type: "BOOLEAN" },
      ],
    });
    const win = WINDOWS[0];
    const served = await networkFromRollup(
      "/api/network-health",
      { start_time: win.start, end_time: win.end, bucket_seconds: 900, sections: ["buckets", "cities", "map_buckets"] },
      source([win], { [win.key]: summaryBuf }),
    ) as MapAnswer;
    const byCity = new Map(
      served.map_buckets[0].cities.map((c) => [served.cities[c.city_idx as number].name, c.metro_code]),
    );
    expect(byCity.get("New York")).toBe(501);
    expect(byCity.get("London")).toBeNull();
    expect(byCity.get("BadMetro")).toBeNull();
    const params = { start_time: win.start, end_time: win.end, bucket_seconds: 900, sections: SECTIONS, active_log_field_ids: [] };
    expect(await networkFromRollup("/api/network-health", params, source([win], { [win.key]: summaryBuf }))).toBeNull();
    const certified = await editSummaryRows(summaryBuf, rows => [
      ...rows,
      { ...rows[1], field: "metro_city", requests: BigInt(1) },
      { ...rows[5], field: "metro_city", requests: BigInt(1), status_5xx: BigInt(1) },
    ]);
    const core = await networkFromRollup(
      "/api/network-health",
      params,
      source([win], { [win.key]: certified }),
    );
    expect(core).toMatchObject({
      has_metro: true,
      metro_leaderboard: [{ raw_city: "New York", total_reqs: 1, error_pct: 100, rtt_med_us: null, rtt_med_ms: null }],
      summary: { global_health_score: null, avg_rtt_ms: null, median_rtt_ms: null, p95_rtt_ms: null, worst_asn: null },
    });
  });

  it("keeps historical retransmission coverage unknown while normalizing protocols and leaderboard trends", async () => {
    const rttHist = new Histogram();
    rttHist.min = 20_000;
    rttHist.max = 20_000;
    rttHist.buckets.set(50, 100);
    const rttBytes = rttHist.toBytes()!;
    const t = new Date(T0);
    const summaryBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["dim_totals", "dim_totals", "dim_totals", "dim_totals", "transport", "transport", "transport", "dims", "dims", "series5", "series5"], type: "STRING" },
        { name: "bucket", data: [t, t, t, t, t, t, t, t, t, t, t], type: "TIMESTAMP" },
        { name: "field", data: ["overall", "proto", "country", "asn", "overall", "proto", "proto", "country", "asn", "overall", "asn"], type: "STRING" },
        { name: "value", data: ["transport", "transport", "dims", "dims", "", "1.1", "HTTP/1.1", "US", "64500", "", "64500"], type: "STRING" },
        { name: "requests", data: [BigInt(100), BigInt(100), BigInt(100), BigInt(100), BigInt(100), BigInt(60), BigInt(40), BigInt(100), BigInt(100), BigInt(100), BigInt(100)], type: "INT64" },
        { name: "resp_bytes_sum", data: [null, null, null, null, BigInt(50000), null, null, BigInt(50000), BigInt(50000), BigInt(50000), BigInt(50000)], type: "INT64" },
        { name: "rtt_sum", data: [null, null, null, null, null, null, null, BigInt(2_000_000), BigInt(2_000_000), BigInt(2_000_000), BigInt(2_000_000)], type: "INT64" },
        { name: "rtt_count", data: [null, null, null, null, null, null, null, BigInt(100), BigInt(100), BigInt(100), BigInt(100)], type: "INT64" },
        { name: "retrans_count", data: [null, null, null, null, null, null, null, BigInt(2), BigInt(2), null, null], type: "INT64" },
        { name: "truncated", data: [false, false, false, false, null, false, null, false, false, null, false], type: "BOOLEAN" },
        { name: "rtt_hist", data: [null, null, null, null, rttBytes, null, null, rttBytes, rttBytes, rttBytes, rttBytes], type: "BYTE_ARRAY" },
      ],
    });
    const decoded = await decodeRollup(summaryBuf, 300_000);
    const rollupRes: RollupResult = { rollup: decoded!, dataFromMs: T0, dataThroughMs: T0 + 300_000 };
    const tr = transportFromRollup(rollupRes)! as { retrans_rate_pct?: number; protocol_distribution: { protocol: string; requests: number; share_pct: number }[] };
    expect(tr.retrans_rate_pct).toBeNull();
    expect(tr.protocol_distribution).toEqual([{ protocol: "HTTP/1.1", requests: 100, share_pct: 100 }]);
    const nh = networkHealthFromRollup(rollupRes, { bucket_seconds: 300 })! as { leaderboard: { health_score_1h_ago: unknown; trend?: string }[] };
    expect(nh.leaderboard[0].health_score_1h_ago).toEqual(expect.any(Number));
    expect(nh.leaderboard[0].trend).toBe("stable");
  });

  it("excludes dead shielding columns and shield_routes from NETWORK_RESIDUAL while keeping edge for series5/origin", () => {
    for (const col of ["ottfb", "rid", "prid"]) {
      expect(NETWORK_RESIDUAL.columns).not.toContain(col);
    }
    expect(NETWORK_RESIDUAL.columns).toContain("edge");
    expect(NETWORK_RESIDUAL.keys.has("series5/origin")).toBe(true);
    expect(NETWORK_RESIDUAL.keys.has("shield_routes/route")).toBe(false);
  });

  it("keeps core health and transport on legacy hour_bundle when only pop_health replans via POP_HEALTH_RESIDUAL", async () => {
    expect(POP_HEALTH_RESIDUAL.columns.length).toBeLessThan(20);
    for (const omitted of ["url", "city", "asn", "country"]) {
      expect(POP_HEALTH_RESIDUAL.columns).not.toContain(omitted);
    }
    expect(POP_HEALTH_SUMMARY_SPEC.groups).toEqual(new Set(["dims", "dim_totals"]));
    expect(POP_HEALTH_SUMMARY_SPEC.fields).toEqual(new Map([["dims", new Set(["pop"])]]));

    // Build a 1-hour summary covering [T0, T0 + 1h) whose dims/pop rows have legacy cache_state_v2_requests = 0
    // while series5, dims/country, dims/asn, transport, and quality are valid.
    const rttHist = new Histogram();
    rttHist.min = 10_000;
    rttHist.max = 10_000;
    rttHist.buckets.set(45, 10);
    const rttBytes = rttHist.toBytes()!;
    const ttfbHist = new Histogram();
    ttfbHist.min = 50_000;
    ttfbHist.max = 50_000;
    ttfbHist.buckets.set(55, 10);
    const ttfbBytes = ttfbHist.toBytes()!;
    const t = new Date(T0);
    const legacyHourBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        {
          name: "bundle",
          data: [
            "dim_totals", "dim_totals", "dim_totals", "dim_totals", "dim_totals",
            "dim_totals", "dim_totals", "dim_totals",
            "dims", "dims", "dims",
            "series5", "series5", "series5",
            "transport", "transport",
          ],
          type: "STRING",
        },
        { name: "bucket", data: Array(16).fill(t), type: "TIMESTAMP" },
        {
          name: "field",
          data: [
            "country", "asn", "pop", "overall", "proto",
            "overall", "asn", "city",
            "country", "asn", "pop",
            "overall", "asn", "city",
            "overall", "proto",
          ],
          type: "STRING",
        },
        {
          name: "value",
          data: [
            "dims", "dims", "dims", "transport", "transport",
            "series5", "series5", "series5",
            "US", "64500", "IAD",
            "", "64500", JSON.stringify(["US", "New York"]),
            "", "HTTP/2",
          ],
          type: "STRING",
        },
        { name: "requests", data: Array(16).fill(BigInt(10)), type: "INT64" },
        { name: "status_5xx", data: Array(16).fill(BigInt(0)), type: "INT64" },
        { name: "cache_hits", data: [null, null, null, null, null, null, null, null, BigInt(5), BigInt(5), BigInt(5), null, null, null, null, null], type: "INT64" },
        { name: "miss_requests", data: [null, null, null, null, null, null, null, null, BigInt(5), BigInt(5), BigInt(5), null, null, null, null, null], type: "INT64" },
        {
          name: "cache_state_v2_requests",
          data: [null, null, null, null, null, null, null, null, BigInt(10), BigInt(10), BigInt(0), null, null, null, null, null],
          type: "INT64",
        },
        { name: "resp_bytes_sum", data: Array(16).fill(BigInt(10000)), type: "INT64" },
        { name: "rtt_sum", data: Array(16).fill(BigInt(100_000)), type: "INT64" },
        { name: "rtt_count", data: Array(16).fill(BigInt(10)), type: "INT64" },
        {
          name: "truncated",
          data: [false, false, false, false, false, false, false, false, null, null, null, null, false, false, null, false],
          type: "BOOLEAN",
        },
        {
          name: "rtt_hist",
          data: [null, null, null, null, null, null, null, null, rttBytes, rttBytes, rttBytes, rttBytes, rttBytes, rttBytes, rttBytes, null],
          type: "BYTE_ARRAY",
        },
        { name: "ttfb_hist", data: [null, null, null, null, null, null, null, null, null, null, ttfbBytes, null, null, null, null, null], type: "BYTE_ARRAY" },
      ],
    });
    const hourFile: ManifestFile = {
      ...HOURS[0],
      rows: 10,
      size: legacyHourBuf.byteLength,
    };
    const rawHourFiles = RAW.filter((f) => Date.parse(f.start) >= Date.parse(HOURS[0].start) && Date.parse(f.end) <= Date.parse(HOURS[0].end));
    const s = fixtureSource(
      [fixturePage(rawHourFiles)],
      { ...BUFFERS, [hourFile.key]: legacyHourBuf },
      { json: [], files: [] },
      [fixturePage([hourFile])],
    );
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    let bundle: {
      health: { summary: { total_requests: number } };
      pop_health: Array<{ pop: string; requests: number; cache_hits: number }>;
      transport: { total_requests: number };
    } | null;
    try {
      bundle = await networkFromRollup(
        "/api/network/bundle",
        { start_time: HOURS[0].start, end_time: HOURS[0].end, sections: [...SECTIONS, "pop_health", "transport"] },
        s,
      ) as typeof bundle;
      expect(warnSpy.mock.calls.map((args) => String(args[0]))).toContain(
        "fla: network pop_health replan path=/api/network/bundle reason=cache_unknown",
      );
    } finally {
      warnSpy.mockRestore();
    }
    expect(bundle).not.toBeNull();
    // Core health and transport stayed on the hour_bundle sentinel total (10), not raw rows!
    expect(bundle!.health.summary.total_requests).toBe(10);
    expect(bundle!.transport.total_requests).toBe(10);
    // While pop_health replanned cleanly from the raw files for that hour via POP_HEALTH_RESIDUAL.
    expect(bundle!.pop_health.length).toBeGreaterThan(0);
    expect(bundle!.pop_health.reduce((sum, r) => sum + r.requests, 0)).toBeGreaterThan(10);
    // Reusing NETWORK_SUMMARY_SPEC keeps the decoded summary warm instead of fetching hourFile twice.
    expect(s.log.files.filter((k) => k === hourFile.key)).toHaveLength(1);
  });

  it("uses SHIELDING_PREFLIGHT_SUMMARY_SPEC and SHIELDING_PREFLIGHT_RESIDUAL for standalone shielding preflight", async () => {
    expect(SHIELDING_PREFLIGHT_SUMMARY_SPEC.groups).toEqual(
      new Set(["series5", "dims", "dim_totals", "shield_routes", "ins_source"]),
    );
    expect(SHIELDING_PREFLIGHT_SUMMARY_SPEC.fields).toEqual(new Map([
      ["series5", new Set(["origin"])],
      ["dims", new Set(["country"])],
      ["shield_routes", new Set(["route", "!complete_v2"])],
      ["ins_source", new Set(["!prid:none_v1"])],
    ]));
    expect(SHIELDING_PREFLIGHT_SUMMARY_SPEC.only.get("overhead_hist")).toEqual(new Set(["shield_routes"]));
    expect(SHIELDING_PREFLIGHT_RESIDUAL.columns).toEqual(["timestamp", "edge"]);
    expect(SHIELDING_PREFLIGHT_RESIDUAL.keys).toEqual(new Set(["series5/origin"]));

    const t = new Date(T0);
    const makeOriginBuf = (shieldReqs: number) => parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["overview", "dim_totals", "series5", ...(shieldReqs > 0 ? ["series5"] : [])], type: "STRING" },
        { name: "bucket", data: [t, t, t, ...(shieldReqs > 0 ? [t] : [])], type: "TIMESTAMP" },
        { name: "field", data: ["", "origin", "origin", ...(shieldReqs > 0 ? ["origin"] : [])], type: "STRING" },
        { name: "value", data: ["", "series5", "true", ...(shieldReqs > 0 ? ["false"] : [])], type: "STRING" },
        { name: "requests", data: [BigInt(10), BigInt(10), BigInt(10), ...(shieldReqs > 0 ? [BigInt(shieldReqs)] : [])], type: "INT64" },
        { name: "truncated", data: [null, false, null, ...(shieldReqs > 0 ? [null] : [])], type: "BOOLEAN" },
      ],
    });
    const win = WINDOWS[0];
    const zeroShield = await networkFromRollup(
      "/api/network-health",
      { start_time: win.start, end_time: win.end, sections: ["shielding_analysis"] },
      source([win], { [win.key]: makeOriginBuf(0) }),
    ) as { shielding_analysis: { has_data: boolean; rows: unknown[]; total_routes: number } };
    expect(zeroShield.shielding_analysis).toMatchObject({ has_data: false, rows: [], total_routes: 0 });
    expect(
      await networkFromRollup(
        "/api/network-health",
        { start_time: win.start, end_time: win.end, sections: ["shielding_analysis"] },
        source([win], { [win.key]: makeOriginBuf(3) }),
      ),
    ).toBeNull();

    // ins_source is the intersection of live rows, so !source_coverage:complete_v1 without prid
    // cannot prove zero prid rows when series5/origin reports shield-leg requests.
    const mixedCoverageBuf = await editSummaryRows(makeOriginBuf(3), (rows) => [
      ...rows,
      { bundle: "dim_totals", bucket: t, field: "!source_coverage:complete_v1", value: "ins_source", requests: BigInt(0), truncated: false },
      { bundle: "dim_totals", bucket: t, field: "!capture:bounded_v1", value: "ins_source", requests: BigInt(0), truncated: false },
      { bundle: "dim_totals", bucket: t, field: "edge", value: "ins_source", requests: BigInt(0), truncated: false },
    ]);
    expect(
      await networkFromRollup(
        "/api/network-health",
        { start_time: win.start, end_time: win.end, sections: ["shielding_analysis"] },
        source([win], { [win.key]: mixedCoverageBuf }),
      ),
    ).toBeNull();
  });

  it("treats ins_source/!prid:none_v1 as empty shielding without probing raw files unless routes exist or a merged part lacks it", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const makeOriginBuf = (when: Date, shieldReqs: number, withPridNoneProof: boolean) => parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        {
          name: "bundle",
          data: [
            "overview",
            "dim_totals",
            "series5",
            ...(shieldReqs > 0 ? ["series5"] : []),
            ...(withPridNoneProof ? ["dim_totals"] : []),
          ],
          type: "STRING",
        },
        {
          name: "bucket",
          data: [
            when,
            when,
            when,
            ...(shieldReqs > 0 ? [when] : []),
            ...(withPridNoneProof ? [when] : []),
          ],
          type: "TIMESTAMP",
        },
        {
          name: "field",
          data: [
            "",
            "origin",
            "origin",
            ...(shieldReqs > 0 ? ["origin"] : []),
            ...(withPridNoneProof ? ["!prid:none_v1"] : []),
          ],
          type: "STRING",
        },
        {
          name: "value",
          data: [
            "",
            "series5",
            "true",
            ...(shieldReqs > 0 ? ["false"] : []),
            ...(withPridNoneProof ? ["ins_source"] : []),
          ],
          type: "STRING",
        },
        {
          name: "requests",
          data: [
            BigInt(10),
            BigInt(10),
            BigInt(10),
            ...(shieldReqs > 0 ? [BigInt(shieldReqs)] : []),
            ...(withPridNoneProof ? [BigInt(0)] : []),
          ],
          type: "INT64",
        },
        {
          name: "truncated",
          data: [
            null,
            false,
            null,
            ...(shieldReqs > 0 ? [null] : []),
            ...(withPridNoneProof ? [false] : []),
          ],
          type: "BOOLEAN",
        },
      ],
    });

    const proofBuf0 = makeOriginBuf(new Date(w0.start), 3, true);
    const proofBuf1 = makeOriginBuf(new Date(w1.start), 3, true);
    const noProofZeroShieldBuf1 = makeOriginBuf(new Date(w1.start), 0, false);

    // Proof present with SHIELDING_PREFLIGHT_SUMMARY_SPEC and default spec returns empty with no raw reads.
    for (const [label, spec] of [
      ["default", undefined],
      ["preflight", SHIELDING_PREFLIGHT_SUMMARY_SPEC],
    ] as const) {
      const fetchRange = vi.fn();
      const s = {
        ...source([w0], { [w0.key]: proofBuf0 }),
        cacheScope: `prid-none-empty-${label}`,
        fetchRange,
      };
      const answer = await networkFromRollup(
        "/api/network-health",
        { start_time: w0.start, end_time: w0.end, sections: ["shielding_analysis"] },
        s,
        undefined,
        spec,
      ) as { shielding_analysis: { has_data: boolean; rows: unknown[]; total_routes: number } };
      expect(answer.shielding_analysis).toMatchObject({ has_data: false, rows: [], total_routes: 0 });
      expect(fetchRange).not.toHaveBeenCalled();
      expect(s.log.files.filter((k) => k !== w0.key)).toEqual([]);
    }

    // Both merged windows carry !prid:none_v1 -> empty without raw reads.
    const bothFetchRange = vi.fn();
    const bothSrc = {
      ...source([w0, w1], { [w0.key]: proofBuf0, [w1.key]: proofBuf1 }),
      cacheScope: "prid-none-both-empty",
      fetchRange: bothFetchRange,
    };
    const bothAnswer = await networkFromRollup(
      "/api/network-health",
      { start_time: w0.start, end_time: w1.end, sections: ["shielding_analysis"] },
      bothSrc,
      undefined,
      SHIELDING_PREFLIGHT_SUMMARY_SPEC,
    ) as { shielding_analysis: { has_data: boolean; rows: unknown[]; total_routes: number } };
    expect(bothAnswer.shielding_analysis).toMatchObject({ has_data: false, rows: [], total_routes: 0 });
    expect(bothFetchRange).not.toHaveBeenCalled();

    // Safety guard: proof present alongside non-empty shield_routes/route must not return empty.
    const proofWithRoutesBuf = await editSummaryRows(routes(w0), (rows) => [
      ...rows,
      {
        bundle: "dim_totals",
        bucket: new Date(w0.start),
        field: "!prid:none_v1",
        value: "ins_source",
        requests: BigInt(0),
        truncated: false,
      },
    ]);
    const guarded = await networkFromRollup(
      "/api/network-health",
      { ...shielding, start_time: w0.start, end_time: w0.end },
      { ...source([w0], { [w0.key]: proofWithRoutesBuf }), cacheScope: "prid-none-with-routes" },
      undefined,
      SHIELDING_PREFLIGHT_SUMMARY_SPEC,
    ) as { shielding_analysis: { has_data: boolean; rows: { requests: number }[]; total_routes: number } };
    expect(guarded.shielding_analysis).toMatchObject({
      has_data: true,
      total_routes: 1,
      rows: [{ requests: 3 }],
    });

    // Mixed merge: w0 has !prid:none_v1 (origin=false has 3 reqs), w1 lacks !prid:none_v1 (origin=false has 0 reqs).
    // mergeRollups intersects present, dropping !prid:none_v1, so healthFromRollup falls back safely to null.
    expect(
      await networkFromRollup(
        "/api/network-health",
        { start_time: w0.start, end_time: w1.end, sections: ["shielding_analysis"] },
        {
          ...source([w0, w1], { [w0.key]: proofBuf0, [w1.key]: noProofZeroShieldBuf1 }),
          cacheScope: "prid-none-mixed-merge",
        },
        undefined,
        SHIELDING_PREFLIGHT_SUMMARY_SPEC,
      ),
    ).toBeNull();
  });

  it("runs zero-shield preflight for filtered standalone shielding without raw reads or leaking unfiltered routes", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const makeOriginBuf = (when: Date, shieldReqs: number, withPridNoneProof: boolean) => parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        {
          name: "bundle",
          data: [
            "overview",
            "dim_totals",
            "series5",
            ...(shieldReqs > 0 ? ["series5"] : []),
            ...(withPridNoneProof ? ["dim_totals"] : []),
          ],
          type: "STRING",
        },
        {
          name: "bucket",
          data: [
            when,
            when,
            when,
            ...(shieldReqs > 0 ? [when] : []),
            ...(withPridNoneProof ? [when] : []),
          ],
          type: "TIMESTAMP",
        },
        {
          name: "field",
          data: [
            "",
            "origin",
            "origin",
            ...(shieldReqs > 0 ? ["origin"] : []),
            ...(withPridNoneProof ? ["!prid:none_v1"] : []),
          ],
          type: "STRING",
        },
        {
          name: "value",
          data: [
            "",
            "series5",
            "true",
            ...(shieldReqs > 0 ? ["false"] : []),
            ...(withPridNoneProof ? ["ins_source"] : []),
          ],
          type: "STRING",
        },
        {
          name: "requests",
          data: [
            BigInt(10),
            BigInt(10),
            BigInt(10),
            ...(shieldReqs > 0 ? [BigInt(shieldReqs)] : []),
            ...(withPridNoneProof ? [BigInt(0)] : []),
          ],
          type: "INT64",
        },
        {
          name: "truncated",
          data: [
            null,
            false,
            null,
            ...(shieldReqs > 0 ? [null] : []),
            ...(withPridNoneProof ? [false] : []),
          ],
          type: "BOOLEAN",
        },
      ],
    });

    const proofBuf0 = makeOriginBuf(new Date(w0.start), 3, true);
    const zeroShieldBuf0 = makeOriginBuf(new Date(w0.start), 0, false);
    const nonzeroNoProofBuf0 = makeOriginBuf(new Date(w0.start), 3, false);
    const noProofZeroShieldBuf1 = makeOriginBuf(new Date(w1.start), 0, false);
    const routesBuf0 = routes(w0);
    const routesBuf1 = routes(w1);
    const proofWithRoutesBuf0 = await editSummaryRows(routesBuf0, (rows) => [
      ...rows,
      {
        bundle: "dim_totals",
        bucket: new Date(w0.start),
        field: "!prid:none_v1",
        value: "ins_source",
        requests: BigInt(0),
        truncated: false,
      },
    ]);

    const filters: Array<readonly [string, Partial<Parameters<typeof networkFromRollup>[1]>]> = [
      ["country", { filter_country: "US" }],
      ["pop", { filter_pop: "IAD" }],
      ["asn", { filter_asn: 13335 }],
      ["status-include", { filters: { status: { mode: "include", values: ["200"] } } }],
      ["proto-include", { filters: { proto: { mode: "include", values: ["HTTP/2"] } } }],
      ["custom-include", { custom_filters: { tier: { mode: "include", values: ["paid"] } } }],
    ];

    // (a) Any filter + zero-shield proof (either !prid:none_v1 or uncut origin=false == 0) returns empty with zero raw reads,
    // including sub-window ranges and default spec (which must not select FILTERED_NETWORK_SUMMARY_SPEC).
    for (const [filterLabel, filterParams] of filters) {
      for (const [proofLabel, buf] of [
        ["prid-none", proofBuf0],
        ["zero-origin-false", zeroShieldBuf0],
      ] as const) {
        const fetchRange = vi.fn();
        const s = {
          ...source([w0], { [w0.key]: buf }),
          cacheScope: `filtered-shield-empty-${filterLabel}-${proofLabel}`,
          fetchRange,
        };
        const answer = await networkFromRollup(
          "/api/network-health",
          {
            ...shielding,
            ...filterParams,
            start_time: new Date(Date.parse(w0.start) + 60_000).toISOString(),
            end_time: new Date(Date.parse(w0.end) - 60_000).toISOString(),
          },
          s,
        ) as { shielding_analysis: { has_data: boolean; rows: unknown[]; total_routes: number; truncated: boolean; error: boolean } };
        expect(answer, `${filterLabel}/${proofLabel}`).not.toBeNull();
        expect(answer.shielding_analysis, `${filterLabel}/${proofLabel}`).toMatchObject({
          has_data: false,
          rows: [],
          total_routes: 0,
          truncated: false,
          error: false,
        });
        expect(fetchRange, `${filterLabel}/${proofLabel}`).not.toHaveBeenCalled();
        expect(s.log.files.filter((k) => k !== w0.key), `${filterLabel}/${proofLabel}`).toEqual([]);
      }
    }

    // (b) Filtered + non-zero shield summary falls back to null (never leaks unfiltered rows or partial routes).
    for (const [label, summaries, buffers, endTime] of [
      ["nonzero-no-proof", [w0], { [w0.key]: nonzeroNoProofBuf0 }, w0.end],
      ["certified-routes", [w0], { [w0.key]: routesBuf0 }, w0.end],
      ["prid-none-with-routes", [w0], { [w0.key]: proofWithRoutesBuf0 }, w0.end],
      ["mixed-merge-missing-proof", [w0, w1], { [w0.key]: proofBuf0, [w1.key]: noProofZeroShieldBuf1 }, w1.end],
      ["empty-plus-certified-routes", [w0, w1], { [w0.key]: proofBuf0, [w1.key]: routesBuf1 }, w1.end],
    ] as const) {
      for (const [filterLabel, filterParams] of [
        ["country", { filter_country: "US" }],
        ["status-include", { filters: { status: { mode: "include", values: ["200"] } } }],
      ] as Array<readonly [string, Partial<Parameters<typeof networkFromRollup>[1]>]>) {
        const answer = await networkFromRollup(
          "/api/network-health",
          { ...shielding, ...filterParams, start_time: w0.start, end_time: endTime },
          { ...source([...summaries], buffers), cacheScope: `filtered-shield-fallback-${label}-${filterLabel}` },
        );
        expect(answer, `${label}/${filterLabel}`).toBeNull();
      }
    }
  });

  it("replans only the legacy hour missing series5/metro_city or transport in a mixed 2-hour bundle", async () => {
    const h0Start = Date.parse(HOURS[0].start);
    const h0End = Date.parse(HOURS[0].end);
    const h1Start = Date.parse(HOURS[1].start);
    const h1End = Date.parse(HOURS[1].end);
    const legacyH0Buf = await editSummaryRows(BUFFERS[HOURS[0].key], (rows) =>
      rows.filter((row) => {
        if (row.bundle === "transport") return false;
        if (row.bundle === "dim_totals" && row.value === "transport") return false;
        if (row.bundle === "series5" && row.field === "metro_city") return false;
        if (row.bundle === "dim_totals" && row.value === "series5" && row.field === "metro_city") return false;
        return true;
      }),
    );
    const h0Raw = RAW.filter((f) => Date.parse(f.start) >= h0Start && Date.parse(f.end) <= h0End);
    const h1Raw = RAW.filter((f) => Date.parse(f.start) >= h1Start && Date.parse(f.end) <= h1End);
    expect(h0Raw.length).toBeGreaterThan(0);
    expect(h1Raw.length).toBeGreaterThan(0);

    const s = source(HOURS, { ...BUFFERS, [HOURS[0].key]: legacyH0Buf });
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    let bundle: {
      health: { summary: { total_requests: number }; metro_leaderboard: unknown[] };
      transport: { total_requests: number };
    } | null;
    try {
      bundle = await networkFromRollup(
        "/api/network/bundle",
        {
          start_time: HOURS[0].start,
          end_time: HOURS[1].end,
          bucket_seconds: 300,
          sections: [...SECTIONS, "cities", "map_buckets", "transport"],
        },
        s,
      ) as typeof bundle;
      expect(warnSpy.mock.calls.map((args) => String(args[0])).filter((m) => m.startsWith("fla: network mixed_keys"))).toEqual([
        "fla: network mixed_keys replan path=/api/network/bundle keys=transport/overall,transport/proto outcome=replanned",
      ]);
    } finally {
      warnSpy.mockRestore();
    }

    expect(bundle).not.toBeNull();
    expect(bundle!.health.summary.total_requests).toBe(bundle!.transport.total_requests);
    expect(bundle!.transport.total_requests).toBeGreaterThan(0);
    for (const f of h0Raw) expect(s.log.files).toContain(f.key);
    for (const f of h1Raw) expect(s.log.files).not.toContain(f.key);
  });
});

describe("filtered_net status-filtered network rollups", () => {
  const status200 = { status: { mode: "include" as const, values: ["200"] } };
  const status404 = { status: { mode: "include" as const, values: ["404"] } };
  const win = WINDOWS[0];
  const t0 = Date.parse(win.start);
  const t1 = t0 + 300_000;
  const unifiedSections = [
    ...SECTIONS,
    "cities",
    "map_buckets",
    "pop_health",
    "quality",
    "transport",
  ];

  function buildFilteredNetSummary(opts: {
    startMs?: number;
    includeUnsampledProof?: boolean;
    stalePopV2?: boolean;
    truncatedFields?: readonly string[];
    omitFields?: readonly string[];
    includeStatus404?: boolean;
    includeFilteredNet?: boolean;
    includeFilteredNetSeries?: boolean;
  } = {}): ArrayBuffer {
    const startMs = opts.startMs ?? t0;
    const t = new Date(startMs);
    const tNext = new Date(startMs + 300_000);
    const truncatedSet = new Set(opts.truncatedFields ?? []);
    const omitSet = new Set(opts.omitFields ?? []);
    const includeNet = opts.includeFilteredNet ?? true;
    const includeSeries = opts.includeFilteredNetSeries ?? true;
    const include404 = opts.includeStatus404 ?? true;

    const rtt20 = new Histogram();
    rtt20.add(20_000, 10);
    const rtt20Bytes = rtt20.toBytes()!;
    const rtt40 = new Histogram();
    rtt40.add(40_000, 10);
    const rtt40Bytes = rtt40.toBytes()!;
    const rtt60 = new Histogram();
    rtt60.add(60_000, 6);
    const rtt60Bytes = rtt60.toBytes()!;
    const rtt200 = new Histogram();
    rtt200.add(200_000, 5);
    const rtt200Bytes = rtt200.toBytes()!;
    const ttfb50 = new Histogram();
    ttfb50.add(50_000, 10);
    const ttfb50Bytes = ttfb50.toBytes()!;

    type Row = {
      bundle: string;
      bucket: Date;
      field: string;
      value: string;
      requests: number;
      cache_state_v2_requests?: number;
      count?: number;
      status_5xx?: number;
      cache_hits?: number;
      miss_requests?: number;
      resp_bytes_sum?: number;
      rtt_sum?: number;
      rtt_count?: number;
      ploss_sum?: number;
      ploss_count?: number;
      cwnd_sum?: number;
      cwnd_count?: number;
      rttvar_sum?: number;
      rttvar_count?: number;
      retrans_count?: number;
      delivery_rate_sum?: number;
      delivery_rate_count?: number;
      throughput_sum?: number;
      throughput_count?: number;
      lat_sum?: number;
      lon_sum?: number;
      geo_count?: number;
      label?: string | null;
      truncated?: boolean | null;
      rtt_hist?: Uint8Array | null;
      ttfb_hist?: Uint8Array | null;
    };

    const rows: Row[] = [];
    const addTotal = (bundle: string, field: string, requests: number) => {
      if (omitSet.has(`${bundle}/${field}`)) return;
      rows.push({
        bundle: "dim_totals",
        bucket: t,
        field,
        value: bundle,
        requests,
        truncated: truncatedSet.has(`${bundle}/${field}`),
      });
    };
    const addRow = (row: Row) => {
      if (omitSet.has(`${row.bundle}/${row.field}`)) return;
      rows.push(row);
    };

    if (opts.includeUnsampledProof !== false) {
      rows.push({
        bundle: "dim_totals",
        bucket: t,
        field: "!sampling:unsampled_v2",
        value: "ins_source",
        requests: 0,
        truncated: false,
      });
    }

    if (includeNet) {
      for (const field of [
        "status:country",
        "status:asn",
        "status:pop",
        "status:proto",
        "status:q_overall",
        "status:q_region",
        "status:q_asn",
        "status:t_overall",
        "status:t_proto",
        "status:t_connection",
      ]) {
        addTotal("filtered_net", field, include404 ? 15 : 10);
      }
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:country",
        value: JSON.stringify(["200", "US"]),
        requests: 10,
        cache_state_v2_requests: 10,
        status_5xx: 0,
        rtt_sum: 200_000,
        rtt_count: 10,
        ploss_sum: 0.1,
        ploss_count: 10,
        cwnd_sum: 100,
        cwnd_count: 10,
        rttvar_sum: 20_000,
        rttvar_count: 10,
        retrans_count: 1,
        rtt_hist: rtt20Bytes,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:asn",
        value: JSON.stringify(["200", "13335"]),
        requests: 10,
        cache_state_v2_requests: 10,
        status_5xx: 0,
        rtt_sum: 200_000,
        rtt_count: 10,
        ploss_sum: 0.1,
        ploss_count: 10,
        cwnd_sum: 100,
        cwnd_count: 10,
        label: "CLOUDFLARENET",
        rtt_hist: rtt20Bytes,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:pop",
        value: JSON.stringify(["200", "IAD"]),
        requests: 10,
        cache_state_v2_requests: opts.stalePopV2 ? 9 : 10,
        status_5xx: 0,
        cache_hits: 6,
        miss_requests: 4,
        resp_bytes_sum: 50_000,
        rtt_sum: 200_000,
        rtt_count: 10,
        ploss_sum: 0.1,
        ploss_count: 10,
        rtt_hist: rtt20Bytes,
        ttfb_hist: ttfb50Bytes,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:proto",
        value: JSON.stringify(["200", "HTTP/2"]),
        requests: 10,
        cache_state_v2_requests: 10,
        rtt_sum: 200_000,
        rtt_count: 10,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:q_overall",
        value: JSON.stringify(["200", ""]),
        requests: 10,
        cache_state_v2_requests: 10,
        throughput_sum: 125.5,
        throughput_count: 10,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:q_region",
        value: JSON.stringify(["200", "US", "VA"]),
        requests: 6,
        cache_state_v2_requests: 6,
        rtt_sum: 120_000,
        rtt_count: 6,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:q_region",
        value: JSON.stringify(["200", "CA", "ON"]),
        requests: 4,
        cache_state_v2_requests: 4,
        rtt_sum: 80_000,
        rtt_count: 4,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:q_asn",
        value: JSON.stringify(["200", "13335"]),
        requests: 6,
        cache_state_v2_requests: 6,
        ploss_sum: 0.06,
        ploss_count: 6,
        rttvar_sum: 12_000,
        rttvar_count: 6,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:t_overall",
        value: JSON.stringify(["200", ""]),
        requests: 10,
        cache_state_v2_requests: 10,
        resp_bytes_sum: 50_000,
        ploss_sum: 0.1,
        ploss_count: 10,
        delivery_rate_sum: 12_500_000,
        delivery_rate_count: 10,
        rtt_hist: rtt20Bytes,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:t_proto",
        value: JSON.stringify(["200", "HTTP/2"]),
        requests: 6,
        cache_state_v2_requests: 6,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:t_proto",
        value: JSON.stringify(["200", "HTTP/3"]),
        requests: 4,
        cache_state_v2_requests: 4,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:t_connection",
        value: JSON.stringify(["200", "tcp"]),
        requests: 6,
        cache_state_v2_requests: 6,
        count: 6,
        retrans_count: 1,
      });
      addRow({
        bundle: "filtered_net",
        bucket: t,
        field: "status:t_connection",
        value: JSON.stringify(["200", "quic"]),
        requests: 4,
        cache_state_v2_requests: 4,
        count: 0,
        retrans_count: 0,
      });

      if (include404) {
        addRow({
          bundle: "filtered_net",
          bucket: t,
          field: "status:country",
          value: JSON.stringify(["404", "DE"]),
          requests: 5,
          cache_state_v2_requests: 5,
          rtt_sum: 1_000_000,
          rtt_count: 5,
          rtt_hist: rtt200Bytes,
        });
        addRow({
          bundle: "filtered_net",
          bucket: t,
          field: "status:asn",
          value: JSON.stringify(["404", "64512"]),
          requests: 5,
          cache_state_v2_requests: 5,
          rtt_sum: 1_000_000,
          rtt_count: 5,
          rtt_hist: rtt200Bytes,
        });
        addRow({
          bundle: "filtered_net",
          bucket: t,
          field: "status:pop",
          value: JSON.stringify(["404", "FRA"]),
          requests: 5,
          cache_state_v2_requests: 5,
          resp_bytes_sum: 25_000,
          rtt_sum: 1_000_000,
          rtt_count: 5,
          rtt_hist: rtt200Bytes,
        });
        addRow({
          bundle: "filtered_net",
          bucket: t,
          field: "status:t_overall",
          value: JSON.stringify(["404", ""]),
          requests: 5,
          cache_state_v2_requests: 5,
          resp_bytes_sum: 25_000,
          rtt_hist: rtt200Bytes,
        });
      }
    }

    if (includeSeries) {
      for (const field of ["status:overall", "status:asn", "status:city", "status:metro_city"]) {
        addTotal("filtered_net_series", field, include404 ? 15 : 10);
      }
      addRow({
        bundle: "filtered_net_series",
        bucket: t,
        field: "status:overall",
        value: JSON.stringify(["200", ""]),
        requests: 6,
        cache_state_v2_requests: 6,
        status_5xx: 0,
        rtt_sum: 120_000,
        rtt_count: 6,
        ploss_sum: 0.06,
        ploss_count: 6,
        rtt_hist: rtt20Bytes,
      });
      addRow({
        bundle: "filtered_net_series",
        bucket: tNext,
        field: "status:overall",
        value: JSON.stringify(["200", ""]),
        requests: 4,
        cache_state_v2_requests: 4,
        status_5xx: 0,
        rtt_sum: 80_000,
        rtt_count: 4,
        ploss_sum: 0.04,
        ploss_count: 4,
        rtt_hist: rtt20Bytes,
      });
      addRow({
        bundle: "filtered_net_series",
        bucket: t,
        field: "status:asn",
        value: JSON.stringify(["200", "13335"]),
        requests: 10,
        cache_state_v2_requests: 10,
        status_5xx: 0,
        rtt_sum: 200_000,
        rtt_count: 10,
        ploss_sum: 0.1,
        ploss_count: 10,
        rtt_hist: rtt20Bytes,
      });
      addRow({
        bundle: "filtered_net_series",
        bucket: t,
        field: "status:city",
        value: JSON.stringify(["200", "US", "Ashburn"]),
        requests: 6,
        cache_state_v2_requests: 6,
        status_5xx: 0,
        rtt_sum: 360_000,
        rtt_count: 6,
        ploss_sum: 0.06,
        ploss_count: 6,
        lat_sum: 6 * 39.04,
        lon_sum: 6 * -77.49,
        geo_count: 6,
        label: "511",
        rtt_hist: rtt60Bytes,
      });
      addRow({
        bundle: "filtered_net_series",
        bucket: t,
        field: "status:city",
        value: JSON.stringify(["200", null, "Mystery"]),
        requests: 4,
        cache_state_v2_requests: 4,
        status_5xx: 0,
        rtt_sum: 80_000,
        rtt_count: 4,
        ploss_sum: 0.04,
        ploss_count: 4,
        lat_sum: 0,
        lon_sum: 0,
        geo_count: 0,
        label: null,
        rtt_hist: rtt40Bytes,
      });
      addRow({
        bundle: "filtered_net_series",
        bucket: t,
        field: "status:metro_city",
        value: JSON.stringify(["200", "US", "Ashburn"]),
        requests: 6,
        cache_state_v2_requests: 6,
        status_5xx: 0,
        rtt_sum: 360_000,
        rtt_count: 6,
        ploss_sum: 0.06,
        ploss_count: 6,
        label: "511",
        rtt_hist: rtt60Bytes,
      });
      if (include404) {
        addRow({
          bundle: "filtered_net_series",
          bucket: t,
          field: "status:overall",
          value: JSON.stringify(["404", ""]),
          requests: 5,
          cache_state_v2_requests: 5,
          rtt_sum: 1_000_000,
          rtt_count: 5,
          rtt_hist: rtt200Bytes,
        });
      }
    }

    const intCol = (name: string, pick: (row: Row) => number | undefined) => ({
      name,
      type: "INT64" as const,
      data: rows.map((row) => {
        const value = pick(row);
        return value === undefined ? null : BigInt(value);
      }),
    });
    const dblCol = (name: string, pick: (row: Row) => number | undefined) => ({
      name,
      type: "DOUBLE" as const,
      data: rows.map((row) => pick(row) ?? null),
    });

    return parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "label", type: "STRING", data: rows.map((r) => r.label ?? null) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated ?? null) },
        intCol("requests", (r) => r.requests),
        intCol("cache_state_v2_requests", (r) => r.cache_state_v2_requests),
        intCol("count", (r) => r.count),
        intCol("status_5xx", (r) => r.status_5xx),
        intCol("cache_hits", (r) => r.cache_hits),
        intCol("miss_requests", (r) => r.miss_requests),
        intCol("resp_bytes_sum", (r) => r.resp_bytes_sum),
        intCol("rtt_sum", (r) => r.rtt_sum),
        intCol("rtt_count", (r) => r.rtt_count),
        dblCol("ploss_sum", (r) => r.ploss_sum),
        intCol("ploss_count", (r) => r.ploss_count),
        intCol("cwnd_sum", (r) => r.cwnd_sum),
        intCol("cwnd_count", (r) => r.cwnd_count),
        intCol("rttvar_sum", (r) => r.rttvar_sum),
        intCol("rttvar_count", (r) => r.rttvar_count),
        intCol("retrans_count", (r) => r.retrans_count),
        dblCol("delivery_rate_sum", (r) => r.delivery_rate_sum),
        intCol("delivery_rate_count", (r) => r.delivery_rate_count),
        dblCol("throughput_sum", (r) => r.throughput_sum),
        intCol("throughput_count", (r) => r.throughput_count),
        dblCol("lat_sum", (r) => r.lat_sum),
        dblCol("lon_sum", (r) => r.lon_sum),
        intCol("geo_count", (r) => r.geo_count),
        { name: "rtt_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.rtt_hist ?? null) },
        { name: "ttfb_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.ttfb_hist ?? null) },
      ],
    });
  }

  const singleSource = (buf: ArrayBuffer, file: ManifestFile = win) =>
    fixtureSource([fixturePage([RAW[0]])], { [file.key]: buf }, { json: [], files: [] }, [fixturePage([file])]);

  it("keeps unfiltered NETWORK_SUMMARY_SPEC free of filtered_net groups and configures FILTERED_NETWORK_SUMMARY_SPEC", () => {
    expect(NETWORK_SUMMARY_SPEC.groups.has("filtered_net")).toBe(false);
    expect(NETWORK_SUMMARY_SPEC.groups.has("filtered_net_series")).toBe(false);
    expect([...FILTERED_NETWORK_SUMMARY_SPEC.groups].sort()).toEqual([
      "dim_totals",
      "filtered_net",
      "filtered_net_series",
      "ins_source",
    ]);
    expect([...(FILTERED_NETWORK_SUMMARY_SPEC.fields?.get("filtered_net") ?? [])].sort()).toEqual([
      "status:asn",
      "status:country",
      "status:pop",
      "status:proto",
      "status:q_asn",
      "status:q_overall",
      "status:q_region",
      "status:t_connection",
      "status:t_overall",
      "status:t_proto",
    ]);
    expect([...(FILTERED_NETWORK_SUMMARY_SPEC.fields?.get("filtered_net_series") ?? [])].sort()).toEqual([
      "status:asn",
      "status:city",
      "status:metro_city",
      "status:overall",
    ]);
    expect([...(FILTERED_NETWORK_SUMMARY_SPEC.fields?.get("ins_source") ?? [])]).toEqual([
      "!sampling:unsampled_v2",
    ]);
    expect([...(FILTERED_NETWORK_SUMMARY_SPEC.only.get(CACHE_V2_COLUMN) ?? [])]).toEqual([
      "filtered_net",
    ]);
  });

  it("accepts only single exact status include filters and rejects all other filters and modes", () => {
    const unalignedRange = {
      start_time: new Date(t0 + 60_000).toISOString(),
      end_time: new Date(t1 + 120_000).toISOString(),
    };
    expect(networkRollupEligible("/api/network-health", { ...unalignedRange, sections: SECTIONS, filters: status200 })).toBe(true);
    expect(networkRollupEligible("/api/network-health", { ...unalignedRange, sections: MAP, map_asn: "all", filters: status200 })).toBe(true);
    expect(networkRollupEligible("/api/network-quality", { ...unalignedRange, filters: status200 })).toBe(true);
    expect(networkRollupEligible("/api/network/bundle", { ...unalignedRange, sections: unifiedSections, filters: status200 })).toBe(true);
    for (const filterParams of [
      { filters: status200 },
      { filter_country: "US" },
      { filter_pop: "IAD" },
      { filter_asn: 13335 },
      { filters: { proto: { mode: "include" as const, values: ["HTTP/2"] } } },
      { filters: { country: { mode: "include" as const, values: ["US"] } } },
      { filters: { status: { mode: "exclude" as const, values: ["200"] } } },
      { filters: { status: { mode: "include" as const, values: ["2*"] } } },
      { filters: { status: { mode: "include" as const, values: ["200", "404"] } } },
      { custom_filters: { tier: { mode: "include" as const, values: ["paid"] } } },
      { map_asn: "all", filters: status200 },
    ] as Parameters<typeof networkRollupEligible>[1][]) {
      expect(
        networkRollupEligible("/api/network-health", { ...unalignedRange, sections: ["shielding_analysis"], ...filterParams }),
        JSON.stringify(filterParams),
      ).toBe(true);
    }

    // Rejected filters, flags, and sections
    for (const params of [
      { sections: SECTIONS, filters: { proto: { mode: "include" as const, values: ["HTTP/2"] } } },
      { sections: SECTIONS, filters: { country: { mode: "include" as const, values: ["US"] } } },
      { sections: SECTIONS, filters: { pop: { mode: "include" as const, values: ["IAD"] } } },
      { sections: SECTIONS, filters: { asn: { mode: "include" as const, values: ["13335"] } } },
      { sections: SECTIONS, filters: status200, filter_country: "US" },
      { sections: SECTIONS, filters: status200, filter_pop: "IAD" },
      { sections: SECTIONS, filters: status200, filter_asn: 13335 },
      { sections: SECTIONS, filters: status200, custom_filters: { tier: { mode: "include" as const, values: ["paid"] } } },
      { sections: SECTIONS, filters: { ...status200, country: { mode: "include" as const, values: ["US"] } } },
      { sections: SECTIONS, filters: { status: { mode: "include" as const, values: ["200", "404"] } } },
      { sections: SECTIONS, filters: { status: { mode: "exclude" as const, values: ["200"] } } },
      { sections: SECTIONS, filters: { status: { mode: "include" as const, values: ["2*"] } } },
      { sections: SECTIONS, filters: status200, network_residual: true },
      { sections: SECTIONS, filters: status200, quality_parts: ["region" as const] },
      { sections: MAP, map_asn: "13335", filters: status200 },
      { sections: ["shielding_analysis"], map_asn: "13335", filters: status200 },
      { sections: ["shielding_analysis"], filters: status200, network_residual: true },
      { sections: ["shielding_analysis"], filters: status200, quality_parts: ["region" as const] },
      { sections: ["summary", "shielding_analysis"], filters: status200 },
      { sections: ["summary", "shielding_analysis"], filter_country: "US" },
      { sections: SECTIONS, filters: status200, start_time: win.end, end_time: win.start },
    ] as Parameters<typeof networkRollupEligible>[1][]) {
      expect(networkRollupEligible("/api/network-health", params), JSON.stringify(params)).toBe(false);
    }
    expect(networkRollupEligible("/api/network/bundle", { sections: ["shielding_analysis"], filters: status200 })).toBe(false);
    expect(networkRollupEligible("/api/network-quality", { filters: status200, network_residual: true })).toBe(false);
    expect(networkRollupEligible("/api/network-quality", { filters: { proto: { mode: "include", values: ["HTTP/2"] } } })).toBe(false);
  });

  it("serves status:200 health, map, quality, pop_health, transport, and bundle from filtered_net* without mixing 404 rows", async () => {
    const buf = buildFilteredNetSummary();
    const params = { start_time: win.start, end_time: win.end, bucket_seconds: 900, top_n: 30, region_country: "US", filters: status200 };

    const health = await networkFromRollup(
      "/api/network-health",
      { ...params, sections: [...SECTIONS, ...MAP] },
      singleSource(buf),
    ) as Record<string, unknown>;
    expect(health).not.toBeNull();
    expect(health.summary).toMatchObject({ total_requests: 10, avg_rtt_ms: 20, avg_ploss_pct: 1 });
    expect(health.by_country).toMatchObject([{ country: "US", reqs: 10, total_reqs: 10 }]);
    expect(health.by_asn).toMatchObject([{ asn: 13335, as_name: expect.stringContaining("CLOUDFLARENET"), reqs: 10 }]);
    expect(health.metro_leaderboard).toMatchObject([{ raw_city: "Ashburn", country: "US", total_reqs: 6 }]);
    expect(health.cities).toMatchObject([
      { name: "Ashburn", lat: 39.04, lon: -77.49 },
      { name: "Mystery", lat: null, lon: null },
    ]);
    expect((health.map_buckets as Array<{ cities: Array<Record<string, unknown>> }>)[0].cities).toMatchObject([
      { reqs: 6, country: "US", metro_code: 511 },
      { reqs: 4, country: null, metro_code: null },
    ]);

    const quality = await networkFromRollup("/api/network-quality", params, singleSource(buf)) as Record<string, unknown>;
    expect(isNetworkPartial(quality)).toBe(false);
    expect(quality.scatter).toEqual([]);
    expect((quality.rollup as { approximate: string[] }).approximate).toEqual(["scatter"]);
    expect(quality.summary).toMatchObject({ total_requests: 10, avg_throughput_mbps: 12.55, avg_cwnd: 10, avg_rtt_ms: 20, avg_rttvar_ms: 2, retrans_rate_pct: 10 });
    expect(quality.by_region).toMatchObject([{ value: "VA", reqs: 6, rtt_ms: 20 }]);
    expect(quality.by_asn).toMatchObject([{ asn: 13335, requests: 10, avg_ploss_pct: 1, avg_rttvar_ms: 2 }]);
    expect(quality.by_pop).toMatchObject([{ pop: "IAD", reqs: 10, rtt_ms: 20 }]);

    const bundle = await networkFromRollup(
      "/api/network/bundle",
      { ...params, sections: unifiedSections },
      singleSource(buf),
    ) as unknown as {
      health: { summary: { total_requests: number }; cities: unknown[] };
      pop_health: Array<Record<string, unknown>>;
      quality: { scatter: unknown[]; summary: { total_requests: number } };
      transport: Record<string, unknown>;
    };
    expect(bundle.health.summary.total_requests).toBe(10);
    expect(bundle.health.cities).toHaveLength(2);
    expect(bundle.pop_health).toMatchObject([{ pop: "IAD", requests: 10, cache_hits: 6, cache_cacheable: 10, cache_hit_rate: 60 }]);
    expect(bundle.quality.scatter).toEqual([]);
    expect(bundle.quality.summary.total_requests).toBe(10);
    expect(bundle.transport).toMatchObject({
      total_requests: 10,
      bandwidth_bytes: 50_000,
      retrans_rate_pct: 16.67,
      packet_loss_pct: 1,
      delivery_rate_mbps: 10,
    });
    expect(bundle.transport.protocol_distribution).toMatchObject([
      { protocol: "HTTP/2", requests: 6 },
      { protocol: "HTTP/3", requests: 4 },
    ]);

    // Unsampled proof absent -> retrans_rate_pct stays null.
    const noProofBundle = await networkFromRollup(
      "/api/network/bundle",
      { ...params, sections: ["transport"] },
      singleSource(buildFilteredNetSummary({ includeUnsampledProof: false })),
    ) as { transport: { retrans_rate_pct: number | null } };
    expect(noProofBundle.transport.retrans_rate_pct).toBeNull();

    // Non-matching status with valid dim_totals returns empty results rather than falling back to 200/404.
    const empty404 = await networkFromRollup(
      "/api/network/bundle",
      { ...params, filters: status404, sections: ["summary", "pop_health", "quality", "transport"] },
      singleSource(buildFilteredNetSummary({ includeStatus404: false })),
    ) as { health: { has_data: boolean; summary: { total_requests: number } }; pop_health: unknown[]; quality: { summary: { total_requests: number } }; transport: { total_requests: number } };
    expect(empty404.health.has_data).toBe(false);
    expect(empty404.health.summary.total_requests).toBe(0);
    expect(empty404.pop_health).toEqual([]);
    expect(empty404.quality.summary.total_requests).toBe(0);
    expect(empty404.transport.total_requests).toBe(0);
  });

  it("surfaces TRUNCATION_BOUNDS and lower bounds across truncated filtered_net* fields", async () => {
    const buf = buildFilteredNetSummary({
      truncatedFields: [
        "filtered_net/status:country",
        "filtered_net/status:asn",
        "filtered_net/status:pop",
        "filtered_net/status:q_region",
        "filtered_net/status:q_asn",
        "filtered_net/status:t_proto",
        "filtered_net/status:t_connection",
        "filtered_net_series/status:asn",
        "filtered_net_series/status:city",
        "filtered_net_series/status:metro_city",
      ],
    });
    const params = { start_time: win.start, end_time: win.end, bucket_seconds: 900, region_country: "US", filters: status200 };
    const bundle = await networkFromRollup(
      "/api/network/bundle",
      { ...params, sections: unifiedSections },
      singleSource(buf),
    ) as {
      health: { rollup: { lower_bound: string[] } };
      quality: { rollup: { lower_bound: string[] } };
      transport: { retrans_rate_pct: number | null; rollup: { lower_bound: string[] } };
    };
    expect(bundle.health.rollup.lower_bound.toSorted()).toEqual([
      "by_asn",
      "by_country",
      "by_region",
      "cities",
      "heatmap",
      "leaderboard",
      "map_buckets",
      "metro_leaderboard",
    ]);
    expect(bundle.quality.rollup.lower_bound.toSorted()).toEqual([
      "by_asn",
      "by_country",
      "by_pop",
      "by_region",
    ]);
    expect(bundle.transport.rollup.lower_bound).toEqual(["protocol_distribution"]);
    expect(bundle.transport.retrans_rate_pct).toBeNull();
  });

  it("returns null on stale pop cache_state_v2_requests, legacy summaries, or mixed legacy coverage", async () => {
    const params = { start_time: win.start, end_time: win.end, bucket_seconds: 900, sections: unifiedSections, filters: status200 };

    // Stale cache_state_v2_requests on status:pop must NOT run unfiltered POP_HEALTH_RESIDUAL.
    expect(
      await networkFromRollup(
        "/api/network/bundle",
        params,
        singleSource(buildFilteredNetSummary({ stalePopV2: true })),
      ),
    ).toBeNull();

    // Legacy summary missing filtered_net and/or filtered_net_series returns null.
    expect(
      await networkFromRollup(
        "/api/network/bundle",
        params,
        singleSource(buildFilteredNetSummary({ includeFilteredNet: false, includeFilteredNetSeries: false })),
      ),
    ).toBeNull();
    expect(
      await networkFromRollup(
        "/api/network/bundle",
        params,
        singleSource(buildFilteredNetSummary({ includeFilteredNetSeries: false })),
      ),
    ).toBeNull();
    expect(
      await networkFromRollup(
        "/api/network-quality",
        { start_time: win.start, end_time: win.end, filters: status200 },
        singleSource(buildFilteredNetSummary({ includeFilteredNet: false, includeFilteredNetSeries: false })),
      ),
    ).toBeNull();

    // All-legacy range: both windows missing filtered_net* -> null without residual fetches.
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const legacySource = fixtureSource(
      [fixturePage(RAW.slice(0, 2))],
      {
        [w0.key]: buildFilteredNetSummary({ startMs: Date.parse(w0.start), includeFilteredNet: false, includeFilteredNetSeries: false }),
        [w1.key]: buildFilteredNetSummary({ startMs: Date.parse(w1.start), includeFilteredNet: false, includeFilteredNetSeries: false }),
      },
      { json: [], files: [] },
      [fixturePage([w0, w1])],
    );
    expect(
      await networkFromRollup(
        "/api/network/bundle",
        { start_time: w0.start, end_time: w1.end, bucket_seconds: 900, sections: unifiedSections, filters: status200 },
        legacySource,
      ),
    ).toBeNull();
    expect(legacySource.log.files).toEqual([w0.key, w1.key]);

    // Missing city or quality rows on filtered bundle omit those fields cleanly so NetworkClient can fall back.
    const partialMapBundle = await networkFromRollup(
      "/api/network/bundle",
      { start_time: win.start, end_time: win.end, bucket_seconds: 900, sections: ["summary", "cities", "map_buckets", "quality"], filters: status200 },
      singleSource(buildFilteredNetSummary({
        omitFields: ["filtered_net_series/status:city", "filtered_net/status:q_region"],
      })),
    ) as { health: { cities?: unknown; map_buckets?: unknown }; quality: unknown };
    expect(partialMapBundle.health.cities).toBeUndefined();
    expect(partialMapBundle.health.map_buckets).toBeUndefined();
    expect(partialMapBundle.quality).toBeNull();
  });

  it("round-trips filteredNet and filteredNetSeries through serializeDecodedRollup and mergeRollups", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const d0 = (await decodeRollup(buildFilteredNetSummary({ startMs: Date.parse(w0.start) }), 300_000, FILTERED_NETWORK_SUMMARY_SPEC))!;
    const d1 = (await decodeRollup(buildFilteredNetSummary({ startMs: Date.parse(w1.start) }), 300_000, FILTERED_NETWORK_SUMMARY_SPEC))!;
    const rt0 = deserializeDecodedRollup(serializeDecodedRollup(d0), FILTERED_NETWORK_SUMMARY_SPEC)!;
    const rt1 = deserializeDecodedRollup(serializeDecodedRollup(d1), FILTERED_NETWORK_SUMMARY_SPEC)!;
    const merged = mergeRollups([rt0, rt1]);
    expect(merged.filteredNet?.get("status:country")?.get(JSON.stringify(["200", "US"]))?.requests).toBe(20);
    expect(merged.filteredNetSeries?.get("status:city")?.get(JSON.stringify(["200", "US", "Ashburn"]))?.size).toBe(2);
    expect(merged.present?.has("filtered_net/status:country")).toBe(true);
    expect(merged.present?.has("filtered_net_series/status:city")).toBe(true);
    expect(merged.present?.has("ins_source/!sampling:unsampled_v2")).toBe(true);
  });

  it("matches raw DuckDB status:200 counts and sums across health, pop_health, and transport", async () => {
    const engine = new ParquetEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile(RAW[0].key, `${RAW[0].key}.parquet`, BUFFERS[RAW[0].key], undefined, undefined, "request", {
        deferView: true,
      });
      await lease.publishView();
      const rawParams = {
        engine: lease.readContext(),
        start_time: Date.parse(RAW[0].start),
        end_time: Date.parse(RAW[0].end),
        bucket_seconds: 900,
        top_n: 30,
        filters: status200,
      };
      const rawHealth = await queryNetworkHealth({ ...rawParams, sections: SECTIONS });
      const rawTransport = (await handleNetworkRequest("/api/network/bundle", { ...rawParams, sections: ["transport"] }) as unknown as {
        transport: { total_requests: number; bandwidth_bytes: unknown };
      }).transport;
      expect(rawHealth.summary.total_requests).toBeGreaterThan(0);

      // Build matching filtered_net rows directly from rawHealth & rawTransport so projection is verified end-to-end.
      const t = new Date(RAW[0].start);
      const rtt = new Histogram();
      rtt.add(Math.max(1, Math.round((rawHealth.summary.avg_rtt_ms ?? 10) * 1000)), rawHealth.summary.total_requests);
      const rttBytes = rtt.toBytes()!;
      const rows: Array<[string, string, string, number, number]> = [
        ["dim_totals", "country", "filtered_net", rawHealth.summary.total_requests, 0],
        ["dim_totals", "asn", "filtered_net", rawHealth.summary.total_requests, 0],
        ["dim_totals", "overall", "filtered_net_series", rawHealth.summary.total_requests, 0],
        ["dim_totals", "asn", "filtered_net_series", rawHealth.summary.total_requests, 0],
        ["dim_totals", "metro_city", "filtered_net_series", 0, 0],
        ["dim_totals", "t_overall", "filtered_net", rawTransport.total_requests, 0],
        ["dim_totals", "t_proto", "filtered_net", rawTransport.total_requests, 0],
        ["filtered_net", "status:country", JSON.stringify(["200", "US"]), rawHealth.summary.total_requests, 0],
        ["filtered_net", "status:asn", JSON.stringify(["200", "13335"]), rawHealth.summary.total_requests, 0],
        ["filtered_net_series", "status:overall", JSON.stringify(["200", ""]), rawHealth.summary.total_requests, 0],
        ["filtered_net_series", "status:asn", JSON.stringify(["200", "13335"]), rawHealth.summary.total_requests, 0],
        ["filtered_net", "status:t_overall", JSON.stringify(["200", ""]), rawTransport.total_requests, Number(String(rawTransport.bandwidth_bytes ?? 0).replaceAll('"', ""))],
        ["filtered_net", "status:t_proto", JSON.stringify(["200", "HTTP/2"]), rawTransport.total_requests, 0],
      ];
      const buf = parquetWriteBuffer({
        kvMetadata: [{ key: "flp_summary", value: "3" }],
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r[0]) },
          { name: "bucket", type: "TIMESTAMP", data: rows.map(() => t) },
          { name: "field", type: "STRING", data: rows.map((r) => (r[0] === "dim_totals" ? `status:${r[1]}` : r[1])) },
          { name: "value", type: "STRING", data: rows.map((r) => r[2]) },
          { name: "requests", type: "INT64", data: rows.map((r) => BigInt(r[3])) },
          { name: "resp_bytes_sum", type: "INT64", data: rows.map((r) => BigInt(r[4])) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => (r[0] === "dim_totals" ? false : null)) },
          { name: "rtt_hist", type: "BYTE_ARRAY", data: rows.map((r) => (r[0] === "dim_totals" ? null : rttBytes)) },
        ],
      });
      const served = await networkFromRollup(
        "/api/network/bundle",
        { start_time: RAW[0].start, end_time: RAW[0].end, bucket_seconds: 900, sections: [...SECTIONS, "transport"], filters: status200 },
        fixtureSource([fixturePage([RAW[0]])], { [WINDOWS[0].key]: buf }, { json: [], files: [] }, [fixturePage([WINDOWS[0]])]),
      ) as { health: { summary: { total_requests: number } }; transport: { total_requests: number; bandwidth_bytes: number } };
      expect(served.health.summary.total_requests).toBe(rawHealth.summary.total_requests);
      expect(served.transport.total_requests).toBe(rawTransport.total_requests);
      expect(served.transport.bandwidth_bytes).toBe(Number(String(rawTransport.bandwidth_bytes ?? 0).replaceAll('"', "")));
    } finally {
      lease.release();
      await engine.reset();
    }
  }, 60_000);

  it("merges summary bundle with uncovered residual rows to match raw DuckDB and full residual for status:200", async () => {
    const markerBytes = new Uint8Array(32);
    markerBytes[Math.floor(GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT / 8)] |=
      1 << (GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT % 8);
    const retransSlot = GENERATED_CLOUD_WIRE_SLOTS.retrans;
    markerBytes[Math.floor(retransSlot / 8)] |= 1 << (retransSlot % 8);
    const unsampledMarker = `${[...markerBytes].map((b) => b.toString(16).padStart(2, "0")).join("")}:`;

    type RawNetRow = {
      ts: number;
      status: number;
      cache: string;
      resp_bytes: number;
      resp_body_size: number;
      country: string | null;
      city: string | null;
      region: string | null;
      asn: number;
      as_name: string | null;
      pop: string;
      proto: string;
      transport: string;
      rtt: number;
      tcp_rtt: number;
      ploss: number;
      client_ploss: number;
      cwnd: number;
      rttvar: number;
      client_tcpi_rttvar: number;
      retrans: number;
      delivery_rate: number;
      lat: number | null;
      lon: number | null;
      metro: number | null;
      ttfb: number;
      time_elapsed_usec: number;
      sample_prob: number | null;
    };

    const writeRaw = (rows: readonly RawNetRow[]): ArrayBuffer =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
          { name: "status", type: "INT64", data: rows.map((r) => BigInt(r.status)) },
          { name: "cache", type: "STRING", data: rows.map((r) => r.cache) },
          { name: "resp_bytes", type: "INT64", data: rows.map((r) => BigInt(r.resp_bytes)) },
          { name: "resp_body_size", type: "INT64", data: rows.map((r) => BigInt(r.resp_body_size)) },
          { name: "country", type: "STRING", data: rows.map((r) => r.country) },
          { name: "city", type: "STRING", data: rows.map((r) => r.city) },
          { name: "region", type: "STRING", data: rows.map((r) => r.region) },
          { name: "asn", type: "INT64", data: rows.map((r) => BigInt(r.asn)) },
          { name: "as_name", type: "STRING", data: rows.map((r) => r.as_name) },
          { name: "pop", type: "STRING", data: rows.map((r) => r.pop) },
          { name: "proto", type: "STRING", data: rows.map((r) => r.proto) },
          { name: "transport", type: "STRING", data: rows.map((r) => r.transport) },
          { name: "rtt", type: "DOUBLE", data: rows.map((r) => r.rtt) },
          { name: "tcp_rtt", type: "DOUBLE", data: rows.map((r) => r.tcp_rtt) },
          { name: "ploss", type: "DOUBLE", data: rows.map((r) => r.ploss) },
          { name: "client_ploss", type: "DOUBLE", data: rows.map((r) => r.client_ploss) },
          { name: "cwnd", type: "DOUBLE", data: rows.map((r) => r.cwnd) },
          { name: "client_cwnd", type: "DOUBLE", data: rows.map((r) => r.cwnd) },
          { name: "rttvar", type: "DOUBLE", data: rows.map((r) => r.rttvar) },
          { name: "client_tcpi_rttvar", type: "DOUBLE", data: rows.map((r) => r.client_tcpi_rttvar) },
          { name: "retrans", type: "INT64", data: rows.map((r) => BigInt(r.retrans)) },
          { name: "delivery_rate", type: "DOUBLE", data: rows.map((r) => r.delivery_rate) },
          { name: "lat", type: "DOUBLE", data: rows.map((r) => r.lat) },
          { name: "lon", type: "DOUBLE", data: rows.map((r) => r.lon) },
          { name: "metro", type: "INT64", data: rows.map((r) => (r.metro === null ? null : BigInt(r.metro))) },
          { name: "ttfb", type: "DOUBLE", data: rows.map((r) => r.ttfb) },
          { name: "time_elapsed_usec", type: "DOUBLE", data: rows.map((r) => r.time_elapsed_usec) },
          { name: "sample_prob", type: "DOUBLE", data: rows.map((r) => r.sample_prob) },
          { name: "_fla_source_fields_v1", type: "STRING", data: rows.map(() => unsampledMarker) },
        ],
      });

    const w0Start = Date.parse(RAW[0].start);
    const w0End = Date.parse(RAW[0].end);
    const w1End = Date.parse(RAW[1].end);
    const rows0: RawNetRow[] = [
      {
        ts: w0Start + 10_000, status: 200, cache: "HIT", resp_bytes: 2000, resp_body_size: 2000,
        country: "US", city: "Ashburn", region: "VA", asn: 13335, as_name: "CLOUDFLARENET",
        pop: "IAD", proto: "HTTP/2", transport: "tcp", rtt: 20_000, tcp_rtt: 20_000,
        ploss: 0.01, client_ploss: 0.01, cwnd: 10, rttvar: 2_000, client_tcpi_rttvar: 2_000,
        retrans: 0, delivery_rate: 1_000_000, lat: 39.04, lon: -77.49, metro: 511,
        ttfb: 0.05, time_elapsed_usec: 1000, sample_prob: null,
      },
      {
        ts: w0Start + 20_000, status: 200, cache: "MISS", resp_bytes: 3000, resp_body_size: 3000,
        country: "US", city: "Ashburn", region: "VA", asn: 13335, as_name: "CLOUDFLARENET",
        pop: "IAD", proto: "HTTP/3", transport: "quic", rtt: 40_000, tcp_rtt: 40_000,
        ploss: 0.03, client_ploss: 0.03, cwnd: 20, rttvar: 4_000, client_tcpi_rttvar: 4_000,
        retrans: 0, delivery_rate: 2_000_000, lat: 39.04, lon: -77.49, metro: 511,
        ttfb: 0.08, time_elapsed_usec: 2000, sample_prob: null,
      },
      {
        ts: w0Start + 30_000, status: 404, cache: "MISS", resp_bytes: 900, resp_body_size: 900,
        country: "DE", city: "Frankfurt", region: "HE", asn: 64512, as_name: "TEST-AS",
        pop: "FRA", proto: "HTTP/2", transport: "tcp", rtt: 200_000, tcp_rtt: 200_000,
        ploss: 0.2, client_ploss: 0.2, cwnd: 5, rttvar: 10_000, client_tcpi_rttvar: 10_000,
        retrans: 1, delivery_rate: 500_000, lat: 50.11, lon: 8.68, metro: null,
        ttfb: 0.2, time_elapsed_usec: 5000, sample_prob: null,
      },
    ];
    const rows1: RawNetRow[] = [
      {
        ts: w0End + 10_000, status: 200, cache: "HIT", resp_bytes: 4000, resp_body_size: 4000,
        country: "US", city: "Seattle", region: "WA", asn: 13335, as_name: "CLOUDFLARENET",
        pop: "SEA", proto: "HTTP/2", transport: "tcp", rtt: 30_000, tcp_rtt: 30_000,
        ploss: 0.02, client_ploss: 0.02, cwnd: 15, rttvar: 3_000, client_tcpi_rttvar: 3_000,
        retrans: 1, delivery_rate: 1_500_000, lat: 47.61, lon: -122.33, metro: 819,
        ttfb: 0.04, time_elapsed_usec: 1000, sample_prob: null,
      },
      {
        ts: w0End + 20_000, status: 200, cache: "MISS", resp_bytes: 1000, resp_body_size: 1000,
        country: null, city: "Mystery", region: null, asn: 13335, as_name: "CLOUDFLARENET",
        pop: "SEA", proto: "HTTP/3", transport: "quic", rtt: 50_000, tcp_rtt: 50_000,
        ploss: 0.02, client_ploss: 0.02, cwnd: 15, rttvar: 3_000, client_tcpi_rttvar: 3_000,
        retrans: 0, delivery_rate: 1_500_000, lat: null, lon: null, metro: null,
        ttfb: 0.06, time_elapsed_usec: 1000, sample_prob: null,
      },
      {
        ts: w0End + 30_000, status: 404, cache: "MISS", resp_bytes: 700, resp_body_size: 700,
        country: "DE", city: "Frankfurt", region: "HE", asn: 64512, as_name: "TEST-AS",
        pop: "FRA", proto: "HTTP/2", transport: "tcp", rtt: 180_000, tcp_rtt: 180_000,
        ploss: 0.15, client_ploss: 0.15, cwnd: 6, rttvar: 8_000, client_tcpi_rttvar: 8_000,
        retrans: 0, delivery_rate: 600_000, lat: 50.11, lon: 8.68, metro: null,
        ttfb: 0.18, time_elapsed_usec: 4000, sample_prob: null,
      },
    ];

    const rawBuf0 = writeRaw(rows0);
    const rawBuf1 = writeRaw(rows1);
    const rawFile0: ManifestFile = {
      ...RAW[0],
      size: rawBuf0.byteLength, rows: rows0.length, etag: '"r0"',
    };
    const rawFile1: ManifestFile = {
      ...RAW[1],
      size: rawBuf1.byteLength, rows: rows1.length, etag: '"r1"',
    };
    const sumFile0: ManifestFile = {
      ...WINDOWS[0],
      size: 1024, rows: rows0.length, etag: '"s0"',
    };

    const rtt20 = new Histogram();
    rtt20.add(20_000);
    const rtt40 = new Histogram();
    rtt40.add(40_000);
    const rtt2040 = new Histogram();
    rtt2040.add(20_000);
    rtt2040.add(40_000);
    const ttfb5080 = new Histogram();
    ttfb5080.add(50_000);
    ttfb5080.add(80_000);

    type SumRow = {
      bundle: string; bucket: Date; field: string; value: string; requests: number;
      cache_state_v2_requests?: number; count?: number; status_5xx?: number; cache_hits?: number;
      miss_requests?: number; resp_bytes_sum?: number; rtt_sum?: number; rtt_count?: number;
      ploss_sum?: number; ploss_count?: number; cwnd_sum?: number; cwnd_count?: number;
      rttvar_sum?: number; rttvar_count?: number; retrans_count?: number;
      delivery_rate_sum?: number; delivery_rate_count?: number;
      throughput_sum?: number; throughput_count?: number;
      lat_sum?: number; lon_sum?: number; geo_count?: number;
      label?: string | null; truncated?: boolean | null;
      rtt_hist?: Uint8Array | null; ttfb_hist?: Uint8Array | null;
    };
    const tW0 = new Date(w0Start);
    const sRows: SumRow[] = [
      { bundle: "dim_totals", bucket: tW0, field: "!sampling:unsampled_v2", value: "ins_source", requests: 0, truncated: false },
      ...[
        ["filtered_net", "status:country"], ["filtered_net", "status:asn"], ["filtered_net", "status:pop"],
        ["filtered_net", "status:proto"], ["filtered_net", "status:q_overall"], ["filtered_net", "status:q_region"],
        ["filtered_net", "status:q_asn"], ["filtered_net", "status:t_overall"], ["filtered_net", "status:t_proto"],
        ["filtered_net", "status:t_connection"], ["filtered_net_series", "status:overall"],
        ["filtered_net_series", "status:asn"], ["filtered_net_series", "status:city"],
        ["filtered_net_series", "status:metro_city"],
      ].map(([value, field]) => ({ bundle: "dim_totals", bucket: tW0, field, value, requests: 3, truncated: false })),
      {
        bundle: "filtered_net", bucket: tW0, field: "status:country", value: JSON.stringify(["200", "US"]),
        requests: 2, cache_state_v2_requests: 2, status_5xx: 0, cache_hits: 1, miss_requests: 1,
        resp_bytes_sum: 5000, rtt_sum: 60_000, rtt_count: 2, ploss_sum: 0.04, ploss_count: 2,
        cwnd_sum: 30, cwnd_count: 2, rttvar_sum: 6_000, rttvar_count: 2, retrans_count: 0,
        rtt_hist: rtt2040.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:asn", value: JSON.stringify(["200", "13335"]),
        requests: 2, cache_state_v2_requests: 2, status_5xx: 0, cache_hits: 1, miss_requests: 1,
        resp_bytes_sum: 5000, rtt_sum: 60_000, rtt_count: 2, ploss_sum: 0.04, ploss_count: 2,
        cwnd_sum: 30, cwnd_count: 2, rttvar_sum: 6_000, rttvar_count: 2, retrans_count: 0,
        label: "CLOUDFLARENET", rtt_hist: rtt2040.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:pop", value: JSON.stringify(["200", "IAD"]),
        requests: 2, cache_state_v2_requests: 2, status_5xx: 0, cache_hits: 1, miss_requests: 1,
        resp_bytes_sum: 5000, rtt_sum: 60_000, rtt_count: 2, ploss_sum: 0.04, ploss_count: 2,
        cwnd_sum: 30, cwnd_count: 2, rttvar_sum: 6_000, rttvar_count: 2, retrans_count: 0,
        rtt_hist: rtt2040.toBytes(), ttfb_hist: ttfb5080.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:proto", value: JSON.stringify(["200", "HTTP/2"]),
        requests: 1, cache_state_v2_requests: 1, status_5xx: 0, cache_hits: 1, miss_requests: 0,
        resp_bytes_sum: 2000, rtt_sum: 20_000, rtt_count: 1, ploss_sum: 0.01, ploss_count: 1,
        cwnd_sum: 10, cwnd_count: 1, rttvar_sum: 2_000, rttvar_count: 1, retrans_count: 0,
        rtt_hist: rtt20.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:proto", value: JSON.stringify(["200", "HTTP/3"]),
        requests: 1, cache_state_v2_requests: 1, status_5xx: 0, cache_hits: 0, miss_requests: 1,
        resp_bytes_sum: 3000, rtt_sum: 40_000, rtt_count: 1, ploss_sum: 0.03, ploss_count: 1,
        cwnd_sum: 20, cwnd_count: 1, rttvar_sum: 4_000, rttvar_count: 1, retrans_count: 0,
        rtt_hist: rtt40.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:q_overall", value: JSON.stringify(["200", ""]),
        requests: 2, cache_state_v2_requests: 2, throughput_sum: 28, throughput_count: 2,
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:q_region", value: JSON.stringify(["200", "US", "VA"]),
        requests: 2, cache_state_v2_requests: 2, rtt_sum: 60_000, rtt_count: 2,
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:q_asn", value: JSON.stringify(["200", "13335"]),
        requests: 2, cache_state_v2_requests: 2, ploss_sum: 0.04, ploss_count: 2,
        rttvar_sum: 6_000, rttvar_count: 2, label: "CLOUDFLARENET",
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:t_overall", value: JSON.stringify(["200", ""]),
        requests: 2, cache_state_v2_requests: 2, count: 2, resp_bytes_sum: 5000,
        ploss_sum: 0.04, ploss_count: 2, delivery_rate_sum: 3_000_000, delivery_rate_count: 2,
        retrans_count: 0, rtt_hist: rtt2040.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:t_proto", value: JSON.stringify(["200", "HTTP/2"]),
        requests: 1, cache_state_v2_requests: 1, count: 1, resp_bytes_sum: 2000,
        ploss_sum: 0.01, ploss_count: 1, delivery_rate_sum: 1_000_000, delivery_rate_count: 1,
        retrans_count: 0, rtt_hist: rtt20.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:t_proto", value: JSON.stringify(["200", "HTTP/3"]),
        requests: 1, cache_state_v2_requests: 1, count: 1, resp_bytes_sum: 3000,
        ploss_sum: 0.03, ploss_count: 1, delivery_rate_sum: 2_000_000, delivery_rate_count: 1,
        retrans_count: 0, rtt_hist: rtt40.toBytes(),
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:t_connection", value: JSON.stringify(["200", "tcp"]),
        requests: 1, cache_state_v2_requests: 1, count: 1, retrans_count: 0,
      },
      {
        bundle: "filtered_net", bucket: tW0, field: "status:t_connection", value: JSON.stringify(["200", "quic"]),
        requests: 1, cache_state_v2_requests: 1, count: 0, retrans_count: 0,
      },
      {
        bundle: "filtered_net_series", bucket: tW0, field: "status:overall", value: JSON.stringify(["200", ""]),
        requests: 2, status_5xx: 0, rtt_sum: 60_000, rtt_count: 2, ploss_sum: 0.04, ploss_count: 2,
        rtt_hist: rtt2040.toBytes(),
      },
      {
        bundle: "filtered_net_series", bucket: tW0, field: "status:asn", value: JSON.stringify(["200", "13335"]),
        requests: 2, status_5xx: 0, rtt_sum: 60_000, rtt_count: 2, ploss_sum: 0.04, ploss_count: 2,
        label: "CLOUDFLARENET", rtt_hist: rtt2040.toBytes(),
      },
      {
        bundle: "filtered_net_series", bucket: tW0, field: "status:city", value: JSON.stringify(["200", "US", "Ashburn"]),
        requests: 2, status_5xx: 0, rtt_sum: 60_000, rtt_count: 2, ploss_sum: 0.04, ploss_count: 2,
        lat_sum: 78.08, lon_sum: -154.98, geo_count: 2, label: "511", rtt_hist: rtt2040.toBytes(),
      },
      {
        bundle: "filtered_net_series", bucket: tW0, field: "status:metro_city", value: JSON.stringify(["200", "US", "Ashburn"]),
        requests: 2, status_5xx: 0, rtt_sum: 60_000, rtt_count: 2, ploss_sum: 0.04, ploss_count: 2,
        lat_sum: 78.08, lon_sum: -154.98, geo_count: 2, label: "511", rtt_hist: rtt2040.toBytes(),
      },
    ];
    const sInt = (name: string, pick: (r: SumRow) => number | undefined) => ({
      name, type: "INT64" as const, data: sRows.map((r) => { const v = pick(r); return v === undefined ? null : BigInt(v); }),
    });
    const sDbl = (name: string, pick: (r: SumRow) => number | undefined) => ({
      name, type: "DOUBLE" as const, data: sRows.map((r) => pick(r) ?? null),
    });
    const sumBuf0 = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: sRows.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: sRows.map((r) => r.bucket) },
        { name: "field", type: "STRING", data: sRows.map((r) => r.field) },
        { name: "value", type: "STRING", data: sRows.map((r) => r.value) },
        { name: "label", type: "STRING", data: sRows.map((r) => r.label ?? null) },
        { name: "truncated", type: "BOOLEAN", data: sRows.map((r) => r.truncated ?? null) },
        sInt("requests", (r) => r.requests),
        sInt("cache_state_v2_requests", (r) => r.cache_state_v2_requests),
        sInt("count", (r) => r.count),
        sInt("status_5xx", (r) => r.status_5xx),
        sInt("cache_hits", (r) => r.cache_hits),
        sInt("miss_requests", (r) => r.miss_requests),
        sInt("resp_bytes_sum", (r) => r.resp_bytes_sum),
        sInt("rtt_sum", (r) => r.rtt_sum),
        sInt("rtt_count", (r) => r.rtt_count),
        sDbl("ploss_sum", (r) => r.ploss_sum),
        sInt("ploss_count", (r) => r.ploss_count),
        sInt("cwnd_sum", (r) => r.cwnd_sum),
        sInt("cwnd_count", (r) => r.cwnd_count),
        sInt("rttvar_sum", (r) => r.rttvar_sum),
        sInt("rttvar_count", (r) => r.rttvar_count),
        sInt("retrans_count", (r) => r.retrans_count),
        sDbl("delivery_rate_sum", (r) => r.delivery_rate_sum),
        sInt("delivery_rate_count", (r) => r.delivery_rate_count),
        sDbl("throughput_sum", (r) => r.throughput_sum),
        sInt("throughput_count", (r) => r.throughput_count),
        sDbl("lat_sum", (r) => r.lat_sum),
        sDbl("lon_sum", (r) => r.lon_sum),
        sInt("geo_count", (r) => r.geo_count),
        { name: "rtt_hist", type: "BYTE_ARRAY", data: sRows.map((r) => r.rtt_hist ?? null) },
        { name: "ttfb_hist", type: "BYTE_ARRAY", data: sRows.map((r) => r.ttfb_hist ?? null) },
      ],
    });

    const sumFile0WithSize: ManifestFile = { ...sumFile0, size: sumBuf0.byteLength };
    const files = {
      [rawFile0.key]: rawBuf0,
      [rawFile1.key]: rawBuf1,
      [sumFile0WithSize.key]: sumBuf0,
    };
    const bundleParams = {
      start_time: new Date(w0Start).toISOString(),
      end_time: new Date(w1End).toISOString(),
      bucket_seconds: 900,
      top_n: 30,
      region_country: "US",
      sections: unifiedSections,
      filters: status200,
    };
    const mixedSource = {
      ...fixtureSource([fixturePage([rawFile0, rawFile1])], files, { json: [], files: [] }, [fixturePage([sumFile0WithSize])]),
      cacheScope: "r54-filtered-residual-mixed",
    };
    const pureResidualSource = {
      ...fixtureSource([fixturePage([rawFile0, rawFile1])], files, { json: [], files: [] }, [fixturePage([])]),
      cacheScope: "r54-filtered-residual-full",
    };

    const engine = new ParquetEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile(rawFile0.key, `${rawFile0.key}.parquet`, rawBuf0, undefined, undefined, "request", { deferView: true });
      await lease.ingestFile(rawFile1.key, `${rawFile1.key}.parquet`, rawBuf1, undefined, undefined, "request", { deferView: true });
      await lease.publishView();
      const rawParams = {
        engine: lease.readContext(),
        start_time: w0Start,
        end_time: w1End,
        bucket_seconds: 900,
        top_n: 30,
        region_country: "US",
        filters: status200,
      };
      const rawHealth = await queryNetworkHealth({ ...rawParams, sections: [...SECTIONS, ...MAP] });
      const rawQuality = await queryNetworkQuality(rawParams);
      const rawPops = await queryPopHealth(rawParams);
      const rawTransport = (await handleNetworkRequest("/api/network/bundle", {
        ...rawParams,
        sections: ["transport"],
      }) as { transport: Record<string, unknown> }).transport;

      const mixed = await networkFromRollup("/api/network/bundle", bundleParams, mixedSource) as {
        health: Record<string, unknown>;
        pop_health: Array<Record<string, unknown>>;
        quality: Record<string, unknown>;
        transport: Record<string, unknown>;
      };
      const full = await networkFromRollup("/api/network/bundle", bundleParams, pureResidualSource) as {
        health: Record<string, unknown>;
        pop_health: Array<Record<string, unknown>>;
        quality: Record<string, unknown>;
        transport: Record<string, unknown>;
      };

      expect(mixedSource.log.files).toEqual([sumFile0.key, rawFile1.key]);
      expect(mixed).not.toBeNull();
      expect(full).not.toBeNull();

      // Mixed (summary + residual) matches full residual identically.
      expect((mixed.health.summary as { total_requests: number }).total_requests).toBe(4);
      expect(mixed.health.summary).toEqual(full.health.summary);
      expect(mixed.health.by_country).toEqual(full.health.by_country);
      expect(mixed.health.by_asn).toEqual(full.health.by_asn);
      expect(mixed.health.metro_leaderboard).toEqual(full.health.metro_leaderboard);
      expect(mixed.health.cities).toEqual(full.health.cities);
      expect(mixed.health.map_buckets).toEqual(full.health.map_buckets);
      expect(mixed.pop_health).toEqual(full.pop_health);
      expect(mixed.quality).toEqual(full.quality);
      expect(mixed.transport).toEqual(full.transport);

      // Exact parity against raw DuckDB over the same rows (excluding histogram-approximate percentiles).
      expect(mixed.health.summary).toMatchObject({
        total_requests: rawHealth.summary.total_requests,
        avg_rtt_ms: rawHealth.summary.avg_rtt_ms,
        avg_ploss_pct: rawHealth.summary.avg_ploss_pct,
      });
      expect(byKey(mixed.pop_health, (r) => String(r.pop))).toEqual(
        new Map(
          rawPops.by_pop.map((r) => [
            String(r.pop),
            expect.objectContaining({
              pop: r.pop,
              requests: r.requests,
              errors: r.errors,
              bandwidth_bytes: r.bandwidth_bytes,
              cache_hits: r.cache_hits,
              cache_cacheable: r.cache_cacheable,
              cache_hit_rate: r.cache_hit_rate,
              avg_ploss_pct: r.avg_ploss_pct,
            }),
          ]),
        ),
      );
      expect(mixed.quality.summary).toEqual(rawQuality.summary);
      expect(mixed.quality.by_region).toEqual(rawQuality.by_region);
      expect(mixed.quality.by_asn).toEqual(rawQuality.by_asn);
      expect(mixed.quality.by_pop).toEqual(rawQuality.by_pop);
      expect(mixed.transport).toMatchObject({
        total_requests: rawTransport.total_requests,
        bandwidth_bytes: Number(String(rawTransport.bandwidth_bytes ?? 0).replaceAll('"', "")),
        packet_loss_pct: rawTransport.packet_loss_pct,
        delivery_rate_mbps: rawTransport.delivery_rate_mbps,
        retrans_rate_pct: 50,
      });
      expect(mixed.transport.protocol_distribution).toEqual(rawTransport.protocol_distribution);

      // Different status filters must never collide in queryRollup inflight or merged caches.
      expect(createNetworkFilteredResidual("200").id).not.toBe(createNetworkFilteredResidual("404").id);
      const cacheTestSource = {
        ...fixtureSource([fixturePage([rawFile0, rawFile1])], files, { json: [], files: [] }, [fixturePage([])]),
        cacheScope: "r54-filtered-status-cache-isolation",
      };
      const [inflight200, inflight404] = await Promise.all([
        networkFromRollup("/api/network/bundle", { ...bundleParams, filters: status200 }, cacheTestSource),
        networkFromRollup("/api/network/bundle", { ...bundleParams, filters: status404 }, cacheTestSource),
      ]) as Array<{ health: { summary: { total_requests: number }; by_country: Array<{ country: string }> }; pop_health: Array<{ pop: string }> }>;
      expect(inflight200.health.summary.total_requests).toBe(4);
      expect(inflight200.health.by_country.map((r) => r.country).sort()).toEqual(["US", "Unknown"]);
      expect(inflight200.pop_health.map((r) => r.pop).sort()).toEqual(["IAD", "SEA"]);
      expect(inflight404.health.summary.total_requests).toBe(2);
      expect(inflight404.health.by_country.map((r) => r.country)).toEqual(["DE"]);
      expect(inflight404.pop_health.map((r) => r.pop)).toEqual(["FRA"]);

      const cached404 = await networkFromRollup(
        "/api/network/bundle",
        { ...bundleParams, filters: status404 },
        cacheTestSource,
      ) as { health: { summary: { total_requests: number } } };
      const cached200 = await networkFromRollup(
        "/api/network/bundle",
        { ...bundleParams, filters: status200 },
        cacheTestSource,
      ) as { health: { summary: { total_requests: number } } };
      expect(cached404.health.summary.total_requests).toBe(2);
      expect(cached200.health.summary.total_requests).toBe(4);
    } finally {
      lease.release();
      await engine.reset();
    }
  }, 60_000);

  it("skips residual raw fetches when a summary lacks filtered_net", async () => {
    const w0 = WINDOWS[0];
    const r0 = RAW[0];
    const r1 = RAW[1];
    const legacyBuf = buildFilteredNetSummary({
      startMs: Date.parse(w0.start),
      includeFilteredNet: false,
      includeFilteredNetSeries: false,
    });
    const fetchRange = vi.fn(async () => {
      throw new Error("residual range fetch must not run for legacy summaries without filtered_net");
    });
    const src = {
      ...fixtureSource(
        [fixturePage([r0, r1])],
        { [w0.key]: legacyBuf },
        { json: [], files: [] },
        [fixturePage([w0])],
      ),
      cacheScope: "filtered-net-no-wasted-residual",
      fetchRange,
    };

    const result = await networkFromRollup(
      "/api/network/bundle",
      {
        start_time: r0.start,
        end_time: r1.end,
        bucket_seconds: 900,
        top_n: 30,
        region_country: "US",
        sections: unifiedSections,
        filters: status200,
      },
      src,
    );
    expect(result).toBeNull();
    expect(src.log.files).toEqual([w0.key]);
    expect(fetchRange).not.toHaveBeenCalled();
  });

  it("emits one redacted console.warn listing missing filtered_net keys on acceptPart rejection", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const droppedBuf = await editSummaryRows(
      buildFilteredNetSummary({
        startMs: Date.parse(w0.start),
        includeFilteredNet: false,
        includeFilteredNetSeries: false,
      }),
      (rows) => [
        ...rows,
        {
          bundle: "dim_totals",
          bucket: new Date(w0.start),
          field: "!sampling:unsampled_v2",
          value: "ins_source",
          requests: BigInt(0),
          truncated: false,
        },
      ],
    );
    const droppedBuf1 = await editSummaryRows(
      buildFilteredNetSummary({
        startMs: Date.parse(w1.start),
        includeFilteredNet: false,
        includeFilteredNetSeries: false,
      }),
      (rows) => [
        ...rows,
        {
          bundle: "dim_totals",
          bucket: new Date(w1.start),
          field: "!sampling:unsampled_v2",
          value: "ins_source",
          requests: BigInt(0),
          truncated: false,
        },
      ],
    );
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const src = {
        ...fixtureSource(
          [fixturePage(RAW.slice(0, 2))],
          { [w0.key]: droppedBuf, [w1.key]: droppedBuf1 },
          { json: [], files: [] },
          [fixturePage([w0, w1])],
        ),
        cacheScope: "filtered-net-warn-missing-keys",
      };
      const result = await networkFromRollup(
        "/api/network/bundle",
        {
          start_time: w0.start,
          end_time: w1.end,
          bucket_seconds: 900,
          top_n: 30,
          sections: ["summary", "pop_health", "transport"],
          filters: status200,
        },
        src,
      );
      expect(result).toBeNull();
      expect(warnSpy).toHaveBeenCalledTimes(1);
      const message = String(warnSpy.mock.calls[0][0]);
      expect(message).toContain("fla: filtered_net rejected part path=/api/network/bundle missing=");
      for (const key of [
        "filtered_net/status:country",
        "filtered_net/status:asn",
        "filtered_net_series/status:overall",
        "filtered_net_series/status:asn",
        "filtered_net/status:pop",
        "filtered_net/status:t_overall",
        "filtered_net/status:t_proto",
      ]) {
        expect(message).toContain(key);
      }
      expect(message).not.toContain(w0.key);
      expect(message).not.toContain(w1.key);
      expect(message).not.toContain("200");
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("replans only legacy bundles onto createNetworkFilteredResidual in a mixed rollout window", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const w0Buf = buildFilteredNetSummary({
      startMs: Date.parse(w0.start),
      truncatedFields: ["filtered_net/status:country"],
    });
    const w1LegacyBuf = buildFilteredNetSummary({
      startMs: Date.parse(w1.start),
      includeFilteredNet: false,
      includeFilteredNetSeries: false,
    });
    const w1Start = Date.parse(w1.start);
    const r1Buf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(w1Start + 10_000), new Date(w1Start + 20_000)] },
        { name: "status", type: "INT64", data: [BigInt(200), BigInt(404)] },
        { name: "cache", type: "STRING", data: ["HIT", "MISS"] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(2000), BigInt(900)] },
        { name: "resp_body_size", type: "INT64", data: [BigInt(2000), BigInt(900)] },
        { name: "country", type: "STRING", data: ["US", "DE"] },
        { name: "city", type: "STRING", data: ["Ashburn", "Frankfurt"] },
        { name: "region", type: "STRING", data: ["VA", "HE"] },
        { name: "asn", type: "INT64", data: [BigInt(13335), BigInt(64512)] },
        { name: "as_name", type: "STRING", data: ["CLOUDFLARENET", "TEST-AS"] },
        { name: "pop", type: "STRING", data: ["IAD", "FRA"] },
        { name: "proto", type: "STRING", data: ["HTTP/2", "HTTP/2"] },
        { name: "transport", type: "STRING", data: ["tcp", "tcp"] },
        { name: "rtt", type: "DOUBLE", data: [20_000, 200_000] },
        { name: "ploss", type: "DOUBLE", data: [0.01, 0.2] },
        { name: "retrans", type: "INT64", data: [BigInt(0), BigInt(1)] },
        { name: "sample_prob", type: "DOUBLE", data: [null, null] },
      ],
    });
    const r0 = { ...RAW[0], size: 1024 };
    const r1 = { ...RAW[1], size: r1Buf.byteLength };
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const src = {
        ...fixtureSource(
          [fixturePage([r0, r1])],
          { [w0.key]: w0Buf, [w1.key]: w1LegacyBuf, [r1.key]: r1Buf },
          { json: [], files: [] },
          [fixturePage([w0, w1])],
        ),
        cacheScope: "filtered-net-mixed-rollout-replan",
      };
      const result = await networkFromRollup(
        "/api/network/bundle",
        {
          start_time: w0.start,
          end_time: w1.end,
          bucket_seconds: 900,
          top_n: 30,
          region_country: "US",
          sections: unifiedSections,
          filters: status200,
        },
        src,
      ) as {
        health: {
          summary: { total_requests: number };
          by_country: Array<{ country: string; reqs: number }>;
          rollup: { lower_bound: string[] };
        };
        pop_health: Array<{ pop: string; requests: number }>;
        transport: { total_requests: number };
      } | null;

      expect(result).not.toBeNull();
      expect(src.log.files).toEqual([w0.key, w1.key, r1.key]);
      expect(src.log.files).not.toContain(r0.key);
      expect(result!.health.summary.total_requests).toBe(11);
      expect(result!.health.by_country).toMatchObject([{ country: "US", reqs: 11 }]);
      expect(result!.health.rollup.lower_bound).toContain("by_country");
      expect(result!.pop_health).toMatchObject([{ pop: "IAD", requests: 11 }]);
      expect(result!.transport.total_requests).toBe(11);
      const rejectWarns = warnSpy.mock.calls.filter((call) =>
        String(call[0]).includes("fla: filtered_net rejected part"),
      );
      expect(rejectWarns).toHaveLength(1);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("returns null with zero residual raw fetches when all bundles lack filtered_net*", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const fetchRange = vi.fn(async () => {
      throw new Error("residual range fetch must not run when all bundles lack filtered_net*");
    });
    const src = {
      ...fixtureSource(
        [fixturePage(RAW.slice(0, 2))],
        {
          [w0.key]: buildFilteredNetSummary({
            startMs: Date.parse(w0.start),
            includeFilteredNet: false,
            includeFilteredNetSeries: false,
          }),
          [w1.key]: buildFilteredNetSummary({
            startMs: Date.parse(w1.start),
            includeFilteredNet: false,
            includeFilteredNetSeries: false,
          }),
        },
        { json: [], files: [] },
        [fixturePage([w0, w1])],
      ),
      cacheScope: "filtered-net-all-legacy-no-residual",
      fetchRange,
    };

    const result = await networkFromRollup(
      "/api/network/bundle",
      {
        start_time: w0.start,
        end_time: w1.end,
        bucket_seconds: 900,
        top_n: 30,
        region_country: "US",
        sections: unifiedSections,
        filters: status200,
      },
      src,
    );
    expect(result).toBeNull();
    expect(src.log.files).toEqual([w0.key, w1.key]);
    expect(fetchRange).not.toHaveBeenCalled();
  });

  it("stays 100% summary-first with zero residual fetches when all bundles carry filtered_net*", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const fetchRange = vi.fn(async () => {
      throw new Error("residual range fetch must not run when all bundles carry filtered_net*");
    });
    const src = {
      ...fixtureSource(
        [fixturePage(RAW.slice(0, 2))],
        {
          [w0.key]: buildFilteredNetSummary({ startMs: Date.parse(w0.start) }),
          [w1.key]: buildFilteredNetSummary({ startMs: Date.parse(w1.start) }),
        },
        { json: [], files: [] },
        [fixturePage([w0, w1])],
      ),
      cacheScope: "filtered-net-all-valid-summary-first",
      fetchRange,
    };

    const result = await networkFromRollup(
      "/api/network/bundle",
      {
        start_time: w0.start,
        end_time: w1.end,
        bucket_seconds: 900,
        top_n: 30,
        region_country: "US",
        sections: unifiedSections,
        filters: status200,
      },
      src,
    ) as {
      health: { summary: { total_requests: number } };
      pop_health: Array<{ pop: string; requests: number }>;
      transport: { total_requests: number };
    } | null;

    expect(result).not.toBeNull();
    expect(result!.health.summary.total_requests).toBe(20);
    expect(result!.pop_health).toMatchObject([{ pop: "IAD", requests: 20 }]);
    expect(result!.transport.total_requests).toBe(20);
    expect(src.log.files).toEqual([w0.key, w1.key]);
    expect(fetchRange).not.toHaveBeenCalled();
  });
});

describe("round 9 network transport epsilon and sampling propagation", () => {
  const mkAgg = (overrides: Partial<RollupAggLike> = {}) => ({
    requests: 10, count: 10, errors: 0, status5xx: 0, cacheHits: 0, hitRequests: 0,
    respBytes: 1000, latUsSum: 0, latUsCount: 0, ost5xx: 0, ostTotal: 0,
    rttSum: 0, rttCount: 0, plossSum: 0, plossCount: 0, cwndSum: 0, cwndCount: 0,
    rttvarSum: 0, rttvarCount: 0, retransSum: 0, retrans: 2, latSum: 0, lonSum: 0,
    geoCount: 0, missRequests: 0, passRequests: 0, errorRequests: 0, cacheV2Requests: 10,
    deliverySum: 0, deliveryCount: 0, elapsedSum: 0, elapsedCount: 0, throughputSum: 0,
    throughputCount: 0, authAttempts: 0, ipTotalReqs: 0, label: null,
    hists: { ttfb: null, elapsed: null, rtt: null, ottfb: null, ottlb: null, obytes: null, overhead: null },
    sketches: { authPath: null, notFoundPath: null },
    ...overrides,
  });
  type RollupAggLike = { requests: number; count: number; retrans: number; rttCount: number };

  const makeTransportResult = (
    tcpCount: number,
    tcpRequests: number,
    total: number,
    opts: { unsampled?: boolean; minSampleProb?: number } = {},
  ): RollupResult => ({
    rollup: {
      dims: new Map([["pop", new Map([["IAD", mkAgg({ requests: total })]])]]),
      series: new Map([["overall", new Map([["", new Map([[T0, mkAgg({ requests: total })]])]])]]),
      seriesStepMs: 300_000,
      fields: new Map(),
      truncated: new Set(),
      present: new Set([
        "transport/overall",
        "transport/proto",
        "transport/connection",
        ...(opts.unsampled === false ? [] : ["ins_source/!sampling:unsampled_v2"]),
      ]),
      groups: new Map([["transport", new Map([
        ["overall", new Map([["", mkAgg({ requests: total })]])],
        ["proto", new Map([["h2", mkAgg({ requests: total })]])],
        ["connection", new Map([["tcp", mkAgg({ requests: tcpRequests, count: tcpCount, retrans: 2 })]])],
      ])]]),
      ...(opts.minSampleProb !== undefined ? { minSampleProb: opts.minSampleProb } : {}),
    },
    dataFromMs: T0,
    dataThroughMs: T1,
  });

  it("uses epsilon for transport retrans_rate_pct while keeping UNSAMPLED_SOURCE_COVERAGE strict", () => {
    const within = transportFromRollup(makeTransportResult(10 - 5e-10, 10, 10 - 5e-10, { minSampleProb: 0.25 }))!;
    expect(within.retrans_rate_pct).toBe(20);
    expect((within as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    const noUnsampled = transportFromRollup(makeTransportResult(10 - 5e-10, 10, 10 - 5e-10, { unsampled: false }))!;
    expect(noUnsampled.retrans_rate_pct).toBeNull();
    expect((noUnsampled as { sampling?: unknown }).sampling).toBeUndefined();

    const outside = transportFromRollup(makeTransportResult(9.99, 10, 10))!;
    expect(outside.retrans_rate_pct).toBeNull();
  });

  it("propagates sampling across health, quality, pop_health, and filtered bundle paths", async () => {
    const base = makeTransportResult(10, 10, 10, { minSampleProb: 0.25 });
    const health = networkHealthFromRollup(base, { bucket_seconds: 300, top_n: 10 })!;
    expect((health as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    const quality = qualityFromRollup(base, { start_time: new Date(T0).toISOString(), end_time: new Date(T1).toISOString() });
    const qAnswer = isNetworkPartial(quality) ? quality.answer : quality;
    expect((qAnswer as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    const pops = popHealthFromRollup(base)!;
    expect((pops as { sampling?: unknown }).sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    const w0 = WINDOWS[0];
    const startMs = Date.parse(w0.start);
    const filteredBuf = parquetWriteBuffer({
      kvMetadata: [
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_min_sample_prob", value: "0.2" },
        { key: "flp_summary_weights_exact", value: "1" },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: ["dim_totals", "dim_totals", "filtered_net", "filtered_net"] },
        { name: "bucket", type: "TIMESTAMP", data: Array.from({ length: 4 }, () => new Date(startMs)) },
        { name: "field", type: "STRING", data: ["status:t_overall", "status:t_proto", "status:t_overall", "status:t_proto"] },
        { name: "value", type: "STRING", data: ["filtered_net", "filtered_net", JSON.stringify(["200", ""]), JSON.stringify(["200", "h2"])] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, null, null] },
        { name: "requests", type: "DOUBLE", data: [0, 0, 10, 10] },
        { name: CACHE_V2_COLUMN, type: "DOUBLE", data: [0, 0, 10, 10] },
      ],
    });
    const src = fixtureSource(
      [fixturePage(RAW.slice(0, 1))],
      { [w0.key]: filteredBuf },
      { json: [], files: [] },
      [fixturePage([{ ...w0, size: filteredBuf.byteLength }])],
    );
    const bundle = await networkFromRollup(
      "/api/network/bundle",
      {
        start_time: w0.start,
        end_time: w0.end,
        bucket_seconds: 900,
        sections: ["transport"],
        filters: { status: { mode: "include", values: ["200"] } },
      },
      { ...src, cacheScope: "r9-filtered-net-sampling" },
    ) as { sampling?: unknown; transport?: { sampling?: unknown } } | null;
    expect(bundle?.sampling).toEqual({ weighted: true, min_sample_prob: 0.2 });
    expect(bundle?.transport?.sampling).toEqual({ weighted: true, min_sample_prob: 0.2 });
  });
});

describe("standaloneShielding fanout cap, preflight spec isolation, and telemetry", () => {
  const makeShieldSummary = async (
    startMs: number,
    opts: { shieldReqs?: number; includeRoute?: boolean; withPridNoneProof?: boolean; withNetworkDims?: boolean } = {},
  ) => {
    const t = new Date(startMs);
    const shieldReqs = opts.shieldReqs ?? 5;
    const overhead = new Histogram();
    overhead.add(20_000, shieldReqs);
    const overheadBytes = overhead.toBytes()!;
    const rtt = new Histogram();
    rtt.add(10_000, 10);
    const rttBytes = rtt.toBytes()!;
    const rows: [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null][] = [
      ["dim_totals", "origin", "series5", 10 + shieldReqs, false, null, null],
      ["series5", "origin", "true", 10, null, null, null],
      ...(shieldReqs > 0 ? [["series5", "origin", "false", shieldReqs, null, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null]] : []),
      ...(opts.withPridNoneProof ? [["dim_totals", "!prid:none_v1", "ins_source", 0, false, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null]] : []),
      ...(opts.includeRoute
        ? [
            ["dim_totals", "route", "shield_routes", shieldReqs, false, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["dim_totals", "!complete_v2", "shield_routes", shieldReqs, false, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["shield_routes", "route", JSON.stringify(["EWR", "IAD"]), shieldReqs, null, null, overheadBytes] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
          ]
        : []),
      ...(opts.withNetworkDims
        ? [
            ["dim_totals", "country", "dims", 10, false, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["dim_totals", "asn", "dims", 10, false, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["dim_totals", "overall", "series5", 10, false, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["dim_totals", "asn", "series5", 10, false, null, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["dims", "country", "US", 10, null, rttBytes, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["dims", "asn", "64500", 10, null, rttBytes, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["series5", "overall", "", 10, null, rttBytes, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
            ["series5", "asn", "64500", 10, null, rttBytes, null] as [string, string, string, number, boolean | null, Uint8Array | null, Uint8Array | null],
          ]
        : []),
    ];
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
    return withSummaryLayout(buf);
  };

  const makeFanoutCompact = (baseSec: number, dayPath: string, hour: string, count: number, summarySize = 1_500) => {
    const rawDir = `processed/request/${dayPath}/hour=${hour}/`;
    const sumDir = `processed/summary/request/${dayPath}/hour=${hour}/`;
    const names = Array.from({ length: count }, (_, i) =>
      `${baseSec + i * 60}-${baseSec + (i + 1) * 60}-w${i}-n10`,
    );
    const tags = names
      .map((n) => fnv1a32(`window=${n}.parquet`))
      .sort((a, b) => a - b)
      .map((t) => t.toString(16).padStart(8, "0"))
      .join("");
    const compact: ManifestFile = {
      key: `${rawDir}compact=${baseSec}-${baseSec + count * 60}-c${count}-n${count * 10}-${tags}.parquet`,
      start: new Date(baseSec * 1000).toISOString(),
      end: new Date((baseSec + count * 60) * 1000).toISOString(),
      size: 12_000,
      etag: `"compact-${baseSec}"`,
      rows: count * 10,
      sources: count,
    };
    const looseSummaries: ManifestFile[] = names.map((n, i) => ({
      key: `${sumDir}summary=${n}.parquet`,
      start: new Date((baseSec + i * 60) * 1000).toISOString(),
      end: new Date((baseSec + (i + 1) * 60) * 1000).toISOString(),
      size: summarySize,
      etag: `"sum-${baseSec}-${i}"`,
      rows: 10,
      kind: "window",
    }));
    return { compact, looseSummaries };
  };

  it("caps loose summary= fanout on raw compacts while keeping exact uncovered intervals", async () => {
    const h0 = HOURS[0];
    const h0Start = Date.parse(h0.start);
    const h0End = Date.parse(h0.end);
    const h0Raw = RAW.filter((f) => Date.parse(f.start) >= h0Start && Date.parse(f.end) <= h0End);
    const h1Start = h0End;
    const { compact: rawCompact, looseSummaries } = makeFanoutCompact(
      Math.floor(h1Start / 1000),
      "year=2027/month=01/day=15",
      "09",
      12,
    );
    const certifiedHourBuf = await makeShieldSummary(h0Start, { includeRoute: true, shieldReqs: 5 });
    const certifiedHour: ManifestFile = { ...h0, size: certifiedHourBuf.byteLength, etag: `"h0-cert"` };
    const looseBuf = await makeShieldSummary(h1Start, { includeRoute: true, shieldReqs: 1 });
    const buffers: Record<string, ArrayBuffer> = {
      [certifiedHour.key]: certifiedHourBuf,
      ...Object.fromEntries(looseSummaries.map((s) => [s.key, looseBuf])),
    };
    const telemetry: RollupTelemetry[] = [];
    const src = Object.assign(
      fixtureSource(
        [fixturePage([...h0Raw, rawCompact])],
        buffers,
        { json: [], files: [] },
        [fixturePage([certifiedHour, ...looseSummaries])],
      ),
      {
        cacheScope: "r18-shield-fanout-cap",
        onRollupTelemetry: (sample: RollupTelemetry) => telemetry.push(sample),
      },
    );
    const answer = await networkFromRollup(
      "/api/network-health",
      {
        start_time: new Date(h0Start).toISOString(),
        end_time: rawCompact.end,
        sections: ["shielding_analysis"],
      },
      src,
    );
    expect(isShieldingPartial(answer)).toBe(true);
    if (!isShieldingPartial(answer)) return;
    expect(answer.intervals).toEqual([{ startMs: h1Start, endMs: Date.parse(rawCompact.end) }]);
    expect(answer.routes).toHaveLength(1);
    expect(answer.routes[0][1]).toBe(5);
    expect(src.log.files.filter((k) => k.includes("/summary="))).toEqual([]);
    expect(telemetry.length).toBeGreaterThan(0);
    expect(telemetry[0].planMs).toBeGreaterThanOrEqual(0);
    expect(telemetry[0].fetchWaitMs).toBeGreaterThan(0);
  });

  it("caps loose summary= fanout after rejecting an uncertified day_bundle and records replan telemetry", async () => {
    const day = fixtureFiles("day")[0];
    const h0 = HOURS[0];
    const h0Start = Date.parse(h0.start);
    const h0End = Date.parse(h0.end);
    const h0Raw = RAW.filter((f) => Date.parse(f.start) >= h0Start && Date.parse(f.end) <= h0End);
    const h1Start = h0End;
    const uncertifiedDayBuf = await makeShieldSummary(h0Start, { includeRoute: false, shieldReqs: 4 });
    const certifiedHourBuf = await makeShieldSummary(h0Start, { includeRoute: true, shieldReqs: 5 });
    const certifiedHour: ManifestFile = { ...h0, size: certifiedHourBuf.byteLength, etag: `"h0-day-replan"` };
    const { compact: rawCompact, looseSummaries } = makeFanoutCompact(
      Math.floor(h1Start / 1000),
      "year=2027/month=01/day=15",
      "09",
      12,
    );
    const totalRows = h0Raw.reduce((sum, f) => sum + (f.rows ?? 0), 0) + (rawCompact.rows ?? 0);
    const dayBundle: ManifestFile = {
      ...day,
      key: `processed/summary_bundle/request/year=2027/month=01/day=15/day_bundle=c2-n${totalRows}-h0123456789abcdef.parquet`,
      rows: totalRows,
      size: uncertifiedDayBuf.byteLength,
      etag: `"day-uncert"`,
    };
    const looseBuf = await makeShieldSummary(h1Start, { includeRoute: true, shieldReqs: 1 });
    const buffers: Record<string, ArrayBuffer> = {
      [dayBundle.key]: uncertifiedDayBuf,
      [certifiedHour.key]: certifiedHourBuf,
      ...Object.fromEntries(looseSummaries.map((s) => [s.key, looseBuf])),
    };
    const telemetry: RollupTelemetry[] = [];
    const src = Object.assign(
      fixtureSource(
        [fixturePage([...h0Raw, rawCompact])],
        buffers,
        { json: [], files: [] },
        [fixturePage([dayBundle, certifiedHour, ...looseSummaries])],
      ),
      {
        cacheScope: "r18-shield-day-replan-cap",
        onRollupTelemetry: (sample: RollupTelemetry) => telemetry.push(sample),
      },
    );
    const answer = await networkFromRollup(
      "/api/network-health",
      {
        start_time: dayBundle.start,
        end_time: dayBundle.end,
        sections: ["shielding_analysis"],
      },
      src,
    );
    expect(src.log.files).toContain(dayBundle.key);
    expect(isShieldingPartial(answer)).toBe(true);
    if (!isShieldingPartial(answer)) return;
    expect(answer.intervals).toEqual([{ startMs: h1Start, endMs: Date.parse(rawCompact.end) }]);
    expect(src.log.files.filter((k) => k.includes("/summary="))).toEqual([]);
    expect(
      telemetry.some(
        (t) =>
          t.replanCount === 1 &&
          t.rejectedCount === 1 &&
          t.rejectedReason === "missing_parts" &&
          t.rejectedCounts?.missing_parts === 1 &&
          t.rejectedKinds?.day === 1,
      ),
    ).toBe(true);
  });

  it("uses SHIELDING_PREFLIGHT_SUMMARY_SPEC when uncached without poisoning NETWORK_SUMMARY_SPEC and reuses warm bundle entries", async () => {
    const h0 = HOURS[0];
    const h0Start = Date.parse(h0.start);
    const h0End = Date.parse(h0.end);
    const bytes = await makeShieldSummary(h0Start, { includeRoute: true, shieldReqs: 5, withNetworkDims: true });
    const file: ManifestFile = { ...h0, size: bytes.byteLength, etag: `"spec-iso-etag"` };
    const rawFiles = RAW.filter((f) => Date.parse(f.start) >= h0Start && Date.parse(f.end) <= h0End);
    const buffers = { [file.key]: bytes };
    const src = Object.assign(
      projectingSource(
        fixtureSource([fixturePage(rawFiles)], buffers, { json: [], files: [] }, [fixturePage([file])]),
        buffers,
      ),
      { cacheScope: "r18-shield-spec-isolation" },
    );
    const shieldingParams = {
      start_time: file.start,
      end_time: file.end,
      sections: ["shielding_analysis"],
      active_log_field_ids: ["edge", "rid", "prid", "pop", "ottfb"],
    };

    const coldShield = await networkFromRollup("/api/network-health", shieldingParams, src) as {
      shielding_analysis: { has_data: boolean; rows: { requests: number }[] };
    };
    expect(coldShield.shielding_analysis).toMatchObject({ has_data: true, rows: [{ requests: 5 }] });
    expect(hasCachedSummaryRollup(src, file, SHIELDING_PREFLIGHT_SUMMARY_SPEC)).toBe(true);
    expect(hasCachedSummaryRollup(src, file, NETWORK_SUMMARY_SPEC)).toBe(false);

    const bundle = await networkFromRollup(
      "/api/network/bundle",
      { start_time: file.start, end_time: file.end, bucket_seconds: 300, sections: ["summary", "leaderboard", "buckets"] },
      src,
    ) as { health: { summary: { total_requests: number }; leaderboard: { asn: number }[] } };
    expect(bundle.health.summary.total_requests).toBe(10);
    expect(bundle.health.leaderboard).toHaveLength(1);
    expect(hasCachedSummaryRollup(src, file, NETWORK_SUMMARY_SPEC)).toBe(true);

    const filesBeforeWarm = src.log.files.length;
    const rangesBeforeWarm = src.ranges.length;
    const warmShield = await networkFromRollup("/api/network-health", shieldingParams, src);
    expect(warmShield).toEqual(coldShield);
    expect(src.log.files.length).toBe(filesBeforeWarm);
    expect(src.ranges.length).toBe(rangesBeforeWarm);
  });

  it("avoids double-fetching an uncached empty summary when falling through to queryRollup residual check", async () => {
    const h0 = HOURS[0];
    const h0Start = Date.parse(h0.start);
    const h0End = Date.parse(h0.end);
    const emptyBuf = await makeShieldSummary(h0Start, { includeRoute: false, shieldReqs: 0, withPridNoneProof: true });
    const rawH0 = RAW.filter((f) => Date.parse(f.start) >= h0Start && Date.parse(f.end) <= h0End);
    const emptyHour: ManifestFile = { ...h0, size: emptyBuf.byteLength, etag: `"empty-h0-etag"` };
    const tailSec = Math.floor(h0End / 1000);
    const rawTail: ManifestFile = {
      key: `processed/request/year=2027/month=01/day=15/hour=09/window=${tailSec}-${tailSec + 300}-p1s0-n2.parquet`,
      start: new Date(h0End).toISOString(),
      end: new Date(h0End + 300_000).toISOString(),
      size: 5_000,
      etag: `"tail-h1-etag"`,
      rows: 2,
    };
    const tailParquet = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(h0End)] },
        { name: "edge", type: "BOOLEAN", data: [true] },
      ],
    });
    const telemetry: RollupTelemetry[] = [];
    const src = Object.assign(
      fixtureSource(
        [fixturePage([...rawH0, rawTail])],
        { [emptyHour.key]: emptyBuf, [rawTail.key]: tailParquet },
        { json: [], files: [] },
        [fixturePage([emptyHour])],
      ),
      {
        cacheScope: "r18-shield-cold-residual",
        onRollupTelemetry: (sample: RollupTelemetry) => telemetry.push(sample),
      },
    );
    const answer = await networkFromRollup(
      "/api/network-health",
      {
        start_time: emptyHour.start,
        end_time: rawTail.end,
        sections: ["shielding_analysis"],
      },
      src,
    ) as { shielding_analysis: { has_data: boolean; rows: unknown[]; total_routes: number } };
    expect(answer.shielding_analysis).toMatchObject({ has_data: false, rows: [], total_routes: 0 });
    expect(src.log.files.filter((k) => k === emptyHour.key)).toHaveLength(1);
    expect(hasCachedSummaryRollup(src, emptyHour, SHIELDING_PREFLIGHT_SUMMARY_SPEC)).toBe(true);
    expect(hasCachedSummaryRollup(src, emptyHour, NETWORK_SUMMARY_SPEC)).toBe(false);
    expect(telemetry.length).toBeGreaterThanOrEqual(2);
  });

  it("reuses a certified summaryFirst day_bundle in standaloneShielding without listing /api/files", async () => {
    const day = fixtureFiles("day")[0];
    const dayStart = Date.parse(day.start);
    const certDayBuf = await makeShieldSummary(dayStart, { includeRoute: true, shieldReqs: 7 });
    const dayBundle: ManifestFile = {
      ...day,
      size: certDayBuf.byteLength,
      etag: `"day-cert-sf"`,
      kind: "day",
    };
    const src = Object.assign(
      fixtureSource([fixturePage([])], { [dayBundle.key]: certDayBuf }, { json: [], files: [] }, [fixturePage([])]),
      { cacheScope: "r21-shield-summary-first-day" },
    );
    const served = await networkFromRollup(
      "/api/network-health",
      {
        start_time: dayBundle.start,
        end_time: dayBundle.end,
        sections: ["shielding_analysis"],
      },
      src,
      undefined,
      undefined,
      {
        rollupManifest: {
          raw: fixturePage([]),
          summaries: fixturePage([dayBundle]),
          summaryFirst: true,
        },
      },
    );
    expect(served).toMatchObject({ shielding_analysis: { has_data: true, rows: [{ requests: 7 }] } });
    expect(src.log.json).toEqual([]);
  });

  it("counts rejected hour_bundles in standaloneShielding telemetry and lists view=raw only for the rejected hour", async () => {
    const h0 = HOURS[0];
    const h1 = HOURS[1];
    const h0Start = Date.parse(h0.start);
    const h1Start = Date.parse(h1.start);
    const uncertH0Buf = await makeShieldSummary(h0Start, { includeRoute: false, shieldReqs: 2 });
    const certH1Buf = await makeShieldSummary(h1Start, { includeRoute: true, shieldReqs: 6 });
    const h0File: ManifestFile = { ...h0, size: uncertH0Buf.byteLength, etag: `"h0-uncert-r21"`, kind: "hour" };
    const h1File: ManifestFile = { ...h1, size: certH1Buf.byteLength, etag: `"h1-cert-r21"`, kind: "hour" };
    const h0Raw = RAW.filter((f) => Date.parse(f.start) >= h0Start && Date.parse(f.end) <= Date.parse(h0.end));
    const telemetry: RollupTelemetry[] = [];
    const src = Object.assign(
      fixtureSource(
        [fixturePage(h0Raw)],
        { [h0File.key]: uncertH0Buf, [h1File.key]: certH1Buf },
        { json: [], files: [] },
        [fixturePage([])],
      ),
      {
        cacheScope: "r21-shield-hour-reject",
        onRollupTelemetry: (sample: RollupTelemetry) => telemetry.push(sample),
      },
    );
    const answer = await networkFromRollup(
      "/api/network-health",
      {
        start_time: h0File.start,
        end_time: h1File.end,
        sections: ["shielding_analysis"],
      },
      src,
      undefined,
      undefined,
      {
        rollupManifest: {
          raw: fixturePage([]),
          summaries: fixturePage([h0File, h1File]),
          summaryFirst: true,
        },
      },
    );
    expect(isShieldingPartial(answer)).toBe(true);
    if (!isShieldingPartial(answer)) return;
    expect(answer.intervals).toEqual([{ startMs: h0Start, endMs: Date.parse(h0File.end) }]);
    expect(answer.routes).toHaveLength(1);
    expect(answer.routes[0][1]).toBe(6);
    expect(src.log.json.length).toBe(1);
    expect(src.log.json[0]).toContain(encodeURIComponent(h0File.start));
    expect(src.log.json[0]).not.toContain("summaries=1");
    expect(
      telemetry.some(
        (t) =>
          t.replanCount === 1 &&
          t.rejectedCount === 1 &&
          t.rejectedReason === "missing_parts" &&
          t.rejectedCounts?.missing_parts === 1 &&
          t.rejectedKinds?.hour === 1,
      ),
    ).toBe(true);
  });

  it("skips raw residual preflight when rejected uncertified hour_bundle already proves shield rows", async () => {
    const h0 = HOURS[0];
    const h0Start = Date.parse(h0.start);
    const h0End = Date.parse(h0.end);
    const h0Raw = RAW.filter((f) => Date.parse(f.start) >= h0Start && Date.parse(f.end) <= h0End);
    const uncertH0Buf = await makeShieldSummary(h0Start, { includeRoute: false, shieldReqs: 4 });
    const h0File: ManifestFile = { ...h0, size: uncertH0Buf.byteLength, etag: `"h0-uncert-skip-raw"`, kind: "hour" };
    const edgeOnlyRaw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(h0Start)] },
        { name: "edge", type: "BOOLEAN", data: [true] },
      ],
    });
    const telemetry: RollupTelemetry[] = [];
    const src = Object.assign(
      fixtureSource(
        [fixturePage(h0Raw)],
        {
          [h0File.key]: uncertH0Buf,
          ...Object.fromEntries(h0Raw.map((f) => [f.key, edgeOnlyRaw])),
        },
        { json: [], files: [] },
        [fixturePage([h0File])],
      ),
      {
        cacheScope: "r22-shield-skip-raw-preflight",
        onRollupTelemetry: (sample: RollupTelemetry) => telemetry.push(sample),
      },
    );
    expect(
      await networkFromRollup(
        "/api/network-health",
        { start_time: h0File.start, end_time: h0File.end, sections: ["shielding_analysis"] },
        src,
      ),
    ).toBeNull();
    expect(src.log.files.filter((k) => k.includes("/window="))).toEqual([]);
    expect(
      telemetry.some(
        (t) =>
          t.replanCount === 1 &&
          t.rejectedCount === 1 &&
          t.rejectedReason === "missing_parts" &&
          t.rejectedKinds?.hour === 1,
      ),
    ).toBe(true);

    // Sub-window strictly inside the uncertified hour_bundle must still check its own raw file.
    const sub = h0Raw[0];
    const subAnswer = await networkFromRollup(
      "/api/network-health",
      { start_time: sub.start, end_time: sub.end, sections: ["shielding_analysis"] },
      src,
    ) as { shielding_analysis: { has_data: boolean; rows: unknown[]; total_routes: number } };
    expect(subAnswer.shielding_analysis).toMatchObject({ has_data: false, rows: [], total_routes: 0 });
    expect(src.log.files).toContain(sub.key);
  });

  it("subtracts prefetched fetchedRawIntervals for empty gap hours in standaloneShielding", async () => {
    const h0 = HOURS[0];
    const h1 = HOURS[1];
    const h1Start = Date.parse(h1.start);
    const certH1Buf = await makeShieldSummary(h1Start, { includeRoute: true, shieldReqs: 4 });
    const h1File: ManifestFile = { ...h1, size: certH1Buf.byteLength, etag: `"h1-empty-gap-r24"`, kind: "hour" };
    const src = Object.assign(
      fixtureSource([fixturePage([])], { [h1File.key]: certH1Buf }, { json: [], files: [] }, [fixturePage([])]),
      { cacheScope: "r24-shield-empty-gap" },
    );
    const served = await networkFromRollup(
      "/api/network-health",
      {
        start_time: h0.start,
        end_time: h1.end,
        sections: ["shielding_analysis"],
      },
      src,
      undefined,
      undefined,
      {
        rollupManifest: {
          raw: fixturePage([]),
          summaries: fixturePage([h1File]),
          summaryFirst: true,
          fetchedRawIntervals: [{ startMs: Date.parse(h0.start), endMs: Date.parse(h0.end) }],
        },
      },
    );
    expect(served).toMatchObject({ shielding_analysis: { has_data: true, rows: [{ requests: 4 }] } });
    expect(src.log.json).toEqual([]);
  });

  it("still fetches raw for a rejected bundle even when another empty hour is in fetchedRawIntervals", async () => {
    const h1 = HOURS[0];
    const h2 = HOURS[1];
    const h1Start = Date.parse(h1.start);
    const h2Start = Date.parse(h2.start);
    const emptyStart = new Date(h1Start - 3_600_000).toISOString();
    const emptyEnd = h1.start;
    const uncertH1Buf = await makeShieldSummary(h1Start, { includeRoute: false, shieldReqs: 2 });
    const certH2Buf = await makeShieldSummary(h2Start, { includeRoute: true, shieldReqs: 5 });
    const h1File: ManifestFile = { ...h1, size: uncertH1Buf.byteLength, etag: `"h1-uncert-r24"`, kind: "hour" };
    const h2File: ManifestFile = { ...h2, size: certH2Buf.byteLength, etag: `"h2-cert-r24"`, kind: "hour" };
    const h1Raw = RAW.filter((f) => Date.parse(f.start) >= h1Start && Date.parse(f.end) <= Date.parse(h1.end));
    const src = Object.assign(
      fixtureSource(
        [fixturePage(h1Raw)],
        { [h1File.key]: uncertH1Buf, [h2File.key]: certH2Buf },
        { json: [], files: [] },
        [fixturePage([])],
      ),
      { cacheScope: "r24-shield-empty-gap-plus-reject" },
    );
    const answer = await networkFromRollup(
      "/api/network-health",
      {
        start_time: emptyStart,
        end_time: h2.end,
        sections: ["shielding_analysis"],
      },
      src,
      undefined,
      undefined,
      {
        rollupManifest: {
          raw: fixturePage([]),
          summaries: fixturePage([h1File, h2File]),
          summaryFirst: true,
          fetchedRawIntervals: [{ startMs: Date.parse(emptyStart), endMs: Date.parse(emptyEnd) }],
        },
      },
    );
    expect(isShieldingPartial(answer)).toBe(true);
    expect(src.log.json).toHaveLength(1);
    expect(src.log.json[0]).toContain(encodeURIComponent(h1.start));
    expect(src.log.json[0]).not.toContain(encodeURIComponent(emptyStart));
  });
});
