// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async (serviceId?: string) => new Set(serviceId === "disabled" ? [] : ["ttl", "resp_header_content_encoding"]),
}));
import {
  computeSummaryFromDims,
  emptyAssetsAggregates,
  handleAssetsRequest,
  queryAssetsAggregates,
  queryAssetsAggregatesChunked,
} from "./assets";
import { DuckDBAnalyticalEngine, fixtureSourceMarker, withFixtureCapture } from "./dashboard/test-fixtures";
import { formatPercent } from "@/lib/format";

describe("Feature F22 — Assets & Shielding cloud-engine", () => {
  const capturedEngine = () => withFixtureCapture(new DuckDBAnalyticalEngine(), ["ttl", "resp_header_content_encoding"]);
  it("averages only measured TTLs across chunks while preserving the request count", async () => {
    const engine = capturedEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, url, cache, ttl)
        VALUES ('a', 1700000000000, '/app.js', 'MISS', 120),
               ('b', 1700000000001, '/app.js', 'MISS', NULL),
               ('c', 1700000000002, '/missing.css', 'MISS', NULL),
               ('d', 1700000000003, '/zero.png', 'MISS', 0)`);
      const data = await queryAssetsAggregatesChunked({}, async read => read(engine.readContext()));
      expect(data.low_ttl_assets).toMatchObject([
        { url: "/app.js", requests: 2, avg_ttl: 120 },
        { url: "/zero.png", requests: 1, avg_ttl: 0 },
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("hides disabled TTL recommendations even on a separate hotspot read", async () => {
    const engine = capturedEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, service_id, url, cache, ttl)
        VALUES ('a', 1700000000000, 'disabled', '/app.js', 'MISS', 30)`);
      const result = await queryAssetsAggregates({ engine, service_id: "disabled", sections: ["low_ttl_assets"] });
      expect(result.low_ttl_assets).toEqual([]);
    } finally {
      await engine.reset();
    }
  });
  it("retains cache totals but suppresses incomplete compression and TTL after re-enabling fields", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, url, cache, resp_bytes, ttl, resp_header_content_encoding, _fla_source_fields_v1)
        VALUES ('off', 1700000000000, '/a.js', 'MISS', 12000, NULL, NULL, '${fixtureSourceMarker(["url"])}'),
               ('on', 1700000000001, '/a.js', 'MISS', 12000, 60, 'gzip', '${fixtureSourceMarker(["ttl", "resp_header_content_encoding"])}')`);
      const raw = await queryAssetsAggregates({ engine });
      const chunked = await queryAssetsAggregatesChunked({}, async read => read(engine.readContext()));
      for (const data of [raw, chunked]) {
        expect(data.missing_fields).toEqual(["ttl", "resp_header_content_encoding"]);
        expect(data.asset_type_breakdown[0]).toMatchObject({ requests: 2, compression_rate: null });
        expect(data.compression_performance).toEqual([]);
        expect(data.large_uncompressed_assets).toEqual([]);
        expect(data.low_ttl_assets).toEqual([]);
      }
    } finally {
      await engine.reset();
    }
  });

  it("returns native Assets consumer fractions without scaling request counts", async () => {
    const engine = capturedEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, url, cache, resp_bytes, resp_header_content_encoding)
        SELECT 'native', 1700000000000 + i, '/app.css',
          CASE WHEN i < 8 THEN 'HIT' ELSE 'MISS' END,
          1000, CASE WHEN i < 6 THEN 'gzip' ELSE 'identity' END
        FROM range(12) AS rows(i)`);
      const data = await queryAssetsAggregates({ engine, filters: {} });
      const css = data.asset_type_breakdown[0];
      expect(css).toMatchObject({ asset_type: "JavaScript/CSS", requests: 12, egress_bytes: 12000 });
      expect(css.cache_hit_ratio).toBeCloseTo(8 / 12);
      expect(css.compression_rate).toBe(6 / 12);
      expect(formatPercent(Number(css.cache_hit_ratio))).toBe("66.7%");
      expect(formatPercent(Number(css.compression_rate))).toBe("50.0%");
      expect(data.cache_performance.find((row) => row.cache_status === "HIT")?.requests).toBe(8);
      expect(data.compression_performance.find((row) => row.content_encoding === "gzip")?.requests).toBe(6);
      expect(css.hit_ratio_pct).toBe(66.67);
    } finally {
      await engine.reset();
    }
  });

  it("accepts page filter records and preserves native asset dimensions on the wire", async () => {
    const engine = capturedEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, url, country, cache, resp_bytes, ttfb, elapsed, resp_header_content_encoding, ttl)
        VALUES ('native', 1700000000000, '/app.css', 'US', 'HIT', 20000, 0.05, 100000, 'gzip', 120),
          ('native', 1700000001000, '/app.css', 'CA', 'MISS', 30000, 0.1, 200000, 'identity', 240)`);
      const all = await queryAssetsAggregates({ engine, filters: {} });
      expect(all.asset_type_breakdown[0]).toMatchObject({
        egress_bytes: 50000, cache_hit_ratio: 0.5, compression_rate: 0.5,
      });
      expect(all.cache_performance.every((row) => row.asset_type === "JavaScript/CSS")).toBe(true);
      expect(all.compression_performance.every((row) => row.asset_type === "JavaScript/CSS")).toBe(true);
      expect(all.summary.avg_ttfb_ms).toBe(75);
      expect(all.large_uncompressed_assets[0]).toMatchObject({ avg_bytes: 30000 });
      expect(all.low_ttl_assets[0]).toMatchObject({ avg_ttl: 240 });
      const filtered = await queryAssetsAggregates({
        engine, filters: { country: { mode: "include", values: ["US"] } },
      });
      expect(filtered.summary.total_requests).toBe(1);
      expect(filtered.asset_type_breakdown[0].egress_bytes).toBe(20000);
    } finally {
      await engine.reset();
    }
  });

  it("classifies extensionless URLs, empty encodings and empty cache values as High-Scale does", async () => {
    const engine = capturedEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, url, cache, resp_bytes, resp_header_content_encoding, content_type)
        VALUES ('native', 1700000000000, '/login', 'PASS', 100, '', 'text/html'),
          ('native', 1700000001000, '/invite/user', NULL, 100, NULL, NULL),
          ('native', 1700000002000, '/app.js?v=2', 'HIT', 100, 'gzip, br', NULL)`);
      const data = await queryAssetsAggregates({ engine, filters: {} });
      expect(data.asset_type_breakdown).toEqual([
        expect.objectContaining({ asset_type: "API/Dynamic", requests: 2, cache_hit_ratio: 0, compression_rate: 0 }),
        expect.objectContaining({ asset_type: "JavaScript/CSS", requests: 1, cache_hit_ratio: 1, compression_rate: 0 }),
      ]);
      expect(data.cache_performance.map((row) => row.cache_status).sort()).toEqual(["HIT", "PASS", "UNKNOWN"]);
      expect(data.compression_performance.map((row) => [row.content_encoding, row.requests]).sort())
        .toEqual([["br", 1], ["uncompressed", 2]]);
      expect(emptyAssetsAggregates().missing_fields).toEqual([]);
    } finally {
      await engine.reset();
    }
  });

  it("uppercases cache labels ASCII-only, so a non-ASCII state is never read as a hit", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, url, cache, resp_bytes)
        VALUES ('native', 1700000000000, '/a.js', 'hıt', 100),
          ('native', 1700000001000, '/b.js', 'hit', 100),
          ('native', 1700000002000, '/c.js', 'MISS', 100)`);
      const data = await queryAssetsAggregates({ engine, filters: {} });
      expect(data.cache_performance.map((row) => row.cache_status).sort()).toEqual(["HIT", "HıT", "MISS"]);
      expect(data.summary.overall_hit_ratio).toBeCloseTo(50);
    } finally {
      await engine.reset();
    }
  });

  it("includes zstd in is_compressed on compressible assets", async () => {
    const engine = capturedEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, url, cache, resp_bytes, resp_header_content_encoding)
        VALUES ('zstd', 1700000000000, '/bundle.js?hash=1', 'HIT', 1000, 'zstd')`);
      const data = await queryAssetsAggregates({ engine, filters: {} });
      expect(data.asset_type_breakdown).toEqual([
        expect.objectContaining({ asset_type: "JavaScript/CSS", compression_rate: 1 }),
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("computes summary and breakdowns from dimension rows", () => {
    const summary = computeSummaryFromDims([
      {
        asset_type: "JavaScript",
        cache_status: "HIT",
        content_encoding: "br",
        requests: 900,
        total_bytes: 9_000_000,
        sum_ttfb: 9000,
        sum_origin_ms: 0,
        origin_Count: 0,
      },
      {
        asset_type: "JavaScript",
        cache_status: "MISS",
        content_encoding: "none",
        requests: 100,
        total_bytes: 2_500_000,
        sum_ttfb: 12000,
        sum_origin_ms: 9000,
        origin_Count: 100,
      },
    ]);
    expect(summary.total_requests).toBe(1000);
    expect(summary.overall_hit_ratio).toBe(90);
    expect(summary.asset_type_breakdown).toHaveLength(1);
    expect(summary.compression_performance).toHaveLength(2);
  });

  it("computes the hit ratio as hits over hits plus misses, excluding PASS, synthetic, error and unknown", () => {
    const row = (cache_status: string, requests: number) => ({
      asset_type: "CSS", cache_status, content_encoding: "br", requests, total_bytes: 0, sum_ttfb: 0, sum_origin_ms: 0, origin_Count: 0,
    });
    const summary = computeSummaryFromDims([
      row("HIT-CLUSTER", 3), row("hit-stale", 1), row("MISS-CLUSTER-WAIT", 4), row("PASS", 50), row("HIT-SYNTH", 7),
      row("ERROR", 9), row("UNKNOWN", 11), row("BYPASS", 13),
    ]);
    expect(summary.overall_hit_ratio).toBe(50);
    expect(summary.asset_type_breakdown[0]).toEqual(expect.objectContaining({ cache_hit_ratio: 0.5, hit_ratio_pct: 50 }));
    const passOnly = computeSummaryFromDims([row("PASS", 5)]);
    expect(passOnly.overall_hit_ratio).toBe(0);
    expect(passOnly.asset_type_breakdown[0]).toEqual(expect.objectContaining({ cache_hit_ratio: 0, hit_ratio_pct: 0 }));
  });

  it("queries assets aggregates, large uncompressed assets and low TTL hotspots by High-Scale's rules", async () => {
    const engine = capturedEngine();
    await engine.executeSql(
      `INSERT INTO requests (
        scoped_key, ts_ms, "timestamp", url, asset_type, content_type,
        cache_status, content_encoding, resp_body_size, ttfb_ms, origin_time_ms, ttl
      ) VALUES
        ('a1', 1700000000000, epoch_ms(1700000000000)::TIMESTAMPTZ, '/app.js', 'JavaScript', 'application/javascript', 'HIT', 'br', 15000, 8.0, 0.0, 86400),
        ('a1', 1700000001000, epoch_ms(1700000001000)::TIMESTAMPTZ, '/vendor-uncompressed.js', 'JavaScript', 'application/javascript', 'MISS', 'none', 45000, 120.0, 95.0, 300),
        ('a1', 1700000002000, epoch_ms(1700000002000)::TIMESTAMPTZ, '/styles.css', 'CSS', 'text/css', 'MISS', 'identity', 20000, 80.0, 60.0, 120),
        ('a1', 1700000003000, epoch_ms(1700000003000)::TIMESTAMPTZ, '/logo.png', NULL, NULL, 'MISS', NULL, 5000, 10.0, 5.0, 60)`,
    );

    const res = await handleAssetsRequest("/api/assets/aggregates", { engine });
    expect(res.summary.total_requests).toBe(4);
    expect(res.asset_type_breakdown.map((row) => [row.asset_type, row.requests]))
      .toEqual([["JavaScript/CSS", 3], ["Images", 1]]);
    expect(res.large_uncompressed_assets.map((row) => row.url).sort()).toEqual(["/styles.css", "/vendor-uncompressed.js"]);
    expect(res.low_ttl_assets.map((row) => row.url).sort()).toEqual(["/logo.png", "/styles.css", "/vendor-uncompressed.js"]);

    const filtered = await queryAssetsAggregates({
      engine,
      filters: [{ column: "asset_type", operator: "=", value: "Images" }],
    });
    expect(filtered.summary.total_requests).toBe(1);
    expect(emptyAssetsAggregates().summary.total_requests).toBe(0);
    await engine.reset();
  });

  it("enforces >=10KB & strips query suffixes on large uncompressed, <3600s on low TTL, and includes HIT/MISS clusters in ratio", async () => {
    const engine = capturedEngine();
    await engine.executeSql(
      `INSERT INTO requests (
        scoped_key, ts_ms, "timestamp", url, cache_status, content_encoding, resp_body_size, ttl
      ) VALUES
        ('a2', 1700000000000, epoch_ms(1700000000000)::TIMESTAMPTZ, '/tiny.js', 'HIT-CLUSTER', 'none', 4000, 3600),
        ('a2', 1700000001000, epoch_ms(1700000001000)::TIMESTAMPTZ, '/vuln.php?url=http://example.com/index1.html', 'MISS-CLUSTER', 'none', 25000, 120),
        ('a2', 1700000002000, epoch_ms(1700000002000)::TIMESTAMPTZ, '/big.css?v=1', 'MISS', 'none', 15000, 3600),
        ('a2', 1700000003000, epoch_ms(1700000003000)::TIMESTAMPTZ, '/short.png', 'MISS', 'none', 2000, 300),
        ('a2', 1700000004000, epoch_ms(1700000004000)::TIMESTAMPTZ, '/clustered.png', 'MISS-CLUSTER', 'none', 2000, 60)`,
    );
    const res = await handleAssetsRequest("/api/assets/aggregates", { engine });
    expect(res.large_uncompressed_assets.map((r) => r.url)).toEqual(["/big.css?v=1"]);
    expect(res.low_ttl_assets.map((r) => r.url).sort()).toEqual(["/clustered.png", "/short.png"]);
    expect(res.summary.overall_hit_ratio).toBeCloseTo(20);
    await engine.reset();
  });

  it("coalesces summary, large_uncompressed_assets, and low_ttl_assets into a single executeSql scan", async () => {
    const engine = capturedEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (
        scoped_key, ts_ms, "timestamp", url, cache_status, content_encoding, resp_body_size, ttfb_ms, origin_time_ms, ttl
      ) VALUES
        ('c1', 1700000000000, epoch_ms(1700000000000)::TIMESTAMPTZ, '/app.js', 'HIT', 'br', 15000, 8.0, 0.0, 86400),
        ('c1', 1700000001000, epoch_ms(1700000001000)::TIMESTAMPTZ, '/big.css?v=1', 'MISS', 'none', 15000, 40.0, 20.0, 3600),
        ('c1', 1700000002000, epoch_ms(1700000002000)::TIMESTAMPTZ, '/short.png', 'MISS', 'none', 2000, 12.0, 5.0, 300)`);
      const spy = vi.spyOn(engine, "executeSql");
      const res = await queryAssetsAggregates({ engine, filters: {} });
      expect(spy).toHaveBeenCalledTimes(1);
      expect(res.summary.total_requests).toBe(3);
      expect(res.large_uncompressed_assets.map((r) => r.url)).toEqual(["/big.css?v=1"]);
      expect(res.low_ttl_assets.map((r) => r.url)).toEqual(["/short.png"]);

      const read = engine.readContext();
      const readSpy = vi.spyOn(read, "forEachRow");
      const execSpy = vi.spyOn(read, "executeSql");
      const chunked = await queryAssetsAggregatesChunked(
        { filters: {} },
        async (onChunk) => { await onChunk(read); },
      );
      expect(readSpy).toHaveBeenCalledTimes(1);
      expect(execSpy).not.toHaveBeenCalled();
      expect(chunked.summary.total_requests).toBe(3);
      expect(chunked.large_uncompressed_assets.map((r) => r.url)).toEqual(["/big.css?v=1"]);
      expect(chunked.low_ttl_assets.map((r) => r.url)).toEqual(["/short.png"]);
    } finally {
      await engine.reset();
    }
  });
});
