// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import { budgetedRead, getDuckDBEngine } from "./dashboard/test-fixtures";
import {
  buildPerfScatterSql,
  buildPerfTopAsnsSql,
  buildPerfTopUrlsSql,
  buildPerfTtlDistSql,
  buildPerfWaterfallSql,
  buildTtlBucketCaseSql,
  executePerformanceAggregates,
  executePerformanceAggregatesChunked,
  expandPerformanceSections,
  handlePerformanceRequest,
  resolveSortColumn,
  SCATTER_SAMPLE_SIZE,
  setPerformanceEngineClient,
  shapePerformanceAsnRows,
  shapePerfScatterRows,
  shapePerfTopUrlRows,
  shapePerfTtlDistRows,
  shapeWaterfallAvg,
} from "./performance";

describe("performance cloud-engine module (F19)", () => {
  beforeEach(() => {
    setPerformanceEngineClient(null);
  });

  it("does not recapture a fresh empty backend after awaited request parsing", async () => {
    const engine = getDuckDBEngine();
    await engine.reset();
    const request = new Request("http://localhost/api/performance/aggregates", { method: "POST", body: "{}" });
    const clone = request.clone();
    let enter!: () => void, resume!: (body: object) => void;
    const entered = new Promise<void>((resolve) => { enter = resolve; });
    const body = new Promise<object>((resolve) => { resume = resolve; });
    vi.spyOn(clone, "json").mockImplementation(() => { enter(); return body; });
    vi.spyOn(request, "clone").mockReturnValue(clone);
    const pending = handlePerformanceRequest(request);
    const rejected = expect(pending).rejects.toThrow(/generation|expired/i);
    await entered;
    await engine.reset();
    resume({});
    await rejected;
    vi.restoreAllMocks();
  });

  it("returns populated short-field results using the page's table and chart contract", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, cache, url, asn, ttl)
        SELECT 'performance-test', 1700000000000, epoch_ms(1700000000000),
          100000, 0.02, 5000, 'HIT', '/a', 15169, 300 FROM range(12)
      `);
      const response = await handlePerformanceRequest(
        new Request("https://example.test/api/performance/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
          }),
        }),
      );
      const data = await response!.json();
      expect(data.top_urls[0]).toMatchObject({
        url: "/a", requests: 12, avg: 100, p50: 100, p95: 100, p99: 100,
      });
      expect(data.top_asns[0]).toMatchObject({ asn: 15169, requests: 12, avg: 100 });
      expect(data._approx).toBe(false);
      expect(data.waterfall.avg).toMatchObject({ edge_processing: 15, client_download: null });
      expect(data.scatter).toEqual([]);
      expect(data.waterfall.timeseries?.length).toBeGreaterThan(0);
    } finally {
      await engine.reset();
    }
  });

  it("ranks many distinct URLs and ASNs with exact percentiles inside DuckDB's memory", async () => {
    const getBuiltin = (process as unknown as { getBuiltinModule: (id: string) => unknown }).getBuiltinModule;
    const req = (getBuiltin("module") as { createRequire: (url: string) => (id: string) => unknown })
      .createRequire(import.meta.url);
    const path = getBuiltin("path") as { resolve: (...p: string[]) => string; join: (...p: string[]) => string };
    const duckdb = req("@duckdb/duckdb-wasm/dist/duckdb-node-blocking") as {
      createDuckDB(bundles: unknown, logger: unknown, runtime: unknown): Promise<{
        instantiate(): Promise<void>; reset(): void | Promise<void>; mod: { HEAPU8: Uint8Array };
        connect(): { query(sql: string): { toArray(): Record<string, unknown>[] }; close(): void };
      }>;
      VoidLogger: new () => unknown;
      NODE_RUNTIME: unknown;
    };
    const dist = path.resolve(process.cwd(), "node_modules/@duckdb/duckdb-wasm/dist");
    const db = await duckdb.createDuckDB({ eh: {
      mainModule: path.join(dist, "duckdb-eh.wasm"), mainWorker: path.join(dist, "duckdb-node-eh.worker.cjs"),
    } }, new duckdb.VoidLogger(), duckdb.NODE_RUNTIME);
    await db.instantiate();
    const conn = db.connect();
    try {
      conn.query("SET memory_limit = '256MB'");
      conn.query(`CREATE TABLE requests AS SELECT 1700000000000 + i AS ts_ms, epoch_ms(1700000000000 + i)::TIMESTAMPTZ AS "timestamp",
        '/u/' || (i % 20000)::VARCHAR AS url, (64500 + i % 2000)::BIGINT AS asn,
        ((i % 20000) * 37 % 1000 + (i // 20000) * (i // 20000) * 500)::BIGINT * 1000 AS elapsed,
        0.01::DOUBLE AS ttfb, NULL::DOUBLE AS ottfb, NULL::DOUBLE AS ottlb, 300::BIGINT AS ttl, 'MISS' AS cache
        FROM range(120000) rows(i)`);
      const heap = db.mod.HEAPU8.byteLength;
      const query = async (sql: string) => conn.query(sql).toArray().map((row) => Object.fromEntries(
        Object.entries({ ...row }).map(([key, value]) => [key, typeof value === "bigint" ? Number(value) : value])));
      const read = {
        assertCurrent: () => undefined, getCustomColumnTypes: () => new Map(), querySql: query, executeSql: query,
      } as unknown as Parameters<typeof executePerformanceAggregates>[1];
      const data = await executePerformanceAggregates({
        start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", sections: ["top_urls"],
      }, read);
      // Approximate per-group digests took ~1 GB of WASM heap here, outside DuckDB's memory limit.
      expect(db.mod.HEAPU8.byteLength - heap).toBeLessThan(64 * 1024 * 1024);
      expect(data.top_urls).toHaveLength(20);
      expect(data.top_urls![0]).toMatchObject({ requests: 6, avg: 5582.33, p50: 4249, p95: 12374, p99: 13274 });
      expect(data.top_asns).toHaveLength(20);
      expect(data.top_asns!.every((row) => row.requests === 60)).toBe(true);
    } finally {
      conn.close();
      await db.reset();
    }
  }, 60_000);

  it("expands section union pairs (top_urls+top_asns and waterfall+scatter)", () => {
    expect([...expandPerformanceSections(["top_urls"])].sort()).toEqual(["top_asns", "top_urls"]);
    expect([...expandPerformanceSections(["waterfall"])].sort()).toEqual(["scatter", "waterfall"]);
    expect(expandPerformanceSections().size).toBe(5);
  });

  it("resolves sort_by into SQL order column with p50 default", () => {
    expect(resolveSortColumn("avg")).toBe("avg_ms");
    expect(resolveSortColumn("p50")).toBe("p50_ms");
    expect(resolveSortColumn("p95")).toBe("p95_ms");
    expect(resolveSortColumn("p99")).toBe("p99_ms");
    expect(resolveSortColumn("unknown")).toBe("p50_ms");
    expect(resolveSortColumn()).toBe("p50_ms");
  });

  it("builds SQL for top_urls, top_asns, ttl_dist, waterfall, and scatter", () => {
    const req = {
      start_time: "2026-06-15T00:00:00Z",
      end_time: "2026-06-15T01:00:00Z",
      sort_by: "p95" as const,
    };

    const topUrls = buildPerfTopUrlsSql(req);
    expect(topUrls.sql).toContain("QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99])");
    expect(topUrls.sql).toContain("HAVING COUNT(*) > 5");
    expect(topUrls.sql).toContain("ORDER BY p95_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, url ASC");

    const topAsns = buildPerfTopAsnsSql(req);
    expect(topAsns.sql).toContain("HAVING COUNT(*) > 10");
    expect(topAsns.sql).toContain(
      "ORDER BY p95_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, TRY_CAST(asn AS BIGINT) ASC NULLS LAST, asn ASC",
    );
    expect(topAsns.sql).toContain("LIMIT 20");

    const ttlCase = buildTtlBucketCaseSql("ttl_val");
    expect(ttlCase).toContain("< 60s");
    expect(ttlCase).toContain("1m - 1h");
    expect(ttlCase).toContain("1h - 1d");
    expect(ttlCase).toContain("> 1d");

    const ttlDist = buildPerfTtlDistSql(req);
    expect(ttlDist.sql).toContain("< 60s");
    expect(ttlDist.sql).toContain("> 1d");

    const waterfall = buildPerfWaterfallSql(req, new Set(["elapsed", "ttfb", "ottfb", "ottlb"]));
    expect(waterfall.sql).toContain("edge_processing");
    expect(waterfall.sql).toContain("origin_wait");
    expect(waterfall.sql).toContain("origin_download");
    expect(waterfall.sql).toContain("client_download");

    const scatter = buildPerfScatterSql(req, new Set(["elapsed", "ttfb", "ottfb", "cache", "timestamp", "url"]));
    expect(scatter.sql).toContain(`LIMIT ${SCATTER_SAMPLE_SIZE}`);
    expect(scatter.sql).toContain("(ttfb_ms - ottfb_ms) >= 0");
  });

  it("shapes top_urls, top_asns, ttl_dist, waterfall, and scatter rows", () => {
    const urls = shapePerfTopUrlRows([
      { url: "/checkout", req_count: 42, avg_ms: 12.345, p50_ms: 10.1, p95_ms: 40.556, p99_ms: 88.912 },
    ]);
    expect(urls[0]).toEqual({
      url: "/checkout",
      requests: 42,
      avg: 12.35,
      p50: 10.1,
      p95: 40.56,
      p99: 88.91,
    });

    const asns = shapePerformanceAsnRows([
      { asn: 15169, req_count: 120, avg_ms: 8.2, p50_ms: 6.1, p95_ms: 19.4, p99_ms: 35.0 },
    ]);
    expect(asns[0]?.asn).toBe(15169);
    expect(asns[0]?.label).toContain("Google");

    const ttl = shapePerfTtlDistRows([
      { bucket: "< 60s", count: 15 },
      { bucket: "1m - 1h", count: 80 },
      { bucket: "1h - 1d", count: 40 },
      { bucket: "> 1d", count: 5 },
    ]);
    expect(ttl).toHaveLength(4);
    expect(ttl[3]).toEqual({ bucket: "> 1d", count: 5 });

    expect(shapeWaterfallAvg(null)).toEqual({
      edge_processing: null,
      origin_wait: null,
      origin_download: null,
      client_download: null,
    });

    const wf = shapeWaterfallAvg({
      edge_processing: 1.234,
      origin_wait: 24.567,
      origin_download: 8.9,
      client_download: 3.456,
    });
    expect(wf).toEqual({
      edge_processing: 1.23,
      origin_wait: 24.57,
      origin_download: 8.9,
      client_download: 3.46,
    });

    const scatter = shapePerfScatterRows([{ origin_ms: 12.345, edge_ms: 4.567, cache: "MISS" }]);
    expect(scatter).toEqual([{ origin: 12.35, edge: 4.57, cache: "MISS" }]);
  });

  it("uses perf_top_urls, perf_top_asns, and perf_ttl_dist rollups when unfiltered and dispatches /api/performance/aggregates", async () => {
    const tryRollup = vi.fn(async (name: string) => {
      if (name === "perf_top_urls") {
        return [{ url: "/fast", req_count: 100, avg_ms: 4.2, p50_ms: 3.0, p95_ms: 9.0, p99_ms: 15.0 }];
      }
      if (name === "perf_top_asns") {
        return [{ asn: "13335", req_count: 90, avg_ms: 5.1, p50_ms: 4.0, p95_ms: 10.0, p99_ms: 18.0 }];
      }
      if (name === "perf_ttl_dist") {
        return [{ bucket: "1m - 1h", count: 190 }];
      }
      return null;
    });

    setPerformanceEngineClient({
      getAvailableColumns: vi.fn().mockResolvedValue(new Set(["elapsed", "ttfb", "ottfb", "ottlb", "cache", "ttl", "url", "asn"])),
      tryRollup,
      query: vi.fn().mockResolvedValue([
        {
          total_requests: 1,
          first_byte_requests: 1,
          last_byte_requests: 1,
          edge_processing_sum: 2.0,
          origin_wait_sum: 10.0,
          origin_download_sum: 5.0,
          client_download_sum: 1.5,
          origin_ms: 10.0,
          edge_ms: 2.0,
          cache: "HIT",
        },
      ]),
    });

    const agg = await executePerformanceAggregates({
      start_time: "2026-06-15T00:00:00Z",
      end_time: "2026-06-15T01:00:00Z",
    });
    expect(agg._approx).toBe(true);
    expect(agg.top_urls?.[0]?.url).toBe("/fast");
    expect(agg.top_asns?.[0]?.asn).toBe(13335);
    expect(agg.ttl_dist?.[0]?.bucket).toBe("1m - 1h");
    expect(agg.waterfall?.avg?.origin_wait).toBe(10);

    const req = new Request("https://example.test/api/performance/aggregates", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        start_time: "2026-06-15T00:00:00Z",
        end_time: "2026-06-15T01:00:00Z",
        sections: ["waterfall"],
      }),
    });
    const res = await handlePerformanceRequest(req);
    expect(res).not.toBeNull();
    const json = await res!.json();
    expect(json).toHaveProperty("waterfall");
    expect(json).toHaveProperty("scatter");

    const other = await handlePerformanceRequest(new Request("https://example.test/api/other"));
    expect(other).toBeNull();
  });

  it("sets both origin_wait and origin_download to 0 when ottfb is NULL even if ottlb is populated", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, ottlb, cache, url, asn, ttl)
        VALUES ('wf-null-ottfb', 1700000000000, epoch_ms(1700000000000), 100000, 0.025, NULL, 60000, 'HIT', '/cached', 15169, 300)
      `);
      const res = await handlePerformanceRequest(
        new Request("https://example.test/api/performance/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["waterfall"],
          }),
        }),
      );
      const data = await res!.json();
      expect(data.waterfall.avg).toEqual({
        edge_processing: 25,
        origin_wait: 0,
        origin_download: 0,
        client_download: 75,
      });
    } finally {
      await engine.reset();
    }
  });

  it.each([
    ["missing MISS", "('MISS', NULL, NULL)", ["waterfall"]],
    ["unknown cache", "(NULL, NULL, NULL)", ["waterfall"]],
    ["missing MISS-CLUSTER with TTL", "('MISS-CLUSTER', NULL, NULL), ('HIT-REFRESH', NULL, NULL)", ["waterfall", "ttl_dist"]],
  ])("does not report missing origin timing as zero for %s", async (_name, rows, sections) => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, ottlb, cache, ttl)
        SELECT 'wf-missing', 1700000000000, epoch_ms(1700000000000), 100000, 0.075,
          ottfb, ottlb, cache, 300 FROM (VALUES ${rows}) AS input(cache, ottfb, ottlb)
      `);
      const res = await handlePerformanceRequest(
        new Request("https://example.test/api/performance/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections,
          }),
        }),
      );
      const data = await res!.json();
      expect(data.waterfall.avg.origin_wait).toBeNull();
      expect(data.waterfall.avg.edge_processing).toBeNull();
      expect(data.waterfall.avg.origin_download).toBeNull();
      expect(data.waterfall.first_byte_requests).toBe(0);
      expect(data.waterfall.total_requests).toBeGreaterThan(0);
      if (sections.includes("ttl_dist")) {
        expect(data.ttl_dist).toEqual([{ bucket: "1m - 1h", count: 2 }]);
      }
    } finally {
      await engine.reset();
    }
  });

  it("uses a captured zero origin first-byte time in the MISS waterfall", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, ottlb, cache)
        VALUES ('wf-zero', 1700000000000, epoch_ms(1700000000000), 100000, 0.075, 0, 60000, 'MISS')
      `);
      const res = await handlePerformanceRequest(
        new Request("https://example.test/api/performance/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["waterfall"],
          }),
        }),
      );
      const data = await res!.json();
      expect(data.waterfall.avg).toMatchObject({
        origin_wait: 0,
        origin_download: 60,
      });
    } finally {
      await engine.reset();
    }
  });

  it("averages known origin timing across chunks without losing captured zero", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, ottlb, cache)
        VALUES ('wf-chunks', 1700000000000, epoch_ms(1700000000000), 100000, 0.075, NULL, NULL, 'MISS')
      `);
      const request = {
        start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", sections: ["waterfall" as const],
      };
      const mixed = await executePerformanceAggregatesChunked(request, async (onChunk) => {
        await onChunk(engine.readContext());
        await engine.reset();
        await engine.executeSql(`
          INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, ottlb, cache)
          VALUES ('wf-chunks', 1700000000000, epoch_ms(1700000000000), 100000, 0.075, 0, 60000, 'MISS')
        `);
        await onChunk(engine.readContext());
      });
      expect(mixed.waterfall).toMatchObject({
        avg: { origin_wait: 0, origin_download: 60 }, total_requests: 2, first_byte_requests: 1, last_byte_requests: 1,
      });
      const measured = await executePerformanceAggregatesChunked(request, async (onChunk) => {
        await onChunk(engine.readContext());
      });
      expect(measured.waterfall?.avg).toMatchObject({ origin_wait: 0, origin_download: 60 });
    } finally {
      await engine.reset();
    }
  });

  const COVERAGE_ROWS = [
    ["MISS-CLUSTER", 0.075, "NULL", "NULL"],
    ["MISS", 0.075, 10000, 60000],
    ["HIT-CLUSTER", 0.025, "NULL", "NULL"],
    ["HIT-SYNTH", 0.005, "NULL", "NULL"],
    ["MISS", 0.075, 20000, "NULL"],
    ["HIT-REFRESH", 0.03, "NULL", "NULL"],
  ] as const;
  const COVERAGE_WATERFALL = {
    avg: { edge_processing: 37.5, origin_wait: 7.5, origin_download: 16.67, client_download: 65 },
    total_requests: 6,
    first_byte_requests: 4,
    last_byte_requests: 3,
  };
  const insertCoverageRows = (engine: ReturnType<typeof getDuckDBEngine>, rows: readonly (typeof COVERAGE_ROWS)[number][]) =>
    engine.executeSql(`
      INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, ottlb, cache, ttl)
      VALUES ${rows.map(([cache, ttfb, ottfb, ottlb], i) =>
        `('wf-coverage', ${1700000000000 + i}, epoch_ms(${1700000000000 + i}), 100000, ${ttfb}, ${ottfb}, ${ottlb}, '${cache}', 300)`,
      ).join(", ")}
    `);

  it.each([
    ["the waterfall query", ["waterfall"]],
    ["the consolidated scan", ["waterfall", "ttl_dist"]],
  ] as const)("averages each waterfall component over rows with known origin timing in %s", async (_name, sections) => {
    const engine = getDuckDBEngine();
    try {
      await insertCoverageRows(engine, COVERAGE_ROWS);
      const data = await executePerformanceAggregates({
        start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", sections: [...sections],
      }, engine.readContext());
      expect(data.waterfall).toMatchObject(COVERAGE_WATERFALL);
      expect(data.waterfall?.timeseries).toBeDefined();
    } finally {
      await engine.reset();
    }
  });

  it("averages each waterfall component over rows with known origin timing across chunks", async () => {
    const engine = getDuckDBEngine();
    try {
      const data = await executePerformanceAggregatesChunked({
        start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", sections: ["waterfall"],
      }, async (onChunk) => {
        await insertCoverageRows(engine, COVERAGE_ROWS.slice(0, 3));
        await onChunk(engine.readContext());
        await engine.reset();
        await insertCoverageRows(engine, COVERAGE_ROWS.slice(3));
        await onChunk(engine.readContext());
      });
      expect(data.waterfall).toMatchObject(COVERAGE_WATERFALL);
      expect(data.waterfall?.timeseries).toBeDefined();
    } finally {
      await engine.reset();
    }
  });

  it("consolidates multiple SQL aggregate sections into a single DuckDB GROUPING SETS scan", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, ottfb, ottlb, cache, url, asn, ttl)
        SELECT 'perf-consolidate', 1700000000000 + i, epoch_ms(1700000000000 + i),
          100000, 0.02, 10000, 15000, 'HIT', '/consolidated', 15169, 300 FROM range(12) rows(i)
      `);
      const read = engine.readContext();
      const spy = vi.spyOn(read, "querySql");
      const data = await executePerformanceAggregates(
        {
          start_time: "2023-11-14T22:00:00Z",
          end_time: "2023-11-14T23:00:00Z",
          filters: { cache: { mode: "include", values: ["HIT"] } },
          sections: ["top_urls", "top_asns", "ttl_dist", "waterfall"],
        },
        read,
      );
      const fromLogsCalls = spy.mock.calls.filter(([sql]) => String(sql).includes("GROUPING SETS"));
      const aggCalls = spy.mock.calls.filter(([sql]) => !String(sql).startsWith("DESCRIBE"));
      expect(fromLogsCalls.length).toBe(1);
      expect(aggCalls.length).toBe(1);
      expect(data.scatter).toEqual([]);
      expect(data.top_urls?.[0]).toMatchObject({ url: "/consolidated", requests: 12, avg: 100 });
      expect(data.top_asns?.[0]).toMatchObject({ asn: 15169, requests: 12, avg: 100 });
      expect(data.ttl_dist?.[0]).toMatchObject({ bucket: "1m - 1h", count: 12 });
      expect(data.waterfall?.avg).toMatchObject({ edge_processing: 10, origin_wait: 10 });
    } finally {
      vi.restoreAllMocks();
      await engine.reset();
    }
  });

  it("ranks a URL that qualifies across chunks beyond 200k distinct URLs", async () => {
    const engine = getDuckDBEngine();
    try {
      const result = await executePerformanceAggregatesChunked({ sections: ["top_urls"] }, async visit => {
        await visit(budgetedRead(engine, `SELECT '/' || i AS url, 100000 AS elapsed, 15169 AS asn FROM range(200001) t(i)`));
        await visit(budgetedRead(engine, `SELECT '/200000' AS url, 40000 AS elapsed, 15169 AS asn FROM range(5)`));
      });
      expect(result.top_urls).toMatchObject([{ url: "/200000", requests: 6, avg: 50 }]);
      expect(result.top_asns).toMatchObject([{ asn: 15169, requests: 200006 }]);
    } finally {
      await engine.reset();
    }
  });

  it("does not inflate chunked ASN or URL p99 toward a single 10s outlier across chunks", async () => {
    const engine = getDuckDBEngine();
    try {
      const data = await executePerformanceAggregatesChunked(
        {
          start_time: "2023-11-14T22:00:00Z",
          end_time: "2023-11-14T23:00:00Z",
          sections: ["top_urls", "top_asns"],
          sort_by: "p99",
        },
        async (onChunk) => {
          // Chunk 1: ASN 25180 has 20 outliers in one burst hour out of 1800 reqs (1.11% of chunk -> 54 weight at 10.1s in TDigest)
          await engine.executeSql(`
            INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
            SELECT 'perf-outlier-1', 1700000000000 + i, epoch_ms(1700000000000 + i),
              CASE WHEN i < 20 THEN 10100000 ELSE 80000 END, 0.02, '/fast', 25180, 'HIT' FROM range(1800) rows(i)
          `);
          await engine.executeSql(`
            INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
            SELECT 'perf-outlier-1', 1700000005000 + i, epoch_ms(1700000005000 + i),
              CASE WHEN i < 5 THEN 160000 ELSE 80000 END, 0.02, '/med', 15169, 'HIT' FROM range(200) rows(i)
          `);
          await onChunk(engine.readContext());
          await engine.reset();
          // Chunk 2: remaining 2000 requests at 80ms bring overall 25180 outlier rate to 0.53% (true p99 = 80ms)
          await engine.executeSql(`
            INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
            SELECT 'perf-outlier-2', 1700000100000 + i, epoch_ms(1700000100000 + i),
              80000, 0.02, '/fast', 25180, 'HIT' FROM range(2000) rows(i)
          `);
          await engine.executeSql(`
            INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
            SELECT 'perf-outlier-2', 1700000105000 + i, epoch_ms(1700000105000 + i),
              CASE WHEN i < 5 THEN 160000 ELSE 80000 END, 0.02, '/med', 15169, 'HIT' FROM range(200) rows(i)
          `);
          await onChunk(engine.readContext());
        },
      );
      expect(data.top_asns?.map((r) => r.asn)).toEqual([15169, 25180]);
      const asn25180 = data.top_asns!.find((r) => r.asn === 25180)!;
      const asn15169 = data.top_asns!.find((r) => r.asn === 15169)!;
      expect(asn15169.p99).toBeGreaterThanOrEqual(150);
      expect(asn25180.p99).toBeLessThan(100);
    } finally {
      await engine.reset();
    }
  });

  it("ranks top_urls and top_asns by p50 descending by default when sort_by is omitted", async () => {
    const engine = getDuckDBEngine();
    try {
      const data = await executePerformanceAggregatesChunked(
        {
          start_time: "2023-11-14T22:00:00Z",
          end_time: "2023-11-14T23:00:00Z",
          sections: ["top_urls", "top_asns"],
        },
        async (onChunk) => {
          // /low-p50-high-p99 (ASN 111): 15 reqs @ 50ms, 5 reqs @ 2000ms (p50=50, p99=2000)
          // /high-p50 (ASN 222): 15 reqs @ 400ms, 5 reqs @ 450ms (p50=400, p99=450)
          await engine.executeSql(`
            INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
            SELECT 'perf-p50', 1700000000000 + i, epoch_ms(1700000000000 + i),
              CASE WHEN i < 15 THEN 50000 ELSE 2000000 END, 0.02, '/low-p50-high-p99', 111, 'HIT'
            FROM range(20) rows(i)
          `);
          await engine.executeSql(`
            INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
            SELECT 'perf-p50', 1700000010000 + i, epoch_ms(1700000010000 + i),
              CASE WHEN i < 15 THEN 400000 ELSE 450000 END, 0.02, '/high-p50', 222, 'HIT'
            FROM range(20) rows(i)
          `);
          await onChunk(engine.readContext());
        },
      );
      expect(data.top_urls?.map((r) => r.url)).toEqual(["/high-p50", "/low-p50-high-p99"]);
      expect(data.top_asns?.map((r) => Number(r.asn))).toEqual([222, 111]);

      const httpRes = await handlePerformanceRequest(
        new Request("https://example.test/api/performance/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["top_urls", "top_asns"],
          }),
        }),
        "/api/performance/aggregates",
        undefined,
        engine.readContext(),
      );
      const httpData = await httpRes!.json();
      expect(httpData.top_urls?.map((r: { url: string }) => r.url)).toEqual(["/high-p50", "/low-p50-high-p99"]);
      expect(httpData.top_asns?.map((r: { asn: number | string }) => Number(r.asn))).toEqual([222, 111]);

      // Relative range_token + quantized anchor must override unquantized start_time/end_time (row at 22:00:25 is excluded when anchor floors to 22:00:00Z for 1h -> [21:00:00Z, 22:00:00Z)).
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
        SELECT 'perf-anchor', 1699999225000 + i, epoch_ms(1699999225000 + i), 900000, 0.02, '/past-anchor', 333, 'HIT'
        FROM range(12) rows(i)
      `);
      const anchoredRes = await handlePerformanceRequest(
        new Request("https://example.test/api/performance/aggregates", {
          method: "POST",
          body: JSON.stringify({
            range_token: "1h",
            anchor: "2023-11-14T22:00:35Z",
            start_time: "2023-11-14T21:00:35.000Z",
            end_time: "2023-11-14T22:00:35.000Z",
            sections: ["top_urls"],
          }),
        }),
        "/api/performance/aggregates",
        undefined,
        engine.readContext(),
      );
      const anchoredData = await anchoredRes!.json();
      expect(anchoredData.top_urls).toEqual([]);
    } finally {
      await engine.reset();
    }
  });

  it("sets _approx: true in executePerformanceAggregatesChunked only when geometric-mean midpoint approximation runs", async () => {
    const engine = getDuckDBEngine();
    try {
      // Exact case: all samples for /exact have identical elapsed (cnt > 2, minUs === maxUs)
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
        SELECT 'exact', 1700000000000 + i, epoch_ms(1700000000000 + i), 100000, 0.02, '/exact', 111, 'HIT'
        FROM range(10) rows(i)
      `);
      const exactRes = await executePerformanceAggregatesChunked(
        {
          start_time: "2023-11-14T22:00:00Z",
          end_time: "2023-11-14T23:00:00Z",
          sections: ["top_urls"],
        },
        async (onChunk) => {
          await onChunk(engine.readContext());
        },
      );
      expect(exactRes._approx).toBe(false);

      // Approximate case: > 2 distinct elapsed values within the same log histogram bucket (minUs !== maxUs, cnt > 2)
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", elapsed, ttfb, url, asn, cache)
        SELECT 'approx', 1700000000000 + i, epoch_ms(1700000000000 + i), 100000 + i * 100, 0.02, '/approx', 222, 'HIT'
        FROM range(10) rows(i)
      `);
      const approxRes = await executePerformanceAggregatesChunked(
        {
          start_time: "2023-11-14T22:00:00Z",
          end_time: "2023-11-14T23:00:00Z",
          sections: ["top_urls"],
        },
        async (onChunk) => {
          await onChunk(engine.readContext());
        },
      );
      expect(approxRes._approx).toBe(true);
    } finally {
      await engine.reset();
    }
  });
});
