// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import { cacheNoOriginSql, cacheOutcomeInSql } from "./cache-state";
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
import { budgetedRead, fixtureSourceMarker, getDuckDBEngine, withFixtureCapture } from "./dashboard/test-fixtures";
import {
  buildOriginIpHealthSql,
  buildOriginPathBreakdownSql,
  buildOriginPopLatencySql,
  buildOriginShieldingAnalysisSql,
  buildOriginSlowUrlsSql,
  buildOriginStatusCodesSql,
  buildOriginSummarySql,
  buildOriginTimeseriesSql,
  enrichShieldingRouteWithPopDistance,
  handleOriginRequest,
  isPopLatencyElevated,
  originLatencyUsExpr,
  queryOriginAggregates,
  queryOriginAggregatesChunked,
  queryOriginIpHealthWithFallback,
  queryOriginSlowUrlsWithFallback,
  setOriginSqlExecutor,
  shapeOriginIpHealthRows,
  shapeOriginPathBreakdownRows,
  shapeOriginPopLatencyRows,
  shapeOriginSlowUrlsRows,
  shapeOriginStatusCodesRows,
  shapeOriginSummaryRow,
  shapeOriginTimeseriesRows,
  type OriginSqlExecutor,
} from "./origin";

describe("origin cloud-engine module (F18)", () => {
  const fields = ["cache", "ttfb", "ottfb", "ottlb", "url", "ost", "oip", "pop", "edge", "elapsed", "obytes"];
  beforeEach(() => {
    setOriginSqlExecutor(null);
  });

  it("keeps a slow URL that qualifies across chunks beyond 200k distinct URLs", async () => {
    const engine = getDuckDBEngine();
    const marker = fixtureSourceMarker(["url", "ottfb", "cache"]);
    try {
      const result = await queryOriginAggregatesChunked({
        sections: ["slow_urls"], slow_urls_min_requests: 3,
      }, async visit => {
        await visit(budgetedRead(engine, `
          SELECT '/' || i AS url, 32000 AS ottfb, 'MISS' AS cache, '${marker}' AS _fla_source_fields_v1
          FROM range(200001) t(i)`));
        await visit(budgetedRead(engine, `
          SELECT '/200000' AS url, 32000 AS ottfb, 'MISS' AS cache, '${marker}' AS _fla_source_fields_v1
          FROM range(2)`));
      });
      expect(result.slow_urls.rows).toEqual([{ url: "/200000", requests: 3, p50_ms: 32, p95_ms: 32, p99_ms: 32 }]);
    } finally {
      await engine.reset();
    }
  });

  it("keeps aggregate latency but hides leg attribution across an edge capture gap", async () => {
    const engine = getDuckDBEngine();
    const params = { sections: ["timeseries" as const], split_by_leg: true };
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, cache, ottfb, edge, _fla_source_fields_v1)
        VALUES ('a', 1700000000000, 'MISS', 4200, true, '${fixtureSourceMarker(["ottfb", "cache", "edge"])}'),
               ('b', 1700000000001, 'MISS', 5200, NULL, '${fixtureSourceMarker(["ottfb", "cache"])}')`);
      expect((await queryOriginAggregates({ ...params, split_by_leg: false })).timeseries.has_data).toBe(true);
      expect((await queryOriginAggregates(params)).timeseries.has_data).toBe(false);
      const chunked = await queryOriginAggregatesChunked(params, async read => read(engine.readContext()));
      expect(chunked.timeseries.series).toEqual([]);
    } finally {
      await engine.reset();
    }
  });

  it("rejects mixed origin capture before filtering out cache hits, not sparse measurements", async () => {
    const engine = getDuckDBEngine();
    const on = fixtureSourceMarker(["ottfb", "ottlb", "cache"]);
    const off = fixtureSourceMarker(["cache"]);
    const params = { sections: ["summary" as const] };
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, cache, ottfb, ottlb, _fla_source_fields_v1)
        VALUES ('a', 1700000000000, 'MISS', 4200, 5300, '${on}'),
               ('a', 1700000000001, 'HIT', NULL, NULL, '${on}')`);
      expect((await queryOriginAggregates(params)).summary.ottfb_p50_ms).toBe(4.2);
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, cache, _fla_source_fields_v1)
        VALUES ('b', 1700000000002, 'HIT', '${off}')`);
      expect((await queryOriginAggregates(params)).summary.has_data).toBe(false);
      const chunked = await queryOriginAggregatesChunked(params, async read => read(engine.readContext()));
      expect(chunked.summary.ottlb_p95_ms).toBeNull();
    } finally {
      await engine.reset();
    }
  });

  it("uses captured custom types for aggregates while another lease changes the global schema", async () => {
    const engine = getDuckDBEngine();
    const selected = engine.lease([{ id: "tenant", type: "string" }]);
    const other = engine.lease([{ id: "tenant", type: "number" }]);
    try {
      await selected.ingestFile("origin-selected", "origin-selected.parquet", parquetWriteBuffer({
        columnData: [
          { name: "_fla_source_fields_v1", type: "STRING", data: Array(2).fill(fixtureSourceMarker(fields)) },
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000000000), new Date(1700000000001)] },
          { name: "tenant", type: "STRING", data: ["selected", "selected"] },
          { name: "cache", type: "STRING", data: ["MISS", "MISS"] },
          { name: "ttfb", type: "DOUBLE", data: [0.02, 0.01] },
          { name: "edge", type: "BOOLEAN", data: [true, false] },
          { name: "rid", type: "STRING", data: ["edge-request", "shield-request"] },
          { name: "prid", type: "STRING", data: ["", "edge-request"] },
          { name: "pop", type: "STRING", data: ["IAD", "CHI"] },
          { name: "host", type: "STRING", data: ["origin.example.test", "origin.example.test"] },
        ],
      }));
      const read = selected.readContext();
      await other.ingestFile("origin-other", "origin-other.parquet", parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000000000)] },
          { name: "tenant", type: "DOUBLE", data: [1] },
        ],
      }));
      const response = await handleOriginRequest(new Request("https://example.test/api/origin/aggregates", {
        method: "POST",
        body: JSON.stringify({
          sections: ["summary"],
          custom_filters: { tenant: { mode: "include", values: ["selected"] } },
        }),
      }), undefined, undefined, read);
      const data = await response!.json();
      expect(data.summary).toMatchObject({ has_data: true, total_misses: 2 });
    } finally {
      selected.release();
      other.release();
      await engine.reset();
    }
  });

  it("honours raw-array and JSON-string filter payloads like the shared filter parser", async () => {
    const engine = withFixtureCapture(getDuckDBEngine(), fields);
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ttfb, url)
        VALUES ('origin-a', 1700000000000, epoch_ms(1700000000000), 'MISS', 0.02, '/a'),
               ('origin-b', 1700000000000, epoch_ms(1700000000000), 'MISS', 0.04, '/b'),
               ('origin-c', 1700000000000, epoch_ms(1700000000000), 'MISS', 0.04, '/b')
      `);
      const misses = async (filters: unknown) => {
        const response = await handleOriginRequest(
          new Request("https://example.test/api/origin/aggregates", {
            method: "POST",
            body: JSON.stringify({ sections: ["summary"], filters }),
          }),
        );
        return (await response!.json()).summary.total_misses;
      };
      expect(await misses({ url: ["/a"] })).toBe(1);
      expect(await misses(JSON.stringify({ url: { mode: "exclude", values: ["/a"] } }))).toBe(2);
    } finally {
      await engine.reset();
    }
  });

  it("preserves query-string URL filters with the default executor and request signal", async () => {
    const engine = withFixtureCapture(getDuckDBEngine(), fields);
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ttfb, url)
        VALUES ('origin-test', 1700000000000, epoch_ms(1700000000000), 'MISS', 0.02, '/a?b=1')
      `);
      const response = await handleOriginRequest(
        new Request("https://example.test/api/origin/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["summary", "slow_urls"],
            slow_urls_min_requests: 1,
            filters: { url: { mode: "include", values: ["/a?b=1"] } },
          }),
        }),
      );
      const data = await response!.json();
      expect(data.summary.has_data).toBe(true);
      expect(data.summary.ottfb_p50_ms).toBe(20);
      expect(data.slow_urls.rows[0].url).toBe("/a?b=1");
    } finally {
      await engine.reset();
    }
  });

  it("resolves originLatencyUsExpr across ottfb and ttfb combinations", () => {
    expect(originLatencyUsExpr(new Set(["ottfb", "ttfb"]))).toBe(
      'COALESCE("ottfb", "ttfb" * 1000000.0)',
    );
    expect(originLatencyUsExpr(new Set(["ottfb", "ttfb", "cache"]))).toContain(`WHEN NOT ${cacheNoOriginSql('"cache"')} THEN`);
    expect(originLatencyUsExpr(new Set(["ottfb"]))).toBe('"ottfb"');
    expect(originLatencyUsExpr(new Set(["ttfb"]))).toBe('"ttfb" * 1000000.0');
    expect(originLatencyUsExpr(new Set(), null)).toBeNull();
  });

  it.each([true, false])("buckets epoch milliseconds as core UTC TIMESTAMP with timestamp column present=%s", async (hasTimestamp) => {
    const engine = withFixtureCapture(getDuckDBEngine(), fields);
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ttfb)
        VALUES ('origin-utc', 1700000000000, epoch_ms(1700000000000), 'MISS', 0.02)
      `);
      const cols = new Set(["ts_ms", "ttfb"]);
      if (hasTimestamp) cols.add("timestamp");
      const sql = buildOriginTimeseriesSql("requests", "TRUE", cols, {
        bucketMinutes: 5, percentile: "p50",
      });
      const rows = await engine.executeSql(`
        SELECT typeof(ts) AS bucket_type, epoch_ms(ts) AS bucket_ms, value FROM (${sql})
      `);
      expect(rows).toEqual([{
        bucket_type: "TIMESTAMP", bucket_ms: Date.parse("2023-11-14T22:10:00Z"), value: 20,
      }]);
    } finally {
      await engine.reset();
    }
  });

  it("builds SQL for summary, timeseries, slow_urls, status_codes, path_breakdown, pop_latency, ip_health, shielding, and drilldown", () => {
    const cols = new Set([
      "timestamp",
      "cache",
      "ottfb",
      "ttfb",
      "ottlb",
      "elapsed",
      "ost",
      "obytes",
      "url",
      "edge",
      "pop",
      "oip",
      "host",
      "rid",
      "prid",
    ]);

    const summarySql = buildOriginSummarySql("requests", "TRUE", cols);
    expect(summarySql).toContain(cacheOutcomeInSql('"cache"', ["miss"]));
    expect(summarySql).toContain(cacheOutcomeInSql('"cache"', ["pass"]));
    expect(summarySql).toContain("QUANTILE_CONT");

    const tsSql = buildOriginTimeseriesSql("requests", "TRUE", cols, {
      metric: "ttfb",
      percentile: "p95",
      bucketMinutes: 5,
      splitByLeg: true,
    });
    expect(tsSql).toContain("time_bucket");
    expect(tsSql).toContain('"edge"');

    const slowSql = buildOriginSlowUrlsSql("requests", "TRUE", cols, 10, 20);
    expect(slowSql).toContain("HAVING COUNT(*) >= 10");
    expect(slowSql).toContain("SEMI JOIN qualified");

    const statusSql = buildOriginStatusCodesSql("requests", "TRUE", cols);
    expect(statusSql).toContain('WHEN "ost" BETWEEN 100 AND 599');

    const pathSql = buildOriginPathBreakdownSql("requests", "TRUE", cols);
    expect(pathSql).toContain('GROUP BY "edge"');

    const popSql = buildOriginPopLatencySql("requests", "TRUE", cols, 30);
    expect(popSql).toContain('GROUP BY "pop"');

    const ipSql = buildOriginIpHealthSql("requests", "TRUE", cols, 30, 10);
    expect(ipSql).toContain('GROUP BY "oip"');
    expect(ipSql).toContain("HAVING COUNT(*) >= 10");

    const shieldSql = buildOriginShieldingAnalysisSql("requests", "TRUE", "TRUE", 50);
    expect(shieldSql).toContain('INNER JOIN shield_logs s ON s."prid" = e."rid"');
  });

  it("shapes summary, timeseries, status_codes, path_breakdown, pop_latency (1.5x median), and ip_health rows", () => {
    expect(shapeOriginSummaryRow(null).has_data).toBe(false);
    const summary = shapeOriginSummaryRow({
      total_misses: 120,
      total_passes: 30,
      ottfb_p50_ms: 15.234,
      ottfb_p75_ms: 25.1,
      ottfb_p95_ms: 60.789,
      ottfb_p99_ms: 110.5,
      ottlb_p50_ms: 20.0,
      ottlb_p95_ms: 80.0,
      cdn_overhead_p50_ms: 2.5,
      origin_error_rate: 0.025,
      obytes_p50: 4096,
    });
    expect(summary.has_data).toBe(true);
    expect(summary.ottfb_p50_ms).toBe(15.23);
    expect(summary.ottfb_p95_ms).toBe(60.79);

    const ts = shapeOriginTimeseriesRows(
      [{ ts: "2026-06-15T00:00:00.000Z", miss_count: 40, value: 32.456, edge: true }],
      true,
    );
    expect(ts.has_data).toBe(true);
    expect(ts.series[0]?.value).toBe(32.46);
    expect(ts.series[0]?.edge).toBe(true);

    const status = shapeOriginStatusCodesRows([
      { status: 200, count: 80 },
      { status: 503, count: 20 },
    ]);
    expect(status.rows[1]?.pct).toBe(20);

    const path = shapeOriginPathBreakdownRows([
      { edge: true, requests: 100, p50_ms: 12, p95_ms: 30 },
      { edge: false, requests: 40, p50_ms: 8, p95_ms: 18 },
    ]);
    expect(path.shielding_detected).toBe(true);

    expect(isPopLatencyElevated(30.0, 20.0, 1.5)).toBe(false);
    expect(isPopLatencyElevated(30.1, 20.0, 1.5)).toBe(true);

    const popEmpty = shapeOriginPopLatencyRows([], { requiresGroupC: true });
    expect(popEmpty.requires_group_c).toBe(true);
    expect(popEmpty.median_p95_ms).toBe(0);

    const popLat = shapeOriginPopLatencyRows([
      { pop: "SJC", requests: 100, p50_ms: 10, p95_ms: 20 },
      { pop: "IAD", requests: 100, p50_ms: 11, p95_ms: 20 },
      { pop: "SYD", requests: 50, p50_ms: 25, p95_ms: 45 },
    ]);
    expect(popLat.median_p95_ms).toBe(20);
    expect(popLat.rows.find((r) => r.pop === "SYD")?.elevated).toBe(true);
    expect(popLat.rows.find((r) => r.pop === "SJC")?.elevated).toBe(false);

    const ipHealth = shapeOriginIpHealthRows([
      { oip: "203.0.113.10", requests: 55, p50_ms: 14.2, p95_ms: 39.8, error_pct: 3.6 },
    ]);
    expect(ipHealth.rows[0]?.oip).toBe("203.0.113.10");

    const slow = shapeOriginSlowUrlsRows([
      { url: "/api/v1/report", requests: 25, p50_ms: 120.4, p95_ms: 450.8, p99_ms: 890.1 },
    ]);
    expect(slow.rows[0]?.p95_ms).toBe(450.8);
  });

  it("enforces min_requests strictly without falling back to 1 when primary query returns empty", async () => {
    const queries: string[] = [];
    const executor: OriginSqlExecutor = {
      query: vi.fn(async (sql: string) => {
        queries.push(sql);
        return [];
      }),
    };
    const cols = new Set(["url", "ottfb", "oip", "ost"]);

    const slowRes = await queryOriginSlowUrlsWithFallback(executor, "requests", "TRUE", cols, 50, 20);
    expect(slowRes).toEqual({ has_data: false, rows: [] });
    expect(queries[0]).toContain("HAVING COUNT(*) >= 50");

    const ipRes = await queryOriginIpHealthWithFallback(executor, "requests", "TRUE", cols, 30, 10);
    expect(ipRes).toEqual({ has_data: false, rows: [] });
    expect(queries[1]).toContain("HAVING COUNT(*) >= 10");
    expect(queries.length).toBe(2);
  });

  it("sorts ip_health by p95_ms DESC, counts MISS% in timeseries.miss_count, aligns drilldown dimensions/AVG(obytes), and sets median_p95_ms=0 on empty pop_latency", async () => {
    const engine = withFixtureCapture(getDuckDBEngine(), fields);
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ottfb, ost, oip, url, host, pop, edge, proto, server_region, obytes)
        VALUES
          ('op', 1700000000000, epoch_ms(1700000000000), 'MISS', 80000, 200, '203.0.113.10', '/slow', 'h1', 'IAD', FALSE, 'HTTP/2', 'us-east', 1000),
          ('op', 1700000001000, epoch_ms(1700000001000), 'PASS', 20000, 503, '203.0.113.20', '/err', 'h1', 'SJC', TRUE, 'HTTP/3', 'us-west', 3000)
      `);
      const aggRes = await handleOriginRequest(
        new Request("https://example.test/api/origin/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["timeseries"],
          }),
        }),
      );
      const agg = await aggRes!.json();
      expect(agg.timeseries.series[0].miss_count).toBe(1);

      const ipRes = await queryOriginIpHealthWithFallback(
        {
          query: (sql, signal) => engine.executeSql(sql, [], signal),
          getColumns: async () => new Set(["ottfb", "ost", "oip"]),
        },
        "requests",
        "TRUE",
        new Set(["ottfb", "ost", "oip"]),
        30,
        1,
      );
      expect(ipRes.rows.map((r) => r.oip)).toEqual(["203.0.113.10", "203.0.113.20"]);
    } finally {
      await engine.reset();
    }
  });

  it("enriches shielding routes with great-circle POP distance and anomaly eligibility", () => {
    const route = enrichShieldingRouteWithPopDistance({
      edge_pop: "SJC",
      shield_pop: "IAD",
      requests: 100,
      p50_ms: 180,
      p95_ms: 260,
      p99_ms: 350,
    });
    expect(route.distance_km).not.toBeNull();
    expect(route.distance_km!).toBeGreaterThan(3800);
    expect(route.anomaly_eligible).toBe(true);
    expect(route.anomaly_static).toBe(true);
  });

  it("ranks many distinct URLs, origin IPs and hosts with exact percentiles inside DuckDB's memory", async () => {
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
        '${fixtureSourceMarker(fields)}' AS _fla_source_fields_v1,
        '/u/' || (i % 20000)::VARCHAR AS url, '10.' || (i % 20000)::VARCHAR AS oip, 'h' || (i % 20000)::VARCHAR || '.example' AS host,
        ((i % 20000) * 37 % 1000 + (i // 20000) * (i // 20000) * 500)::DOUBLE * 1000 AS ottfb, 0.01::DOUBLE AS ttfb,
        ((i % 20000) * 37 % 1000 + 2000)::DOUBLE * 1000 AS ottlb, 3000000::BIGINT AS elapsed, 'MISS' AS cache,
        200::BIGINT AS ost, 1000::BIGINT AS obytes, i % 2 = 0 AS edge, 'POP' || (i % 50)::VARCHAR AS pop
        FROM range(120000) rows(i)`);
      const heap = db.mod.HEAPU8.byteLength;
      const query = async (sql: string) => conn.query(sql).toArray().map((row) => Object.fromEntries(
        Object.entries({ ...row }).map(([key, value]) => [key, typeof value === "bigint" ? Number(value) : value])));
      const read = {
        assertCurrent: () => undefined, getCustomColumnTypes: () => new Map(), executeSql: query,
      } as unknown as Parameters<typeof handleOriginRequest>[3];
      const post = async (route: string, body: Record<string, unknown>) => (await handleOriginRequest(
        new Request(`http://localhost/api/origin/${route}`, { method: "POST", body: JSON.stringify({
          start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", ...body,
        }) }), undefined, undefined, read))!.json();
      const data = await post("aggregates", {
        sections: ["summary", "timeseries", "slow_urls", "path_breakdown", "pop_latency", "ip_health"],
        slow_urls_min_requests: 5, min_requests: 1, ip_health_limit: 20, timeseries_percentile: "p99",
      });
      // Approximate per-group digests took ~1 GB of WASM heap here, outside DuckDB's memory limit.
      expect(db.mod.HEAPU8.byteLength - heap).toBeLessThan(64 * 1024 * 1024);
      expect(data.slow_urls.rows).toHaveLength(20);
      expect(data.slow_urls.rows[0]).toMatchObject({ requests: 6, p50_ms: 4249, p95_ms: 12374, p99_ms: 13274 });
      expect(data.ip_health.rows).toHaveLength(20);
      expect(data.summary).toMatchObject({ has_data: true, ottfb_p50_ms: 3749.5, ottfb_p75_ms: 8499.25, ottfb_p95_ms: 13199.05, ottfb_p99_ms: 13439.01 });
    } finally {
      conn.close();
      await db.reset();
    }
  }, 60_000);

  it("dispatches /api/origin/* routes via handleOriginRequest", async () => {
    const mockExecutor: OriginSqlExecutor = {
      tableName: "requests",
      getColumns: vi.fn(async () => new Set(["timestamp", ...fields, "_fla_source_fields_v1", "host", "rid", "prid"])),
      query: vi.fn(async (sql: string) =>
        sql.includes("GROUPING SETS")
          ? [
              {
                grouping_key: "summary",
                summary__total_misses: 10,
                summary__total_passes: 5,
                summary__ottfb_p50_ms: 12,
                summary__ottfb_p95_ms: 30,
              },
              {
                grouping_key: "pop_latency",
                __pop: "IAD",
                pop_latency__requests: 15,
                pop_latency__p50_ms: 12,
                pop_latency__p95_ms: 30,
              },
            ]
          : [
              {
                marker: fixtureSourceMarker(fields),
                total_misses: 10,
                total_passes: 5,
                ottfb_p50_ms: 12,
                ottfb_p95_ms: 30,
                ts: "2026-06-15T00:00:00Z",
                miss_count: 10,
                value: 25,
                url: "/item",
                requests: 15,
                p50_ms: 12,
                p95_ms: 30,
                p99_ms: 45,
                status: 200,
                count: 15,
                edge: true,
                pop: "IAD",
                oip: "192.0.2.1",
                error_pct: 0,
                edge_pop: "SJC",
                shield_pop: "IAD",
                dim_key: "origin.example.com",
                error_rate: 0,
                bytes: 2048,
              },
            ],
      ),
    };
    setOriginSqlExecutor(mockExecutor);

    const aggRes = await handleOriginRequest(
      new Request("https://example.test/api/origin/aggregates", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ sections: ["summary", "pop_latency"] }),
      }),
    );
    expect(aggRes?.status).toBe(200);
    const aggData = await aggRes!.json();
    expect(aggData.summary.has_data).toBe(true);
    expect(aggData.pop_latency.has_data).toBe(true);

    const fullAgg = await queryOriginAggregates({}, undefined, mockExecutor);
    expect(fullAgg.has_data).toBe(true);

    const unrelated = await handleOriginRequest(new Request("https://example.test/api/other"));
    expect(unrelated).toBeNull();
  });

  it("excludes empty-string URLs from slow_urls and counts only 500..599 in ip_health and drilldown", async () => {
    const engine = withFixtureCapture(getDuckDBEngine(), fields);
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ottfb, ost, oip, url, host)
        SELECT 'origin-parity', 1700000000000, epoch_ms(1700000000000), 'MISS', 50000, 200, '146.75.77.51', '/ok', 'example.test'
        FROM range(99)
      `);
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ottfb, ost, oip, url, host)
        VALUES ('origin-parity', 1700000000000, epoch_ms(1700000000000), 'MISS', 60000, 502, '146.75.77.51', '/err', 'example.test')
      `);
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ottfb, ost, oip, url, host)
        SELECT 'origin-parity', 1700000000000, epoch_ms(1700000000000), 'MISS', 900000, 601, '146.75.77.51', '', 'example.test'
        FROM range(10)
      `);
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ottfb, ost, oip, url, host)
        VALUES ('origin-parity', 1700000000000, epoch_ms(1700000000000), 'HIT', 5000, NULL, NULL, '/cached', 'example.test')
      `);

      const aggRes = await handleOriginRequest(
        new Request("https://example.test/api/origin/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["summary", "slow_urls", "ip_health", "status_codes"],
            slow_urls_min_requests: 1,
          }),
        }),
      );
      const agg = await aggRes!.json();

      // Empty-string URL must be excluded from slow_urls
      expect(agg.slow_urls.rows.map((r: { url: string }) => r.url)).not.toContain("");
      // 1 HTTP 502 out of 110 total rows with ost: 0.9% (NOT 11/110 = 10.0% from counting ost=601)
      expect(agg.summary.origin_error_rate).toBeCloseTo(1 / 110, 4);
      expect(agg.ip_health.rows[0].oip).toBe("146.75.77.51");
      expect(agg.ip_health.rows[0].error_pct).toBe(0.9);
      // NULL ost rows must be excluded from status_codes while out-of-range ost=601 maps to -1.
      expect(agg.status_codes.rows.map((r: { status: number; count: number }) => [r.status, r.count])).toEqual([
        [200, 99],
        [-1, 10],
        [502, 1],
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("excludes HIT/SYNTH rows with NULL ottfb from originLatencyUs fallback and origin summary", async () => {
    const engine = withFixtureCapture(getDuckDBEngine(), fields);
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ttfb, ottfb, url)
        VALUES
          ('origin-hit', 1700000000000, epoch_ms(1700000000000), 'HIT', 0.005, NULL, '/cached'),
          ('origin-hit', 1700000001000, epoch_ms(1700000001000), 'MISS', 0.080, 70000, '/origin')
      `);
      const res = await handleOriginRequest(
        new Request("https://example.test/api/origin/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["summary"],
          }),
        }),
      );
      const data = await res!.json();
      expect(data.summary.ottfb_p50_ms).toBe(70);
      expect(data.summary.total_misses).toBe(1);
    } finally {
      await engine.reset();
    }
  });

  it("ranks Slowest URLs at Origin by p50 descending instead of p95", async () => {
    const sql = buildOriginSlowUrlsSql("requests", "1=1", new Set(["url", "ottfb"]), 1, 20);
    expect(sql).toContain("ORDER BY p50_ms DESC");
    const engine = withFixtureCapture(getDuckDBEngine(), fields);
    try {
      // /high-p50: 15 rows @ 400ms, 5 rows @ 450ms -> p50=400, p95=450
      // /high-p95: 15 rows @ 50ms, 5 rows @ 900ms -> p50=50, p95=900
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ottfb, url)
        SELECT 'origin-p50', 1700000000000 + i, epoch_ms(1700000000000 + i), 'MISS',
          CASE WHEN i < 15 THEN 400000 ELSE 450000 END, '/high-p50'
        FROM range(20) rows(i)
      `);
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", cache, ottfb, url)
        SELECT 'origin-p50', 1700000010000 + i, epoch_ms(1700000010000 + i), 'MISS',
          CASE WHEN i < 15 THEN 50000 ELSE 900000 END, '/high-p95'
        FROM range(20) rows(i)
      `);
      const res = await handleOriginRequest(
        new Request("https://example.test/api/origin/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["slow_urls"],
            slow_urls_min_requests: 1,
          }),
        }),
      );
      const data = await res!.json();
      expect(data.slow_urls.rows.map((r: { url: string }) => r.url)).toEqual(["/high-p50", "/high-p95"]);
    } finally {
      await engine.reset();
    }
  });

  it("skips uncovered section SQL queries when source coverage rules them out while keeping requires_group_c", async () => {
    const engine = getDuckDBEngine();
    const marker = fixtureSourceMarker(["ost", "cache"]);
    const sqlLog: string[] = [];
    const recordingExecutor: OriginSqlExecutor = {
      tableName: "requests",
      getColumns: async (table) => {
        const rows = await engine.executeSql(`DESCRIBE SELECT * FROM ${table}`);
        return new Set(rows.map((r) => String(r.column_name ?? "")).filter(Boolean));
      },
      query: async (sql) => {
        sqlLog.push(sql);
        return engine.executeSql(sql);
      },
    };
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, cache, ost, _fla_source_fields_v1)
        VALUES ('cov', 1700000000000, 'MISS', 502, '${marker}')`);
      const out = await queryOriginAggregates(
        { sections: ["summary", "timeseries", "slow_urls", "status_codes", "pop_latency", "ip_health"] },
        undefined,
        recordingExecutor,
      );
      expect(out.status_codes.has_data).toBe(true);
      expect(out.summary.has_data).toBe(false);
      expect(out.pop_latency.requires_group_c).toBe(false);
      // Only _fla_source_fields_v1 coverage check + status_codes query should execute.
      expect(sqlLog).toHaveLength(2);
      expect(sqlLog[0]).toContain("_fla_source_fields_v1");
      expect(sqlLog[1]).toContain('"ost"');
    } finally {
      await engine.reset();
    }
  });
});
