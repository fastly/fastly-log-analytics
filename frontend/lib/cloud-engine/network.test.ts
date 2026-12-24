// @vitest-environment node
import { describe, expect, it, vi } from "vitest";

const settings = vi.hoisted(() => ({ off: new Set<string>() }));
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => ({ has: (id: string) => !settings.off.has(id) }) as unknown as Set<string>,
}));
import { parquetWriteBuffer } from "hyparquet-writer";
import {
  ALL_TABLE_FIELDS, createNodeBackend, DuckDBAnalyticalEngine as ParquetEngine, FIELD_DUCKDB_TYPES, type DuckDBReadContext,
} from "./dashboard/duckdb";
import { DuckDBAnalyticalEngine, fixtureSourceMarker } from "./dashboard/test-fixtures";
import {
  computeNetworkHealthScore,
  deduplicateMetroLeaderboard,
  emptyNetworkBundle,
  emptyNetworkHealth,
  emptyNetworkQuality,
  handleNetworkRequest,
  handleNetworkRequestChunked,
  NETWORK_SCAN_COLUMNS,
  networkScanColumns,
  normalizeProtocolBucket,
  pickWorstSignificant,
  queryNetworkBundle,
  queryNetworkHealth,
} from "./network";
import { POP_COORDINATES } from "./origin";
import { RETRANS_COUNTER_COLUMN } from "./dashboard/duckdb-bindings";
import { resetAsnNamesForTest, setAsnNamesForTest } from "./asn-names";
import * as ranges from "./range-loader";
import { handleCloudAnalyticalRequest } from "./adapter";

describe("Feature F21 — Network cloud-engine", () => {
  it("joins shield matches across files when neither side fits a materialized result", async () => {
    const engine = new ParquetEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, async query(sql, signal) {
        const table = await backend.query(sql, signal);
        if (table.numRows > 1 && table.schema?.fields?.some(field => field.name === "ottfb_us")) {
          throw new Error("The selective query exceeds the browser aggregate budget");
        }
        return table;
      } };
    } });
    const file = (edge: boolean, ids: string[], times: number[], statuses: number[]) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: ids.map(() => new Date("2026-11-05T12:00:00Z")) },
        { name: "edge", type: "BOOLEAN", data: ids.map(() => edge) },
        { name: edge ? "rid" : "prid", type: "STRING", data: ids },
        { name: "pop", type: "STRING", data: ids.map(() => edge ? "IAD" : "LHR") },
        { name: "ottfb", type: "DOUBLE", data: times },
        { name: "status", type: "INT32", data: statuses },
      ],
    });
    const load = vi.spyOn(ranges, "ensureCloudRange");
    try {
      await engine.ingestFile("shield", "shield.parquet", file(false, ["a", "a", "b", "c"], [10000, 30000, 20000, 5000], [503, 503, 200, 200]));
      await engine.ingestFile("edge", "edge.parquet", file(true, ["b", "c", "a"], [100000, 150000, 50000], [200, 404, 200]));
      load.mockResolvedValueOnce(engine.readContext(["shield"])).mockResolvedValueOnce(engine.readContext(["edge"]));
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({
          sections: ["shielding_analysis"], start_time: "2026-11-05T11:00:00Z", end_time: "2026-11-05T13:00:00Z",
          filters: { status: { mode: "include", values: ["200"] } },
        }),
      }));
      expect(await response?.json()).toMatchObject({
        shielding_analysis: { total_routes: 1, rows: [
          { edge_pop: "IAD", shield_pop: "LHR", requests: 3, p50_ms: 40, p95_ms: 76, p99_ms: 79.2 },
        ] },
      });
    } finally {
      load.mockRestore();
      await engine.reset();
    }
  });

  it.each(["raw", "chunked"])("keeps Worst ASN within the scored top N in %s health", async (path) => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, asn, tcp_rtt, status) VALUES
          ('a', 1700000100000, 64500, NULL, 200),
          ('a', 1700000101000, 64500, NULL, 200),
          ('a', 1700000102000, 64500, NULL, 200),
          ('a', 1700000103000, 64501, 10000, 200),
          ('a', 1700000104000, 64501, 10000, 200),
          ('a', 1700000105000, 64502, 10000, 503)`);
      const query = (top_n: number) => {
        const params = { engine, top_n, sections: ["summary", "leaderboard"] };
        return path === "raw" ? queryNetworkHealth(params)
          : handleNetworkRequestChunked("/api/network-health", params, (read) => read(engine.readContext()));
      };
      expect(await query(1)).toMatchObject({ summary: { global_health_score: null, worst_asn: null } });
      expect(await query(2)).toMatchObject({
        summary: { global_health_score: 100, worst_asn: { label: "AS64501", score: 100 } },
      });
    } finally {
      await engine.reset();
    }
  });

  it.each(["raw", "chunked"])("requires measured ASN scores and positive metro codes in %s health", async (path) => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, country, city, metro, asn, tcp_rtt, status) VALUES
          ('a', 1700000100000, 'US', 'Denver', NULL, 64500, NULL, 200),
          ('b', 1700000101000, 'US', 'Denver', 751, NULL, 10000, 200),
          ('c', 1700000102000, 'US', 'Ashburn', 0, 0, 20000, 200)`);
      const params = { engine, sections: ["summary", "leaderboard", "metro_leaderboard", "cities", "map_buckets"] };
      const health = path === "raw" ? await queryNetworkHealth(params)
        : await handleNetworkRequestChunked("/api/network-health", params, async (read) => {
          await read(engine.readContext());
        });
      expect(health).toMatchObject({
        has_data: true, has_metro: true,
        metro_leaderboard: [{ raw_city: "Denver", total_reqs: 1 }],
        summary: { global_health_score: null, worst_asn: null, avg_rtt_ms: 15 },
        leaderboard: [{ asn: 64500, health_score_now: null }],
      });
      expect(health).toHaveProperty("cities.length", 2);
    } finally {
      await engine.reset();
    }
  });

  it.each(["raw", "chunked"])("retains missing RTT separately from zero throughout a %s bundle", async (path) => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      const params = { engine, sections: ["summary", "leaderboard", "metro_leaderboard", "quality", "pop_health"] };
      const read = () => path === "raw" ? handleNetworkRequest("/api/network/bundle", params)
        : handleNetworkRequestChunked("/api/network/bundle", params, (chunk) => chunk(engine.readContext()));
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, country, city, metro, asn, pop, proto, tcp_rtt, status) VALUES
        ('a', 1700000100000, 'US', 'Denver', 751, 64500, 'DEN', 'HTTP/2', NULL, 200)`);
      const absent = { rtt_med_us: null, rtt_med_ms: null, health_score: null };
      expect(await read()).toMatchObject({
        network_health: {
          summary: { median_rtt_ms: null, p95_rtt_ms: null },
          by_country: [absent], leaderboard: [absent], metro_leaderboard: [absent],
        },
        network_quality: {
          summary: { avg_rtt_ms: null }, by_country: [], by_asn: [], countries: [],
          protocol_distribution: expect.arrayContaining([expect.objectContaining({ requests: 1, avg_rtt_ms: null })]),
        },
        pop_health: [{ p50_ms: null, p95_ms: null, baseline_p50_ms: null }],
      });
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, country, city, metro, asn, pop, proto, tcp_rtt, status) VALUES
        ('b', 1700000101000, 'US', 'Denver', 751, 64500, 'DEN', 'HTTP/2', 0, 200),
        ('c', 1700000102000, 'US', 'Denver', 751, 64500, 'DEN', 'H2', 20000, 200)`);
      expect(await read()).toMatchObject({
        network_quality: {
          summary: { avg_rtt_ms: 10 }, by_country: [{ rtt_ms: 10 }], by_asn: [{ rtt_ms: 10 }],
          protocol_distribution: expect.arrayContaining([expect.objectContaining({ requests: 3, avg_rtt_ms: 10 })]),
        },
      });
    } finally {
      await engine.reset();
    }
  });

  it("distinguishes missing RTT from a measured zero even when capture is currently disabled", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      settings.off = new Set(["client_rtt_us", "client_tcpi_rtt", "tcp_rtt", "tcpi_rtt"]);
      const params = { engine, sections: ["summary"] };
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, asn, status)
        VALUES ('a', 1700000100000, 64500, 200)`);
      expect((await queryNetworkHealth(params)).summary).toMatchObject({ avg_rtt_ms: null, global_health_score: null });
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, asn, status, tcp_rtt)
        VALUES ('b', 1700000101000, 64501, 200, 0)`);
      const health = await queryNetworkHealth(params);
      expect(health.missing_tcp_fields).toContain("client_rtt_us");
      expect(health.summary).toMatchObject({ avg_rtt_ms: 0, median_rtt_ms: 0, p95_rtt_ms: 0, global_health_score: 100 });
    } finally {
      settings.off.clear();
      await engine.reset();
    }
  });

  it("returns ISO-aligned ASN timeline buckets with actual native health scores", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, asn, tcp_rtt, status)
        SELECT 'native', 1700000100000 + i, 64500, 10000,
          CASE WHEN i >= 10 THEN 503 ELSE 200 END
        FROM range(12) AS rows(i)`);
      const data = await queryNetworkHealth({
        engine,
        bucket_seconds: 300,
        sections: ["summary", "heatmap", "buckets"],
      });
      expect(data.summary).toMatchObject({ global_health_score: 75, avg_rtt_ms: 10 });
      expect(data.buckets).toEqual(["2023-11-14T22:15:00.000Z"]);
      expect(data.heatmap).toEqual([
        expect.objectContaining({
          asn: 64500,
          label: "AS64500",
          total_reqs: 12,
          buckets: [
            expect.objectContaining({
              bucket: data.buckets[0],
              bucket_idx: 0,
              reqs: 12,
              health_score: 75,
            }),
          ],
        }),
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("names shielding inputs the log field settings leave off, and joins retained edge/shield requests", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, edge, rid, prid, pop, ttfb, country)
        VALUES ('native', 1700000100000, true, 'edge-request', NULL, 'IAD', 0.1, 'US'),
          ('native', 1700000100001, false, 'shield-request', 'edge-request', 'LHR', 0.04, 'GB')`);
      settings.off = new Set(["prid"]);
      const missing = await handleNetworkRequest("/api/network-health", { engine, sections: ["shielding_analysis"] });
      expect(missing).toHaveProperty("shielding_analysis.requires_fields", ["prid"]);
      settings.off = new Set();
      const edgeOnly = await handleNetworkRequest("/api/network-health", {
        engine, sections: ["shielding_analysis"], edge_only: true,
      } as never);
      expect(edgeOnly).toHaveProperty("shielding_analysis", {
        has_data: false,
        edge_only: true,
        rows: [],
        total_routes: 0,
        truncated: false,
      });
      const data = await handleNetworkRequest("/api/network-health", {
        engine, sections: ["shielding_analysis"], filters: { country: { mode: "include", values: ["US"] } },
      });
      expect(data).toHaveProperty("shielding_analysis.has_data", true);
      expect(data).toHaveProperty("shielding_analysis.rows", [
        expect.objectContaining({ edge_pop: "IAD", shield_pop: "LHR", requests: 1, p50_ms: 60 }),
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("joins edge and shield requests across retained Parquet files without exhausting DuckDB memory", async () => {
    const engine = new ParquetEngine();
    const rows = 10_000;
    const rid = (i: number) => i.toString(16).padStart(8, "0").repeat(4);
    const lease = engine.lease([]);
    try {
      for (let file = 0; file < 4; file++) {
        const ids = Array.from({ length: rows }, (_, row) => file * rows + row + 1);
        await lease.ingestFile(`shield-${file}`, `shield-${file}.parquet`, parquetWriteBuffer({ columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: ids.map((i) => new Date(1700000000000 + i)) },
          { name: "edge", type: "BOOLEAN", data: ids.map((i) => i % 5 !== 0) },
          { name: "pop", type: "STRING", data: ids.map((i) => (i % 5 ? "IAD" : "LHR")) },
          { name: "ttfb", type: "DOUBLE", data: ids.map((i) => (i % 5 ? 0.1 : 0.04)) },
          { name: "rid", type: "STRING", data: ids.map(rid) },
          { name: "prid", type: "STRING", data: ids.map((i) => (i % 5 ? null : rid(i - 1))) },
        ] }), undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
      // The per-file view used to exhaust this scaled-down limit, as ~1M real rows exhausted the page's 256MB.
      await engine.executeSql("SET memory_limit = '16MB'");
      const data = await handleNetworkRequest("/api/network-health", {
        engine: lease.readContext(), sections: ["shielding_analysis"],
      });
      expect(data).toHaveProperty("shielding_analysis.rows", [
        expect.objectContaining({ edge_pop: "IAD", shield_pop: "LHR", requests: 8_000, p50_ms: 60 }),
      ]);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it("joins cross-POP edge and shield requests across separate POP-shard Parquet files", async () => {
    const engine = new ParquetEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile(
        "pop-chi",
        "pop-chi.parquet",
        parquetWriteBuffer({
          columnData: [
            { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000000000)] },
            { name: "edge", type: "BOOLEAN", data: [true] },
            { name: "pop", type: "STRING", data: ["CHI"] },
            { name: "ottfb", type: "INT64", data: [BigInt(120000)] },
            { name: "ttfb", type: "DOUBLE", data: [0.12] },
            { name: "rid", type: "STRING", data: ["r-cross-1"] },
            { name: "prid", type: "STRING", data: [null] },
          ],
        }),
        undefined,
        undefined,
        "request",
        { deferView: true },
      );
      await lease.ingestFile(
        "pop-iad",
        "pop-iad.parquet",
        parquetWriteBuffer({
          columnData: [
            { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000000010)] },
            { name: "edge", type: "BOOLEAN", data: [false] },
            { name: "pop", type: "STRING", data: ["IAD"] },
            { name: "ottfb", type: "INT64", data: [BigInt(95000)] },
            { name: "ttfb", type: "DOUBLE", data: [0.095] },
            { name: "rid", type: "STRING", data: ["s-cross-1"] },
            { name: "prid", type: "STRING", data: ["r-cross-1"] },
          ],
        }),
        undefined,
        undefined,
        "request",
        { deferView: true },
      );
      await lease.publishView();
      const data = await handleNetworkRequest("/api/network-health", {
        engine: lease.readContext(),
        sections: ["shielding_analysis"],
      });
      expect(data).toHaveProperty("shielding_analysis.has_data", true);
      expect(data).toHaveProperty("shielding_analysis.rows", [
        expect.objectContaining({ edge_pop: "CHI", shield_pop: "IAD", requests: 1, p50_ms: 25 }),
      ]);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it("reads only the columns a projected /network load fetches", async () => {
    const backend = await createNodeBackend();
    try {
      const physical = NETWORK_SCAN_COLUMNS.filter((column) => column !== "timestamp" && column !== "ts_ms");
      await backend.query(`CREATE TABLE requests AS SELECT ts_ms, epoch_ms(ts_ms)::TIMESTAMPTZ AS "timestamp",
        NULL::BIGINT AS "${RETRANS_COUNTER_COLUMN}",
        ${physical.map((column) => `NULL::${column === "_fla_source_fields_v1" ? "VARCHAR" : FIELD_DUCKDB_TYPES[column]} AS "${column}"`).join(", ")}
        FROM (VALUES (1700000100000::BIGINT), (1700000100001::BIGINT)) rows(ts_ms)`);
      await backend.query(`UPDATE requests SET edge = ts_ms = 1700000100000, rid = 'r' || ts_ms::VARCHAR,
        prid = CASE WHEN ts_ms = 1700000100001 THEN 'r1700000100000' END, pop = 'IAD', ttfb = 0.1, country = 'US',
        city = 'Ashburn', asn = 64500, tcp_rtt = 10000, status = 200, proto = 'HTTP/2'`);
      const sqls: string[] = [];
      const read = {
        executeSql: async (sql: string) => {
          sqls.push(sql);
          const result = await backend.query(sql) as unknown as { toArray(): Record<string, unknown>[] };
          return result.toArray().map((row) => Object.fromEntries(Object.entries({ ...row })
            .map(([key, value]) => [key, typeof value === "bigint" ? Number(value) : value])));
        },
        getPresentColumns: async () => new Set(ALL_TABLE_FIELDS),
        getCustomColumnTypes: () => new Map(),
      } as unknown as DuckDBReadContext;
      await backend.query("ALTER TABLE requests ALTER COLUMN metro TYPE VARCHAR");
      await backend.query("UPDATE requests SET metro = CASE WHEN ts_ms = 1700000100000 THEN 'junk' ELSE '501.5' END");
      const params = { engine: read, sections: ["metro_leaderboard", "cities", "map_buckets"] };
      for (const query of [
        () => queryNetworkHealth(params),
        () => handleNetworkRequestChunked("/api/network-health", params, (onChunk) => onChunk(read)),
      ]) {
        expect(await query()).toMatchObject({
          has_metro: false, metro_leaderboard: [],
          map_buckets: [{ cities: [{ metro_code: null, reqs: 2 }] }],
        });
      }
      const filters = { country: { mode: "include" as const, values: ["US"] } };
      const health = await handleNetworkRequest("/api/network-health", { engine: read, filters, map_asn: "64500" });
      expect(health).toHaveProperty("summary.total_requests", 2);
      expect(health).toHaveProperty("shielding_analysis.has_data", true);
      expect(await handleNetworkRequest("/api/network/bundle", { engine: read, filters }))
        .toHaveProperty("transport.has_transport_data", true);
      expect(sqls.length).toBeGreaterThan(8);
    } finally {
      await backend.dispose();
    }
  });

  it("runs only the requested sections, so the page's split requests never repeat the core scans", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const executed: string[] = [];
    const counted = new Proxy(engine, {
      get(target, property, receiver) {
        const value = Reflect.get(target, property, receiver);
        if (property !== "executeSql") return typeof value === "function" ? value.bind(target) : value;
        return (sql: string, ...rest: unknown[]) => {
          executed.push(sql);
          return (value as (...args: unknown[]) => unknown).call(target, sql, ...rest);
        };
      },
    });
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, edge, rid, prid, pop, ttfb, country, asn, tcp_rtt, status, proto)
        VALUES ('native', 1700000100000, true, 'edge-request', NULL, 'IAD', 0.1, 'US', 64500, 10000, 200, 'HTTP/2'),
               ('native', 1700000100001, false, 'shield-request', 'edge-request', 'LHR', 0.04, 'GB', 64500, 12000, 200, 'HTTP/2')`);

      const shielding = await handleNetworkRequest("/api/network-health", { engine: counted, sections: ["shielding_analysis"] });
      expect(shielding).toHaveProperty("shielding_analysis.has_data", true);
      expect(shielding).not.toHaveProperty("summary");
      expect(executed).toHaveLength(1);

      executed.length = 0;
      const transport = await handleNetworkRequest("/api/network/bundle", { engine: counted, sections: ["transport"] });
      expect(transport).toHaveProperty("transport.has_transport_data", true);
      expect(transport).toMatchObject({ health: null, quality: null, pop_health: null });
      expect(transport).toHaveProperty("transport.protocol_distribution", [
        { protocol: "HTTP/2", requests: 2, share_pct: 100 },
      ]);
      expect(executed).toHaveLength(1);

      executed.length = 0;
      const core = await handleNetworkRequest("/api/network-health", {
        engine: counted, sections: ["summary", "leaderboard", "metro_leaderboard", "heatmap", "buckets", "cities", "map_buckets"],
      });
      expect(core).toHaveProperty("summary.total_requests", 2);
      expect(core).not.toHaveProperty("by_pop");
      expect(executed).toHaveLength(2);

      executed.length = 0;
      const quality = await handleNetworkRequest("/api/network-quality", { engine: counted });
      expect(quality).toHaveProperty("summary.total_requests", 2);
      expect(executed).toHaveLength(2);
    } finally {
      await engine.reset();
    }
  });

  it("exposes native populated PoPs and health sections through page wire fields", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, ip, country, city, lat, lon, asn, pop, status, resp_bytes, cache, ttfb, tcp_rtt, proto)
        VALUES ('native', 1700000100000, '192.0.2.1', 'US', 'Denver', 39.74, -104.99, 64500, 'DEN', 200, 20000, 'HIT', 0.05, 10000, 'HTTP/2'),
          ('native', 1700000160000, '192.0.2.2', 'CA', 'Toronto', 43.65, -79.38, 64501, 'YYZ', 503, 10000, 'MISS', 0.1, NULL, 'HTTP/3')`);
      const bundle = await queryNetworkBundle({
        engine, bucket_seconds: 300, filters: { country: { mode: "include", values: ["US"] } },
      });
      expect(bundle.health.leaderboard[0]).toMatchObject({ asn: 64500, total_reqs: 1 });
      expect(bundle.health.summary).toMatchObject({
        worst_asn: { label: "AS64500", score: 100 },
        worst_country: { label: "United States", score: 100 },
      });
      expect(bundle.health.cities[0]).toMatchObject({ name: "Denver", lat: 39.74 });
      expect(bundle.health.map_buckets[0]).toMatchObject({ cities: [expect.objectContaining({ reqs: 1 })] });
      expect(bundle.health.heatmap[0]).toMatchObject({ buckets: [expect.objectContaining({ reqs: 1 })] });
      expect(bundle.transport).toMatchObject({ total_requests: 1, tcp_rtt_p50_ms: 10 });
      const pop = await handleNetworkRequest("/api/network/bundle", { engine, sections: ["pop_health"] }) as {
        pop_health: unknown[];
      };
      expect(pop.pop_health).toEqual(expect.arrayContaining([
        expect.objectContaining({
          pop: "DEN", bandwidth_bytes: 20000, cache_hit_rate: 100, cache_hits: 1, cache_cacheable: 1, p95_ttfb_ms: 50,
        }),
        expect.objectContaining({ pop: "YYZ", errors: 1, cache_hit_rate: 0, cache_hits: 0, cache_cacheable: 1, p50_rtt_us: null }),
      ]));
      const chunked = await handleNetworkRequestChunked("/api/network/bundle", { engine, sections: ["pop_health"] }, async (read) => {
        await read(engine.readContext());
      }) as { pop_health: unknown[] };
      expect(chunked.pop_health).toEqual(expect.arrayContaining([
        expect.objectContaining({ pop: "DEN", cache_hits: 1, cache_cacheable: 1 }),
        expect.objectContaining({ pop: "YYZ", cache_hits: 0, cache_cacheable: 1 }),
      ]));
    } finally {
      await engine.reset();
    }
  });

  it("computes composite network health score clamped to [0, 100]", () => {
    expect(computeNetworkHealthScore(10_000, 10_000, 0.0, 0.0)).toBe(100);
    expect(computeNetworkHealthScore(500_000, 10_000, 1.0, 100.0)).toBe(0);
    expect(
      computeNetworkHealthScore(100_000_000, 0, 0, 0, 0),
    ).toBeGreaterThanOrEqual(90);
    expect(
      computeNetworkHealthScore(0, 200_000, 0.2, 100_000, 50),
    ).toBeLessThanOrEqual(10);
  });

  it("chooses the worst significant geography deterministically on tied scores", () => {
    const rows = [
      { raw_id: "a", label: "Zulu", health_score: 40, reqs: 300 },
      { raw_id: "z", label: "Alpha", health_score: 40, reqs: 300 },
    ];
    const pick = (items: typeof rows) =>
      pickWorstSignificant(items, 600, (row) => row.label, (row) => row.raw_id);
    expect(pick(rows)).toEqual(rows[1]);
    expect(pick([...rows].reverse())).toEqual(rows[1]);

    const duplicateLabels = [
      { raw_id: "z", label: "Same", health_score: 40, reqs: 300 },
      { raw_id: "a", label: "Same", health_score: 40, reqs: 300 },
    ];
    expect(
      pickWorstSignificant(
        duplicateLabels,
        600,
        (row) => row.label,
        (row) => row.raw_id,
      ),
    ).toEqual(duplicateLabels[1]);
  });

  it.each([
    [["alpha", "Bravo"], "Bravo"],
    [["árbol", "zebra"], "árbol"],
  ] as const)("uses normalized code-point ordering for %j", (labels, expected) => {
    const rows = labels.map((label, index) => ({
      raw_id: 64500 + index,
      label,
      health_score: 40,
      reqs: 300,
    }));

    expect(
      pickWorstSignificant(
        rows,
        600,
        (row) => row.label,
        (row) => row.raw_id,
      )?.label,
    ).toBe(expected);
  });

  it("deduplicates metro leaderboard by (city, country) with request-weighted averages", () => {
    const deduped = deduplicateMetroLeaderboard([
      {
        city: "New York",
        country: "US",
        reqs: 100,
        health_score: 90,
        rtt_med_us: 20_000,
      },
      {
        city: "New York",
        country: "US",
        reqs: 300,
        health_score: 70,
        rtt_med_us: 40_000,
      },
      {
        city: "London",
        country: "GB",
        reqs: 50,
        health_score: 95,
        rtt_med_us: 15_000,
      },
    ]);
    expect(deduped).toHaveLength(2);
    expect(deduped[0].city).toBe("New York");
    expect(deduped[0].reqs).toBe(400);
    expect(deduped[0].health_score).toBe(75);
    expect(deduped[0].rtt_med_us).toBe(35_000);
  });

  it("does not weight missing metro RTT or scores as zero when merging city aliases", () => {
    const absent = { city: "Denver", country: "US", reqs: 9, rtt_med_us: null, health_score: null };
    const observed = { ...absent, city: "DENVER", reqs: 1, rtt_med_us: 10_000, health_score: 100 };
    expect(deduplicateMetroLeaderboard([absent, absent])).toMatchObject([{ health_score: null, rtt_med_us: null }]);
    expect(deduplicateMetroLeaderboard([observed, absent, { ...observed, rtt_med_us: 0 }]))
      .toMatchObject([{ reqs: 11, health_score: 100, rtt_med_us: 5000 }]);
  });

  it("queries network bundle, health, quality, and pop health against DuckDB", async () => {
    const engine = new DuckDBAnalyticalEngine();
    await engine.executeSql(
      `INSERT INTO requests (
        scoped_key, ts_ms, "timestamp", status, protocol, geo_country, geo_city,
        client_asn, as_name, fastly_pop, client_rtt_us, client_ploss, client_cwnd,
        client_tcpi_rtt, client_tcpi_rttvar, client_tcpi_delta_retrans, resp_body_size, time_elapsed_usec
      ) VALUES
        ('k1', 1700000000000, epoch_ms(1700000000000)::TIMESTAMPTZ, 200, 'HTTP/3', 'US', 'New York', 15169, 'Google', 'IAD', 15000, 0.001, 64, 15000, 2000, 0, 50000, 10000),
        ('k1', 1700000001000, epoch_ms(1700000001000)::TIMESTAMPTZ, 200, 'HTTP/2', 'US', 'New York', 15169, 'Google', 'IAD', 25000, 0.002, 48, 25000, 4000, 1, 60000, 12000),
        ('k1', 1700000002000, epoch_ms(1700000002000)::TIMESTAMPTZ, 503, 'HTTP/1.1', 'GB', 'London', 3356, 'Level3', 'LHR', 80000, 0.02, 32, 80000, 10000, 2, 10000, 50000)`,
    );

    const bundle = await queryNetworkBundle({ engine });
    expect(bundle.network_health.summary.total_requests).toBe(3);
    expect(bundle.network_health.by_country).toHaveLength(2);
    expect(bundle.network_health.has_metro).toBe(false);
    expect(bundle.network_health.metro_leaderboard).toEqual([]);
    expect(bundle.network_health.cities).toHaveLength(2);
    expect(
      bundle.network_quality.protocol_distribution.map((p) => p.protocol),
    ).toEqual(["HTTP/3", "HTTP/2", "HTTP/1.1", "HTTP/1.0", "Other"]);
    expect(bundle.pop_health).toHaveLength(2);

    const viaHandler = await handleNetworkRequest("/api/network/bundle", {
      engine,
    });
    expect(viaHandler).toHaveProperty("network_health");
    await engine.reset();
  });

  it("emits p95_rtt_us and p99_rtt_us on leaderboard and excludes AS0 and unknown '?' cities", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(
        `INSERT INTO requests (
          scoped_key, ts_ms, "timestamp", status, protocol, geo_country, geo_city,
          lat, lon, client_asn, as_name, fastly_pop, client_rtt_us, client_ploss, client_cwnd,
          client_tcpi_rtt, client_tcpi_rttvar, client_tcpi_delta_retrans, resp_body_size, time_elapsed_usec
        ) VALUES
          ('k1', 1700000000000, epoch_ms(1700000000000)::TIMESTAMPTZ, 200, 'HTTP/3', 'US', 'New York', 40.71, -74.01, 15169, 'Google', 'IAD', 15000, 0.001, 64, 15000, 2000, 0, 50000, 10000),
          ('k1', 1700000001000, epoch_ms(1700000001000)::TIMESTAMPTZ, 200, 'HTTP/2', 'US', 'New York', 40.71, -74.01, 15169, 'Google', 'IAD', 45000, 0.002, 48, 45000, 4000, 1, 60000, 12000),
          ('k1', 1700000002000, epoch_ms(1700000002000)::TIMESTAMPTZ, 200, 'HTTP/2', 'US', '?', 0, 0, 0, 'AS0', 'IAD', 30000, 0.0, 32, 30000, 3000, 0, 20000, 8000)`,
      );

      const bundle = await queryNetworkBundle({ engine });
      expect(bundle.network_health.leaderboard).toHaveLength(1);
      expect(bundle.network_health.leaderboard[0]).toMatchObject({
        asn: 15169,
        p95_rtt_us: expect.any(Number),
        p99_rtt_us: expect.any(Number),
      });
      expect(bundle.network_health.leaderboard[0].p95_rtt_us).toBeGreaterThan(15000);
      expect(bundle.network_health.leaderboard[0].p99_rtt_us).toBeGreaterThanOrEqual(
        Number(bundle.network_health.leaderboard[0].p95_rtt_us),
      );
      expect(bundle.network_health.by_asn.some((r) => r.asn === 0)).toBe(false);
      expect(bundle.network_health.heatmap.some((r) => r.asn === 0)).toBe(false);
      expect(bundle.network_quality.by_asn.some((r) => r.asn === 0)).toBe(false);
      expect(bundle.network_health.metro_leaderboard.some((r) => r.city === "?")).toBe(false);
      expect(bundle.network_health.cities.some((c) => c.name === "?")).toBe(false);
    } finally {
      await engine.reset();
    }
  });

  it("emits positive metro_code on map_buckets cities and handles absent or non-positive metro columns", async () => {
    expect(networkScanColumns("/api/network-health", { sections: ["buckets", "cities", "map_buckets"] })).toContain("metro");
    expect(networkScanColumns("/api/network-health", { sections: ["summary", "cities", "map_buckets"] })).toContain("metro");

    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, country, city, lat, lon, metro, tcp_rtt, status)
        VALUES
          ('native', 1700000100000, 'US', 'Denver', 39.74, -104.99, 751, 10000, 200),
          ('native', 1700000105000, 'US', 'Ashburn', 39.04, -77.49, 0, 12000, 200),
          ('native', 1700000110000, 'GB', 'London', 51.51, -0.13, NULL, 15000, 200)`);
      const health = await queryNetworkHealth({
        engine,
        bucket_seconds: 300,
        sections: ["buckets", "cities", "map_buckets"],
      });
      const bucket0 = health.map_buckets[0] as { cities: Record<string, unknown>[] };
      const byCity = new Map(
        bucket0.cities.map((c) => [
          health.cities[c.city_idx as number].name,
          c.metro_code,
        ]),
      );
      expect(byCity.get("Denver")).toBe(751);
      expect(byCity.get("Ashburn")).toBeNull();
      expect(byCity.get("London")).toBeNull();
    } finally {
      await engine.reset();
    }

    const parquetEngine = new ParquetEngine();
    const lease = parquetEngine.lease([]);
    try {
      await lease.ingestFile("no-metro", "no-metro.parquet", parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000100000)] },
          { name: "country", type: "STRING", data: ["US"] },
          { name: "city", type: "STRING", data: ["Seattle"] },
          { name: "lat", type: "DOUBLE", data: [47.61] },
          { name: "lon", type: "DOUBLE", data: [-122.33] },
          { name: "status", type: "INT64", data: [BigInt(200)] },
        ],
      }));
      const health = await queryNetworkHealth({
        engine: lease.readContext(),
        bucket_seconds: 300,
        sections: ["buckets", "cities", "map_buckets"],
      });
      const bucket0 = health.map_buckets[0] as { cities: Record<string, unknown>[] };
      expect(bucket0.cities[0]).toMatchObject({ country: "US", metro_code: null });
    } finally {
      lease.release();
      await parquetEngine.reset();
    }
  });

  it("formats ASN names and full country/city labels while keeping raw filter values", async () => {
    const engine = new DuckDBAnalyticalEngine();
    setAsnNamesForTest([[64500, "Example Fiber, US"]]);
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, ip, country, city, metro, lat, lon, asn, pop, status, resp_bytes, cache, ttfb, tcp_rtt, proto)
        VALUES ('native', 1700000100000, '192.0.2.1', 'US', 'council bluffs', 652, 41.26, -95.86, 64500, 'OMA', 200, 20000, 'HIT', 0.05, 10000, 'HTTP/2')`);
      const bundle = await queryNetworkBundle({ engine, bucket_seconds: 300 });
      expect(bundle.health.summary).toMatchObject({
        worst_asn: { label: "Example Fiber, US (64500)" },
        worst_country: { label: "United States" },
      });
      expect(bundle.health.leaderboard[0]).toMatchObject({
        asn: 64500,
        as_name: "Example Fiber, US (64500)",
        label: "Example Fiber, US (64500)",
      });
      expect(bundle.health.heatmap[0]).toMatchObject({
        asn: 64500,
        label: "Example Fiber, US (64500)",
      });
      expect(bundle.health.metro_leaderboard[0]).toMatchObject({
        city: "Council Bluffs, United States",
        raw_city: "council bluffs",
        country: "US",
      });
      expect(bundle.quality).toMatchObject({
        by_country: [expect.objectContaining({
          value: "US",
          label: "United States",
        })],
        by_asn: [expect.objectContaining({
          asn: 64500,
          value: "64500",
          label: "Example Fiber, US (64500)",
        })],
      });
    } finally {
      resetAsnNamesForTest();
      await engine.reset();
    }
  });

  it("normalizes protocols, keeps historical retransmissions unknown, and preserves bandwidth, worst floor, and trend", async () => {
    expect([
      normalizeProtocolBucket("1.1"),
      normalizeProtocolBucket("1.0"),
      normalizeProtocolBucket("2"),
      normalizeProtocolBucket("2.0"),
      normalizeProtocolBucket("3"),
      normalizeProtocolBucket("3.0"),
    ]).toEqual(["HTTP/1.1", "HTTP/1.0", "HTTP/2", "HTTP/2", "HTTP/3", "HTTP/3"]);

    const engine = new DuckDBAnalyticalEngine();
    try {
      // 105 rows total over 2 hourly buckets:
      // - 102 in US / AS64500 (fast/healthy, 2 with retrans > 0, HTTP/1.1 + "1.1")
      // - 1 noisy outlier in KR / AS64599 (< 1% of 105 = 1.05, terrible RTT/loss)
      // - 2 in GB / AS64501 (> 1% of 105, moderately worse RTT)
      const inserts: string[] = [];
      for (let i = 0; i < 52; i++) {
        const retrans = i === 0 ? 1 : 0;
        const proto = i % 2 === 0 ? "1.1" : "HTTP/1.1";
        inserts.push(`('native', 1700000100000, 'US', 'Chicago', 41.88, -87.63, 64500, 'ORD', 200, 1000, 'HIT', 0.02, 20000, 0.0, ${retrans}, '${proto}')`);
      }
      for (let i = 0; i < 50; i++) {
        const retrans = i === 0 ? 2 : 0;
        inserts.push(`('native', 1700003700000, 'US', 'Chicago', 41.88, -87.63, 64500, 'ORD', 200, 1000, 'HIT', 0.02, 20000, 0.0, ${retrans}, '2')`);
      }
      for (let i = 0; i < 2; i++) {
        inserts.push(`('native', 1700003700000, 'GB', 'London', 51.5, -0.1, 64501, 'LHR', 200, 500, 'MISS', 0.08, 60000, 0.02, 0, '3.0')`);
      }
      inserts.push(`('native', 1700003700000, 'KR', 'Seoul', 37.5, 126.9, 64599, 'ICN', 503, 500, 'MISS', 0.5, 300000, 0.2, 0, '1.0')`);
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, country, city, lat, lon, asn, pop, status, resp_bytes, cache, ttfb, tcp_rtt, ploss, retrans, proto)
        VALUES ${inserts.join(", ")}`);

      const bundle = await queryNetworkBundle({ engine, bucket_seconds: 3600 });
      const tr = bundle.transport as Record<string, unknown>;
      expect(typeof tr.bandwidth_bytes).toBe("number");
      expect(tr.retrans_rate_pct).toBeNull();
      const protoMap = Object.fromEntries(
        bundle.transport.protocol_distribution.map((p: { protocol: string; requests: number }) => [p.protocol, p.requests]),
      );
      expect(protoMap["HTTP/1.1"]).toBe(52);
      expect(protoMap["HTTP/2"]).toBe(50);
      expect(protoMap["HTTP/3"]).toBe(2);
      expect(protoMap["HTTP/1.0"]).toBe(1);

      expect(bundle.health.summary).toMatchObject({
        worst_asn: { label: "AS64501" },
        worst_country: { label: "United Kingdom" },
      });
      const topLead = bundle.health.leaderboard.find((r) => r.asn === 64500) as Record<string, unknown>;
      expect(topLead.health_score_1h_ago).toEqual(expect.any(Number));
      expect(topLead.health_score_1w_ago).toEqual(expect.any(Number));
      expect(topLead.trend).toBe("stable");
    } finally {
      await engine.reset();
    }
  });

  it("narrows networkScanColumns to the requested /api/network* scans plus active filter columns", () => {
    const shielding = networkScanColumns("/api/network-health", { sections: ["shielding_analysis"] });
    expect(shielding?.toSorted()).toEqual([
      "edge", "fastly_pop", "ottfb", "pop", "prid", "rid", "service_id", "timestamp", "ts_ms", "ttfb",
    ]);
    expect(
      networkScanColumns("/api/network-health", {
        sections: ["shielding_analysis"],
        filter_country: "US",
        filter_asn: 13335,
        filter_pop: "IAD",
      })?.toSorted(),
    ).toEqual([
      "asn", "client_asn", "country", "edge", "fastly_pop", "geo_country",
      "ottfb", "pop", "prid", "rid", "service_id", "timestamp", "ts_ms", "ttfb",
    ]);
    const health = networkScanColumns("/api/network-health", { sections: ["summary"] });
    expect(health).not.toContain("rid");
    expect(health).not.toContain("delivery_rate");
    expect(health).toContain("as_name");

    const mapCols = networkScanColumns("/api/network-health", { sections: ["buckets", "cities", "map_buckets"] });
    expect(mapCols).toContain("metro");
    expect(mapCols).not.toContain("as_name");
    expect(mapCols).not.toContain("rid");

    const tpCols = networkScanColumns("/api/network-quality", { quality_parts: ["throughput"] });
    expect(tpCols?.toSorted()).toEqual([
      "elapsed", "resp_body_size", "resp_bytes", "service_id", "time_elapsed_usec", "timestamp", "ts_ms",
    ]);

    const popCols = networkScanColumns("/api/network/bundle", { sections: ["pop_health"] });
    expect(popCols).toContain("fastly_pop");
    expect(popCols).not.toContain("metro");
    expect(popCols).not.toContain("delivery_rate");

    const transportCols = networkScanColumns("/api/network/bundle", { sections: ["transport"] });
    expect(transportCols).toContain("delivery_rate");
    expect(transportCols).not.toContain("city");
    expect(transportCols).not.toContain("rid");

    expect(networkScanColumns("/api/network/bundle", {
      sections: ["transport"],
      filters: { status: { mode: "include", values: ["200"] }, host: { mode: "include", values: ["a.example"] } },
    })).toEqual(expect.arrayContaining([...transportCols!, "status", "host"]));
    expect(networkScanColumns("/api/network/bundle", { sections: "transport" })?.toSorted()).toEqual(
      [...NETWORK_SCAN_COLUMNS].toSorted(),
    );
    expect(networkScanColumns("/api/network/bundle", { filters: "invalid-json" })).toBeNull();
  });

  it("matches High-Scale empty shapes, filters null quality rtt_ms, checks transport fields, and loads full POP coords", async () => {
    const emptyHealth = emptyNetworkHealth(["tcp_rtt"]);
    expect(emptyHealth.summary.total_reqs).toBe(0);
    expect(emptyHealth.summary).toMatchObject({ global_health_score: null, avg_rtt_ms: null });

    const emptyQual = emptyNetworkQuality(["tcp_rtt"]);
    expect(emptyQual.by_country).toEqual([]);
    expect(emptyQual.by_pop).toEqual([]);
    expect(emptyQual.countries).toEqual([]);
    expect(emptyQual.region_country).toBe("US");

    const emptyBundle = emptyNetworkBundle(["tcp_rtt"]);
    expect(emptyBundle.available).toBe(false);
    expect(emptyBundle.health).toBeDefined();
    expect(emptyBundle.quality).toBeDefined();
    expect(emptyBundle.transport).toBeDefined();
    expect(emptyBundle.pop_health).toEqual([]);

    expect(Object.keys(POP_COORDINATES).length).toBeGreaterThan(150);
    expect(POP_COORDINATES.QPG).toBeDefined();
    expect(POP_COORDINATES.SJC).toBeDefined();

    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, country, region, city, lat, lon, asn, pop, status, resp_bytes, cache, ttfb, tcp_rtt, ploss, proto)
        VALUES
          ('p', 1700000100000, 'US', 'CA', 'San Jose', 37.3, -121.9, 64500, 'SJC', 200, 1000, NULL, 0.01234, 10000, 0.0, 'HTTP/2'),
          ('p', 1700000105000, 'US', 'TX', 'Dallas', 32.8, -96.8, 64501, 'DFW', 200, 1000, 'HIT', 0.02, NULL, 0.0, 'HTTP/2')`);
      const bundle = await queryNetworkBundle({
        engine,
        region_country: "US",
        active_log_field_ids: ["tcp_rtt", "ploss"],
      });
      expect(bundle.network_health.summary.global_health_score).not.toBeNull();
      expect(bundle.network_quality.by_pop.every((r) => r.rtt_ms != null)).toBe(true);
      expect(bundle.network_quality.by_region.every((r) => r.rtt_ms != null)).toBe(true);
      expect(bundle.network_quality.by_pop.map((r) => r.pop)).toEqual(["SJC"]);
      expect(bundle.network_quality.by_region.map((r) => r.value)).toEqual(["CA"]);
      expect(bundle.network_quality.scatter).toEqual([
        { rtt_ms: 10, ttfb_ms: 12.34, cache: "UNKNOWN" },
      ]);
      expect(bundle.transport.missing_fields).toEqual(["retrans", "delivery_rate", "transport"]);

      const spy = vi.spyOn(engine, "executeSql");
      const qualityParts = await handleNetworkRequest("/api/network-quality", {
        engine,
        region_country: "US",
        active_log_field_ids: ["tcp_rtt", "ploss"],
        quality_parts: ["throughput", "region", "asn_client"],
        quality_asns: [64500],
      } as never);
      expect(spy).toHaveBeenCalledTimes(1);
      expect(
        ((qualityParts as Record<string, unknown>).quality_parts as Record<string, unknown>).region,
      ).toEqual([
        { value: "CA", rtt_ms: 10, reqs: 1, label: "CA" },
      ]);
      spy.mockRestore();

      const withM4 = await queryNetworkHealth({
        engine,
        start_time: 1700000090000,
        end_time: 1700000120000,
        active_log_field_ids: ["tcp_rtt", "ploss"],
        width_px: 32,
      });
      expect(withM4.timeseries.length).toBeGreaterThan(0);
      expect(withM4.timeseries.some((p) => Number(p.val) === 10)).toBe(true);
    } finally {
      await engine.reset();
    }
  });

  it("handles SUM(delivery_rate) and SUM(resp_bytes) exceeding MAX_SAFE_INTEGER in chunked and raw bundles", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, pop, status, resp_bytes, transport, delivery_rate, proto)
        VALUES
          ('p', 1700000100000, 'SJC', 200, 5000000000000000, 'tcp', 5000000000000000, 'HTTP/2'),
          ('p', 1700000105000, 'SJC', 200, 5000000000000000, 'tcp', 5000000000000000, 'HTTP/2')`);
      const params = {
        sections: ["pop_health", "transport"],
        active_log_field_ids: ["delivery_rate", "transport"],
      };
      const chunked = (await handleNetworkRequestChunked(
        "/api/network/bundle",
        params,
        (read) => read(engine.readContext()),
      )) as {
        transport: { bandwidth_bytes: number; delivery_rate_mbps: number | null };
        pop_health: Array<{ bandwidth_bytes: number }>;
      };
      expect(chunked.transport.bandwidth_bytes).toBe(10_000_000_000_000_000);
      expect(chunked.transport.delivery_rate_mbps).toBeCloseTo(40_000_000_000, -1);
      expect(chunked.pop_health[0]?.bandwidth_bytes).toBe(10_000_000_000_000_000);

      const raw = (await handleNetworkRequest("/api/network/bundle", {
        ...params,
        engine,
      })) as unknown as {
        transport: { bandwidth_bytes: number; delivery_rate_mbps: number | null };
        pop_health: Array<{ bandwidth_bytes: number }>;
      };
      expect(raw.transport.bandwidth_bytes).toBe(10_000_000_000_000_000);
      expect(raw.transport.delivery_rate_mbps).toBeCloseTo(40_000_000_000, -1);
      expect(raw.pop_health[0]?.bandwidth_bytes).toBe(10_000_000_000_000_000);
    } finally {
      await engine.reset();
    }
  });

  it("splits client_rtt, zero-quantile quality/transport, ttfb, and tcp_rtt passes with exact parity", async () => {
    const marker = fixtureSourceMarker(["transport", "retrans"], { completeProbability: true });
    const cols = `(
      scoped_key, ts_ms, country, geo_country, region, geo_region, city, metro, lat, lon,
      asn, client_asn, as_name, pop, fastly_pop, proto, protocol, status, cache, cache_status,
      ttfb, ttfb_ms, resp_bytes, resp_body_size, elapsed, time_elapsed_usec,
      tcp_rtt, client_rtt_us, ploss, client_ploss, client_cwnd, client_tcpi_rttvar, rtt_var,
      transport, retrans, client_tcpi_delta_retrans, delivery_rate, _fla_source_fields_v1
    )`;
    const row1 = `('p', 1700000100000, 'GB', 'US', 'TX', 'CA', 'San Jose', 807, 37.33, -121.89,
      64501, 64500, 'Alpha Net', 'SJC', 'IAD', 'HTTP/2', 'HTTP/3', 200, 'MISS', 'HIT',
      0.05, 20.0, 500, 1000, 2000, 1000,
      5000, 30000, 0.05, 0.01, 40, 2000, 9000,
      'tcp', 0, 2, 1000000, '${marker}')`;
    const row2 = `('p', 1700000160000, 'US', NULL, 'NY', NULL, 'New York', 501, 40.71, -74.01,
      64500, NULL, 'Alpha Net', 'IAD', NULL, 'HTTP/1.1', NULL, 503, 'MISS', NULL,
      0.08, NULL, 2000, NULL, 4000, NULL,
      12000, 40000, 0.05, NULL, 20, NULL, 6000,
      'tcp', 0, NULL, 2000000, '${marker}')`;
    const row3 = `('p', 1700000400000, 'DE', NULL, 'BE', NULL, 'Berlin', NULL, 52.52, 13.4,
      64502, NULL, NULL, NULL, NULL, NULL, NULL, 200, 'PASS', NULL,
      0.04, NULL, 500, NULL, 1000, NULL,
      NULL, NULL, NULL, NULL, NULL, NULL, NULL,
      'quic', NULL, NULL, NULL, '${marker}')`;
    const row4 = `('p', 1700000460000, 'DE', NULL, 'BE', NULL, 'Berlin', NULL, 52.52, 13.4,
      64502, NULL, NULL, NULL, 'Unknown', 'HTTP/2', NULL, 200, 'HIT', NULL,
      0.03, NULL, 500, NULL, 1000, NULL,
      10000, NULL, 0.0, 0.0, 30, 4000, 4000,
      'tcp', 0, 0, 3000000, '${marker}')`;

    const engine = new DuckDBAnalyticalEngine();
    const chunkA = new DuckDBAnalyticalEngine();
    const chunkB = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests ${cols} VALUES ${row1}, ${row2}, ${row3}, ${row4}`);
      await chunkA.executeSql(`INSERT INTO requests ${cols} VALUES ${row1}, ${row3}`);
      await chunkB.executeSql(`INSERT INTO requests ${cols} VALUES ${row2}, ${row4}`);

      const params = {
        bucket_seconds: 300,
        region_country: "US",
        edge_only: true,
        active_log_field_ids: ["tcp_rtt", "retrans", "ploss", "delivery_rate", "transport"],
      };
      const sqls: string[] = [];
      const wrap = (ctx: DuckDBReadContext): DuckDBReadContext => new Proxy(ctx, {
        get(target, property, receiver) {
          const value = Reflect.get(target, property, receiver);
          if (property !== "executeSql") return typeof value === "function" ? value.bind(target) : value;
          return (sql: string, ...rest: unknown[]) => {
            sqls.push(sql);
            return (value as (...args: unknown[]) => unknown).call(target, sql, ...rest);
          };
        },
      });

      type BundleShape = {
        network_health: {
          summary: { total_requests: number; avg_rtt_ms: number | null; median_rtt_ms: number | null; p95_rtt_ms: number | null; avg_ploss_pct: number };
          buckets: string[];
          by_country: Array<{ country: string; reqs: number }>;
          metro_leaderboard: Array<{ raw_city: string; reqs: number }>;
        };
        network_quality: {
          summary: { total_requests: number; avg_throughput_mbps: number; avg_cwnd: number; avg_rtt_ms: number | null; avg_rttvar_ms: number; retrans_rate_pct: number };
          by_region: Array<{ value: string; rtt_ms: number; reqs: number; label: string }>;
          by_pop: Array<{ pop: string; rtt_ms: number; reqs: number; value: string; label: string }>;
          protocol_distribution: Array<{ protocol: string; requests: number }>;
        };
        pop_health: Array<{
          pop: string; requests: number; errors: number; cache_hits: number; cache_cacheable: number;
          cache_hit_rate: number; bandwidth_bytes: number; p50_ms: number | null; avg_ploss_pct: number; error_pct: number;
        }>;
        transport: {
          total_requests: number; bandwidth_bytes: number; tcp_rtt_p50_ms: number | null; tcp_rtt_p95_ms: number | null;
          retrans_rate_pct: number | null; packet_loss_pct: number | null; delivery_rate_mbps: number | null;
          has_transport_data: boolean; missing_fields: string[];
          protocol_distribution: Array<{ protocol: string; requests: number; share_pct: number }>;
        };
      };

      const raw = (await handleNetworkRequest("/api/network/bundle", { ...params, engine })) as unknown as BundleShape;
      const chunked = (await handleNetworkRequestChunked(
        "/api/network/bundle",
        params,
        (read) => read(wrap(engine.readContext())),
      )) as unknown as BundleShape;

      expect(sqls).toHaveLength(6);
      expect(sqls[0]).toContain("rtt_us_client");
      expect(sqls[0]).not.toContain("rtt_us_tcp");
      expect(sqls[0]).not.toContain("ttfb_ms");
      expect(sqls[1]).not.toContain("QUANTILE_CONT");
      expect(sqls[2]).toContain("QUANTILE_CONT(ttfb_ms,");
      expect(sqls[2]).toContain("GROUP BY pop_health_key");
      expect(sqls[3]).toContain("QUANTILE_CONT(rtt_us_tcp,");
      expect(sqls[3]).not.toContain("rtt_us_tcp / 1000.0");
      expect(sqls[3]).not.toContain("GROUPING SETS");

      const multiChunk = (await handleNetworkRequestChunked(
        "/api/network/bundle",
        params,
        async (read) => {
          await read(chunkA.readContext());
          await read(chunkB.readContext());
        },
      )) as unknown as BundleShape;

      for (const result of [raw, chunked, multiChunk]) {
        expect(result.network_health.summary).toMatchObject({
          total_requests: 4,
          avg_rtt_ms: 26.67,
          avg_ploss_pct: 2,
        });
        expect(result.network_health.summary.median_rtt_ms).toBeGreaterThanOrEqual(25);
        expect(result.network_health.summary.p95_rtt_ms).toBeGreaterThanOrEqual(35);
        expect(result.network_health.buckets).toEqual([
          "2023-11-14T22:15:00.000Z",
          "2023-11-14T22:20:00.000Z",
        ]);
        const countries = result.network_health.by_country.map((r) => [r.country, r.reqs]);
        expect(countries).toHaveLength(2);
        expect(countries).toEqual(expect.arrayContaining([["US", 2], ["DE", 2]]));
        const metros = result.network_health.metro_leaderboard.map((r) => [r.raw_city, r.reqs]);
        expect(metros).toHaveLength(2);
        expect(metros).toEqual(expect.arrayContaining([["San Jose", 1], ["New York", 1]]));

        expect(result.network_quality.summary).toMatchObject({
          total_requests: 4,
          avg_throughput_mbps: 5,
          avg_cwnd: 30,
          avg_rtt_ms: 26.67,
          avg_rttvar_ms: 4,
          retrans_rate_pct: 25,
        });
        expect(result.network_quality.by_region).toHaveLength(2);
        expect(result.network_quality.by_region).toEqual(expect.arrayContaining([
          { value: "NY", rtt_ms: 40, reqs: 1, label: "NY" },
          { value: "CA", rtt_ms: 30, reqs: 1, label: "CA" },
        ]));
        expect(result.network_quality.by_pop).toEqual([
          { pop: "IAD", rtt_ms: 35, reqs: 2, value: "IAD", label: "IAD" },
          { pop: "Unknown", rtt_ms: 10, reqs: 1, value: "Unknown", label: "Unknown" },
        ]);
        expect(
          result.network_quality.protocol_distribution.map((p) => [p.protocol, p.requests]),
        ).toEqual([
          ["HTTP/3", 1],
          ["HTTP/2", 1],
          ["HTTP/1.1", 1],
          ["HTTP/1.0", 0],
          ["Other", 1],
        ]);

        expect(result.pop_health).toHaveLength(2);
        const popIad = result.pop_health.find((r) => r.pop === "IAD");
        const popUnknown = result.pop_health.find((r) => r.pop === "Unknown");
        expect(popIad).toMatchObject({
          pop: "IAD",
          requests: 2,
          errors: 1,
          cache_hits: 1,
          cache_cacheable: 2,
          cache_hit_rate: 50,
          bandwidth_bytes: 3000,
          avg_ploss_pct: 1,
          error_pct: 50,
        });
        expect(popIad?.p50_ms).toBeGreaterThanOrEqual(30);
        expect(popUnknown).toMatchObject({
          pop: "Unknown",
          requests: 2,
          errors: 0,
          cache_hits: 1,
          cache_cacheable: 1,
          cache_hit_rate: 100,
          bandwidth_bytes: 1000,
          p50_ms: 10,
          avg_ploss_pct: 0,
          error_pct: 0,
        });

        expect(result.transport).toMatchObject({
          total_requests: 4,
          bandwidth_bytes: 4000,
          retrans_rate_pct: 0,
          delivery_rate_mbps: 16,
          has_transport_data: true,
          missing_fields: [],
          protocol_distribution: [
            { protocol: "HTTP/2", requests: 2, share_pct: 50 },
            { protocol: "HTTP/1.1", requests: 1, share_pct: 25 },
            { protocol: "Other", requests: 1, share_pct: 25 },
          ],
        });
        expect(result.transport.packet_loss_pct).toBeCloseTo(2, 10);
        expect(result.transport.tcp_rtt_p50_ms).toBeGreaterThanOrEqual(5);
        expect(result.transport.tcp_rtt_p50_ms).toBeLessThanOrEqual(12);
        expect(result.transport.tcp_rtt_p95_ms).toBeGreaterThanOrEqual(5);
        expect(result.transport.tcp_rtt_p95_ms).toBeLessThanOrEqual(12);
      }

      sqls.length = 0;
      await handleNetworkRequestChunked(
        "/api/network/bundle",
        { ...params, sections: ["transport"] },
        (read) => read(wrap(engine.readContext())),
      );
      expect(sqls).toHaveLength(2);
      expect(sqls[0]).not.toContain("QUANTILE_CONT");
      expect(sqls[1]).toContain("QUANTILE_CONT(rtt_us_tcp,");
      expect(sqls[1]).not.toContain("rtt_us_client");
      expect(sqls[1]).not.toContain("GROUPING SETS");

      sqls.length = 0;
      await handleNetworkRequestChunked(
        "/api/network/bundle",
        { ...params, sections: ["pop_health"] },
        (read) => read(wrap(engine.readContext())),
      );
      expect(sqls).toHaveLength(1);
      expect(sqls[0]).toContain("GROUP BY pop_health_key");
      expect(sqls[0]).toContain("QUANTILE_CONT(ttfb_ms,");

      sqls.length = 0;
      await handleNetworkRequestChunked(
        "/api/network-health",
        params,
        (read) => read(wrap(engine.readContext())),
      );
      expect(sqls).toHaveLength(3);
      expect(sqls[0]).toContain("rtt_us_client");
      expect(sqls[0]).not.toContain("ttfb_ms");
      expect(sqls[1]).toContain("QUANTILE_CONT(ttfb_ms,");
    } finally {
      await engine.reset();
      await chunkA.reset();
      await chunkB.reset();
    }
  });
});
