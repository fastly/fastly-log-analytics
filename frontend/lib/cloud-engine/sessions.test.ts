// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["tcp_rtt", "ja4", "edge", "edge_sid", "cmcd_sid"]),
}));
import { CloudBudgetError } from "./dashboard/budget";
import { DuckDBAnalyticalEngine } from "./dashboard/test-fixtures";
import {
  SESSIONS_INACTIVITY_GAP_SECONDS,
  SESSIONS_MAX_WINDOW_DAYS,
  buildScoringSourceSql,
  buildSessionsCteSql,
  clearCloudSessionKeys,
  clearSessionTokens,
  handleSessionsDetail,
  handleSessionsList,
  handleSessionsListChunked,
  openSessionToken,
  sealSessionToken,
} from "./sessions";

describe("cloud-engine sessions & session scoring module", () => {
  it("uses deterministic tie ordering for every sessions page", () => {
    const sql = buildSessionsCteSql({
      tableName: "requests",
      availableColumns: new Set(["timestamp", "ts_ms", "ip", "ja4"]),
      startTime: "2026-12-01T00:00:00Z",
      endTime: "2026-12-01T01:00:00Z",
      sortBy: "req_count",
      sortDir: "desc",
      limit: 50,
      offset: 0,
    });
    expect(sql).toContain('ORDER BY req_count DESC, "ip" ASC, "ja4" ASC, session_start ASC, session_end ASC');
  });

  it("sessionizes plain UTC timestamps without timezone extensions and preserves half-open offset bounds", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql("SET autoinstall_known_extensions = false");
      await engine.executeSql("SET autoload_known_extensions = false");
      await engine.executeSql(`CREATE TABLE core_sessions (
        timestamp TIMESTAMP, ts_ms BIGINT, ip VARCHAR, country VARCHAR
      )`);
      await engine.executeSql(`INSERT INTO core_sessions VALUES
        ('2026-11-04 12:00:00.123', 1793793600123, '192.0.2.1', 'US'),
        ('2026-11-04 12:30:00.123', 1793795400123, '192.0.2.1', 'US'),
        ('2026-11-04 13:00:00.124', 1793797200124, '192.0.2.1', 'US'),
        ('2026-11-04 12:00:00.123', 1793793600123, '192.0.2.2', 'CA')`);
      const result = await handleSessionsList({
        start_time: "2026-11-04T04:00:00.123-08:00",
        end_time: "2026-11-04T05:00:00.124-08:00",
        filters: { country: { mode: "include", values: ["US"] } },
      }, {
        tableName: "core_sessions",
        availableColumns: new Set(["timestamp", "ts_ms", "ip", "country"]),
        runSql: (sql) => {
          expect(sql).not.toMatch(/TIMESTAMPTZ|TO_TIMESTAMP|AT TIME ZONE/i);
          return engine.executeSql(sql);
        },
      });
      expect(result.body).toMatchObject({
        sessions: [{ ip: "192.0.2.1", req_count: 2 }],
      });
      const next = await handleSessionsList({
        start_time: "2026-11-04T05:00:00.124-08:00",
        end_time: "2026-11-04T05:00:00.125-08:00",
        filters: { country: { mode: "include", values: ["US"] } },
      }, {
        tableName: "core_sessions",
        availableColumns: new Set(["timestamp", "ts_ms", "ip", "country"]),
        runSql: (sql) => engine.executeSql(sql),
      });
      expect(next.body).toMatchObject({ sessions: [{ ip: "192.0.2.1", req_count: 1 }] });
    } finally {
      await engine.reset();
    }
  });

  it("reads plain UTC session detail without timezone extensions and keeps millisecond bounds inclusive", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql("SET autoinstall_known_extensions = false");
      await engine.executeSql("SET autoload_known_extensions = false");
      await engine.executeSql("CREATE TABLE core_sessions (timestamp TIMESTAMP, ip VARCHAR, url VARCHAR)");
      await engine.executeSql(`INSERT INTO core_sessions VALUES
        ('2026-11-04 12:00:00.122', '192.0.2.1', '/before'),
        ('2026-11-04 12:00:00.123', '192.0.2.1', '/included'),
        ('2026-11-04 12:00:00.124', '192.0.2.1', '/after')`);
      const result = await handleSessionsDetail({
        ip: "192.0.2.1",
        start_time: "2026-11-04T04:00:00.123-08:00",
        end_time: "2026-11-04T04:00:00.123-08:00",
      }, {
        tableName: "core_sessions",
        runSql: (sql) => {
          expect(sql).not.toMatch(/TIMESTAMPTZ|TO_TIMESTAMP|AT TIME ZONE/i);
          return engine.executeSql(sql);
        },
      });
      expect(result.body).toMatchObject({ data: [{ url: "/included" }] });
    } finally {
      await engine.reset();
    }
  });

  it("applies list filters before sessionization", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ip, country)
        VALUES ('native', '2026-11-04T12:00:00Z'::TIMESTAMPTZ, '192.0.2.1', 'US'),
          ('native', '2026-11-04T12:00:00Z'::TIMESTAMPTZ, '192.0.2.2', 'CA')`);
      const result = await handleSessionsList({
        start_time: "2026-11-04T00:00:00Z", end_time: "2026-11-05T00:00:00Z",
        filters: { country: { mode: "include", values: ["CA"] } },
      }, { runSql: (sql) => engine.executeSql(sql) });
      expect(result.body).toMatchObject({ sessions: [{ ip: "192.0.2.2", country: "CA" }] });
    } finally {
      await engine.reset();
    }
  });

  it("exports 30-minute inactivity gap (1800s) and 7-day window cap", () => {
    expect(SESSIONS_INACTIVITY_GAP_SECONDS).toBe(1800);
    expect(SESSIONS_MAX_WINDOW_DAYS).toBe(7);

    const cteSql = buildSessionsCteSql({
      startTime: "2026-11-01T00:00:00Z",
      endTime: "2026-11-02T00:00:00Z",
    });
    expect(cteSql).toContain("gap > 1800000");
    expect(cteSql).toContain("first_t - LAG(last_t) OVER (PARTITION BY");
  });

  it("rejects session windows exceeding 7 days with HTTP 400", async () => {
    const res = await handleSessionsList({
      start_time: "2026-10-01T00:00:00Z",
      end_time: "2026-10-10T00:00:00Z",
    });
    expect(res.status).toBe(400);
    expect(res.body).toEqual({
      detail: {
        error: "invalid_window",
        message:
          "Sessions view is limited to 7 days. Please narrow your date range.",
      },
    });
  });

  it("seals session_token before masking IP to a.b.c.xxx for analyst-no-pii", async () => {
    const listRes = await handleSessionsList(
      {
        service_id: "svc-1",
        start_time: "2026-11-04T00:00:00Z",
        end_time: "2026-11-05T00:00:00Z",
      },
      {
        role: "analyst_masked",
        runSql: async () => [
          {
            ip: "198.51.100.42",
            ja4: "t13d1516h2_8daaf6152771_b0da82dd1658",
            session_start: "2026-11-04T10:00:00Z",
            session_end: "2026-11-04T10:15:00Z",
            req_count: 1200,
            reqs_4xx: 50,
            reqs_5xx: 0,
            flagged: true,
            edge_sid: "esid-99",
          },
        ],
      },
    );

    expect(listRes.status).toBe(200);
    if ("sessions" in listRes.body) {
      const row = listRes.body.sessions[0];
      expect(row.ip).toBe("198.51.100.xxx");
      expect(row.edge_sid).toBe("[redacted]");
      expect(row.flagged).toBe(true);

      const opened = openSessionToken(row.session_token);
      expect(opened?.ip).toBe("198.51.100.42");

      const detailRes = await handleSessionsDetail(
        { session_token: row.session_token },
        {
          role: "analyst_masked",
          runSql: async (sql) => {
            expect(sql).toContain("198.51.100.42");
            return [
              {
                timestamp: "2026-11-04T10:01:00Z",
                ip: "198.51.100.42",
                url: "/checkout",
                status: 200,
              },
            ];
          },
        },
      );
      expect(detailRes.status).toBe(200);
      if ("data" in detailRes.body) {
        expect(detailRes.body.data[0].ip).toBe("0.0.0.0");
      }
    }
  });

  it("blocks un-tokenized /api/sessions/detail when maskIps is active", async () => {
    const res = await handleSessionsDetail(
      {
        ip: "198.51.100.42",
        start_time: "2026-11-04T00:00:00Z",
        end_time: "2026-11-05T00:00:00Z",
      },
      { maskIps: true },
    );
    expect(res.status).toBe(403);
    expect(res.body).toEqual({
      detail: {
        error: "pii_policy_violation",
        field: "ip",
      },
    });
  });

  it("synthesizes missing edge_score columns and normalizes truncated edge_cookie_compliance", async () => {
    const missingSql = buildScoringSourceSql(
      "requests",
      new Set(["timestamp", "ip", "url"]),
    );
    expect(missingSql).toContain('CAST(NULL AS DOUBLE) AS "edge_score"');

    const normalizedSql = buildScoringSourceSql(
      "requests",
      new Set(["timestamp", "edge_score", "edge_cookie_compliance"]),
    );
    expect(normalizedSql).toContain("'missin' THEN 'missing'");
    expect(normalizedSql).toContain("'unknow' THEN 'unknown'");
    expect(normalizedSql).toContain("'tamper' THEN 'tampered'");
    expect(normalizedSql).toContain("'expire' THEN 'expired'");
  });

  it("round-trips session tokens cleanly", async () => {
    const token = sealSessionToken({
      ip: "203.0.113.9",
      ja4: null,
      s: "2026-11-04T00:00:00Z",
      e: "2026-11-04T00:10:00Z",
      svc: "svc-test",
    });
    expect(openSessionToken(token)).toEqual({
      ip: "203.0.113.9",
      ja4: null,
      s: "2026-11-04T00:00:00Z",
      e: "2026-11-04T00:10:00Z",
      svc: "svc-test",
    });
    const opened = openSessionToken("not-valid-base64-json");
    expect(opened).toBeNull();

    const badTokenRes = await handleSessionsDetail({ session_token: "not-valid-token" }, {});
    expect(badTokenRes.status).toBe(400);
    expect(badTokenRes.body).toMatchObject({ detail: { error: "session_token_invalid" } });

    clearCloudSessionKeys();
    expect(openSessionToken(token)).toBeNull();
    clearSessionTokens();
  });

  it("defaults sort_by to session_start and falls back missing country/ua/edge_sid/ja4 to empty string", async () => {
    const res = await handleSessionsList(
      {
        start_time: "2026-11-21T00:00:00Z",
        end_time: "2026-11-22T00:00:00Z",
      },
      {
        availableColumns: new Set(["timestamp", "ts_ms", "ip"]),
        loadedFromMs: 0,
        runSql: async (sql) => {
          expect(sql).toContain("session_start DESC");
          return [
            {
              ip: "198.51.100.1",
              ja4: null,
              country: null,
              ua: null,
              edge_sid: null,
              session_start: "2026-11-21T10:00:00Z",
              session_end: "2026-11-21T10:05:00Z",
              req_count: 5,
            },
          ];
        },
      },
    );
    expect(res.status).toBe(200);
    if ("sessions" in res.body) {
      expect(res.body.sessions[0]).toMatchObject({
        country: "",
        ua: "",
        edge_sid: "",
        ja4: "",
      });
    }
  });

  it("clamps Pass 2 enriched unique_urls to Pass 1 req_count when late shards arrive mid-query", async () => {
    const res = await handleSessionsList(
      {
        start_time: "2026-11-21T00:00:00Z",
        end_time: "2026-11-22T00:00:00Z",
        limit: 25,
        sort_by: "session_start",
        sort_dir: "desc",
      },
      {
        availableColumns: new Set(["timestamp", "ts_ms", "ip", "ja4", "url", "ua", "status"]),
        loadedFromMs: 0,
        runSql: async () => [
          {
            ip: "173.234.58.191",
            ja4: "t13d",
            session_start: "2026-11-21T10:00:00Z",
            session_end: "2026-11-21T10:05:00Z",
            req_count: 16,
            reqs_4xx: 0,
            reqs_5xx: 0,
            unique_urls: 0,
            ua: null,
            streaming_reqs: 0,
          },
        ],
        loadRange: async () => ({
          runSql: async () => [{ i: 0, ua: "Mozilla/5.0", unique_urls: 74 }],
        }),
      },
    );
    expect(res.status).toBe(200);
    if ("sessions" in res.body) {
      expect(res.body.sessions[0].req_count).toBe(16);
      expect(res.body.sessions[0].unique_urls).toBe(16);
    }
  });

  it("reads full matching session total via window count rather than page length", async () => {
    const res = await handleSessionsList(
      {
        start_time: "2026-11-21T00:00:00Z",
        end_time: "2026-11-22T00:00:00Z",
        limit: 1,
        sort_by: "req_count",
        sort_dir: "desc",
      },
      {
        availableColumns: new Set(["timestamp", "ts_ms", "ip", "ja4", "url", "ua", "status"]),
        loadedFromMs: 0,
        runSql: async (sql) => {
          expect(sql).toContain("COUNT(*) OVER () AS _total_sessions");
          return [
            {
              ip: "173.234.58.191",
              ja4: "t13d",
              session_start: "2026-11-21T10:00:00Z",
              session_end: "2026-11-21T10:05:00Z",
              req_count: 16,
              reqs_4xx: 0,
              reqs_5xx: 0,
              unique_urls: 2,
              ua: "Mozilla/5.0",
              streaming_reqs: 0,
              _total_sessions: 42,
            },
          ];
        },
      },
    );
    expect(res.status).toBe(200);
    if ("sessions" in res.body) {
      expect(res.body.sessions).toHaveLength(1);
      expect(res.body.total).toBe(42);
    }
  });

  it("falls back to streamRange in Pass 2 when a session span exceeds CloudBudgetError", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ip, ja4, url, ua, status) VALUES
        ('native', '2026-11-21T01:00:00Z'::TIMESTAMPTZ, '192.0.2.1', 't13d', '/a', 'curl/8.0', 200),
        ('native', '2026-11-21T01:25:00Z'::TIMESTAMPTZ, '192.0.2.1', 't13d', '/b', 'Mozilla/5.0', 200),
        ('native', '2026-11-21T01:50:00Z'::TIMESTAMPTZ, '192.0.2.1', 't13d', '/b', 'Agent/1.0', 200),
        ('native', '2026-11-21T02:15:00Z'::TIMESTAMPTZ, '192.0.2.1', 't13d', '/c', 'Zed/1.0', 200)`);
      const chunkSqls: string[] = [];
      const streamRange = async (
        _fromMs: number,
        _toMs: number,
        _cols: readonly string[] | null,
        onChunk: (read: { runSql: (sql: string) => Promise<Record<string, unknown>[]>; presentColumns: () => Promise<ReadonlySet<string>> }) => Promise<void>,
      ) => {
        await onChunk({
          presentColumns: async () => new Set(["timestamp", "ip", "ja4", "url", "ua"]),
          runSql: async (sql) => {
            chunkSqls.push(sql);
            return engine.executeSql(sql.replace("FROM requests", "FROM (SELECT * FROM requests WHERE timestamp < '2026-11-21T01:30:00Z'::TIMESTAMPTZ) AS requests"));
          },
        });
        await onChunk({
          presentColumns: async () => new Set(["timestamp", "ip", "ja4", "url", "ua"]),
          runSql: async (sql) => {
            chunkSqls.push(sql);
            return engine.executeSql(sql.replace("FROM requests", "FROM (SELECT * FROM requests WHERE timestamp >= '2026-11-21T01:30:00Z'::TIMESTAMPTZ) AS requests"));
          },
        });
      };
      const res = await handleSessionsListChunked(
        {
          start_time: "2026-11-21T00:00:00Z",
          end_time: "2026-11-22T00:00:00Z",
          limit: 25,
          sort_by: "session_start",
          sort_dir: "desc",
        },
        {
          availableColumns: new Set(["timestamp", "ip", "ja4", "url", "ua", "status"]),
          loadRange: async () => {
            throw new CloudBudgetError("query exceeds the browser scan budget", {
              unit: "files",
              needed: 300,
              limit: 256,
            });
          },
          streamRange,
        } as unknown as Parameters<typeof handleSessionsListChunked>[1],
        async (onChunk) => {
          await onChunk({
            assertCurrent: () => {},
            release: () => {},
            getPresentColumns: async () => new Set(["timestamp", "ip", "ja4", "url", "ua", "status"]),
            getCustomColumnTypes: () => new Map(),
            getFileMeta: () => undefined,
            querySql: async () => [],
            forEachRow: engine.readContext().forEachRow,
            executeSql: (sql) => engine.executeSql(sql),
          });
        },
      );
      expect(res.status).toBe(200);
      expect(chunkSqls.length).toBeGreaterThanOrEqual(2);
      expect(chunkSqls.some((sql) => /\bLIST\s*\(/i.test(sql))).toBe(false);
      if ("sessions" in res.body) {
        expect(res.body.sessions).toHaveLength(1);
        expect(res.body.sessions[0]).toMatchObject({
          ip: "192.0.2.1",
          ua: "Agent/1.0",
          unique_urls: 3,
          req_count: 4,
        });
      }
    } finally {
      await engine.reset();
    }
  });

  it("falls back to streamRange in Pass 2 when loadRange hits DuckDB-WASM 244 MiB OOM", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, "timestamp", ip, ja4, url, ua, status) VALUES
        ('s1', ${Date.parse("2026-11-21T01:00:00Z")}, '2026-11-21T01:00:00Z'::TIMESTAMPTZ, '192.0.2.9', 'j9', '/a', 'Agent/2.0', 200),
        ('s1', ${Date.parse("2026-11-21T01:01:00Z")}, '2026-11-21T01:01:00Z'::TIMESTAMPTZ, '192.0.2.9', 'j9', '/b', 'Agent/2.0', 200)`);
      let streamed = false;
      const streamRange: Parameters<typeof handleSessionsListChunked>[1]["streamRange"] = async (_from, _to, _cols, onChunk) => {
        streamed = true;
        await onChunk({
          presentColumns: async () => new Set(["timestamp", "ip", "ja4", "url", "ua"]),
          runSql: (sql) => engine.executeSql(sql),
        });
      };
      const res = await handleSessionsListChunked(
        {
          start_time: "2026-11-21T00:00:00Z",
          end_time: "2026-11-22T00:00:00Z",
          limit: 25,
          sort_by: "session_start",
          sort_dir: "desc",
        },
        {
          availableColumns: new Set(["timestamp", "ip", "ja4", "url", "ua", "status"]),
          loadRange: async () => ({
            presentColumns: async () => new Set(["timestamp", "ip", "ja4", "url", "ua"]),
            runSql: async () => {
              throw new Error("Out of Memory Error: could not allocate block of size 256.0 KiB (244.0 MiB/244.1 MiB used)");
            },
          }),
          streamRange,
        } as unknown as Parameters<typeof handleSessionsListChunked>[1],
        async (onChunk) => {
          await onChunk({
            assertCurrent: () => {},
            release: () => {},
            getPresentColumns: async () => new Set(["timestamp", "ip", "ja4", "url", "ua", "status"]),
            getCustomColumnTypes: () => new Map(),
            getFileMeta: () => undefined,
            querySql: async () => [],
            forEachRow: engine.readContext().forEachRow,
            executeSql: (sql) => engine.executeSql(sql),
          });
        },
      );
      expect(streamed).toBe(true);
      expect(res.status).toBe(200);
      if ("sessions" in res.body) {
        expect(res.body.sessions[0]).toMatchObject({ ip: "192.0.2.9", ua: "Agent/2.0", unique_urls: 2, req_count: 2 });
      }
    } finally {
      await engine.reset();
    }
  });

  it("computes exact median_rtt_ms in Pass 2 streamRange fallback across chunks without LIST()", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, "timestamp", ip, ja4, url, ua, tcp_rtt, status) VALUES
        ('s1', ${Date.parse("2026-11-21T01:00:00Z")}, '2026-11-21T01:00:00Z'::TIMESTAMPTZ, '192.0.2.7', 'j7', '/a', 'Agent/1', 10000, 200),
        ('s1', ${Date.parse("2026-11-21T01:01:00Z")}, '2026-11-21T01:01:00Z'::TIMESTAMPTZ, '192.0.2.7', 'j7', '/a', 'Agent/1', 10000, 200),
        ('s1', ${Date.parse("2026-11-21T01:40:00Z")}, '2026-11-21T01:40:00Z'::TIMESTAMPTZ, '192.0.2.7', 'j7', '/b', 'Agent/1', 20000, 200),
        ('s1', ${Date.parse("2026-11-21T01:50:00Z")}, '2026-11-21T01:50:00Z'::TIMESTAMPTZ, '192.0.2.7', 'j7', '/c', 'Agent/1', 80000, 200)`);
      const chunkSqls: string[] = [];
      const res = await handleSessionsList(
        {
          start_time: "2026-11-21T00:00:00Z",
          end_time: "2026-11-22T00:00:00Z",
          limit: 25,
          sort_by: "session_start",
          sort_dir: "desc",
        },
        {
          availableColumns: new Set(["timestamp", "ts_ms", "ip", "ja4", "url", "ua", "tcp_rtt", "status"]),
          loadedFromMs: 0,
          runSql: async () => [
            {
              ip: "192.0.2.7",
              ja4: "j7",
              session_start: "2026-11-21T01:00:00Z",
              session_end: "2026-11-21T01:50:00Z",
              req_count: 4,
              reqs_4xx: 0,
              reqs_5xx: 0,
              streaming_reqs: 0,
            },
          ],
          loadRange: async () => {
            throw new CloudBudgetError("budget", { unit: "files", needed: 300, limit: 256 });
          },
          streamRange: async (_from, _to, _cols, onChunk) => {
            await onChunk({
              presentColumns: async () => new Set(["timestamp", "ts_ms", "ip", "ja4", "url", "ua", "tcp_rtt"]),
              runSql: async (sql) => {
                chunkSqls.push(sql);
                return engine.executeSql(sql.replace("FROM requests", "FROM (SELECT * FROM requests WHERE timestamp < '2026-11-21T01:30:00Z'::TIMESTAMPTZ) AS requests"));
              },
            });
            await onChunk({
              presentColumns: async () => new Set(["timestamp", "ts_ms", "ip", "ja4", "url", "ua", "tcp_rtt"]),
              runSql: async (sql) => {
                chunkSqls.push(sql);
                return engine.executeSql(sql.replace("FROM requests", "FROM (SELECT * FROM requests WHERE timestamp >= '2026-11-21T01:30:00Z'::TIMESTAMPTZ) AS requests"));
              },
            });
          },
        },
      );
      expect(chunkSqls.some((sql) => /\bLIST\s*\(/i.test(sql))).toBe(false);
      expect(res.status).toBe(200);
      if ("sessions" in res.body) {
        expect(res.body.sessions[0]).toMatchObject({ ip: "192.0.2.7", ua: "Agent/1", unique_urls: 3, median_rtt_ms: 15 });
      }
    } finally {
      await engine.reset();
    }
  });
});
