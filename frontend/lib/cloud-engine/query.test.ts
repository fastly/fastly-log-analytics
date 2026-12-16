// @vitest-environment node
import { describe, expect, it } from "vitest";
import requestLogSchema from "../../../catalog_data/request_log_schema.json";
import { getDuckDBEngine } from "./dashboard/duckdb";
import {
  canonicalizeCloudRequestStarRows,
  executeCloudQuery,
  getQueryPresets,
  getQuerySchema,
  planCloudQueryScan,
  redactQueryRowsForPii,
  rewriteCloudQuerySql,
  scrubIpText,
} from "./query";

describe("cloud-engine query module", () => {
  it("filters presets by all logged inputs, not aliases like hits", () => {
    const active = new Set(["cache", "url", "ttl", "age", "waf", "ip", "status"]);
    const names = () => getQueryPresets("svc-1", "logs", active).map((preset) => preset.name);
    expect(names()).toContain("Low-TTL cached objects");
    expect(names()).not.toContain("WAF blocked & flagged requests");
    expect(names()).not.toContain("Edge vs shield request split");
    active.delete("age");
    expect(names()).not.toContain("Low-TTL cached objects");
    active.clear();
    expect(names()).toEqual(["Sample rows", "Row count"]);
  });

  it("returns 26 presets across 6 categories starting with canonical presets", () => {
    const presets = getQueryPresets("svc-1");
    expect(presets).toHaveLength(26);
    expect(presets[0].name).toBe("Sample rows");
    expect(presets[1].name).toBe("Row count");
    expect(presets[2].name).toBe("Column stats");

    const categories = new Set(presets.map((p) => p.category));
    expect(categories).toEqual(
      new Set([
        "Traffic",
        "Performance",
        "Cache",
        "Origin",
        "Security",
        "Network",
      ]),
    );
    expect(getQueryPresets("")).toEqual([]);
  });

  it("hides ip and cookie_session in getQuerySchema when maskIps is true", () => {
    const customCols = [
      { column: "ip", type: "VARCHAR" as const },
      { column: "cookie_session", type: "VARCHAR" as const },
      { column: "url", type: "VARCHAR" as const },
    ];
    const unmasked = getQuerySchema("svc-1", false, customCols);
    expect(unmasked.schema.some((c) => c.column === "cookie_session")).toBe(
      true,
    );

    const masked = getQuerySchema("svc-1", true, customCols);
    expect(masked.schema.some((c) => c.column === "cookie_session")).toBe(
      false,
    );
    expect(masked.schema.some((c) => c.column === "ip")).toBe(false);
  });

  it("rewrites FROM logs to FROM requests and appends default LIMIT 500", () => {
    const { rewrittenSql, hasExplicitLimit } = rewriteCloudQuerySql(
      "SELECT status, count(*) FROM logs GROUP BY 1",
    );
    expect(hasExplicitLimit).toBe(false);
    expect(rewrittenSql).toBe(
      "SELECT status, count(*) FROM requests GROUP BY 1 LIMIT 500",
    );
  });

  it("rejects forbidden SQL in executeCloudQuery with 403 sql_not_permitted", async () => {
    const res = await executeCloudQuery({
      sql: "SELECT * FROM read_parquet('/etc/passwd')",
    });
    expect(res.status).toBe(403);
    expect(res.body).toEqual({
      detail: {
        error: "sql_not_permitted",
        message: expect.stringContaining("read_parquet"),
        messages: [expect.stringContaining("read_parquet")],
      },
    });
  });

  it("executes valid SQL, detects truncation, and masks PII for analyst-no-pii", async () => {
    const executedSql: string[] = [];
    const res = await executeCloudQuery(
      {
        sql: "SELECT ip, url, cookie_session FROM logs",
        max_rows: 2,
      },
      {
        role: "analyst_masked",
        runSql: async (sql) => {
          executedSql.push(sql);
          return [
            { ip: "203.0.113.5", url: "/login", cookie_session: "sess-1" },
            { ip: "203.0.113.6", url: "/home", cookie_session: "sess-2" },
            { ip: "203.0.113.7", url: "/extra", cookie_session: "sess-3" },
          ];
        },
      },
    );

    expect(res.status).toBe(200);
    if ("data" in res.body) {
      expect(res.body.truncated).toBe(true);
      expect(res.body.row_count).toBe(2);
      expect(res.body.total_rows).toBe(-1);
      expect(res.body.data[0]).toEqual({
        ip: "0.0.0.0",
        url: "/login",
        cookie_session: "[redacted]",
      });
      expect(executedSql[0]).toContain("FROM requests");
    }
  });

  it("redacts IP and session columns via redactQueryRowsForPii", () => {
    const rows = [{ ip: "198.51.100.1", cmcd_sid: "sid-123", status: 200 }];
    expect(redactQueryRowsForPii(rows, false)).toEqual(rows);
    expect(redactQueryRowsForPii(rows, true)).toEqual([
      { ip: "0.0.0.0", cmcd_sid: "[redacted]", status: 200 },
    ]);
  });
});

describe("Cloud query scan planning", () => {
  const plan = async (sql: string, customColumns = {}) => {
    const read = await getDuckDBEngine().beginRequest();
    return planCloudQueryScan({ sql, max_rows: 1000 }, {
      tableName: "requests",
      allowedTables: ["logs", "requests", "client_vitals", "client_errors"],
      customColumns,
      runSql: (query) => read.executeSql(query),
    });
  };

  it("loads the newest window first for the default and builder queries", async () => {
    expect(await plan("SELECT * FROM logs LIMIT 100")).toEqual({
      columns: null, newestFirst: { table: "requests", ordered: false, limit: 100 },
    });
    expect(await plan("SELECT *\nFROM logs\nWHERE status >= 500\nORDER BY timestamp DESC\nLIMIT 100")).toEqual({
      columns: null, newestFirst: { table: "requests", ordered: true, limit: 100 },
    });
    const picked = await plan("SELECT url, \"Status\" FROM logs r WHERE r.cache = 'MISS' ORDER BY r.timestamp DESC LIMIT 5");
    expect(picked.newestFirst).toEqual({ table: "requests", ordered: true, limit: 5 });
    expect(picked.columns?.sort()).toEqual(["cache", "status", "timestamp", "url"]);
  });

  it("scans the whole range, projected, for aggregates and other orders", async () => {
    expect(await plan("SELECT status, count(*) AS requests FROM logs GROUP BY status ORDER BY requests DESC"))
      .toEqual({ columns: ["timestamp", "status"], newestFirst: null });
    for (const sql of [
      "SELECT count(*) FROM logs LIMIT 1",
      "SELECT url FROM logs ORDER BY status DESC LIMIT 5",
      "SELECT url AS timestamp FROM logs ORDER BY timestamp DESC LIMIT 5",
      "SELECT url \"timestamp\" FROM logs ORDER BY timestamp DESC LIMIT 5",
      "SELECT DISTINCT url FROM logs LIMIT 5",
      "SELECT url FROM logs LIMIT 5 OFFSET 10",
    ]) expect((await plan(sql)).newestFirst, sql).toBeNull();
    const custom = await plan("SELECT my_field, count(*) FROM logs GROUP BY 1", { my_field: "VARCHAR" });
    expect(custom.columns?.sort()).toEqual(["my_field", "timestamp"]);
    for (const preset of getQueryPresets("svc-1")) {
      const { columns } = await plan(preset.sql);
      if (preset.sql.includes("*") && !preset.sql.includes("count(*)") || /^SUMMARIZE/.test(preset.sql)) {
        expect(columns, preset.name).toBeNull();
      } else {
        expect(columns, preset.name).not.toBeNull();
        expect(columns!.length, preset.name).toBeLessThan(10);
      }
    }
  });

  it("falls back to every column when whole rows or unknown names are referenced", async () => {
    for (const sql of [
      "SELECT hash(r) FROM logs r LIMIT 5",
      "SELECT r.* FROM logs r",
      "SELECT count(*) FROM (SELECT DISTINCT * FROM logs)",
      "SELECT count(*) FROM (SELECT * FROM logs) AS q WHERE q IS NOT NULL",
      "SELECT md5(requests::VARCHAR) FROM requests",
      "SELECT COLUMNS('stat.*') FROM logs",
      "SELECT no_such_column FROM logs",
    ]) expect((await plan(sql)).columns, sql).toBeNull();
  });

  it("restricts a newest-window query to rows at or after the window start", async () => {
    const executed: string[] = [];
    const read = await getDuckDBEngine().beginRequest();
    const res = await executeCloudQuery(
      { sql: "SELECT * FROM logs ORDER BY timestamp DESC LIMIT 3", max_rows: 10 },
      { since: { table: "requests", ms: 1234 }, runSql: async (sql) => {
        executed.push(sql);
        return read.executeSql(sql);
      } },
    );
    expect(res.status).toBe(200);
    expect(executed[0]).toMatch(/^WITH "requests" AS \(SELECT \* FROM main\."requests" WHERE ts_ms >= 1234\) /);
  });

  it("caps an explicit LIMIT at max_rows and probes one extra row for truncation", async () => {
    const executed: string[] = [];
    const res = await executeCloudQuery(
      { sql: "SELECT url FROM logs LIMIT 999", max_rows: 2 },
      {
        runSql: async (sql) => {
          executed.push(sql);
          return [{ url: "/a" }, { url: "/b" }, { url: "/c" }];
        },
      },
    );
    expect(executed[0]).toContain("LIMIT 3");
    expect(res.status).toBe(200);
    if ("data" in res.body) {
      expect(res.body.data).toEqual([{ url: "/a" }, { url: "/b" }]);
      expect(res.body.truncated).toBe(true);
    }
  });

  it("strips internal DuckDB scoped_key column from SELECT * FROM logs results", async () => {
    const res = await executeCloudQuery(
      { sql: "SELECT * FROM logs LIMIT 10", max_rows: 10 },
      {
        runSql: async () => [
          {
            scoped_key: '["session-uuid","user:admin"]|processed/request/a.parquet|["status"]',
            timestamp: "2026-11-22T00:00:00Z",
            status: 200,
          },
        ],
      },
    );
    expect(res.status).toBe(200);
    if ("columns" in res.body) {
      expect(res.body.columns).not.toContain("scoped_key");
      expect(res.body.data[0]).not.toHaveProperty("scoped_key");
      expect(res.body.data[0]).toMatchObject({ status: 200 });
    }
  });

  it("enforces parity defaults: integer elapsed_ms, default max_rows 500, canonical ErrorEnvelope, portable presets, and active/custom schema forwarding", async () => {
    const executedSql: string[] = [];
    const res = await executeCloudQuery(
      { sql: "SELECT url FROM logs" },
      { runSql: async (sql) => { executedSql.push(sql); return [{ url: "/a" }]; } },
    );
    expect(res.status).toBe(200);
    if ("elapsed_ms" in res.body) {
      expect(Number.isInteger(res.body.elapsed_ms)).toBe(true);
    }
    expect(executedSql[0]).toContain("LIMIT 501");

    const schema = getQuerySchema("svc-1", true, {
      activeFieldIds: ["url", "ja4", "ip"],
      customColumnTypes: new Map([["custom_tag", "VARCHAR"]]),
    });

    const colNames = schema.schema.map((c) => c.column);
    expect(colNames).toContain("timestamp");
    expect(colNames).toContain("url");
    expect(colNames).toContain("ja4");
    expect(colNames).toContain("custom_tag");
    expect(colNames).not.toContain("ip");

    for (const preset of getQueryPresets("svc-1")) {
      expect(preset.sql).not.toMatch(/\bSUMMARIZE\b/i);
      expect(preset.sql).not.toMatch(/\bpercentile_cont\b/i);
      expect(preset.sql).not.toMatch(/\bstarts_with\s*\(/i);
    }
  });

  it("projects raw SELECT-star rows onto the ordered shared contract and explicit Cloud extensions", () => {
    const row = canonicalizeCloudRequestStarRows([{
      timestamp: "2026-12-01T00:00:00Z",
      service_id: "svc-1",
      client_ip: "192.0.2.1",
      sample_prob: 0.25,
      trace_id: "trace-1",
      span_id: "span-1",
      metric_rating: "good",
      scoped_key: "svc-1/file.parquet",
      extra_physical_column: "hidden",
    }])[0];
    const shared = requestLogSchema.shared.map((column) => column.name);
    const cloud = requestLogSchema.extensions.cloud.map((column) => column.name);

    expect(Object.keys(row)).toEqual([...shared, ...cloud]);
    expect(row.ip).toBe("192.0.2.1");
    expect(row).not.toHaveProperty("extra_physical_column");
  });

  it("uses the first non-null canonical or alias value for star rows", () => {
    const row = canonicalizeCloudRequestStarRows([{
      ip: null,
      client_ip: "192.0.2.44",
      rid: null,
      fastly_req_id: "req-alias",
    }])[0];

    expect(row.ip).toBe("192.0.2.44");
    expect(row.rid).toBe("req-alias");
  });

  it("publishes the shared request-log schema in canonical order with explicit aliases and extensions", () => {
    const schema = getQuerySchema("svc-1");
    const shared = requestLogSchema.shared.map((column) => column.name);
    expect(schema.schema.slice(0, shared.length).map((column) => column.column)).toEqual(shared);
    expect(requestLogSchema.shared.find((column) => column.name === "ip")?.aliases).toContain("client_ip");
    expect(requestLogSchema.shared.find((column) => column.name === "sample_prob")).toMatchObject({
      type: "DOUBLE",
      nullable: true,
    });
    expect(requestLogSchema.datasets.client_vitals.some((column) => column.name === "metric_rating")).toBe(true);
    expect(requestLogSchema.extensions.cloud.every((column) => column.edition === "cloud")).toBe(true);
    expect(requestLogSchema.extensions.high_scale.every((column) => column.edition === "high_scale")).toBe(true);
  });

  it("scrubIpText masks percent-encoded IPv6, percent-delimited IPs, compressed IPv6-with-IPv4, DNS/URL-path IPs, and post-IPv6 UA spans", () => {
    expect(scrubIpText("?ip=2001%3Adb8%3A%3A1")).toBe("?ip=0.0.0.0");
    expect(scrubIpText("/trace?src=2001%3adb8%3a%3a1")).toBe("/trace?src=0.0.0.0");
    expect(scrubIpText("%3A%3A1")).toBe("0.0.0.0");
    expect(scrubIpText("%3A%3Affff%3A203.0.113.42")).toBe("0.0.0.0");
    expect(scrubIpText("2001%3Adb8%3A%3A1%3A192.0.2.1")).toBe("0.0.0.0");
    expect(scrubIpText("2001%3Adb8%3A85a3%3A1234%3A5678%3A9abc%3Adef0%3A%3A")).toBe("0.0.0.0");
    expect(scrubIpText("/api/v1?ts=12%3A34%3A56&tag=foo%3Abar%3Abaz")).toBe(
      "/api/v1?ts=12%3A34%3A56&tag=foo%3Abar%3Abaz",
    );

    expect(scrubIpText("?q=2001:db8::1.")).toBe("?q=0.0.0.0.");
    expect(scrubIpText("?f=2001%3Adb8%3A%3A1.json")).toBe("?f=0.0.0.0.json");
    expect(scrubIpText("https://2001:db8::1.nip.io/login")).toBe(
      "https://0.0.0.0.nip.io/login",
    );
    expect(scrubIpText("2001:db8::1:192.0.2.1.")).toBe("0.0.0.0.");

    expect(scrubIpText("/search?q=from%20203.0.113.42%2C198.51.100.7")).toBe(
      "/search?q=from%200.0.0.0%2C0.0.0.0",
    );
    expect(scrubIpText("?ip%3D2001:db8::1")).toBe("?ip%3D0.0.0.0");
    expect(scrubIpText("?ip%253D2001%253Adb8%253A%253A1")).toBe("?ip%253D0.0.0.0");
    expect(scrubIpText("/search?q=from%2520203.0.113.42")).toBe(
      "/search?q=from%25200.0.0.0",
    );
    expect(scrubIpText("?tag=user%5F2001:db8::1")).toBe("?tag=user%5F0.0.0.0");
    expect(scrubIpText("?q=%7E2001%3Adb8%3A%3A1")).toBe("?q=%7E0.0.0.0");
    expect(scrubIpText("ip%60203.0.113.42")).toBe("ip%600.0.0.0");
    expect(scrubIpText("?h=%5B2001::8a2e:370:7334%5D")).toBe("?h=%5B0.0.0.0%5D");
    expect(scrubIpText("https%3A%2F%2Fuser%40203.0.113.42%2F")).toBe(
      "https%3A%2F%2Fuser%400.0.0.0%2F",
    );
    expect(scrubIpText("ip%09203.0.113.42")).toBe("ip%090.0.0.0");
    expect(scrubIpText("/search?q=from%200.0.0.0")).toBe(
      "/search?q=from%200.0.0.0",
    );
    expect(
      scrubIpText("/edge?a=%091.2.3.4&b=%401.2.3.4&c=%601.2.3.4&d=%3D20::1&e=%3D20%3A%3A1"),
    ).toBe("/edge?a=%090.0.0.0&b=%400.0.0.0&c=%600.0.0.0&d=%3D0.0.0.0&e=%3D0.0.0.0");
    expect(scrubIpText("?ip=2001%3Adb8%3A%3A1%3A%20ok")).toBe("?ip=0.0.0.0%3A%20ok");
    expect(scrubIpText("?ip=2001%3Adb8%3A%3A1%3A")).toBe("?ip=0.0.0.0%3A");
    expect(scrubIpText("?addr=fe80%3A%3A1%25eth0")).toBe("?addr=0.0.0.0%25eth0");

    expect(scrubIpText("2001:db8::1:192.0.2.1")).toBe("0.0.0.0");
    expect(scrubIpText("2001:db8:1:2:3:4:5::")).toBe("0.0.0.0");
    expect(scrubIpText("2001:db8:1:2:3:4:5:6:8080")).toBe("0.0.0.0:8080");
    expect(scrubIpText("X-Forwarded-For:2001:db8::1")).toBe("X-Forwarded-For:0.0.0.0");
    expect(scrubIpText("cafe:2001:db8:1:2:3:4:5:6")).toBe("cafe:0.0.0.0");
    expect(scrubIpText("id_12345:2001:db8::1")).toBe("id_12345:0.0.0.0");
    expect(scrubIpText("deadbeef:2001:db8::1")).toBe("deadbeef:0.0.0.0");
    expect(scrubIpText("16:42:00:2001:0db8:85a3:0000:0000:8a2e:0370:733a")).toBe(
      "16:42:00:0.0.0.0",
    );
    expect(
      scrubIpText("16%3A42%3A00%3A2001%3A0db8%3A85a3%3A0000%3A0000%3A8a2e%3A0370%3A733a"),
    ).toBe("16%3A42%3A00%3A0.0.0.0");
    expect(scrubIpText("https://example.com/mobile/203.0.113.42")).toBe(
      "https://example.com/mobile/0.0.0.0",
    );
    expect(scrubIpText("GET /chrome/198.51.100.7 HTTP/1.1")).toBe(
      "GET /chrome/0.0.0.0 HTTP/1.1",
    );
    expect(scrubIpText("Request from 192.168.1.50.")).toBe("Request from 0.0.0.0.");
    expect(scrubIpText("https://192.168.1.50.nip.io/login")).toBe(
      "https://0.0.0.0.nip.io/login",
    );
    expect(scrubIpText("https://server1.192.168.1.50.nip.io/login")).toBe(
      "https://server1.0.0.0.0.nip.io/login",
    );
    expect(scrubIpText("host.203.0.113.42.example.com")).toBe(
      "host.0.0.0.0.example.com",
    );
    expect(
      scrubIpText(
        "src=2001:0db8:85a3:0000:0000:8a2e:0370:733a Chrome/120.0.0.1 client=198.51.100.42",
      ),
    ).toBe("src=0.0.0.0 Chrome/120.0.0.1 client=0.0.0.0");

    expect(scrubIpText("OID 1.2.3.4.5 ok")).toBe("OID 1.2.3.4.5 ok");
    expect(scrubIpText("2001:db8:1:2:3:4:5:6:7")).toBe("2001:db8:1:2:3:4:5:6:7");
    expect(scrubIpText("2001::1:2:3:4:5:6:7")).toBe("2001::1:2:3:4:5:6:7");
    expect(scrubIpText("2001%3Adb8%3A1%3A2%3A3%3A4%3A5%3A6%3A7")).toBe(
      "2001%3Adb8%3A1%3A2%3A3%3A4%3A5%3A6%3A7",
    );
    const realUa =
      "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0.1.2 Mobile/15E148 Safari/604.1";
    expect(scrubIpText(realUa)).toBe(realUa);
  });
});
