// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import { getDuckDBEngine } from "./dashboard/test-fixtures";
import { ALL_TABLE_FIELDS, createNodeBackend, FIELD_DUCKDB_TYPES, type DuckDBReadContext } from "./dashboard/duckdb";
import {
  CLOUD_INSIGHT_DETECTORS, insightScanColumns, queryCloudCacheCollapse, queryCloudInsights,
} from "./insight-scans";
import { handleInsightAvailability, INSIGHT_DEFINITIONS } from "./insights";
import { escapeSqlLiteral } from "./sql-validator";

const tableRows = (table: unknown) => (table as { toArray(): Record<string, unknown>[] }).toArray();

const settings = vi.hoisted(() => ({ ids: new Set<string>() }));
vi.mock("./active-log-fields", () => ({ cloudActiveLogFieldIds: vi.fn(async () => settings.ids) }));
// The fields `seedRichHistory` logs, as the service's log field settings would enable them.
const SEEDED_FIELDS = [
  "timestamp", "url", "ip", "status", "cache", "elapsed", "city", "region", "country", "asn", "p_type", "pop", "ua",
  "referer", "method", "transport",
  "ja4", "ja3", "tls_ciphers_sha", "waf", "waf_sig", "waf_resp", "ost", "oip", "rid", "prid", "edge", "ottfb",
  "resp_bytes", "ttl", "hits", "age", "oretries", "resp_header_content_encoding",
  "server_region", "ttfb", "req_bytes", "req_header_bytes", "oconnect_ms", "ploss", "rtt_var", "retrans",
  "metro", "tcp_rtt", "c_type", "c_speed", "delivery_rate", "conn_requests", "lat", "lon", "is_shield", "edge_sid",
];

const engine = getDuckDBEngine();
const end = "2026-01-03T00:00:00.000Z";
const endMs = Date.parse(end);
const signal = new AbortController().signal;
const body = { service_id: "example", window_size_hrs: 1, baseline_hours: 48, clamp_end: end };
const options = { signal, maskIps: false, filters: [] };

beforeEach(async () => {
  await engine.reset();
  engine.setPresentColumnsOverride(null);
  settings.ids = new Set(SEEDED_FIELDS);
});

async function seedRichHistory(nonAuth403 = false, includeAllCloudExtras = false) {
  const baseline = endMs - 26 * 3_600_000;
  const current = endMs - 1800_000;
  await engine.executeSql(`INSERT INTO requests
    (scoped_key, timestamp, ts_ms, url, ip, status, cache, elapsed, city, region, country, asn, p_type, pop, ua, referer, method, transport,
     ja4, ja3, tls_ciphers_sha, waf_sig, ost, oip, edge, rid, prid, ottfb,
     resp_bytes, resp_header_content_encoding, server_region, ttfb, req_bytes, req_header_bytes, oconnect_ms, ploss, rtt_var, retrans,
     metro, tcp_rtt, delivery_rate, c_type, c_speed)
    SELECT 'baseline', epoch_ms(${baseline}), ${baseline},
      CASE WHEN range >= 240 THEN '/bundle.js' ELSE '/login' END,
      CASE WHEN range >= 240 THEN '192.0.2.2' ELSE '192.0.2.1' END,
      200, 'HIT', 100000, 'Example City', 'CA', 'US', 64500,
      '', CASE WHEN range >= 10 AND range < 20 THEN 'DCA' ELSE 'IAD' END,
      'baseline-browser', '', 'GET', 'quic',
      'ja4_spike', 'ja3_spike', 'cipher_spike', '', 200, CASE WHEN range < 110 THEN '10.0.0.1' ELSE '10.0.0.2' END,
      CASE WHEN range < 10 THEN true WHEN range < 20 THEN false ELSE NULL END,
      CASE WHEN range < 10 THEN 'b-rid-' || range ELSE NULL END,
      CASE WHEN range >= 10 AND range < 20 THEN 'b-rid-' || (range - 10) ELSE NULL END,
      CASE WHEN range < 10 THEN 30000 WHEN range < 20 THEN 10000 WHEN range < 80 THEN 100000 ELSE NULL END,
      4096, 'gzip', 'US-East', 0.05, 512, 512,
      CASE WHEN range >= 20 AND range < 80 THEN 20 ELSE NULL END,
      0.005, 5, 0,
      511, 20000, 10000000, 'wifi', 'broadband'
      FROM range(300)`);
  await engine.executeSql(`INSERT INTO requests
    (scoped_key, timestamp, ts_ms, url, ip, status, cache, elapsed, city, region, country, asn, p_type, pop, ua, referer, method, transport,
     ja4, ja3, tls_ciphers_sha, waf_sig, ost, oip, edge, rid, prid, ottfb,
     resp_bytes, resp_header_content_encoding, server_region, ttfb, req_bytes, req_header_bytes, oconnect_ms)
    SELECT 'current', epoch_ms(${current}), ${current},
      CASE WHEN range >= 90 AND range < 100 THEN '/bundle.js' WHEN ${nonAuth403} AND range >= 100 THEN '/assets/protected.css' ELSE '/login' END,
      '192.0.2.2', CASE WHEN range < 90 THEN 503 WHEN range < 100 THEN 200 ELSE 403 END, 'MISS',
      CASE WHEN range % 5 = 0 THEN 3000000 ELSE 100000 END,
      'New City', 'ON', 'CA', 64501, 'hosting',
      CASE WHEN range >= 10 AND range < 20 THEN 'DCA' ELSE 'IAD' END,
      'new-agent', 'https://example.test/spam', 'POST', 'tcp',
      'ja4_spike', 'ja3_spike', 'cipher_spike', '', 200, CASE WHEN range < 110 THEN '10.0.0.1' ELSE '10.0.0.2' END,
      CASE WHEN range < 10 THEN true WHEN range < 20 THEN false ELSE NULL END,
      CASE WHEN range < 10 THEN 'c-rid-' || range ELSE NULL END,
      CASE WHEN range >= 10 AND range < 20 THEN 'c-rid-' || (range - 10) ELSE NULL END,
      CASE WHEN range < 10 THEN 110000 WHEN range < 20 THEN 10000 WHEN range < 40 THEN 2500000 ELSE NULL END,
      4096, 'identity', 'US-East', 0.5, 8192, 8192,
      CASE WHEN range >= 20 AND range < 40 THEN 800 ELSE NULL END
      FROM range(220)`);
  await engine.executeSql(`INSERT INTO requests
    (scoped_key, timestamp, ts_ms, url, ip, status, cache, elapsed, city, region, country, pop, ost, oip)
    SELECT 'baseline', epoch_ms(${baseline}), ${baseline}, '/pass', '192.0.2.1',
      200, 'HIT', 100000, 'Example City', 'CA', 'US', 'IAD', 200, '10.0.0.2' FROM range(100)`);
  await engine.executeSql(`INSERT INTO requests
    (scoped_key, timestamp, ts_ms, url, ip, status, cache, elapsed, city, region, country, asn, pop,
     ja4, ja3, tls_ciphers_sha, waf_sig, ost, oip, ploss, rtt_var, retrans, ttl, hits, age, oretries,
     metro, tcp_rtt, delivery_rate)
    SELECT 'current', epoch_ms(${current}), ${current}, '/pass', '192.0.2.' || (10 + (range % 10)),
      503, 'PASS', 3000000, 'Example City', 'CA', 'US', 64500, 'IAD',
      'ja4_spike', 'ja3_spike', 'cipher_spike', CASE WHEN range < 10 THEN 'SQLI' ELSE '' END, 502, '10.0.0.99',
      0.15, 50, 2, 300, 0, 10, 2,
      511, 80000, 2000000
      FROM range(50)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status)
    SELECT 'current', epoch_ms(${current}), ${current}, '/missing/' || range,
      '192.0.2.4', 404 FROM range(30)`);
  if (!includeAllCloudExtras) return;

  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, conn_requests)
    SELECT 'baseline', epoch_ms(${baseline}), ${baseline}, '/ok', '198.51.100.15', 200, 'GB', 2 FROM range(50)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country)
    SELECT 'current', epoch_ms(${current}), ${current}, '/wp-login.php', '198.51.100.10', 200, 'GB' FROM range(5)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country)
    SELECT 'current', epoch_ms(${current} - 1200000 + range * 240000), ${current} - 1200000 + range * 240000,
      CASE WHEN range % 3 = 0 THEN '/.env' WHEN range % 3 = 1 THEN '/.git/config' ELSE '/wp-admin' END,
      '198.51.100.11', 200, 'GB' FROM range(6)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, resp_bytes, ua)
    SELECT 'current', epoch_ms(${current}), ${current}, '/img/hero.jpg', '198.51.100.12', 200, 'GB', 200000, 'Mozilla/5.0 (iPhone)' FROM range(10)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, referer)
    SELECT 'current', epoch_ms(${current}), ${current}, '/deep/path/' || (range % 10), '198.51.100.13', 200, 'GB', '' FROM range(50)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, edge_sid)
    SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.14', 200, 'GB', 'sess-' || range FROM range(20)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, conn_requests)
    SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.15', 200, 'GB', 600 FROM range(10)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, c_type, c_speed)
    SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.16', 200, 'GB', 'cellular', '3g' FROM range(30)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, ja4, p_type, asn)
    SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.' || (100 + range), 200, 'GB', 't13_res_fp', 'residential', 7000 + (range % 6) FROM range(35)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, ua)
    SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.20', 200, 'GB', 'Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36' FROM range(500)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, ua, referer, resp_bytes)
    SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.21', 200, 'GB', 'GPTBot/1.2 (+https://openai.com/gptbot)', '', 200000 FROM range(50)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, ja4, pop, lat, lon, tcp_rtt, is_shield)
    SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.22', 200, 'GB', 't13_dist_fp', 'IAD', -33.87, 151.21, 5000, FALSE FROM range(3)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, country, ua, ja4)
    SELECT 'current', epoch_ms(${current} - 200000 + range * 10000), ${current} - 200000 + range * 10000, '/poll', '198.51.100.23', 200, 'GB', 'CustomClient/1.0', 't13_cadence_fp' FROM range(15)`);
}

describe("local Parquet insight scans", () => {
  it("executes every advertised Cloud algorithm against measured request data", async () => {
    await seedRichHistory(false, true);
    const result = await queryCloudInsights(body, options);
    expect(result.insights.map((card) => card.id).sort()).toEqual([...CLOUD_INSIGHT_DETECTORS].sort());
    for (const card of result.insights) {
      expect(card.items.length, `${card.id} should detect the seeded anomaly`).toBeGreaterThan(0);
      expect(card.severity).not.toBe("clean");
    }
    expect(result.window_total_requests).toBe(1034);
    expect(result.insights.find((card) => card.id === "cache_collapse")?.items[0])
      .toMatchObject({ label: "/login", current_val: 0, baseline_val: 100 });
    expect(result.insights.find((card) => card.id === "latency_regression")?.items[0].current_val).toBe(3000);
    expect(result.insights.find((card) => card.id === "credential_enumeration")?.items[0])
      .toMatchObject({ label: "192.0.2.2", current_val: 120 });
    expect(result.unsupported_detectors).toEqual([]);
    const availability = handleInsightAvailability("example", settings.ids);
    expect(availability.insights.filter((d) => d.available).map((d) => d.id).sort())
      .toEqual(result.insights.map((card) => card.id).sort());
  });

  it("scopes every detector by filters and does not treat non-auth 403s as credential attacks", async () => {
    await seedRichHistory(true);
    const result = await queryCloudInsights(body, {
      ...options, filters: [{ field: "country", mode: "include", value: "US" }],
    });
    expect(result.window_total_requests).toBe(50);
    expect(result.insights.find((card) => card.id === "credential_enumeration")?.items).toEqual([]);
    expect(result.insights.find((card) => card.id === "new_country_traffic")?.items).toEqual([]);
    const allCountries = await queryCloudInsights(body, options);
    expect(allCountries.insights.find((card) => card.id === "credential_enumeration")?.severity).toBe("clean");
  });

  it("weights sampled request totals and reports estimate metadata", async () => {
    await engine.reset();
    const current = endMs - 30 * 60_000;
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache, sample_prob)
      VALUES
        ('sampled', epoch_ms(${current}), ${current}, '/sampled', 'HIT', 0.25),
        ('invalid', epoch_ms(${current + 1}), ${current + 1}, '/invalid', 'HIT', 0)`);
    settings.ids = new Set(["timestamp", "url", "cache", "sample_prob"]);

    const result = await queryCloudInsights(body, options);

    expect(result.window_total_requests).toBe(5);
    expect(result).toMatchObject({
      _approx: true,
      sampling: { weighted: true, min_sample_prob: 0.25 },
      pending: false,
    });
  });

  it("weights sampled detector counts across a near-threshold boundary", async () => {
    await engine.reset();
    const baseline = endMs - 12.5 * 3_600_000;
    const current = endMs - 30 * 60_000;
    await engine.executeSql(`INSERT INTO requests
      (scoped_key, timestamp, ts_ms, country, sample_prob)
      VALUES
        ('baseline', epoch_ms(${baseline}), ${baseline}, 'US', 1),
        ('sampled-1', epoch_ms(${current}), ${current}, 'CA', 0.5),
        ('sampled-2', epoch_ms(${current + 1}), ${current + 1}, 'CA', 0.5)`);
    settings.ids = new Set(["timestamp", "country", "sample_prob"]);

    const result = await queryCloudInsights(
      { ...body, baseline_hours: 12, detectors: ["new_country_traffic"] },
      options,
    );

    expect(result.insights[0]).toMatchObject({
      id: "new_country_traffic",
      severity: "info",
      items: [{ label: "CA", current_val: 4 }],
    });
    expect(result.estimates?.approximate).toContain("new_country_traffic");
  });

  it("runs only what the log field settings enable, whatever the files hold, and flags insufficient history", async () => {
    await seedRichHistory();
    settings.ids = new Set();
    const empty = await queryCloudInsights(body, options);
    expect(empty.insights).toEqual([]);
    expect(empty.unavailable_detectors).toHaveLength(INSIGHT_DEFINITIONS.length);
    await engine.reset();
    settings.ids = new Set(["timestamp", "url", "cache"]);
    const current = endMs - 1800_000;
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      VALUES ('current', epoch_ms(${current}), ${current}, '/only-current', 'MISS')`);
    const read = engine.readContext();
    const execute = vi.spyOn(read, "executeSql");
    const recent = await queryCloudInsights(body, { ...options, engine: read });
    expect(recent.insights.length).toBeGreaterThan(0);
    expect(recent.insights.every((card) => card.severity === "info" && card.summary.includes("Not evaluated"))).toBe(true);
    expect(execute.mock.calls).toHaveLength(1);
    execute.mockRestore();
  });

  it("masks all IP evidence and queries real cache-collapse detail", async () => {
    await seedRichHistory();
    const masked = await queryCloudInsights(body, { ...options, maskIps: true });
    expect(masked.insights.find((card) => card.id === "credential_enumeration")?.items[0].label).toBe("192.0.2.xxx");
    expect(JSON.stringify(masked)).not.toContain("192.0.2.2");
    const detail = await queryCloudCacheCollapse({ ...body, url: "/login" }, { signal, maskIps: true });
    expect(detail).toMatchObject({ window_hit_rate: 0, baseline_hit_rate: 100, has_data: true, clusters: [] });
    expect(detail.timeline.length).toBeGreaterThanOrEqual(2);
    expect(detail.timeline.every((pt) => pt.hit_rate >= 0 && pt.hit_rate <= 1)).toBe(true);
    expect(detail.recent_misses).toHaveLength(50);
    expect(detail.recent_misses.every((row) => row.ip === "192.0.2.xxx")).toBe(true);
  });

  it("runs current-window detectors without a baseline and keeps concurrent scopes isolated", async () => {
    await seedRichHistory();
    const [canada, unitedStates] = await Promise.all([
      queryCloudInsights(body, { ...options, filters: [{ field: "country", mode: "include", value: "CA" }] }),
      queryCloudInsights(body, { ...options, filters: [{ field: "country", mode: "include", value: "US" }] }),
    ]);
    expect(canada.window_total_requests).toBe(220);
    expect(unitedStates.window_total_requests).toBe(50);
    expect(canada.insights.find((card) => card.id === "tail_latency")?.items[0].label).toBe("/login");
    expect(canada.insights.find((card) => card.id === "cache_collapse")?.summary).toContain("Not evaluated");
    expect(unitedStates.insights.find((card) => card.id === "cacheability_regression")?.items[0].label).toBe("/pass");
    expect(unitedStates.insights.find((card) => card.id === "tail_latency")?.items).toEqual([]);
  });

  it("honors fractional windows and the selected short baseline", async () => {
    const baseline = endMs - 75 * 60_000;
    const current = endMs - 5 * 60_000;
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      SELECT 'baseline', epoch_ms(${baseline}), ${baseline}, '/short', 'HIT' FROM range(100)`);
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      SELECT 'current', epoch_ms(${current}), ${current}, '/short', 'MISS' FROM range(20)`);
    const result = await queryCloudInsights({ ...body, window_size_hrs: 0.25, baseline_hours: 1 }, options);
    expect(result.window_hours).toBe(0.25);
    expect(result.window_start).toBe(new Date(endMs - 15 * 60_000).toISOString());
    expect(result.insights.find((card) => card.id === "cache_collapse")?.severity).toBe("critical");
  });

  it("reads only the columns a projected Insights load fetches", async () => {
    const filters = [{ field: "host", value: "example.com", mode: "include" as const }];
    const columns = insightScanColumns(filters);
    expect(columns).toContain("host");
    expect(insightScanColumns([])).not.toContain("host");
    const backend = await createNodeBackend();
    try {
      // Only the projected columns exist, so any other column reference fails to bind.
      const physical = columns.filter((column) => column !== "timestamp" && column !== "ts_ms");
      await backend.query(`CREATE TABLE requests AS SELECT ts_ms, epoch_ms(ts_ms)::TIMESTAMPTZ AS "timestamp",
        ${physical.map((column) => `NULL::${FIELD_DUCKDB_TYPES[column]} AS "${column}"`).join(", ")}
        FROM (VALUES (${endMs - 1800_000}::BIGINT), (${endMs - 40 * 3_600_000}::BIGINT)) rows(ts_ms)`);
      await backend.query(`UPDATE requests SET host = 'example.com', url = '/a', status = 200, cache = 'MISS'`);
      const sqls: string[] = [];
      const read = {
        executeSql: async (sql: string) => {
          sqls.push(sql);
          return tableRows(await backend.query(sql)).map((row) => Object.fromEntries(Object.entries({ ...row })
            .map(([key, value]) => [key, typeof value === "bigint" ? Number(value) : value])));
        },
        getPresentColumns: async () => new Set(ALL_TABLE_FIELDS),
        getCustomColumnTypes: () => new Map(),
      } as unknown as DuckDBReadContext;
      await queryCloudInsights(body, { ...options, filters, engine: read });
      await queryCloudCacheCollapse({ ...body, url: "/a" }, { signal, maskIps: false, engine: read });
      expect(sqls.length).toBeGreaterThan(8);
    } finally {
      await backend.dispose();
    }
  });

  it("evaluates the deferred detectors from their own column projection exactly as the full scan", async () => {
    await seedRichHistory();
    const deferred = ["city_latency_regressions", "pop_latency_regression", "asn_hosting_shift"];
    const full = await queryCloudInsights(body, options);
    const columns = insightScanColumns([], deferred);
    for (const unneeded of ["ua", "referer", "method", "transport"]) expect(columns).not.toContain(unneeded);
    const physical = columns.filter((column) => column !== "timestamp" && column !== "ts_ms");
    const rows = await engine.executeSql(`SELECT ts_ms, ${physical.map((c) => `"${c}"`).join(", ")} FROM requests`);
    const literal = (value: unknown) => value == null ? "NULL"
      : typeof value === "string" ? `'${escapeSqlLiteral(value)}'` : String(value);
    const backend = await createNodeBackend();
    try {
      // Only the projected columns exist, so any other column reference fails to bind.
      await backend.query(`CREATE TABLE requests AS SELECT ts_ms::BIGINT AS ts_ms,
        epoch_ms(ts_ms::BIGINT)::TIMESTAMPTZ AS "timestamp",
        ${physical.map((column) => `"${column}"::${FIELD_DUCKDB_TYPES[column]} AS "${column}"`).join(", ")}
        FROM (VALUES ${rows.map((row) => `(${["ts_ms", ...physical].map((c) => literal(row[c])).join(", ")})`).join(", ")})
        v(ts_ms, ${physical.map((c) => `"${c}"`).join(", ")})`);
      const read = {
        executeSql: async (sql: string) => tableRows(await backend.query(sql)).map((row) => Object.fromEntries(
          Object.entries({ ...row }).map(([key, value]) => [key, typeof value === "bigint" ? Number(value) : value]))),
        // A projected file still reports its source file's columns.
        getPresentColumns: () => engine.getPresentColumns(),
        getCustomColumnTypes: () => new Map(),
      } as unknown as DuckDBReadContext;
      const followUp = await queryCloudInsights({ ...body, detectors: deferred }, { ...options, engine: read });

      expect(followUp.insights.map((card) => card.id).sort()).toEqual(deferred.sort());
      expect(followUp.insights).toEqual(full.insights.filter((card) => deferred.includes(card.id)));
      for (const card of followUp.insights) expect(card.items.length, card.id).toBeGreaterThan(0);
      expect(followUp.unavailable_detectors).toEqual([]);
      expect(followUp).not.toHaveProperty("deferred_detectors");
    } finally {
      await backend.dispose();
    }
  });

  it("evaluates 24h baseline detectors when baseline logs start inside [start, windowStart) and service history spans >=24h", async () => {
    // Mirrors a typical Cloud service's default adaptive window: 24h window vs 24h baseline, ~58h total history,
    // with first matching baseline row inside [start, windowStart) so (windowStart - first_ms) < 24h.
    const w24Body = { service_id: "example", window_size_hrs: 24, baseline_hours: 24, clamp_end: end };
    const baselineTs = endMs - 47 * 3_600_000; // 23h before windowStart (47h before end)
    const currentTs = endMs - 1800_000;
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      SELECT 'baseline', epoch_ms(${baselineTs}), ${baselineTs}, '/hot', 'HIT' FROM range(200)`);
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      SELECT 'current', epoch_ms(${currentTs}), ${currentTs}, '/hot', 'MISS' FROM range(50)`);
    const result = await queryCloudInsights(w24Body, {
      ...options,
      earliestLogAtMs: endMs - 58 * 3_600_000,
    });
    const card = result.insights.find((c) => c.id === "cache_collapse");
    expect(card?.summary).not.toContain("Not evaluated");
    expect(card?.severity).toBe("critical");
  });

  it("executes session_harvesting over edge_sid", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, edge_sid)
      SELECT 'baseline', epoch_ms(${baseline}), ${baseline}, '/ok', '198.51.100.1', 200, 'b-esid' FROM range(50)`);
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, edge_sid)
      SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.50', 200, 'esid-' || range FROM range(20)`);
    settings.ids = new Set(["timestamp", "url", "ip", "status", "edge_sid"]);
    const res = await queryCloudInsights(body, options);
    const card = res.insights.find((c) => c.id === "session_harvesting");
    expect(card?.severity).toBe("warning");
    expect(card?.items[0]).toMatchObject({ label: "198.51.100.50", current_val: 20 });
  });

  it("narrows single-detector follow-up projections and binds cleanly on partial url/ip column sets", async () => {
    const probeCols = insightScanColumns([], ["new_probe_urls"]);
    expect(probeCols.sort()).toEqual(["sample_prob", "status", "timestamp", "ts_ms", "url"]);
    const abuseCols = insightScanColumns([], ["connection_abuse"]);
    expect(abuseCols.sort()).toEqual(["conn_requests", "ip", "sample_prob", "timestamp", "ts_ms"]);
    const connMixCols = insightScanColumns([], ["connection_type_mix"]);
    expect(connMixCols.sort()).toEqual(["c_speed", "c_type", "sample_prob", "timestamp", "ts_ms"]);
  });

  it("rejects malformed ranges and surfaces failed local scans", async () => {
    await expect(queryCloudInsights({ ...body, window_size_hrs: Number.NaN }, options))
      .rejects.toThrow("Invalid insight analysis window");
    await seedRichHistory();
    const read = engine.readContext();
    const execute = vi.spyOn(read, "executeSql").mockRejectedValueOnce(new Error("Local query failed"));
    await expect(queryCloudInsights(body, { ...options, engine: read })).rejects.toThrow("Local query failed");
    execute.mockRestore();
  });
});
