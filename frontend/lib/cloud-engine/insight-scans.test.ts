// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import { getDuckDBEngine } from "./dashboard/test-fixtures";
import { ALL_TABLE_FIELDS, createNodeBackend, FIELD_DUCKDB_TYPES, type DuckDBReadContext } from "./dashboard/duckdb";
import {
  CLOUD_INSIGHT_DETECTORS, hasBaselineFingerprintCoverage, insightFollowUpChunks, insightScanColumns, queryCloudCacheCollapse, queryCloudInsights, weightInsightAggregateSql,
} from "./insight-scans";
import { emptyAgg, type Rollup, type RollupResult } from "./dashboard/rollup-query";
import { POSITIVE_STATUS_COVERAGE, UNSAMPLED_INSIGHT_COVERAGE } from "./insights-residual";
import { handleInsightAvailability, INSIGHT_DEFINITIONS, SELECTABLE_FINGERPRINT_INPUT_DETECTORS } from "./insights";
import { escapeSqlLiteral } from "./sql-validator";
import { GENERATED_CLOUD_WIRE_SLOTS, GENERATED_INSIGHT_SUMMARY_CONTRACT } from "../generated/catalogMeta.generated";

const tableRows = (table: unknown) => (table as { toArray(): Record<string, unknown>[] }).toArray();

const settings = vi.hoisted(() => ({ ids: new Set<string>() }));
vi.mock("./active-log-fields", () => ({ cloudActiveLogFieldIds: vi.fn(async () => settings.ids) }));
const SEEDED_FIELDS = [
  "timestamp", "url", "ip", "status", "cache", "elapsed", "city", "region", "country", "asn", "p_type", "pop", "ua",
  "referer", "method", "transport",
  "ja4", "ja3", "tls_ciphers_sha", "waf", "waf_sig", "waf_resp", "ost", "oip", "rid", "prid", "edge", "ottfb",
  "resp_bytes", "ttl", "hits", "age", "oretries", "resp_header_content_encoding",
  "server_region", "ttfb", "req_bytes", "req_header_bytes", "oconnect_ms", "ploss", "rtt_var", "retrans",
  "metro", "tcp_rtt", "c_type", "c_speed", "delivery_rate", "conn_requests", "lat", "lon", "is_shield", "edge_sid",
  "resp_vary", "ddos_detected", "fastly_error",
];

const engine = getDuckDBEngine();
const end = "2026-01-03T00:00:00.000Z";
const endMs = Date.parse(end);
const signal = new AbortController().signal;
const body = { service_id: "example", window_size_hrs: 1, baseline_hours: 48, clamp_end: end };
const options = { signal, maskIps: false, filters: [] };

function sourceMarker(fields: string[], trusted = true): string {
  const slots = fields.map((field) => GENERATED_CLOUD_WIRE_SLOTS[field]).filter((slot) => slot !== undefined);
  const bytes = new Uint8Array(32);
  for (const slot of slots) bytes[Math.floor(slot / 8)] |= 1 << (slot % 8);
  if (trusted) bytes[31] |= 128;
  const custom = fields.filter((field) => GENERATED_CLOUD_WIRE_SLOTS[field] === undefined);
  return `${[...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:${custom.join(",")}`;
}

function insertCovered(sql: string) {
  const marker = sourceMarker([...SEEDED_FIELDS, "host"]);
  const marked = sql.replace(/(INSERT INTO requests\s*\()([^)]*)(\)\s*SELECT\s+)/i,
    `$1_fla_source_fields_v1, $2$3'${marker}', `);
  return engine.executeSql(marked);
}

beforeEach(async () => {
  await engine.reset();
  engine.setPresentColumnsOverride(null);
  settings.ids = new Set(SEEDED_FIELDS);
});

async function seedRichHistory(nonAuth403 = false, includeAllCloudExtras = false) {
  const engine = { executeSql: insertCovered };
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
      CASE WHEN range < 10 THEN 30000 WHEN range < 20 THEN 10000 WHEN range < 120 THEN 100000 ELSE NULL END,
      4096, 'gzip', 'US-East', 0.05, 512, 512,
      CASE WHEN range >= 20 AND range < 120 THEN 20 ELSE NULL END,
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
      CASE WHEN range < 10 THEN 110000 WHEN range < 20 THEN 10000 WHEN range < 70 THEN 2500000 ELSE NULL END,
      4096, 'identity', 'US-East', 0.5, 8192, 8192,
      CASE WHEN range >= 20 AND range < 70 THEN 800 ELSE NULL END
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
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, status, cache, resp_vary, ddos_detected, fastly_error)
    SELECT 'current', epoch_ms(${current}), ${current}, '/vary-frag', 200, 'MISS', 'cookie,accept-encoding', TRUE, 'ERANGE' FROM range(25)`);
}

describe("local Parquet insight scans", () => {
  it("registers an evaluator for every declared JA3/JA4 alternative", () => {
    const declared = INSIGHT_DEFINITIONS.filter((definition) =>
      definition.required_any_fields?.includes("ja3") && definition.required_any_fields.includes("ja4"),
    ).map((definition) => definition.id).sort();
    expect([...SELECTABLE_FINGERPRINT_INPUT_DETECTORS].sort()).toEqual(declared);
  });

  it("projects every declared required field for a detector follow-up", () => {
    for (const definition of INSIGHT_DEFINITIONS) {
      const projected = new Set(insightScanColumns([], [definition.id]));
      const missing = definition.required_fields.filter((field) => !projected.has(field));
      expect(missing, definition.id).toEqual([]);
      for (const field of definition.required_any_fields ?? []) {
        expect(projected.has(field), `${definition.id}: ${field}`).toBe(true);
      }
    }
  });

  it("uses one request scan for unfiltered Insight totals and coverage metadata", async () => {
    const current = endMs - 1800_000;
    const baseline = endMs - 26 * 3_600_000;
    const marker = sourceMarker(["timestamp", "url", "status", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, status, sample_prob, _fla_source_fields_v1)
      VALUES
        (epoch_ms(${baseline}), ${baseline}, '/baseline', 200, 1, '${marker}'),
        (epoch_ms(${current}), ${current}, '/current', 200, 1, '${marker}')`);

    settings.ids = new Set();
    const readContext = engine.readContext();
    const executeSql = vi.spyOn(readContext, "executeSql");
    try {
      const result = await queryCloudInsights(body, { ...options, engine: readContext });
      const metadataScans = executeSql.mock.calls
        .map(([sql]) => sql)
        .filter((sql) => sql.includes("FROM requests")
          && (sql.includes("window_min_sample_prob") || sql.includes("_fla_source_fields_v1 AS marker")));

      expect(metadataScans).toHaveLength(1);
      expect(result.window_total_requests).toBe(1);
    } finally {
      executeSql.mockRestore();
    }
  });

  it.each([
    { markerCount: 256, expectedReason: undefined },
    { markerCount: 257, expectedReason: "source_coverage" },
  ])("keeps marker coverage conservative at $markerCount groups", async ({ markerCount, expectedReason }) => {
    const current = endMs - 1800_000;
    const values = Array.from({ length: markerCount }, (_, index) => {
      const ts = current + index;
      const marker = sourceMarker(["timestamp", "url", "oretries", "sample_prob", `custom_${index}`]);
      return `(epoch_ms(${ts}), ${ts}, '/example', 1, 1, '${marker}')`;
    });
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, oretries, sample_prob, _fla_source_fields_v1)
      VALUES ${values.join(",")}`);

    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, options);
    expect(result.insights.map((card) => card.id)).toContain("origin_retries");
    expect(result.insights.find((card) => card.id === "origin_retries")?.not_evaluated)
      .toEqual(expectedReason ? { reason: expectedReason } : undefined);
  });

  it("does not claim a definitive raw follow-up when historical source coverage is unknown", async () => {
    const current = endMs - 1800_000;
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, oretries)
      VALUES (epoch_ms(${current}), ${current}, '/example', 10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, options);
    expect(result.insights.find((card) => card.id === "origin_retries")?.not_evaluated)
      .toEqual({ reason: "source_coverage" });
  });

  it("reports observed retry evidence as a lower bound when sampling is unknown", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "oretries"], false);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, oretries, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/example', range + 1, '${marker}' FROM range(5)`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "warning",
      summary: expect.stringContaining("observed"),
      items: [{ label: "/example", current_val: 5, baseline_val: null, unit: "observed requests with retries" }],
    });
    expect(result.insights[0].not_evaluated).toBeUndefined();
    expect(result.estimates?.lower_bound).toContain("origin_retries");
  });

  it.each([
    ["explicit zero", "0", 0],
    ["mixed", "CASE WHEN range < 6 THEN 1 ELSE 2 END", 1.4],
  ])("reports %s measured hits without inventing a TTL baseline", async (_label, hits, expected) => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "ttl", "hits", "age", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, ttl, hits, age, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/example', 300, ${hits}, 20, 1, '${marker}' FROM range(10)`);

    const result = await queryCloudInsights({ ...body, detectors: ["cache_ttl_mismatch"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "warning",
      items: [{
        label: "/example", current_val: expected, baseline_val: null, unit: "avg hits",
        meta: { avg_ttl_s: 300, avg_hits: expected, avg_age_s: 20, samples: 10 },
      }],
    });
  });

  it("does not evaluate TTL inefficiency when historical hits capture is unknown", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "ttl", "age", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, ttl, hits, age, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/example', 300, 0, 20, 1, '${marker}' FROM range(10)`);

    const result = await queryCloudInsights({ ...body, detectors: ["cache_ttl_mismatch"] }, options);
    expect(result.insights[0]).toMatchObject({
      items: [],
      not_evaluated: { reason: "source_coverage" },
    });
  });

  it("keeps the highest TTL findings when their measured hits are lower", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "ttl", "hits", "age", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, ttl, hits, age, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/a' || lpad(CAST(g.range AS VARCHAR), 2, '0'),
        100 + g.range, CASE WHEN g.range = 15 OR r.range < 5 THEN 1 ELSE 2 END, 20, 1, '${marker}'
      FROM range(16) g CROSS JOIN range(10) r`);

    const result = await queryCloudInsights({ ...body, detectors: ["cache_ttl_mismatch"] }, options);
    const items = result.insights[0].items;
    expect(items.map((item) => item.label))
      .toEqual(Array.from({ length: 15 }, (_, i) => `/a${String(15 - i).padStart(2, "0")}`));
    expect(items[0]).toMatchObject({ current_val: 1, baseline_val: null, unit: "avg hits" });
  });

  it("limits and rounds certified raw retry findings consistently", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "oretries", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, oretries, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/a' || lpad(CAST(g.range AS VARCHAR), 2, '0'),
        CASE WHEN r.range = 0 THEN 2 ELSE 1 END, 1, '${marker}'
      FROM range(17) g CROSS JOIN range(8) r`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, options);
    expect(result.insights[0].items.map((item) => [item.label, item.current_val]))
      .toEqual(Array.from({ length: 10 }, (_, i) => [`/a${String(i).padStart(2, "0")}`, 1.12]));
    expect(result.insights[0].items.map((item) => item.baseline_val)).toEqual(Array(10).fill(null));
  });

  it("does not rule out retries from fewer than five observed requests when sampling is unknown", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "oretries"], false);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, oretries, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/example', 1, '${marker}' FROM range(4)`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, options);
    expect(result.insights[0].items).toEqual([]);
    expect(result.insights[0].not_evaluated).toEqual({ reason: "sampling" });
  });

  it("checks raw window and baseline separately and accepts covered empty values", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const baselineMarker = sourceMarker(["timestamp", "status"]);
    const windowMarker = sourceMarker(["timestamp", "url", "status", "oretries"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '${baselineMarker}'),
             (epoch_ms(${current}), ${current}, '${windowMarker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["error_spikes", "origin_retries"] }, options);
    expect(result.insights.find((card) => card.id === "error_spikes")?.not_evaluated)
      .toEqual({ reason: "source_coverage" });
    expect(result.insights.find((card) => card.id === "origin_retries")?.not_evaluated).toBeUndefined();
  });

  it("accepts covered empty fields in both raw periods", async () => {
    const marker = sourceMarker(["timestamp", "url", "status"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, status, _fla_source_fields_v1)
      VALUES (epoch_ms(${endMs - 26 * 3_600_000}), ${endMs - 26 * 3_600_000}, 200, '${marker}'),
             (epoch_ms(${endMs - 1800_000}), ${endMs - 1800_000}, 200, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["error_spikes"] }, options);
    expect(result.insights.find((card) => card.id === "error_spikes")?.not_evaluated).toBeUndefined();
    expect(result.insights.find((card) => card.id === "error_spikes")?.items).toEqual([]);
  });

  it("does not rule out error spikes from captured but null statuses", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "status", "oretries", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, status, oretries, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '/a', 200, 0, 1, '${marker}' FROM range(100)`);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, status, oretries, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/a',
        CASE WHEN range = 0 THEN 500 ELSE NULL END, 1, 1, '${marker}' FROM range(100)`);
    const result = await queryCloudInsights({ ...body, detectors: ["error_spikes", "origin_retries"] }, options);
    expect(result.insights.find((card) => card.id === "error_spikes")?.not_evaluated)
      .toEqual({ reason: "value_coverage" });
    expect(result.insights.find((card) => card.id === "origin_retries")).toMatchObject({
      severity: "warning", items: [{ label: "/a", current_val: 1 }],
    });
  });

  it.each([null, 0, -1])("rejects baseline status %s without blocking retries", async (status) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "status", "oretries", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, status, oretries, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '/a', ${status ?? "NULL"}, 0, 1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/a', 500, 1, 1, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["error_spikes", "origin_retries"] }, options);
    expect(result.insights.find((card) => card.id === "error_spikes")?.not_evaluated)
      .toEqual({ reason: "value_coverage" });
    expect(result.insights.find((card) => card.id === "origin_retries")?.not_evaluated).toBeUndefined();
  });

  it("intersects mixed raw window markers without blocking independent detectors", async () => {
    const complete = sourceMarker(["timestamp", "url", "status", "oretries"]);
    const withoutStatus = sourceMarker(["timestamp", "url", "oretries"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, _fla_source_fields_v1)
      VALUES (epoch_ms(${endMs - 26 * 3_600_000}), ${endMs - 26 * 3_600_000}, '${complete}'),
             (epoch_ms(${endMs - 1800_000}), ${endMs - 1800_000}, '${complete}'),
             (epoch_ms(${endMs - 1799_000}), ${endMs - 1799_000}, '${withoutStatus}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["error_spikes", "origin_retries"] }, options);
    expect(result.insights.find((card) => card.id === "error_spikes")?.not_evaluated)
      .toEqual({ reason: "source_coverage" });
    expect(result.insights.find((card) => card.id === "origin_retries")?.not_evaluated).toBeUndefined();
  });

  it("checks source coverage before filtering out rows with missing filter fields", async () => {
    const marker = sourceMarker(["timestamp", "url", "oretries", "country"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, country, _fla_source_fields_v1)
      VALUES (epoch_ms(${endMs - 1800_000}), ${endMs - 1800_000}, 'US', '${marker}'),
             (epoch_ms(${endMs - 1799_000}), ${endMs - 1799_000}, NULL, NULL)`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, {
      ...options, filters: [{ field: "country", mode: "include", value: "US" }],
    });
    expect(result.insights[0].not_evaluated).toEqual({ reason: "source_coverage" });
  });

  it.each([
    ["NULL", "include"],
    ["0", "include"],
    ["-1", "exclude"],
  ] as const)("does not evaluate a status-filtered detector with status %s (%s)", async (status, mode) => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "status", "oretries", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, status, oretries, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${current}), ${current}, '/a', 200, 1, 1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/a', ${status}, 1, 1, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, {
      ...options, filters: [{ field: "status", mode, value: "200" }],
    });
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "value_coverage" },
    });
  });

  it("evaluates a status-filtered detector when all statuses are valid", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "status", "oretries", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, status, oretries, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${current}), ${current}, '/a', 200, 1, 1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/a', 503, 1, 1, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, {
      ...options, filters: [{ field: "status", mode: "include", value: "200" }],
    });
    expect(result.insights[0]).toMatchObject({ severity: "clean", items: [] });
    expect(result.insights[0].not_evaluated).toBeUndefined();
  });

  it("ignores invalid statuses outside other selected filters", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "country", "status", "oretries", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, country, status, oretries, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${current}), ${current}, '/a', 'US', 200, 1, 1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/a', 'GB', NULL, 1, 1, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["origin_retries"] }, {
      ...options, filters: [
        { field: "status", mode: "include", value: "200" },
        { field: "country", mode: "include", value: "US" },
      ],
    });
    expect(result.insights[0]).toMatchObject({ severity: "clean", items: [] });
    expect(result.insights[0].not_evaluated).toBeUndefined();
  });

  it("limits filtered status coverage to each detector's required periods", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "country", "status", "oretries", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, country, status, oretries, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '/a', 'US', NULL, 0, 1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/a', 'US', 200, 1, 1, '${marker}')`);
    const result = await queryCloudInsights({
      ...body, detectors: ["new_country_traffic", "origin_retries"],
    }, { ...options, filters: [{ field: "status", mode: "include", value: "200" }] });
    expect(result.insights.find((card) => card.id === "new_country_traffic")?.not_evaluated)
      .toEqual({ reason: "value_coverage" });
    expect(result.insights.find((card) => card.id === "origin_retries")).toMatchObject({
      severity: "clean", items: [],
    });
  });

  it("checks baseline status coverage in a split follow-up", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "ip", "status", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, ip, status, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '/a', '192.0.2.1', NULL, 1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/a', '192.0.2.1', 404, 1, '${marker}')`);
    const chunk = insightFollowUpChunks(["content_discovery", "origin_retries"])
      .find(({ ids }) => ids.includes("content_discovery"))!;
    const result = await queryCloudInsights({ ...body, detectors: chunk.ids }, {
      ...options, windowOnly: chunk.windowOnly,
      filters: [{ field: "status", mode: "include", value: "404" }],
    });
    expect(result.insights.find((card) => card.id === "content_discovery")?.not_evaluated)
      .toEqual({ reason: "value_coverage" });
  });

  it("executes every advertised Cloud algorithm against measured request data", async () => {
    await seedRichHistory(false, true);
    const result = await queryCloudInsights(body, options);
    expect(result.insights.map((card) => card.id).sort()).toEqual([...CLOUD_INSIGHT_DETECTORS].sort());
    for (const card of result.insights) {
      expect(card.items.length, `${card.id} should detect the seeded anomaly`).toBeGreaterThan(0);
      expect(card.severity).not.toBe("clean");
    }
    expect(result.window_total_requests).toBe(1059);
    expect(result.insights.find((card) => card.id === "cache_collapse")?.items[0])
      .toMatchObject({ label: "/login", current_val: 0, baseline_val: 100 });
    expect(result.insights.find((card) => card.id === "latency_regression")?.items[0].current_val).toBe(3000);
    expect(result.insights.find((card) => card.id === "timeout_split")?.items).toMatchObject([
      { current_val: 1700, baseline_val: 80, meta: {
        phase: "read", window_requests: 50, connect_p95_ms: 800, baseline_connect_p95_ms: 20,
        read_p95_ms: 1700, baseline_read_p95_ms: 80,
      } },
    ]);
    expect(result.insights.find((card) => card.id === "credential_enumeration")?.items[0])
      .toMatchObject({ label: "192.0.2.2", current_val: 120 });
    expect(result.unsupported_detectors).toEqual([]);
    const availability = handleInsightAvailability("example", settings.ids);
    expect(availability.insights.filter((d) => d.available).map((d) => d.id).sort())
      .toEqual(result.insights.map((card) => card.id).sort());
  });

  it("uses enabled JA3 for botnet detection when both fingerprint columns exist", async () => {
    await seedRichHistory();
    const present = await engine.getPresentColumns();
    expect(present.has("ja3")).toBe(true);
    expect(present.has("ja4")).toBe(true);
    settings.ids.delete("ja4");
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    const card = result.insights.find((item) => item.id === "botnet_grouping");
    expect(card?.not_evaluated).toBeUndefined();
    expect(card?.items[0]).toMatchObject({ label: "ja3_spike", meta: { filters: { ja3: "ja3_spike" } } });
  });

  it("uses a covered JA3 window for cadence and distance, excluding shield traffic derived from edge", async () => {
    const current = endMs - 1800_000;
    const fields = ["timestamp", "ip", "ua", "ja3", "pop", "lat", "lon", "tcp_rtt", "country", "city", "edge"];
    settings.ids = new Set([...fields, "ja4"]);
    const marker = sourceMarker(fields);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, ip, ua, ja3, pop, lat, lon, tcp_rtt, country, city, edge, _fla_source_fields_v1)
      SELECT epoch_ms(${current} + range * 10000), ${current} + range * 10000,
        '192.0.2.1', 'client', 'poller', 'IAD', -33.87, 151.21, 5000, 'AU', 'Sydney', range < 13, '${marker}'
      FROM range(15)`);
    const result = await queryCloudInsights({ ...body, detectors: ["impossible_distance", "repeated_patterns_fp"] }, options);
    expect(result.insights.find((card) => card.id === "repeated_patterns_fp")?.items)
      .toMatchObject([{ label: "poller", meta: { filters: { ja3: "poller" } } }]);
    expect(result.insights.find((card) => card.id === "impossible_distance")?.items)
      .toMatchObject([{ label: "poller", meta: { hits: 13, filters: { ja3: "poller" } } }]);
  });

  it("does not report a clean cadence or distance for empty fingerprint values", async () => {
    const current = endMs - 1800_000;
    await insertCovered(`INSERT INTO requests (timestamp, ts_ms, ip, ja4, ja3)
      SELECT epoch_ms(${current}), ${current}, '192.0.2.1', '', NULL FROM range(15)`);
    const result = await queryCloudInsights({ ...body, detectors: ["impossible_distance", "repeated_patterns_fp"] }, options);
    expect(result.insights.map((card) => card.not_evaluated?.reason)).toEqual(["value_coverage", "value_coverage"]);
  });

  it("keeps both sides of a shield join in the same raw follow-up", () => {
    expect(insightFollowUpChunks(["shield_path_degradation"], { hasBaseline: true, deferred: new Set() }))
      .toEqual([{ ids: ["shield_path_degradation"], windowOnly: false, summaryCovered: false }]);
  });

  it.each(["ja3", "ja4"] as const)("evaluates filtered botnet findings using the covered %s alternative", async (fingerprint) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", fingerprint, "country"]);
    settings.ids = new Set(["ip", "ja3", "ja4", "country"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ${fingerprint}, country, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, '${fingerprint}_spike', 'US', '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, '${fingerprint}_spike', 'US', '${marker}' FROM range(10)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '198.51.100.' || range, '${fingerprint}_spike', 'CA', '${marker}' FROM range(30)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, {
      ...options, filters: [{ field: "country", mode: "include", value: "US" }],
    });
    expect(result.insights[0]).toMatchObject({
      severity: "warning",
      items: [{ label: `${fingerprint}_spike`, current_val: 10, baseline_val: 2,
        meta: { filters: { [fingerprint]: `${fingerprint}_spike` } } }],
    });
  });

  it("does not treat a captured but null fallback fingerprint as a clean result", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "ja3"]);
    settings.ids = new Set(["ip", "ja3", "ja4"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, NULL, '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, NULL, '${marker}' FROM range(10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "value_coverage" },
    });
  });

  it.each([
    ["botnet_grouping", "ja3", "baseline"],
    ["botnet_grouping", "ja3", "window"],
    ["botnet_grouping", "ja4", "baseline"],
    ["botnet_grouping", "ja4", "window"],
    ["residential_fingerprint_dispersion", "ja4", "baseline"],
    ["residential_fingerprint_dispersion", "ja4", "window"],
  ] as const)("does not report %s clean with only %s enabled and all-null %s values", async (detector, fingerprint, missing) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const fields = ["timestamp", "ip", fingerprint, "asn", "p_type", "country"];
    const marker = sourceMarker(fields);
    settings.ids = new Set(fields);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ${fingerprint}, asn, p_type, country, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, ${missing === "baseline" ? "NULL" : "'fp'"}, 64500 + range, 'residential', 'US', '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, ${missing === "window" ? "NULL" : "'fp'"}, 64500 + range, 'residential', 'US', '${marker}' FROM range(10)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '198.51.100.1', 'outside', 64500, 'residential', 'CA', '${marker}'`);
    const result = await queryCloudInsights({ ...body, detectors: [detector] }, {
      ...options, filters: [{ field: "country", mode: "include", value: "US" }],
    });
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "value_coverage" },
    });
  });

  it.each([
    ["botnet_grouping", "ja3"],
    ["botnet_grouping", "ja4"],
    ["residential_fingerprint_dispersion", "ja4"],
  ] as const)("keeps a proven zero %s result with %s values", async (detector, fingerprint) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const fields = ["timestamp", "ip", fingerprint, "asn", "p_type"];
    const marker = sourceMarker(fields);
    settings.ids = new Set(fields);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ${fingerprint}, asn, p_type, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '192.0.2.1', 'fp', 64500, 'residential', '${marker}'),
             (epoch_ms(${current}), ${current}, '192.0.2.1', 'fp', 64500, 'residential', '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: [detector] }, options);
    expect(result.insights[0]).toMatchObject({ severity: "clean", items: [] });
    expect(result.insights[0].not_evaluated).toBeUndefined();
  });

  it.each(["ja3", "ja4"] as const)("preserves a proven zero baseline for a new %s fingerprint", async (fingerprint) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", fingerprint]);
    settings.ids = new Set(["ip", fingerprint]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ${fingerprint}, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, 'old', '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'new', '${marker}' FROM range(10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "warning", items: [{ label: "new", current_val: 10, baseline_val: 0 }],
    });
  });

  it("keeps a valid JA4-only residential fingerprint finding", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const fields = ["timestamp", "ip", "ja4", "asn", "p_type"];
    const marker = sourceMarker(fields);
    settings.ids = new Set(fields);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja4, asn, p_type, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, 'fp', 64500, 'residential', '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'fp', 64500 + (range % 6), 'residential', '${marker}' FROM range(40)`);
    const result = await queryCloudInsights({ ...body, detectors: ["residential_fingerprint_dispersion"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "critical", items: [{ label: "fp", meta: { filters: { ja4: "fp" } } }],
    });
  });

  it.each([
    ["botnet_grouping", "ja3"], ["botnet_grouping", "ja4"],
    ["residential_fingerprint_dispersion", "ja4"],
  ] as const)("does not treat sampled %s observations with %s values as a proven zero", async (detector, fingerprint) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const fields = ["timestamp", "ip", fingerprint, "asn", "p_type", "sample_prob"];
    const marker = sourceMarker(fields);
    settings.ids = new Set(fields);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ${fingerprint}, asn, p_type, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '192.0.2.1', 'fp', 64500, 'residential', 0.1, '${marker}'),
             (epoch_ms(${current}), ${current}, '192.0.2.1', 'fp', 64500, 'residential', 0.1, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: [detector] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "sampling" },
    });
  });

  it("reports missing source proof before missing fingerprint values", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip"]);
    settings.ids = new Set(["ip", "ja3"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '192.0.2.1', NULL, '${marker}'),
             (epoch_ms(${current}), ${current}, '192.0.2.1', NULL, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "source_coverage" },
    });
  });

  it("does not mistake an empty filtered window for missing fingerprint values", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "ja3", "country"]);
    settings.ids = new Set(["ip", "ja3", "country"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, country, _fla_source_fields_v1)
      VALUES (epoch_ms(${current}), ${current}, '192.0.2.1', NULL, 'CA', '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, {
      ...options, filters: [{ field: "country", mode: "include", value: "US" }],
    });
    expect(result.insights[0].summary).toBe("No matching requests in the analysis window. Not evaluated.");
    expect(result.insights[0].not_evaluated).toBeUndefined();
  });

  it("does not apply the JA3 fallback to a JA4-only detector", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "ja3", "asn", "p_type"]);
    settings.ids = new Set(["timestamp", "ip", "ja3", "ja4", "asn", "p_type"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, ja4, asn, p_type, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, 'shared', NULL, range, 'residential', '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'shared', NULL, range, 'residential', '${marker}' FROM range(40)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping", "residential_fingerprint_dispersion"] }, options);
    expect(result.insights.find((item) => item.id === "botnet_grouping")).toMatchObject({
      severity: "warning", summary: "1 anomalies detected (using JA3)",
      items: [{ label: "shared", meta: { filters: { ja3: "shared" } } }],
    });
    expect(result.insights.find((item) => item.id === "residential_fingerprint_dispersion")).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "source_coverage" },
    });
  });

  it("identifies the selected alternative when the result is clean", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "ja3"]);
    settings.ids = new Set(["ip", "ja3", "ja4"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '192.0.2.1', 'fp', '${marker}'),
             (epoch_ms(${current}), ${current}, '192.0.2.1', 'fp', '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "clean", summary: "No botnet grouping detected (using JA3)", items: [],
    });
  });

  it("uses the populated alternative when captured JA4 values are null", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "ja3", "ja4"]);
    settings.ids = new Set(["ip", "ja3", "ja4"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, ja4, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, 'shared', NULL, '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'shared', NULL, '${marker}' FROM range(10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "warning", items: [{ label: "shared", meta: { filters: { ja3: "shared" } } }],
    });
  });

  it("keeps unfiltered fingerprint counts separate by marker and period", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const sampled = sourceMarker(["timestamp", "ip", "ja3", "ja4", "sample_prob"]);
    const unsampled = sourceMarker(["timestamp", "ip", "ja3", "ja4"]);
    settings.ids = new Set(["ip", "ja3", "ja4", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, ip, ja3, ja4, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || (range + 1), 'shared3', 'shared4', 0.5, '${sampled}' FROM range(2)
      UNION ALL SELECT epoch_ms(${baseline}), ${baseline}, '198.51.100.' || (range + 1), 'shared3', 'shared4', NULL, '${unsampled}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '203.0.113.' || (range + 1), 'shared3', 'shared4', 1, '${sampled}' FROM range(50)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || (range + 101), 'shared3', 'shared4', NULL, '${unsampled}' FROM range(50)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);

    expect(result.sampling).toEqual({ weighted: true, min_sample_prob: 0.5 });
    expect(result.insights[0]).toMatchObject({
      items: [{ label: "shared4", meta: { filters: { ja4: "shared4" } } }],
    });
  });

  it("chooses fingerprint values within the requested filter", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "ja3", "ja4", "country"]);
    settings.ids = new Set(["ip", "ja3", "ja4", "country"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, ja4, country, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, 'inside', NULL, 'US', '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'inside', NULL, 'US', '${marker}' FROM range(10)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '198.51.100.1', NULL, 'outside', 'CA', '${marker}'`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, {
      ...options, filters: [{ field: "country", mode: "include", value: "US" }],
    });
    expect(result.insights[0]).toMatchObject({
      severity: "warning", items: [{ label: "inside", meta: { filters: { ja3: "inside" } } }],
    });
  });

  it("does not use a partially populated alternative as complete fallback evidence", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "ja3"]);
    settings.ids = new Set(["ip", "ja3", "ja4"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, CASE WHEN range = 0 THEN NULL ELSE 'fp' END, '${marker}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'fp', '${marker}' FROM range(10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "value_coverage" },
    });
  });

  it("does not combine different fingerprint alternatives across baseline and window", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const before = sourceMarker(["timestamp", "ip", "ja3"]);
    const after = sourceMarker(["timestamp", "ip", "ja4"]);
    settings.ids = new Set(["ip", "ja3", "ja4"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3, ja4, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, 'shared', NULL, '${before}' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, NULL, 'shared', '${after}' FROM range(10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "source_coverage" },
    });
  });

  it("does not infer fingerprint coverage from legacy rows", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    settings.ids = new Set(["ip", "ja3", "ja4"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ja3)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.' || range, 'fp' FROM range(2)
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'fp' FROM range(10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, options);
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "source_coverage" },
    });
  });

  it.each([
    ["ja3", "fingerprint"], ["ja4", "fingerprint"], ["ja3", "filter"], ["ja4", "filter"],
  ] as const)("does not evaluate %s when historical %s coverage is missing", async (fingerprint, missing) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const fields = ["timestamp", "ip", fingerprint, "country"];
    const baselineMarker = sourceMarker(fields.filter((field) => field !== (missing === "filter" ? "country" : fingerprint)));
    const windowMarker = sourceMarker(fields);
    settings.ids = new Set(["ip", fingerprint, "country"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, ${fingerprint}, country, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.1', 'fp', 'US', '${baselineMarker}'
      UNION ALL SELECT epoch_ms(${current}), ${current}, '192.0.2.' || range, 'fp', 'US', '${windowMarker}' FROM range(10)`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping"] }, {
      ...options, filters: [{ field: "country", mode: "include", value: "US" }],
    });
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "source_coverage" },
    });
  });

  it("does not report a clean detection from incomplete sampled observations", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "status", "ip", "ja3", "sample_prob"]);
    settings.ids = new Set(["url", "status", "ip", "ja3", "ja4"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, status, ip, ja3, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '/ok', 200, '192.0.2.1', 'fp', 0.1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/ok', 200, '192.0.2.2', 'fp', 0.1, '${marker}')`);
    const result = await queryCloudInsights({ ...body, detectors: ["botnet_grouping", "error_spikes"] }, options);
    for (const card of result.insights) {
      expect(card).toMatchObject({ severity: "info", items: [], not_evaluated: { reason: "sampling" } });
    }
    expect(result.insights.map((card) => card.id).sort()).toEqual(["botnet_grouping", "error_spikes"]);
  });

  it("does not let sampled baseline data invalidate a window-only detector", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "status", "oretries", "elapsed", "ip", "ua", "ja3", "sample_prob"]);
    settings.ids = new Set(["timestamp", "url", "status", "oretries", "elapsed", "ip", "ua", "ja3"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, status, oretries, elapsed, ip, ua, ja3, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '/ok', 200, 0, 100000, '192.0.2.1', 'agent', 'fp', 0.1, '${marker}'
      UNION ALL SELECT epoch_ms(${current} + range * 1000), ${current} + range * 1000, '/ok', 200, 0,
        CASE WHEN range = 0 THEN 4000000 ELSE 100000 END, '192.0.2.2', 'agent', 'fp', 1, '${marker}' FROM range(50)`);
    const result = await queryCloudInsights({
      ...body, detectors: ["origin_retries", "tail_latency", "error_spikes", "repeated_patterns", "repeated_patterns_fp"],
    }, options);
    expect(result.insights.find((card) => card.id === "origin_retries")).toMatchObject({ severity: "clean", items: [] });
    expect(result.insights.find((card) => card.id === "tail_latency")).toMatchObject({
      severity: "critical", items: [{ label: "/ok" }],
    });
    expect(result.insights.find((card) => card.id === "repeated_patterns")).toMatchObject({
      severity: "critical", items: [{ label: "192.0.2.2" }],
    });
    expect(result.insights.find((card) => card.id === "repeated_patterns_fp")).toMatchObject({
      severity: "critical", items: [{ label: "fp" }],
    });
    expect(result.insights.find((card) => card.id === "error_spikes")?.not_evaluated).toEqual({ reason: "sampling" });
  });

  it("executes WAF and region detectors without unrelated optional fields", async () => {
    await seedRichHistory();
    settings.ids = new Set(["timestamp", "waf_sig", "server_region", "elapsed"]);
    const result = await queryCloudInsights({ ...body, detectors: ["waf_signal_spikes", "region_latency"] }, options);
    expect(result.insights.find((card) => card.id === "waf_signal_spikes")?.items[0].label).toBe("SQLI");
    expect(result.insights.find((card) => card.id === "region_latency")?.items[0].label).toBe("US-East");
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

  it("labels unproven request totals as observed, not weighted estimates", async () => {
    await engine.reset();
    const current = endMs - 30 * 60_000;
    await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache, sample_prob)
      VALUES
        ('sampled', epoch_ms(${current}), ${current}, '/sampled', 'HIT', 0.25),
        ('invalid', epoch_ms(${current + 1}), ${current + 1}, '/invalid', 'HIT', 0)`);
    settings.ids = new Set(["timestamp", "url", "cache", "sample_prob"]);

    const result = await queryCloudInsights(body, options);

    expect(result.window_total_requests).toBe(2);
    expect(result).toMatchObject({
      _approx: true,
      _approx_note: "Request totals cover observed logs only; capture sampling is unknown.",
      pending: false,
    });
    expect(result.sampling).toBeUndefined();
  });

  it("does not evaluate historical p=1 without trusted capture provenance", async () => {
    const baseline = endMs - 12.5 * 3_600_000;
    const current = endMs - 30 * 60_000;
    const marker = sourceMarker(["timestamp", "country", "sample_prob"], false);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, country, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, 'US', 1, '${marker}'),
             (epoch_ms(${current}), ${current}, 'CA', 1, '${marker}')`);
    settings.ids = new Set(["timestamp", "country"]);
    const result = await queryCloudInsights(
      { ...body, baseline_hours: 12, detectors: ["new_country_traffic"] }, options,
    );
    expect(result.insights[0]).toMatchObject({
      items: [], not_evaluated: { reason: "sampling" },
    });
  });

  it("uses a certified window but does not compare it with an unproven baseline", async () => {
    const baseline = endMs - 12.5 * 3_600_000;
    const current = endMs - 30 * 60_000;
    const fields = ["timestamp", "url", "country", "oretries", "sample_prob"];
    const old = sourceMarker(fields, false);
    const trusted = sourceMarker(fields);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, country, oretries, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '/a', 'US', 0, 1, '${old}')`);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, country, oretries, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '/a', 'CA', 1, 1, '${trusted}' FROM range(5)`);
    settings.ids = new Set(["timestamp", "url", "country", "oretries"]);
    const result = await queryCloudInsights(
      { ...body, baseline_hours: 12, detectors: ["new_country_traffic", "origin_retries"] }, options,
    );
    expect(result.insights.find((card) => card.id === "new_country_traffic")?.not_evaluated)
      .toEqual({ reason: "sampling" });
    expect(result.insights.find((card) => card.id === "origin_retries")?.items[0])
      .toMatchObject({ label: "/a", current_val: 1 });
  });

  it.each(["NULL", "'NaN'::DOUBLE", "'Infinity'::DOUBLE", "0", "-1", "2", "1e-20"])(
    "does not evaluate a detector when a certified row has unusable probability %s",
    async (probability) => {
      const baseline = endMs - 12.5 * 3_600_000;
      const current = endMs - 30 * 60_000;
      const marker = sourceMarker(["timestamp", "country", "sample_prob"]);
      await engine.executeSql(`INSERT INTO requests
        (timestamp, ts_ms, country, sample_prob, _fla_source_fields_v1)
        VALUES (epoch_ms(${baseline}), ${baseline}, 'US', 1, '${marker}'),
               (epoch_ms(${current}), ${current}, 'CA', ${probability}, '${marker}')`);
      settings.ids = new Set(["timestamp", "country"]);
      const result = await queryCloudInsights(
        { ...body, baseline_hours: 12, detectors: ["new_country_traffic"] }, options,
      );
      expect(result.insights[0]).toMatchObject({ items: [], not_evaluated: { reason: "sampling" } });
    },
  );

  it("weights sampled detector counts across a near-threshold boundary", async () => {
    await engine.reset();
    const baseline = endMs - 13 * 3_600_000;
    const current = endMs - 30 * 60_000;
    const marker = sourceMarker(["timestamp", "country", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (scoped_key, timestamp, ts_ms, country, sample_prob, _fla_source_fields_v1)
      VALUES
        ('baseline', epoch_ms(${baseline}), ${baseline}, 'US', 1, '${marker}'),
        ('sampled-1', epoch_ms(${current}), ${current}, 'CA', 0.5, '${marker}'),
        ('sampled-2', epoch_ms(${current + 1}), ${current + 1}, 'CA', 0.5, '${marker}')`);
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

  it("keeps fractional sampled country counts below the detector threshold", async () => {
    const baseline = endMs - 13 * 3_600_000;
    const current = endMs - 30 * 60_000;
    const marker = sourceMarker(["timestamp", "country", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, country, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, 'US', 1, '${marker}'),
             (epoch_ms(${current}), ${current}, 'CA', 0.4, '${marker}')`);
    settings.ids = new Set(["timestamp", "country"]);
    const result = await queryCloudInsights(
      { ...body, baseline_hours: 12, detectors: ["new_country_traffic"] }, options,
    );
    expect(result.insights[0]).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "sampling" },
    });
  });

  it("uses fractional request totals when comparing ASN traffic shares", async () => {
    const baseline = endMs - 13 * 3_600_000;
    const current = endMs - 30 * 60_000;
    const marker = sourceMarker(["timestamp", "asn", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, asn, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, 64501, 1, '${marker}'),
             (epoch_ms(${current}), ${current}, 64500, 0.4, '${marker}')`);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, asn, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, 64501, 1, '${marker}' FROM range(10)`);
    settings.ids = new Set(["timestamp", "asn"]);
    const result = await queryCloudInsights(
      { ...body, baseline_hours: 12, detectors: ["asn_concentration"] }, options,
    );
    expect(result.insights[0].items.find((item) => item.meta.asn === 64500)?.current_val).toBe(20);
  });

  it("uses each row's historical probability in request-size averages", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "req_header_bytes", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, ip, req_header_bytes, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '192.0.2.1', 1000, 1, '${marker}' FROM range(50)`);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, ip, req_header_bytes, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, '192.0.2.1', 1000, 1, '${marker}' FROM range(9)`);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, ip, req_header_bytes, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${current}), ${current}, '192.0.2.1', 9000, 0.1, '${marker}')`);
    settings.ids = new Set(["timestamp", "ip", "req_header_bytes"]);

    const result = await queryCloudInsights({ ...body, detectors: ["request_size_anomaly"] }, options);

    expect(result.insights[0].items[0]).toMatchObject({
      label: "192.0.2.1", current_val: 5211, baseline_val: 1000,
      meta: { window_requests: 19, baseline_requests: 50 },
    });
  });

  it("does not evaluate low-and-slow from sampled request counts and observed spans", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "url", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, url, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(t), t, '192.0.2.1', url, 0.5, '${marker}' FROM (VALUES
        (${baseline}, '/.env'), (${baseline + 1000}, '/.git/config'), (${baseline + 2000}, '/.env'),
        (${current}, '/wp-admin'), (${current + 1000}, '/admin'), (${current + 2000}, '/wp-admin')
      ) v(t, url)`);
    settings.ids = new Set(["timestamp", "ip", "url"]);
    const result = await queryCloudInsights({ ...body, detectors: ["low_and_slow"] }, options);
    expect(result.insights[0]).toMatchObject({
      placeholder: false, items: [], not_evaluated: { reason: "sampling" },
    });
  });

  it("does not evaluate low-and-slow when only the historical sampling evidence is invalid", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ip", "url", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, ip, url, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '192.0.2.1', '/.env', NULL, '${marker}'),
             (epoch_ms(${current}), ${current}, '192.0.2.1', '/.env', 1, '${marker}')`);
    settings.ids = new Set(["timestamp", "ip", "url"]);
    const result = await queryCloudInsights({ ...body, detectors: ["low_and_slow"] }, options);
    expect(result.insights[0]).toMatchObject({
      placeholder: false, items: [], not_evaluated: { reason: "sampling" },
    });
  });

  it("weights filtered averages without counting null values in the denominator", async () => {
    const sql = weightInsightAggregateSql(`SELECT AVG(req_header_bytes) FILTER (WHERE is_w) AS avg_bytes
      FROM (VALUES (1000, 1.0, true), (9000, 10.0, true),
        (NULL, 1000.0, true), (50000, 100.0, false)) AS t(req_header_bytes, _sample_weight, is_w)`);
    const [row] = await engine.executeSql(sql);
    expect(Number(row.avg_bytes)).toBeCloseTo(91000 / 11);
  });

  it("does not claim sampled percentile detectors were evaluated while retaining count detectors", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "elapsed", "country", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, url, elapsed, country, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '/a', 1000, 'US', 1, '${marker}'),
             (epoch_ms(${current}), ${current}, '/a', 9000, 'CA', 0.1, '${marker}')`);
    settings.ids = new Set(["timestamp", "url", "elapsed", "country"]);
    const result = await queryCloudInsights(
      { ...body, detectors: ["latency_regression", "new_country_traffic"] }, options,
    );
    expect(result.insights.find((card) => card.id === "latency_regression")).toMatchObject({
      items: [], not_evaluated: { reason: "sampling" },
    });
    expect(result.insights.find((card) => card.id === "new_country_traffic")?.items[0])
      .toMatchObject({ label: "CA", current_val: 10 });
  });

  it("counts low-probability historical rows for stale-browser thresholds", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "ua", "ip", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, ua, ip, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, 'Mozilla/5.0 Chrome/140.0', '192.0.2.1', 1, '${marker}')`);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, ua, ip, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, 'Mozilla/5.0 Chrome/118.0', '192.0.2.2', 0.005, '${marker}'
      FROM range(3)`);
    settings.ids = new Set(["timestamp", "ua", "ip"]);
    const result = await queryCloudInsights({ ...body, detectors: ["stale_browser_version"] }, options);
    expect(result.insights[0].items[0]).toMatchObject({ label: "Chrome 118", current_val: 600 });
  });

  it("applies the 50 ms jitter floor to microsecond wire values", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    await insertCovered(`INSERT INTO requests (timestamp, ts_ms, asn, rtt_var)
      SELECT epoch_ms(${baseline}), ${baseline}, 64500 + range % 2, 10000 FROM range(100)`);
    await insertCovered(`INSERT INTO requests (timestamp, ts_ms, asn, rtt_var)
      SELECT epoch_ms(${current}), ${current}, 64500 + range % 2, 50000 - range % 2 FROM range(20)`);
    const result = await queryCloudInsights({ ...body, detectors: ["network_asn_health"] }, options);
    expect(result.insights[0].items).toMatchObject([
      { current_val: 50, baseline_val: 10, unit: "ms RTT variance", meta: { asn: 64500 } },
    ]);
  });

  it("weights numerator and denominator of sampled network-health averages", async () => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "asn", "ploss", "rtt_var", "retrans", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, asn, ploss, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, 64500, 0.01, 1, '${marker}' FROM range(50)`);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, asn, ploss, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current}), ${current}, 64500, 0.01, 1, '${marker}' FROM range(9)`);
    await engine.executeSql(`INSERT INTO requests
      (timestamp, ts_ms, asn, ploss, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${current}), ${current}, 64500, 0.2, 0.1, '${marker}')`);
    settings.ids = new Set(["timestamp", "asn", "ploss", "rtt_var", "retrans"]);
    const result = await queryCloudInsights({ ...body, detectors: ["network_asn_health"] }, options);
    expect(result.insights[0].items[0]).toMatchObject({
      current_val: 11, baseline_val: 1, unit: "% packet loss",
    });
  });

  it("evaluates the supported sampled detectors together", async () => {
    await seedRichHistory();
    const current = endMs - 1800_000;
    const marker = sourceMarker([...SEEDED_FIELDS, "host", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, ip, ua, country, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${current}), ${current}, '/login', '192.0.2.2', 'Mozilla/5.0 Chrome/118.0', 'CA', 0.4, '${marker}')`);
    const result = await queryCloudInsights(body, options);
    expect(result.sampling).toEqual({ weighted: true, min_sample_prob: 0.4 });
    expect(result.insights.find((card) => card.id === "new_country_traffic")?.not_evaluated).toBeUndefined();
  });

  it.each([false, true])("weights mixed historical rows regardless of current sampling setting (%s)", async (currentlyEnabled) => {
    const baseline = endMs - 26 * 3_600_000;
    const current = endMs - 1800_000;
    const sampled = sourceMarker(["timestamp", "url", "status", "sample_prob"]);
    const unsampled = sourceMarker(["timestamp", "url", "status"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, status, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${baseline}), ${baseline}, '/sampled', 200, NULL, '${unsampled}' FROM range(16)`);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, status, sample_prob, _fla_source_fields_v1)
      VALUES (epoch_ms(${baseline}), ${baseline}, '/sampled', 503, 0.25, '${sampled}'),
             (epoch_ms(${current}), ${current}, '/sampled', 503, 0.5, '${sampled}'),
             (epoch_ms(${current + 1}), ${current + 1}, '/sampled', 503, 0.5, '${sampled}'),
             (epoch_ms(${current + 2}), ${current + 2}, '/sampled', 200, NULL, '${unsampled}'),
             (epoch_ms(${current + 3}), ${current + 3}, '/sampled', 200, NULL, '${unsampled}'),
             (epoch_ms(${current + 4}), ${current + 4}, '/sampled', 200, NULL, '${unsampled}'),
             (epoch_ms(${current + 5}), ${current + 5}, '/sampled', 200, NULL, '${unsampled}')`);
    settings.ids = new Set(["timestamp", "url", "status"]);
    if (currentlyEnabled) settings.ids.add("sample_prob");
    const result = await queryCloudInsights({ ...body, detectors: ["error_spikes"] }, options);
    expect(result.window_total_requests).toBe(8);
    expect(result.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    expect(result.insights[0].items[0]).toMatchObject({
      label: "/sampled", current_val: 50, baseline_val: 20, meta: { requests: 8, errors: 4 },
    });
  });

  it("reports invalid and non-finite sampling probabilities as unverified", async () => {
    const current = endMs - 1800_000;
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, sample_prob)
      VALUES (epoch_ms(${current}), ${current}, NULL),
             (epoch_ms(${current + 1}), ${current + 1}, 'NaN'::DOUBLE),
             (epoch_ms(${current + 2}), ${current + 2}, 'Infinity'::DOUBLE),
             (epoch_ms(${current + 3}), ${current + 3}, '-Infinity'::DOUBLE),
             (epoch_ms(${current + 4}), ${current + 4}, 0),
             (epoch_ms(${current + 5}), ${current + 5}, -1),
             (epoch_ms(${current + 6}), ${current + 6}, 2)`);
    settings.ids = new Set(["timestamp"]);
    const result = await queryCloudInsights(body, options);
    expect(result.window_total_requests).toBe(7);
    expect(result.sampling).toBeUndefined();
    expect(result._approx_note).toContain("capture sampling is unknown");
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
    await insertCovered(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      SELECT 'baseline', epoch_ms(${baseline}), ${baseline}, '/short', 'HIT' FROM range(100)`);
    await insertCovered(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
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
      const physical = columns.filter((column) => column !== "timestamp" && column !== "ts_ms");
      await backend.query(`CREATE TABLE requests AS SELECT ts_ms, epoch_ms(ts_ms)::TIMESTAMPTZ AS "timestamp",
        ${physical.map((column) => `NULL::${FIELD_DUCKDB_TYPES[column] ?? "VARCHAR"} AS "${column}"`).join(", ")}
        FROM (VALUES (${endMs - 1800_000}::BIGINT), (${endMs - 40 * 3_600_000}::BIGINT)) rows(ts_ms)`);
      await backend.query(`UPDATE requests SET host = 'example.com', url = '/a', status = 200, cache = 'MISS',
        _fla_source_fields_v1 = '${sourceMarker([...SEEDED_FIELDS, "host"])}'`);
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
      await backend.query(`CREATE TABLE requests AS SELECT ts_ms::BIGINT AS ts_ms,
        epoch_ms(ts_ms::BIGINT)::TIMESTAMPTZ AS "timestamp",
        ${physical.map((column) => `"${column}"::${FIELD_DUCKDB_TYPES[column] ?? "VARCHAR"} AS "${column}"`).join(", ")}
        FROM (VALUES ${rows.map((row) => `(${["ts_ms", ...physical].map((c) => literal(row[c])).join(", ")})`).join(", ")})
        v(ts_ms, ${physical.map((c) => `"${c}"`).join(", ")})`);
      const read = {
        executeSql: async (sql: string) => tableRows(await backend.query(sql)).map((row) => Object.fromEntries(
          Object.entries({ ...row }).map(([key, value]) => [key, typeof value === "bigint" ? Number(value) : value]))),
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
    const w24Body = { service_id: "example", window_size_hrs: 24, baseline_hours: 24, clamp_end: end };
    const baselineTs = endMs - 47 * 3_600_000;
    const currentTs = endMs - 1800_000;
    await insertCovered(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      SELECT 'baseline', epoch_ms(${baselineTs}), ${baselineTs}, '/hot', 'HIT' FROM range(200)`);
    await insertCovered(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, cache)
      SELECT 'current', epoch_ms(${currentTs}), ${currentTs}, '/hot', 'MISS' FROM range(50)`);
    const recent = await queryCloudInsights({ ...w24Body, detectors: ["cache_collapse"] }, options);
    expect(recent.insights[0].summary).toContain("23h available. Not evaluated.");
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
    await insertCovered(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, edge_sid)
      SELECT 'baseline', epoch_ms(${baseline}), ${baseline}, '/ok', '198.51.100.1', 200, 'b-esid' FROM range(50)`);
    await insertCovered(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, edge_sid)
      SELECT 'current', epoch_ms(${current}), ${current}, '/ok', '198.51.100.50', 200, 'esid-' || range FROM range(20)`);
    settings.ids = new Set(["timestamp", "url", "ip", "status", "edge_sid"]);
    const res = await queryCloudInsights(body, options);
    const card = res.insights.find((c) => c.id === "session_harvesting");
    expect(card?.severity).toBe("warning");
    expect(card?.items[0]).toMatchObject({ label: "198.51.100.50", current_val: 20 });
  });

  it("narrows single-detector follow-up projections and binds cleanly on partial url/ip column sets", async () => {
    const probeCols = insightScanColumns([], ["new_probe_urls"]);
    expect(probeCols.sort()).toEqual(["_fla_source_fields_v1", "sample_prob", "status", "timestamp", "ts_ms", "url"]);
    const abuseCols = insightScanColumns([], ["connection_abuse"]);
    expect(abuseCols.sort()).toEqual(["_fla_source_fields_v1", "conn_requests", "ip", "sample_prob", "timestamp", "ts_ms"]);
    const connMixCols = insightScanColumns([], ["connection_type_mix"]);
    expect(connMixCols.sort()).toEqual(["_fla_source_fields_v1", "c_speed", "c_type", "sample_prob", "timestamp", "ts_ms"]);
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

  it("separates summary-eligible detectors from raw-only siblings in follow-up chunks", () => {
    const chunks = insightFollowUpChunks([
      "credential_enumeration",
      "low_and_slow",
      "request_size_anomaly",
      "new_probe_urls",
      "payload_compression_regression",
      "metro_delivery_degradation",
      "region_latency",
      "origin_retries",
    ]);
    const summaryIp = chunks.find((c) => !c.windowOnly && c.summaryCovered && c.ids.includes("credential_enumeration"));
    expect(summaryIp?.ids).toEqual(["credential_enumeration", "low_and_slow", "request_size_anomaly"]);

    const summaryUrl = chunks.find((c) => !c.windowOnly && c.summaryCovered && c.ids.includes("new_probe_urls"));
    expect(summaryUrl?.ids).toEqual(["new_probe_urls", "payload_compression_regression"]);

    const uncoveredChunks = insightFollowUpChunks(
      ["credential_enumeration", "low_and_slow", "request_size_anomaly", "new_probe_urls", "payload_compression_regression"],
      { schemaUnevaluated: new Set(["request_size_anomaly", "payload_compression_regression"]) },
    );
    expect(uncoveredChunks.find((c) => !c.windowOnly && !c.summaryCovered && c.ids.includes("request_size_anomaly"))?.ids).toEqual(["request_size_anomaly"]);
    expect(uncoveredChunks.find((c) => !c.windowOnly && c.summaryCovered && c.ids.includes("credential_enumeration"))?.ids).toEqual(["credential_enumeration", "low_and_slow"]);
    expect(uncoveredChunks.find((c) => !c.windowOnly && !c.summaryCovered && c.ids.includes("payload_compression_regression"))?.ids).toEqual(["payload_compression_regression"]);
    expect(uncoveredChunks.find((c) => !c.windowOnly && c.summaryCovered && c.ids.includes("new_probe_urls"))?.ids).toEqual(["new_probe_urls"]);

    const summaryGeo = chunks.find((c) => !c.windowOnly && c.ids.includes("metro_delivery_degradation"));
    expect(summaryGeo?.ids).toEqual(["metro_delivery_degradation", "region_latency"]);

    const deferredGeoChunks = insightFollowUpChunks(
      ["metro_delivery_degradation", "region_latency"],
      { deferred: new Set(["region_latency"]) },
    );
    expect(deferredGeoChunks.find((c) => !c.windowOnly && c.ids.includes("region_latency"))?.ids).toEqual(["region_latency"]);
    expect(deferredGeoChunks.find((c) => !c.windowOnly && c.ids.includes("metro_delivery_degradation"))?.ids).toEqual(["metro_delivery_degradation"]);

    const rollupFiltered = insightFollowUpChunks(
      ["credential_enumeration", "low_and_slow", "session_harvesting"],
      { deferred: new Set(["low_and_slow"]) },
    );
    expect(rollupFiltered.find((c) => c.ids.includes("credential_enumeration"))?.ids).toEqual([
      "credential_enumeration",
      "session_harvesting",
    ]);
    expect(rollupFiltered.find((c) => c.ids.includes("low_and_slow"))?.ids).toEqual(["low_and_slow"]);

    const crawlerSummary = insightFollowUpChunks(
      ["stale_browser_version", "crawler_disparity"],
      { hasBaseline: true },
    );
    expect(crawlerSummary.find((c) => c.ids.includes("crawler_disparity"))).toMatchObject({
      summaryCovered: true,
      windowOnly: false,
    });
    const crawlerDeferred = insightFollowUpChunks(
      ["stale_browser_version", "crawler_disparity"],
      { hasBaseline: true, deferred: new Set(["crawler_disparity"]) },
    );
    expect(crawlerDeferred.find((c) => c.ids.includes("crawler_disparity"))).toMatchObject({
      summaryCovered: false,
      windowOnly: false,
    });
  });

  it("keeps fingerprint detectors on summary chunks when baseline fp_cov and HLLs are complete, and marks vary_fragmentation window_only", () => {
    const fpChunks = insightFollowUpChunks(
      ["botnet_grouping", "residential_fingerprint_dispersion"],
      { hasBaseline: true },
    );
    expect(fpChunks.every((c) => c.summaryCovered)).toBe(true);

    const fpRawChunks = insightFollowUpChunks(
      ["botnet_grouping", "residential_fingerprint_dispersion"],
      { hasBaseline: true, rawFingerprintBaseline: new Set(["botnet_grouping"]) },
    );
    expect(fpRawChunks.find((c) => c.ids.includes("botnet_grouping"))?.summaryCovered).toBe(false);
    expect(fpRawChunks.find((c) => c.ids.includes("residential_fingerprint_dispersion"))?.summaryCovered).toBe(true);

    const makeRollup = (overrides: Partial<Rollup> = {}): Rollup => ({
      dims: new Map(),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map(),
      truncated: new Set(),
      present: new Set(["ins_source/ja4", "ins_ip/fp_cov", "ins_ip/rfd_ja4", "all_fields_ip/ja4"]),
      groups: new Map([
        ["ins_ip", new Map([
          ["fp_cov", new Map([["ja4", { ...emptyAgg(), requests: 10 }]])],
          ["rfd_ja4", new Map([["fp1", { ...emptyAgg(), requests: 5 }]])],
        ])],
      ]),
      ...overrides,
    });
    expect(hasBaselineFingerprintCoverage(makeRollup(), "botnet_grouping", "ja4")).toBe(true);
    expect(hasBaselineFingerprintCoverage(makeRollup(), "residential_fingerprint_dispersion", "ja4")).toBe(true);
    expect(hasBaselineFingerprintCoverage(makeRollup({ truncated: new Set(["ins_ip/fp_cov"]) }), "botnet_grouping", "ja4")).toBe(false);
    expect(hasBaselineFingerprintCoverage(makeRollup({ truncated: new Set(["all_fields_ip/ja4"]) }), "botnet_grouping", "ja4")).toBe(false);
    expect(hasBaselineFingerprintCoverage(makeRollup({ truncated: new Set(["ins_ip/rfd_ja4"]) }), "residential_fingerprint_dispersion", "ja4")).toBe(false);
    expect(hasBaselineFingerprintCoverage(makeRollup({ present: new Set(["all_fields_ip/ja4"]) }), "botnet_grouping", "ja4")).toBe(false);
    expect(GENERATED_INSIGHT_SUMMARY_CONTRACT.vary_fragmentation.window_only).toBe(true);
    expect(GENERATED_INSIGHT_SUMMARY_CONTRACT.origin_ip_failure.uncut).toEqual(["dims/oip"]);
  });

  it("honors options.baseline.rollup weightsExact and minSampleProb directly", async () => {
    const current = endMs - 1800_000;
    const marker = sourceMarker(["timestamp", "url", "status", "elapsed", "ddos_detected", "sample_prob"]);
    settings.ids = new Set(["timestamp", "url", "status", "elapsed", "ddos_detected", "sample_prob"]);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, status, elapsed, ddos_detected, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current} + range * 1000), ${current} + range * 1000, '/ok', 200,
        CASE WHEN range = 0 THEN 4000000 ELSE 100000 END, range = 0, 1, '${marker}' FROM range(50)`);

    const makeBaseline = (extra: Partial<Rollup>): RollupResult => ({
      rollup: {
        dims: new Map([["proto", new Map([["h2", { ...emptyAgg(), requests: 100 }]])]]),
        series: new Map(),
        seriesStepMs: 300_000,
        fields: new Map([["ddos_detected", new Map([["false", 100]])]]),
        truncated: new Set(),
        present: new Set([
          POSITIVE_STATUS_COVERAGE,
          "ins_source/timestamp",
          "ins_source/url",
          "ins_source/status",
          "ins_source/elapsed",
          "ins_source/ddos_detected",
          "ins_url/url",
          "urls/url",
          "all_fields/ddos_detected",
        ]),
        groups: new Map([
          ["ins_url", new Map([["url", new Map([["/ok", { ...emptyAgg(), requests: 100 }]])]])],
          ["urls", new Map([["url", new Map([["/ok", { ...emptyAgg(), requests: 100, elapsedCount: 100, elapsedSum: 10_000_000 }]])]])],
        ]),
        ...extra,
      },
      dataFromMs: endMs - 49 * 3_600_000,
      dataThroughMs: endMs - 3_600_000,
    });

    const detectors = ["latency_regression", "error_spikes", "tail_latency", "ddos_detection_events"];

    const sampledBaseline = await queryCloudInsights(
      { ...body, detectors },
      { ...options, baseline: makeBaseline({ weightsExact: true, minSampleProb: 0.25 }) },
    );
    expect(sampledBaseline.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    expect(sampledBaseline.insights.find((c) => c.id === "latency_regression")).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "sampling" },
    });
    expect(sampledBaseline.insights.find((c) => c.id === "error_spikes")).toMatchObject({
      severity: "info", items: [], not_evaluated: { reason: "sampling" },
    });
    expect(sampledBaseline.insights.find((c) => c.id === "tail_latency")).toMatchObject({
      severity: "critical", items: [{ label: "/ok" }],
    });
    expect(sampledBaseline.insights.find((c) => c.id === "ddos_detection_events")?.not_evaluated).toBeUndefined();

    for (const uncertified of [
      { weightsExact: false, minSampleProb: 0.25 },
      { weightsExact: undefined, minSampleProb: 0.25 },
      { weightsExact: true, minSampleProb: undefined },
      { weightsExact: true, minSampleProb: Number.NaN },
      { weightsExact: true, minSampleProb: 0 },
    ]) {
      const unknown = await queryCloudInsights(
        { ...body, detectors },
        { ...options, baseline: makeBaseline(uncertified) },
      );
      expect(unknown.sampling, JSON.stringify(uncertified)).toBeUndefined();
      const errCard = unknown.insights.find((c) => c.id === "error_spikes");
      const latCard = unknown.insights.find((c) => c.id === "latency_regression");
      expect(errCard?.not_evaluated, JSON.stringify(uncertified)).toEqual({ reason: "sampling" });
      expect(errCard?.summary, JSON.stringify(uncertified)).toContain("capture sampling is unknown");
      expect(latCard?.not_evaluated, JSON.stringify(uncertified)).toEqual({ reason: "sampling" });
      expect(latCard?.summary, JSON.stringify(uncertified)).toContain("capture sampling is unknown");
      expect(unknown.insights.find((c) => c.id === "ddos_detection_events")?.not_evaluated, JSON.stringify(uncertified)).toBeUndefined();
      expect(unknown.insights.find((c) => c.id === "tail_latency")?.not_evaluated, JSON.stringify(uncertified)).toBeUndefined();
    }

    const unsampledBaseline = makeBaseline({ weightsExact: true, minSampleProb: 1 });
    unsampledBaseline.rollup.present!.add(UNSAMPLED_INSIGHT_COVERAGE);
    for (const exact of [
      unsampledBaseline,
      makeBaseline({ weightsExact: true, minSampleProb: 1 }),
    ]) {
      const res = await queryCloudInsights({ ...body, detectors }, { ...options, baseline: exact });
      expect(res.sampling).toBeUndefined();
      expect(res.insights.find((c) => c.id === "error_spikes")?.not_evaluated).toBeUndefined();
      expect(res.insights.find((c) => c.id === "latency_regression")?.not_evaluated).toBeUndefined();
    }

    await engine.reset();
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, status, elapsed, ddos_detected, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current} + range * 1000), ${current} + range * 1000, '/ok', 200,
        CASE WHEN range = 0 THEN 4000000 ELSE 100000 END, range = 0, 0.5, '${marker}' FROM range(50)`);
    const baselineLower = await queryCloudInsights(
      { ...body, detectors: ["error_spikes"] },
      { ...options, baseline: makeBaseline({ weightsExact: true, minSampleProb: 0.25 }) },
    );
    expect(baselineLower.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    await engine.reset();
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, status, elapsed, ddos_detected, sample_prob, _fla_source_fields_v1)
      SELECT epoch_ms(${current} + range * 1000), ${current} + range * 1000, '/ok', 200,
        CASE WHEN range = 0 THEN 4000000 ELSE 100000 END, range = 0, 0.2, '${marker}' FROM range(50)`);
    const windowLower = await queryCloudInsights(
      { ...body, detectors: ["error_spikes"] },
      { ...options, baseline: makeBaseline({ weightsExact: true, minSampleProb: 0.5 }) },
    );
    expect(windowLower.sampling).toEqual({ weighted: true, min_sample_prob: 0.2 });
  });

  it("caps concurrent insight DuckDB scans at 4 and stops launching queued scans on failure", async () => {
    settings.ids = new Set(SEEDED_FIELDS);
    await engine.reset();
    const baseMs = endMs - 3600_000;
    const marker = sourceMarker(SEEDED_FIELDS, true);
    await engine.executeSql(
      `INSERT INTO requests (timestamp, ts_ms, url, status, ip, _fla_source_fields_v1)
       VALUES (epoch_ms(${baseMs + 1000}), ${baseMs + 1000}, '/a', 200, '1.1.1.1', '${marker}'),
              (epoch_ms(${endMs - 40 * 3600_000}), ${endMs - 40 * 3600_000}, '/a', 200, '1.1.1.1', '${marker}')`,
    );

    const baseCtx = engine.readContext();
    const isCoalescedScan = (sql: string) =>
      sql.includes("SELECT * FROM (") && !sql.includes("AS observed_requests");
    let active = 0;
    let maxActive = 0;
    let totalCalls = 0;
    const countingCtx: DuckDBReadContext = {
      ...baseCtx,
      executeSql: async (sql, params, sig) => {
        if (!isCoalescedScan(sql)) {
          return baseCtx.executeSql(sql, params, sig);
        }
        totalCalls += 1;
        active += 1;
        if (active > maxActive) maxActive = active;
        try {
          await new Promise((resolve) => setTimeout(resolve, 10));
          return await baseCtx.executeSql(sql, params, sig);
        } finally {
          active -= 1;
        }
      },
    };
    await queryCloudInsights(body, { ...options, engine: countingCtx });
    expect(totalCalls).toBeGreaterThan(8);
    expect(maxActive).toBe(4);

    let callsBeforeError = 0;
    const failingCtx: DuckDBReadContext = {
      ...baseCtx,
      executeSql: async (sql, params, sig) => {
        if (isCoalescedScan(sql)) {
          const callNum = ++callsBeforeError;
          if (callNum === 2) {
            await new Promise((resolve) => setTimeout(resolve, 5));
            throw new Error("boom scan failure");
          }
          await new Promise((resolve) => setTimeout(resolve, 20));
          return [];
        }
        return baseCtx.executeSql(sql, params, sig);
      },
    };
    await expect(queryCloudInsights(body, { ...options, engine: failingCtx })).rejects.toThrow("boom scan failure");
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(callsBeforeError).toBe(4);
  });
});
