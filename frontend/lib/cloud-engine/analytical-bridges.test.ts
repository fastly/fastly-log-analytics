// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import { fixtureSourceMarker, getDuckDBEngine } from "./dashboard/test-fixtures";

vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["timestamp", "url", "ip", "status", "cache"]),
}));
import { CLOUD_INSIGHT_DETECTORS, queryCloudCacheCollapse, queryCloudInsights } from "./insight-scans";
import { cloudRumAnalytics, cloudRumLiveEvents } from "./rum-wire";

const engine = getDuckDBEngine();
const end = "2026-01-03T00:00:00.000Z";
const signal = new AbortController().signal;
beforeEach(async () => { await engine.reset(); });

async function seedCacheCollapse(marker: string, currentCache: "MISS" | "PASS" = "MISS") {
  const endMs = Date.parse(end);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, cache, _fla_source_fields_v1)
    SELECT 'baseline', epoch_ms(${endMs - 26 * 3600000}), ${endMs - 26 * 3600000},
      '/login', '192.0.2.1', 200, 'HIT', '${marker}' FROM range(100)`);
  await engine.executeSql(`INSERT INTO requests (scoped_key, timestamp, ts_ms, url, ip, status, cache, _fla_source_fields_v1)
    SELECT 'current', epoch_ms(${endMs - 1800000}), ${endMs - 1800000},
      '/login', '192.0.2.1', 401, '${currentCache}', '${marker}' FROM range(30)`);
}

describe("Cloud analytical wire bridges", () => {
  it("includes the most recent misses across the cache-detail lookback", async () => {
    const endMs = Date.parse(end);
    const marker = fixtureSourceMarker(["timestamp", "url", "cache", "ip", "status"], { completeProbability: true });
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, cache, ip, status, _fla_source_fields_v1)
      VALUES (epoch_ms(${endMs - 50 * 3600000}), ${endMs - 50 * 3600000}, '/hot', 'MISS', '192.0.2.1', 503, '${marker}'),
             (epoch_ms(${endMs - 26 * 3600000}), ${endMs - 26 * 3600000}, '/hot', 'MISS', '192.0.2.2', 502, '${marker}'),
             (epoch_ms(${endMs - 1800000}), ${endMs - 1800000}, '/hot', 'MISS', '192.0.2.3', 501, '${marker}'),
             (epoch_ms(${endMs - 1000000}), ${endMs - 1000000}, '/other', 'MISS', '192.0.2.4', 500, '${marker}')`);
    const body = { url: "/hot", window_size_hrs: 1, baseline_hours: 48, clamp_end: end };
    const detail = await queryCloudCacheCollapse(body, { signal, maskIps: true });
    expect(detail.recent_misses.map(({ status, ip }) => ({ status, ip }))).toEqual([
      { status: 501, ip: "192.0.2.xxx" },
      { status: 502, ip: "192.0.2.xxx" },
    ]);
  });

  it("limits the combined lookback to the 50 newest misses", async () => {
    const endMs = Date.parse(end);
    const baselineMs = endMs - 26 * 3600000;
    const marker = fixtureSourceMarker(["timestamp", "url", "cache", "status"], { completeProbability: true });
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, cache, status, _fla_source_fields_v1)
      SELECT epoch_ms(${baselineMs} + range * 1000), ${baselineMs} + range * 1000, '/hot', 'MISS', 200 + range, '${marker}'
      FROM range(60)`);
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, cache, status, _fla_source_fields_v1)
      VALUES (epoch_ms(${endMs - 1800000}), ${endMs - 1800000}, '/hot', 'MISS', 501, '${marker}')`);
    const body = { url: "/hot", window_size_hrs: 1, baseline_hours: 48, clamp_end: end };
    const detail = await queryCloudCacheCollapse(body, { signal, maskIps: false });
    expect(detail.recent_misses.map(({ status }) => status)).toEqual([
      501, ...Array.from({ length: 49 }, (_, i) => 259 - i),
    ]);
  });

  it.each([
    ["PASS", false],
    ["MISS", true],
  ] as const)("keeps a %s-only baseline distinct from a measured zero", async (baselineCache, available) => {
    const endMs = Date.parse(end);
    const marker = fixtureSourceMarker(["timestamp", "url", "cache"], { completeProbability: true });
    await engine.executeSql(`INSERT INTO requests (timestamp, ts_ms, url, cache, _fla_source_fields_v1)
      VALUES (epoch_ms(${endMs - 26 * 3600000}), ${endMs - 26 * 3600000}, '/baseline', '${baselineCache}', '${marker}'),
             (epoch_ms(${endMs - 1800000}), ${endMs - 1800000}, '/baseline', 'MISS', '${marker}')`);
    const body = { url: "/baseline", window_size_hrs: 1, baseline_hours: 48, clamp_end: end };
    const detail = await queryCloudCacheCollapse(body, { signal, maskIps: false });
    expect(detail.baseline_hit_rate).toBe(0);
    expect(detail.baseline_hit_rate_defined).toBe(available);
    expect(detail.window_hit_rate).toBe(0);
    expect(detail.timeline[0].hit_rate).toBe(0);
    expect(detail.timeline[0].hit_rate_defined).toBe(available);
    expect(detail.timeline[1].hit_rate).toBe(0);
    expect(detail.timeline[1].hit_rate_defined).toBe(true);
    expect(detail.timeline[1].expected_hits).toBe(0);
    expect(detail.timeline[1].expected_hits_defined).toBe(available);
  });

  it("exposes a cacheability regression with no cacheable recent requests", async () => {
    const marker = fixtureSourceMarker(
      ["timestamp", "url", "ip", "status", "cache"],
      { completeProbability: true },
    );
    await seedCacheCollapse(marker, "PASS");
    const body = { window_size_hrs: 1, baseline_hours: 48, clamp_end: end };
    const options = { signal, maskIps: false, filters: [] };
    const result = await queryCloudInsights(body, options);
    expect(result.insights.find((card) => card.id === "cacheability_regression")).toMatchObject({
      severity: "critical",
      items: [{ label: "/login", current_val: 100, baseline_val: 0 }],
    });
    const detail = await queryCloudCacheCollapse({ ...body, url: "/login" }, options);
    expect(detail.breakdown).toEqual({ hits: 0, misses: 0, passes: 30, other: 0 });
  });

  it("uses actual request aggregates and reports unimplemented detectors instead of clean cards", async () => {
    const marker = fixtureSourceMarker(
      ["timestamp", "url", "ip", "status", "cache"],
      { completeProbability: true },
    );
    await seedCacheCollapse(marker);
    const body = { window_size_hrs: 1, baseline_hours: 48, clamp_end: end };
    const options = { signal, maskIps: false, filters: [] };
    const result = await queryCloudInsights(body, options);
    expect(result.unsupported_detectors).toEqual([]);
    expect(result.unavailable_detectors.length).toBeGreaterThan(0);
    expect(result.insights.every((card) => CLOUD_INSIGHT_DETECTORS.has(card.id))).toBe(true);
    expect(result.insights.find((card) => card.id === "cache_collapse")).toMatchObject({
      severity: "critical",
      items: [{ label: "/login", current_val: 0, baseline_val: 100 }],
    });
    const detail = await queryCloudCacheCollapse({ ...body, url: "/login" }, options);
    expect(detail).toMatchObject({ window_hit_rate: 0, baseline_hit_rate: 100, has_data: true });
    expect(detail.recent_misses).toHaveLength(30);
  });

  it("does not claim cache collapse for legacy logs without sampling proof", async () => {
    await seedCacheCollapse(fixtureSourceMarker(["timestamp", "url", "ip", "status", "cache"]));
    const result = await queryCloudInsights(
      { window_size_hrs: 1, baseline_hours: 48, clamp_end: end, detectors: ["cache_collapse"] },
      { signal, maskIps: false, filters: [] },
    );
    expect(result.insights[0]).toMatchObject({
      id: "cache_collapse",
      severity: "info",
      items: [],
      not_evaluated: { reason: "sampling" },
    });
  });

  it("returns measured RUM wire fields and limits live events to the requested range", async () => {
    const at = Date.parse(end) - 1000;
    await engine.executeSql(`INSERT INTO client_vitals (
      scoped_key, timestamp, ts_ms, metric_name, metric_value, page_url, browser_name, os_name, session_id, request_event_id
    ) SELECT 'v', epoch_ms(${at}), ${at}, 'LCP', 1800 + range * 200, '/home', 'Chrome', 'Test OS', 's', 'r' || range
      FROM range(3)`);
    await engine.executeSql(`INSERT INTO client_errors (
      scoped_key, timestamp, ts_ms, error_message, filename, page_url, session_id, lineno, colno
    ) VALUES ('e', epoch_ms(${at}), ${at}, 'Failure', 'app.js', '/home', 's', 12, 4),
      ('old', epoch_ms(1000), 1000, 'Outside range', 'old.js', '/old', 's', 1, 1)`);
    const params = { start_time: "2026-01-02T00:00:00Z", end_time: end, signal };
    const result = await cloudRumAnalytics(params);
    expect(result).toMatchObject({
      beacon_count: 4, pageview_count: 3, error_count: 1,
      environments: { browsers: { Chrome: 3 } },
      errors: [{ message: "Failure", file: "app.js", line: 12, col: 4, count: 1 }],
      vitals: { lcp: { p75: 2.1 } },
      worst_pages: [{ path: "/home", avg_load_time: null, lcp_p75: 2.1, error_rate: 25 }],
    });
    expect(result.trends.pageviews).toEqual([...Array(23).fill(0), 3]);
    await engine.executeSql(`INSERT INTO client_vitals (
      scoped_key, timestamp, ts_ms, metric_name, metric_value, page_url, request_event_id
    ) VALUES ('v', epoch_ms(${at}), ${at}, 'page_load', 3500, '/home', 'r0')`);
    const navigation = await cloudRumAnalytics(params);
    expect(navigation.beacon_count).toBe(4);
    expect(navigation.worst_pages[0].avg_load_time).toBe(3.5);
    const live = await cloudRumLiveEvents(params);
    expect(live).toHaveLength(5);
    expect(live.filter((row) => row.os === "Test OS")).toHaveLength(3);
    expect(live.some((row) => row.path === "/old")).toBe(false);
  });
});
