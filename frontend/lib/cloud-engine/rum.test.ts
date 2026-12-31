// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it, vi } from "vitest";
import { Histogram } from "./dashboard/histogram";
import { Hll } from "./dashboard/hll";
import { fetchLanes } from "./fetch-lanes";
import { queryRumWireFromRollup, selectRumSummaryFiles, type RumRollupSource } from "./rum-rollup";
import { DuckDBAnalyticalEngine, getDuckDBEngine } from "./dashboard/test-fixtures";
import { redactQueryRowsForPii } from "./query";
import { cloudRumAnalytics, cloudRumLiveEvents, cloudRumRequestLog, cloudRumUsage, cloudRumWaterfall, queryRumResourceTimings } from "./rum-wire";
import * as rumModule from "./rum";
import {
  classifyCwvRating,
  queryRumLiveEvents,
  shapeRumEnvironments,
} from "./rum";

describe("Feature F23 — RUM & Web Vitals cloud-engine", () => {
  it("scopes service rows exactly and uses client identity when session_id is empty", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, service_id, ts_ms, request_event_id, client_id, session_id, metric_name, metric_value)
        VALUES
          ('wanted-1', 'svc-1', 1700000000000, '', 'client-1', '', 'LCP', 1000),
          ('wanted-2', 'svc-1', 1700000000100, '', 'client-1', '', 'CLS', 0.05),
          ('legacy-null', NULL, 1700000000200, 'other', 'client-2', '', 'LCP', 2000),
          ('other-service', 'svc-2', 1700000000300, 'other-2', 'client-3', '', 'LCP', 3000)`);
      const wire = await cloudRumAnalytics({ engine, service_id: "svc-1" });
      expect(wire).toMatchObject({ beacon_count: 1, pageview_count: 1 });
    } finally {
      await engine.reset();
    }
  });

  it("keeps anonymous same-second beacons row-unique", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, service_id, ts_ms, request_event_id, client_id, metric_name, metric_value)
        VALUES
          ('anonymous-1', 'svc-1', 1700000000000, '', '', 'LCP', 1000),
          ('anonymous-2', 'svc-1', 1700000000100, '', '', 'CLS', 0.05)`);
      const wire = await cloudRumAnalytics({ engine, service_id: "svc-1" });
      expect(wire).toMatchObject({ beacon_count: 2, pageview_count: 2 });
    } finally {
      await engine.reset();
    }
  });

  it("keeps anonymous rows from one Parquet file row-unique", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      columnData: [
        { name: "timestamp", type: "INT64", data: [BigInt(1700000000000), BigInt(1700000000000)] },
        { name: "metric_name", type: "STRING", data: ["LCP", "CLS"] },
        { name: "metric_value", type: "DOUBLE", data: [1000, 0.05] },
        { name: "client_id", type: "STRING", data: ["", ""] },
        { name: "request_event_id", type: "STRING", data: ["", ""] },
      ],
    });
    try {
      await engine.syncRumFiles(
        [{ scopedKey: "one-file", key: "one-file.parquet", bytes }],
        [],
      );
      const wire = await cloudRumAnalytics({ engine });
      expect(wire).toMatchObject({ beacon_count: 2, pageview_count: 2 });
    } finally {
      await engine.reset();
    }
  });

  it("uses recorded metric ratings before threshold-derived ratings", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, request_event_id, metric_name, metric_value, rating)
        VALUES ('rated', 1700000000000, 'rated-1', 'LCP', 1000, 'poor')`);
      expect((await cloudRumAnalytics({ engine })).vitals.lcp.distribution).toEqual({
        good: 0,
        needs_improvement: 0,
        poor: 100,
      });
    } finally {
      await engine.reset();
    }
  });

  it("marks sampled estimates with explicit approximation metadata", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, request_event_id, metric_name, metric_value, sample_rate)
        VALUES ('sampled', 1700000000000, 'sampled-1', 'LCP', 1000, 0.25)`);
      expect(await cloudRumAnalytics({ engine })).toMatchObject({
        estimated: true,
        _approx: true,
        _approx_note: "Counts are inverse-probability estimates from sampled RUM sessions.",
      });
    } finally {
      await engine.reset();
    }
  });

  it("surfaces request-edge failures from resource timing reads", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, resource_url, req_id)
        VALUES ('resource', 1700000000000, 'ttlb', 250, '/api/data', 'rid-1')`);
      await expect(queryRumResourceTimings({
        engine,
        loadRequestEdges: async () => {
          throw new Error("request edge lookup failed");
        },
      })).rejects.toThrow("request edge lookup failed");
    } finally {
      await engine.reset();
    }
  });

  it("filters RUM-only shared, vital-only and error-only fields against their actual tables", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, browser_name)
        VALUES ('v', 1700000000000, 'LCP', 1000, 'Chrome'),
          ('v', 1700000001000, 'CLS', 0.1, 'Safari')`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, error_type, error_message, browser_name)
        VALUES ('e', 1700000000000, 'TypeError', 'Synthetic failure', 'Chrome')`);
      for (const [field, mode, value, vitals, errors] of [
        ["browser_name", "include", "Chrome", 1, 1],
        ["browser", "include", "Chrome", 1, 1],
        ["metric_name", "include", "LCP", 1, 0],
        ["metric_value", "include", "1000.0", 1, 0],
        ["error_type", "include", "TypeError", 0, 1],
        ["metric_name", "exclude", "LCP", 1, 1],
      ] as const) {
        const params = { engine, filters: { [field]: { mode, values: [value] } } };
        expect((await queryRumLiveEvents(params)).events, field).toHaveLength(vitals + errors);
      }
      const bounded = { engine, start_time: 1700000000000, end_time: 1700000001000 };
      expect((await queryRumLiveEvents(bounded)).events).toHaveLength(2);
    } finally {
      await engine.reset();
    }
  });

  it("rejects active fields absent from RUM instead of ignoring them or compiling request columns", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      for (const field of ["unknown_field", "host"]) {
        const params = { engine, filters: { [field]: { mode: "exclude" as const, values: ["offline-value"] } } };
        await expect(cloudRumAnalytics(params)).rejects.toThrow("Unsupported RUM filter");
        await expect(queryRumLiveEvents(params)).rejects.toThrow("Unsupported RUM filter");
      }
    } finally {
      await engine.reset();
    }
  });

  it("returns CWV wire distributions as percentages for two LCP beacons", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value)
        VALUES ('rum-1', 1700000000000, 'LCP', 2000),
          ('rum-2', 1700000001000, 'LCP', 4000)`);
      const data = await cloudRumAnalytics({});
      expect(data.beacon_count).toBe(2);
      expect(data.vitals.lcp).toEqual({
        p75: 3.5,
        distribution: { good: 50, needs_improvement: 50, poor: 0 },
      });
      expect(data.vitals.cls).toEqual({
        p75: null,
        distribution: { good: 0, needs_improvement: 0, poor: 0 },
      });
    } finally {
      await engine.reset();
    }
  });

  it("ranks worst pages by error rate and reports real page load time like High-Scale", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      const busy = Array.from({ length: 10 }, (_, i) =>
        `('rum', ${1700000000000 + i * 1000}, 'busy-${i}', 'LCP', 1000, '/busy')`).join(", ");
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, request_event_id, metric_name, metric_value, page_url)
        VALUES ${busy}, ('rum', 1700000020000, 'broken-0', 'LCP', 3000, '/broken'),
          ('rum', 1700000020000, 'broken-0', 'TTFB', 1000, '/broken'),
          ('rum', 1700000020000, 'broken-0', 'page_load', 2000, '/broken'),
          ('rum', 1700000040000, 'rid00001', 'ttlb', 90000, '/busy')`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, request_event_id, error_message, page_url)
        VALUES ('rum', 1700000030000, 'busy-e1', 'x', '/busy'),
          ('rum', 1700000031000, 'busy-e2', 'x', '/busy'),
          ('rum', 1700000032000, 'broken-e1', 'x', '/broken')`);
      const analytics = await cloudRumAnalytics({ engine });
      const pages = analytics.worst_pages;
      expect(pages.map((page) => page.path)).toEqual(["/broken", "/busy"]);
      expect(pages[0]).toMatchObject({ views: 1, avg_load_time: 2, error_rate: 50 });
      expect(pages[1]).toMatchObject({ views: 10, avg_load_time: null, error_rate: 16.67 });
      expect(analytics.pageview_count).toBe(11);
    } finally {
      await engine.reset();
    }
  });

  it("sets no_data message and null CWV distributions when no beacons exist", async () => {
    const engine = getDuckDBEngine();
    try {
      const data = await cloudRumAnalytics({});
      expect(data.no_data).toBe(true);
      expect(data.beacon_count).toBe(0);
      expect(data).toHaveProperty("message", "Waiting for real-time RUM user events...");
      for (const name of ["lcp", "cls", "inp"] as const) {
        expect(data.vitals[name]).toEqual({
          p75: null,
          distribution: null,
        });
      }
    } finally {
      await engine.reset();
    }
  });

  it("applies JSON page filters to analytics and live events", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, country, page_url)
        VALUES ('rum', 1700000000000, 'LCP', 2000, 'US', '/home'),
          ('rum', 1700000001000, 'LCP', 4000, 'CA', '/other')`);
      const params = {
        engine, filters: JSON.stringify({ country: { mode: "include", values: ["US"] } }),
      };
      expect((await cloudRumAnalytics(params)).beacon_count).toBe(1);
      expect((await queryRumLiveEvents(params)).events).toHaveLength(1);
    } finally {
      await engine.reset();
    }
  });

  it("classifies CWV boundary ratings accurately", () => {
    expect(classifyCwvRating("LCP", 2500)).toBe("good");
    expect(classifyCwvRating("LCP", 2501)).toBe("needs-improvement");
    expect(classifyCwvRating("LCP", 4001)).toBe("poor");
    expect(classifyCwvRating("CLS", 0.1)).toBe("good");
    expect(classifyCwvRating("CLS", 0.26)).toBe("poor");
    expect(classifyCwvRating("INP", 200)).toBe("good");
    expect(classifyCwvRating("INP", 501)).toBe("poor");
  });

  it("shapes RUM environment distributions with percentage shares", () => {
    const shaped = shapeRumEnvironments({
      browsers: [
        { name: "Chrome", count: 75 },
        { name: "Safari", count: 25 },
      ],
      devices: [["desktop", 100]],
    });
    expect(shaped.browsers[0].pct).toBe(75);
    expect(shaped.browsers[1].pct).toBe(25);
    expect(shaped.devices[0].pct).toBe(100);
  });

  it("aggregates a day of per-period RUM files within the engine memory limit", async () => {
    // Cloud exposes client_vitals as one UNION ALL branch per parquet file, and
    // every branch pays for each count(DISTINCT …) hash table: a few hundred
    // files × the analytics distinct counts exhausted the 256 MB limit on ~10k rows.
    const engine = new DuckDBAnalyticalEngine();
    const base = 1700000000000;
    const files = Array.from({ length: 500 }, (_, index) => {
      const columnData = [
        { name: "ts_ms", type: "INT64" as const, data: Array.from({ length: 20 }, (_, row) => BigInt(base + index * 60000 + row * 1000)) },
        { name: "req_id", type: "STRING" as const, data: Array.from({ length: 20 }, (_, row) => `req-${index}-${row}`) },
        { name: "metric_name", type: "STRING" as const, data: Array.from({ length: 20 }, (_, row) => row % 2 ? "LCP" : "CLS") },
        { name: "metric_value", type: "DOUBLE" as const, data: Array.from({ length: 20 }, (_, row) => row % 2 ? 2000 : 0.05) },
        { name: "pathname", type: "STRING" as const, data: Array.from({ length: 20 }, () => "/home") },
      ];
      const bytes = parquetWriteBuffer({ columnData, codec: "SNAPPY" });
      return { scopedKey: `rum:period-${index}`, key: `period-${index}.parquet`, bytes };
    });
    try {
      await engine.syncRumFiles(files, []);
      const data = await cloudRumAnalytics({ engine });
      expect(data.beacon_count).toBe(10000);
      expect(data.trends.timestamps.length).toBeGreaterThan(1);
    } finally {
      await engine.reset();
    }
  }, 90_000);
  it("applies case-insensitive RUM filters and includes live event context fields", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, device_type, browser_name, os_name, country, region, city, pop, tls, ttfb)
        VALUES ('v', 1700000000000, 'LCP', 1800, 'Desktop', 'Chrome', 'macOS', 'US', 'VA', 'Ashburn', 'IAD', 'TLSv1.3', 0.042)`);
      const live = await queryRumLiveEvents({
        engine,
        filters: { browser: { mode: "include", values: ["chrome"] } },
      });
      expect(live.events).toHaveLength(1);
      expect(live.events[0]).toMatchObject({
        region: "VA",
        city: "Ashburn",
        pop: "IAD",
        tls: "TLSv1.3",
        ttfb: 0.042,
      });
    } finally {
      await engine.reset();
    }
  });

  it("scales Cloud RUM counts by sample_rate, populates fcp/ttfb vitals, and pads >48h trends daily", async () => {
    const engine = getDuckDBEngine();
    try {
      const t0 = Date.parse("2026-09-01T00:10:00Z");
      const t3 = Date.parse("2026-09-03T12:10:00Z");
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, client_id, metric_name, metric_value, page_url, browser_name, sample_rate)
        VALUES
          ('rum', ${t0}, 'sampled', 'LCP', 1000, '/home', 'Firefox', 0.5),
          ('rum', ${t0}, 'sampled', 'CLS', 0.1, '/home', 'Firefox', 0.5),
          ('rum', ${t0}, 'sampled', 'FCP', 1500, '/home', 'Firefox', 0.5),
          ('rum', ${t0}, 'sampled', 'TTFB', 500, '/home', 'Firefox', 0.5),
          ('rum', ${t0}, 'sampled', 'event_click', 1, '/home', 'Firefox', 0.5),
          ('rum', ${t3}, 'unsampled', 'LCP', 3000, '/home', 'Chrome', 1.0),
          ('rum', ${t3}, 'unsampled', 'ttlb', 250, '/home', 'Chrome', 1.0)`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, client_id, error_message, page_url, sample_rate)
        VALUES
          ('rum', ${t0}, 'sampled', 'Boom', '/home', 0.25),
          ('rum', ${t0}, 'sampled', 'Boom', '/home', 0.25)`);

      const data = await cloudRumAnalytics({
        start_time: "2026-09-01T00:00:00Z",
        end_time: "2026-09-04T00:00:00Z",
      });
      expect(data.estimated).toBe(true);
      expect(data.pageview_count).toBe(3);
      expect(data.interaction_count).toBe(2);
      expect(data.error_count).toBe(4);
      expect(data.beacon_count).toBe(5);
      expect(data.vitals.fcp).toEqual({
        p75: 1.5,
        distribution: { good: 100, needs_improvement: 0, poor: 0 },
      });
      expect(data.vitals.ttfb).toEqual({
        p75: 0.5,
        distribution: { good: 100, needs_improvement: 0, poor: 0 },
      });
      expect(data.environments.browsers).toEqual({ Firefox: 2, Chrome: 1 });
      expect(data.errors[0].count).toBe(8);
      expect(data.trends.timestamps).toEqual([
        "2026-09-01T00:00:00.000Z",
        "2026-09-02T00:00:00.000Z",
        "2026-09-03T00:00:00.000Z",
      ]);
      expect(data.trends.pageviews).toEqual([2, 0, 1]);
      expect(data.trends.errors).toEqual([4, 0, 0]);
      expect(data.trends.fcp).toEqual([1.5, null, null]);
      expect(data.trends.ttfb).toEqual([0.5, null, null]);
      expect(data.trends.error_rate).toEqual([66.67, null, 0]);
    } finally {
      await engine.reset();
    }
  });

  it("deduplicates hour_bundle over window summaries, covers compacted raw files, uses fetchLanes, preserves FCP/TTFB in vitals and trends, and skips raw DuckDB", async () => {
    const T_H8 = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_H9 = Date.UTC(2027, 0, 15, 9, 0, 0);
    const T_OPEN_END = T_H9 + 3 * 60_000;
    const T_END = T_H9 + 5 * 60_000;

    function buildRumSummaryBuf(opts: {
      bucketMs: number;
      lcpMs: number;
      clsVal: number;
      inpMs: number;
      fcpMs: number;
      ttfbMs: number;
      cid: string;
      sampled?: boolean;
    }): ArrayBuffer {
      const hist = (scaled: number) => {
        const h = new Histogram();
        h.add(scaled);
        return h.toBytes();
      };
      const cidHll = new Hll();
      cidHll.add(opts.cid);
      const msgHll = new Hll();
      msgHll.add("TypeError: boom");

      type Row = {
        kind: string;
        bucket: bigint | null;
        key: string | null;
        count: bigint | null;
        good: bigint | null;
        poor: bigint | null;
        value_hist: Uint8Array | null;
        lcp_hist: Uint8Array | null;
        cls_hist: Uint8Array | null;
        inp_hist: Uint8Array | null;
        cid_hll: Uint8Array | null;
        msg_hll: Uint8Array | null;
        min_line: bigint | null;
        min_col: bigint | null;
        last_ts: bigint | null;
        truncated: boolean | null;
      };
      const blank = {
        bucket: null, key: null, count: null, good: null, poor: null,
        value_hist: null, lcp_hist: null, cls_hist: null, inp_hist: null,
        cid_hll: null, msg_hll: null, min_line: null, min_col: null, last_ts: null, truncated: null,
      };
      const rows: Row[] = [
        { ...blank, kind: "metric", bucket: BigInt(opts.bucketMs), key: "LCP", count: BigInt(1), good: BigInt(1), poor: BigInt(0), value_hist: hist(opts.lcpMs * 1000) },
        { ...blank, kind: "metric", bucket: BigInt(opts.bucketMs), key: "CLS", count: BigInt(1), good: BigInt(1), poor: BigInt(0), value_hist: hist(opts.clsVal * 1_000_000) },
        { ...blank, kind: "metric", bucket: BigInt(opts.bucketMs), key: "INP", count: BigInt(1), good: BigInt(1), poor: BigInt(0), value_hist: hist(opts.inpMs * 1000) },
        { ...blank, kind: "metric", bucket: BigInt(opts.bucketMs), key: "FCP", count: BigInt(1), good: BigInt(1), poor: BigInt(0), value_hist: hist(opts.fcpMs * 1000) },
        { ...blank, kind: "metric", bucket: BigInt(opts.bucketMs), key: "TTFB", count: BigInt(1), good: BigInt(1), poor: BigInt(0), value_hist: hist(opts.ttfbMs * 1000) },
        { ...blank, kind: "metric", bucket: BigInt(opts.bucketMs), key: "EVENT_CLICK", count: BigInt(2), good: BigInt(0), poor: BigInt(0), value_hist: hist(1000) },
        { ...blank, kind: "vitals_total", bucket: BigInt(opts.bucketMs), count: BigInt(7), cid_hll: cidHll.toBytes() },
        { ...blank, kind: "page", key: "/checkout", count: BigInt(1), lcp_hist: hist(opts.lcpMs * 1000), cls_hist: hist(opts.clsVal * 1_000_000), inp_hist: hist(opts.inpMs * 1000), truncated: false },
        { ...blank, kind: "env", key: JSON.stringify(["browser", "Chrome"]), count: BigInt(1), truncated: false },
        { ...blank, kind: "env", key: JSON.stringify(["os", "macOS"]), count: BigInt(1), truncated: false },
        { ...blank, kind: "env", key: JSON.stringify(["device", "desktop"]), count: BigInt(1), truncated: false },
        { ...blank, kind: "errors_total", bucket: BigInt(opts.bucketMs), count: BigInt(1), cid_hll: cidHll.toBytes(), msg_hll: msgHll.toBytes() },
        { ...blank, kind: "error", key: JSON.stringify(["TypeError: boom", "app.js"]), count: BigInt(1), cid_hll: cidHll.toBytes(), min_line: BigInt(12), min_col: BigInt(4), last_ts: BigInt(opts.bucketMs), truncated: false },
      ];
      if (opts.sampled) {
        rows.push({ ...blank, kind: "sampled", count: BigInt(1) });
      }
      return parquetWriteBuffer({
        columnData: [
          { name: "kind", type: "STRING", data: rows.map((r) => r.kind) },
          { name: "bucket", type: "INT64", data: rows.map((r) => r.bucket) },
          { name: "key", type: "STRING", data: rows.map((r) => r.key) },
          { name: "count", type: "INT64", data: rows.map((r) => r.count) },
          { name: "good", type: "INT64", data: rows.map((r) => r.good) },
          { name: "poor", type: "INT64", data: rows.map((r) => r.poor) },
          { name: "value_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.value_hist) },
          { name: "lcp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.lcp_hist) },
          { name: "cls_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.cls_hist) },
          { name: "inp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.inp_hist) },
          { name: "cid_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.cid_hll) },
          { name: "msg_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.msg_hll) },
          { name: "min_line", type: "INT64", data: rows.map((r) => r.min_line) },
          { name: "min_col", type: "INT64", data: rows.map((r) => r.min_col) },
          { name: "last_ts", type: "INT64", data: rows.map((r) => r.last_ts) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        ],
        kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
      });
    }

    const hourKey = "processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=08-c60-n600-h0123456789abcdef.parquet";
    const redundantWinKey = `processed/rum/summary/year=2027/month=01/day=15/hour=08/summary=${T_H8 / 1000}-${(T_H8 + 60_000) / 1000}-p0s0-n10.parquet`;
    const openKey = `processed/summary_bundle/rum/year=2027/month=01/day=15/open_bundle=09-${T_OPEN_END}-c3-n30-h0123456789abcdef.parquet`;
    const trailingWinKey = `processed/rum/summary/year=2027/month=01/day=15/hour=09/summary=${T_OPEN_END / 1000}-${T_END / 1000}-p4s0-n10.parquet`;
    const compactRawKey = `processed/rum/client_vitals/year=2027/month=01/day=15/hour=08/compact=${T_H8 / 1000}-${T_H9 / 1000}-c1-n600.parquet`;
    const openRawKey = `processed/rum/client_vitals/year=2027/month=01/day=15/hour=09/window=${T_H9 / 1000}-${T_END / 1000}-p1s0-n40.parquet`;

    const buffers: Record<string, ArrayBuffer> = {
      [hourKey]: buildRumSummaryBuf({ bucketMs: T_H8, lcpMs: 2000, clsVal: 0.05, inpMs: 120, fcpMs: 1100, ttfbMs: 400, cid: "c1" }),
      [openKey]: buildRumSummaryBuf({ bucketMs: T_H9, lcpMs: 2400, clsVal: 0.08, inpMs: 150, fcpMs: 1400, ttfbMs: 600, cid: "c2" }),
      [trailingWinKey]: buildRumSummaryBuf({ bucketMs: T_H9, lcpMs: 2400, clsVal: 0.08, inpMs: 150, fcpMs: 1400, ttfbMs: 600, cid: "c3" }),
    };

    const fetchedKeys: string[] = [];
    const rollupSource: RumRollupSource = {
      async fetchJson(url) {
        const view = new URL(url, "http://localhost").searchParams.get("view");
        if (view === "summary") {
          return {
            files: [
              { key: hourKey, kind: "hour", start: new Date(T_H8).toISOString(), end: new Date(T_H9).toISOString(), size: 100, rows: 10 },
              { key: redundantWinKey, start: new Date(T_H8).toISOString(), end: new Date(T_H8 + 60_000).toISOString(), size: 50, rows: 5 },
              { key: openKey, kind: "hour", start: new Date(T_H9).toISOString(), end: new Date(T_OPEN_END).toISOString(), size: 80, rows: 8 },
              { key: trailingWinKey, start: new Date(T_OPEN_END).toISOString(), end: new Date(T_END).toISOString(), size: 40, rows: 4 },
            ],
            next_cursor: null,
            complete: true,
          };
        }
        return {
          files: [
            { key: compactRawKey, start: new Date(T_H8).toISOString(), end: new Date(T_H9).toISOString(), size: 1000, rows: 600 },
            { key: openRawKey, start: new Date(T_H9).toISOString(), end: new Date(T_END).toISOString(), size: 200, rows: 40 },
          ],
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile(key) {
        fetchedKeys.push(key);
        return { bytes: buffers[key], cached: false };
      },
    };

    const laneSpy = vi.spyOn(fetchLanes, "run");
    const explodingEngine = {
      executeSql: vi.fn(() => {
        throw new Error("raw DuckDB must not be queried when RUM rollup covers range");
      }),
    } as unknown as DuckDBAnalyticalEngine;

    try {
      const wire = await cloudRumAnalytics({
        start_time: T_H8,
        end_time: T_END,
        engine: explodingEngine,
        rollupSource,
      });
      expect(fetchedKeys.sort()).toEqual([hourKey, openKey, trailingWinKey].sort());
      expect(laneSpy).toHaveBeenCalledWith("summary", expect.any(Function));
      expect(explodingEngine.executeSql).not.toHaveBeenCalled();

      expect(wire.no_data).toBe(false);
      expect(wire.estimated).toBe(true);
      expect((wire as { _approx?: boolean })._approx).toBe(true);
      expect((wire as { estimation_reasons?: string[] }).estimation_reasons).toEqual(
        expect.arrayContaining(["histogram CWV percentiles"]),
      );
      expect((wire as { _approx_note?: string })._approx_note).toContain("Summary rollup values are approximate");
      expect(wire.vitals.fcp.p75).toBeGreaterThan(1.0);
      expect(wire.vitals.ttfb.p75).toBeGreaterThan(0.3);
      expect(wire.vitals.fid.fcp).toBe(wire.vitals.fcp.p75);
      expect(wire.vitals.fid.ttfb).toBe(wire.vitals.ttfb.p75);
      expect(wire.trends.timestamps).toEqual([
        "2027-01-15T08:00:00.000Z",
        "2027-01-15T09:00:00.000Z",
      ]);
      expect(wire.trends.fcp[0]).toBeGreaterThan(1.0);
      expect(wire.trends.fcp[1]).toBeGreaterThan(1.3);
      expect(wire.trends.ttfb[0]).toBeGreaterThan(0.3);
      expect(wire.trends.ttfb[1]).toBeGreaterThan(0.5);
      expect(wire.worst_pages[0].path).toBe("/checkout");
      expect(wire.errors[0].message).toBe("TypeError: boom");
      expect(wire.environments.browsers).toEqual({ Chrome: 3 });

      const sampledBuf = buildRumSummaryBuf({
        bucketMs: T_H8, lcpMs: 2000, clsVal: 0.05, inpMs: 120, fcpMs: 1100, ttfbMs: 400, cid: "c1", sampled: true,
      });
      const sampledSource: RumRollupSource = {
        ...rollupSource,
        async fetchFile(key) {
          return { bytes: key === hourKey ? sampledBuf : buffers[key], cached: false };
        },
      };
      const sampledWire = await queryRumWireFromRollup(sampledSource, { start_time: T_H8, end_time: T_END });
      expect(sampledWire).toBeNull();
    } finally {
      laneSpy.mockRestore();
    }
  });

  it("second-aligns listing bounds and skips duplicate rum/raw fetch when rawManifest is pre-supplied", async () => {
    const startMs = Date.parse("2027-01-15T08:00:00.250Z");
    const endMs = Date.parse("2027-01-15T09:00:00.250Z");
    const seenUrls: string[] = [];
    const source: RumRollupSource = {
      async fetchJson(url) {
        seenUrls.push(url);
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() {
        throw new Error("should not fetch files for empty manifest");
      },
    };

    await queryRumWireFromRollup(
      source,
      { start_time: startMs, end_time: endMs },
      { rawManifest: { files: [], complete: true } },
    );

    expect(seenUrls).toHaveLength(1);
    const params = new URL(seenUrls[0], "http://localhost").searchParams;
    expect(params.get("view")).toBe("summary");
    expect(params.get("from")).toBe("2027-01-15T08:00:00.000Z");
    expect(params.get("to")).toBe("2027-01-15T09:00:01.000Z");
  });

  it("joins client ttlb resource timings to requests, coerces Utf8 asn strings, and masks request-log PII", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      const vitalsBytes = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000005000), new Date(1700000010000), new Date(1700000020000)] },
          { name: "metric_name", type: "STRING", data: ["LCP", "ttlb", "ttlb"] },
          { name: "metric_value", type: "DOUBLE", data: [2100, 1200, 800] },
          { name: "metric_rating", type: "STRING", data: ["good", "poor", "needs_improvement"] },
          { name: "pathname", type: "STRING", data: ["/checkout", "/checkout", "/checkout"] },
          { name: "resource_url", type: "STRING", data: ["", "/api/pay", "/api/pay"] },
          { name: "req_id", type: "STRING", data: ["rid-page-1", "rid-join-1", "rid-join-2"] },
          { name: "asn", type: "STRING", data: ["15169", "AS15169", ""] },
          { name: "sample_rate", type: "DOUBLE", data: [0.5, 0.5, 0.5] },
          { name: "browser", type: "STRING", data: ["Chrome", "Chrome", "Firefox"] },
          { name: "os", type: "STRING", data: ["macOS", "macOS", "Linux"] },
          { name: "device", type: "STRING", data: ["Desktop", "Desktop", "Desktop"] },
          { name: "cid", type: "STRING", data: ["c1", "c1", "c2"] },
          { name: "geo_country_code", type: "STRING", data: ["US", "US", "US"] },
          { name: "geo_city", type: "STRING", data: ["Austin", "Austin", "Austin"] },
          { name: "geo_region", type: "STRING", data: ["TX", "TX", "TX"] },
          { name: "server_pop", type: "STRING", data: ["DFW", "DFW", "DFW"] },
          { name: "tls_version", type: "STRING", data: ["TLSv1.3", "TLSv1.3", "TLSv1.3"] },
        ],
        codec: "SNAPPY",
      });
      await engine.syncRumFiles(
        [{ scopedKey: "r:1", key: "r1.parquet", bytes: vitalsBytes }],
        [],
      );
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, rid, method, url, status, pop, ip, asn, elapsed)
        VALUES ('req-ttlb', 1700000010000, 'rid-join-1', 'GET', 'https://shop.test/users/203.0.113.9/pay', 200, 'DFW', '203.0.113.9', 15169, 320500)`);

      const analytics = await cloudRumAnalytics({ engine });
      expect(analytics.estimated).toBe(true);
      expect(analytics.slowest_urls).toHaveLength(1);
      expect(analytics.slowest_urls?.[0]).toMatchObject({
        url: "/api/pay",
        requests: 4,
        matched_requests: 2,
        edge_avg: 320.5,
      });
      expect(analytics.slowest_networks?.[0]).toMatchObject({
        asn: "AS15169",
        requests: 2,
        matched_requests: 2,
      });

      const live = await cloudRumLiveEvents({ engine });
      const resourceEvent = live.find((e) => e.type === "resource" && e.req_id === "rid-join-1");
      expect(resourceEvent).toBeDefined();
      expect(resourceEvent?.req_id).toBe("rid-join-1");
      expect(resourceEvent?.resource_url).toBe("/api/pay");

      const unmasked = await cloudRumRequestLog({ engine, req_id: "rid-join-1" });
      expect(unmasked.found).toBe(true);
      expect(unmasked.request?.client_ip).toBe("203.0.113.9");

      const maskedRow = redactQueryRowsForPii([unmasked.request!], true)[0];
      expect(maskedRow.client_ip).toBe("0.0.0.0");
      expect(JSON.stringify(maskedRow)).not.toContain("203.0.113.9");
    } finally {
      await engine.reset();
    }
  });

  it("enforces RUM parity: live-events maskIps/ttfb/pageview/limit, removed stubs, errors[].file fallback, and worst_pages sort", async () => {
    expect("queryRumStatus" in rumModule).toBe(false);
    expect("queryRumVersions" in rumModule).toBe(false);

    const engine = new DuckDBAnalyticalEngine();
    try {
      const nowMs = Date.now();
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, client_id, session_id, ttfb)
        VALUES
          ('v1', ${nowMs - 10_000}, 'LCP', 2100, '/checkout?ip=203.0.113.9', 'cid-secret-1', 'sess-secret-1', 0.123),
          ('v2', ${nowMs - 20_000}, 'page_load', 1200, '/fast', 'cid-2', 'sess-2', 45),
          ('v3', ${nowMs - 30_000}, 'page_load', 3400, '/slow', 'cid-3', 'sess-3', 80)`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, error_message, filename, page_url, session_id)
        VALUES ('e1', ${nowMs - 5_000}, 'ReferenceError', '', '/checkout?ip=203.0.113.9', 'sess-secret-1')`);

      const maskedLive = await cloudRumLiveEvents({ engine, maskIps: true });
      expect(maskedLive.length).toBeGreaterThan(0);
      expect(maskedLive.every((ev) => ev.type !== "vital")).toBe(true);
      const vitalEv = maskedLive.find((ev) => ev.metric_name === "LCP");
      expect(vitalEv?.type).toBe("pageview");
      expect(vitalEv?.raw_log.ttfb).toBe(123);
      expect(JSON.stringify(maskedLive)).not.toContain("203.0.113.9");
      expect(JSON.stringify(maskedLive)).not.toContain("sess-secret-1");
      expect(JSON.stringify(maskedLive)).not.toContain("cid-secret-1");

      const analytics = await cloudRumAnalytics({ engine });
      expect(analytics.errors[0].file).toBe("unknown.js");
      expect(analytics.worst_pages.map((p) => p.path)).toEqual([
        "/checkout?ip=203.0.113.9",
        "/slow",
        "/fast",
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("counts physical unweighted distinct beacons for RUM Class A usage billing and rounds cost and daily average", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, client_id, request_event_id, sample_rate)
        VALUES
          ('v1', 1767229200000, 'LCP', 1200, '/a', 'beacon-1', 'req-1', 0.25),
          ('v2', 1767232800000, 'CLS', 0.05, '/a', 'beacon-1', 'req-1', 0.25),
          ('v3', 1767236400000, 'LCP', 900, '/b', 'beacon-2', 'req-2', 0.25)`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, error_message, page_url, client_id, request_event_id, sample_rate)
        VALUES ('e1', 1767240000000, 'Boom', '/b', 'beacon-2', 'req-2', 0.25)`);

      const usage = await cloudRumUsage(
        {
          engine,
          start_time: "2026-01-01T00:00:00Z",
          end_time: "2026-01-04T00:00:00Z",
        },
        0.0025,
      );
      expect(usage.data).toEqual([
        {
          date: "2026-01-01",
          beacon_count: 2,
          estimated_class_a_ops: 2,
          estimated_cost_usd: 0.000005,
        },
      ]);
      expect(usage.total_beacons).toBe(2);
      expect(usage.total_estimated_class_a).toBe(2);
      expect(usage.total_estimated_cost_usd).toBe(0.000005);
      expect(usage.average_beacons_per_day).toBe(0.67);
    } finally {
      await engine.reset();
    }
  });

  it("derives per-pageview worst_pages.views and scales row-counted environments to pageviewCount in rumWireFromSummary", async () => {
    const T_START = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_END = T_START + 3_600_000;

    const lcpHist = new Histogram();
    const clsHist = new Histogram();
    const cidHll = new Hll();
    for (let i = 0; i < 10; i++) {
      lcpHist.add(1800 * 1_000);
      clsHist.add(Math.round(0.05 * 1_000_000));
      cidHll.add(`pv-${i}`);
    }

    const blank = {
      bucket: null as bigint | null,
      key: null as string | null,
      count: null as bigint | null,
      good: null as bigint | null,
      poor: null as bigint | null,
      value_hist: null as Uint8Array | null,
      lcp_hist: null as Uint8Array | null,
      cls_hist: null as Uint8Array | null,
      inp_hist: null as Uint8Array | null,
      cid_hll: null as Uint8Array | null,
      msg_hll: null as Uint8Array | null,
      min_line: null as bigint | null,
      min_col: null as bigint | null,
      last_ts: null as bigint | null,
      truncated: null as boolean | null,
    };

    // Mirrors rum_summary.rs: 10 pageviews emitting 14 vital rows each (140 total rows),
    // 9 pageviews on Chrome (126 rows) and 1 on Safari (14 rows).
    const rows = [
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "LCP", count: BigInt(10), good: BigInt(10), poor: BigInt(0), value_hist: lcpHist.toBytes() },
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "CLS", count: BigInt(10), good: BigInt(10), poor: BigInt(0), value_hist: clsHist.toBytes() },
      { ...blank, kind: "vitals_total", bucket: BigInt(T_START), count: BigInt(140), cid_hll: cidHll.toBytes() },
      { ...blank, kind: "page", key: "/rum-demo/page1", count: BigInt(140), lcp_hist: lcpHist.toBytes(), cls_hist: clsHist.toBytes(), truncated: false },
      { ...blank, kind: "env", key: JSON.stringify(["browser", "Chrome"]), count: BigInt(126), truncated: false },
      { ...blank, kind: "env", key: JSON.stringify(["browser", "Safari"]), count: BigInt(14), truncated: false },
      { ...blank, kind: "env", key: JSON.stringify(["os", "macOS"]), count: BigInt(140), truncated: false },
      { ...blank, kind: "env", key: JSON.stringify(["device", "desktop"]), count: BigInt(140), truncated: false },
    ];

    const buf = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: rows.map((r) => r.kind) },
        { name: "bucket", type: "INT64", data: rows.map((r) => r.bucket) },
        { name: "key", type: "STRING", data: rows.map((r) => r.key) },
        { name: "count", type: "INT64", data: rows.map((r) => r.count) },
        { name: "good", type: "INT64", data: rows.map((r) => r.good) },
        { name: "poor", type: "INT64", data: rows.map((r) => r.poor) },
        { name: "value_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.value_hist) },
        { name: "lcp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.lcp_hist) },
        { name: "cls_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.cls_hist) },
        { name: "inp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.inp_hist) },
        { name: "cid_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.cid_hll) },
        { name: "msg_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.msg_hll) },
        { name: "min_line", type: "INT64", data: rows.map((r) => r.min_line) },
        { name: "min_col", type: "INT64", data: rows.map((r) => r.min_col) },
        { name: "last_ts", type: "INT64", data: rows.map((r) => r.last_ts) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });

    const sumKey = "processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=08-c60-n140-h0123456789abcdef.parquet";
    const source: RumRollupSource = {
      async fetchJson(url) {
        const view = new URL(url, "http://localhost").searchParams.get("view");
        if (view === "summary") {
          return {
            files: [{ key: sumKey, kind: "hour", start: new Date(T_START).toISOString(), end: new Date(T_END).toISOString(), size: buf.byteLength, rows: rows.length }],
            next_cursor: null,
            complete: true,
          };
        }
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() {
        return { bytes: buf, cached: false };
      },
    };

    const wire = await queryRumWireFromRollup(source, { start_time: T_START, end_time: T_END });
    expect(wire).not.toBeNull();
    expect(wire!.pageview_count).toBe(10);
    expect(wire!.worst_pages).toHaveLength(1);
    expect(wire!.worst_pages[0].views).toBe(10);
    expect(wire!.environments.browsers).toEqual({ Chrome: 9, Safari: 1 });
    expect(wire!.environments.os).toEqual({ macOS: 10 });
    expect(wire!.environments.devices).toEqual({ desktop: 10 });
  });

  it("uses CLS and PAGE_LOAD counts for pageview_count when LCP only fires on a subset of pageviews", async () => {
    const T_START = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_END = T_START + 3_600_000;
    const hist = new Histogram();
    hist.add(100_000);
    const cidHll = new Hll();
    cidHll.add("c1");
    const blank = {
      bucket: null, key: null, count: null, good: null, poor: null,
      value_hist: null, lcp_hist: null, cls_hist: null, inp_hist: null,
      cid_hll: null, msg_hll: null, min_line: null, min_col: null, last_ts: null, truncated: null,
    };
    const rows = [
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "LCP", count: BigInt(4), good: BigInt(4), poor: BigInt(0), value_hist: hist.toBytes() },
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "CLS", count: BigInt(10), good: BigInt(10), poor: BigInt(0), value_hist: hist.toBytes() },
      { ...blank, kind: "vitals_total", bucket: BigInt(T_START), count: BigInt(20), cid_hll: cidHll.toBytes() },
      { ...blank, kind: "page", key: "/rum-demo/", count: BigInt(20), lcp_hist: hist.toBytes(), cls_hist: hist.toBytes(), truncated: false },
    ];
    const buf = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: rows.map((r) => r.kind) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket == null ? null : new Date(Number(r.bucket))) },
        { name: "key", type: "STRING", data: rows.map((r) => r.key) },
        { name: "count", type: "INT64", data: rows.map((r) => r.count) },
        { name: "good", type: "INT64", data: rows.map((r) => r.good) },
        { name: "poor", type: "INT64", data: rows.map((r) => r.poor) },
        { name: "value_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.value_hist) },
        { name: "lcp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.lcp_hist) },
        { name: "cls_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.cls_hist) },
        { name: "inp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.inp_hist) },
        { name: "cid_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.cid_hll) },
        { name: "msg_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.msg_hll) },
        { name: "min_line", type: "INT64", data: rows.map((r) => r.min_line) },
        { name: "min_col", type: "INT64", data: rows.map((r) => r.min_col) },
        { name: "last_ts", type: "TIMESTAMP", data: rows.map((r) => r.last_ts) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });
    const sumKey = `processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=08-c60-n20-h0123456789abcdef.parquet`;
    const source: RumRollupSource = {
      async fetchJson(url) {
        if (url.includes("view=summary")) {
          return { files: [{ key: sumKey, kind: "hour", start: new Date(T_START).toISOString(), end: new Date(T_END).toISOString(), size: buf.byteLength, rows: rows.length }], next_cursor: null, complete: true };
        }
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() { return { bytes: buf, cached: false }; },
    };
    const wire = await queryRumWireFromRollup(source, { start_time: T_START, end_time: T_END });
    expect(wire!.pageview_count).toBe(10);
    expect(wire!.trends.pageviews).toEqual([10]);
  });

  it("loads edge latencies via loadRequestEdges only when ttlb rows exist and falls back to req_asn", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, req_id)
        VALUES ('v1', 1700000000000, 'LCP', 1200, '/home', 'navrid01')`);
      const loadEdges = vi.fn(
        async (_fromMs: number, _toMs: number, _rids: readonly string[]) =>
          new Map<string, { edgeMs: number | null; asn: number | null }>(),
      );
      const emptyRes = await queryRumResourceTimings({ engine, loadRequestEdges: loadEdges });
      expect(emptyRes).toEqual({ slowest_urls: [], slowest_networks: [] });
      expect(loadEdges).not.toHaveBeenCalled();

      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, service_id, ts_ms, metric_name, metric_value, page_url, resource_url, req_id, asn, sample_rate)
        VALUES
          ('v2', 'svc-1', 1700000010000, 'ttlb', 950, '/home', '/api/a', 'rid-a1', 0, 1.0),
          ('v3', 'svc-1', 1700000020000, 'ttlb', 350, '/home', '/api/b', 'rid-b1', 7922, 1.0)`);
      loadEdges.mockClear();
      loadEdges.mockImplementation(async (fromMs, toMs, rids) => {
        expect(fromMs).toBe(1700000010000 - 600_000);
        expect(toMs).toBe(1700000020000 + 600_000);
        expect([...rids].sort()).toEqual(["rid-a1", "rid-b1"]);
        return new Map([
          ["rid-a1", { edgeMs: 42.5, asn: 15169 }],
        ]);
      });

      const joined = await queryRumResourceTimings({ engine, service_id: "svc-1", loadRequestEdges: loadEdges });
      expect(loadEdges).toHaveBeenCalledTimes(1);
      expect(joined.slowest_urls.find((u) => u.url === "/api/a")).toMatchObject({
        requests: 1,
        matched_requests: 1,
        edge_avg: 42.5,
        edge_p50: 42.5,
        edge_p95: 42.5,
        edge_p99: 42.5,
      });
      expect(joined.slowest_networks.find((n) => n.asn === "AS15169")).toMatchObject({
        requests: 1,
        matched_requests: 1,
        edge_avg: 42.5,
      });
    } finally {
      await engine.reset();
    }
  });

  it("looks up the newest beacons' requests, over only the time those beacons cover", async () => {
    // A month of beacons looked up its oldest 10,000 and read the whole month of request logs to do it.
    const engine = new DuckDBAnalyticalEngine();
    const T0 = 1700000000000, MINUTE = 60_000, beacons = 10_050;
    const lookups: Array<{ fromMs: number; toMs: number; rids: readonly string[] }> = [];
    const loadRequestEdges = async (fromMs: number, toMs: number, rids: readonly string[]) => {
      lookups.push({ fromMs, toMs, rids });
      return new Map([["rid-10049", { edgeMs: 40, asn: 13335 }]]);
    };
    try {
      await engine.executeSql(`INSERT INTO client_vitals (scoped_key, ts_ms, metric_name, metric_value, resource_url, req_id)
        SELECT 'v', ${T0} + i * ${MINUTE}, 'ttlb', 100, '/app.js', 'rid-' || i FROM range(${beacons}) t(i)
        UNION ALL SELECT 'v', ${T0 + (beacons + 500) * MINUTE}, 'ttlb', 100, '/app.js', NULL`);
      const { queryRumResourceTimingsChunked } = await import("./rum-wire");
      const nothing = { slowest_urls: [], slowest_networks: [] };
      expect(await queryRumResourceTimings({ engine, loadRequestEdges, end_time: T0 - 1 })).toEqual(nothing);
      expect(await queryRumResourceTimingsChunked({ loadRequestEdges, end_time: T0 - 1 }, (onChunk) => onChunk(engine.readContext())))
        .toEqual(nothing);
      expect(lookups).toHaveLength(0);

      const whole = await queryRumResourceTimings({ engine, loadRequestEdges });
      const chunked = await queryRumResourceTimingsChunked({ loadRequestEdges }, (onChunk) => onChunk(engine.readContext()));
      for (const timings of [whole, chunked]) {
        expect(timings.capped).toBe(true);
        expect(timings.slowest_urls).toMatchObject([{ url: "/app.js", requests: beacons + 1, matched_requests: 1, edge_avg: 40 }]);
      }
      expect(lookups).toHaveLength(2);
      for (const { fromMs, toMs, rids } of lookups) {
        expect(new Set(rids).size).toBe(10_000);
        expect(rids).toContain("rid-10049");
        expect(rids).not.toContain("rid-49");
        expect([fromMs, toMs]).toEqual([T0 + 50 * MINUTE - 10 * MINUTE, T0 + 10_049 * MINUTE + 10 * MINUTE]);
      }
    } finally {
      await engine.reset();
    }
  });

  it("backfills synthetic beacon ttfb (without scaling ms < 15) and navigation req_id onto pageview/error live events", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, resource_url, req_id, session_id, ttfb)
        VALUES
          ('v1', 1700000005000, 'LCP', 1400, '/home', '', 'a1b2c3d4e5f60718293a4b5c6d7e8f9012345678', 'cid-1', 0),
          ('v2', 1700000005000, 'TTFB', 8, '/home', '', 'a1b2c3d4e5f60718293a4b5c6d7e8f9012345678', 'cid-1', 0),
          ('v3', 1700000005000, 'ttlb', 210, '/home', '/home', 'navrid01', 'cid-1', 0),
          ('v4', 1700000006000, 'LCP', 1100, '/about', '', 'rid-page-1', 'cid-2', NULL)`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, error_message, page_url, req_id, session_id, ttfb)
        VALUES ('e1', 1700000005500, 'TypeError: boom', '/home', '', 'cid-1', 0)`);

      const events = await cloudRumLiveEvents({ engine });
      const lcpHome = events.find((e) => e.type === "pageview" && e.metric_name === "LCP" && e.path === "/home");
      const errHome = events.find((e) => e.type === "error" && e.path === "/home");
      const lcpAbout = events.find((e) => e.type === "pageview" && e.metric_name === "LCP" && e.path === "/about");

      expect(lcpHome?.req_id).toBe("navrid01");
      expect(lcpHome?.raw_log?.req_id).toBe("navrid01");
      expect(lcpHome?.raw_log?.ttfb).toBe(8);
      expect(errHome?.req_id).toBe("navrid01");
      expect(errHome?.raw_log?.ttfb).toBe(8);
      expect(lcpAbout?.req_id).toBe("rid-page-1");
    } finally {
      await engine.reset();
    }
  });

  it("computes worst_pages avg_load_time (from PAGE_LOAD) and error_rate in rumWireFromSummary", async () => {
    const T_START = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_END = T_START + 3_600_000;

    const lcpHist = new Histogram();
    lcpHist.add(2200 * 1_000);
    const cidHll = new Hll();
    cidHll.add("pv-1");

    const blank = {
      bucket: null as bigint | null, key: null as string | null, count: null as bigint | null,
      good: null as bigint | null, poor: null as bigint | null, value_hist: null as Uint8Array | null,
      lcp_hist: null as Uint8Array | null, cls_hist: null as Uint8Array | null, inp_hist: null as Uint8Array | null,
      cid_hll: null as Uint8Array | null, msg_hll: null as Uint8Array | null,
      min_line: null as bigint | null, min_col: null as bigint | null,
      last_ts: null as bigint | null, truncated: null as boolean | null,
    };

    const lcpTwo = new Histogram();
    lcpTwo.add(1800 * 1_000);
    lcpTwo.add(1900 * 1_000);
    const lcpFour = new Histogram();
    for (let i = 0; i < 4; i++) lcpFour.add(2100 * 1_000);

    const rows = [
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "LCP", count: BigInt(7), good: BigInt(7), poor: BigInt(0), value_hist: lcpHist.toBytes() },
      { ...blank, kind: "vitals_total", bucket: BigInt(T_START), count: BigInt(7), cid_hll: cidHll.toBytes() },
      // /checkout: 2 views, 2 errors -> 50% error_rate; avg_load_time = (2500 + 3500) / 2 = 3000ms = 3s
      { ...blank, kind: "page", key: "/checkout", count: BigInt(2), poor: BigInt(2), min_line: BigInt(6_000_000), min_col: BigInt(2), lcp_hist: lcpTwo.toBytes(), truncated: false },
      { ...blank, kind: "page", key: "/slow", count: BigInt(4), poor: BigInt(0), min_line: BigInt(9_000_000), min_col: BigInt(2), lcp_hist: lcpFour.toBytes(), truncated: false },
      { ...blank, kind: "page", key: "/fast", count: BigInt(1), poor: BigInt(0), min_line: BigInt(1_200_000), min_col: BigInt(1), lcp_hist: lcpHist.toBytes(), truncated: false },
    ];

    const buf = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: rows.map((r) => r.kind) },
        { name: "bucket", type: "INT64", data: rows.map((r) => r.bucket) },
        { name: "key", type: "STRING", data: rows.map((r) => r.key) },
        { name: "count", type: "INT64", data: rows.map((r) => r.count) },
        { name: "good", type: "INT64", data: rows.map((r) => r.good) },
        { name: "poor", type: "INT64", data: rows.map((r) => r.poor) },
        { name: "value_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.value_hist) },
        { name: "lcp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.lcp_hist) },
        { name: "cls_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.cls_hist) },
        { name: "inp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.inp_hist) },
        { name: "cid_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.cid_hll) },
        { name: "msg_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.msg_hll) },
        { name: "min_line", type: "INT64", data: rows.map((r) => r.min_line) },
        { name: "min_col", type: "INT64", data: rows.map((r) => r.min_col) },
        { name: "last_ts", type: "INT64", data: rows.map((r) => r.last_ts) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });

    const sumKey = "processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=08-c60-n5-h0123456789abcdef.parquet";
    const source: RumRollupSource = {
      async fetchJson(url) {
        const view = new URL(url, "http://localhost").searchParams.get("view");
        if (view === "summary") {
          return {
            files: [{ key: sumKey, kind: "hour", start: new Date(T_START).toISOString(), end: new Date(T_END).toISOString(), size: buf.byteLength, rows: rows.length }],
            next_cursor: null,
            complete: true,
          };
        }
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() {
        return { bytes: buf, cached: false };
      },
    };

    const wire = await queryRumWireFromRollup(source, { start_time: T_START, end_time: T_END });
    expect(wire).not.toBeNull();
    expect(wire!.worst_pages.map((p) => p.path)).toEqual(["/checkout", "/slow", "/fast"]);
    expect(wire!.worst_pages[0]).toMatchObject({ path: "/checkout", views: 2, avg_load_time: 3, error_rate: 50 });
    expect(wire!.worst_pages[1]).toMatchObject({ path: "/slow", views: 4, avg_load_time: 4.5, error_rate: 0 });
    expect(wire!.worst_pages[2]).toMatchObject({ path: "/fast", views: 1, avg_load_time: 1.2, error_rate: 0 });
  });

  it("uses beacon HLL rows for beacon_count, pageview_count, interaction_count, error_count, and error_rate when present", async () => {
    const T_START = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_END = T_START + 3_600_000;
    const hllOf = (ids: string[]) => {
      const h = new Hll();
      for (const id of ids) h.add(id);
      return h.toBytes();
    };
    const blank = {
      bucket: null as bigint | null, key: null as string | null, count: null as bigint | null,
      good: null as bigint | null, poor: null as bigint | null, value_hist: null as Uint8Array | null,
      lcp_hist: null as Uint8Array | null, cls_hist: null as Uint8Array | null, inp_hist: null as Uint8Array | null,
      cid_hll: null as Uint8Array | null, msg_hll: null as Uint8Array | null,
      min_line: null as bigint | null, min_col: null as bigint | null,
      last_ts: null as bigint | null, truncated: null as boolean | null,
    };
    const lcpHist = new Histogram();
    lcpHist.add(1000 * 1000);
    const rows = [
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "LCP", count: BigInt(1), good: BigInt(1), poor: BigInt(0), value_hist: lcpHist.toBytes() },
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "TIME_TO_FIRST_BYTE", count: BigInt(3), good: BigInt(3), poor: BigInt(0), value_hist: lcpHist.toBytes() },
      { ...blank, kind: "metric", bucket: BigInt(T_START), key: "EVENT_CLICK", count: BigInt(5), good: BigInt(5), poor: BigInt(0), value_hist: lcpHist.toBytes() },
      { ...blank, kind: "vitals_total", bucket: BigInt(T_START), count: BigInt(9), cid_hll: hllOf(["cid-1", "cid-2"]) },
      { ...blank, kind: "errors_total", bucket: BigInt(T_START), count: BigInt(2), cid_hll: hllOf(["cid-1"]), msg_hll: hllOf(["boom"]) },
      { ...blank, kind: "beacon", bucket: BigInt(T_START), key: "all", cid_hll: hllOf(["b1", "b2", "b3", "b4"]) },
      { ...blank, kind: "beacon", bucket: BigInt(T_START), key: "vitals", cid_hll: hllOf(["b1", "b2", "b3"]) },
      { ...blank, kind: "beacon", bucket: BigInt(T_START), key: "pageview", cid_hll: hllOf(["b1", "b2", "b3"]) },
      { ...blank, kind: "beacon", bucket: BigInt(T_START), key: "interaction", cid_hll: hllOf(["b1", "b3"]) },
      { ...blank, kind: "beacon", bucket: BigInt(T_START), key: "error", cid_hll: hllOf(["b1", "b4"]) },
    ];
    const buf = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: rows.map((r) => r.kind) },
        { name: "bucket", type: "INT64", data: rows.map((r) => r.bucket) },
        { name: "key", type: "STRING", data: rows.map((r) => r.key) },
        { name: "count", type: "INT64", data: rows.map((r) => r.count) },
        { name: "good", type: "INT64", data: rows.map((r) => r.good) },
        { name: "poor", type: "INT64", data: rows.map((r) => r.poor) },
        { name: "value_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.value_hist) },
        { name: "lcp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.lcp_hist) },
        { name: "cls_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.cls_hist) },
        { name: "inp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.inp_hist) },
        { name: "cid_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.cid_hll) },
        { name: "msg_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.msg_hll) },
        { name: "min_line", type: "INT64", data: rows.map((r) => r.min_line) },
        { name: "min_col", type: "INT64", data: rows.map((r) => r.min_col) },
        { name: "last_ts", type: "INT64", data: rows.map((r) => r.last_ts) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });
    const sumKey = "processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=08-c60-n10-h0123456789abcdef.parquet";
    const source: RumRollupSource = {
      async fetchJson(url) {
        if (new URL(url, "http://localhost").searchParams.get("view") === "summary") {
          return {
            files: [{ key: sumKey, kind: "hour", start: new Date(T_START).toISOString(), end: new Date(T_END).toISOString(), size: buf.byteLength, rows: rows.length }],
            next_cursor: null,
            complete: true,
          };
        }
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile() { return { bytes: buf, cached: false }; },
    };
    const wire = await queryRumWireFromRollup(source, { start_time: T_START, end_time: T_END });
    expect(wire!.beacon_count).toBe(4);
    expect(wire!.pageview_count).toBe(3);
    expect(wire!.interaction_count).toBe(2);
    expect(wire!.error_count).toBe(2);
    expect(wire!.trends.pageviews).toEqual([3]);
    expect(wire!.trends.interactions).toEqual([2]);
    expect(wire!.trends.errors).toEqual([2]);
    expect(wire!.trends.error_rate).toEqual([40]);
  });

  it("formats Live Activity modal strings, structured raw_log, and DEFAULT_POP_GEO fallback", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, resource_url, browser_name, os_name, device_type, country, region, city, pop, tls, session_id)
        VALUES
          ('v1', 1700000040000, 'LCP', 1850, '/checkout', '', '', '-', 'null', '?', '', 'Unknown', 'BFI-SEA', 'TLSv1.3', 'cid-bfi'),
          ('v2', 1700000030000, NULL, NULL, '/landing', '', 'Safari', 'iOS', 'mobile', NULL, NULL, NULL, 'ZZZ', NULL, 'cid-land'),
          ('v3', 1700000020000, 'ttlb', 412.6, '/checkout', '/api/pay', 'Chrome', 'macOS', 'desktop', 'US', 'CO', 'Denver', 'DEN', 'TLSv1.3', 'cid-res')`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, error_message, page_url, browser_name, os_name, device_type, country, region, city, pop, session_id)
        VALUES ('e1', 1700000050000, 'TypeError%3A%20boom', '/broken', 'Firefox', 'Linux', 'desktop', 'Unknown', 'Unknown', 'Unknown', 'ATL', 'cid-err')`);

      const events = await cloudRumLiveEvents({ engine });
      expect(events).toHaveLength(4);

      const errEv = events.find((e) => e.type === "error")!;
      expect(errEv.desc).toBe("TypeError: boom");
      expect(errEv.raw_log).toMatchObject({
        meta: { browser: { name: "Firefox" }, os: { name: "Linux" }, device: { type: "desktop" }, page: { url: "/broken" } },
        measurements: [],
        exceptions: [{ type: "Error", value: "TypeError: boom" }],
        city: "Atlanta",
        region: "GA",
        country: "US",
        pop: "ATL",
      });

      const lcpEv = events.find((e) => e.path === "/checkout" && e.metric_name === "LCP")!;
      expect(lcpEv.desc).toBe("Metric LCP: 1850 (GOOD)");
      expect(lcpEv.browser).toBe("Unknown");
      expect(lcpEv.os).toBe("Unknown");
      expect(lcpEv.raw_log).toMatchObject({
        meta: { browser: { name: "Unknown" }, os: { name: "Unknown" }, device: { type: "Unknown" }, page: { url: "/checkout" } },
        measurements: [{ type: "web-vitals", values: { LCP: 1850 }, context: { rating: "good" } }],
        exceptions: [],
        city: "Seattle (Metro)",
        region: "wa",
        country: "US",
        pop: "BFI-SEA",
        tls: "TLSv1.3",
      });

      const pageEv = events.find((e) => e.path === "/landing")!;
      expect(pageEv.desc).toBe("Page loaded successfully");
      expect(pageEv.raw_log).toMatchObject({
        measurements: [],
        exceptions: [],
        city: "Unknown",
        region: "Unknown",
        country: "Unknown",
        pop: "ZZZ",
        tls: "Unknown",
      });

      const resEv = events.find((e) => e.type === "resource")!;
      expect(resEv.desc).toBe("Resource TTLB: 413ms");
      expect(resEv.raw_log).toMatchObject({
        measurements: [{ type: "resource-timing", values: { ttlb: 412.6 }, url: "/api/pay" }],
        exceptions: [],
        city: "Denver",
        region: "CO",
        country: "US",
        pop: "DEN",
      });
    } finally {
      await engine.reset();
    }
  });

  it("returns CWV vitals and RUM spans from cloudRumWaterfall using rating AS metric_rating", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, rid, trace_id, edge_sid, method, url, host, status, cache, pop, elapsed, ttfb)
        VALUES ('r1', 1700000000000, 'rid-wf-1', 'trace-wf-1', 'esid-wf-1', 'GET', '/checkout', 'shop.test', 200, 'MISS', 'IAD', 42000, 0.015)`);
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, req_id, trace_id, edge_sid, page_url, metric_name, metric_value, rating)
        VALUES ('v1', 1700000000500, 'rid-wf-1', 'trace-wf-1', 'esid-wf-1', '/checkout', 'LCP', 1420, 'good')`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, req_id, trace_id, edge_sid, page_url, error_message, filename, lineno, colno)
        VALUES ('e1', 1700000000600, 'rid-wf-1', 'trace-wf-1', 'esid-wf-1', '/checkout', 'Boom', 'app.js', 12, 4)`);

      const res = await cloudRumWaterfall({ engine, rid: "rid-wf-1" });
      expect(res.found).toBe(true);
      expect(res.waterfall).not.toBeNull();
      expect(res.waterfall?.rid).toBe("rid-wf-1");
      expect(res.waterfall?.trace_id).toBe("trace-wf-1");
      expect(res.waterfall?.edge_sid).toBe("esid-wf-1");
      expect(res.waterfall?.vitals).toMatchObject({
        lcp: { value: 1420, rating: "good" },
      });
      expect(res.waterfall?.spans).toEqual(expect.arrayContaining([
        expect.objectContaining({ name: "Edge GET (IAD) [MISS]", category: "edge" }),
        expect.objectContaining({ name: "RUM LCP", category: "rum", duration_ms: 1420 }),
      ]));
      expect(res.waterfall?.errors).toHaveLength(1);
    } finally {
      await engine.reset();
    }
  });

  it("redacts vitalRows edge_sid in cloudRumWaterfall when reqRows is empty and scrubs IPs in cloudRumAnalytics under maskIps", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, req_id, trace_id, edge_sid, page_url, resource_url, metric_name, metric_value, rating)
        VALUES
          ('v1', 1700000000500, 'rid-empty-req', 'trace-empty-req', 'esid-secret-99', '/checkout?ip=203.0.113.9', '', 'LCP', 1420, 'good'),
          ('v2', 1700000000600, 'rid-empty-req', 'trace-empty-req', 'esid-secret-99', '/checkout?ip=203.0.113.9', 'https://shop.test/users/203.0.113.9/pay', 'ttlb', 320, 'good')`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, req_id, trace_id, edge_sid, page_url, error_message, filename, lineno, colno)
        VALUES ('e1', 1700000000700, 'rid-empty-req', 'trace-empty-req', 'esid-secret-99', '/checkout?ip=203.0.113.9', 'Failed 203.0.113.9', 'https://203.0.113.9/app.js', 12, 4)`);

      const wf = await cloudRumWaterfall({ engine, rid: "rid-empty-req", maskIps: true });
      expect(wf.found).toBe(true);
      expect(wf.waterfall?.edge_sid).toBe("[redacted]");
      expect(JSON.stringify(wf)).not.toContain("esid-secret-99");

      const analytics = await cloudRumAnalytics({ engine, maskIps: true });
      expect(analytics.worst_pages[0]?.path).toBe("/checkout?ip=0.0.0.0");
      expect(analytics.slowest_urls[0]?.url).toBe("https://shop.test/users/0.0.0.0/pay");
      expect(analytics.errors[0]?.message).toBe("Failed 0.0.0.0");
      expect(analytics.errors[0]?.file).toBe("https://0.0.0.0/app.js");
      expect(JSON.stringify(analytics)).not.toContain("203.0.113.9");
    } finally {
      await engine.reset();
    }
  });

  it("cloudRumAnalyticsChunked merges full resource-timing quantile summaries across chunks without 50/50 skew", async () => {
    const chunk1 = new DuckDBAnalyticalEngine();
    const chunk2 = new DuckDBAnalyticalEngine();
    try {
      const fastRows = Array.from({ length: 100 }, (_, i) =>
        `('c1-${i}', ${1700000000000 + i * 100}, 'rid-fast-${i}', '/js/rum.js', 'ttlb', ${10 + (i % 11)}, 'good', 13335)`,
      ).join(", ");
      await chunk1.executeSql(
        `INSERT INTO client_vitals (scoped_key, ts_ms, req_id, resource_url, metric_name, metric_value, rating, asn) VALUES ${fastRows}`,
      );
      await chunk2.executeSql(
        `INSERT INTO client_vitals (scoped_key, ts_ms, req_id, resource_url, metric_name, metric_value, rating, asn) VALUES ('c2-0', 1700000020000, 'rid-slow-0', '/js/rum.js', 'ttlb', 783, 'poor', 13335)`,
      );

      const { cloudRumAnalyticsChunked, queryRumResourceTimingsChunked } = await import("./rum-wire");
      const timings = await queryRumResourceTimingsChunked(
        { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z" },
        async (onChunk) => {
          await onChunk(chunk1.readContext());
          await onChunk(chunk2.readContext());
        },
      );
      const rumTiming = timings.slowest_urls.find((u) => u.url === "/js/rum.js");
      expect(rumTiming).toBeDefined();
      expect(rumTiming!.requests).toBe(101);
      expect(rumTiming!.p50).toBeLessThan(30);
      expect(rumTiming!.p95).toBeLessThan(35);

      const res = await cloudRumAnalyticsChunked(
        { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z" },
        async (onChunk) => {
          await onChunk(chunk1.readContext());
          await onChunk(chunk2.readContext());
        },
      );
      const rumJs = res.slowest_urls.find((u) => u.url === "/js/rum.js");
      expect(rumJs).toBeDefined();
      expect(rumJs!.requests).toBe(101);
      expect(rumJs!.p50).toBeLessThan(30);
      expect(rumJs!.p95).toBeLessThan(35);
    } finally {
      await chunk1.reset();
      await chunk2.reset();
    }
  });

  it("ignores synthetic sub-5ms /rum-beacon edge ttfb and resolves page TTFB per req_id before session_id", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, req_id, session_id, ttfb)
        VALUES
          ('v-orphan', 1700000040000, 'CLS', 0.01, '/ping-test', 'orphan01', 'cid-orphan', 0.001),
          ('v-a-lcp', 1700000030000, 'LCP', 210, '/products', 'WhaHaifX', 'cid-shared', 0.006),
          ('v-a-cls', 1700000025000, 'CLS', 0.02, '/products', 'WhaHaifX', 'cid-shared', 0.001),
          ('v-a-ttfb', 1700000020000, 'ttfb', 120.4, '/products', 'WhaHaifX', 'cid-shared', 0.001),
          ('v-b-cls', 1700000010000, 'CLS', 0.01, '/checkout', 'mbpyszei', 'cid-shared', NULL),
          ('v-b-ttfb', 1700000009000, 'TTFB', 135.2, '/checkout', 'mbpyszei', 'cid-shared', 0)`);
      await engine.executeSql(`INSERT INTO client_errors
        (scoped_key, ts_ms, error_message, page_url, req_id, session_id, ttfb)
        VALUES ('e-a', 1700000035000, 'TypeError: oops', '/products', 'WhaHaifX', 'cid-shared', 0.001)`);

      const events = await cloudRumLiveEvents({ engine });
      const whaEvents = events.filter((e) => e.req_id === "WhaHaifX");
      const mbpEvents = events.filter((e) => e.req_id === "mbpyszei");
      const orphanEv = events.find((e) => e.req_id === "orphan01");

      expect(whaEvents).toHaveLength(4);
      expect(whaEvents.every((e) => e.raw_log?.ttfb === 120)).toBe(true);
      expect(mbpEvents).toHaveLength(2);
      expect(mbpEvents.every((e) => e.raw_log?.ttfb === 135)).toBe(true);
      expect(orphanEv?.raw_log?.ttfb).toBeNull();

      // Active metric filter + limit still backfills out-of-window TIME_TO_FIRST_BYTE vital via enrichRows.
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, req_id, session_id, ttfb)
        VALUES
          ('v-flt-ttfb', 1700000039000, 'time_to_first_byte', 88.6, '/filtered', 'rid-flt-1', 'cid-flt-1', 0.001),
          ('v-flt-lcp', 1700000045000, 'LCP', 1500, '/filtered', 'rid-flt-1', 'cid-flt-1', 0.001)`);
      const filteredLive = await cloudRumLiveEvents({
        engine,
        limit: 1,
        filters: { metric_name: { mode: "include", values: ["LCP"] } },
      });
      expect(filteredLive).toHaveLength(1);
      expect(filteredLive[0]?.raw_log?.ttfb).toBe(89);

      // Multi-second flushes sharing req_id (without request_event_id) group as 1 beacon.
      await engine.executeSql(`INSERT INTO client_vitals
        (scoped_key, ts_ms, metric_name, metric_value, page_url, req_id, request_event_id, client_id)
        VALUES
          ('b1-a', 1700000100000, 'FCP', 400, '/grouped', 'req-multi-1', NULL, 'cid-g1'),
          ('b1-b', 1700000104000, 'LCP', 1100, '/grouped', 'req-multi-1', NULL, 'cid-g1')`);
      const groupedWire = await cloudRumAnalytics({
        engine,
        start_time: 1700000090000,
        end_time: 1700000110000,
      });
      expect(groupedWire.beacon_count).toBe(1);
      expect(groupedWire.pageview_count).toBe(1);
    } finally {
      await engine.reset();
    }
  });

  it("routes cloudRumUsage through rum_summary beacon HLLs and falls back to SQL when beacon rows are absent", async () => {
    const T_H8 = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_H9 = T_H8 + 3_600_000;
    const buildSummary = (includeBeacon: boolean, sampled = false) => {
      const hll0 = new Hll();
      hll0.add("req-a");
      hll0.add("req-b");
      const hll1 = new Hll();
      hll1.add("req-b");
      hll1.add("req-c");
      const rows: Array<{
        kind: string; bucket: bigint | null; key: string | null; count: bigint | null;
        good: bigint | null; poor: bigint | null;
        value_hist: Uint8Array | null; lcp_hist: Uint8Array | null; cls_hist: Uint8Array | null; inp_hist: Uint8Array | null;
        cid_hll: Uint8Array | null; msg_hll: Uint8Array | null;
        min_line: bigint | null; min_col: bigint | null; last_ts: bigint | null; truncated: boolean | null;
      }> = [
        {
          kind: "vitals_total", bucket: BigInt(T_H8), key: "", count: BigInt(2),
          good: null, poor: null, value_hist: null, lcp_hist: null, cls_hist: null, inp_hist: null,
          cid_hll: null, msg_hll: null, min_line: null, min_col: null, last_ts: null, truncated: false,
        },
      ];
      if (includeBeacon) {
        rows.push(
          {
            kind: "beacon", bucket: BigInt(T_H8), key: "all", count: null,
            good: null, poor: null, value_hist: null, lcp_hist: null, cls_hist: null, inp_hist: null,
            cid_hll: hll0.toBytes(), msg_hll: null, min_line: null, min_col: null, last_ts: null, truncated: false,
          },
          {
            kind: "beacon", bucket: BigInt(T_H8 + 300_000), key: "all", count: null,
            good: null, poor: null, value_hist: null, lcp_hist: null, cls_hist: null, inp_hist: null,
            cid_hll: hll1.toBytes(), msg_hll: null, min_line: null, min_col: null, last_ts: null, truncated: false,
          },
        );
      }
      if (sampled) {
        rows.push({
          kind: "sampled", bucket: null, key: "", count: null,
          good: null, poor: null, value_hist: null, lcp_hist: null, cls_hist: null, inp_hist: null,
          cid_hll: null, msg_hll: null, min_line: null, min_col: null, last_ts: null, truncated: false,
        });
      }
      return parquetWriteBuffer({
        columnData: [
          { name: "kind", type: "STRING", data: rows.map((r) => r.kind) },
          { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => (r.bucket == null ? null : new Date(Number(r.bucket)))) },
          { name: "key", type: "STRING", data: rows.map((r) => r.key) },
          { name: "count", type: "INT64", data: rows.map((r) => r.count) },
          { name: "good", type: "INT64", data: rows.map((r) => r.good) },
          { name: "poor", type: "INT64", data: rows.map((r) => r.poor) },
          { name: "value_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.value_hist) },
          { name: "lcp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.lcp_hist) },
          { name: "cls_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.cls_hist) },
          { name: "inp_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.inp_hist) },
          { name: "cid_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.cid_hll) },
          { name: "msg_hll", type: "BYTE_ARRAY", data: rows.map((r) => r.msg_hll) },
          { name: "min_line", type: "INT64", data: rows.map((r) => r.min_line) },
          { name: "min_col", type: "INT64", data: rows.map((r) => r.min_col) },
          { name: "last_ts", type: "INT64", data: rows.map((r) => r.last_ts) },
          { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated) },
        ],
        kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
      });
    };

    const key = "processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=08-c1-n2-h0123456789abcdef.parquet";
    const makeSrc = (buf: ArrayBuffer): RumRollupSource => ({
      async fetchJson() {
        return {
          files: [{ key, kind: "hour", start: new Date(T_H8).toISOString(), end: new Date(T_H9).toISOString(), size: buf.byteLength, rows: 2 }],
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile() {
        return { bytes: buf, cached: false };
      },
    });
    const explodingEngine = {
      executeSql: vi.fn(() => {
        throw new Error("SQL must not run when beacon HLLs cover range");
      }),
    } as unknown as DuckDBAnalyticalEngine;

    const fromSummary = await cloudRumUsage(
      {
        start_time: new Date(T_H8).toISOString(),
        end_time: new Date(T_H9).toISOString(),
        engine: explodingEngine,
        rollupSource: makeSrc(buildSummary(true, true)),
      },
      0.005,
    );
    expect(explodingEngine.executeSql).not.toHaveBeenCalled();
    expect(fromSummary.total_beacons).toBe(3);
    expect(fromSummary.data).toEqual([
      { date: "2027-01-15", beacon_count: 3, estimated_class_a_ops: 3, estimated_cost_usd: 0.000015 },
    ]);

    const fallbackEngine = {
      executeSql: vi.fn(async () => [{ date: "2027-01-15", beacons: 7 }]),
    } as unknown as DuckDBAnalyticalEngine;
    const fromFallback = await cloudRumUsage(
      {
        start_time: new Date(T_H8).toISOString(),
        end_time: new Date(T_H9).toISOString(),
        engine: fallbackEngine,
        rollupSource: makeSrc(buildSummary(false)),
      },
      0.005,
    );
    expect(fallbackEngine.executeSql).toHaveBeenCalledTimes(1);
    expect(fromFallback.total_beacons).toBe(7);
  });

  it("supports v2 weighted summaries with min_sample_rate, load_sum_ms/load_count_w, and v1 fallback", async () => {
    const T_H8 = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_H9 = T_H8 + 3_600_000;
    const hllBytes = (id: string) => {
      const h = new Hll();
      h.add(id);
      return h.toBytes();
    };
    const v2Buf = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: ["metric", "vitals_total", "beacon", "page"] },
        { name: "bucket", type: "INT64", data: [BigInt(T_H8), BigInt(T_H8), BigInt(T_H8), null] },
        { name: "key", type: "STRING", data: ["LCP", null, "all", "/a"] },
        { name: "count", type: "DOUBLE", data: [4, 4, null, 4] },
        { name: "good", type: "DOUBLE", data: [4, null, null, null] },
        { name: "poor", type: "DOUBLE", data: [0, null, null, 2] },
        { name: "value_hist", type: "BYTE_ARRAY", data: [null, null, null, null] },
        { name: "lcp_hist", type: "BYTE_ARRAY", data: [null, null, null, null] },
        { name: "cls_hist", type: "BYTE_ARRAY", data: [null, null, null, null] },
        { name: "inp_hist", type: "BYTE_ARRAY", data: [null, null, null, null] },
        { name: "cid_hll", type: "BYTE_ARRAY", data: [null, hllBytes("c1"), hllBytes("r1"), null] },
        { name: "msg_hll", type: "BYTE_ARRAY", data: [null, null, null, null] },
        { name: "min_line", type: "INT64", data: [null, null, null, null] },
        { name: "min_col", type: "INT64", data: [null, null, null, null] },
        { name: "load_sum_ms", type: "DOUBLE", data: [null, null, null, 6000] },
        { name: "load_count_w", type: "DOUBLE", data: [null, null, null, 2] },
        { name: "last_ts", type: "INT64", data: [null, null, null, null] },
        { name: "truncated", type: "BOOLEAN", data: [null, null, null, false] },
      ],
      kvMetadata: [
        { key: "flp_rum_summary", value: "2" },
        { key: "flp_rum_summary_weighted", value: "1" },
        { key: "flp_rum_summary_min_sample_rate", value: "0.25" },
      ],
    });
    const v1Buf = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: ["page"] },
        { name: "bucket", type: "INT64", data: [null] },
        { name: "key", type: "STRING", data: ["/a"] },
        { name: "count", type: "INT64", data: [BigInt(1)] },
        { name: "good", type: "INT64", data: [null] },
        { name: "poor", type: "INT64", data: [BigInt(0)] },
        { name: "min_line", type: "INT64", data: [BigInt(1_000_000)] },
        { name: "min_col", type: "INT64", data: [BigInt(2)] },
        { name: "truncated", type: "BOOLEAN", data: [false] },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });
    const v2Key = "processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=08-c1-n4-h0123456789abcdef.parquet";
    const v1Key = "processed/summary_bundle/rum/year=2027/month=01/day=15/hour_bundle=09-c1-n1-h0123456789abcdef.parquet";
    const source: RumRollupSource = {
      async fetchJson() {
        return {
          files: [
            { key: v2Key, kind: "hour", start: new Date(T_H8).toISOString(), end: new Date(T_H9).toISOString(), size: v2Buf.byteLength, rows: 4 },
            { key: v1Key, kind: "hour", start: new Date(T_H9).toISOString(), end: new Date(T_H9 + 3_600_000).toISOString(), size: v1Buf.byteLength, rows: 1 },
          ],
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile(key) {
        return { bytes: key === v2Key ? v2Buf : v1Buf, cached: false };
      },
    };
    const wire = await queryRumWireFromRollup(source, { start_time: T_H8, end_time: T_H9 + 3_600_000 });
    expect(wire).not.toBeNull();
    expect(wire).toMatchObject({
      _approx: true,
      sampling: { weighted: true, min_sample_rate: 0.25 },
      beacon_count: 1,
      worst_pages: [{ path: "/a", views: 5, avg_load_time: 1.75 }],
    });
    expect((wire as { estimation_reasons?: string[] }).estimation_reasons).toContain(
      "inverse-probability estimates from sampled RUM sessions",
    );
  });

  it("selects sub_bundle files and deduplicates covered window summaries even without kind", () => {
    const T_H8 = Date.UTC(2027, 0, 15, 8, 0, 0);
    const T_H9 = Date.UTC(2027, 0, 15, 9, 0, 0);
    const T_Q0 = T_H8;
    const T_Q1 = T_H8 + 15 * 60_000;
    const T_Q2 = T_H8 + 30 * 60_000;
    const subKey = "processed/summary_bundle/rum/year=2027/month=01/day=15/sub_bundle=08-00-c3-n9-h0123456789abcdef.parquet";
    const coveredWinKey = `processed/rum/summary/year=2027/month=01/day=15/hour=08/summary=${T_Q0 / 1000}-${(T_Q0 + 300_000) / 1000}-p0s0-n3.parquet`;
    const uncoveredWinKey = `processed/rum/summary/year=2027/month=01/day=15/hour=08/summary=${T_Q1 / 1000}-${T_Q2 / 1000}-p0s0-n4.parquet`;
    const selected = selectRumSummaryFiles(
      [
        { key: subKey, start: "", end: "", size: 100, rows: 9 },
        { key: coveredWinKey, start: new Date(T_Q0).toISOString(), end: new Date(T_Q0 + 300_000).toISOString(), size: 40, rows: 3 },
        { key: uncoveredWinKey, start: new Date(T_Q1).toISOString(), end: new Date(T_Q2).toISOString(), size: 50, rows: 4 },
      ],
      T_H8,
      T_H9,
    );
    expect(selected?.map((entry) => entry.file.key)).toEqual([subKey, uncoveredWinKey]);
  });
});
