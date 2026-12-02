// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { handleCloudAnalyticalRequest } from "./adapter";
import { resetBotSourceCacheForTests } from "./bots/classify";
import { runInWorker } from "./dashboard/client";
import { ensureCloudRange } from "./range-loader";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { runDashboard, type DashboardResult } from "./dashboard/engine";
import { fixturePage, loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { fixtureSource, manifestEntry } from "./dashboard/test-fixtures";
import { resetCloudMetadataCache } from "./metadata-cache";

vi.mock("./dashboard/client", async (importOriginal) => ({
  ...await importOriginal<typeof import("./dashboard/client")>(),
  runInWorker: vi.fn(),
}));
vi.mock("./range-loader", async (importOriginal) => ({
  ...await importOriginal<typeof import("./range-loader")>(),
  ensureCloudRange: vi.fn(async () => getDuckDBEngine().readContext()),
}));

const from = "2026-01-01T00:00:00Z";
const to = "2026-01-01T01:00:00Z";
const result: DashboardResult = {
  from,
  to,
  totalRequests: 3,
  hasBytes: true,
  buckets: [{
    t: Date.parse(from),
    requests: 3,
    bytes: 1500,
    s4xx: 1,
    s5xx: 1,
    hits: 1,
    cacheRows: 3,
  }],
  cards: {
    country: {
      total: 3,
      distinct: 2,
      top: [{ value: "US", count: 2 }],
      all: [{ value: "US", count: 2 }, { value: "CA", count: 1 }],
    },
    host: {
      total: 3,
      distinct: 1,
      top: [{ value: "cdn.example.test", count: 3 }],
    },
    ip: { total: 3, distinct: 2, top: [{ value: "192.0.2.1", count: 2 }] },
  },
  stats: { listed: 1, fetched: 1, cached: 0, cdnHits: 0, rows: 3, bytes: 128, elapsedMs: 1 },
};

beforeEach(() => {
  resetCloudMetadataCache();
  resetBotSourceCacheForTests();
  vi.mocked(runInWorker).mockResolvedValue(result);
  vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
    (input instanceof Request ? input.url : String(input)).endsWith("/api/bot-sources/classifier")
      ? Response.json({ enabled_ua_source_ids: ["well-known-bots"], generation: null })
      : new Response(null, { status: 204 })));
});
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals(); });

describe("Cloud dashboard response contract", () => {
  it("does not register built-in cards twice when the page requests its visible fields", async () => {
    await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
      method: "POST",
      body: JSON.stringify({ start_time: from, end_time: to, fields: ["country", "host", "ip", "plan", "plan"] }),
    }));
    expect(vi.mocked(runInWorker).mock.lastCall?.[0]).toMatchObject({
      customFields: [{ id: "plan", type: "string" }],
    });
  });

  it.each([
    ["requests", 6],
    ["5xx", 2],
    ["4xx", 2],
    ["hit_rate", 33.33],
  ])("aggregates %s at the selected interval", async (metric, value) => {
    vi.mocked(runInWorker).mockResolvedValueOnce({
      ...result,
      totalRequests: 6,
      buckets: [result.buckets[0], { ...result.buckets[0], t: Date.parse(from) + 60_000 }],
      stats: { ...result.stats, rows: 6 },
    });
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
      method: "POST",
      body: JSON.stringify({ start_time: from, end_time: to, chart_metric: metric, chart_interval: "5 minutes" }),
    }));
    expect(await response!.json()).toMatchObject({
      metric,
      interval: "5 minutes",
      time_series: [{ time: new Date(from).toISOString(), value }],
    });
  });

  it.each([
    ["requests", [1, 2]],
    ["4xx", [0, 1]],
    ["5xx", [0, 1]],
    ["hit_rate", [100, 50]],
    ["bandwidth", [100, 500]],
  ])("measures one-second %s buckets from raw events", async (metric, values) => {
    const engine = getDuckDBEngine();
    await engine.reset();
    const times = [15_000, 20_000, 20_500].map((offset) => new Date(Date.parse(from) + offset));
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: times },
      { name: "status", type: "INT32", data: [200, 404, 503] },
      { name: "cache", type: "STRING", data: ["HIT", "MISS", "HIT"] },
      { name: "resp_bytes", type: "INT32", data: [100, 200, 300] },
    ] });
    const lease = engine.lease([]);
    try {
      await lease.ingestFile("subminute.parquet", "subminute.parquet", bytes);
    } finally {
      lease.release();
    }

    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
      method: "POST",
      body: JSON.stringify({ start_time: from, end_time: to, chart_metric: metric, chart_interval: "1 second" }),
    }));

    expect(await response!.json()).toMatchObject({
      interval: "1 second",
      time_series: [15_000, 20_000].map((offset, index) => ({
        time: new Date(Date.parse(from) + offset).toISOString(),
        value: values[index],
      })),
    });
  });

  it.each([
    ["p50_latency", 4, {}],
    ["p95_latency", 9.4, {}],
    ["p99_latency", 9.88, {}],
    ["ttfb", 9.4, {}],
    ["ttfb_ms", 4, {}],
    ["req_size", 55, {}],
    ["throughput", 5, {}],
    ["p50_latency", 10, { filters: { country: { mode: "include", values: ["CA"] } } }],
    ["p50_latency", 10, { custom_filters: { custom_weight: { mode: "include", values: ["2.0"] } } }],
  ])("measures %s from native Parquet within the requested scope", async (metric, value, scope) => {
    const engine = getDuckDBEngine();
    await engine.reset();
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(from), new Date(Date.parse(from) + 60_000), new Date(Date.parse(from) + 120_000), new Date(Date.parse(to) + 1)] },
      { name: "elapsed", type: "DOUBLE", data: [1000, 4000, 10000, 900_000] },
      { name: "ttfb", type: "DOUBLE", data: [0.001, 0.004, 0.01, 0.9] },
      { name: "req_bytes", type: "INT32", data: [10, 40, 300, 9000] },
      { name: "req_header_bytes", type: "INT32", data: [5, 15, 0, 9000] },
      { name: "resp_bytes", type: "INT32", data: [900, 1500, 600, 90000] },
      { name: "cache", type: "STRING", data: ["HIT", "MISS", "HIT", "HIT"] },
      { name: "country", type: "STRING", data: ["US", "US", "CA", "CA"] },
      { name: "custom_weight", type: "DOUBLE", data: [1, 1, 2, 2] },
    ] });
    const lease = engine.lease([{ id: "custom_weight", type: "number" }]);
    try {
      await lease.ingestFile("native-request.parquet", "native-request.parquet", bytes);
    } finally {
      lease.release();
    }
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/log-fields/catalog"
        ? Response.json({ fields: [{ id: "custom_weight", sql_type: "DOUBLE", is_custom: true }], groups: [] })
        : new Response(null, { status: 204 })));
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
      method: "POST",
      body: JSON.stringify({ start_time: from, end_time: to, chart_metric: metric, chart_interval: "5 minutes", ...scope }),
    }));
    const body = await response!.json();
    expect(body.time_series).toHaveLength(1);
    expect(body.time_series[0]).toMatchObject({ time: new Date(from).toISOString() });
    expect(body.time_series[0].value).toBeCloseTo(value);
  });

  it("looks up a scan's field catalog while its range is still resolving", async () => {
    const requested: string[] = [];
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      requested.push(String(input));
      return new Promise<Response>((_, reject) =>
        init?.signal?.addEventListener("abort", () => reject(init.signal!.reason)));
    }));
    const controller = new AbortController();
    const pending = handleCloudAnalyticalRequest(new Request("http://localhost/api/sessions", {
      method: "POST", signal: controller.signal,
      headers: { "x-service-id": "svc" }, body: JSON.stringify({}),
    }));
    await vi.waitFor(() => expect(requested).toEqual(
      expect.arrayContaining(["/api/log-extents", "/api/log-fields/catalog"])));
    controller.abort();
    await expect(pending).rejects.toThrow();
  });

  it.each(["/api/dashboard/aggregates", "/api/aggregates", "/api/dashboard/bundle"])(
    "delivers retained dimensions and every country to the consumer of %s",
    async (path) => {
      const response = await handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, {
        method: "POST",
        body: JSON.stringify({ start_time: from, end_time: to, chart_metric: "requests", chart_interval: "1 minute" }),
      }));
      const body = await response!.json();
      const aggregates = path.endsWith("/bundle") ? body.aggregates : body;
      expect(aggregates).toMatchObject({
        data: {
          country: {
            top: [{ value: "US", count: 2 }],
            total: 3,
            top_n_limit: 10,
            top_n_cutoff_count: 2,
            top_n_tie_count: 1,
            top_n_order: "count_desc_value_asc",
          },
          host: {
            top: [{ value: "cdn.example.test", count: 3 }],
            total: 3,
            top_n_limit: 10,
            top_n_cutoff_count: 3,
            top_n_tie_count: 1,
            top_n_order: "count_desc_value_asc",
          },
        },
        map_data: [{ country: "US", count: 2 }, { country: "CA", count: 1 }],
        total_rows: 3,
        total_rows_total: 3,
        metric: "requests",
        interval: "1 minute",
      });
    },
  );
  it("classifies known bots from a summary's user agents into the bundle's top_bots", async () => {
    const { buffers, files } = loadSummaryFixtures("network-summaries");
    const [day] = files("day");
    const uas: [string, number][] = [
      ...Array.from({ length: 15 }, (_, i): [string, number] => [`Browser/${i}`, 100]),
      ["Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", 7],
      ["Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)", 5],
      ["curl/8.4.0", 3],
      ["Mozilla/5.0 (compatible; adidxbot/2.0; +http://www.bing.com/bingbot.htm)", 2],
    ];
    const total = uas.reduce((sum, [, n]) => sum + n, 0);
    const rows: [string, string | null, string | null, number][] = [
      ["time_series", null, null, total],
      ["field_totals", "ua", null, total],
      ...uas.map(([ua, n]): [string, string, string, number] => ["all_fields", "ua", ua, n]),
    ];
    const summary = parquetWriteBuffer({
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r[0]) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map(() => new Date("2027-01-15T08:00:00Z")) },
        { name: "field", type: "STRING", data: rows.map((r) => r[1]) },
        { name: "value", type: "STRING", data: rows.map((r) => r[2]) },
        { name: "count", type: "INT64", data: rows.map((r) => (r[0] === "time_series" ? null : BigInt(r[3]))) },
        { name: "requests", type: "INT64", data: rows.map((r) => (r[0] === "time_series" ? BigInt(r[3]) : null)) },
      ],
      kvMetadata: [{ key: "flp_summary", value: "3" }],
    });
    const source = fixtureSource([fixturePage(files("raw"))], { ...buffers, [day.key]: summary },
      { json: [], files: [] }, [fixturePage([day])]);
    vi.mocked(runInWorker).mockImplementation(async (options: unknown) =>
      runDashboard(source, options as Parameters<typeof runDashboard>[1]));
    const bundle = async (sections?: string[]) => {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/bundle", {
        method: "POST",
        body: JSON.stringify({ start_time: day.start, end_time: day.end, chart_interval: "1 hour", sections }),
      }));
      return response!.json();
    };

    const body = await bundle(["core", "topten", "bots"]);
    expect(source.log.files).toEqual([day.key]);
    expect(body.aggregates.data.ua.top).toHaveLength(10);
    expect(body.top_bots).toEqual({
      bots: [
        { id: "bing-crawler", name: "Bing Crawler", category: "microsoft", request_count: 7 },
        { id: "google-crawler", name: "Google Crawler", category: "google", request_count: 7 },
        { id: "curl", name: "Curl", category: "tool", request_count: 3 },
        { id: "bing-ads", name: "Bing Ads", category: "microsoft", request_count: 2 },
      ],
      ngwaf_bots: [],
    });
    expect((await bundle()).top_bots.bots).toHaveLength(4);
    expect(await bundle(["core", "topten"])).not.toHaveProperty("top_bots");
  });

  it("applies a filter on a catalog custom field that is not a card, cold and after an unfiltered load", async () => {
    const start = "2026-10-29T10:00:00Z";
    const end = "2026-10-29T10:05:00Z";
    const key = "pq/lt-run.parquet";
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [0, 10, 20].map((s) => new Date(Date.parse(start) + s * 1000)) },
      { name: "status", type: "INT32", data: [200, 200, 503] },
      { name: "cache", type: "STRING", data: ["HIT", "MISS", "HIT"] },
      { name: "country", type: "STRING", data: ["US", "US", "DE"] },
      { name: "lt_run_id", type: "STRING", data: ["run-1", "run-1", null] },
    ] });
    const pages = [{
      files: [{ ...manifestEntry(key, start, "2026-10-29T10:01:00Z", 3), size: bytes.byteLength }],
      next_cursor: null, complete: true,
    }];
    let source = fixtureSource(pages, { [key]: bytes });
    vi.mocked(runInWorker).mockImplementation(async (options: unknown) =>
      runDashboard(source, options as Parameters<typeof runDashboard>[1]));
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/services"
        ? Response.json({ services: [{ service_id: "svc", log_fields: {
          custom_fields: [{ name: "lt_run_id", sql_type: "VARCHAR" }],
        } }] })
        : String(input) === "/api/log-fields/catalog"
          ? Response.json({ fields: [], groups: [] })
          : new Response(null, { status: 204 })));
    const bundle = async (filters?: Record<string, { mode: string; values: string[] }>) => {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/bundle", {
        method: "POST",
        headers: { "x-service-id": "svc" },
        body: JSON.stringify({ start_time: start, end_time: end, chart_interval: "1 minute", filters }),
      }));
      return { status: response!.status, body: await response!.json() };
    };
    const runFilter = (value: string) => ({ lt_run_id: { mode: "include", values: [value] } });

    for (const [value, count] of [["nope-xyz", 0], ["run-1", 2]] as const) {
      source = fixtureSource(pages, { [key]: bytes });
      const cold = await bundle(runFilter(value));
      expect(cold.body.summary.total_requests).toBe(count);
      expect(cold.body.fields.lt_run_id).toBeUndefined();
    }

    source = fixtureSource(pages, { [key]: bytes });
    expect((await bundle()).body.summary.total_requests).toBe(3);
    expect((await bundle(runFilter("nope-xyz"))).body.summary.total_requests).toBe(0);
    const warm = await bundle(runFilter("run-1"));
    expect(warm.body.summary.total_requests).toBe(2);
    expect(warm.body.fields.country.rows).toEqual([{ value: "US", count: 2, pct: 100 }]);

    const unknown = await bundle({ not_in_catalog: { mode: "include", values: ["x"] } });
    expect(unknown).toEqual({
      status: 400,
      body: {
        detail: {
          error: "unknown_filter_field",
          message: "Unknown field in Cloud dashboard filter",
          messages: ["Unknown field in Cloud dashboard filter"],
        },
      },
    });
  });

  it("answers filtered /api/timeseries from filtered_rollups without a raw scan (P2-3)", async () => {
    const { files } = loadSummaryFixtures("network-summaries");
    const hour = files("hour", (e) => e.sources === 4)[0];
    const t0 = Date.parse(hour.start);
    const t = new Date(t0);
    const summaryBuf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", data: ["overview", "dim_totals", "filtered_rollups"], type: "STRING" },
        { name: "bucket", data: [t, t, t], type: "TIMESTAMP" },
        { name: "field", data: ["", "status", "status"], type: "STRING" },
        { name: "value", data: ["", "filtered_rollups", "200"], type: "STRING" },
        { name: "requests", data: [BigInt(100), BigInt(100), BigInt(80)], type: "INT64" },
        { name: "resp_bytes_sum", data: [BigInt(10000), null, BigInt(8000)], type: "INT64" },
        { name: "truncated", data: [null, false, null], type: "BOOLEAN" },
      ],
    });
    const rawFiles = files("raw");
    const summaryFiles = [{ ...hour, size: summaryBuf.byteLength }];
    vi.mocked(runInWorker).mockResolvedValue({
      ...result,
      from: hour.start,
      to: hour.end,
      totalRequests: 100,
    });
    vi.mocked(ensureCloudRange).mockClear();
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const u = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, "http://localhost");
      if (u.pathname === "/api/files") {
        const isSummary = u.searchParams.get("view") === "summary" || u.searchParams.get("view") === "catalog";
        return Response.json({
          files: u.searchParams.get("view") === "summary" ? summaryFiles : rawFiles,
          ...(isSummary ? { summary_files: summaryFiles } : {}),
          next_cursor: null,
          complete: true,
        });
      }
      if (u.pathname === "/api/file" || u.pathname.startsWith("/fos/")) {
        const rangeHeader = (init?.headers instanceof Headers
          ? init.headers.get("range")
          : (init?.headers as Record<string, string> | undefined)?.Range ?? (init?.headers as Record<string, string> | undefined)?.range)
          ?? (input instanceof Request ? input.headers.get("range") : null);
        if (rangeHeader) {
          const m = rangeHeader.match(/bytes=(\d+)-(\d*)/);
          if (m) {
            const start = Number(m[1]);
            const end = m[2] ? Math.min(summaryBuf.byteLength - 1, Number(m[2])) : summaryBuf.byteLength - 1;
            const slice = summaryBuf.slice(start, end + 1);
            return new Response(slice, {
              status: 206,
              headers: { "Content-Range": `bytes ${start}-${end}/${summaryBuf.byteLength}` },
            });
          }
        }
        return new Response(summaryBuf.slice(0), { status: 200 });
      }
      if (u.pathname === "/api/services") {
        return Response.json({ services: [{ service_id: "svc-1" }] });
      }
      return Response.json({ groups: [], fields: [] });
    }));
    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/timeseries", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({
        start_time: hour.start,
        end_time: hour.end,
        chart_interval: "5 minutes",
        chart_metric: "requests",
        filters: { status: { mode: "include", values: ["200"] } },
      }),
    }));
    expect(res?.status).toBe(200);
    const body = await res!.json();
    expect(body.time_series).toEqual([
      { time: new Date(t0).toISOString(), value: 80, category: null },
    ]);
    expect(ensureCloudRange).not.toHaveBeenCalled();

    // chartQuery on /dashboard sends POST /api/dashboard/aggregates with fields: [],
    // include_time_series: true, include_map_data: false -> must hit filtered_rollups without runInWorker or ensureCloudRange.
    vi.mocked(runInWorker).mockClear();
    const chartRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({
        start_time: hour.start,
        end_time: hour.end,
        chart_interval: "5 minutes",
        chart_metric: "requests",
        fields: [],
        include_time_series: true,
        include_map_data: false,
        filters: { status: { mode: "include", values: ["200"] } },
      }),
    }));
    expect(chartRes?.status).toBe(200);
    const chartBody = await chartRes!.json();
    expect(chartBody.time_series).toEqual([
      { time: new Date(t0).toISOString(), value: 80, category: null },
    ]);
    expect(chartBody.total_rows).toBe(80);
    expect(ensureCloudRange).not.toHaveBeenCalled();
    expect(runInWorker).not.toHaveBeenCalled();

    const errMetricRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        start_time: hour.start,
        end_time: hour.end,
        chart_interval: "5 minutes",
        chart_metric: "error_rate",
      }),
    }));
    expect(errMetricRes?.status).toBe(400);
  });
});
