// @vitest-environment node
import { readFileSync } from "node:fs";
import path from "node:path";
import { parquetWriteBuffer } from "hyparquet-writer";
import { afterEach, describe, expect, it, vi } from "vitest";
import { handleCloudAnalyticalRequest, resetCloudMetadataCache } from "./adapter";
import { notifyDashboardCatalogChange } from "./dashboard/client";
import { getDuckDBEngine } from "./dashboard/duckdb";
import {
  clearManifestCache,
  fetchManifest,
  fetchManifestWithSummaries,
  observeManifestCommit,
} from "./dashboard/manifest";
import { cloudFileSource, resetRangeLoaderCache, scopedFetchJson } from "./range-loader";

describe("RUM concurrent analytics + live-events manifest deduplication", () => {
  afterEach(() => {
    clearManifestCache();
    resetRangeLoaderCache();
    resetCloudMetadataCache();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("issues only one GET /api/files?dataset=rum&...&view=raw when analytics and live-events load concurrently", async () => {
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "prewarm").mockResolvedValue();
    vi.spyOn(engine, "executeSql").mockResolvedValue([]);

    let releaseRawListing!: (res: Response) => void;
    const rawListingRequests: string[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === "string"
          ? input
          : input instanceof URL
            ? input.href
            : input.url,
        "http://localhost",
      );
      if (url.pathname === "/api/log-extents") {
        return Response.json({
          earliest_log_at: "2027-01-14T00:00:00.000Z",
          latest_log_at: "2027-01-15T10:00:00.000Z",
        });
      }
      if (url.pathname === "/api/files" && url.searchParams.get("dataset") === "rum") {
        const view = url.searchParams.get("view");
        if (view === "raw") {
          rawListingRequests.push(`${url.pathname}${url.search}`);
          return new Promise<Response>((resolve) => {
            releaseRawListing = resolve;
          });
        }
        return Response.json({ files: [], next_cursor: null, complete: true });
      }
      throw new Error(`Unexpected fetch: ${url.pathname}${url.search}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    const analyticsPromise = handleCloudAnalyticalRequest(
      new Request(
        "http://localhost/api/services/svc-1/rum/analytics?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
      ),
    );
    const liveEventsPromise = handleCloudAnalyticalRequest(
      new Request(
        "http://localhost/api/services/svc-1/rum/live-events?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
      ),
    );

    await vi.waitFor(() => expect(rawListingRequests).toHaveLength(1));
    releaseRawListing(Response.json({ files: [], next_cursor: null, complete: true }));

    const [analyticsRes, liveEventsRes] = await Promise.all([
      analyticsPromise,
      liveEventsPromise,
    ]);
    expect(analyticsRes?.status).toBe(200);
    expect(liveEventsRes?.status).toBe(200);
    expect(rawListingRequests).toHaveLength(1);
    expect(new URL(rawListingRequests[0], "http://localhost").searchParams.get("service_id")).toBe("svc-1");
  });

  it("reuses recent dataset=rum manifest across a ready catalog event, and invalidates on commit", async () => {
    let calls = 0;
    const fetchJson = vi.fn(async () => {
      calls += 1;
      return { files: [], next_cursor: null, complete: true };
    });

    await fetchManifest(
      fetchJson,
      "2027-01-15T08:00:00.000Z",
      "2027-01-15T09:00:00.000Z",
      undefined,
      "rum",
      "raw",
    );
    expect(calls).toBe(1);

    observeManifestCommit(fetchJson, { type: "ready", generation: 10 });
    await fetchManifest(
      fetchJson,
      "2027-01-15T08:00:00.000Z",
      "2027-01-15T09:00:00.000Z",
      undefined,
      "rum",
      "raw",
    );
    expect(calls).toBe(1);

    observeManifestCommit(fetchJson, { type: "commit", generation: 11 });
    await fetchManifest(
      fetchJson,
      "2027-01-15T08:00:00.000Z",
      "2027-01-15T09:00:00.000Z",
      undefined,
      "rum",
      "raw",
    );
    expect(calls).toBe(2);
  });

  it("preserves recent dataset=rum manifest when notifyDashboardCatalogChange receives ready, and invalidates on commit", async () => {
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "prewarm").mockResolvedValue();
    vi.spyOn(engine, "executeSql").mockResolvedValue([]);

    const rawListingRequests: string[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === "string"
          ? input
          : input instanceof URL
            ? input.href
            : input.url,
        "http://localhost",
      );
      if (url.pathname === "/api/log-extents") {
        return Response.json({
          earliest_log_at: "2027-01-14T00:00:00.000Z",
          latest_log_at: "2027-01-15T10:00:00.000Z",
        });
      }
      if (url.pathname === "/api/files" && url.searchParams.get("dataset") === "rum") {
        if (url.searchParams.get("view") === "raw") {
          rawListingRequests.push(`${url.pathname}${url.search}`);
        }
        return Response.json({ files: [], next_cursor: null, complete: true });
      }
      throw new Error(`Unexpected fetch: ${url.pathname}${url.search}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    const analyticsRes = await handleCloudAnalyticalRequest(
      new Request(
        "http://localhost/api/services/svc-1/rum/analytics?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
      ),
    );
    expect(analyticsRes?.status).toBe(200);
    expect(rawListingRequests).toHaveLength(1);

    observeManifestCommit(cloudFileSource("svc-1").fetchJson, { type: "ready", generation: 10 });
    notifyDashboardCatalogChange({ type: "ready", generation: 10 }, "svc-1");
    const liveAfterReady = await handleCloudAnalyticalRequest(
      new Request(
        "http://localhost/api/services/svc-1/rum/live-events?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
      ),
    );
    expect(liveAfterReady?.status).toBe(200);
    expect(rawListingRequests).toHaveLength(1);

    notifyDashboardCatalogChange({ type: "commit", generation: 11 }, "svc-1");
    const liveAfterCommit = await handleCloudAnalyticalRequest(
      new Request(
        "http://localhost/api/services/svc-1/rum/live-events?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
      ),
    );
    expect(liveAfterCommit?.status).toBe(200);
    expect(rawListingRequests).toHaveLength(2);
  });

  it("caches RUM raw listing in recent when SSE ready arrives mid-flight", async () => {
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "prewarm").mockResolvedValue();
    vi.spyOn(engine, "executeSql").mockResolvedValue([]);

    let releaseRawListing!: (res: Response) => void;
    const rawListingRequests: string[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === "string"
          ? input
          : input instanceof URL
            ? input.href
            : input.url,
        "http://localhost",
      );
      if (url.pathname === "/api/log-extents") {
        return Response.json({
          earliest_log_at: "2027-01-14T00:00:00.000Z",
          latest_log_at: "2027-01-15T10:00:00.000Z",
        });
      }
      if (url.pathname === "/api/files" && url.searchParams.get("dataset") === "rum") {
        if (url.searchParams.get("view") === "raw") {
          rawListingRequests.push(`${url.pathname}${url.search}`);
          if (rawListingRequests.length === 1) {
            return new Promise<Response>((resolve) => {
              releaseRawListing = resolve;
            });
          }
        }
        return Response.json({ files: [], next_cursor: null, complete: true });
      }
      throw new Error(`Unexpected fetch: ${url.pathname}${url.search}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    const analyticsPromise = handleCloudAnalyticalRequest(
      new Request(
        "http://localhost/api/services/svc-1/rum/analytics?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
      ),
    );
    await vi.waitFor(() => expect(rawListingRequests).toHaveLength(1));

    observeManifestCommit(cloudFileSource("svc-1").fetchJson, { type: "ready", generation: 10 });
    notifyDashboardCatalogChange({ type: "ready", generation: 10 }, "svc-1");
    releaseRawListing(Response.json({ files: [], next_cursor: null, complete: true }));
    const analyticsRes = await analyticsPromise;
    expect(analyticsRes?.status).toBe(200);

    const liveAfterReady = await handleCloudAnalyticalRequest(
      new Request(
        "http://localhost/api/services/svc-1/rum/live-events?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
      ),
    );
    expect(liveAfterReady?.status).toBe(200);
    expect(rawListingRequests).toHaveLength(1);
  });

  it("caches incremental summaries=1 listing when SSE ready arrives mid-flight with matching generation", async () => {
    let release!: (value: unknown) => void;
    let calls = 0;
    const fetchJson = Object.assign(
      async () => {
        calls += 1;
        if (calls === 1) {
          return new Promise<unknown>((resolve) => {
            release = resolve;
          });
        }
        return {
          files: [],
          summary_files: [],
          next_cursor: null,
          complete: true,
          catalog_generation: 10,
        };
      },
      { manifestCacheScope: () => "scope:svc-ready" },
    );

    const first = fetchManifestWithSummaries(
      fetchJson,
      "2027-01-15T08:00:00.000Z",
      "2027-01-15T09:00:00.000Z",
    );
    await vi.waitFor(() => expect(calls).toBe(1));

    observeManifestCommit(fetchJson, { type: "ready", generation: 10 });
    release({
      files: [],
      summary_files: [],
      next_cursor: null,
      complete: true,
      catalog_generation: 10,
    });
    await first;

    await fetchManifestWithSummaries(
      fetchJson,
      "2027-01-15T08:00:00.000Z",
      "2027-01-15T09:00:00.000Z",
    );
    expect(calls).toBe(1);
  });

  it("shares in-flight /api/files dedup between scopedFetchJson and cloudFileSource(serviceId).fetchJson", async () => {
    let release!: (res: Response) => void;
    let fetches = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        fetches += 1;
        return new Promise<Response>((resolve) => {
          release = resolve;
        });
      }),
    );

    const a = scopedFetchJson("svc-1")("/api/files?dataset=rum&view=raw");
    const b = cloudFileSource("svc-1").fetchJson("/api/files?dataset=rum&view=raw");
    await vi.waitFor(() => expect(fetches).toBe(1));
    release(Response.json({ files: [], next_cursor: null, complete: true }));
    await Promise.all([a, b]);
    expect(fetches).toBe(1);
  });

  it("prefetches dataset=rum&view=raw once on the main thread and forwards rawManifest for defer_resources=1 with concurrent live-events", async () => {
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "prewarm").mockResolvedValue();
    vi.spyOn(engine, "executeSql").mockResolvedValue([]);

    const rollupAnswer = await import("./rollup-answer");
    const rollupSpy = vi.spyOn(rollupAnswer, "answerFromRollup").mockResolvedValue({
      no_data: false,
      beacon_count: 5,
      worst_pages: [],
      errors: [],
      slowest_urls: [],
      slowest_networks: [],
    });
    let releaseRawListing!: (res: Response) => void;
    const listRequests: string[] = [];
    const rawListingRequests: string[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === "string"
          ? input
          : input instanceof URL
            ? input.href
            : input.url,
        "http://localhost",
      );
      if (url.pathname === "/api/files" && url.searchParams.get("dataset") === "rum") {
        const key = `${url.pathname}${url.search}`;
        listRequests.push(key);
        if (url.searchParams.get("view") === "raw") {
          rawListingRequests.push(key);
          return new Promise<Response>((resolve) => {
            releaseRawListing = resolve;
          });
        }
        return Response.json({ files: [], next_cursor: null, complete: true });
      }
      throw new Error(`Unexpected fetch: ${url.pathname}${url.search}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    try {
      const analyticsPromise = handleCloudAnalyticalRequest(
        new Request(
          "http://localhost/api/services/svc-1/rum/analytics?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z&defer_resources=1",
        ),
      );
      const liveEventsPromise = handleCloudAnalyticalRequest(
        new Request(
          "http://localhost/api/services/svc-1/rum/live-events?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z",
        ),
      );

      await vi.waitFor(() => expect(rawListingRequests).toHaveLength(1));
      releaseRawListing(Response.json({ files: [], next_cursor: null, complete: true }));

      const [analyticsRes, liveEventsRes] = await Promise.all([
        analyticsPromise,
        liveEventsPromise,
      ]);
      expect(analyticsRes?.status).toBe(200);
      expect(liveEventsRes?.status).toBe(200);
      expect(listRequests.length).toBeLessThanOrEqual(2);
      expect(new Set(listRequests).size).toBe(listRequests.length);
      expect(rawListingRequests).toHaveLength(1);
      expect(rollupSpy).toHaveBeenCalledTimes(1);
      expect(rollupSpy.mock.calls[0]?.[4]).toEqual({
        rawManifest: { files: [], complete: true },
      });
    } finally {
      rollupSpy.mockRestore();
    }
  });

  it("keeps prefetching dataset=rum&view=raw when defer_resources=0 or resources_only=1", async () => {
    const rollupAnswer = await import("./rollup-answer");
    const rollupSpy = vi.spyOn(rollupAnswer, "answerFromRollup").mockResolvedValue({
      no_data: false,
      beacon_count: 5,
      worst_pages: [],
      errors: [],
      slowest_urls: [],
      slowest_networks: [],
    });
    const fetchMock = vi.fn(async (_input: RequestInfo | URL) =>
      Response.json({ files: [], next_cursor: null, complete: true }),
    );
    vi.stubGlobal("fetch", fetchMock);

    try {
      const deferredFalseRes = await handleCloudAnalyticalRequest(
        new Request(
          "http://localhost/api/services/svc-1/rum/analytics?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z&defer_resources=0",
        ),
      );
      expect(deferredFalseRes?.status).toBe(200);
      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(String(fetchMock.mock.calls[0]?.[0])).toContain("dataset=rum&view=raw");
      expect(rollupSpy).toHaveBeenCalledTimes(1);
      expect(rollupSpy.mock.calls[0]?.[4]).toEqual({
        rawManifest: { files: [], complete: true },
      });

      clearManifestCache();
      resetRangeLoaderCache();
      fetchMock.mockClear();
      rollupSpy.mockClear();

      const resourcesOnlyRes = await handleCloudAnalyticalRequest(
        new Request(
          "http://localhost/api/services/svc-1/rum/analytics?start_time=2027-01-15T08:00:00.000Z&end_time=2027-01-15T09:00:00.000Z&defer_resources=1&resources_only=1",
        ),
      );
      expect(resourcesOnlyRes?.status).toBe(200);
      expect(await resourcesOnlyRes!.json()).toEqual({ slowest_urls: [], slowest_networks: [] });
      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(String(fetchMock.mock.calls[0]?.[0])).toContain("dataset=rum&view=raw");
      expect(rollupSpy).not.toHaveBeenCalled();
    } finally {
      rollupSpy.mockRestore();
    }
  });

  it("prefetches dataset=rum&view=raw once and reuses it for defer_resources=1 on both covered and gap ranges", async () => {
    const summaryFile = readFileSync(path.join(__dirname, "__fixtures__/rum-rows/summary.parquet"));
    const summaryBytes = summaryFile.buffer.slice(
      summaryFile.byteOffset,
      summaryFile.byteOffset + summaryFile.byteLength,
    ) as ArrayBuffer;
    const hourStart = Date.UTC(2027, 0, 15, 8, 0, 0);
    const hourEnd = hourStart + 3_600_000;
    const gapEnd = hourEnd + 480_000;
    const gapVitalsBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(hourEnd + 60_000)] },
        { name: "metric_name", type: "STRING", data: ["LCP"] },
        { name: "metric_value", type: "DOUBLE", data: [1900] },
        { name: "pathname", type: "STRING", data: ["/gap"] },
        { name: "req_id", type: "STRING", data: ["gap-view"] },
      ],
    });
    const hourBundle = {
      key: `processed/rum/summary/year=2027/month=01/day=15/hour=08/hour_bundle=${hourStart / 1000}-${hourEnd / 1000}-v1.parquet`,
      start: new Date(hourStart).toISOString(),
      end: new Date(hourEnd).toISOString(),
      kind: "hour",
      size: summaryBytes.byteLength,
      rows: 1,
      etag: '"rum-hb-defer"',
    };
    const gapVitals = {
      key: `processed/rum/client_vitals/year=2027/month=01/day=15/hour=09/window=${hourEnd / 1000}-${gapEnd / 1000}-gap-n1.parquet`,
      start: new Date(hourEnd).toISOString(),
      end: new Date(gapEnd).toISOString(),
      size: gapVitalsBytes.byteLength,
      rows: 1,
      etag: '"rum-gap-1"',
    };
    const payloads = new Map<string, { bytes: ArrayBuffer; etag: string }>([
      [hourBundle.key, { bytes: summaryBytes, etag: hourBundle.etag }],
      [gapVitals.key, { bytes: gapVitalsBytes, etag: gapVitals.etag }],
    ]);
    const views: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(
          typeof input === "string"
            ? input
            : input instanceof URL
              ? input.href
              : input.url,
          "http://localhost",
        );
        if (url.pathname === "/api/files" && url.searchParams.get("dataset") === "rum") {
          const view = url.searchParams.get("view") ?? "";
          views.push(view);
          return Response.json({
            files: view === "summary" ? [hourBundle] : [gapVitals],
            next_cursor: null,
            complete: true,
          });
        }
        if (url.pathname === "/api/file" || url.pathname.startsWith("/fos/")) {
          const key = url.pathname.startsWith("/fos/")
            ? decodeURIComponent(url.pathname.slice("/fos/".length))
            : (url.searchParams.get("key") ?? "");
          const entry = payloads.get(key);
          if (!entry) return new Response("missing", { status: 404 });
          const { bytes, etag } = entry;
          const rangeHeader =
            (input instanceof Request ? input.headers.get("range") : null) ??
            new Headers(init?.headers).get("range");
          const match = rangeHeader?.match(/^bytes=(\d+)-(\d+)$/);
          if (match) {
            const start = Number(match[1]);
            const end = Number(match[2]) + 1;
            return new Response(bytes.slice(start, end), {
              status: 206,
              headers: {
                etag,
                "content-range": `bytes ${start}-${end - 1}/${bytes.byteLength}`,
              },
            });
          }
          return new Response(bytes.slice(0), { status: 200, headers: { etag } });
        }
        throw new Error(`Unexpected fetch: ${url.pathname}${url.search}`);
      }),
    );

    const coveredRes = await handleCloudAnalyticalRequest(
      new Request(
        `http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(new Date(hourStart).toISOString())}&end_time=${encodeURIComponent(new Date(hourEnd).toISOString())}&defer_resources=1`,
      ),
    );
    expect(coveredRes?.status).toBe(200);
    expect(await coveredRes!.json()).toMatchObject({
      beacon_count: 5,
      pageview_count: 4,
      interaction_count: 2,
      error_count: 2,
    });
    expect(views).toEqual(["raw", "summary"]);

    clearManifestCache();
    resetRangeLoaderCache();
    views.length = 0;

    const gapRes = await handleCloudAnalyticalRequest(
      new Request(
        `http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(new Date(hourStart).toISOString())}&end_time=${encodeURIComponent(new Date(gapEnd).toISOString())}&defer_resources=1`,
      ),
    );
    expect(gapRes?.status).toBe(200);
    expect(await gapRes!.json()).toMatchObject({
      beacon_count: 6,
      pageview_count: 5,
      interaction_count: 2,
      error_count: 2,
    });
    expect(views).toEqual(["raw", "summary"]);
  });
});
