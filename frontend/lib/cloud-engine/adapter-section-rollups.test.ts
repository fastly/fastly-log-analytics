import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { handleCloudAnalyticalRequest, resetCloudMetadataCache } from "./adapter";
import { assetsFromRollup } from "./assets-rollup";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { ensureCloudRange } from "./range-loader";
import { valueFromRollup } from "./value-rollup";
import { clearServiceStatsCache } from "./value-stats";

vi.mock("./range-loader", async (importOriginal) => ({
  ...await importOriginal<typeof import("./range-loader")>(),
  ensureCloudRange: vi.fn(async () => getDuckDBEngine().readContext()),
}));

vi.mock("./assets-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./assets-rollup")>(),
  assetsFromRollup: vi.fn(async () => null),
}));

vi.mock("./value-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./value-rollup")>(),
  valueFromRollup: vi.fn(async () => null),
}));

const post = (path: string, body: Record<string, unknown>, service?: string) =>
  handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", ...service ? { "x-service-id": service } : {} },
    body: JSON.stringify(body),
  }));

describe("Cloud /assets and /fastly-value summary sections", () => {
  beforeEach(() => {
    vi.stubGlobal("fetch", vi.fn().mockImplementation(async () => Response.json({ latest_log_at: "2026-11-06T00:00:00Z" })));
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "executeSql").mockResolvedValue([]);
    vi.spyOn(engine, "getPresentColumns").mockResolvedValue(new Set(["url", "cache", "proto"]));
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(assetsFromRollup).mockClear();
    vi.mocked(valueFromRollup).mockClear();
    clearServiceStatsCache();
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("answers the default views' summary sections before any raw scan, over the scan's range and service", async () => {
    vi.mocked(assetsFromRollup).mockResolvedValueOnce({ served: "assets" } as never);
    const assets = await post("/api/assets/aggregates", { sections: ["summary"], filters: { cache: { mode: "include", values: ["HIT"] } } }, "svc-1");
    expect(await assets!.json()).toEqual({ served: "assets" });
    const [path, params, source] = vi.mocked(assetsFromRollup).mock.calls[0];
    expect(path).toBe("/api/assets/aggregates");
    expect(params).toMatchObject({ service_id: "svc-1", start_time: "2026-11-05T00:00:00.000Z", end_time: "2026-11-06T00:00:00Z" });
    expect(source.cacheScope).toContain("svc-1");

    vi.mocked(valueFromRollup).mockResolvedValueOnce({ served: "value" } as never);
    const value = await post("/api/value/summary", {
      sections: ["overview", "network"], filters: {}, custom_filters: {}, chart_interval: "1 day",
      start_time: "2026-11-05T12:00:00Z", end_time: "2026-11-05T18:00:00Z",
    }, "svc-1");
    expect(await value!.json()).toEqual({ served: "value" });
    expect(vi.mocked(valueFromRollup).mock.calls[0][1])
      .toMatchObject({ start_time: "2026-11-05T12:00:00Z", end_time: "2026-11-05T18:00:00Z", chart_interval: "1 day" });
    expect(ensureCloudRange).not.toHaveBeenCalled();
  });

  it("adds Fastly Platform Metrics totals to an unfiltered overview answer, read alongside summaries", async () => {
    const hour = Date.parse("2026-11-05T12:00:00Z");
    vi.mocked(fetch).mockImplementation(async (input) => String(input).includes("/api/admin/usage/service-stats")
      ? Response.json({
        service_id: "svc-1", from: hour / 1000, to: hour / 1000 + 7200, sample_rate: 100, edge_only: false,
        hours: [{ start_time: hour / 1000, requests: 120, bandwidth_bytes: 1200, hits: 60 }],
      })
      : Response.json({ latest_log_at: "2026-11-06T00:00:00Z" }));
    vi.mocked(valueFromRollup).mockResolvedValueOnce({
      overview: { total_requests: 100 },
      rollup: { data_from: "2026-11-05T12:00:00Z", data_through: "2026-11-05T14:00:00Z", approximate: [], lower_bound: [],
        logged_hours: [[hour, 100, 1000]] },
    } as never);
    const value = await post("/api/value/summary", {
      sections: ["overview", "network"], filters: {}, start_time: "2026-11-05T12:00:00Z", end_time: "2026-11-05T14:00:00Z",
    }, "svc-1");
    const json = await value!.json();
    expect(json.rollup).not.toHaveProperty("logged_hours");
    expect(json.fastly_reported).toMatchObject({ requests: 120, logged_requests: 100, window_end: "2026-11-05T13:00:00Z" });
  });

  it("resolves range_token and anchor before checking filtered /api/value/summary rollup eligibility", async () => {
    vi.mocked(valueFromRollup).mockResolvedValueOnce({ served: "filtered-24h" } as never);
    const value = await post("/api/value/summary", {
      sections: ["overview", "caching", "network"],
      filters: { status: { mode: "include", values: ["200"] } },
      chart_interval: "1 day",
      range_token: "24h",
      anchor: "2026-12-25T22:17:26Z",
    }, "svc-1");
    expect(await value!.json()).toEqual({ served: "filtered-24h" });
    expect(valueFromRollup).toHaveBeenCalledTimes(1);
    expect(vi.mocked(valueFromRollup).mock.calls[0][1]).toMatchObject({
      start_time: "2026-12-24T22:17:00Z",
      end_time: "2026-12-25T22:17:00Z",
      chart_interval: "1 day",
    });
    expect(ensureCloudRange).not.toHaveBeenCalled();
  });

  it("scans raw, over only the requested sections' columns, when summaries can't answer or the request isn't theirs", async () => {
    expect((await post("/api/value/summary", { sections: ["overview", "network"] }))!.status).toBe(200);
    expect(valueFromRollup).toHaveBeenCalledTimes(1);
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);

    vi.mocked(valueFromRollup).mockClear();
    vi.mocked(ensureCloudRange).mockClear();
    expect((await post("/api/value/summary", { sections: ["caching"], filters: { cache: { mode: "include", values: ["HIT"] } } }))!.status)
      .toBe(200);
    expect(valueFromRollup).not.toHaveBeenCalled();
    const columns = vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection?.columns;
    expect(columns).toEqual(expect.arrayContaining(["cache", "resp_bytes", "edge"]));
    expect(columns).not.toContain("url");

    expect((await post("/api/assets/aggregates", { sections: ["low_ttl_assets"] }))!.status).toBe(200);
    expect((await post("/api/assets/aggregates", { sections: ["summary"], filters: { pop: { mode: "include", values: ["IAD"] } } }))!.status)
      .toBe(200);
    expect(assetsFromRollup).not.toHaveBeenCalled();
  });

  it("skips prefetching request rollup manifests for /api/cmcd/aggregates while still prefetching for request-summary routes", async () => {
    const requestedUrls: string[] = [];
    const createdWorkers: Array<{ onerror?: ((err: unknown) => void) | null }> = [];
    vi.stubGlobal(
      "Worker",
      class {
        onmessage: ((event: { data: unknown }) => void) | null = null;
        onerror: ((err: unknown) => void) | null = null;
        constructor() {
          createdWorkers.push(this);
        }
        postMessage(msg: { id: number; type: string }) {
          if (msg.type === "rollup") {
            queueMicrotask(() => {
              this.onmessage?.({ data: { id: msg.id, type: "rollupResult", result: { served: "worker" } } });
            });
          }
        }
        terminate = vi.fn();
      },
    );
    vi.mocked(fetch).mockImplementation(async (input) => {
      const url = String(input);
      requestedUrls.push(url);
      if (url.includes("/api/log-extents")) {
        return Response.json({ latest_log_at: "2026-11-06T00:00:00Z" });
      }
      if (url.includes("/api/services")) {
        return Response.json({ services: [{ service_id: "svc-1", cmcd: { enabled: true } }] });
      }
      if (url.includes("/api/files")) {
        return Response.json({ files: [], next_cursor: null, complete: true });
      }
      return Response.json({});
    });

    try {
      const cmcdRes = await post("/api/cmcd/aggregates", {
        sections: ["summary"],
        start_time: "2026-11-05T00:00:00Z",
        end_time: "2026-11-06T00:00:00Z",
      }, "svc-1");
      expect(await cmcdRes?.json()).toEqual({ served: "worker" });
      const cmcdFileRequests = requestedUrls.filter((url) => url.includes("/api/files"));
      expect(cmcdFileRequests).toEqual([]);

      requestedUrls.length = 0;
      const assetsRes = await post("/api/assets/aggregates", {
        sections: ["summary"],
        start_time: "2026-11-05T00:00:00Z",
        end_time: "2026-11-06T00:00:00Z",
      }, "svc-1");
      expect(await assetsRes?.json()).toEqual({ served: "worker" });
      const assetFileRequests = requestedUrls.filter((url) => url.includes("/api/files"));
      expect(assetFileRequests.some((url) => url.includes("view=summary"))).toBe(true);
    } finally {
      for (const worker of createdWorkers) worker.onerror?.(new Error("teardown"));
    }
  });

  it("uses summaryFirst with allowRawRecovery for the 6 section routes including /api/security", async () => {
    const requestedUrls: string[] = [];
    const receivedManifests: Array<{ path: string; manifest: unknown }> = [];
    const createdWorkers: Array<{ onerror?: ((err: unknown) => void) | null }> = [];
    const start = "2026-12-20T00:00:00Z";
    const end = "2026-12-27T00:00:00Z";
    const dayBundles = Array.from({ length: 7 }, (_, i) => ({
      key: `processed/summary_bundle/request/day_bundle=${20 + i}.parquet`,
      start: new Date(Date.UTC(2026, 11, 20 + i)).toISOString(),
      end: new Date(Date.UTC(2026, 11, 21 + i)).toISOString(),
      size: 1024,
      rows: 10,
      kind: "day",
    }));
    vi.stubGlobal(
      "Worker",
      class {
        onmessage: ((event: { data: unknown }) => void) | null = null;
        onerror: ((err: unknown) => void) | null = null;
        constructor() {
          createdWorkers.push(this);
        }
        postMessage(msg: { id: number; type: string; path?: string; rollupManifest?: unknown }) {
          if (msg.type === "rollup") {
            receivedManifests.push({ path: msg.path ?? "", manifest: msg.rollupManifest });
            queueMicrotask(() => {
              this.onmessage?.({ data: { id: msg.id, type: "rollupResult", result: { served: "worker" } } });
            });
          }
        }
        terminate = vi.fn();
      },
    );
    vi.mocked(fetch).mockImplementation(async (input) => {
      const url = String(input);
      requestedUrls.push(url);
      if (url.includes("/api/log-extents")) {
        return Response.json({ latest_log_at: end });
      }
      if (url.includes("/api/services")) {
        return Response.json({ services: [{ service_id: "svc-1" }] });
      }
      if (url.includes("/api/files")) {
        if (url.includes("view=summary")) {
          return Response.json({ files: dayBundles, next_cursor: null, complete: true });
        }
        return Response.json({ files: [], summary_files: dayBundles, next_cursor: null, complete: true });
      }
      return Response.json({});
    });

    const summaryFirstRoutes: Array<[string, Record<string, unknown>]> = [
      ["/api/performance/aggregates", { start_time: start, end_time: end, sections: ["waterfall"] }],
      ["/api/origin/aggregates", { start_time: start, end_time: end, sections: ["summary"] }],
      ["/api/value/summary", { start_time: start, end_time: end, sections: ["overview", "network"], chart_interval: "1 day" }],
      ["/api/assets/aggregates", { start_time: start, end_time: end, sections: ["summary"] }],
      ["/api/network/bundle", { start_time: start, end_time: end, sections: ["summary", "leaderboard"] }],
    ];
    try {
      for (const [route, body] of summaryFirstRoutes) {
        requestedUrls.length = 0;
        const res = await post(route, body, "svc-1");
        expect(await res?.json()).toEqual({ served: "worker" });
        const fileReqs = requestedUrls.filter((url) => url.includes("/api/files"));
        expect(fileReqs.every((url) => url.includes("view=summary")), route).toBe(true);
        expect(fileReqs.some((url) => url.includes("summaries=1")), route).toBe(false);
        expect(receivedManifests.at(-1)?.manifest).toMatchObject({
          summaryFirst: true,
          allowRawRecovery: true,
          raw: { files: [], complete: true },
        });
      }

      requestedUrls.length = 0;
      const secRes = await post("/api/security/aggregates", {
        start_time: start,
        end_time: end,
        sections: ["fingerprint_coverage"],
      }, "svc-1");
      expect(await secRes?.json()).toEqual({ served: "worker" });
      const secFileReqs = requestedUrls.filter((url) => url.includes("/api/files"));
      expect(secFileReqs.every((url) => url.includes("view=summary"))).toBe(true);
      expect(secFileReqs.some((url) => url.includes("summaries=1"))).toBe(false);
      expect(receivedManifests.at(-1)?.manifest).toMatchObject({
        summaryFirst: true,
        allowRawRecovery: true,
        raw: { files: [], complete: true },
      });

      const { clearManifestCache } = await import("./dashboard/manifest");
      clearManifestCache();
      vi.mocked(fetch).mockImplementation(async (input) => {
        const url = String(input);
        if (url.includes("/api/files")) {
          return Response.json({ files: [], next_cursor: null, complete: false });
        }
        return Response.json({ latest_log_at: end });
      });
      requestedUrls.length = 0;
      await post("/api/performance/aggregates", {
        start_time: start,
        end_time: end,
        sections: ["waterfall"],
      }, "svc-1");
      expect(receivedManifests.at(-1)?.manifest).toEqual({
        raw: { files: [], complete: false },
        summaries: { files: [], complete: false },
        summaryFirst: true,
      });
    } finally {
      for (const worker of createdWorkers) worker.onerror?.(new Error("teardown"));
    }
  });
});

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function waitWithin<T>(promise: Promise<T>, label: string, ms = 250): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), ms);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

describe("Cloud /streaming cold startup parallelism", () => {
  beforeEach(() => {
    resetCloudMetadataCache();
  });

  afterEach(() => {
    resetCloudMetadataCache();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("starts cmcd_summary listing before /api/services resolves and still gates available from service flags", async () => {
    const servicesGate = deferred<Response>();
    const filesStarted = deferred<string>();
    const requestedUrls: string[] = [];

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input instanceof Request ? input.url : input);
        requestedUrls.push(url);
        if (url.includes("/api/services")) {
          return servicesGate.promise;
        }
        if (url.includes("/api/files")) {
          if (url.includes("dataset=cmcd_summary")) {
            filesStarted.resolve(url);
          }
          return Response.json({ files: [], next_cursor: null, complete: true });
        }
        return Response.json({});
      }),
    );

    const pending = post(
      "/api/cmcd/aggregates",
      {
        range_token: "1h",
        anchor: "2026-11-06T00:00:00Z",
        sections: ["summary"],
      },
      "svc-1",
    );
    pending.catch(() => {});

    try {
      const cmcdFilesUrl = await waitWithin(filesStarted.promise, "cmcd_summary listing");
      expect(cmcdFilesUrl).toContain("dataset=cmcd_summary");
      expect(cmcdFilesUrl).toContain("view=summary");

      servicesGate.resolve(
        Response.json({ services: [{ service_id: "svc-1", cmcd: { enabled: false } }] }),
      );
      const res = await pending;
      expect(res?.status).toBe(200);
      expect(await res!.json()).toMatchObject({ available: false, has_data: false });
    } finally {
      servicesGate.resolve(Response.json({ services: [] }));
      await pending.catch(() => {});
    }
  });

  it("overlaps /api/services with /api/log-extents and starts cmcd_summary before /api/services settles", async () => {
    const extentsGate = deferred<Response>();
    const servicesGate = deferred<Response>();
    const servicesStarted = deferred<void>();
    const filesStarted = deferred<void>();

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input instanceof Request ? input.url : input);
        if (url.includes("/api/log-extents")) {
          return extentsGate.promise;
        }
        if (url.includes("/api/services")) {
          servicesStarted.resolve();
          return servicesGate.promise;
        }
        if (url.includes("/api/files")) {
          if (url.includes("dataset=cmcd_summary")) {
            filesStarted.resolve();
          }
          return Response.json({ files: [], next_cursor: null, complete: true });
        }
        return Response.json({});
      }),
    );

    const pending = post("/api/cmcd/aggregates", { sections: ["summary"] }, "svc-1");
    pending.catch(() => {});

    try {
      await waitWithin(servicesStarted.promise, "/api/services during /api/log-extents");
      extentsGate.resolve(Response.json({ latest_log_at: "2026-11-06T00:00:00Z" }));

      await waitWithin(filesStarted.promise, "cmcd_summary listing before /api/services resolves");
      servicesGate.resolve(
        Response.json({ services: [{ service_id: "svc-1", cmcd: { enabled: true } }] }),
      );
      const res = await pending;
      expect(res?.status).toBe(200);
      expect(await res!.json()).toMatchObject({ available: true, has_data: false });
    } finally {
      extentsGate.resolve(Response.json({ latest_log_at: "2026-11-06T00:00:00Z" }));
      servicesGate.resolve(Response.json({ services: [] }));
      await pending.catch(() => {});
    }
  });

  it("reuses /api/services seeded by /api/bootstrap without issuing a redundant network request", async () => {
    const requestedPaths: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input instanceof Request ? input.url : input), "http://localhost");
        requestedPaths.push(url.pathname + url.search);
        if (url.pathname === "/api/bootstrap") {
          return Response.json({
            runtime_mode: "cloud",
            user: { id: "u1", display_name: "User", role: "admin" },
            services: [{ service_id: "svc-1", name: "Svc 1", cmcd: { enabled: false } }],
            active_service_id: "svc-1",
            active_log_field_ids: ["status"],
            log_fields_catalog: { groups: [], fields: [] },
            views: [],
            build_sha: "abc123",
            ngwaf_configured: false,
            fastly_bots_available: false,
            settings: { needs_login: false, is_remote_analyst: false, mask_ips: false, initializing: false },
            debug_state: {},
          });
        }
        if (url.pathname === "/api/files") {
          return Response.json({ files: [], next_cursor: null, complete: true });
        }
        if (url.pathname === "/api/services") {
          throw new Error("unexpected network fetch to /api/services");
        }
        return Response.json({});
      }),
    );

    const boot = await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap"));
    expect(boot?.ok).toBe(true);
    const res = await post(
      "/api/cmcd/aggregates",
      {
        range_token: "1h",
        anchor: "2026-11-06T00:00:00Z",
        sections: ["summary"],
      },
      "svc-1",
    );
    expect(res?.status).toBe(200);
    expect(await res!.json()).toMatchObject({ available: false, has_data: false });
    expect(requestedPaths.filter((path) => path.startsWith("/api/services"))).toEqual([]);
  });

  it("aborts cleanly when signal cancels while /api/services and cmcd_summary listing are both in flight", async () => {
    const controller = new AbortController();
    const servicesStarted = deferred<void>();
    const filesStarted = deferred<void>();
    const abortReject = (_url: string, signal?: AbortSignal | null) =>
      new Promise<Response>((_resolve, reject) => {
        const fail = () => reject(signal?.reason ?? new DOMException("Aborted", "AbortError"));
        if (signal?.aborted) {
          fail();
          return;
        }
        signal?.addEventListener("abort", fail, { once: true });
      });

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input instanceof Request ? input.url : input);
        const signal = init?.signal ?? (input instanceof Request ? input.signal : undefined);
        if (url.includes("/api/services")) {
          servicesStarted.resolve();
          return abortReject(url, signal);
        }
        if (url.includes("/api/files")) {
          if (url.includes("dataset=cmcd_summary")) filesStarted.resolve();
          return abortReject(url, signal);
        }
        return Response.json({});
      }),
    );

    const pending = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/cmcd/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        signal: controller.signal,
        body: JSON.stringify({
          range_token: "1h",
          anchor: "2026-11-06T00:00:00Z",
          sections: ["summary"],
        }),
      }),
    );

    await waitWithin(Promise.all([servicesStarted.promise, filesStarted.promise]), "concurrent fetches");
    controller.abort(new DOMException("cancelled", "AbortError"));
    await expect(pending).rejects.toThrow("cancelled");
  });
});
