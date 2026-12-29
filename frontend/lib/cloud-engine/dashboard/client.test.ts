import { afterEach, describe, expect, it, vi } from "vitest";

class FakeWorker {
  static created: FakeWorker[] = [];
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onerror: unknown = null;
  readonly postMessage = vi.fn();
  readonly terminate = vi.fn();
  constructor(readonly url: URL, readonly options: unknown) {
    FakeWorker.created.push(this);
  }
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.resetModules();
  FakeWorker.created = [];
});

describe("answerRollupInWorker", () => {
  it("runs the summary read in the dashboard engine worker under the page's cache scope", async () => {
    vi.stubGlobal("Worker", FakeWorker);
    const { answerRollupInWorker } = await import("./client");
    const { isCloudMode } = await import("../mode");
    const { dashboardCacheScope } = await import("./sources");
    const params = { start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z", sections: ["summary"] };

    const pending = answerRollupInWorker("/api/network-health", params, "svc-1");
    expect(pending).not.toBeNull();
    const [worker] = FakeWorker.created;
    expect(worker.url.pathname).toMatch(/engine\.worker\.ts$/);
    const [message] = worker.postMessage.mock.calls[0] as [{ id: number }];
    expect(message).toEqual({
      id: message.id, type: "rollup", path: "/api/network-health", params, serviceId: "svc-1",
      cacheScope: dashboardCacheScope(),
      ...(isCloudMode() ? { reportTelemetry: true } : {}),
    });
    worker.onmessage!({ data: { id: message.id, type: "rollupResult", result: { served: "worker" } } });
    await expect(pending).resolves.toEqual({ served: "worker" });
  });

  it("cancels the worker read when the caller aborts", async () => {
    vi.stubGlobal("Worker", FakeWorker);
    const { answerRollupInWorker } = await import("./client");
    const controller = new AbortController();
    const pending = answerRollupInWorker("/api/origin/aggregates", {}, undefined, controller.signal);
    const [worker] = FakeWorker.created;
    const [{ id }] = worker.postMessage.mock.calls[0] as [{ id: number }];
    controller.abort();
    await expect(pending).rejects.toMatchObject({ name: "AbortError" });
    expect(worker.postMessage).toHaveBeenLastCalledWith({ id, type: "cancel" });
  });

  it("returns null where there is no Worker, so the page reads in-thread", async () => {
    vi.stubGlobal("Worker", undefined);
    const { answerRollupInWorker } = await import("./client");
    expect(answerRollupInWorker("/api/network-health", {}, "svc-1")).toBeNull();
  });

  it("forwards catalog commit notifications with scope and serviceId to the worker", async () => {
    vi.stubGlobal("Worker", FakeWorker);
    const { answerRollupInWorker, notifyDashboardCatalogChange } = await import("./client");
    const { dashboardCacheScope } = await import("./sources");

    void answerRollupInWorker("/api/network-health", {}, "svc-1");
    const [worker] = FakeWorker.created;
    const event = { type: "commit" as const, generation: 42, manifest: "processed/_catalog/current.json" };
    notifyDashboardCatalogChange(event, "svc-1");

    expect(worker.postMessage).toHaveBeenLastCalledWith({
      id: expect.any(Number),
      type: "catalogChanged",
      cacheScope: dashboardCacheScope(),
      serviceId: "svc-1",
      event,
    });
  });

  it("prewarmRollupWorker spawns the worker without prewarming DuckDB and reuses it for answerRollupInWorker", async () => {
    vi.stubGlobal("Worker", FakeWorker);
    const mod = await import("./client");
    const prewarmRollupWorker = (mod as { prewarmRollupWorker?: () => void }).prewarmRollupWorker;
    expect(typeof prewarmRollupWorker).toBe("function");
    prewarmRollupWorker!();
    expect(FakeWorker.created).toHaveLength(1);
    const [worker] = FakeWorker.created;
    const [firstMessage] = worker.postMessage.mock.calls[0] as [{ id: number; type: string }];
    expect(firstMessage.type).toBe("prewarmRollup");

    const pending = mod.answerRollupInWorker("/api/insights/rollup", {}, "svc-1");
    expect(FakeWorker.created).toHaveLength(1);
    const [secondMessage] = worker.postMessage.mock.calls[1] as [{ id: number; type: string }];
    expect(secondMessage.type).toBe("rollup");
    worker.onmessage!({ data: { id: secondMessage.id, type: "rollupResult", result: { ok: true } } });
    await expect(pending).resolves.toEqual({ ok: true });
  });

  it("seeds main-thread raw manifest cache from worker rawManifests and ignores stale deliveries after invalidation", async () => {
    vi.stubGlobal("Worker", FakeWorker);
    const { answerRollupInWorker, notifyDashboardCatalogChange } = await import("./client");
    const { fetchManifest, observeManifestCommit } = await import("./manifest");
    const { browserSource } = await import("./sources");

    const from = "2026-11-05T00:00:00.000Z";
    const to = "2026-11-06T04:00:00.000Z";
    const subFrom = "2026-11-05T04:00:00.000Z";
    const subTo = "2026-11-06T04:00:00.000Z";
    const widerFrom = "2026-11-04T00:00:00.000Z";
    const seededFile = {
      key: "processed/request/seeded.parquet",
      start: "2026-11-05T05:00:00.000Z",
      end: "2026-11-05T06:00:00.000Z",
      size: 100,
      rows: 1,
    };

    const pending = answerRollupInWorker("/api/insights/rollup", {}, "svc-seed");
    const [worker] = FakeWorker.created;
    const [{ id }] = worker.postMessage.mock.calls[0] as [{ id: number }];
    worker.onmessage!({
      data: {
        id,
        type: "rawManifests",
        manifests: [{ from, to, manifest: { files: [seededFile], complete: true, catalogGeneration: 10 } }],
      },
    });
    worker.onmessage!({ data: { id, type: "rollupResult", result: { ok: true } } });
    await expect(pending).resolves.toEqual({ ok: true });

    const base = browserSource("").withOptions({ serviceId: "svc-seed" });
    const fetchJson = Object.assign(
      vi.fn(async () => ({ files: [], next_cursor: null, complete: true, catalog_generation: 11 })),
      { manifestCacheScope: base.fetchJson.manifestCacheScope },
    );
    const hit = await fetchManifest(fetchJson, subFrom, subTo, undefined, "request", "raw", undefined, 256);
    expect(hit.files).toEqual([seededFile]);
    expect(fetchJson).not.toHaveBeenCalled();

    // Window extending past the seeded manifest still hits the server (delta strip).
    await fetchManifest(fetchJson, widerFrom, to, undefined, "request", "raw", undefined, 256);
    expect(fetchJson).toHaveBeenCalledTimes(1);

    // A rawManifests delivery whose request started before invalidateDashboardCatalogChange is dropped.
    const stalePending = answerRollupInWorker("/api/insights/rollup", {}, "svc-stale");
    const [{ id: staleId }] = worker.postMessage.mock.calls[worker.postMessage.mock.calls.length - 1] as [{ id: number }];
    notifyDashboardCatalogChange();
    worker.onmessage!({
      data: {
        id: staleId,
        type: "rawManifests",
        manifests: [{ from, to, manifest: { files: [seededFile], complete: true, catalogGeneration: 12 } }],
      },
    });
    worker.onmessage!({ data: { id: staleId, type: "rollupResult", result: { ok: true } } });
    await expect(stalePending).resolves.toEqual({ ok: true });

    const staleBase = browserSource("").withOptions({ serviceId: "svc-stale" });
    const staleFetchJson = Object.assign(
      vi.fn(async () => ({ files: [], next_cursor: null, complete: true, catalog_generation: 20 })),
      { manifestCacheScope: staleBase.fetchJson.manifestCacheScope },
    );
    await fetchManifest(staleFetchJson, from, to, undefined, "request", "raw", undefined, 256);
    expect(staleFetchJson).toHaveBeenCalledTimes(1);

    // A generation older than an observed commit is also rejected.
    observeManifestCommit(staleFetchJson, { type: "commit", generation: 20 });
    const oldGenPending = answerRollupInWorker("/api/insights/rollup", {}, "svc-stale");
    const [{ id: oldGenId }] = worker.postMessage.mock.calls[worker.postMessage.mock.calls.length - 1] as [{ id: number }];
    worker.onmessage!({
      data: {
        id: oldGenId,
        type: "rawManifests",
        manifests: [{ from: "2026-11-01T00:00:00.000Z", to: "2026-11-02T00:00:00.000Z", manifest: { files: [seededFile], complete: true, catalogGeneration: 19 } }],
      },
    });
    worker.onmessage!({ data: { id: oldGenId, type: "rollupResult", result: { ok: true } } });
    await expect(oldGenPending).resolves.toEqual({ ok: true });
    staleFetchJson.mockClear();
    await fetchManifest(staleFetchJson, "2026-11-01T00:00:00.000Z", "2026-11-02T00:00:00.000Z", undefined, "request", "raw", undefined, 256);
    expect(staleFetchJson).toHaveBeenCalledTimes(1);
  });
});

describe("persistent storage", () => {
  it("asks once for persistent storage when the engine worker starts", async () => {
    vi.stubGlobal("Worker", FakeWorker);
    const persist = vi.fn().mockResolvedValue(true);
    vi.stubGlobal("navigator", { storage: { persist } });
    const { answerRollupInWorker } = await import("./client");
    answerRollupInWorker("/api/network-health", {}, "svc-1");
    answerRollupInWorker("/api/network-health", {}, "svc-1");
    expect(persist).toHaveBeenCalledTimes(1);
  });

  it("starts the worker when the browser refuses persistence", async () => {
    vi.stubGlobal("Worker", FakeWorker);
    vi.stubGlobal("navigator", {
      storage: { persist: vi.fn().mockRejectedValue(new Error("denied")) },
    });
    const { answerRollupInWorker } = await import("./client");
    expect(answerRollupInWorker("/api/network-health", {}, "svc-1")).not.toBeNull();
    await Promise.resolve();
  });
});

describe("tab cache identity", () => {
  const stubCaches = () => {
    const buckets = new Map<string, Map<string, Response>>();
    vi.stubGlobal("caches", {
      async open(name: string) {
        const bucket = buckets.get(name) ?? new Map<string, Response>();
        buckets.set(name, bucket);
        return {
          async match(key: RequestInfo | URL) { return bucket.get(String(key))?.clone(); },
          async put(key: RequestInfo | URL, value: Response) { bucket.set(String(key), value.clone()); },
          async delete(key: RequestInfo | URL) { return bucket.delete(String(key)); },
          async keys() { return [...bucket.keys()].map((url) => new Request(url)); },
        };
      },
      async keys() { return [...buckets.keys()]; },
      async delete(name: string) { return buckets.delete(name); },
    });
    return buckets;
  };
  const freshTab = async () => {
    vi.resetModules();
    const client = await import("./client");
    const sources = await import("./sources");
    return { ...sources, ...client };
  };
  const seed = async () => {
    const tab = await freshTab();
    await tab.setDashboardCacheIdentity("alice:admin");
    await (await caches.open(tab.CACHE_NAME)).put("http://localhost/fos/a.parquet", new Response("bytes"));
    return tab.dashboardCacheScope();
  };

  it("keeps a new tab of the same identity on the persisted files and scope", async () => {
    localStorage.clear();
    const buckets = stubCaches();
    const scope = await seed();

    const tab = await freshTab();
    await tab.setDashboardCacheIdentity("alice:admin");
    expect(buckets.get(tab.CACHE_NAME)?.has("http://localhost/fos/a.parquet")).toBe(true);
    expect(tab.dashboardCacheScope()).toBe(scope);
  });

  it("clears for a new tab of another identity, or after an unfinished transition", async () => {
    localStorage.clear();
    const buckets = stubCaches();
    await seed();
    const bob = await freshTab();
    await bob.setDashboardCacheIdentity("bob:analyst");
    expect(buckets.get(bob.CACHE_NAME)?.size ?? 0).toBe(0);

    await seed();
    localStorage.removeItem("fla-dashboard-cache-ready");
    const tab = await freshTab();
    await tab.setDashboardCacheIdentity("alice:admin");
    expect(buckets.get(tab.CACHE_NAME)?.size ?? 0).toBe(0);
  });
});
