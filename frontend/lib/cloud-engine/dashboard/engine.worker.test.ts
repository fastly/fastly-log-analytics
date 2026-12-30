import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const browserSource = vi.fn();
const runDashboard = vi.fn(async () => ({ ok: true }));
const clearDashboardMemo = vi.fn();
const clearManifestCache = vi.fn();
const invalidateManifestRecent = vi.fn();
const observeManifestCommit = vi.fn();
const clearRollupQueryCache = vi.fn();
const clearSecurityRollupCache = vi.fn();
const answerFromRollup = vi.fn(
  async (_path?: unknown, _params?: unknown, _source?: unknown, _signal?: AbortSignal): Promise<unknown> => ({
    ok: true,
  }),
);

vi.mock("./sources", () => ({ browserSource }));
vi.mock("./engine", () => ({
  clearDashboardMemo,
  runDashboard,
  searchFieldValues: vi.fn(),
}));
vi.mock("./manifest", () => ({
  clearManifestCache,
  invalidateManifestRecent,
  observeManifestCommit,
}));
vi.mock("./rollup-query", () => ({ clearRollupQueryCache }));
vi.mock("../security-rollup", () => ({ clearSecurityRollupCache }));
vi.mock("../rollup-answer", () => ({ answerFromRollup }));
vi.mock("./duckdb", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./duckdb")>()),
  getDuckDBEngine: vi.fn(() => ({ reset: vi.fn(async () => {}), prewarm: vi.fn(async () => {}) })),
}));

type Host = { onmessage?: (event: { data: unknown }) => void; postMessage: ReturnType<typeof vi.fn> };

describe("engine.worker cache scope", () => {
  let host: Host;
  const withOptions = vi.fn<(opts: unknown) => void>();
  const clearMemoryCache = vi.fn();

  beforeEach(() => {
    vi.resetModules();
    browserSource.mockReset();
    runDashboard.mockClear();
    clearDashboardMemo.mockClear();
    clearManifestCache.mockClear();
    invalidateManifestRecent.mockClear();
    observeManifestCommit.mockClear();
    clearRollupQueryCache.mockClear();
    clearSecurityRollupCache.mockClear();
    answerFromRollup.mockReset().mockResolvedValue({ ok: true });
    withOptions.mockClear();
    clearMemoryCache.mockClear();
    browserSource.mockImplementation((_base: string, _opts: unknown, limits: { cacheScope?: string }) => {
      const source = {
        cacheScope: limits?.cacheScope,
        fetchJson: vi.fn(),
        withOptions: (opts: unknown) => {
          withOptions(opts);
          return source;
        },
        clearMemoryCache,
      };
      return source;
    });
    host = { postMessage: vi.fn() };
    vi.stubGlobal("self", Object.assign(host, { location: { origin: "https://fla.example" } }));
  });

  afterEach(() => vi.unstubAllGlobals());

  it("wakes up the worker but does NOT prewarm DuckDB on prewarmRollup message", async () => {
    const { getDuckDBEngine } = await import("./duckdb");
    await import("./engine.worker");
    host.onmessage!({ data: { id: 1, type: "prewarmRollup" } });
    await vi.waitFor(() => expect(host.postMessage).toHaveBeenCalledWith({ id: 1, type: "result", result: null }));
    expect(getDuckDBEngine).not.toHaveBeenCalled();
  });

  it("reads and writes browser caches under the scope the page passes and forwards serviceId via withOptions", async () => {
    await import("./engine.worker");
    const pageScope = JSON.stringify(["session-1", "user-1"]);
    host.onmessage!({ data: { id: 1, type: "run", options: { serviceId: "svc-1" }, cacheScope: pageScope } });
    await vi.waitFor(() => expect(runDashboard).toHaveBeenCalled());
    const scopes = browserSource.mock.calls.map((call) => (call[2] as { cacheScope?: string } | undefined)?.cacheScope);
    expect(scopes).toContain(pageScope);
    expect(withOptions).toHaveBeenCalledWith(expect.objectContaining({ serviceId: "svc-1" }));
    const [source] = runDashboard.mock.calls[0] as unknown as [{ cacheScope?: string }];
    expect(source.cacheScope).toBe(pageScope);

    host.onmessage!({ data: { id: 2, type: "run", options: { serviceId: "svc-2" }, cacheScope: pageScope } });
    await vi.waitFor(() => expect(runDashboard).toHaveBeenCalledTimes(2));
    expect(withOptions).toHaveBeenLastCalledWith(expect.objectContaining({ serviceId: "svc-2" }));
    const [again] = runDashboard.mock.calls[1] as unknown as [{ cacheScope?: string }];
    expect(again).toBe(source);
  });

  it("observes catalog commits without wiping rollup caches or aborting in-flight rollup queries", async () => {
    await import("./engine.worker");
    let resolveRollup!: (val: unknown) => void;
    let aborted = false;
    answerFromRollup.mockImplementationOnce(
      (_path, _params, _source, signal?: AbortSignal) =>
        new Promise((resolve) => {
          signal?.addEventListener("abort", () => {
            aborted = true;
          });
          resolveRollup = resolve;
        }),
    );

    const pageScope = JSON.stringify(["session-1", "user-1"]);
    host.onmessage!({
      data: {
        id: 1,
        type: "rollup",
        path: "/api/origin/aggregates",
        params: {},
        serviceId: "svc-1",
        cacheScope: pageScope,
      },
    });
    await vi.waitFor(() => expect(answerFromRollup).toHaveBeenCalledTimes(1));

    const commitEvent = { type: "commit", generation: 42, manifest: "processed/_catalog/current.json" };
    host.onmessage!({
      data: { id: 2, type: "catalogChanged", cacheScope: pageScope, serviceId: "svc-1", event: commitEvent },
    });
    await vi.waitFor(() => expect(observeManifestCommit).toHaveBeenCalledWith(expect.any(Function), commitEvent));

    expect(aborted).toBe(false);
    expect(clearManifestCache).not.toHaveBeenCalled();
    expect(clearRollupQueryCache).not.toHaveBeenCalled();
    expect(clearSecurityRollupCache).not.toHaveBeenCalled();
    expect(clearDashboardMemo).not.toHaveBeenCalled();
    expect(clearMemoryCache).not.toHaveBeenCalled();

    host.onmessage!({
      data: {
        id: 3,
        type: "catalogChanged",
        cacheScope: pageScope,
        serviceId: "svc-1",
        event: { type: "resync", generation: 50 },
      },
    });
    await vi.waitFor(() => expect(clearDashboardMemo).toHaveBeenCalledTimes(1));
    expect(aborted).toBe(false);
    expect(clearRollupQueryCache).not.toHaveBeenCalled();
    expect(clearMemoryCache).not.toHaveBeenCalled();

    host.onmessage!({ data: { id: 4, type: "catalogChanged" } });
    await vi.waitFor(() => expect(invalidateManifestRecent).toHaveBeenCalledTimes(1));
    expect(aborted).toBe(false);
    expect(clearRollupQueryCache).not.toHaveBeenCalled();

    resolveRollup({ served: "worker" });
    await vi.waitFor(() =>
      expect(host.postMessage).toHaveBeenCalledWith({
        id: 1,
        type: "rollupResult",
        result: { served: "worker" },
      }),
    );

    host.onmessage!({ data: { id: 5, type: "clearCache" } });
    await vi.waitFor(() => expect(clearRollupQueryCache).toHaveBeenCalledTimes(1));
    expect(clearManifestCache).toHaveBeenCalledTimes(1);
    expect(clearSecurityRollupCache).toHaveBeenCalledTimes(1);
    expect(clearMemoryCache).toHaveBeenCalled();
  });

  it("emits aggregated rollupTelemetry before rollupResult only when reportTelemetry is set", async () => {
    await import("./engine.worker");
    answerFromRollup.mockImplementationOnce(async (_path, _params, src) => {
      const record = (src as { onRollupTelemetry?: (t: unknown) => void }).onRollupTelemetry;
      expect(typeof record).toBe("function");
      record?.({
        planMs: 1.2,
        cacheLookupMs: 0.4,
        fetchWaitMs: 12.3,
        decodeMs: 4.5,
        mergeMs: 0.6,
        replanCount: 1,
        rejectedCount: 2,
        rejectedReason: "source_coverage",
      });
      return { ok: true };
    });
    host.onmessage!({
      data: {
        id: 10,
        type: "rollup",
        path: "/api/assets/aggregates",
        params: {},
        serviceId: "svc-1",
        cacheScope: "scope-1",
        reportTelemetry: true,
      },
    });
    await vi.waitFor(() => expect(host.postMessage).toHaveBeenCalledTimes(2));
    expect(host.postMessage.mock.calls[0][0]).toEqual({
      id: 10,
      type: "rollupTelemetry",
      telemetry: {
        planMs: 1.2,
        cacheLookupMs: 0.4,
        fetchWaitMs: 12.3,
        decodeMs: 4.5,
        mergeMs: 0.6,
        replanCount: 1,
        rejectedCount: 2,
        rejectedReason: "source_coverage",
      },
    });
    expect(host.postMessage.mock.calls[1][0]).toEqual({
      id: 10,
      type: "rollupResult",
      result: { ok: true },
    });

    host.postMessage.mockClear();
    answerFromRollup.mockImplementationOnce(async (_path, _params, src) => {
      expect((src as { onRollupTelemetry?: unknown }).onRollupTelemetry).toBeUndefined();
      return { ok: true };
    });
    host.onmessage!({
      data: {
        id: 11,
        type: "rollup",
        path: "/api/assets/aggregates",
        params: {},
        serviceId: "svc-1",
        cacheScope: "scope-1",
      },
    });
    await vi.waitFor(() => expect(host.postMessage).toHaveBeenCalledTimes(1));
    expect(host.postMessage.mock.calls[0][0]).toEqual({
      id: 11,
      type: "rollupResult",
      result: { ok: true },
    });
  });

  it("aggregates rejectedCounts and rejectedKinds across multiple rollupTelemetry samples", async () => {
    await import("./engine.worker");
    const firstCounts = { asset_recipe: 1, ignored_zero: 0 };
    const firstKinds = { hour: 1 };
    answerFromRollup.mockImplementationOnce(async (_path, _params, src) => {
      const record = (src as { onRollupTelemetry?: (t: unknown) => void }).onRollupTelemetry;
      record?.({
        planMs: 1.0,
        cacheLookupMs: 0.2,
        fetchWaitMs: 3.0,
        decodeMs: 1.5,
        mergeMs: 0.3,
        replanCount: 1,
        rejectedCount: 1,
        rejectedReason: "asset_recipe",
        rejectedCounts: firstCounts,
        rejectedKinds: firstKinds,
      });
      record?.({
        planMs: 0.5,
        cacheLookupMs: 0.1,
        fetchWaitMs: 2.0,
        decodeMs: 0.5,
        mergeMs: 0.2,
        replanCount: 1,
        rejectedCount: 3,
        rejectedReason: "source_coverage",
        rejectedCounts: { asset_recipe: 2, asset_status_recipe: 1, bad_neg: -2 },
        rejectedKinds: { hour: 2, open: 1 },
      });
      return { ok: true };
    });
    host.onmessage!({
      data: {
        id: 12,
        type: "rollup",
        path: "/api/assets/aggregates",
        params: {},
        serviceId: "svc-1",
        cacheScope: "scope-1",
        reportTelemetry: true,
      },
    });
    await vi.waitFor(() => expect(host.postMessage).toHaveBeenCalledTimes(2));
    expect(host.postMessage.mock.calls[0][0]).toEqual({
      id: 12,
      type: "rollupTelemetry",
      telemetry: {
        planMs: 1.5,
        cacheLookupMs: 0.3,
        fetchWaitMs: 5.0,
        decodeMs: 2.0,
        mergeMs: 0.5,
        replanCount: 2,
        rejectedCount: 4,
        rejectedReason: "asset_recipe",
        rejectedCounts: { asset_recipe: 3, asset_status_recipe: 1 },
        rejectedKinds: { hour: 3, open: 1 },
      },
    });
    expect(firstCounts).toEqual({ asset_recipe: 1, ignored_zero: 0 });
    expect(firstKinds).toEqual({ hour: 1 });
  });

  it("awaits drainPendingStores before posting rollup, run, and search results", async () => {
    let releaseDrain!: () => void;
    let drainGate = new Promise<void>((resolve) => {
      releaseDrain = resolve;
    });
    const drainPendingStores = vi.fn(() => drainGate);
    browserSource.mockImplementation((_base: string, _opts: unknown, limits: { cacheScope?: string }) => {
      const source = {
        cacheScope: limits?.cacheScope,
        fetchJson: vi.fn(),
        withOptions: () => source,
        clearMemoryCache,
        drainPendingStores,
      };
      return source;
    });
    const { searchFieldValues } = await import("./engine");
    vi.mocked(searchFieldValues).mockResolvedValue([{ value: "ok", count: 1 }]);
    await import("./engine.worker");

    for (const [msg, expected] of [
      [
        { id: 21, type: "rollup", path: "/api/origin/aggregates", params: {}, serviceId: "svc-1", cacheScope: "s" },
        { id: 21, type: "rollupResult", result: { ok: true } },
      ],
      [
        { id: 22, type: "run", options: { serviceId: "svc-1" }, cacheScope: "s" },
        { id: 22, type: "result", result: { ok: true } },
      ],
      [
        { id: 23, type: "search", options: { serviceId: "svc-1" }, cacheScope: "s" },
        { id: 23, type: "searchResult", result: [{ value: "ok", count: 1 }] },
      ],
    ] as const) {
      host.postMessage.mockClear();
      drainPendingStores.mockClear();
      drainGate = new Promise<void>((resolve) => {
        releaseDrain = resolve;
      });
      host.onmessage!({ data: msg });
      await vi.waitFor(() => expect(drainPendingStores).toHaveBeenCalledTimes(1));
      expect(host.postMessage).not.toHaveBeenCalled();
      releaseDrain();
      await vi.waitFor(() => expect(host.postMessage).toHaveBeenCalledWith(expected));
    }
  });

  it("posts rawManifests collected via onRawManifest before rollupResult", async () => {
    await import("./engine.worker");
    const entry = {
      from: "2026-11-05T00:00:00.000Z",
      to: "2026-11-06T00:00:00.000Z",
      manifest: { files: [], complete: true, catalogGeneration: 7 },
    };
    answerFromRollup.mockImplementationOnce(async (_path, _params, _src, _signal, options?: { onRawManifest?: (e: typeof entry) => void }) => {
      options?.onRawManifest?.(entry);
      return { ok: true };
    });
    host.onmessage!({
      data: {
        id: 30,
        type: "rollup",
        path: "/api/insights/rollup",
        params: {},
        serviceId: "svc-1",
        cacheScope: "s",
      },
    });
    await vi.waitFor(() => expect(host.postMessage).toHaveBeenCalledTimes(2));
    expect(host.postMessage.mock.calls[0][0]).toEqual({
      id: 30,
      type: "rawManifests",
      manifests: [entry],
    });
    expect(host.postMessage.mock.calls[1][0]).toEqual({
      id: 30,
      type: "rollupResult",
      result: { ok: true },
    });
  });

  it("seeds catalog recent cache from rollupManifest.rawManifests before answering when generation meets requirement", async () => {
    const {
      clearCatalogManifests,
      fetchCatalogManifest,
      observeCatalogCommit,
    } = await import("./catalog-manifest");
    clearCatalogManifests();
    await import("./engine.worker");
    const pageScope = JSON.stringify(["session-seed", "user-1"]);
    const leading = {
      from: "2026-12-29T04:38:00.000Z",
      to: "2026-12-29T05:00:00.000Z",
      manifest: { files: [], complete: true, catalogGeneration: 11 },
    };
    const loadSnapshot = vi.fn(async () => ({
      files: [],
      complete: true,
      catalogGeneration: 12,
    }));

    host.onmessage!({
      data: {
        id: 40,
        type: "catalogChanged",
        cacheScope: pageScope,
        serviceId: "svc-seed",
        event: { type: "ready", generation: 11 },
      },
    });
    await vi.waitFor(() => expect(observeManifestCommit).toHaveBeenCalledTimes(1));

    let seededResult: unknown;
    let staleSeedResult: unknown;
    answerFromRollup.mockImplementationOnce(async (_path, _params, source) => {
      const src = source as { fetchJson: Parameters<typeof fetchCatalogManifest>[0] };
      observeCatalogCommit(src.fetchJson, { type: "ready", generation: 11 });
      seededResult = await fetchCatalogManifest(
        src.fetchJson,
        leading.from,
        leading.to,
        undefined,
        undefined,
        "raw",
        false,
        loadSnapshot,
      );
      return { ok: true };
    });

    host.onmessage!({
      data: {
        id: 41,
        type: "rollup",
        path: "/api/network-health",
        params: { sections: ["shielding_analysis"] },
        serviceId: "svc-seed",
        cacheScope: pageScope,
        rollupManifest: {
          raw: { files: [], complete: true },
          summaries: { files: [], complete: true },
          summaryFirst: true,
          rawManifests: [leading],
        },
      },
    });
    await vi.waitFor(() =>
      expect(host.postMessage).toHaveBeenCalledWith({
        id: 41,
        type: "rollupResult",
        result: { ok: true },
      }),
    );
    expect(loadSnapshot).not.toHaveBeenCalled();
    expect(seededResult).toEqual(leading.manifest);

    // A stale rawManifest behind the worker's required generation must not be seeded.
    clearCatalogManifests();
    answerFromRollup.mockImplementationOnce(async (_path, _params, source) => {
      const src = source as { fetchJson: Parameters<typeof fetchCatalogManifest>[0] };
      observeCatalogCommit(src.fetchJson, { type: "ready", generation: 12 });
      staleSeedResult = await fetchCatalogManifest(
        src.fetchJson,
        leading.from,
        leading.to,
        undefined,
        undefined,
        "raw",
        false,
        loadSnapshot,
      );
      return { ok: true };
    });
    host.onmessage!({
      data: {
        id: 42,
        type: "rollup",
        path: "/api/network-health",
        params: { sections: ["shielding_analysis"] },
        serviceId: "svc-seed",
        cacheScope: pageScope,
        rollupManifest: {
          raw: { files: [], complete: true },
          summaries: { files: [], complete: true },
          summaryFirst: true,
          rawManifests: [leading],
        },
      },
    });
    await vi.waitFor(() =>
      expect(host.postMessage).toHaveBeenCalledWith({
        id: 42,
        type: "rollupResult",
        result: { ok: true },
      }),
    );
    expect(loadSnapshot).toHaveBeenCalledTimes(1);
    expect(staleSeedResult).toEqual({ files: [], complete: true, catalogGeneration: 12 });
  });
});
