import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  clearManifestCache,
  fetchManifest,
  invalidateManifestCache,
  invalidateManifestRecent,
  observeManifestCommit,
  type ManifestFile,
} from "./manifest";
import {
  accountManifestPage,
  drainCatalogManifestStore,
  MAX_IDENTITIES,
  MAX_MANIFEST_BYTES,
  ManifestRequestError,
  SNAPSHOT_REUSE_MS,
  type ManifestBudget,
} from "./catalog-manifest";
import { manifestSnapshotUrl, persistManifestSnapshot } from "./manifest-store";

const H = 3_600_000;
const T0 = Date.parse("2026-01-10T00:00:00Z");
const iso = (ms: number) => new Date(ms).toISOString();

function file(startMs: number, minutes = 1): ManifestFile {
  return {
    key: `f-${startMs}`,
    start: iso(startMs),
    end: iso(startMs + minutes * 60_000),
    size: 10,
    rows: 1,
  };
}

function fakeManifestCacheStorage() {
  const entries = new Map<string, Response>();
  const cache = {
    match: vi.fn(async (url: string) => entries.get(url)?.clone()),
    put: vi.fn(async (url: string, value: Response) => {
      entries.set(url, value.clone());
    }),
    delete: vi.fn(async (url: string) => entries.delete(url)),
  } as unknown as Cache;
  const storage = {
    open: vi.fn(async () => cache),
    delete: vi.fn(async () => true),
  };
  vi.stubGlobal("caches", storage);
  return { cache, entries, storage };
}

function server(state: {
  files: ManifestFile[];
  gen: number;
  before: number;
  from?: number;
}) {
  const calls: string[] = [];
  const fetchJson = vi.fn(async (url: string) => {
    const params = new URL(url, "http://x").searchParams;
    const from = Date.parse(params.get("from")!);
    const to = Date.parse(params.get("to")!);
    calls.push(params.get("from")!);
    return {
      files: state.files.filter(
        (f) => Date.parse(f.end) > from && Date.parse(f.start) < to,
      ),
      next_cursor: null,
      complete: true,
      cache: {
        gen: state.gen,
        from: iso(state.from ?? T0 - 30 * 24 * H),
        before: iso(state.before),
      },
    };
  });
  return { fetchJson, calls };
}

const keys = (files: ManifestFile[]) => files.map((f) => f.key).sort();

describe("closed-hour manifest cache", () => {
  beforeEach(() => {
    clearManifestCache();
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(T0 + 6 * H);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it.each([
    { initial: undefined, target: true, generation: 8, expected: 8 },
    { initial: 7, target: true, generation: 8, expected: 8 },
    { initial: 7, target: true, generation: 7, expected: 7 },
    { initial: 7, target: false, generation: 8, expected: 7 },
  ])("rechecks the handoff floor after hydration ($initial → $generation, same scope=$target)", async ({ initial, target, generation, expected }) => {
    const { cache } = fakeManifestCacheStorage();
    await drainCatalogManifestStore();
    const scope = JSON.stringify(["handoff-floor", initial, target, generation]);
    const cacheKey = JSON.stringify([scope, "request", "raw", true]);
    const from = iso(T0);
    const to = iso(T0 + H);
    const oldFile = file(T0);
    const freshFile = file(T0 + H / 2);
    await persistManifestSnapshot(cacheKey, {
      from, to, generation: 7,
      manifest: {
        files: [oldFile], complete: true, catalogGeneration: 7,
        summaryFiles: [], summaryRange: { from, to },
      },
    });
    const fetchJson = Object.assign(vi.fn(async () => ({
      files: [oldFile, freshFile], complete: true, catalog_generation: 8,
      next_cursor: null,
    })), { manifestCacheScope: () => scope });
    if (initial !== undefined)
      observeManifestCommit(fetchJson, { type: "ready", generation: initial });
    let release!: () => void;
    let started!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const reading = new Promise<void>((resolve) => { started = resolve; });
    const originalMatch = cache.match.bind(cache);
    cache.match = vi.fn(async (url: string) => {
      const saved = await originalMatch(url);
      if (url === manifestSnapshotUrl(cacheKey)) {
        started();
        await waiting;
      }
      return saved;
    }) as unknown as Cache["match"];
    const pending = fetchManifest(fetchJson, from, to);
    await reading;
    try {
      const observer = target ? fetchJson : Object.assign(
        vi.fn(), { manifestCacheScope: () => `${scope}:other` },
      );
      observeManifestCommit(observer, { type: "commit", generation });
    } finally {
      release();
    }
    const manifest = await pending;
    expect(manifest.catalogGeneration).toBe(expected);
    expect(manifest.files).toEqual(expected === 8 ? [oldFile, freshFile] : [oldFile]);
    expect(fetchJson).toHaveBeenCalledTimes(expected === 8 ? 1 : 0);
  });

  it.each([
    { summaries: false, narrowed: false, advanced: true },
    { summaries: true, narrowed: false, advanced: true },
    { summaries: true, narrowed: true, advanced: true },
    { summaries: false, narrowed: false, advanced: false },
  ])("enforces each joined caller's floor during persistence ($summaries, $narrowed, $advanced)", async ({ summaries, narrowed, advanced }) => {
    const { cache } = fakeManifestCacheStorage();
    await drainCatalogManifestStore();
    const scope = JSON.stringify(["persisted-flight-floor", summaries, narrowed, advanced]);
    const cacheKey = JSON.stringify([scope, "request", "raw", summaries]);
    const original = file(T0 + H / 2);
    let release!: () => void;
    let started!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const persisting = new Promise<void>((resolve) => { started = resolve; });
    const originalPut = cache.put.bind(cache);
    let held = false;
    cache.put = vi.fn(async (url: string, value: Response) => {
      if (!held && url === manifestSnapshotUrl(cacheKey)) {
        held = true;
        started();
        await waiting;
      }
      return originalPut(url, value);
    }) as unknown as Cache["put"];
    const fetchJson = Object.assign(vi.fn(async (url: string) => {
      const params = new URL(url, "http://local").searchParams;
      return {
        files: [original], complete: true, next_cursor: null, catalog_generation: 7,
        ...(params.get("summaries") === "1" ? { summary_files: [] } : {}),
        ...(params.has("since_generation") ? {
          base_generation: Number(params.get("since_generation")), changes: [], summary_partitions: [],
        } : {}),
      };
    }), { manifestCacheScope: () => scope });
    observeManifestCommit(fetchJson, { type: "ready", generation: 7 });
    const old = fetchManifest(
      fetchJson, iso(T0), iso(T0 + H), undefined, undefined, undefined, summaries,
    );
    await persisting;
    observeManifestCommit(fetchJson, { type: "commit", generation: advanced ? 8 : 7 });
    const from = iso(T0 + (narrowed ? H / 4 : 0));
    const to = iso(T0 + (narrowed ? 3 * H / 4 : H));
    const newer = [
      fetchManifest(fetchJson, from, to),
      fetchManifest(fetchJson, from, to),
    ];
    const results = Promise.allSettled([old, ...newer]);
    release();
    const [oldResult, ...joined] = await results;
    expect(oldResult).toMatchObject({
      status: "fulfilled", value: { files: [original], catalogGeneration: 7 },
    });
    for (const result of joined) {
      expect(result).toMatchObject(advanced
        ? { status: "rejected", reason: { status: 503, code: "catalog_head_behind" } }
        : { status: "fulfilled", value: { files: [original], catalogGeneration: 7 } });
    }
    expect(fetchJson).toHaveBeenCalledTimes(advanced ? 3 : 1);
  });

  it.each([
    { narrowed: false, headBehind: true },
    { narrowed: true, headBehind: true },
    { narrowed: false, headBehind: false },
    { narrowed: true, headBehind: false },
  ])("keeps a failed owner's catalog floor terminal across summaries sharing ($narrowed, $headBehind)", async ({ narrowed, headBehind }) => {
    await drainCatalogManifestStore();
    const fresh = file(T0 + H + H / 2);
    let release!: () => void;
    let started!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const listing = new Promise<void>((resolve) => { started = resolve; });
    let calls = 0;
    const fetchJson = Object.assign(vi.fn(async () => {
      const request = ++calls;
      if (request === 1) {
        started();
        await waiting;
        if (!headBehind)
          throw new ManifestRequestError(503, "catalog_discovery_unavailable");
      }
      return {
        files: [fresh], summary_files: [], next_cursor: null, complete: true,
        catalog_generation: headBehind ? 7 : request === 1 ? 7 : 8,
      };
    }), { manifestCacheScope: () => JSON.stringify(["failed-owner-floor", narrowed, headBehind]) });
    observeManifestCommit(fetchJson, { type: "ready", generation: 8 });
    const owner = fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H), undefined, undefined, undefined, true);
    await listing;
    const raw = fetchManifest(fetchJson, iso(T0 + (narrowed ? H : 0)), iso(T0 + 2 * H));
    const results = Promise.allSettled([owner, raw]);
    release();
    const [ownerResult, rawResult] = await results;
    expect(ownerResult).toMatchObject({
      status: "rejected",
      reason: { status: 503, code: headBehind ? "catalog_head_behind" : "catalog_discovery_unavailable" },
    });
    expect(rawResult).toMatchObject(headBehind
      ? { status: "rejected", reason: { status: 503, code: "catalog_head_behind" } }
      : { status: "fulfilled", value: { files: [fresh], catalogGeneration: 8 } });
    expect(fetchJson).toHaveBeenCalledTimes(headBehind ? 3 : 2);
  });

  it("falls back when a covering listing lacks summaries before checking its generation", async () => {
    fakeManifestCacheStorage();
    await drainCatalogManifestStore();
    const scope = "covering-missing-summaries-floor";
    const original = file(T0 + H / 2);
    const fresh = file(T0 + H / 2 + 60_000);
    const summary = { ...original, key: "fresh-summary", kind: "hour" as const };
    let release!: () => void;
    let started!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const persisting = new Promise<void>((resolve) => { started = resolve; });
    vi.stubGlobal("navigator", {
      storage: {
        estimate: async () => {
          started();
          await waiting;
          return {};
        },
      },
    });
    const fetchJson = Object.assign(
      vi.fn()
        .mockResolvedValueOnce({
          files: [original], complete: true, next_cursor: null, catalog_generation: 7,
        })
        .mockResolvedValue({
          files: [original, fresh], summary_files: [summary],
          complete: true, next_cursor: null, catalog_generation: 8,
        }),
      { manifestCacheScope: () => scope },
    );
    observeManifestCommit(fetchJson, { type: "ready", generation: 7 });
    const old = fetchManifest(
      fetchJson, iso(T0), iso(T0 + H), undefined, undefined, undefined, true,
    );
    await persisting;
    observeManifestCommit(fetchJson, { type: "commit", generation: 8 });
    const newer = [0, 1].map(() => fetchManifest(
      fetchJson, iso(T0 + H / 4), iso(T0 + 3 * H / 4),
      undefined, undefined, undefined, true,
    ));
    const results = Promise.allSettled([old, ...newer]);
    release();
    const [oldResult, ...joined] = await results;
    expect(oldResult).toMatchObject({
      status: "fulfilled", value: { files: [original], catalogGeneration: 7 },
    });
    for (const result of joined) {
      expect(result).toMatchObject({
        status: "fulfilled",
        value: { files: [original, fresh], summaryFiles: [summary], catalogGeneration: 8 },
      });
    }
    expect(fetchJson).toHaveBeenCalledTimes(2);
  });

  it.each(["commit", "recent"] as const)("does not join discovery started before a %s invalidation", async (event) => {
    let release!: () => void;
    let started!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    const reading = new Promise<void>((resolve) => { started = resolve; });
    let calls = 0;
    const fetchJson = vi.fn(async () => {
      const current = ++calls;
      if (current === 1) {
        started();
        await waiting;
      }
      return {
        files: [file(T0 + (current === 1 ? 0 : H))],
        catalog_generation: current === 1 ? 7 : 8,
        complete: true, next_cursor: null,
      };
    });
    const before = fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H)).then(
      (manifest) => manifest, (error: unknown) => error,
    );
    await reading;
    if (event === "commit") observeManifestCommit(fetchJson, { type: "commit", generation: 8 });
    else invalidateManifestRecent();
    const current = fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    try {
      await expect(current).resolves.toMatchObject({ catalogGeneration: 8, files: [file(T0 + H)] });
    } finally {
      release();
    }
    const old = await before;
    if (event === "commit") expect(old).toMatchObject({ catalogGeneration: 8 });
    else expect(old).toMatchObject({ catalogGeneration: 7 });
    await expect(fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H)))
      .resolves.toMatchObject({ catalogGeneration: 8 });
    expect(fetchJson).toHaveBeenCalledTimes(event === "commit" ? 3 : 2);
  });

  it("does not restore an older delta base when pre-refresh discovery finishes last", async () => {
    const fresh = file(T0 + H / 2);
    let release!: (value: object) => void;
    const fetchJson = vi.fn()
      .mockImplementationOnce(() => new Promise<object>((resolve) => { release = resolve; }))
      .mockResolvedValueOnce({ files: [fresh], next_cursor: null, complete: true, catalog_generation: 7 })
      .mockResolvedValueOnce({
        base_generation: 7, catalog_generation: 7, files: [], changes: [],
        summary_partitions: [], next_cursor: null, complete: true,
      });
    const read = () => fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    const old = read();
    await vi.waitFor(() => expect(fetchJson).toHaveBeenCalledTimes(1));
    invalidateManifestRecent();
    await expect(read()).resolves.toMatchObject({ files: [fresh] });
    release({ files: [file(T0)], next_cursor: null, complete: true, catalog_generation: 7 });
    await expect(old).resolves.toMatchObject({ files: [file(T0)] });
    invalidateManifestRecent();
    await expect(read()).resolves.toMatchObject({ files: [fresh] });
    expect(fetchJson).toHaveBeenCalledTimes(3);
  });

  it("coalesces discovery after concurrent cross-thread handoff misses", async () => {
    fakeManifestCacheStorage();
    await drainCatalogManifestStore();
    const fetchJson = vi.fn(async () => ({
      files: [file(T0)], next_cursor: null, complete: true, catalog_generation: 7,
    }));
    const read = () => fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    const listings = await Promise.all([read(), read()]);
    expect(listings.map(({ files }) => files)).toEqual([[file(T0)], [file(T0)]]);
    expect(fetchJson).toHaveBeenCalledTimes(1);
  });

  it("hydrates a complete persisted range and uses a delta instead of re-listing", async () => {
    fakeManifestCacheStorage();
    const original = file(T0);
    const entered = file(T0 + 2 * H);
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (!params.has("since_generation")) {
          return {
            files: [original],
            next_cursor: null,
            complete: true,
            catalog_generation: 7,
          };
        }
        expect(params.get("since_generation")).toBe("7");
        expect(params.get("previous_from")).toBe(iso(T0));
        expect(params.get("previous_to")).toBe(iso(T0 + 2 * H));
        return {
          files: [entered],
          changes: [],
          summary_partitions: [],
          base_generation: 7,
          catalog_generation: 8,
          next_cursor: null,
          complete: true,
        };
      }),
      {
        manifestCacheScope: () => '["session","service"]',
      },
    );

    await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    vi.resetModules();
    const { fetchManifest: fetchAfterReload } = await import("./manifest");
    calls.length = 0;
    const result = await fetchAfterReload(
      fetchJson,
      iso(T0 + 60_000),
      iso(T0 + 2 * H + 60_000),
    );
    expect(calls).toHaveLength(1);
    expect(calls[0].get("since_generation")).toBe("7");
    expect(keys(result.files)).toEqual(keys([entered]));
  });

  it("hydrates a persisted listing with summaries and keeps them through a summaries delta", async () => {
    fakeManifestCacheStorage();
    const original = file(T0);
    const entered = file(T0 + 2 * H);
    const summary = { ...file(T0, 60), key: "summary-hour", kind: "hour" as const };
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        expect(params.get("summaries")).toBe("1");
        if (!params.has("since_generation")) {
          return {
            files: [original],
            summary_files: [summary],
            next_cursor: null,
            complete: true,
            catalog_generation: 7,
          };
        }
        return {
          files: [entered],
          summary_files: [],
          changes: [],
          summary_partitions: [],
          base_generation: 7,
          catalog_generation: 8,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => '["session","service"]' },
    );
    const range = [iso(T0), iso(T0 + 3 * H)] as const;

    await fetchManifest(fetchJson, ...range, undefined, undefined, undefined, true);
    vi.resetModules();
    const { fetchManifest: fetchAfterReload } = await import("./manifest");
    calls.length = 0;
    const result = await fetchAfterReload(
      fetchJson,
      ...range,
      undefined,
      undefined,
      undefined,
      true,
    );
    expect(calls).toHaveLength(1);
    expect(calls[0].get("since_generation")).toBe("7");
    expect(keys(result.files)).toEqual(keys([original, entered]));
    expect(result.summaryFiles).toEqual([summary]);
  });

  it("replaces a day's windows with an open-hour bundle and its uncovered windows through a summaries delta and reload", async () => {
    fakeManifestCacheStorage();
    const raw = file(T0);
    const window = (minute: number) => ({
      ...file(T0 + minute * 60_000, 5),
      key: `processed/summary/request/w-${minute}.parquet`,
      kind: "window" as const,
    });
    const [w0, w5, w10] = [window(0), window(5), window(10)];
    const bundle = {
      ...file(T0, 10),
      key: "processed/summary_bundle/request/year=2026/month=01/day=10/open_bundle=00-1-c2-n2-h0.parquet",
      kind: "hour" as const,
      sources: 2,
    };
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (!params.has("since_generation")) {
          return {
            files: [raw],
            summary_files: [w0, w5, w10],
            next_cursor: null,
            complete: true,
            catalog_generation: 7,
          };
        }
        const base = Number(params.get("since_generation"));
        return {
          files: [],
          summary_files: base === 7 ? [bundle, w10] : [],
          changes: [],
          summary_partitions:
            base === 7 ? [{ from: iso(T0), to: iso(T0 + 24 * H) }] : [],
          base_generation: base,
          catalog_generation: 8,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => '["session","service"]' },
    );
    const range = [iso(T0), iso(T0 + 3 * H)] as const;
    const list = (fetch: typeof fetchManifest) =>
      fetch(fetchJson, ...range, undefined, undefined, undefined, true);

    await list(fetchManifest);
    for (const since of ["7", "8"]) {
      vi.resetModules();
      const { fetchManifest: fetchAfterReload } = await import("./manifest");
      calls.length = 0;
      const result = await list(fetchAfterReload);
      expect(calls.map((c) => c.get("since_generation"))).toEqual([since]);
      expect(keys(result.summaryFiles!)).toEqual(keys([bundle, w10]));
    }
  });

  it("re-lists instead of replaying a summaries delta onto a listing that omitted summaries", async () => {
    const calls: URLSearchParams[] = [];
    const summary = { ...file(T0, 60), key: "summary-hour", kind: "hour" as const };
    const fetchJson = vi.fn(async (input: string) => {
      const params = new URL(input, "http://x").searchParams;
      calls.push(params);
      return {
        files: [file(T0)],
        ...(calls.length > 1 ? { summary_files: [summary] } : {}),
        next_cursor: null,
        complete: true,
        catalog_generation: 7,
      };
    });
    const args = [fetchJson, iso(T0), iso(T0 + 3 * H), undefined, undefined, undefined, true] as const;

    expect((await fetchManifest(...args)).summaryFiles).toBeUndefined();
    vi.setSystemTime(T0 + 6 * H + SNAPSHOT_REUSE_MS + 1);
    const result = await fetchManifest(...args);
    expect(calls).toHaveLength(2);
    expect(calls[1].has("since_generation")).toBe(false);
    expect(result.summaryFiles).toEqual([summary]);
  });

  it("clears persisted snapshots on an explicit manifest cache clear", async () => {
    const { storage } = fakeManifestCacheStorage();
    const state = { files: [file(T0)], gen: 1, before: T0 };
    const { fetchJson, calls } = server(state);

    await fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    clearManifestCache();
    await fetchManifest(fetchJson, iso(T0), iso(T0 + H));

    expect(storage.delete).toHaveBeenCalled();
    expect(calls).toEqual([iso(T0), iso(T0)]);
  });

  it("waits to invalidate only its raw persisted scope on resync", async () => {
    const { cache, entries } = fakeManifestCacheStorage();
    const scope = '["persisted-resync-scope","service"]';
    const cacheKey = JSON.stringify([scope, "request", "raw", false]);
    const otherScopeKey = JSON.stringify([
      '["persisted-resync-other","service"]',
      "request",
      "raw",
      false,
    ]);
    const stale = {
      from: iso(T0),
      to: iso(T0 + 2 * H),
      generation: 7,
      manifest: {
        files: [file(T0)],
        complete: true,
        catalogGeneration: 7,
      },
    };
    await persistManifestSnapshot(cacheKey, stale);
    await persistManifestSnapshot(otherScopeKey, stale);

    let releaseDelete = () => {};
    const deletion = new Promise<void>((resolve) => {
      releaseDelete = resolve;
    });
    const originalDelete = entries.delete.bind(entries);
    cache.delete = vi.fn(async (url: string) => {
      await deletion;
      return originalDelete(url);
    }) as unknown as Cache["delete"];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        expect(params.has("since_generation")).toBe(false);
        return {
          files: [file(T0), file(T0 + H)],
          next_cursor: null,
          complete: true,
          catalog_generation: 9,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    observeManifestCommit(fetchJson, { type: "resync", generation: 9 });
    const fetching = fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    await Promise.resolve();
    expect(fetchJson).not.toHaveBeenCalled();

    releaseDelete();
    await expect(fetching).resolves.toMatchObject({ catalogGeneration: 9 });
    expect(cache.delete).toHaveBeenCalledWith(manifestSnapshotUrl(cacheKey));
    expect(entries.has(manifestSnapshotUrl(otherScopeKey))).toBe(true);
  });

  it("drains overlapping resync invalidations before fetching", async () => {
    const { cache } = fakeManifestCacheStorage();
    const releases: Array<() => void> = [];
    const starts: Array<() => void> = [];
    const scope = '["overlapping-resync","service"]';
    cache.delete = vi.fn((url: string) =>
      decodeURIComponent(url).includes(',true]')
        ? Promise.resolve(true)
        : new Promise<boolean>((resolve) => {
            releases.push(() => resolve(true));
            starts.shift()?.();
          }),
    ) as unknown as Cache["delete"];
    const fetchJson = Object.assign(
      vi.fn(async () => ({
        files: [file(T0)],
        next_cursor: null,
        complete: true,
        catalog_generation: 9,
      })),
      { manifestCacheScope: () => scope },
    );

    observeManifestCommit(fetchJson, { type: "resync", generation: 8 });
    const firstStarted = new Promise<void>((resolve) => starts.push(resolve));
    const fetching = fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    await firstStarted;
    observeManifestCommit(fetchJson, { type: "resync", generation: 9 });
    releases.shift()!();
    const secondStarted = new Promise<void>((resolve) => starts.push(resolve));
    await secondStarted;
    await Promise.resolve();
    await Promise.resolve();
    expect(fetchJson).not.toHaveBeenCalled();

    releases.shift()!();
    await expect(fetching).resolves.toMatchObject({ catalogGeneration: 9 });
    expect(cache.delete).toHaveBeenCalledTimes(4);
  });

  it("does not reuse a recent listing after an equal-generation resync", async () => {
    let listings = 0;
    const fetchJson = Object.assign(
      vi.fn(async () => {
        listings++;
        return {
          files: [file(T0 + listings * 60_000)],
          next_cursor: null,
          complete: true,
          catalog_generation: 7,
        };
      }),
      { manifestCacheScope: () => '["equal-resync-recent","service"]' },
    );

    await fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    observeManifestCommit(fetchJson, { type: "resync", generation: 7 });
    const result = await fetchManifest(fetchJson, iso(T0), iso(T0 + H));

    expect(listings).toBe(2);
    expect(result.files[0].key).toBe(file(T0 + 2 * 60_000).key);
  });

  it("does not join an in-flight listing after an equal-generation resync", async () => {
    const resolvers: Array<(manifest: object) => void> = [];
    const fetchJson = Object.assign(
      vi.fn(
        (_url: string) =>
          new Promise<object>((resolve) => {
            resolvers.push(resolve);
          }),
      ),
      { manifestCacheScope: () => '["equal-resync-flight","service"]' },
    );
    const first = fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    await vi.waitFor(() => expect(fetchJson).toHaveBeenCalledTimes(1));

    observeManifestCommit(fetchJson, { type: "resync", generation: 7 });
    const second = fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    await vi.waitFor(() => expect(fetchJson).toHaveBeenCalledTimes(2));

    resolvers[1]({
      files: [file(T0 + H / 2)],
      next_cursor: null,
      complete: true,
      catalog_generation: 7,
      cache: { gen: 7, from: iso(T0), before: iso(T0 + H) },
    });
    await expect(second).resolves.toMatchObject({ catalogGeneration: 7 });

    resolvers[0]({
      files: [file(T0)],
      next_cursor: null,
      complete: true,
      catalog_generation: 7,
      cache: { gen: 7, from: iso(T0), before: iso(T0 + H) },
    });
    await expect(first).rejects.toThrow("cache identity changed");

    const wider = fetchManifest(fetchJson, iso(T0), iso(T0 + 8 * H));
    await vi.waitFor(() => expect(fetchJson).toHaveBeenCalledTimes(3));
    const from = new URL(fetchJson.mock.calls[2][0], "http://x").searchParams.get("from");
    resolvers[2]({
      files: from === iso(T0 + H) ? [] : [file(T0 + H / 2)],
      next_cursor: null, complete: true, catalog_generation: 7,
      cache: { gen: 7, from: iso(T0), before: iso(T0 + H) },
    });
    await expect(wider).resolves.toMatchObject({ files: [file(T0 + H / 2)] });
  });

  it("aborts every concurrently active catalog identity on a full clear", async () => {
    const requests: Array<{ signal: AbortSignal; release: () => void }> = [];
    let cleared = false;
    const fetcher = (service: string) => Object.assign(
      vi.fn((_url: string, signal?: AbortSignal) => new Promise<object>((resolve, reject) => {
        if (cleared) {
          reject(new Error("Discovery restarted after full clear"));
          return;
        }
        signal!.addEventListener("abort", () => reject(signal!.reason), { once: true });
        requests.push({
          signal: signal!,
          release: () => resolve({ files: [], next_cursor: null, complete: true, catalog_generation: 8 }),
        });
      })),
      { manifestCacheScope: () => service },
    );
    const serviceA = fetcher("active-identities-a");
    const serviceB = fetcher("active-identities-b");
    const pending: Array<Promise<unknown>> = [];
    const read = (fetchJson: typeof serviceA) => {
      pending.push(fetchManifest(fetchJson, iso(T0), iso(T0 + H)).catch((error: unknown) => error));
    };
    read(serviceA);
    await vi.waitFor(() => expect(requests).toHaveLength(1));
    observeManifestCommit(serviceA, { type: "commit", generation: 8 });
    read(serviceA);
    read(serviceA);
    read(serviceB);
    await vi.waitFor(() => expect(requests).toHaveLength(3));
    const outcomes: unknown[] = [];
    try {
      cleared = true;
      clearManifestCache();
      expect(requests.map(({ signal }) => signal.aborted)).toEqual([true, true, true]);
      expect(serviceA).toHaveBeenCalledTimes(2);
      expect(serviceB).toHaveBeenCalledTimes(1);
    } finally {
      for (const request of requests) request.release();
      outcomes.push(...await Promise.all(pending));
    }
    for (const outcome of outcomes) expect(outcome).toMatchObject({ name: "AbortError" });
  });

  it("bypasses persisted hydration when resync deletion fails", async () => {
    const { cache } = fakeManifestCacheStorage();
    const scope = '["persisted-delete-failed","service"]';
    const cacheKey = JSON.stringify([scope, "request", "raw", false]);
    await persistManifestSnapshot(cacheKey, {
      from: iso(T0),
      to: iso(T0 + 2 * H),
      generation: 7,
      manifest: {
        files: [file(T0)],
        complete: true,
        catalogGeneration: 7,
      },
    });
    cache.delete = vi
      .fn()
      .mockRejectedValue(new Error("cache delete unavailable"));
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        expect(params.has("since_generation")).toBe(false);
        return {
          files: [file(T0 + H)],
          next_cursor: null,
          complete: true,
          catalog_generation: 9,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    observeManifestCommit(fetchJson, { type: "resync", generation: 9 });
    const result = await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));

    expect(keys(result.files)).toEqual(keys([file(T0 + H)]));
  });

  it("orders an older persist before resync invalidation", async () => {
    const { cache, entries } = fakeManifestCacheStorage();
    const scope = '["persist-before-resync","service"]';
    const cacheKey = JSON.stringify([scope, "request", "raw", false]);
    const operations: string[] = [];
    let releasePut = () => {};
    const putBlocked = new Promise<void>((resolve) => {
      releasePut = resolve;
    });
    let putStarted = () => {};
    const started = new Promise<void>((resolve) => {
      putStarted = resolve;
    });
    const originalPut = cache.put.bind(cache);
    const originalDelete = cache.delete.bind(cache);
    cache.put = vi.fn(async (url: string, value: Response) => {
      operations.push("put:start");
      putStarted();
      await putBlocked;
      await originalPut(url, value);
      operations.push("put:end");
    }) as unknown as Cache["put"];
    cache.delete = vi.fn(async (url: string) => {
      operations.push("delete");
      return originalDelete(url);
    }) as unknown as Cache["delete"];
    const fetchJson = Object.assign(
      vi.fn(async () => ({
        files: [file(T0)],
        next_cursor: null,
        complete: true,
        catalog_generation: 7,
      })),
      { manifestCacheScope: () => scope },
    );

    const listing = fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    await started;
    observeManifestCommit(fetchJson, { type: "resync", generation: 7 });
    releasePut();

    await expect(listing).rejects.toThrow("cache identity changed");
    expect(operations).toEqual(["put:start", "put:end", "delete", "delete"]);
    expect(entries.has(manifestSnapshotUrl(cacheKey))).toBe(false);
  });

  it("aborts promptly while persistent invalidation is pending", async () => {
    const { cache } = fakeManifestCacheStorage();
    let releaseDelete = () => {};
    const deletion = new Promise<void>((resolve) => {
      releaseDelete = resolve;
    });
    cache.delete = vi.fn(async () => {
      await deletion;
      return true;
    }) as unknown as Cache["delete"];
    const fetchJson = Object.assign(vi.fn(), {
      manifestCacheScope: () => '["abort-invalidation","service"]',
    });
    const owner = new AbortController();

    observeManifestCommit(fetchJson, { type: "resync", generation: 7 });
    const listing = fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + H),
      owner.signal,
    );
    owner.abort();

    await expect(listing).rejects.toMatchObject({ name: "AbortError" });
    expect(fetchJson).not.toHaveBeenCalled();
    releaseDelete();
  });

  it("replaces a stale persisted base after catalog resync", async () => {
    fakeManifestCacheStorage();
    const scope = '["persisted-resync","service"]';
    const cacheKey = JSON.stringify([scope, "request", "raw", false]);
    await persistManifestSnapshot(cacheKey, {
      from: iso(T0),
      to: iso(T0 + 2 * H),
      generation: 7,
      manifest: {
        files: [file(T0)],
        complete: true,
        catalogGeneration: 7,
      },
    });
    let fullLists = 0;
    let deltaLists = 0;
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        if (!params.has("since_generation")) {
          fullLists++;
          return {
            files: [file(T0), file(T0 + H)],
            next_cursor: null,
            complete: true,
            catalog_generation: 9,
          };
        }
        deltaLists++;
        if (deltaLists === 1) {
          throw new ManifestRequestError(409, "catalog_resync_required");
        }
        return {
          files: [],
          changes: [],
          summary_partitions: [],
          base_generation: 9,
          catalog_generation: 9,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    vi.resetModules();
    const { fetchManifest: fetchAfterReload } = await import("./manifest");
    const current = await fetchAfterReload(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(current.catalogGeneration).toBe(9);
    expect(deltaLists).toBe(1);
    expect(fullLists).toBe(1);

    vi.resetModules();
    const { fetchManifest: fetchAfterSecondReload } =
      await import("./manifest");
    await fetchAfterSecondReload(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(deltaLists).toBe(2);
    expect(fullLists).toBe(1);
  });

  it("falls back to a full listing when CacheStorage read rejects", async () => {
    vi.stubGlobal("caches", {
      open: vi
        .fn()
        .mockRejectedValue(new DOMException("denied", "SecurityError")),
    });
    const { fetchJson, calls } = server({
      files: [file(T0)],
      gen: 1,
      before: T0,
    });

    await expect(
      fetchManifest(fetchJson, iso(T0), iso(T0 + H)),
    ).resolves.toBeDefined();
    expect(calls).toEqual([iso(T0)]);
  });

  it("preserves network errors after CacheStorage read rejection", async () => {
    vi.stubGlobal("caches", {
      open: vi
        .fn()
        .mockRejectedValue(new DOMException("denied", "SecurityError")),
    });
    const networkError = new Error("manifest network failed");
    const fetchJson = vi.fn().mockRejectedValue(networkError);

    await expect(fetchManifest(fetchJson, iso(T0), iso(T0 + H))).rejects.toBe(
      networkError,
    );
  });

  it("does not let hydrated delta failures consume snapshot capacity", async () => {
    const { entries } = fakeManifestCacheStorage();
    const original = file(T0);
    const entered = file(T0 + 2 * H);
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (!params.has("since_generation")) {
          return {
            files: [original],
            next_cursor: null,
            complete: true,
            catalog_generation: 7,
          };
        }
        return {
          files: [entered],
          changes: [],
          summary_partitions: [],
          base_generation: 7,
          catalog_generation: 8,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => '["installed","service"]' },
    );

    await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));

    for (let index = 0; index < 8; index++) {
      const scope = `["hydrated-failure-${index}","service"]`;
      await persistManifestSnapshot(
        JSON.stringify([scope, "request", "raw", false]),
        {
          from: iso(T0),
          to: iso(T0 + 2 * H),
          generation: 7,
          manifest: {
            files: [original],
            complete: true,
            catalogGeneration: 7,
          },
        },
      );
      const failing = Object.assign(
        vi.fn(async () => {
          throw new Error("delta failed");
        }),
        { manifestCacheScope: () => scope },
      );
      await expect(
        fetchManifest(failing, iso(T0), iso(T0 + 2 * H)),
      ).rejects.toThrow("delta failed");
    }

    entries.clear();
    const installed = Object.assign(
      vi.fn(async () => ({
        files: [original],
        next_cursor: null,
        complete: true,
        catalog_generation: 7,
      })),
      { manifestCacheScope: () => '["installed-after-failures","service"]' },
    );
    await fetchManifest(installed, iso(T0), iso(T0 + 2 * H));

    calls.length = 0;
    const result = await fetchManifest(
      fetchJson,
      iso(T0 + 60_000),
      iso(T0 + 2 * H + 60_000),
    );

    expect(calls).toHaveLength(1);
    expect(calls[0].get("since_generation")).toBe("7");
    expect(keys(result.files)).toEqual(keys([entered]));
  });

  it("follows empty catalog pages and merges every page's inline summaries", async () => {
    const raw = file(T0);
    const first = { ...file(T0), key: "summary-first" };
    const second = { ...file(T0 + H), key: "summary-second" };
    const fetchJson = vi
      .fn()
      .mockResolvedValueOnce({
        files: [],
        next_cursor: "page-2",
        complete: false,
        catalog_generation: 7,
        summary_files: [first],
      })
      .mockResolvedValueOnce({
        files: [raw],
        next_cursor: "page-3",
        complete: false,
        catalog_generation: 7,
        summary_files: [first, second],
      })
      .mockResolvedValueOnce({
        files: [],
        next_cursor: null,
        complete: true,
        catalog_generation: 7,
        summary_files: [],
      });
    const result = await fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + 2 * H),
      undefined,
      undefined,
      undefined,
      true,
    );
    expect(result.complete).toBe(true);
    expect(result.files).toEqual([raw]);
    expect(result.summaryFiles).toEqual([first, second]);
    expect(fetchJson).toHaveBeenCalledTimes(3);
    for (const [url] of fetchJson.mock.calls) {
      expect(new URL(url, "http://x").searchParams.get("summaries")).toBe("1");
    }
  });

  it("serves a raw-only caller from a concurrent or just-taken listing with summaries", async () => {
    const summary = { ...file(T0, 60), key: "summary-hour", kind: "hour" as const };
    const fetchJson = vi.fn(async () => ({
      files: [file(T0)],
      summary_files: [summary],
      next_cursor: null,
      complete: true,
      catalog_generation: 7,
    }));
    const range = [iso(T0), iso(T0 + 3 * H)] as const;
    const [withSummaries, concurrent] = await Promise.all([
      fetchManifest(fetchJson, ...range, undefined, undefined, undefined, true),
      fetchManifest(fetchJson, ...range),
    ]);
    const after = await fetchManifest(fetchJson, ...range);
    expect(fetchJson).toHaveBeenCalledTimes(1);
    expect(withSummaries.summaryFiles).toEqual([summary]);
    for (const raw of [concurrent, after]) {
      expect(keys(raw.files)).toEqual([file(T0).key]);
      expect(raw.summaryFiles).toBeUndefined();
    }
  });

  it("shares one listing between concurrent callers of the same range", async () => {
    const { fetchJson, calls } = server({
      files: [file(T0)],
      gen: 1,
      before: T0,
    });
    const args = [fetchJson, iso(T0), iso(T0 + H)] as const;
    const results = await Promise.all([
      fetchManifest(...args),
      fetchManifest(...args),
      fetchManifest(...args),
      fetchManifest(...args),
    ]);
    expect(calls).toHaveLength(1);
    for (const result of results)
      expect(keys(result.files)).toEqual(keys(results[0].files));
  });

  function slowServer() {
    let listings = 0;
    let aborted = 0;
    const fetchJson = vi.fn(async (_url: string, signal?: AbortSignal) => {
      listings++;
      await new Promise((resolve) => setTimeout(resolve, 5));
      if (signal?.aborted) {
        aborted++;
        throw Object.assign(new Error("aborted"), { name: "AbortError" });
      }
      return {
        files: [file(T0)],
        next_cursor: null,
        complete: true,
        catalog_generation: 1,
      };
    });
    return { fetchJson, count: () => ({ listings, aborted }) };
  }

  it("keeps the shared listing alive for other callers when its first caller aborts", async () => {
    const owner = new AbortController();
    const { fetchJson, count } = slowServer();
    const first = fetchManifest(fetchJson, iso(T0), iso(T0 + H), owner.signal);
    const second = fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + H),
      new AbortController().signal,
    );
    owner.abort();
    await expect(first).rejects.toMatchObject({ name: "AbortError" });
    expect(keys((await second).files)).toEqual(keys([file(T0)]));
    expect(count()).toEqual({ listings: 1, aborted: 0 });
  });

  it("aborts the shared listing only once every caller has aborted", async () => {
    const a = new AbortController();
    const b = new AbortController();
    const { fetchJson, count } = slowServer();
    const first = fetchManifest(fetchJson, iso(T0), iso(T0 + H), a.signal);
    const second = fetchManifest(fetchJson, iso(T0), iso(T0 + H), b.signal);
    a.abort();
    b.abort();
    await expect(first).rejects.toMatchObject({ name: "AbortError" });
    await expect(second).rejects.toMatchObject({ name: "AbortError" });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(count()).toEqual({ listings: 1, aborted: 1 });
    const third = await fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + H),
      new AbortController().signal,
    );
    expect(keys(third.files)).toEqual(keys([file(T0)]));
    expect(count().listings).toBe(2);
  });

  it("rejects pages from different committed catalog generations", async () => {
    const fetchJson = vi.fn(async (input: string) => {
      const cursor = new URL(input, "http://x").searchParams.get("cursor");
      if (!cursor) {
        return {
          files: [file(T0)],
          next_cursor: "page-2",
          complete: false,
          catalog_generation: 7,
        };
      }
      return {
        files: [file(T0 + H)],
        next_cursor: null,
        complete: true,
        catalog_generation: 8,
      };
    });
    await expect(
      fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H)),
    ).rejects.toThrow("generation changed");
  });

  it("rejects an incomplete terminal page rather than returning an empty success", async () => {
    const fetchJson = vi.fn().mockResolvedValue({
      files: [],
      next_cursor: null,
      complete: false,
      catalog_generation: 7,
    });

    await expect(
      fetchManifest(fetchJson, iso(T0), iso(T0 + H)),
    ).rejects.toThrow("incomplete");
  });

  it("restarts after a paged read timeout without reusing the partial generation", async () => {
    const first = file(T0);
    const second = file(T0 + H);
    let page = 0;
    const fetchJson = vi.fn(async (url: string) => {
      const cursor = new URL(url, "http://x").searchParams.get("cursor");
      page += 1;
      if (page === 1) {
        return {
          files: [first],
          next_cursor: "page-2",
          complete: false,
          catalog_generation: 7,
        };
      }
      if (page === 2)
        throw new DOMException("object read timed out", "TimeoutError");
      expect(cursor).toBeNull();
      return {
        files: [first, second],
        next_cursor: null,
        complete: true,
        catalog_generation: 8,
      };
    });

    await expect(
      fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H)),
    ).rejects.toMatchObject({ name: "TimeoutError" });
    const recovered = await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(keys(recovered.files)).toEqual(keys([first, second]));
    expect(recovered.catalogGeneration).toBe(8);
  });

  it("re-lists only from the end of the closed hours while the generation holds", async () => {
    const state = {
      files: [file(T0), file(T0 + H + 5 * 60_000), file(T0 + 4 * H)],
      gen: 3,
      before: T0 + 3 * H,
    };
    const { fetchJson, calls } = server(state);
    const first = await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    expect(keys(first.files)).toHaveLength(3);

    state.files.push(file(T0 + 4 * H + 30 * 60_000));
    calls.length = 0;
    const second = await fetchManifest(
      fetchJson,
      iso(T0 + 60_000),
      iso(T0 + 5 * H + 60_000),
    );
    expect(calls).toEqual([iso(T0 + 3 * H)]);
    expect(second.complete).toBe(true);
    expect(keys(second.files)).toEqual(keys(state.files.slice(1)));
  });

  it("re-lists everything when a late commit moved the generation", async () => {
    const state = {
      files: [file(T0), file(T0 + 4 * H)],
      gen: 3,
      before: T0 + 3 * H,
    };
    const { fetchJson, calls } = server(state);
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));

    state.files.push(file(T0 + 2 * H));
    state.gen = 4;
    calls.length = 0;
    vi.setSystemTime(Date.now() + SNAPSHOT_REUSE_MS);
    const second = await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    expect(calls).toEqual([iso(T0 + 3 * H), iso(T0)]);
    expect(keys(second.files)).toEqual(keys(state.files));
  });

  it("rediscovers a wholly closed range after a commit notification", async () => {
    const state = { files: [file(T0)], gen: 3, before: T0 + 3 * H };
    const { fetchJson, calls } = server(state);
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    state.files.push(file(T0 + H));
    state.gen++;
    calls.length = 0;
    invalidateManifestCache();
    const current = await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(calls).toEqual([iso(T0)]);
    expect(keys(current.files)).toEqual(keys(state.files));
  });

  it("ignores listings without a hint, other datasets and expired segments", async () => {
    const state = { files: [file(T0)], gen: 1, before: T0 + 3 * H };
    const { fetchJson, calls } = server(state);
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H), undefined, "rum");
    calls.length = 0;
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    expect(calls).toEqual([iso(T0)]);

    vi.setSystemTime(T0 + 8 * H);
    calls.length = 0;
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    expect(calls).toEqual([iso(T0)]);

    clearManifestCache();
    calls.length = 0;
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    expect(calls).toEqual([iso(T0)]);
  });

  it("does not reuse closed hours that retention may have removed since", async () => {
    const state = {
      files: [file(T0), file(T0 + 4 * H)],
      gen: 2,
      before: T0 + 3 * H,
      from: T0,
    };
    const { fetchJson, calls } = server(state);
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    state.from = T0 + H;
    calls.length = 0;
    vi.setSystemTime(Date.now() + SNAPSHOT_REUSE_MS);
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    expect(calls).toEqual([iso(T0 + 3 * H), iso(T0)]);
  });

  it("serves a just-taken snapshot of the same range without another listing", async () => {
    const state = {
      files: [file(T0), file(T0 + 4 * H)],
      gen: 3,
      before: T0 + 3 * H,
    };
    const { fetchJson, calls } = server(state);
    const first = await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H));
    calls.length = 0;
    vi.setSystemTime(Date.now() + SNAPSHOT_REUSE_MS - 1);
    expect(await fetchManifest(fetchJson, iso(T0), iso(T0 + 5 * H))).toEqual(
      first,
    );
    expect(calls).toEqual([]);
    await fetchManifest(fetchJson, iso(T0 + 60_000), iso(T0 + 5 * H + 60_000));
    expect(calls).toEqual([iso(T0 + 3 * H)]);
    calls.length = 0;
    vi.setSystemTime(Date.now() + SNAPSHOT_REUSE_MS);
    await fetchManifest(fetchJson, iso(T0 + 60_000), iso(T0 + 5 * H + 60_000));
    expect(calls).toEqual([iso(T0 + 3 * H)]);
  });

  it("does not serve a young snapshot that a commit notification has moved past", async () => {
    const state = { files: [file(T0)], gen: 3, before: T0 + 3 * H };
    const { fetchJson, calls } = server(state);
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    state.files.push(file(T0 + H));
    state.gen = 4;
    calls.length = 0;
    observeManifestCommit(fetchJson, { type: "commit", generation: 4 });
    const current = await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(calls).not.toEqual([]);
    expect(keys(current.files)).toEqual(keys(state.files));
  });

  it("rejects in-flight discovery whose cache identity changed while waiting on store invalidation", async () => {
    let releaseDelete!: () => void;
    const deleteGate = new Promise<void>((resolve) => {
      releaseDelete = resolve;
    });
    const entries = new Map<string, Response>();
    const cache = {
      match: vi.fn(async (url: string) => entries.get(url)?.clone()),
      put: vi.fn(async (url: string, value: Response) => {
        entries.set(url, value.clone());
      }),
      delete: vi.fn(async (url: string) => entries.delete(url)),
    } as unknown as Cache;
    let firstDelete = true;
    vi.stubGlobal("caches", {
      open: vi.fn(async () => cache),
      delete: vi.fn(async () => {
        if (firstDelete) {
          firstDelete = false;
          await deleteGate;
        }
        entries.clear();
        return true;
      }),
    });

    let activeScope = '["https://origin","user-a","svc-a"]';
    const fetchJson = Object.assign(
      vi.fn(async () => ({
        files: [
          {
            key: "user-a-only/processed/request/year=2026/secret-a.parquet",
            start: iso(T0),
            end: iso(T0 + 60_000),
            size: 10,
            rows: 1,
          },
        ],
        next_cursor: null,
        complete: true,
        catalog_generation: 5,
      })),
      {
        manifestCacheScope: () => activeScope,
      },
    );

    // Start an initial store invalidation whose CacheStorage.delete is still in-flight.
    clearManifestCache();
    const userAPromise = fetchManifest(fetchJson, iso(T0), iso(T0 + H));
    activeScope = '["https://origin","user-b","svc-a"]';
    clearManifestCache();
    releaseDelete();

    await expect(userAPromise).rejects.toThrow(
      /File manifest cache identity changed during discovery/,
    );
    const userBKey = JSON.stringify([activeScope, "request", "raw", false]);
    expect(entries.has(manifestSnapshotUrl(userBKey))).toBe(false);
  });

  it("skips doomed delta calls when observed catalog generation is more than 32 commits ahead of persisted snapshot", async () => {
    const { entries } = fakeManifestCacheStorage();
    const scope = '["https://origin","user-stale","svc-a"]';
    const key = JSON.stringify([scope, "request", "raw", false]);
    await persistManifestSnapshot(key, {
      from: iso(T0),
      to: iso(T0 + H),
      generation: 10,
      manifest: {
        files: [file(T0)],
        complete: true,
        catalogGeneration: 10,
      },
    });
    expect(entries.has(manifestSnapshotUrl(key))).toBe(true);

    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        return {
          files: [file(T0 + H)],
          next_cursor: null,
          complete: true,
          catalog_generation: 80,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    observeManifestCommit(fetchJson, { type: "ready", generation: 80 });
    const manifest = await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(manifest.catalogGeneration).toBe(80);
    expect(calls).toHaveLength(1);
    expect(calls[0].has("since_generation")).toBe(false);
  });

  it("restarts paginated full discovery once when a pagination cursor expires with 409", async () => {
    let attempts = 0;
    const fetchJson = vi.fn(async (input: string) => {
      const params = new URL(input, "http://x").searchParams;
      attempts++;
      if (attempts === 1) {
        return {
          files: [file(T0)],
          next_cursor: "expired-cursor",
          complete: false,
          catalog_generation: 11,
        };
      }
      if (params.get("cursor") === "expired-cursor") {
        throw new ManifestRequestError(409, "Catalog snapshot expired; restart discovery");
      }
      return {
        files: [file(T0), file(T0 + H)],
        next_cursor: null,
        complete: true,
        catalog_generation: 12,
      };
    });

    const manifest = await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(manifest.catalogGeneration).toBe(12);
    expect(keys(manifest.files)).toEqual(keys([file(T0), file(T0 + H)]));
    expect(attempts).toBe(3);
  });

  it("reuses a recent wider listing for a narrowed sub-range without re-fetching or shrinking the saved snapshot", async () => {
    const oldFile = file(T0);
    const midFile = file(T0 + 8 * H);
    const recentFile = file(T0 + 20 * H);
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (!params.has("since_generation")) {
          return {
            files: [oldFile, midFile, recentFile],
            next_cursor: null,
            complete: true,
            catalog_generation: 9642,
          };
        }
        return {
          files: [],
          changes: [],
          summary_partitions: [],
          base_generation: 9642,
          catalog_generation: 9642,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => '["narrow-subrange","service"]' },
    );

    const full24h = await fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
    );
    expect(keys(full24h.files)).toEqual(keys([oldFile, midFile, recentFile]));
    expect(calls).toHaveLength(1);

    // Narrowing to the newest 16h (as loadNewestWindow does on CloudBudgetError)
    // must slice the recent 24h manifest in memory with zero extra HTTP calls.
    const narrowed16h = await fetchManifest(
      fetchJson,
      iso(T0 + 8 * H),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
    );
    expect(keys(narrowed16h.files)).toEqual(keys([midFile, recentFile]));
    expect(narrowed16h.catalogGeneration).toBe(9642);
    expect(calls).toHaveLength(1);

    vi.setSystemTime(Date.now() + SNAPSHOT_REUSE_MS);
    await fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
    );
    expect(calls).toHaveLength(2);
    expect(calls[1].get("previous_from")).toBe(iso(T0));
    expect(calls[1].get("previous_to")).toBe(iso(T0 + 24 * H));
  });

  it("reuses a recent wider listing across serialized page scans that span several seconds without a commit", async () => {
    const f1 = file(T0);
    const f2 = file(T0 + 16 * H);
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (params.has("since_generation")) {
          return {
            files: [],
            changes: [],
            summary_partitions: [],
            base_generation: 9642,
            catalog_generation: 9643,
            next_cursor: null,
            complete: true,
          };
        }
        return {
          files: [f1, f2],
          next_cursor: null,
          complete: true,
          catalog_generation: 9642,
        };
      }),
      { manifestCacheScope: () => '["serialized-scans","service"]' },
    );

    await fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
    );
    expect(calls).toHaveLength(1);

    vi.setSystemTime(Date.now() + 4_000);
    const scan2Full = await fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
    );
    const scan2Narrowed = await fetchManifest(
      fetchJson,
      iso(T0 + 8 * H),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
    );
    expect(calls).toHaveLength(1);
    expect(keys(scan2Full.files)).toEqual(keys([f1, f2]));
    expect(keys(scan2Narrowed.files)).toEqual(keys([f2]));

    observeManifestCommit(fetchJson, { type: "commit", generation: 9643 });
    await fetchManifest(
      fetchJson,
      iso(T0 + 8 * H),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
    );
    expect(calls).toHaveLength(2);
  });

  it("reuses a recent wider summaries listing for both raw and summaries sub-ranges", async () => {
    const rawOld = file(T0);
    const rawNew = file(T0 + 10 * H);
    const sumOld = { ...file(T0, 60), key: "summary-old", kind: "hour" as const };
    const sumNew = { ...file(T0 + 10 * H, 60), key: "summary-new", kind: "hour" as const };
    const fetchJson = vi.fn(async () => ({
      files: [rawOld, rawNew],
      summary_files: [sumOld, sumNew],
      next_cursor: null,
      complete: true,
      catalog_generation: 7,
    }));

    await fetchManifest(
      fetchJson,
      iso(T0),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
      true,
    );
    expect(fetchJson).toHaveBeenCalledTimes(1);

    const subSummaries = await fetchManifest(
      fetchJson,
      iso(T0 + 8 * H),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
      true,
    );
    expect(keys(subSummaries.files)).toEqual(keys([rawNew]));
    expect(keys(subSummaries.summaryFiles ?? [])).toEqual(keys([sumNew]));
    expect(subSummaries.summaryRange).toEqual({
      from: iso(T0 + 8 * H),
      to: iso(T0 + 24 * H),
    });

    const subRaw = await fetchManifest(
      fetchJson,
      iso(T0 + 8 * H),
      iso(T0 + 24 * H),
      undefined,
      "request",
      "raw",
      false,
    );
    expect(keys(subRaw.files)).toEqual(keys([rawNew]));
    expect(subRaw.summaryFiles).toBeUndefined();
    expect(fetchJson).toHaveBeenCalledTimes(1);
  });

  it("does not let an older baseline window overwrite a newer persisted snapshot", async () => {
    fakeManifestCacheStorage();
    const scope = '["insights-to-network","service"]';
    const todayFrom = T0 + 24 * H;
    const todayTo = T0 + 48 * H;
    const yesterdayFrom = T0;
    const yesterdayTo = T0 + 24 * H;
    const todayFile = file(todayFrom + H);
    const yesterdayFile = file(yesterdayFrom + H);
    const todaySum = { ...file(todayFrom, 60), key: "sum-today", kind: "hour" as const };
    const yesterdaySum = { ...file(yesterdayFrom, 60), key: "sum-yesterday", kind: "hour" as const };
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        const reqFrom = Date.parse(params.get("from")!);
        const isToday = reqFrom >= todayFrom;
        if (!params.has("since_generation")) {
          return {
            files: [isToday ? todayFile : yesterdayFile],
            summary_files: [isToday ? todaySum : yesterdaySum],
            next_cursor: null,
            complete: true,
            catalog_generation: 100,
          };
        }
        return {
          files: isToday ? [todayFile] : [yesterdayFile],
          summary_files: [],
          changes: [],
          summary_partitions: [],
          base_generation: 100,
          catalog_generation: 100,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    await fetchManifest(fetchJson, iso(todayFrom), iso(todayTo), undefined, undefined, undefined, true);
    await fetchManifest(fetchJson, iso(yesterdayFrom), iso(yesterdayTo), undefined, undefined, undefined, true);

    vi.resetModules();
    const { fetchManifest: fetchAfterNav } = await import("./manifest");
    calls.length = 0;
    await fetchAfterNav(
      fetchJson,
      iso(todayFrom + 60_000),
      iso(todayTo + 60_000),
      undefined,
      undefined,
      undefined,
      true,
    );
    expect(calls).toHaveLength(1);
    expect(calls[0].get("previous_from")).toBe(iso(todayFrom));
    expect(calls[0].get("previous_to")).toBe(iso(todayTo));
  });

  it("coalesces an in-flight superset listing for a concurrent sub-range caller", async () => {
    const f1 = file(T0);
    const f2 = file(T0 + 10 * H);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const fetchJson = vi.fn(async () => {
      await gate;
      return {
        files: [f1, f2],
        summary_files: [{ ...file(T0 + 10 * H, 60), key: "sum-2", kind: "hour" as const }],
        next_cursor: null,
        complete: true,
        catalog_generation: 12,
      };
    });

    const pFull = fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H), undefined, "request", "raw", true);
    const pSubSum = fetchManifest(fetchJson, iso(T0 + 8 * H), iso(T0 + 24 * H), undefined, "request", "raw", true);
    const pSubRaw = fetchManifest(fetchJson, iso(T0 + 8 * H), iso(T0 + 24 * H), undefined, "request", "raw", false);
    release();

    const [full, subSum, subRaw] = await Promise.all([pFull, pSubSum, pSubRaw]);
    expect(fetchJson).toHaveBeenCalledTimes(1);
    expect(keys(full.files)).toEqual(keys([f1, f2]));
    expect(keys(subSum.files)).toEqual(keys([f2]));
    expect(keys(subRaw.files)).toEqual(keys([f2]));
    expect(subRaw.summaryFiles).toBeUndefined();
  });

  it("reuses a fresh persisted summaries snapshot for a raw-only caller across worker/main-thread boundary", async () => {
    fakeManifestCacheStorage();
    const scope = '["worker-to-main","service"]';
    const f1 = file(T0);
    const f2 = file(T0 + 10 * H);
    const sum1 = { ...file(T0, 60), key: "sum-1", kind: "hour" as const };
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        return {
          files: [f1, f2],
          summary_files: [sum1],
          next_cursor: null,
          complete: true,
          catalog_generation: 55,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    await fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H), undefined, undefined, undefined, true);
    expect(calls).toHaveLength(1);

    // Main thread (separate module memory) requests raw files within SNAPSHOT_REUSE_MS.
    vi.resetModules();
    const { fetchManifest: fetchOnMain } = await import("./manifest");
    calls.length = 0;
    const rawResult = await fetchOnMain(fetchJson, iso(T0 + 8 * H), iso(T0 + 24 * H), undefined, "request", "raw", false);
    expect(calls).toHaveLength(0);
    expect(keys(rawResult.files)).toEqual(keys([f2]));
    expect(rawResult.summaryFiles).toBeUndefined();
    expect(rawResult.catalogGeneration).toBe(55);
  });

  it("allows realistic multi-thousand-file manifests past 4 MiB while enforcing MAX_MANIFEST_BYTES", () => {
    const budget: ManifestBudget = { bytes: 0, identities: new Set() };
    const realisticKey =
      "svcExampleTestId012345/processed/request/catalog1/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/year=2026/month=11/day=25/hour=16/window=1795536000_1795536060_abcdef012345_1.parquet";
    const files: ManifestFile[] = Array.from({ length: MAX_IDENTITIES }, (_, i) => ({
      key: `${realisticKey}#${i}`,
      start: iso(T0),
      end: iso(T0 + 60_000),
      size: 12_345,
      rows: 250,
    }));
    const serializedBytes = new TextEncoder().encode(
      JSON.stringify({ files }),
    ).byteLength;
    expect(serializedBytes).toBeGreaterThan(4 * 1024 * 1024);
    expect(() => accountManifestPage({ files }, budget)).not.toThrow();
    expect(budget.identities.size).toBe(MAX_IDENTITIES);

    const overBudget: ManifestBudget = { bytes: 0, identities: new Set() };
    expect(() =>
      accountManifestPage(
        {
          files: [
            {
              ...file(T0),
              key: "x".repeat(MAX_MANIFEST_BYTES),
            },
          ],
        },
        overBudget,
      ),
    ).toThrow("File manifest exceeded the metadata byte limit");
  });
});

describe("forked catalog listing", () => {
  beforeEach(() => {
    clearManifestCache();
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(T0 + 30 * H);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  function forkingServer(chains: ManifestFile[][][], generation = (_fork: number) => 5) {
    const started: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const fetchJson = vi.fn(async (input: string, signal?: AbortSignal) => {
      const params = new URL(input, "http://x").searchParams;
      const cursor = params.get("cursor");
      started.push(cursor ?? `first fork=${params.get("fork")}`);
      if (!cursor) {
        return {
          files: [], summary_files: [], next_cursor: null, complete: false,
          forks: chains.map((_, i) => `fork-${i}-0`), catalog_generation: 5,
        };
      }
      if (started.filter((s) => s.endsWith("-0")).length === chains.length) release();
      await gate;
      signal?.throwIfAborted();
      const [, fork, page] = cursor.split("-").map(Number);
      const last = page + 1 >= chains[fork].length;
      return {
        files: chains[fork][page],
        summary_files: [file(T0 + fork * H + page * 60_000, 2)].map((f) => ({ ...f, key: `s-${f.key}` })),
        next_cursor: last ? null : `fork-${fork}-${page + 1}`,
        complete: last,
        catalog_generation: generation(fork),
      };
    });
    return { fetchJson, started };
  }

  it("requests forks and pages every fork concurrently into one exact listing", async () => {
    const chains = [
      [[file(T0)], [file(T0 + 60_000)]],
      [[file(T0 + 8 * H)]],
      [[file(T0 + 16 * H), file(T0 + 17 * H)], [file(T0 + 18 * H)], [file(T0 + 19 * H)]],
    ];
    const { fetchJson, started } = forkingServer(chains);
    const manifest = await fetchManifest(
      fetchJson, iso(T0), iso(T0 + 24 * H), undefined, undefined, undefined, true,
    );
    expect(started[0]).toBe("first fork=1");
    expect(started.slice(1, 4).sort()).toEqual(["fork-0-0", "fork-1-0", "fork-2-0"]);
    expect(keys(manifest.files)).toEqual(keys(chains.flat(2)));
    expect(manifest.summaryFiles).toHaveLength(6);
    expect(manifest.complete).toBe(true);
    expect(manifest.catalogGeneration).toBe(5);
  });

  it("lists a month of a busy service, whose hours take far more than 64 pages", async () => {
    const chains = Array.from({ length: 16 }, (_, fork) =>
      Array.from({ length: 18 }, (_, page) => [file(T0 + fork * 48 * H + page * H)]));
    const { fetchJson } = forkingServer(chains);
    const manifest = await fetchManifest(fetchJson, iso(T0), iso(T0 + 32 * 24 * H));
    expect(fetchJson).toHaveBeenCalledTimes(1 + 16 * 18);
    expect(keys(manifest.files)).toEqual(keys(chains.flat(2)));
  });

  it("rejects a fork page from another catalog generation", async () => {
    const { fetchJson } = forkingServer(
      [[[file(T0)]], [[file(T0 + 8 * H)]]],
      (fork) => (fork === 1 ? 6 : 5),
    );
    await expect(fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H))).rejects.toThrow(
      "generation changed",
    );
  });

  it("restarts the whole listing once when a fork's snapshot expires", async () => {
    let listings = 0;
    const seen: string[] = [];
    const fetchJson = vi.fn(async (input: string, signal?: AbortSignal) => {
      const params = new URL(input, "http://x").searchParams;
      const cursor = params.get("cursor");
      seen.push(cursor ?? "first");
      if (!cursor) {
        listings++;
        return {
          files: [], summary_files: [], next_cursor: null, complete: false,
          forks: [`a${listings}`, `b${listings}`], catalog_generation: 10 + listings,
        };
      }
      if (cursor === "a1") throw new ManifestRequestError(409, "Catalog snapshot expired; restart discovery");
      if (cursor === "b1") {
        await new Promise((_, reject) => signal?.addEventListener("abort", () => reject(signal.reason)));
      }
      return {
        files: [file(cursor.startsWith("a") ? T0 : T0 + 8 * H)],
        next_cursor: null, complete: true, catalog_generation: 10 + listings,
      };
    });
    const manifest = await fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H));
    expect(listings).toBe(2);
    expect(manifest.catalogGeneration).toBe(12);
    expect(keys(manifest.files)).toEqual(keys([file(T0), file(T0 + 8 * H)]));
  });

  const limited = (fetchJson: Parameters<typeof fetchManifest>[0], maxFiles: number) =>
    fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H), undefined, undefined, "raw", undefined, maxFiles);

  it("stops paging once a listing holds more files than its caller can read, and remembers it", async () => {
    const files = Array.from({ length: 10 }, (_, i) => file(T0 + i * H));
    const pages: number[] = [];
    const fetchJson = vi.fn(async (input: string) => {
      const page = Number(new URL(input, "http://x").searchParams.get("cursor") ?? 0);
      pages.push(page);
      return {
        files: files.slice(page * 2, page * 2 + 2), catalog_generation: 5,
        next_cursor: page < 4 ? String(page + 1) : null, complete: page === 4,
      };
    });
    const refused = await limited(fetchJson, 3);
    expect(pages).toEqual([0, 1]);
    expect(refused).toMatchObject({ complete: false, overLimit: true });

    expect(await limited(fetchJson, 3)).toMatchObject({ complete: false, overLimit: true });
    expect(pages).toEqual([0, 1]);

    // A caller without that limit still gets every file, which then serves limited callers too.
    const all = await fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H));
    expect(all.complete).toBe(true);
    expect(keys(all.files)).toEqual(keys(files));
    expect(pages).toHaveLength(7);
    expect(keys((await limited(fetchJson, 10)).files)).toEqual(keys(files));
    expect(pages).toHaveLength(7);
  });

  it("lists a range that holds exactly its caller's limit to the end", async () => {
    const chains = [[[file(T0)], [file(T0 + H)]], [[file(T0 + 8 * H)], [file(T0 + 9 * H)]]];
    const { fetchJson } = forkingServer(chains);
    const manifest = await limited(fetchJson, 4);
    expect(manifest.complete).toBe(true);
    expect(manifest.overLimit).toBeUndefined();
    expect(keys(manifest.files)).toEqual(keys(chains.flat(2)));
  });

  it("stops every fork at the limit without cutting short a concurrent caller that has none", async () => {
    const chains = Array.from({ length: 4 }, (_, fork) =>
      Array.from({ length: 6 }, (_, page) => [file(T0 + (fork * 6 + page) * H)]));
    const alone = forkingServer(chains);
    expect((await limited(alone.fetchJson, 3)).overLimit).toBe(true);
    const stopped = alone.started.length;
    expect(stopped).toBeLessThan(1 + 4 * 3);
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(alone.started).toHaveLength(stopped);

    clearManifestCache();
    const shared = forkingServer(chains);
    const [refused, all] = await Promise.all([
      limited(shared.fetchJson, 3),
      fetchManifest(shared.fetchJson, iso(T0), iso(T0 + 24 * H)),
    ]);
    expect(refused.overLimit).toBe(true);
    expect(all.complete).toBe(true);
    expect(keys(all.files)).toEqual(keys(chains.flat(2)));
  });

  it("does not ask datasets outside the request catalog to fork", async () => {
    const urls: string[] = [];
    const fetchJson = vi.fn(async (input: string) => {
      urls.push(input);
      return { files: [], next_cursor: null, complete: true };
    });
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H), undefined, "rum");
    expect(urls).toHaveLength(1);
    expect(new URL(urls[0], "http://x").searchParams.has("fork")).toBe(false);
  });

  it("coalesces concurrent raw and sub-range callers onto one forked listing", async () => {
    const chains = [
      [[file(T0)], [file(T0 + 4 * H)]],
      [[file(T0 + 8 * H)]],
      [[file(T0 + 16 * H)]],
    ];
    const { fetchJson, started } = forkingServer(chains);
    const [full, raw, narrowed] = await Promise.all([
      fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H), undefined, undefined, undefined, true),
      fetchManifest(fetchJson, iso(T0), iso(T0 + 24 * H)),
      fetchManifest(fetchJson, iso(T0 + 8 * H), iso(T0 + 24 * H)),
    ]);
    expect(started).toHaveLength(5);
    expect(keys(full.files)).toEqual(keys(chains.flat(2)));
    expect(keys(raw.files)).toEqual(keys(chains.flat(2)));
    expect(raw.summaryFiles).toBeUndefined();
    expect(keys(narrowed.files)).toEqual(keys([file(T0 + 8 * H), file(T0 + 16 * H)]));
  });

  it("uses a forked snapshot instead of delta when the requested range does not overlap the saved snapshot", async () => {
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        return {
          files: [file(Date.parse(params.get("from")!))],
          next_cursor: null,
          complete: true,
          catalog_generation: 50,
        };
      }),
      { manifestCacheScope: () => "disjoint-fork-scope" },
    );

    await fetchManifest(fetchJson, iso(T0 + 48 * H), iso(T0 + 49 * H));
    calls.length = 0;

    await fetchManifest(fetchJson, iso(T0), iso(T0 + 17 * H));
    expect(calls).toHaveLength(1);
    expect(calls[0].has("since_generation")).toBe(false);
    expect(calls[0].has("previous_from")).toBe(false);
    expect(calls[0].get("fork")).toBe("1");
  });

  it("reuses closed-hour view=summary snapshots across live commits until resync and persists multiple raw gap windows", async () => {
    fakeManifestCacheStorage();
    const scope = '["insights-multi-gap","service"]';
    const closedHour = T0 + 6 * H;
    const sumFile = { ...file(T0, 60), key: "sum-closed", kind: "hour" as const };
    const gapAFrom = iso(T0 + H);
    const gapATo = iso(T0 + 2 * H);
    const gapBFrom = iso(T0 + 12 * H);
    const gapBTo = iso(T0 + 13 * H);
    const calls: URLSearchParams[] = [];
    let catalogGen = 20;
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (params.get("view") === "summary") {
          return {
            files: [sumFile],
            next_cursor: null,
            complete: true,
            catalog_generation: catalogGen,
          };
        }
        if (params.has("since_generation")) {
          return {
            files: [],
            changes: [],
            summary_partitions: [],
            base_generation: 22,
            catalog_generation: 23,
            next_cursor: null,
            complete: true,
          };
        }
        return {
          files: [file(Date.parse(params.get("from")!))],
          next_cursor: null,
          complete: true,
          catalog_generation: catalogGen,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    vi.setSystemTime(closedHour + 120_000);
    await fetchManifest(fetchJson, iso(T0), iso(closedHour), undefined, undefined, "summary");
    observeManifestCommit(fetchJson, { type: "commit", generation: 21 });
    await fetchManifest(fetchJson, iso(T0), iso(closedHour), undefined, undefined, "summary");
    expect(calls.filter((p) => p.get("view") === "summary")).toHaveLength(1);

    catalogGen = 22;
    observeManifestCommit(fetchJson, { type: "resync", generation: 22 });
    await fetchManifest(fetchJson, iso(T0), iso(closedHour), undefined, undefined, "summary");
    expect(calls.filter((p) => p.get("view") === "summary")).toHaveLength(2);

    await fetchManifest(fetchJson, gapAFrom, gapATo);
    await fetchManifest(fetchJson, gapBFrom, gapBTo);
    vi.resetModules();
    const { fetchManifest: fetchAfterReload } = await import("./manifest");
    calls.length = 0;
    await fetchAfterReload(fetchJson, gapAFrom, gapATo);
    await fetchAfterReload(fetchJson, gapBFrom, gapBTo);
    expect(calls).toHaveLength(2);
    expect(calls[0].get("since_generation")).toBe("22");
    expect(calls[1].get("since_generation")).toBe("22");
  });

  it("uses fork=1 snapshot discovery instead of delta when extending a narrow snapshot across a wide window", async () => {
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (params.has("since_generation")) {
          return {
            files: [],
            changes: [],
            summary_partitions: [],
            base_generation: 30,
            catalog_generation: 30,
            next_cursor: null,
            complete: true,
          };
        }
        return {
          files: [file(Date.parse(params.get("from")!))],
          next_cursor: null,
          complete: true,
          catalog_generation: 30,
        };
      }),
      { manifestCacheScope: () => "wide-strip-fork-scope" },
    );

    await fetchManifest(fetchJson, iso(T0 + 10 * H), iso(T0 + 22 * H));
    calls.length = 0;
    await fetchManifest(fetchJson, iso(T0 + 12 * H), iso(T0 + 24 * H));
    expect(calls).toHaveLength(1);
    expect(calls[0].get("since_generation")).toBe("30");

    calls.length = 0;
    await fetchManifest(fetchJson, iso(T0), iso(T0 + 192 * H));
    expect(calls).toHaveLength(1);
    expect(calls[0].has("since_generation")).toBe(false);
    expect(calls[0].has("previous_from")).toBe(false);
    expect(calls[0].get("fork")).toBe("1");
  });

  it("falls back to full snapshot discovery when delta fails with transient error, but preserves catalog_head_behind", async () => {
    let failDelta: unknown = null;
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        if (params.has("since_generation")) {
          if (failDelta) throw failDelta;
          return {
            files: [],
            changes: [],
            summary_partitions: [],
            base_generation: 40,
            catalog_generation: 40,
            next_cursor: null,
            complete: true,
          };
        }
        return {
          files: [file(Date.parse(params.get("from")!))],
          next_cursor: null,
          complete: true,
          catalog_generation: 40,
        };
      }),
      { manifestCacheScope: () => "delta-fallback-scope" },
    );

    const err500 = new ManifestRequestError(500, "internal_error");
    expect(err500.name).toBe("ManifestRequestError");

    await fetchManifest(fetchJson, iso(T0), iso(T0 + 6 * H));
    failDelta = err500;
    const recovered = await fetchManifest(fetchJson, iso(T0), iso(T0 + 7 * H));
    expect(recovered.files.length).toBeGreaterThan(0);

    failDelta = new ManifestRequestError(503, "catalog_head_behind");
    await expect(fetchManifest(fetchJson, iso(T0), iso(T0 + 8 * H))).rejects.toThrow("catalog_head_behind");
  });

  it("retries mid-pagination catalog_generation changes up to 3 attempts and succeeds on clean attempt 3", async () => {
    let listing = 0;
    const fetchJson = vi.fn(async (input: string) => {
      const cursor = new URL(input, "http://x").searchParams.get("cursor");
      if (!cursor) {
        listing += 1;
        return {
          files: [file(T0)],
          next_cursor: `p2-${listing}`,
          complete: false,
          catalog_generation: 10 + listing,
        };
      }
      if (listing < 3) {
        return {
          files: [file(T0 + H)],
          next_cursor: null,
          complete: true,
          catalog_generation: 20 + listing,
        };
      }
      return {
        files: [file(T0 + H)],
        next_cursor: null,
        complete: true,
        catalog_generation: 10 + listing,
      };
    });

    const manifest = await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
    expect(listing).toBe(3);
    expect(manifest.catalogGeneration).toBe(13);
    expect(keys(manifest.files)).toEqual(keys([file(T0), file(T0 + H)]));
  });

  it("persists closed-hour request view=summary snapshots across reload without slicing sub-ranges or caching open hours", async () => {
    const { SUMMARY_SNAPSHOT_MAX_AGE_MS } = await import("./manifest-store");
    fakeManifestCacheStorage();
    const closedFrom = iso(T0);
    const closedTo = iso(T0 + 2 * H);
    const dayBundle: ManifestFile = {
      key: "processed/summary_bundle/request/day_bundle=1.parquet",
      start: closedFrom,
      end: closedTo,
      size: 20,
      rows: 5,
      kind: "day",
      sources: 2,
    };
    const calls: string[] = [];
    let gen = 11;
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        calls.push(input);
        const params = new URL(input, "http://x").searchParams;
        expect(params.get("view")).toBe("summary");
        return {
          files: [dayBundle],
          next_cursor: null,
          complete: true,
          catalog_generation: gen,
        };
      }),
      { manifestCacheScope: () => '["summary-persist-scope","service"]' },
    );

    const first = await fetchManifest(fetchJson, closedFrom, closedTo, undefined, undefined, "summary");
    expect(first.files).toEqual([dayBundle]);
    expect(calls).toHaveLength(1);

    // Reload within bounded TTL hits persisted summary snapshot on exact (from, to).
    vi.resetModules();
    let mod = await import("./manifest");
    calls.length = 0;
    const hydrated = await mod.fetchManifest(fetchJson, closedFrom, closedTo, undefined, undefined, "summary");
    expect(hydrated.files).toEqual([dayBundle]);
    expect(calls).toHaveLength(0);

    // Narrowed sub-range must NOT slice a persisted view=summary snapshot after reload.
    vi.resetModules();
    mod = await import("./manifest");
    calls.length = 0;
    await mod.fetchManifest(fetchJson, closedFrom, iso(T0 + H), undefined, undefined, "summary");
    expect(calls).toHaveLength(1);

    // Live commits keep reusing closed-hour view=summary snapshots until explicit refresh/resync/TTL.
    gen = 12;
    mod.observeManifestCommit(fetchJson, { type: "commit", generation: 12 });
    calls.length = 0;
    const acrossCommit = await mod.fetchManifest(fetchJson, closedFrom, closedTo, undefined, undefined, "summary");
    expect(acrossCommit.files).toEqual([dayBundle]);
    expect(calls).toHaveLength(0);

    // Explicit recent invalidation refreshes from the server.
    mod.invalidateManifestRecent();
    calls.length = 0;
    const afterRefresh = await mod.fetchManifest(fetchJson, closedFrom, closedTo, undefined, undefined, "summary");
    expect(afterRefresh.catalogGeneration).toBe(12);
    expect(calls).toHaveLength(1);

    // TTL expiry forces a fresh fetch across reload.
    vi.resetModules();
    mod = await import("./manifest");
    vi.setSystemTime(Date.now() + SUMMARY_SNAPSHOT_MAX_AGE_MS);
    calls.length = 0;
    await mod.fetchManifest(fetchJson, closedFrom, closedTo, undefined, undefined, "summary");
    expect(calls).toHaveLength(1);

    // Open-hour view=summary range is never persisted across reload.
    const openFrom = iso(T0 + 5 * H);
    const openTo = iso(T0 + 7 * H);
    calls.length = 0;
    await mod.fetchManifest(fetchJson, openFrom, openTo, undefined, undefined, "summary");
    expect(calls).toHaveLength(1);
    vi.resetModules();
    mod = await import("./manifest");
    calls.length = 0;
    await mod.fetchManifest(fetchJson, openFrom, openTo, undefined, undefined, "summary");
    expect(calls).toHaveLength(1);
  });

  it("invalidates persisted closed-hour request view=summary snapshots on equal-generation resync", async () => {
    fakeManifestCacheStorage();
    const closedFrom = iso(T0);
    const closedTo = iso(T0 + H);
    let version = 1;
    const fetchJson = Object.assign(
      vi.fn(async () => ({
        files: [{ ...file(T0, 60), key: `sum-v${version++}`, kind: "hour" }],
        next_cursor: null,
        complete: true,
        catalog_generation: 20,
      })),
      { manifestCacheScope: () => '["summary-resync-scope","service"]' },
    );

    const first = await fetchManifest(fetchJson, closedFrom, closedTo, undefined, "request", "summary");
    expect(first.files[0].key).toBe("sum-v1");
    observeManifestCommit(fetchJson, { type: "resync", generation: 20 });
    const after = await fetchManifest(fetchJson, closedFrom, closedTo, undefined, "request", "summary");
    expect(after.files[0].key).toBe("sum-v2");
    expect(fetchJson).toHaveBeenCalledTimes(2);
  });

  it("reuses in-memory view=summary snapshots on exact and UTC day-aligned ranges without slicing mid-day boundaries", async () => {
    const wideFrom = iso(T0);
    const wideTo = iso(T0 + 48 * H);
    const dayTo = iso(T0 + 24 * H);
    const narrowFrom = iso(T0 + 12 * H);
    const narrowTo = dayTo;
    const day1Bundle: ManifestFile = {
      key: "processed/summary_bundle/request/day_bundle=1.parquet",
      start: wideFrom,
      end: dayTo,
      size: 20,
      rows: 5,
      kind: "day",
      sources: 2,
    };
    const day2Bundle: ManifestFile = {
      key: "processed/summary_bundle/request/day_bundle=2.parquet",
      start: dayTo,
      end: wideTo,
      size: 20,
      rows: 5,
      kind: "day",
      sources: 2,
    };
    const narrowHourBundle: ManifestFile = {
      key: "processed/summary_bundle/request/hour_bundle=12.parquet",
      start: narrowFrom,
      end: iso(T0 + 13 * H),
      size: 10,
      rows: 2,
      kind: "hour",
      sources: 1,
    };
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        return {
          files: params.get("from") === narrowFrom ? [narrowHourBundle] : [day1Bundle, day2Bundle],
          next_cursor: null,
          complete: true,
          catalog_generation: 30,
        };
      }),
      { manifestCacheScope: () => '["summary-no-slice-recent","service"]' },
    );

    const wide = await fetchManifest(fetchJson, wideFrom, wideTo, undefined, "request", "summary");
    expect(wide.files).toEqual([day1Bundle, day2Bundle]);
    expect(calls).toHaveLength(1);

    const exact = await fetchManifest(fetchJson, wideFrom, wideTo, undefined, "request", "summary");
    expect(exact.files).toEqual([day1Bundle, day2Bundle]);
    expect(calls).toHaveLength(1);

    const dayAligned = await fetchManifest(fetchJson, wideFrom, dayTo, undefined, "request", "summary");
    expect(dayAligned.files).toEqual([day1Bundle]);
    expect(calls).toHaveLength(1);

    const narrow = await fetchManifest(fetchJson, narrowFrom, narrowTo, undefined, "request", "summary");
    expect(narrow.files).toEqual([narrowHourBundle]);
    expect(calls).toHaveLength(2);

    // Verify in-flight wider view=summary listings are also never sliced across mid-day boundaries.
    let releaseWide!: () => void;
    const wideStarted = new Promise<void>((resolve) => {
      releaseWide = resolve;
    });
    const concurrentCalls: URLSearchParams[] = [];
    const concurrentFetch = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        concurrentCalls.push(params);
        if (params.get("from") === wideFrom) {
          await wideStarted;
          return {
            files: [day1Bundle, day2Bundle],
            next_cursor: null,
            complete: true,
            catalog_generation: 31,
          };
        }
        return {
          files: [narrowHourBundle],
          next_cursor: null,
          complete: true,
          catalog_generation: 31,
        };
      }),
      { manifestCacheScope: () => '["summary-no-slice-inflight","service"]' },
    );

    const pWide1 = fetchManifest(concurrentFetch, wideFrom, wideTo, undefined, "request", "summary");
    const pWide2 = fetchManifest(concurrentFetch, wideFrom, wideTo, undefined, "request", "summary");
    const pNarrow = fetchManifest(concurrentFetch, narrowFrom, narrowTo, undefined, "request", "summary");
    expect((await pNarrow).files).toEqual([narrowHourBundle]);
    releaseWide();
    expect((await pWide1).files).toEqual([day1Bundle, day2Bundle]);
    expect((await pWide2).files).toEqual([day1Bundle, day2Bundle]);
    expect(concurrentCalls).toHaveLength(2);
  });

  it("reuses persisted closed-hour view=summary intervals when no bundle straddles and rejects straddling or open ranges", async () => {
    fakeManifestCacheStorage();
    const scope = '["summary-interval-reuse","service"]';
    const closedStart = T0;
    const closedEnd = T0 + 4 * H;
    const hb = (h: number): ManifestFile => ({
      key: `processed/summary_bundle/request/hour_bundle=${String(h).padStart(2, "0")}.parquet`,
      start: iso(T0 + h * H),
      end: iso(T0 + (h + 1) * H),
      size: 100,
      rows: 10,
      kind: "hour",
      sources: 1,
    });
    const hours = [hb(0), hb(1), hb(2), hb(3)];
    const calls: URLSearchParams[] = [];
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        const fMs = Date.parse(params.get("from")!);
        const tMs = Date.parse(params.get("to")!);
        return {
          files: hours.filter((f) => Date.parse(f.end) > fMs && Date.parse(f.start) < tMs),
          next_cursor: null,
          complete: true,
          catalog_generation: 40,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    // Seed persisted closed-hour superset [T0, T0+4H) containing only hour_bundles.
    await fetchManifest(fetchJson, iso(closedStart), iso(closedEnd), undefined, "request", "summary");
    expect(calls).toHaveLength(1);

    // Reload: hour-aligned sub-range [T0+H, T0+3H) reuses persisted snapshot with 0 requests.
    vi.resetModules();
    let mod = await import("./manifest");
    calls.length = 0;
    const sliced = await mod.fetchManifest(
      fetchJson, iso(T0 + H), iso(T0 + 3 * H), undefined, "request", "summary",
    );
    expect(sliced.files).toEqual([hb(1), hb(2)]);
    expect(sliced.complete).toBe(true);
    expect(sliced.catalogGeneration).toBe(40);
    expect(calls).toHaveLength(0);

    // Mid-hour sub-range straddles hour_bundle(1) and hour_bundle(2), so it must re-fetch.
    vi.resetModules();
    mod = await import("./manifest");
    calls.length = 0;
    await mod.fetchManifest(
      fetchJson, iso(T0 + H + 30 * 60_000), iso(T0 + 2 * H + 30 * 60_000), undefined, "request", "summary",
    );
    expect(calls).toHaveLength(1);

    // Open-hour range must not reuse persisted snapshot.
    vi.resetModules();
    mod = await import("./manifest");
    calls.length = 0;
    await mod.fetchManifest(
      fetchJson, iso(T0 + 2 * H), iso(T0 + 7 * H), undefined, "request", "summary",
    );
    expect(calls).toHaveLength(1);

    // In-memory recent also reuses non-straddling sub-range with 0 extra requests.
    const memCalls: URLSearchParams[] = [];
    const memFetch = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        memCalls.push(params);
        const fMs = Date.parse(params.get("from")!);
        const tMs = Date.parse(params.get("to")!);
        return {
          files: hours.filter((f) => Date.parse(f.end) > fMs && Date.parse(f.start) < tMs),
          next_cursor: null,
          complete: true,
          catalog_generation: 41,
        };
      }),
      { manifestCacheScope: () => '["summary-interval-reuse-mem","service"]' },
    );
    await mod.fetchManifest(memFetch, iso(closedStart), iso(closedEnd), undefined, "request", "summary");
    const memSliced = await mod.fetchManifest(
      memFetch, iso(T0 + H), iso(T0 + 3 * H), undefined, "request", "summary",
    );
    expect(memSliced.files).toEqual([hb(1), hb(2)]);
    expect(memCalls).toHaveLength(1);
    // Straddling mid-hour request still misses in-memory recent.
    await mod.fetchManifest(
      memFetch, iso(T0 + H + 30 * 60_000), iso(T0 + 3 * H), undefined, "request", "summary",
    );
    expect(memCalls).toHaveLength(2);
  });

  it("prefers highest generation then narrowest span when multiple persisted closed-hour summary snapshots cover the range", async () => {
    fakeManifestCacheStorage();
    const scope = '["summary-interval-rank","service"]';
    const cacheKey = JSON.stringify([scope, "request", "summary", false]);
    const hb = (h: number, tag: string): ManifestFile => ({
      key: `processed/summary_bundle/request/hour_bundle=${String(h).padStart(2, "0")}-${tag}.parquet`,
      start: iso(T0 + h * H),
      end: iso(T0 + (h + 1) * H),
      size: 100,
      rows: 10,
      kind: "hour",
      sources: 1,
    });
    const fetchJson = Object.assign(vi.fn(), { manifestCacheScope: () => scope });
    await persistManifestSnapshot(
      cacheKey,
      {
        from: iso(T0),
        to: iso(T0 + 4 * H),
        generation: 10,
        manifest: { files: [hb(0, "old"), hb(1, "old"), hb(2, "old"), hb(3, "old")], complete: true, catalogGeneration: 10 },
      },
      [
        {
          from: iso(T0 + H),
          to: iso(T0 + 3 * H),
          generation: 10,
          manifest: { files: [hb(1, "narrow"), hb(2, "narrow")], complete: true, catalogGeneration: 10 },
        },
        {
          from: iso(T0),
          to: iso(T0 + 5 * H),
          generation: 12,
          manifest: { files: [hb(0, "new"), hb(1, "new"), hb(2, "new"), hb(3, "new"), hb(4, "new")], complete: true, catalogGeneration: 12 },
        },
      ],
    );

    const best = await fetchManifest(fetchJson, iso(T0 + H), iso(T0 + 3 * H), undefined, "request", "summary");
    expect(best.catalogGeneration).toBe(12);
    expect(best.files).toEqual([hb(1, "new"), hb(2, "new")]);
    expect(fetchJson).not.toHaveBeenCalled();

    // Same generation tie-break picks the narrowest covering snapshot.
    const tieKey = JSON.stringify(['["summary-interval-tie","service"]', "request", "summary", false]);
    const tieFetch = Object.assign(vi.fn(), { manifestCacheScope: () => '["summary-interval-tie","service"]' });
    await persistManifestSnapshot(
      tieKey,
      {
        from: iso(T0),
        to: iso(T0 + 4 * H),
        generation: 10,
        manifest: { files: [hb(0, "wide"), hb(1, "wide"), hb(2, "wide"), hb(3, "wide")], complete: true, catalogGeneration: 10 },
      },
      [
        {
          from: iso(T0 + H),
          to: iso(T0 + 3 * H),
          generation: 10,
          manifest: { files: [hb(1, "narrow"), hb(2, "narrow")], complete: true, catalogGeneration: 10 },
        },
      ],
    );
    const tie = await fetchManifest(tieFetch, iso(T0 + H), iso(T0 + 3 * H), undefined, "request", "summary");
    expect(tie.files).toEqual([hb(1, "narrow"), hb(2, "narrow")]);
    expect(tieFetch).not.toHaveBeenCalled();
  });

  it("persists the closed-hour prefix of an open-hour view=summary listing without clobbering prior windows", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(T0 + 6 * H + 5 * 60_000);
    fakeManifestCacheStorage();
    const scope = '["summary-prefix-persist","service"]';
    const closedHourBundle: ManifestFile = {
      key: "processed/summary_bundle/request/hour_bundle=05.parquet",
      start: iso(T0 + 5 * H),
      end: iso(T0 + 6 * H),
      size: 100,
      rows: 10,
      kind: "hour",
      sources: 1,
    };
    const priorClosedBundle: ManifestFile = {
      key: "processed/summary_bundle/request/hour_bundle=01.parquet",
      start: iso(T0 + H),
      end: iso(T0 + 2 * H),
      size: 100,
      rows: 10,
      kind: "hour",
      sources: 1,
    };
    const openHourBundle: ManifestFile = {
      key: "processed/summary_bundle/request/open_bundle=06-123-c1-n1-h0000000000000001.parquet",
      start: iso(T0 + 6 * H),
      end: iso(T0 + 6 * H + 5 * 60_000),
      size: 50,
      rows: 5,
      kind: "hour",
      sources: 1,
    };
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        if (params.get("to") === iso(T0 + 2 * H)) {
          return { files: [priorClosedBundle], next_cursor: null, complete: true, catalog_generation: 50 };
        }
        return {
          files: [closedHourBundle, openHourBundle],
          next_cursor: null,
          complete: true,
          catalog_generation: 51,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    await fetchManifest(fetchJson, iso(T0 + H), iso(T0 + 2 * H), undefined, "request", "summary");
    await fetchManifest(fetchJson, iso(T0 + 5 * H), iso(T0 + 6 * H + 5 * 60_000), undefined, "request", "summary");
    expect(fetchJson).toHaveBeenCalledTimes(2);

    vi.resetModules();
    const mod = await import("./manifest");
    const prefix = await mod.readPersistedSummarySnapshot(fetchJson, iso(T0 + 5 * H), iso(T0 + 6 * H));
    expect(prefix?.files).toEqual([closedHourBundle]);
    expect(prefix?.catalogGeneration).toBe(51);
    const prior = await mod.readPersistedSummarySnapshot(fetchJson, iso(T0 + H), iso(T0 + 2 * H));
    expect(prior?.files).toEqual([priorClosedBundle]);
    expect(fetchJson).toHaveBeenCalledTimes(2);

    // Open-hour listing itself still misses CacheStorage.
    await mod.fetchManifest(fetchJson, iso(T0 + 5 * H), iso(T0 + 6 * H + 5 * 60_000), undefined, "request", "summary");
    expect(fetchJson).toHaveBeenCalledTimes(3);
  });

  it("retries HTTP 200 stale catalog_generation listings with [250, 1000]ms backoff and succeeds when generation catches up", async () => {
    vi.useFakeTimers();
    const flush = async () => {
      for (let i = 0; i < 10; i += 1) await Promise.resolve();
    };
    try {
      const fresh = file(T0 + H / 2);
      let calls = 0;
      const fetchJson = Object.assign(
        vi.fn(async () => ({
          files: [fresh],
          next_cursor: null,
          complete: true,
          catalog_generation: ++calls < 3 ? 7 : 8,
        })),
        { manifestCacheScope: () => "stale-200-retry-succeed" },
      );
      observeManifestCommit(fetchJson, { type: "ready", generation: 8 });
      const pending = fetchManifest(fetchJson, iso(T0), iso(T0 + H));
      await flush();
      expect(calls).toBe(1);
      await vi.advanceTimersByTimeAsync(249);
      expect(calls).toBe(1);
      await vi.advanceTimersByTimeAsync(1);
      await flush();
      expect(calls).toBe(2);
      await vi.advanceTimersByTimeAsync(999);
      expect(calls).toBe(2);
      await vi.advanceTimersByTimeAsync(1);
      await expect(pending).resolves.toMatchObject({ files: [fresh], catalogGeneration: 8 });
      expect(calls).toBe(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it("stops retrying stale catalog_generation after [250, 1000]ms and throws catalog_head_behind", async () => {
    vi.useFakeTimers();
    const flush = async () => {
      for (let i = 0; i < 10; i += 1) await Promise.resolve();
    };
    try {
      let calls = 0;
      const fetchJson = Object.assign(
        vi.fn(async () => {
          calls += 1;
          return {
            files: [file(T0 + H / 2)],
            next_cursor: null,
            complete: true,
            catalog_generation: 7,
          };
        }),
        { manifestCacheScope: () => "stale-200-retry-exhaust" },
      );
      observeManifestCommit(fetchJson, { type: "ready", generation: 8 });
      const pending = fetchManifest(fetchJson, iso(T0), iso(T0 + H));
      const settled = expect(pending).rejects.toMatchObject({
        status: 503,
        code: "catalog_head_behind",
      });
      await flush();
      expect(calls).toBe(1);
      await vi.advanceTimersByTimeAsync(250);
      await flush();
      expect(calls).toBe(2);
      await vi.advanceTimersByTimeAsync(1000);
      await settled;
      expect(calls).toBe(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not double-retry catalog_head_behind thrown directly by fetchJson", async () => {
    let calls = 0;
    const fetchJson = Object.assign(
      vi.fn(async () => {
        calls += 1;
        throw new ManifestRequestError(503, "catalog_head_behind");
      }),
      { manifestCacheScope: () => "upstream-503-no-double-retry" },
    );
    observeManifestCommit(fetchJson, { type: "ready", generation: 8 });
    await expect(fetchManifest(fetchJson, iso(T0), iso(T0 + H))).rejects.toMatchObject({
      status: 503,
      code: "catalog_head_behind",
    });
    expect(calls).toBe(1);
  });

  it("resets delta base and sends fresh=1 on stale catalog_generation retry, succeeding when caught up", async () => {
    vi.useFakeTimers();
    const flush = async () => {
      for (let i = 0; i < 10; i += 1) await Promise.resolve();
    };
    try {
      const seenUrls: URL[] = [];
      const baseFile = file(T0 + H / 2);
      const freshFile = file(T0 + 2 * H + H / 2);
      let phase: "seed" | "stale-delta" | "fresh-snapshot" = "seed";
      const fetchJson = Object.assign(
        vi.fn(async (input: string) => {
          const url = new URL(input, "http://x");
          seenUrls.push(url);
          if (phase === "seed") {
            return {
              files: [baseFile],
              next_cursor: null,
              complete: true,
              catalog_generation: 7,
              cache: { gen: 7, from: iso(T0), before: iso(T0 + 2 * H) },
            };
          }
          if (url.searchParams.has("since_generation")) {
            return {
              files: [],
              changes: [],
              summary_partitions: [],
              base_generation: 7,
              catalog_generation: 7,
              next_cursor: null,
              complete: true,
            };
          }
          if (url.searchParams.get("fresh") === "1") {
            phase = "fresh-snapshot";
            return {
              files: [baseFile, freshFile],
              next_cursor: null,
              complete: true,
              catalog_generation: 8,
            };
          }
          return {
            files: [baseFile],
            next_cursor: null,
            complete: true,
            catalog_generation: 7,
          };
        }),
        { manifestCacheScope: () => "stale-delta-fresh-retry-succeed" },
      );

      await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
      seenUrls.length = 0;
      phase = "stale-delta";
      observeManifestCommit(fetchJson, { type: "commit", generation: 8 });

      const pending = fetchManifest(fetchJson, iso(T0), iso(T0 + 3 * H));
      await flush();
      expect(seenUrls).toHaveLength(1);
      expect(seenUrls[0].searchParams.get("since_generation")).toBe("7");
      expect(seenUrls[0].searchParams.get("fresh")).toBeNull();

      await vi.advanceTimersByTimeAsync(250);
      await flush();
      expect(seenUrls).toHaveLength(2);
      expect(seenUrls[1].searchParams.get("since_generation")).toBeNull();
      expect(seenUrls[1].searchParams.get("fresh")).toBe("1");
      expect(seenUrls[1].searchParams.get("from")).toBe(iso(T0));
      expect(seenUrls[1].searchParams.get("to")).toBe(iso(T0 + 3 * H));
      await expect(pending).resolves.toMatchObject({
        files: [baseFile, freshFile],
        catalogGeneration: 8,
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("throws catalog_head_behind after bounded fresh=1 retries when delta and snapshots stay stale", async () => {
    vi.useFakeTimers();
    const flush = async () => {
      for (let i = 0; i < 10; i += 1) await Promise.resolve();
    };
    try {
      const seenUrls: URL[] = [];
      const baseFile = file(T0 + H / 2);
      let seeded = false;
      const fetchJson = Object.assign(
        vi.fn(async (input: string) => {
          const url = new URL(input, "http://x");
          seenUrls.push(url);
          if (seeded && url.searchParams.has("since_generation")) {
            return {
              files: [],
              changes: [],
              summary_partitions: [],
              base_generation: 7,
              catalog_generation: 7,
              next_cursor: null,
              complete: true,
            };
          }
          return {
            files: [baseFile],
            next_cursor: null,
            complete: true,
            catalog_generation: 7,
            cache: { gen: 7, from: iso(T0), before: iso(T0 + 2 * H) },
          };
        }),
        { manifestCacheScope: () => "stale-delta-fresh-retry-exhaust" },
      );

      await fetchManifest(fetchJson, iso(T0), iso(T0 + 2 * H));
      seeded = true;
      seenUrls.length = 0;
      observeManifestCommit(fetchJson, { type: "commit", generation: 8 });

      const pending = fetchManifest(fetchJson, iso(T0), iso(T0 + 3 * H));
      const settled = expect(pending).rejects.toMatchObject({
        status: 503,
        code: "catalog_head_behind",
      });
      await flush();
      expect(seenUrls).toHaveLength(1);
      expect(seenUrls[0].searchParams.get("since_generation")).toBe("7");
      expect(seenUrls[0].searchParams.get("fresh")).toBeNull();

      await vi.advanceTimersByTimeAsync(250);
      await flush();
      expect(seenUrls).toHaveLength(2);
      expect(seenUrls[1].searchParams.get("since_generation")).toBeNull();
      expect(seenUrls[1].searchParams.get("fresh")).toBe("1");

      await vi.advanceTimersByTimeAsync(1000);
      await settled;
      expect(seenUrls).toHaveLength(3);
      expect(seenUrls[2].searchParams.get("since_generation")).toBeNull();
      expect(seenUrls[2].searchParams.get("fresh")).toBe("1");
    } finally {
      vi.useRealTimers();
    }
  });

  it("coalesces concurrent sub-range delta requests onto one covering snapshot delta and reuses it until commit", async () => {
    fakeManifestCacheStorage();
    const scope = '["covering-delta-coalesce","svc"]';
    const baseFrom = iso(T0);
    const baseTo = iso(T0 + 24 * H);
    const f1 = file(T0 + 1 * H);
    const f2 = file(T0 + 7 * H);
    const f3 = file(T0 + 14 * H);
    const f4 = file(T0 + 21 * H);
    const fReplaced = file(T0 + 7 * H + 60_000);
    const fCommit = file(T0 + 21 * H + 60_000);
    const calls: URLSearchParams[] = [];
    let phase: "seed" | "delta1" | "delta2" = "seed";
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (phase === "seed") {
          return {
            files: [f1, f2, f3, f4],
            next_cursor: null,
            complete: true,
            catalog_generation: 10,
          };
        }
        if (phase === "delta1") {
          return {
            files: [],
            changes: [{ generation: 11, files: [fReplaced], replaces: [f2.key] }],
            summary_partitions: [],
            base_generation: 10,
            catalog_generation: 11,
            next_cursor: null,
            complete: true,
          };
        }
        return {
          files: [],
          changes: [{ generation: 12, files: [fCommit], replaces: [] }],
          summary_partitions: [],
          base_generation: 11,
          catalog_generation: 12,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    await fetchManifest(fetchJson, baseFrom, baseTo);
    vi.resetModules();
    const {
      fetchManifest: fetchAfterReload,
      observeManifestCommit: observeAfterReload,
    } = await import("./manifest");
    phase = "delta1";
    calls.length = 0;

    const [r1, r2, r3, r4] = await Promise.all([
      fetchAfterReload(fetchJson, iso(T0 + 1 * H), iso(T0 + 2 * H)),
      fetchAfterReload(fetchJson, iso(T0 + 7 * H), iso(T0 + 8 * H)),
      fetchAfterReload(fetchJson, iso(T0 + 14 * H), iso(T0 + 15 * H)),
      fetchAfterReload(fetchJson, iso(T0 + 21 * H), iso(T0 + 22 * H)),
    ]);

    expect(calls).toHaveLength(1);
    expect(calls[0].get("from")).toBe(baseFrom);
    expect(calls[0].get("to")).toBe(baseTo);
    expect(calls[0].get("since_generation")).toBe("10");
    expect(calls[0].get("previous_from")).toBe(baseFrom);
    expect(calls[0].get("previous_to")).toBe(baseTo);
    expect(keys(r1.files)).toEqual([f1.key]);
    expect(keys(r2.files)).toEqual([fReplaced.key]);
    expect(keys(r3.files)).toEqual([f3.key]);
    expect(keys(r4.files)).toEqual([f4.key]);

    calls.length = 0;
    const seq = await fetchAfterReload(fetchJson, iso(T0 + 14 * H), iso(T0 + 15 * H));
    expect(calls).toHaveLength(0);
    expect(keys(seq.files)).toEqual([f3.key]);

    phase = "delta2";
    observeAfterReload(fetchJson, { type: "commit", generation: 12 });
    const [nextA, nextB] = await Promise.all([
      fetchAfterReload(fetchJson, iso(T0 + 1 * H), iso(T0 + 2 * H)),
      fetchAfterReload(fetchJson, iso(T0 + 21 * H), iso(T0 + 22 * H)),
    ]);
    expect(calls).toHaveLength(1);
    expect(calls[0].get("since_generation")).toBe("11");
    expect(keys(nextA.files)).toEqual([f1.key]);
    expect(keys(nextB.files)).toEqual([f4.key, fCommit.key].sort());
  });

  it("keeps shared covering delta alive when one sub-range waiter aborts", async () => {
    fakeManifestCacheStorage();
    const scope = '["covering-delta-abort","svc"]';
    const baseFrom = iso(T0);
    const baseTo = iso(T0 + 24 * H);
    const f1 = file(T0 + 1 * H);
    const f2 = file(T0 + 12 * H);
    const calls: URLSearchParams[] = [];
    let release!: () => void;
    let deltaSignal: AbortSignal | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const fetchJson = Object.assign(
      vi.fn(async (input: string, signal?: AbortSignal) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (!params.has("since_generation")) {
          return {
            files: [f1, f2],
            next_cursor: null,
            complete: true,
            catalog_generation: 20,
          };
        }
        deltaSignal = signal;
        await gate;
        signal?.throwIfAborted();
        return {
          files: [],
          changes: [],
          summary_partitions: [],
          base_generation: 20,
          catalog_generation: 20,
          next_cursor: null,
          complete: true,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    await fetchManifest(fetchJson, baseFrom, baseTo);
    vi.resetModules();
    const { fetchManifest: fetchAfterReload } = await import("./manifest");
    calls.length = 0;

    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = fetchAfterReload(fetchJson, iso(T0 + 1 * H), iso(T0 + 2 * H), ac1.signal);
    const p2 = fetchAfterReload(fetchJson, iso(T0 + 12 * H), iso(T0 + 13 * H), ac2.signal);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    ac1.abort(new DOMException("cancelled", "AbortError"));
    await expect(p1).rejects.toThrow("cancelled");
    expect(deltaSignal?.aborted).toBe(false);
    release();
    const r2 = await p2;
    expect(keys(r2.files)).toEqual([f2.key]);
    expect(calls).toHaveLength(1);
  });

  it("falls back to per-sub-range snapshots on covering delta error or stale generation", async () => {
    fakeManifestCacheStorage();
    const scope = '["covering-delta-fallback","svc"]';
    const baseFrom = iso(T0);
    const baseTo = iso(T0 + 24 * H);
    const f1 = file(T0 + 1 * H);
    const f2 = file(T0 + 12 * H);
    const calls: URLSearchParams[] = [];
    let deltaMode: "seed" | "fail409" | "stale" = "seed";
    const fetchJson = Object.assign(
      vi.fn(async (input: string) => {
        const params = new URL(input, "http://x").searchParams;
        calls.push(params);
        if (deltaMode === "seed") {
          return {
            files: [f1, f2],
            next_cursor: null,
            complete: true,
            catalog_generation: 30,
          };
        }
        if (params.has("since_generation")) {
          if (deltaMode === "fail409") {
            throw new ManifestRequestError(409, "catalog_resync_required");
          }
          return {
            files: [],
            changes: [],
            summary_partitions: [],
            base_generation: 30,
            catalog_generation: 30,
            next_cursor: null,
            complete: true,
          };
        }
        const from = Date.parse(params.get("from")!);
        return {
          files: from < T0 + 6 * H ? [f1] : [f2],
          next_cursor: null,
          complete: true,
          catalog_generation: deltaMode === "stale" ? 31 : 30,
        };
      }),
      { manifestCacheScope: () => scope },
    );

    await fetchManifest(fetchJson, baseFrom, baseTo);
    vi.resetModules();
    const {
      fetchManifest: fetchAfterReload,
      observeManifestCommit: observeAfterReload,
    } = await import("./manifest");
    calls.length = 0;
    deltaMode = "fail409";

    const [a, b] = await Promise.all([
      fetchAfterReload(fetchJson, iso(T0 + 1 * H), iso(T0 + 2 * H)),
      fetchAfterReload(fetchJson, iso(T0 + 12 * H), iso(T0 + 13 * H)),
    ]);
    expect(keys(a.files)).toEqual([f1.key]);
    expect(keys(b.files)).toEqual([f2.key]);
    expect(calls.filter((c) => c.has("since_generation"))).toHaveLength(1);
    const snapshots409 = calls.filter((c) => !c.has("since_generation"));
    expect(snapshots409).toHaveLength(2);
    expect(snapshots409.map((c) => c.get("from")).sort()).toEqual([iso(T0 + 1 * H), iso(T0 + 12 * H)]);

    vi.useFakeTimers();
    try {
      const flush = async () => {
        for (let i = 0; i < 10; i++) await Promise.resolve();
      };
      await fetchAfterReload(fetchJson, baseFrom, baseTo);
      calls.length = 0;
      deltaMode = "stale";
      observeAfterReload(fetchJson, { type: "commit", generation: 31 });
      const pending = fetchAfterReload(fetchJson, iso(T0 + 1 * H), iso(T0 + 2 * H));
      await flush();
      expect(calls).toHaveLength(1);
      expect(calls[0].get("from")).toBe(baseFrom);
      expect(calls[0].get("since_generation")).toBe("30");
      await vi.advanceTimersByTimeAsync(250);
      await flush();
      expect(calls).toHaveLength(2);
      expect(calls[1].get("fresh")).toBe("1");
      expect(calls[1].get("from")).toBe(iso(T0 + 1 * H));
      const res = await pending;
      expect(keys(res.files)).toEqual([f1.key]);
      expect(res.catalogGeneration).toBe(31);
    } finally {
      vi.useRealTimers();
    }
  });

  it("preserves both disjoint windows across parallel stale-head fresh retries regardless of completion order", async () => {
    for (const trailingFirst of [false, true]) {
      vi.useFakeTimers();
      vi.setSystemTime(T0 + 24 * H);
      try {
        vi.resetModules();
        fakeManifestCacheStorage();
        const {
          clearManifestCache: clearFresh,
          fetchManifest: fetchFresh,
          observeManifestCommit: observeFresh,
        } = await import("./manifest");
        const { drainCatalogManifestStore: drainFresh } = await import("./catalog-manifest");
        clearFresh();
        const scope = `["stale-head-siblings-${trailingFirst ? "tf" : "lf"}","svc"]`;
        const leadingFrom = iso(T0 + 38 * 60_000);
        const leadingTo = iso(T0 + H);
        const trailingFrom = iso(T0 + 23 * H);
        const trailingTo = iso(T0 + 23 * H + 38 * 60_000);
        const trailingFile = file(T0 + 23 * H + 5 * 60_000);

        let releaseSecond!: () => void;
        const secondGate = new Promise<void>((resolve) => {
          releaseSecond = resolve;
        });
        let freshSeen = 0;
        const calls: URLSearchParams[] = [];

        const fetchJson = Object.assign(
          vi.fn(async (url: string) => {
            const params = new URL(url, "http://localhost").searchParams;
            calls.push(params);
            const isFresh = params.get("fresh") === "1";
            const isTrailing = params.get("from") === trailingFrom;
            if (isFresh) {
              freshSeen += 1;
              const isSlow = trailingFirst ? !isTrailing : isTrailing;
              if (isSlow) await secondGate;
            }
            return {
              files: isTrailing ? [trailingFile] : [],
              next_cursor: null,
              complete: true,
              catalog_generation: isFresh || params.has("since_generation") ? 11 : 10,
              ...(params.has("since_generation")
                ? {
                    base_generation: Number(params.get("since_generation")),
                    changes: [],
                    summary_partitions: [],
                  }
                : {}),
            };
          }),
          { manifestCacheScope: () => scope },
        );

        observeFresh(fetchJson, { type: "ready", generation: 11 });
        const pendingLeading = fetchFresh(fetchJson, leadingFrom, leadingTo);
        const pendingTrailing = fetchFresh(fetchJson, trailingFrom, trailingTo);
        for (let step = 0; step < 5 && freshSeen < 2; step++) {
          for (let i = 0; i < 10; i++) await Promise.resolve();
          if (freshSeen < 2) await vi.advanceTimersByTimeAsync(250);
        }
        expect(freshSeen).toBe(2);
        await (trailingFirst ? pendingTrailing : pendingLeading);
        await drainFresh();
        releaseSecond();
        await Promise.all([pendingLeading, pendingTrailing]);
        await drainFresh();

        // Simulate reload (empty in-memory caches, shared CacheStorage) and re-read leading.
        vi.resetModules();
        const {
          fetchManifest: fetchReloaded,
          observeManifestCommit: observeReloaded,
        } = await import("./manifest");
        calls.length = 0;
        observeReloaded(fetchJson, { type: "ready", generation: 11 });
        const leadingReloaded = await fetchReloaded(fetchJson, leadingFrom, leadingTo);
        expect(leadingReloaded.files).toEqual([]);
        expect(leadingReloaded.catalogGeneration).toBe(11);
        expect(calls).toHaveLength(1);
        expect(calls[0].get("since_generation")).toBe("11");
        expect(calls[0].get("from")).toBe(leadingFrom);
        expect(calls[0].get("to")).toBe(leadingTo);
      } finally {
        vi.useRealTimers();
      }
    }
  });
});
