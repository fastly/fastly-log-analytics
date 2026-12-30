import { afterEach, describe, expect, it, vi } from "vitest";
import {
  MANIFEST_SNAPSHOT_CACHE,
  MANIFEST_SNAPSHOT_MAX_AGE_MS,
  SUMMARY_SNAPSHOT_MAX_AGE_MS,
  deleteManifestSnapshot,
  deleteManifestSnapshots,
  manifestSnapshotUrl,
  persistManifestSnapshot,
  readManifestSnapshot,
  type ManifestSnapshot,
} from "./manifest-store";
import { MAX_IDENTITIES, MAX_MANIFEST_BYTES } from "./catalog-manifest";
import { readStoreError } from "./file-store";

const scope = '["https://example.test","session","service"]';
const cacheKey = JSON.stringify([scope, "request", "raw", false]);
const otherCacheKey = JSON.stringify(["fetch:2", "request", "raw", false]);
const from = "2026-01-10T00:00:00.000Z";
const to = "2026-01-11T00:00:00.000Z";

function snapshot(): ManifestSnapshot {
  return {
    from,
    to,
    generation: 7,
    manifest: {
      files: [{ key: "f1", start: from, end: to, size: 10, rows: 1 }],
      complete: true,
      catalogGeneration: 7,
    },
  };
}

function fakeCaches(initial: Record<string, Record<string, Response>> = {}) {
  const entries = new Map(
    Object.entries(initial).map(([name, responses]) => [
      name,
      new Map(Object.entries(responses)),
    ]),
  );
  const deleted = vi.fn(async (name: string) => entries.delete(name));
  const open = vi.fn(async (name: string) => {
    let responses = entries.get(name);
    if (!responses) {
      responses = new Map();
      entries.set(name, responses);
    }
    return {
      match: vi.fn(async (url: string) => responses.get(url)?.clone()),
      put: vi.fn(async (url: string, response: Response) => {
        responses.set(url, response.clone());
      }),
      delete: vi.fn(async (url: string) => responses.delete(url)),
    } as unknown as Cache;
  });
  vi.stubGlobal("caches", { open, delete: deleted });
  return { entries, open, deleted };
}

afterEach(() => vi.unstubAllGlobals());

describe("manifest snapshots", () => {
  it("round-trips a complete scoped generation snapshot", async () => {
    fakeCaches();
    await persistManifestSnapshot(cacheKey, snapshot());
    expect(await readManifestSnapshot(cacheKey, Date.now())).toEqual(
      snapshot(),
    );
  });

  it("round-trips a listing with inline summaries under its summaries scope", async () => {
    fakeCaches();
    const summariesKey = JSON.stringify([scope, "request", "raw", true]);
    const withSummaries: ManifestSnapshot = {
      ...snapshot(),
      manifest: {
        ...snapshot().manifest,
        summaryFiles: [
          { key: "s1", start: from, end: to, size: 5, rows: 1, kind: "day" },
        ],
        summaryRange: { from, to },
      },
    };
    await persistManifestSnapshot(summariesKey, withSummaries);
    expect(await readManifestSnapshot(summariesKey, Date.now())).toEqual(
      withSummaries,
    );
    await persistManifestSnapshot(cacheKey, withSummaries);
    expect(await readManifestSnapshot(cacheKey, Date.now())).toBeNull();
    const otherRange = {
      ...withSummaries,
      manifest: {
        ...withSummaries.manifest,
        summaryRange: { from, to: "2026-01-12T00:00:00.000Z" },
      },
    };
    const otherKey = JSON.stringify(["other", "request", "raw", true]);
    await persistManifestSnapshot(otherKey, otherRange);
    expect(await readManifestSnapshot(otherKey, Date.now())).toBeNull();
  });

  it.each([
    "not-json",
    JSON.stringify([scope, "request", "summary", true]),
    JSON.stringify([scope, "rum", "summary", false]),
    JSON.stringify([scope, "request", "raw", true]),
    JSON.stringify([scope, "request", "raw", false, "extra"]),
  ])("rejects unsupported cache scope %s", async (invalidCacheKey) => {
    const { entries } = fakeCaches();
    await persistManifestSnapshot(invalidCacheKey, snapshot());
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.size ?? 0).toBe(0);

    const url = manifestSnapshotUrl(invalidCacheKey);
    entries.set(
      MANIFEST_SNAPSHOT_CACHE,
      new Map([
        [
          url,
          new Response(
            JSON.stringify({
              formatVersion: 1,
              cacheKey: invalidCacheKey,
              savedAt: Date.now(),
              snapshot: snapshot(),
            }),
          ),
        ],
      ]),
    );
    expect(await readManifestSnapshot(invalidCacheKey)).toBeNull();
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(url)).toBe(false);
  });

  it("persists and reloads closed-hour request summary snapshots with bounded TTL", async () => {
    const { entries } = fakeCaches();
    vi.useFakeTimers({ toFake: ["Date"] });
    const now = Date.parse("2026-01-11T02:30:00.000Z");
    vi.setSystemTime(now);
    const summaryKey = JSON.stringify([scope, "request", "summary", false]);
    const closed: ManifestSnapshot = {
      from,
      to,
      generation: 7,
      manifest: {
        files: [
          {
            key: "processed/summary_bundle/request/day_bundle=1.parquet",
            start: from,
            end: to,
            size: 10,
            rows: 1,
            kind: "day",
            sources: 24,
          },
        ],
        complete: true,
        catalogGeneration: 7,
      },
    };
    try {
      await persistManifestSnapshot(summaryKey, closed);
      expect(await readManifestSnapshot(summaryKey, now + SUMMARY_SNAPSHOT_MAX_AGE_MS - 1)).toEqual(
        closed,
      );
      expect(await readManifestSnapshot(summaryKey, now + SUMMARY_SNAPSHOT_MAX_AGE_MS)).toBeNull();
      expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(manifestSnapshotUrl(summaryKey))).toBe(false);

      // Open-hour summary snapshot must be rejected.
      const openEnd = "2026-01-11T03:00:00.000Z";
      await persistManifestSnapshot(summaryKey, {
        ...closed,
        to: openEnd,
        manifest: {
          ...closed.manifest,
          files: [{ ...closed.manifest.files[0], end: openEnd }],
        },
      });
      expect(await readManifestSnapshot(summaryKey, now)).toBeNull();

      // Summary-view snapshots must not carry raw-mode summaryFiles/summaryRange.
      await persistManifestSnapshot(summaryKey, {
        ...closed,
        manifest: {
          ...closed.manifest,
          summaryFiles: [],
          summaryRange: { from, to },
        },
      });
      expect(await readManifestSnapshot(summaryKey, now)).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  it("persists and reloads compacted raw files carrying nonnegative integer sources", async () => {
    fakeCaches();
    const compacted = {
      ...snapshot(),
      manifest: {
        ...snapshot().manifest,
        files: [{ ...snapshot().manifest.files[0], sources: 12 }],
      },
    };
    await persistManifestSnapshot(cacheKey, compacted);
    expect(await readManifestSnapshot(cacheKey)).toEqual(compacted);
  });

  it.each([
    ["kind", "hour"],
    ["sources", -1],
    ["sources", 1.5],
    ["sources", "2"],
  ])("rejects raw files carrying summary-only or invalid %s (%s)", async (field, value) => {
    const { entries } = fakeCaches();
    const summaryFile = { ...snapshot().manifest.files[0], [field]: value };
    const invalid = {
      ...snapshot(),
      manifest: { ...snapshot().manifest, files: [summaryFile] },
    };

    await persistManifestSnapshot(cacheKey, invalid);
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.size ?? 0).toBe(0);

    const url = manifestSnapshotUrl(cacheKey);
    entries.set(
      MANIFEST_SNAPSHOT_CACHE,
      new Map([
        [
          url,
          new Response(
            JSON.stringify({
              formatVersion: 1,
              cacheKey,
              savedAt: Date.now(),
              snapshot: invalid,
            }),
          ),
        ],
      ]),
    );
    expect(await readManifestSnapshot(cacheKey)).toBeNull();
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(url)).toBe(false);
  });

  it("rejects and removes expired, wrong-scope, incomplete, or invalid raw records", async () => {
    const { entries } = fakeCaches();
    const original = snapshot();
    const savedAt = Date.now();
    const url = manifestSnapshotUrl(cacheKey);
    const records = [
      {
        formatVersion: 1,
        cacheKey,
        savedAt: savedAt - MANIFEST_SNAPSHOT_MAX_AGE_MS,
        snapshot: original,
      },
      {
        formatVersion: 1,
        cacheKey: otherCacheKey,
        savedAt,
        snapshot: original,
      },
      {
        formatVersion: 1,
        cacheKey,
        savedAt,
        snapshot: {
          ...original,
          manifest: { ...original.manifest, complete: false },
        },
      },
      {
        formatVersion: 1,
        cacheKey,
        savedAt,
        snapshot: {
          ...original,
          manifest: { ...original.manifest, summaryFiles: [] },
        },
      },
      {
        formatVersion: 1,
        cacheKey,
        savedAt,
        snapshot: {
          ...original,
          manifest: {
            ...original.manifest,
            files: [
              {
                ...original.manifest.files[0],
                start: "not-an-instant",
              },
            ],
          },
        },
      },
      {
        formatVersion: 1,
        cacheKey,
        savedAt,
        snapshot: {
          ...original,
          manifest: {
            ...original.manifest,
            files: [null],
          },
        },
      },
    ];

    for (const record of records) {
      entries.set(
        MANIFEST_SNAPSHOT_CACHE,
        new Map([[url, new Response(JSON.stringify(record))]]),
      );
      expect(await readManifestSnapshot(cacheKey, savedAt)).toBeNull();
      expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(url)).toBe(false);
    }
  });

  it("rejects records over the byte and identity limits", async () => {
    const { entries } = fakeCaches();
    const savedAt = Date.now();
    const url = manifestSnapshotUrl(cacheKey);
    const original = snapshot();
    const files = [
      {
        ...original.manifest.files[0],
        key: "x".repeat(MAX_MANIFEST_BYTES),
      },
    ];
    entries.set(
      MANIFEST_SNAPSHOT_CACHE,
      new Map([
        [
          url,
          new Response(
            JSON.stringify({
              formatVersion: 1,
              cacheKey,
              savedAt,
              snapshot: {
                ...original,
                manifest: { ...original.manifest, files },
              },
            }),
          ),
        ],
      ]),
    );
    expect(await readManifestSnapshot(cacheKey, savedAt)).toBeNull();

    files[0] = { ...files[0], key: "f0" };
    files.push(
      ...Array.from({ length: MAX_IDENTITIES }, (_, index) => ({
        ...original.manifest.files[0],
        key: `f${index + 1}`,
      })),
    );
    entries.set(
      MANIFEST_SNAPSHOT_CACHE,
      new Map([
        [
          url,
          new Response(
            JSON.stringify({
              formatVersion: 1,
              cacheKey,
              savedAt,
              snapshot: {
                ...original,
                manifest: { ...original.manifest, files },
              },
            }),
          ),
        ],
      ]),
    );
    expect(await readManifestSnapshot(cacheKey, savedAt)).toBeNull();
  }, 15_000);

  it.each([
    ["malformed JSON", "{not-json"],
    ["wrong format", JSON.stringify({ formatVersion: 2 })],
    [
      "unsafe generation",
      JSON.stringify({
        formatVersion: 1,
        cacheKey,
        savedAt: Date.now(),
        snapshot: {
          ...snapshot(),
          generation: Number.MAX_SAFE_INTEGER + 1,
        },
      }),
    ],
    [
      "generation mismatch",
      JSON.stringify({
        formatVersion: 1,
        cacheKey,
        savedAt: Date.now(),
        snapshot: {
          ...snapshot(),
          manifest: {
            ...snapshot().manifest,
            catalogGeneration: 8,
          },
        },
      }),
    ],
  ])("falls back for %s persisted data", async (_name, body) => {
    const url = manifestSnapshotUrl(cacheKey);
    const { entries } = fakeCaches({
      [MANIFEST_SNAPSHOT_CACHE]: { [url]: new Response(body) },
    });

    await expect(
      readManifestSnapshot(cacheKey, Date.now()),
    ).resolves.toBeNull();
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(url)).toBe(false);
  });

  it("falls back and records CacheStorage failures", async () => {
    const { entries, open } = fakeCaches();
    open.mockImplementation(async (name: string) => {
      if (name === MANIFEST_SNAPSHOT_CACHE)
        throw new Error("cache unavailable");
      let responses = entries.get(name);
      if (!responses) {
        responses = new Map();
        entries.set(name, responses);
      }
      return {
        match: vi.fn(async (url: string) => responses.get(url)?.clone()),
        put: vi.fn(async (url: string, response: Response) => {
          responses.set(url, response.clone());
        }),
        delete: vi.fn(async (url: string) => responses.delete(url)),
      } as unknown as Cache;
    });

    expect(await readManifestSnapshot(cacheKey)).toBeNull();
    expect(await readStoreError()).toMatchObject({
      cache: MANIFEST_SNAPSHOT_CACHE,
      key: `manifest:read:${cacheKey}`,
      message: "Error: cache unavailable",
    });
  });

  it("refuses invalid writes without persisting them", async () => {
    const { entries } = fakeCaches();
    await persistManifestSnapshot(cacheKey, {
      ...snapshot(),
      manifest: { ...snapshot().manifest, complete: false },
    });
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.size ?? 0).toBe(0);
    expect(await readStoreError()).toMatchObject({
      cache: MANIFEST_SNAPSHOT_CACHE,
      key: `manifest:write:${cacheKey}`,
    });
  });

  it.each([
    [
      "write",
      async () => {
        const { open } = fakeCaches();
        const original = await open(MANIFEST_SNAPSHOT_CACHE);
        open.mockImplementation(async (name: string) =>
          name === MANIFEST_SNAPSHOT_CACHE
            ? ({
                match: original.match,
                delete: original.delete,
                put: vi
                  .fn()
                  .mockRejectedValue(new Error("cache write unavailable")),
              } as unknown as Cache)
            : original,
        );
        return () => persistManifestSnapshot(cacheKey, snapshot());
      },
    ],
    [
      "delete",
      async () => {
        const { open } = fakeCaches();
        const original = await open(MANIFEST_SNAPSHOT_CACHE);
        open.mockImplementation(async (name: string) =>
          name === MANIFEST_SNAPSHOT_CACHE
            ? ({
                match: original.match,
                put: original.put,
                delete: vi
                  .fn()
                  .mockRejectedValue(new Error("cache delete unavailable")),
              } as unknown as Cache)
            : original,
        );
        return () => deleteManifestSnapshot(cacheKey);
      },
    ],
    [
      "clear",
      async () => {
        const { deleted } = fakeCaches();
        deleted.mockRejectedValue(new Error("cache clear unavailable"));
        return () => deleteManifestSnapshots();
      },
    ],
  ])(
    "resolves and records a rejected CacheStorage %s",
    async (action, setup) => {
      const operate = await setup();

      const outcome = await operate();
      if (action === "delete" || action === "clear")
        expect(outcome).toBe(false);
      else expect(outcome).toBeUndefined();
      expect(await readStoreError()).toMatchObject({
        cache: MANIFEST_SNAPSHOT_CACHE,
        key: `manifest:${action}:${action === "clear" ? "*" : cacheKey}`,
      });
    },
  );

  it("deletes only the selected scoped record", async () => {
    const { entries } = fakeCaches();
    await persistManifestSnapshot(cacheKey, snapshot());
    await persistManifestSnapshot(otherCacheKey, snapshot());
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.size).toBe(2);

    await expect(deleteManifestSnapshot(cacheKey)).resolves.toBe(true);

    expect(
      entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(manifestSnapshotUrl(cacheKey)),
    ).toBe(false);
    expect(
      entries
        .get(MANIFEST_SNAPSHOT_CACHE)
        ?.has(manifestSnapshotUrl(otherCacheKey)),
    ).toBe(true);
  });

  it("deletes the snapshot cache namespace", async () => {
    const { deleted } = fakeCaches();
    await persistManifestSnapshot(cacheKey, snapshot());

    await expect(deleteManifestSnapshots()).resolves.toBe(true);

    expect(deleted).toHaveBeenCalledWith(MANIFEST_SNAPSHOT_CACHE);
  });

  it("skips CacheStorage and error telemetry writes when bumpStoreMetaEpoch runs during persistManifestSnapshot or storageEstimate", async () => {
    const { bumpStoreMetaEpoch } = await import("./file-store");
    const { entries, open } = fakeCaches();

    let releaseEstimate: () => void = () => {};
    let notifyEstimateStarted: () => void = () => {};
    vi.stubGlobal("navigator", {
      storage: {
        estimate: async () => {
          notifyEstimateStarted?.();
          await new Promise<void>((r) => {
            releaseEstimate = r;
          });
          return { usage: 50, quota: 1_000_000 };
        },
      },
    });

    open.mockImplementationOnce(async (name: string) => {
      if (name === MANIFEST_SNAPSHOT_CACHE) {
        throw new Error("401 unauthorized manifest write");
      }
      return { match: vi.fn(), put: vi.fn(), delete: vi.fn() } as unknown as Cache;
    });

    const estimateStarted = new Promise<void>((r) => {
      notifyEstimateStarted = r;
    });
    const pendingPersist = persistManifestSnapshot(cacheKey, snapshot());
    await estimateStarted;
    bumpStoreMetaEpoch();
    releaseEstimate?.();
    await pendingPersist;

    expect(entries.size).toBe(0);
    expect(await readStoreError()).toBeNull();
  });

  it("bails out of mid-flight stale writes and deletes without resurrecting entries after clear", async () => {
    const { bumpStoreMetaEpoch } = await import("./file-store");
    const { clearRequestLogCaches } = await import("./sources");
    const { entries, open, deleted } = fakeCaches();
    const baseCaches = globalThis.caches;
    vi.stubGlobal("caches", {
      ...baseCaches,
      keys: vi.fn(async () => [...entries.keys()]),
    });

    // Mid-flight write paused in caches.open must bail out once epoch advances.
    let releaseWriteOpen: () => void = () => {};
    let notifyWriteOpenStarted: () => void = () => {};
    const writeOpenStarted = new Promise<void>((r) => {
      notifyWriteOpenStarted = r;
    });
    const stalePut = vi.fn(async () => {});
    open.mockImplementationOnce(async () => {
      notifyWriteOpenStarted();
      await new Promise<void>((r) => {
        releaseWriteOpen = r;
      });
      return {
        match: vi.fn(),
        put: stalePut,
        delete: vi.fn(),
      } as unknown as Cache;
    });
    const pendingWrite = persistManifestSnapshot(cacheKey, snapshot());
    await writeOpenStarted;
    bumpStoreMetaEpoch();
    releaseWriteOpen();
    await pendingWrite;
    expect(stalePut).not.toHaveBeenCalled();
    expect(entries.size).toBe(0);

    // Mid-flight deleteManifestSnapshot paused in caches.open must bail out once epoch advances.
    await persistManifestSnapshot(cacheKey, snapshot());
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(manifestSnapshotUrl(cacheKey))).toBe(true);
    let releaseDeleteOpen: () => void = () => {};
    let notifyDeleteOpenStarted: () => void = () => {};
    const deleteOpenStarted = new Promise<void>((r) => {
      notifyDeleteOpenStarted = r;
    });
    const staleDelete = vi.fn(async () => true);
    open.mockImplementationOnce(async () => {
      notifyDeleteOpenStarted();
      await new Promise<void>((r) => {
        releaseDeleteOpen = r;
      });
      return {
        match: vi.fn(),
        put: vi.fn(),
        delete: staleDelete,
      } as unknown as Cache;
    });
    const pendingDelete = deleteManifestSnapshot(cacheKey);
    await deleteOpenStarted;
    bumpStoreMetaEpoch();
    releaseDeleteOpen();
    await expect(pendingDelete).resolves.toBe(true);
    expect(staleDelete).not.toHaveBeenCalled();
    expect(entries.get(MANIFEST_SNAPSHOT_CACHE)?.has(manifestSnapshotUrl(cacheKey))).toBe(true);

    // deleteManifestSnapshots must bail out if epoch advances before caches.delete runs.
    let bumped = false;
    const origDesc = Object.getOwnPropertyDescriptor(globalThis, "caches");
    Object.defineProperty(globalThis, "caches", {
      configurable: true,
      get: () => {
        if (!bumped) {
          bumped = true;
          bumpStoreMetaEpoch();
        }
        return { open: vi.fn(), delete: deleted, keys: vi.fn(async () => []) };
      },
    });
    try {
      await expect(deleteManifestSnapshots()).resolves.toBe(true);
      expect(deleted).not.toHaveBeenCalled();
      expect(entries.has(MANIFEST_SNAPSHOT_CACHE)).toBe(true);
    } finally {
      if (origDesc) {
        Object.defineProperty(globalThis, "caches", origDesc);
      }
    }

    // clearRequestLogCaches must drain in-flight cache.put and delete legacy :e* buckets.
    entries.set(
      `${MANIFEST_SNAPSHOT_CACHE}:e3`,
      new Map([[manifestSnapshotUrl(cacheKey), new Response("{}")]]),
    );
    let releasePut: () => void = () => {};
    let notifyPutStarted: () => void = () => {};
    const putStarted = new Promise<void>((r) => {
      notifyPutStarted = r;
    });
    let putPending = false;
    open.mockImplementationOnce(async (name: string) => ({
      match: vi.fn(async (url: string) => entries.get(name)?.get(url)?.clone()),
      delete: vi.fn(async (url: string) => entries.get(name)?.delete(url) ?? false),
      put: vi.fn(async (url: string, response: Response) => {
        putPending = true;
        notifyPutStarted();
        await new Promise<void>((r) => {
          releasePut = r;
        });
        putPending = false;
        let bucket = entries.get(name);
        if (!bucket) {
          bucket = new Map();
          entries.set(name, bucket);
        }
        bucket.set(url, response.clone());
      }),
    }) as unknown as Cache);
    const inFlightPersist = persistManifestSnapshot(otherCacheKey, snapshot());
    await putStarted;
    let clearResolvedWhilePutPending = false;
    const clearing = clearRequestLogCaches().then(() => {
      if (putPending) clearResolvedWhilePutPending = true;
    });
    await new Promise((r) => setTimeout(r, 0));
    expect(clearResolvedWhilePutPending).toBe(false);
    releasePut();
    await Promise.all([inFlightPersist, clearing]);
    expect(clearResolvedWhilePutPending).toBe(false);
    expect(entries.has(MANIFEST_SNAPSHOT_CACHE)).toBe(false);
    expect(entries.has(`${MANIFEST_SNAPSHOT_CACHE}:e3`)).toBe(false);
    expect(entries.size).toBe(0);
  });

  it("persists snapshots in MANIFEST_SNAPSHOT_CACHE across epoch bumps so warm reloads on epoch 0 read them", async () => {
    const { bumpStoreMetaEpoch, currentStoreMetaEpoch } = await import("./file-store");
    const { manifestSnapshotCacheName } = await import("./manifest-store");
    const { entries } = fakeCaches();

    const epochBefore = currentStoreMetaEpoch();
    bumpStoreMetaEpoch();
    bumpStoreMetaEpoch();
    bumpStoreMetaEpoch();
    expect(currentStoreMetaEpoch()).toBe(epochBefore + 3);
    expect(manifestSnapshotCacheName()).toBe(MANIFEST_SNAPSHOT_CACHE);

    await persistManifestSnapshot(cacheKey, snapshot());
    expect([...entries.keys()]).toEqual([MANIFEST_SNAPSHOT_CACHE]);

    vi.resetModules();
    const freshFileStore = await import("./file-store");
    const freshManifestStore = await import("./manifest-store");
    expect(freshFileStore.currentStoreMetaEpoch()).toBe(0);
    await expect(
      freshManifestStore.readManifestSnapshot(cacheKey, Date.now()),
    ).resolves.toEqual(snapshot());
  });
});
