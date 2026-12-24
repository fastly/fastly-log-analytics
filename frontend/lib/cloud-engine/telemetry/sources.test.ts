// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { OpsRangeUnsupportedError, readLogs } from "./engine";
import {
  browserOpsSource,
  clearOpsCaches,
  OPS_FOLD_CACHE_PREFIX,
  opsCacheName,
  opsFoldCacheName,
  syncOpsCacheForSession,
} from "./sources";
import { CACHE_NAME, browserSource, clearRequestLogCaches } from "../dashboard/sources";
import { readStoreError, STORE_META_CACHE } from "../dashboard/file-store";
import { createIngestLifecycleFold } from "./ingest-lifecycle";

function installMemoryCaches() {
  const buckets = new Map<string, Map<string, Response>>();
  vi.stubGlobal("caches", {
    async open(name: string) {
      let store = buckets.get(name);
      if (!store) {
        store = new Map();
        buckets.set(name, store);
      }
      return {
        async match(req: RequestInfo | URL) {
          return store!.get(String(req))?.clone();
        },
        async put(req: RequestInfo | URL, res: Response) {
          store!.set(String(req), res.clone());
        },
        async delete(req: RequestInfo | URL) {
          return store!.delete(String(req));
        },
        async keys() {
          return [...store!.keys()].map((u) => new Request(u));
        },
      };
    },
    async keys() {
      return [...buckets.keys()];
    },
    async delete(name: string) {
      return buckets.delete(name);
    },
  });
  return buckets;
}

describe("browserOpsSource fetchFile deduplication", () => {
  beforeEach(async () => {
    installMemoryCaches();
    await clearOpsCaches();
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });
  });

  afterEach(async () => {
    await clearOpsCaches();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("deduplicates concurrent cold-cache fetchFile calls across separate browserOpsSource instances", async () => {
    const payload = new Uint8Array([10, 20, 30, 40]);
    let resolveFetch!: (res: Response) => void;
    const fetchMock = vi.fn(
      () =>
        new Promise<Response>((resolve) => {
          resolveFetch = resolve;
        }),
    );
    vi.stubGlobal("fetch", fetchMock);

    const key = "processed/ops/fos_usage/year=2026/month=11/day=24/window=1-2-a-n1.parquet";
    const src24h = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const src7d = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const src30d = browserOpsSource("http://localhost", { user: "alice", role: "admin" });

    const p1 = src24h.fetchFile(key);
    const p2 = src7d.fetchFile(key);
    const p3 = src30d.fetchFile(key);

    await new Promise((r) => setTimeout(r, 10));
    expect(fetchMock).toHaveBeenCalledTimes(1);

    resolveFetch(
      new Response(payload, {
        status: 200,
        headers: { "x-fla-cdn-cache": "HIT" },
      }),
    );

    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);
    expect(new Uint8Array(r1.bytes)).toEqual(payload);
    expect(new Uint8Array(r2.bytes)).toEqual(payload);
    expect(new Uint8Array(r3.bytes)).toEqual(payload);
    expect(r1.bytes).not.toBe(r2.bytes);
    expect(r1.cached).toBe(false);
    expect(r1.cdn).toBe("HIT");
    expect(r2.cached).toBe(true);
    expect(r3.cached).toBe(true);

    const r4 = await src24h.fetchFile(key);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(r4.cached).toBe(true);
    expect(new Uint8Array(r4.bytes)).toEqual(payload);
  });

  it("fetches overlapping Parquet files once during concurrent 24h, 7d, and 30d readLogs calls", async () => {
    const sharedKey =
      "processed/ops/fos_usage/year=2026/month=11/day=24/hour=00/window=100-104-a-n1.parquet";
    const weekKey =
      "processed/ops/fos_usage/year=2026/month=11/day=20/hour=00/window=200-204-b-n1.parquet";
    const monthKey =
      "processed/ops/fos_usage/year=2026/month=11/day=01/hour=00/window=300-304-c-n1.parquet";

    const makeParquet = (ts: number, id: string) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(ts)] },
          { name: "event_id", type: "STRING", data: [id] },
        ],
        codec: "SNAPPY",
      });

    const bytesByKey: Record<string, ArrayBuffer> = {
      [sharedKey]: await makeParquet(Date.parse("2026-11-24T00:30:00Z"), "e-shared"),
      [weekKey]: await makeParquet(Date.parse("2026-11-20T00:30:00Z"), "e-week"),
      [monthKey]: await makeParquet(Date.parse("2026-11-01T00:30:00Z"), "e-month"),
    };

    const fileFetchUrls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input));
        if (url.pathname.startsWith("/api/logs/")) {
          return new Response(JSON.stringify({ rows: [], next_cursor: null }), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        }
        if (url.pathname === "/api/files") {
          const from = url.searchParams.get("from")!;
          const files =
            from === "2026-11-23T00:00:00.000Z"
              ? [{ key: sharedKey, start: "2026-11-24T00:00:00Z", end: "2026-11-24T01:00:00Z", size: 1, rows: 1 }]
              : from === "2026-11-17T00:00:00.000Z"
                ? [
                    { key: sharedKey, start: "2026-11-24T00:00:00Z", end: "2026-11-24T01:00:00Z", size: 1, rows: 1 },
                    { key: weekKey, start: "2026-11-20T00:00:00Z", end: "2026-11-20T01:00:00Z", size: 1, rows: 1 },
                  ]
                : [
                    { key: sharedKey, start: "2026-11-24T00:00:00Z", end: "2026-11-24T01:00:00Z", size: 1, rows: 1 },
                    { key: weekKey, start: "2026-11-20T00:00:00Z", end: "2026-11-20T01:00:00Z", size: 1, rows: 1 },
                    { key: monthKey, start: "2026-11-01T00:00:00Z", end: "2026-11-01T01:00:00Z", size: 1, rows: 1 },
                  ];
          return new Response(
            JSON.stringify({ files, next_cursor: null, complete: true }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.pathname === "/api/file" || url.pathname.startsWith("/fos/")) {
          const key = url.pathname.startsWith("/fos/")
            ? decodeURIComponent(url.pathname.slice(5))
            : url.searchParams.get("key")!;
          fileFetchUrls.push(key);
          await new Promise((r) => setTimeout(r, 15));
          return new Response(bytesByKey[key], { status: 200 });
        }
        throw new Error(`Unexpected URL: ${url}`);
      }),
    );

    const id = { user: "alice", role: "admin" };
    const [r24h, r7d, r30d] = await Promise.all([
      readLogs(browserOpsSource("http://localhost", id), "fos_usage", {
        from: "2026-11-23T00:00:00.000Z",
        to: "2026-11-24T01:00:00.000Z",
      }),
      readLogs(browserOpsSource("http://localhost", id), "fos_usage", {
        from: "2026-11-17T00:00:00.000Z",
        to: "2026-11-24T01:00:00.000Z",
      }),
      readLogs(browserOpsSource("http://localhost", id), "fos_usage", {
        from: "2026-10-25T00:00:00.000Z",
        to: "2026-11-24T01:00:00.000Z",
      }),
    ]);

    expect(r24h.rows.map((r) => r.event_id)).toEqual(["e-shared"]);
    expect(r7d.rows.map((r) => r.event_id)).toEqual(["e-shared", "e-week"]);
    expect(r30d.rows.map((r) => r.event_id)).toEqual(["e-shared", "e-week", "e-month"]);
    expect(fileFetchUrls.sort()).toEqual([monthKey, sharedKey, weekKey].sort());
  });

  it("keeps the shared fetch alive when one caller aborts, and aborts it when all callers abort", async () => {
    let observedSignal: AbortSignal | undefined;
    let resolveFetch!: (res: Response) => void;
    const fetchMock = vi.fn((_input: RequestInfo | URL, init?: RequestInit) => {
      observedSignal = init?.signal ?? undefined;
      return new Promise<Response>((resolve) => {
        resolveFetch = resolve;
      });
    });
    vi.stubGlobal("fetch", fetchMock);

    const srcA = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const srcB = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const key = "processed/ops/cron_runs/part-abort.parquet";

    const ctrlA = new AbortController();
    const ctrlB = new AbortController();
    const pA = srcA.fetchFile(key, ctrlA.signal);
    const pB = srcB.fetchFile(key, ctrlB.signal);

    await new Promise((r) => setTimeout(r, 10));
    expect(fetchMock).toHaveBeenCalledTimes(1);

    ctrlA.abort();
    await expect(pA).rejects.toMatchObject({ name: "AbortError" });
    expect(observedSignal?.aborted).toBe(false);

    resolveFetch(new Response(new Uint8Array([7, 8]), { status: 200 }));
    const resB = await pB;
    expect(new Uint8Array(resB.bytes)).toEqual(new Uint8Array([7, 8]));

    const key2 = "processed/ops/cron_runs/part-abort-all.parquet";
    const ctrlC = new AbortController();
    const ctrlD = new AbortController();
    const pC = srcA.fetchFile(key2, ctrlC.signal);
    const pD = srcB.fetchFile(key2, ctrlD.signal);
    await new Promise((r) => setTimeout(r, 10));
    ctrlC.abort();
    ctrlD.abort();
    await expect(pC).rejects.toMatchObject({ name: "AbortError" });
    await expect(pD).rejects.toMatchObject({ name: "AbortError" });
    expect(observedSignal?.aborted).toBe(true);
  });

  it("does not share in-flight fetches across different user/role identities", async () => {
    const resolvers: Array<(res: Response) => void> = [];
    const fetchMock = vi.fn(
      () =>
        new Promise<Response>((resolve) => {
          resolvers.push(resolve);
        }),
    );
    vi.stubGlobal("fetch", fetchMock);

    const key = "processed/ops/fos_usage/part-identity.parquet";
    const aliceSrc = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const bobSrc = browserOpsSource("http://localhost", { user: "bob", role: "analyst" });

    const pAlice = aliceSrc.fetchFile(key);
    const pBob = bobSrc.fetchFile(key);
    await new Promise((r) => setTimeout(r, 10));

    expect(fetchMock).toHaveBeenCalledTimes(2);
    resolvers[0](new Response(new Uint8Array([1]), { status: 200 }));
    resolvers[1](new Response(new Uint8Array([2]), { status: 200 }));
    const [rAlice, rBob] = await Promise.all([pAlice, pBob]);
    expect(new Uint8Array(rAlice.bytes)).toEqual(new Uint8Array([1]));
    expect(new Uint8Array(rBob.bytes)).toEqual(new Uint8Array([2]));
  });

  it("scopes file reads to the explicit service", async () => {
    const fetchMock = vi.fn((_input: RequestInfo | URL) => Promise.resolve(new Response(new Uint8Array([1]), { status: 200 })));
    vi.stubGlobal("fetch", fetchMock);
    const source = browserOpsSource(
      "http://localhost",
      { user: "alice", role: "admin" },
      { serviceId: "service-a" },
    );

    await source.fetchFile("processed/ops/fos_usage/part-service.parquet");

    expect(String(fetchMock.mock.calls[0]?.[0])).toContain("service_id=service-a");
    expect(source.cacheScope).toContain("service-a");
  });

  it("aborts shared in-flight fetches on clearOpsCaches and does not cache failures", async () => {
    let observedSignal: AbortSignal | undefined;
    let resolveFirst!: (res: Response) => void;
    const fetchMock = vi.fn((_input: RequestInfo | URL, init?: RequestInit) => {
      observedSignal = init?.signal ?? undefined;
      return new Promise<Response>((resolve) => {
        resolveFirst = resolve;
      });
    });
    vi.stubGlobal("fetch", fetchMock);

    const key = "processed/ops/ingest_files/part-clear.parquet";
    const srcA = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const srcB = browserOpsSource("http://localhost", { user: "alice", role: "admin" });

    const pA = srcA.fetchFile(key);
    const pB = srcB.fetchFile(key);
    await new Promise((r) => setTimeout(r, 10));
    expect(fetchMock).toHaveBeenCalledTimes(1);

    await clearOpsCaches();
    expect(observedSignal?.aborted).toBe(true);
    resolveFirst(new Response(new Uint8Array([1, 2, 3]), { status: 200 }));
    await expect(pA).rejects.toMatchObject({ name: "AbortError" });
    await expect(pB).rejects.toMatchObject({ name: "AbortError" });

    let attempt = 0;
    const retryMock = vi.fn(async () => {
      attempt += 1;
      if (attempt === 1) return new Response("boom", { status: 500 });
      return new Response(new Uint8Array([42]), { status: 200 });
    });
    vi.stubGlobal("fetch", retryMock);
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });

    const srcC = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const srcD = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const [f1, f2] = await Promise.allSettled([
      srcC.fetchFile(key),
      srcD.fetchFile(key),
    ]);
    expect(f1.status).toBe("rejected");
    expect(f2.status).toBe("rejected");
    expect(retryMock).toHaveBeenCalledTimes(1);

    const ok = await srcC.fetchFile(key);
    expect(retryMock).toHaveBeenCalledTimes(2);
    expect(new Uint8Array(ok.bytes)).toEqual(new Uint8Array([42]));
  });

  it("fetchRange sends Range headers, validates 206, deduplicates/caches ranges, slices CacheStorage hits, and rejects 200", async () => {
    const payload = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    const file = {
      key: "processed/ops/ingest_files/range-test.parquet",
      start: "2026-11-24T00:00:00Z",
      end: "2026-11-24T01:00:00Z",
      size: payload.byteLength,
      rows: 1,
    };
    let resolveRange!: (res: Response) => void;
    const rangeHeaders: string[] = [];
    const fetchMock = vi.fn((_input: RequestInfo | URL, init?: RequestInit) => {
      const headers = new Headers(init?.headers);
      rangeHeaders.push(headers.get("range") ?? "");
      return new Promise<Response>((resolve) => {
        resolveRange = resolve;
      });
    });
    vi.stubGlobal("fetch", fetchMock);

    const srcA = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const srcB = browserOpsSource("http://localhost", { user: "alice", role: "admin" });

    const p1 = srcA.fetchRange!(file, 2, 6);
    const p2 = srcB.fetchRange!(file, 2, 6);
    await new Promise((r) => setTimeout(r, 10));
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(rangeHeaders).toEqual(["bytes=2-5"]);

    resolveRange(
      new Response(payload.slice(2, 6), {
        status: 206,
        headers: {
          "content-range": `bytes 2-5/${payload.byteLength}`,
          "x-fla-cdn-cache": "HIT",
        },
      }),
    );
    const [r1, r2] = await Promise.all([p1, p2]);
    expect(new Uint8Array(r1.bytes)).toEqual(new Uint8Array([2, 3, 4, 5]));
    expect(new Uint8Array(r2.bytes)).toEqual(new Uint8Array([2, 3, 4, 5]));
    expect(r1.cached).toBe(false);
    expect(r1.cdn).toBe("HIT");
    expect(r2.cached).toBe(true);

    // 2. Subsequent identical range hits in-memory range cache with 0 network calls.
    const r3 = await srcA.fetchRange!(file, 2, 6);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(r3.cached).toBe(true);
    expect(new Uint8Array(r3.bytes)).toEqual(new Uint8Array([2, 3, 4, 5]));

    const full200Mock = vi.fn(
      async () => new Response(payload, { status: 200 }),
    );
    vi.stubGlobal("fetch", full200Mock);
    await expect(srcA.fetchRange!(file, 6, 10)).rejects.toBeInstanceOf(
      OpsRangeUnsupportedError,
    );

    await srcA.fetchFile(file.key);
    expect(full200Mock).toHaveBeenCalledTimes(2);
    const fromCache = await srcA.fetchRange!(file, 6, 10);
    expect(full200Mock).toHaveBeenCalledTimes(2);
    expect(fromCache.cached).toBe(true);
    expect(new Uint8Array(fromCache.bytes)).toEqual(new Uint8Array([6, 7, 8, 9]));
  });

  it("buffers response.arrayBuffer() before cache.put(), strips Vary headers, avoids response.clone(), and awaits put before resolving", async () => {
    const events: string[] = [];
    let releasePut!: () => void;
    const putBlocked = new Promise<void>((resolve) => {
      releasePut = resolve;
    });
    const store = new Map<string, Response>();
    vi.stubGlobal("caches", {
      async open() {
        return {
          async match(req: RequestInfo | URL) {
            return store.get(String(req))?.clone();
          },
          async put(req: RequestInfo | URL, res: Response) {
            events.push("put:start");
            await putBlocked;
            store.set(String(req), res);
            events.push("put:end");
          },
          async delete(req: RequestInfo | URL) {
            return store.delete(String(req));
          },
          async keys() {
            return [...store.keys()].map((u) => new Request(u));
          },
        };
      },
      async keys() {
        return [];
      },
      async delete() {
        return true;
      },
    });

    const payload = new Uint8Array([11, 22, 33, 44]);
    const cloneSpy = vi.fn(() => {
      throw new Error("response.clone() must not be called");
    });
    const fakeResponse = {
      ok: true,
      status: 200,
      headers: new Headers({
        "content-type": "application/vnd.apache.parquet",
        etag: '"etag-1"',
        vary: "Cookie",
        "x-fla-cdn-cache": "HIT",
      }),
      clone: cloneSpy,
      async arrayBuffer() {
        events.push("arrayBuffer");
        return payload.buffer.slice(0);
      },
    } as unknown as Response;
    vi.stubGlobal("fetch", vi.fn(async () => fakeResponse));

    const src = browserOpsSource("http://localhost", {
      user: "alice",
      role: "admin",
    });
    const key = "processed/ops/ingest_files/overlap.parquet";
    let resolved = false;
    const pending = src.fetchFile(key).then((res) => {
      resolved = true;
      return res;
    });

    await new Promise((r) => setTimeout(r, 10));
    expect(events).toEqual(["arrayBuffer", "put:start"]);
    expect(cloneSpy).not.toHaveBeenCalled();
    expect(resolved).toBe(false);

    releasePut();
    const res = await pending;
    expect(events).toEqual(["arrayBuffer", "put:start", "put:end"]);
    expect(new Uint8Array(res.bytes)).toEqual(payload);
    const stored = [...store.values()][0];
    expect(stored.status).toBe(200);
    expect(stored.headers.get("content-type")).toBe("application/vnd.apache.parquet");
    expect(stored.headers.get("etag")).toBe('"etag-1"');
    expect(stored.headers.get("vary")).toBeNull();
    const storedBytes = await stored.arrayBuffer();
    expect(storedBytes).not.toBe(res.bytes);
    expect(new Uint8Array(storedBytes)).toEqual(payload);
  });

  it("records cache.put failures via recordStoreError without failing fetchFile", async () => {
    const buckets = installMemoryCaches();
    const metaStore = new Map<string, Response>();
    buckets.set("fla-parquet-meta-v1", metaStore);
    const opsName = opsCacheName("alice", "admin");
    vi.stubGlobal("caches", {
      async open(name: string) {
        let store = buckets.get(name);
        if (!store) {
          store = new Map();
          buckets.set(name, store);
        }
        return {
          async match(req: RequestInfo | URL) {
            return store!.get(String(req))?.clone();
          },
          async put(req: RequestInfo | URL, res: Response) {
            if (name === opsName) {
              throw new DOMException("Quota exceeded", "QuotaExceededError");
            }
            store!.set(String(req), res.clone());
          },
          async delete(req: RequestInfo | URL) {
            return store!.delete(String(req));
          },
          async keys() {
            return [...store!.keys()].map((u) => new Request(u));
          },
        };
      },
      async keys() {
        return [...buckets.keys()];
      },
      async delete(name: string) {
        return buckets.delete(name);
      },
    });

    const payload = new Uint8Array([5, 6, 7, 8]);
    vi.stubGlobal(
      "fetch",
      vi.fn(
        async () =>
          new Response(payload, {
            status: 200,
            headers: { "content-type": "application/vnd.apache.parquet" },
          }),
      ),
    );

    const key = "processed/ops/ingest_files/put-fail.parquet";
    const src = browserOpsSource("http://localhost", {
      user: "alice",
      role: "admin",
    });
    const res = await src.fetchFile(key);
    expect(new Uint8Array(res.bytes)).toEqual(payload);
    expect(res.cached).toBe(false);

    const recorded = await readStoreError();
    expect(recorded).not.toBeNull();
    expect(recorded?.cache).toBe(opsName);
    expect(recorded?.key).toBe(key);
    expect(recorded?.bytes).toBe(payload.byteLength);
    expect(recorded?.message).toContain("QuotaExceededError");
  });

  it("persists, evicts, and clears ingest folds in OPS_FOLD_CACHE_PREFIX without polluting cachedKeys", async () => {
    const buckets = installMemoryCaches();
    const src = browserOpsSource("http://localhost", {
      user: "alice",
      role: "admin",
    });
    const key = "processed/ops/ingest_files/year=2026/month=11/day=11/compact=1-2-c1-n1.parquet";
    const fold = createIngestLifecycleFold();
    fold.rowCount = 1;
    fold.minTs = 1000;
    fold.maxTs = 1000;
    fold.deletedParquetKeys.add("processed/request/old.parquet");

    await src.writeIngestFold!(key, fold);
    expect(buckets.has(`${OPS_FOLD_CACHE_PREFIX}alice:admin`)).toBe(true);
    expect(await src.cachedKeys()).toEqual([]);

    const loaded = await src.readIngestFold!(key);
    expect(loaded).not.toBeNull();
    expect(loaded!.rowCount).toBe(1);
    expect([...loaded!.deletedParquetKeys]).toEqual(["processed/request/old.parquet"]);

    await src.evict(key);
    expect(await src.readIngestFold!(key)).toBeNull();

    await src.writeIngestFold!(key, fold);
    await clearOpsCaches({ user: "alice" });
    expect(buckets.has(`${OPS_FOLD_CACHE_PREFIX}alice:admin`)).toBe(false);
  });

  it("persists, validates signatures, and evicts day-level ingest folds in OPS_FOLD_CACHE_PREFIX", async () => {
    const buckets = installMemoryCaches();
    const src = browserOpsSource("http://localhost", {
      user: "alice",
      role: "admin",
    });
    const dir = "processed/ops/ingest_files/year=2026/month=11/day=11/";
    const key = `${dir}compact=1-2-c1-n1.parquet`;
    const fold = createIngestLifecycleFold();
    fold.rowCount = 1;
    fold.minTs = 1000;
    fold.maxTs = 1000;
    fold.deletedParquetKeys.add("processed/request/old.parquet");

    await src.writeIngestDayFold!(dir, "raw-no-del", "sig-v1", fold);
    expect(buckets.has(`${OPS_FOLD_CACHE_PREFIX}alice:admin`)).toBe(true);
    expect(await src.cachedKeys()).toEqual([]);

    expect(await src.readIngestDayFold!(dir, "raw-no-del", "sig-v2")).toBeNull();
    expect(await src.readIngestDayFold!(dir, "raw", "sig-v1")).toBeNull();

    const loaded = await src.readIngestDayFold!(dir, "raw-no-del", "sig-v1");
    expect(loaded).not.toBeNull();
    expect(loaded!.rowCount).toBe(1);
    expect([...loaded!.deletedParquetKeys]).toEqual(["processed/request/old.parquet"]);

    await src.evict(key);
    expect(await src.readIngestDayFold!(dir, "raw-no-del", "sig-v1")).toBeNull();
  });

  it("retries transient network TypeErrors in fetchJson, fetchFile, and fetchRange", async () => {
    const payload = new Uint8Array([9, 8, 7, 6]);
    const file = {
      key: "processed/ops/fos_usage/retry-test.parquet",
      start: "2026-11-24T00:00:00Z",
      end: "2026-11-24T01:00:00Z",
      size: payload.byteLength,
      rows: 1,
    };
    let calls = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        calls += 1;
        if (calls % 2 === 1) throw new TypeError("Failed to fetch");
        const url = String(input);
        if (url.endsWith("/api/ops-test")) {
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        }
        if (url.includes("range")) {
          return new Response(payload.slice(0, 2), {
            status: 206,
            headers: { "content-range": `bytes 0-1/${payload.byteLength}` },
          });
        }
        return new Response(payload, { status: 200 });
      }),
    );

    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const json = (await src.fetchJson("/api/ops-test")) as { ok: boolean };
    expect(json.ok).toBe(true);
    const full = await src.fetchFile(file.key);
    expect(new Uint8Array(full.bytes)).toEqual(payload);
    const rangeFile = { ...file, key: "processed/ops/fos_usage/retry-range.parquet" };
    const part = await src.fetchRange!(rangeFile, 0, 2);
    expect(new Uint8Array(part.bytes)).toEqual(new Uint8Array([9, 8]));
    expect(calls).toBe(6);
  });

  it("retries transient HTTP 503 responses in fetchJson, fetchFile, and fetchRange", async () => {
    const payload = new Uint8Array([9, 8, 7, 6]);
    const file = {
      key: "processed/ops/fos_usage/retry-http-503.parquet",
      start: "2026-11-24T00:00:00Z",
      end: "2026-11-24T01:00:00Z",
      size: payload.byteLength,
      rows: 1,
    };
    let calls = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        calls += 1;
        if (calls % 2 === 1) return new Response("busy", { status: 503 });
        const url = String(input);
        if (url.endsWith("/api/ops-http-test")) {
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        }
        if (url.includes("range")) {
          return new Response(payload.slice(0, 2), {
            status: 206,
            headers: { "content-range": `bytes 0-1/${payload.byteLength}` },
          });
        }
        return new Response(payload, { status: 200 });
      }),
    );

    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const json = (await src.fetchJson("/api/ops-http-test")) as { ok: boolean };
    expect(json.ok).toBe(true);
    const full = await src.fetchFile(file.key);
    expect(new Uint8Array(full.bytes)).toEqual(payload);
    const rangeFile = { ...file, key: "processed/ops/fos_usage/retry-http-503-range.parquet" };
    const part = await src.fetchRange!(rangeFile, 0, 2);
    expect(new Uint8Array(part.bytes)).toEqual(new Uint8Array([9, 8]));
    expect(calls).toBe(6);
  });

  it("persists HTTP 206 ops ranges in OPS_FOLD_CACHE_PREFIX across reloads, invalidates on etag change, and evicts by key", async () => {
    const payload = new Uint8Array([10, 11, 12, 13, 14, 15, 16, 17]);
    const file = {
      key: "processed/ops/fos_usage/year=2026/month=11/day=24/compact=1-2-c1-n1.parquet",
      start: "2026-11-24T00:00:00Z",
      end: "2026-11-24T01:00:00Z",
      size: payload.byteLength,
      rows: 1,
      etag: "etag-v1",
    };
    const otherFile = {
      key: "processed/ops/fos_usage/year=2026/month=11/day=23/compact=1-2-c1-n1.parquet",
      start: "2026-11-23T00:00:00Z",
      end: "2026-11-23T01:00:00Z",
      size: payload.byteLength,
      rows: 1,
      etag: "etag-other",
    };
    const v2Payload = new Uint8Array([20, 21, 22, 23, 24, 25, 26, 27]);
    let networkCalls = 0;
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
      networkCalls += 1;
      const url = String(_input);
      const body = url.includes("day=24") && networkCalls > 2 ? v2Payload : payload;
      const headers = new Headers(init?.headers);
      expect(headers.get("range")).toBe("bytes=2-5");
      return new Response(body.slice(2, 6), {
        status: 206,
        headers: {
          "content-range": `bytes 2-5/${body.byteLength}`,
          etag: url.includes("day=24") && networkCalls > 2 ? "etag-v2" : "etag-v1",
        },
      });
    });
    vi.stubGlobal("fetch", fetchMock);

    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const first = await src.fetchRange!(file, 2, 6);
    expect(new Uint8Array(first.bytes)).toEqual(new Uint8Array([12, 13, 14, 15]));
    expect(first.cached).toBe(false);
    expect(networkCalls).toBe(1);
    expect(await src.cachedKeys()).toEqual([]);

    const other = await src.fetchRange!(otherFile, 2, 6);
    expect(other.cached).toBe(false);
    expect(networkCalls).toBe(2);

    // Simulate reload with a fresh module heap sharing the same CacheStorage backing store.
    vi.resetModules();
    const freshSources = await import("./sources");
    const reloadedSrc = freshSources.browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const warm = await reloadedSrc.fetchRange!(file, 2, 6);
    expect(warm.cached).toBe(true);
    expect(new Uint8Array(warm.bytes)).toEqual(new Uint8Array([12, 13, 14, 15]));
    expect(networkCalls).toBe(2);

    // ETag change must miss both in-memory and CacheStorage entries.
    const revised = await reloadedSrc.fetchRange!({ ...file, etag: "etag-v2" }, 2, 6);
    expect(revised.cached).toBe(false);
    expect(new Uint8Array(revised.bytes)).toEqual(new Uint8Array([22, 23, 24, 25]));
    expect(networkCalls).toBe(3);

    // ETag-scoped fosDeletions fold persists separately and evict(key) clears both range and fold entries for that key only.
    await reloadedSrc.writeFosDeletionsFold!(
      file.key,
      { rowCount: 1, minTs: 1000, maxTs: 1000, rows: [] },
      undefined,
      "etag-v2",
    );
    expect(await reloadedSrc.readFosDeletionsFold!(file.key, undefined, "etag-v1")).toBeNull();
    expect(await reloadedSrc.readFosDeletionsFold!(file.key, undefined, "etag-v2")).not.toBeNull();

    await reloadedSrc.evict(file.key);
    expect(await reloadedSrc.readFosDeletionsFold!(file.key, undefined, "etag-v2")).toBeNull();
    const afterEvict = await reloadedSrc.fetchRange!({ ...file, etag: "etag-v2" }, 2, 6);
    expect(afterEvict.cached).toBe(false);
    expect(networkCalls).toBe(4);

    // Unrelated file's persisted range remains intact.
    const otherWarm = await reloadedSrc.fetchRange!(otherFile, 2, 6);
    expect(otherWarm.cached).toBe(true);
    expect(networkCalls).toBe(4);
    await freshSources.clearOpsCaches();
  });
});

describe("browserOpsSource quota recovery", () => {
  const MiB = 1024 * 1024;

  function installQuotaCaches(
    putFailure?: (name: string, attempt: number, url: string) => unknown | null,
  ) {
    const buckets = new Map<string, Map<string, Response>>();
    const openedCaches: string[] = [];
    const putAttempts = new Map<string, number>();
    const retryBytes = new Map<string, number>();
    vi.stubGlobal("caches", {
      async open(name: string) {
        openedCaches.push(name);
        let store = buckets.get(name);
        if (!store) {
          store = new Map();
          buckets.set(name, store);
        }
        return {
          async match(req: RequestInfo | URL) {
            return store!.get(String(req))?.clone();
          },
          async put(req: RequestInfo | URL, res: Response) {
            const url = String(req);
            const attempt = (putAttempts.get(name) ?? 0) + 1;
            putAttempts.set(name, attempt);
            const failure = putFailure?.(name, attempt, url);
            if (failure) throw failure;
            const buf = await res.clone().arrayBuffer();
            retryBytes.set(name, buf.byteLength);
            store!.set(url, res.clone());
          },
          async delete(req: RequestInfo | URL) {
            return store!.delete(String(req));
          },
          async keys() {
            return [...store!.keys()].map((u) => new Request(u));
          },
        };
      },
      async keys() {
        return [...buckets.keys()];
      },
      async delete(name: string) {
        return buckets.delete(name);
      },
    });
    return { buckets, openedCaches, putAttempts, retryBytes };
  }

  async function seedParquetCache(
    buckets: Map<string, Map<string, Response>>,
    entries: Array<{ key: string; at: number; bytes: number }>,
  ) {
    const parquetBucket = new Map<string, Response>();
    const index: Record<string, [number, number]> = {};
    for (const item of entries) {
      parquetBucket.set(
        `http://localhost/fos/${item.key}`,
        new Response(new Uint8Array([1]), {
          status: 200,
          headers: { "content-length": String(item.bytes) },
        }),
      );
      index[item.key] = [item.at, item.bytes];
    }
    buckets.set(CACHE_NAME, parquetBucket);
    const metaBucket = buckets.get(STORE_META_CACHE) ?? new Map<string, Response>();
    metaBucket.set(
      "/__fla_store_index?v=1",
      new Response(JSON.stringify(index), {
        headers: { "content-type": "application/json" },
      }),
    );
    buckets.set(STORE_META_CACHE, metaBucket);
  }

  beforeEach(async () => {
    await clearOpsCaches();
    await clearRequestLogCaches();
  });

  afterEach(async () => {
    await clearOpsCaches();
    await clearRequestLogCaches();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("evicts oldest unpinned fla-parquet-v1 entries while sparing pinned keys and retries fetchFile put once", async () => {
    const opsName = opsCacheName("alice", "admin");
    const { buckets, putAttempts, retryBytes } = installQuotaCaches((name, attempt) =>
      name === opsName && attempt === 1
        ? new DOMException("Quota exceeded", "QuotaExceededError")
        : null,
    );
    vi.stubGlobal("navigator", {
      storage: { estimate: vi.fn(async () => ({ usage: 0, quota: 100 * MiB })) },
    });
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });

    const pinnedKey = "processed/request/year=2026/month=11/day=24/pinned.parquet";
    const oldKey = "processed/request/year=2026/month=11/day=20/old.parquet";
    const midKey = "processed/request/year=2026/month=11/day=21/mid.parquet";
    const newerKey = "processed/request/year=2026/month=11/day=22/newer.parquet";
    await seedParquetCache(buckets, [
      { key: pinnedKey, at: 500, bytes: 2 * MiB },
      { key: oldKey, at: 1000, bytes: 3 * MiB },
      { key: midKey, at: 2000, bytes: 2 * MiB },
      { key: newerKey, at: 3000, bytes: 2 * MiB },
    ]);

    const dash = browserSource("http://localhost");
    await dash.pruneCache!(
      {
        complete: false,
        files: [{ key: pinnedKey, start: "", end: "", size: 2 * MiB, rows: 1 }],
      },
      0,
      1,
    );

    const payload = new Uint8Array([1, 2, 3, 4, 5]);
    vi.stubGlobal("fetch", vi.fn(async () => new Response(payload, { status: 200 })));
    const key = "processed/ops/ingest_files/quota-recover.parquet";
    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const res = await src.fetchFile(key);

    expect(new Uint8Array(res.bytes)).toEqual(payload);
    expect(putAttempts.get(opsName)).toBe(2);
    expect(retryBytes.get(opsName)).toBe(payload.byteLength);
    expect(await readStoreError()).toBeNull();
    const remaining = [...(buckets.get(CACHE_NAME)?.keys() ?? [])];
    expect(remaining).toContain(`http://localhost/fos/${pinnedKey}`);
    expect(remaining).toContain(`http://localhost/fos/${newerKey}`);
    expect(remaining).not.toContain(`http://localhost/fos/${oldKey}`);
    expect(remaining).not.toContain(`http://localhost/fos/${midKey}`);
    expect(await src.cachedKeys()).toEqual([key]);
  });

  it("evicts unpinned fla-parquet-v1 entries and retries fetchRange foldCache.put once", async () => {
    const foldName = opsFoldCacheName("alice", "admin");
    const { buckets, putAttempts, retryBytes } = installQuotaCaches((name, attempt) =>
      name === foldName && attempt === 1
        ? new DOMException("Quota exceeded", "QuotaExceededError")
        : null,
    );
    vi.stubGlobal("navigator", {
      storage: { estimate: vi.fn(async () => ({ usage: null, quota: null })) },
    });
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });

    const oldKey = "processed/request/year=2026/month=11/day=20/range-old.parquet";
    await seedParquetCache(buckets, [{ key: oldKey, at: 1000, bytes: 4 * MiB }]);

    const payload = new Uint8Array([10, 11, 12, 13, 14, 15]);
    const file = {
      key: "processed/ops/fos_usage/quota-range.parquet",
      start: "2026-11-24T00:00:00Z",
      end: "2026-11-24T01:00:00Z",
      size: payload.byteLength,
      rows: 1,
      etag: "etag-1",
    };
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        new Response(payload.slice(1, 5), {
          status: 206,
          headers: { "content-range": `bytes 1-4/${payload.byteLength}`, etag: "etag-1" },
        }),
      ),
    );
    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const part = await src.fetchRange!(file, 1, 5);

    expect(new Uint8Array(part.bytes)).toEqual(new Uint8Array([11, 12, 13, 14]));
    expect(putAttempts.get(foldName)).toBe(2);
    expect(retryBytes.get(foldName)).toBe(4);
    expect(buckets.get(CACHE_NAME)?.size ?? 0).toBe(0);
    expect(buckets.get(foldName)?.size ?? 0).toBe(1);
    expect(await readStoreError()).toBeNull();
  });

  it("evicts unpinned fla-parquet-v1 entries and retries writePersistedFold once without a live browserSource", async () => {
    vi.resetModules();
    const freshOps = await import("./sources");
    const freshStore = await import("../dashboard/file-store");
    const foldName = freshOps.opsFoldCacheName("alice", "admin");
    const { buckets, putAttempts, retryBytes } = installQuotaCaches((name, attempt) =>
      name === foldName && attempt === 1
        ? new DOMException("Quota exceeded", "QuotaExceededError")
        : null,
    );
    vi.stubGlobal("navigator", {
      storage: { estimate: vi.fn(async () => ({ usage: 0, quota: 100 * MiB })) },
    });
    await freshOps.clearOpsCaches();
    await freshOps.syncOpsCacheForSession({ userId: "alice", role: "admin" });

    const oldKey = "processed/request/year=2026/month=11/day=20/worker-old.parquet";
    await seedParquetCache(buckets, [{ key: oldKey, at: 1000, bytes: 4 * MiB }]);

    const src = freshOps.browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const key = "processed/ops/ingest_files/quota-fold.parquet";
    const fold = createIngestLifecycleFold();
    fold.rowCount = 3;
    fold.minTs = 1000;
    fold.maxTs = 3000;
    await src.writeIngestFold!(key, fold);

    expect(putAttempts.get(foldName)).toBe(2);
    expect(retryBytes.get(foldName)).toBeGreaterThan(0);
    expect(buckets.get(CACHE_NAME)?.size ?? 0).toBe(0);
    expect((await src.readIngestFold!(key))?.rowCount).toBe(3);
    expect(await freshStore.readStoreError()).toBeNull();
    await freshOps.clearOpsCaches();
  });

  it("stops after one retry and records the error when retry still throws QuotaExceededError", async () => {
    const foldName = opsFoldCacheName("alice", "admin");
    const { buckets, putAttempts } = installQuotaCaches((name) =>
      name === foldName
        ? new DOMException("Quota exceeded", "QuotaExceededError")
        : null,
    );
    vi.stubGlobal("navigator", {
      storage: { estimate: vi.fn(async () => ({ usage: 9 * MiB, quota: 10 * MiB })) },
    });
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });
    await seedParquetCache(buckets, [
      { key: "processed/request/year=2026/month=11/day=20/evict-me.parquet", at: 1000, bytes: 1024 },
    ]);

    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const key = "processed/ops/ingest_files/retry-fail.parquet";
    await src.writeIngestFold!(key, createIngestLifecycleFold());

    expect(putAttempts.get(foldName)).toBe(2);
    expect(buckets.get(CACHE_NAME)?.size ?? 0).toBe(0);
    expect(await readStoreError()).toMatchObject({
      cache: foldName,
      key,
      message: expect.stringContaining("QuotaExceededError"),
      usage: 9 * MiB,
      quota: 10 * MiB,
    });
  });

  it("records non-quota errors on writePersistedFold and fetchRange without evicting or retrying", async () => {
    const foldName = opsFoldCacheName("alice", "admin");
    const { buckets, putAttempts } = installQuotaCaches((name) =>
      name === foldName ? new TypeError("disk io failed") : null,
    );
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });
    await seedParquetCache(buckets, [
      { key: "processed/request/year=2026/month=11/day=20/keep-me.parquet", at: 1000, bytes: 1024 },
    ]);

    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    const foldKey = "processed/ops/ingest_files/non-quota-fold.parquet";
    await src.writeIngestFold!(foldKey, createIngestLifecycleFold());

    expect(putAttempts.get(foldName)).toBe(1);
    expect(buckets.get(CACHE_NAME)?.size).toBe(1);
    expect(await readStoreError()).toMatchObject({
      cache: foldName,
      key: foldKey,
      message: expect.stringContaining("disk io failed"),
    });

    const payload = new Uint8Array([1, 2, 3, 4]);
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        new Response(payload.slice(0, 2), {
          status: 206,
          headers: { "content-range": "bytes 0-1/4", etag: "etag-1" },
        }),
      ),
    );
    const rangeKey = "processed/ops/fos_usage/non-quota-range.parquet";
    await src.fetchRange!(
      { key: rangeKey, start: "", end: "", size: 4, rows: 1, etag: "etag-1" },
      0,
      2,
    );
    expect(putAttempts.get(foldName)).toBe(2);
    expect(buckets.get(CACHE_NAME)?.size).toBe(1);
    expect(await readStoreError()).toMatchObject({
      cache: foldName,
      key: rangeKey,
      message: expect.stringContaining("disk io failed"),
    });
  });

  it("does not estimate storage or open fla-parquet-v1 when cache writes succeed", async () => {
    const { openedCaches } = installQuotaCaches();
    const estimateSpy = vi.fn(async () => ({ usage: 0, quota: 100 * MiB }));
    vi.stubGlobal("navigator", { storage: { estimate: estimateSpy } });
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });

    const payload = new Uint8Array([1, 2, 3, 4]);
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        if (new Headers(init?.headers).get("range")) {
          return new Response(payload.slice(0, 2), {
            status: 206,
            headers: { "content-range": "bytes 0-1/4", etag: "e1" },
          });
        }
        return new Response(payload, { status: 200 });
      }),
    );

    const src = browserOpsSource("http://localhost", { user: "alice", role: "admin" });
    await src.fetchFile("processed/ops/ingest_files/ok.parquet");
    await src.fetchRange!(
      { key: "processed/ops/fos_usage/ok-range.parquet", start: "", end: "", size: 4, rows: 1, etag: "e1" },
      0,
      2,
    );
    await src.writeIngestFold!(
      "processed/ops/ingest_files/ok-fold.parquet",
      createIngestLifecycleFold(),
    );

    expect(estimateSpy).not.toHaveBeenCalled();
    expect(openedCaches).not.toContain(CACHE_NAME);
    expect(await readStoreError()).toBeNull();
  });
});

describe("browserOpsSource route via and server_timing telemetry", () => {
  beforeEach(async () => {
    installMemoryCaches();
    await clearOpsCaches();
    await syncOpsCacheForSession({ userId: "alice", role: "admin" });
  });

  afterEach(async () => {
    await clearOpsCaches();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("stamps via and server_timing on fetchFile, fetchRange, and fetchJson", async () => {
    const calls: Array<Record<string, unknown>> = [];
    const payload = new Uint8Array([1, 2, 3, 4]);
    const timing = "app;dur=3.5, cdn-cache;desc=HIT";
    const fetcher = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const isRange = new Headers(init?.headers).get("range") !== null;
      if (url.includes("/api/ops-manifest")) {
        return new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { "content-type": "application/json", "server-timing": timing, "x-fla-vcpu-ms": "9" },
        });
      }
      if (url.includes("miss-no-vcpu")) {
        return new Response(isRange ? payload.slice(0, 2) : payload, {
          status: isRange ? 206 : 200,
          headers: {
            "x-fla-cdn-cache": "MISS",
            "server-timing": timing,
            ...(isRange ? { "content-range": "bytes 0-1/4", etag: "e1" } : {}),
          },
        });
      }
      if (url.includes("hit-no-vcpu")) {
        return new Response(isRange ? payload.slice(0, 2) : payload, {
          status: isRange ? 206 : 200,
          headers: {
            "x-fla-cdn-cache": "HIT",
            "server-timing": timing,
            ...(isRange ? { "content-range": "bytes 0-1/4", etag: "e1" } : {}),
          },
        });
      }
      return new Response(isRange ? payload.slice(0, 2) : payload, {
        status: isRange ? 206 : 200,
        headers: {
          "x-fla-cdn-cache": "HIT",
          "x-fla-vcpu-ms": "12",
          "server-timing": timing,
          ...(isRange ? { "content-range": "bytes 0-1/4", etag: "e1" } : {}),
        },
      });
    });
    vi.stubGlobal("fetch", fetcher);

    const src = browserOpsSource(
      "http://localhost",
      { user: "alice", role: "admin" },
      { onApiCall: (call) => calls.push(call) },
    );

    await src.fetchFile("processed/ops/fos_usage/miss-no-vcpu.parquet");
    await src.fetchFile("processed/ops/fos_usage/hit-no-vcpu.parquet");
    await src.fetchFile("processed/ops/fos_usage/hit-with-vcpu.parquet");
    await src.fetchRange!(
      { key: "processed/ops/fos_usage/range-miss-no-vcpu.parquet", start: "", end: "", size: 4, rows: 1, etag: "e1" },
      0,
      2,
    );
    await src.fetchRange!(
      { key: "processed/ops/fos_usage/range-hit-no-vcpu.parquet", start: "", end: "", size: 4, rows: 1, etag: "e1" },
      0,
      2,
    );
    await src.fetchRange!(
      { key: "processed/ops/fos_usage/range-hit-with-vcpu.parquet", start: "", end: "", size: 4, rows: 1, etag: "e1" },
      0,
      2,
    );
    await src.fetchJson("/api/ops-manifest");

    const expectedTiming = [
      { name: "app", dur: 3.5 },
      { name: "cdn-cache", desc: "HIT" },
    ];
    expect(calls).toMatchObject([
      { source: "FOS S3", via: "cdn", server_timing: expectedTiming },
      { source: "CDN Cache", via: "cdn", server_timing: expectedTiming },
      { via: "compute", vcpu_ms: 12, server_timing: expectedTiming },
      { source: "FOS S3", via: "cdn", server_timing: expectedTiming },
      { source: "CDN Cache", via: "cdn", server_timing: expectedTiming },
      { via: "compute", vcpu_ms: 12, server_timing: expectedTiming },
      { source: "Compute API", via: "compute", vcpu_ms: 9, server_timing: expectedTiming },
    ]);
  });
});
