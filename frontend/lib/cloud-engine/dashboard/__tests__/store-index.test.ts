import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { OPFSParquetStore, bumpOpfsEpoch } from "../store-index";
import { browserSource } from "../sources";
import { wholeFileIdentity } from "../projected-read";

describe("store-index", () => {
  beforeEach(() => {
    bumpOpfsEpoch();
    vi.stubGlobal("navigator", {
      storage: {
        persist: vi.fn().mockResolvedValue(true),
        getDirectory: vi.fn(),
      },
    });
  });

  afterEach(() => vi.unstubAllGlobals());

  it("should request navigator.storage.persist on instantiation without blocking", async () => {
    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    const store = new OPFSParquetStore("test");
    await Promise.resolve();
    expect(navigator.storage.persist).toHaveBeenCalled();
  });

  it("evicts only the promoted scoped revision without listing CacheStorage", async () => {
    const key = "processed/part.parquet";
    const file = { key, size: 100, etag: '"current"', start: "", end: "", rows: 1 };
    const urls = new Set<string>();
    const keys = vi.fn(async () => [...urls].map((url) => new Request(new URL(url, "http://localhost"))));
    vi.stubGlobal("caches", { open: async () => ({
      keys, delete: async (url: string) => urls.delete(url), match: async () => undefined,
      put: async (url: string) => { urls.add(url); },
    }) });
    vi.stubGlobal("crypto", { randomUUID: () => "uuid", subtle: { digest: async () => new Uint8Array([1, 2, 3]) } });
    const root = {
      getFileHandle: async () => ({ getFile: async () => ({ size: 100, text: async () => '{"bytes":100,"used":123}' }) }),
    };
    vi.stubGlobal("navigator", {
      storage: { getDirectory: async () => ({ getDirectoryHandle: async () => root }) },
      locks: { request: vi.fn((name, opts, cb) => cb()) },
    });
    const source = browserSource("", { serviceId: "svc" });
    for (const etag of ['"old"', file.etag]) {
      vi.stubGlobal("fetch", async () => new Response(new Uint8Array(100), { headers: { etag } }));
      await source.fetchFile(key, undefined, {
        identity: wholeFileIdentity(source.cacheScope, { ...file, etag }), expectedEtag: etag,
      });
    }
    const revisions = () => [...urls].filter((url) => url.includes("identity="));
    await vi.waitFor(() => expect(revisions()).toHaveLength(2));
    keys.mockClear();
    await source.persistFile!(file);
    expect(keys).not.toHaveBeenCalled();
    expect(revisions()).toHaveLength(1);
    expect(decodeURIComponent(revisions()[0])).toContain("old");
  });

  it("should return direct_io option in PinnedFile when open is called", async () => {
    vi.stubGlobal("crypto", {
      subtle: {
        digest: vi.fn().mockResolvedValue(new Uint8Array([1, 2, 3])),
      },
    });

    const fileHandle = {
      getFile: vi.fn().mockResolvedValue({ size: 100 }),
    };

    const rootHandle = {
      getFileHandle: vi.fn().mockImplementation((name) => {
        if (name.endsWith('.json')) {
          return { getFile: vi.fn().mockResolvedValue({ text: () => JSON.stringify({ bytes: 100, used: 123 }) }) };
        }
        return fileHandle;
      }),
      createWritable: vi.fn().mockResolvedValue({
        write: vi.fn(),
        close: vi.fn(),
      })
    };

    const store = new OPFSParquetStore("test", {
      root: async () => rootHandle as unknown as FileSystemDirectoryHandle,
      locks: {
        request: vi.fn((name, opts, cb) => cb()),
      } as unknown as LockManager,
      directIOThreshold: 50,
    });

    const pinned = await store.open("test-key");
    expect(pinned).not.toBeNull();
    expect(pinned!.direct_io).toBe(true);

    const storeSmall = new OPFSParquetStore("test", {
      root: async () => rootHandle as unknown as FileSystemDirectoryHandle,
      locks: {
        request: vi.fn((name, opts, cb) => cb()),
      } as unknown as LockManager,
      directIOThreshold: 200,
    });

    const pinnedSmall = await storeSmall.open("test-key");
    expect(pinnedSmall!.direct_io).toBe(false);
  });
});
