import { describe, it, expect, vi, beforeEach } from "vitest";
import { OPFSParquetStore, bumpOpfsEpoch } from "../store-index";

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

  it("should request navigator.storage.persist on instantiation without blocking", async () => {
    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    const store = new OPFSParquetStore("test");
    // wait a tick
    await Promise.resolve();
    expect(navigator.storage.persist).toHaveBeenCalled();
  });

  it("should return direct_io option in PinnedFile when open is called", async () => {
    // We will stub necessary methods to test PinnedFile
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
