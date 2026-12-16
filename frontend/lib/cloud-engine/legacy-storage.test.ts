import { afterEach, describe, expect, it, vi } from "vitest";

import { clearLegacyBrowserStorage, LEGACY_STORAGE_MARKER } from "./legacy-storage";

function fakeCaches(names: string[]) {
  const live = new Set(names);
  return {
    live,
    api: {
      keys: vi.fn(async () => [...live]),
      delete: vi.fn(async (name: string) => live.delete(name)),
    },
  };
}

function fakeOpfs(entries: string[]) {
  const live = new Set(entries);
  const removeEntry = vi.fn(async (name: string, options?: { recursive?: boolean }) => {
    if (!options?.recursive) throw new Error("expected a recursive removal");
    if (!live.delete(name)) throw new DOMException("missing", "NotFoundError");
  });
  return { live, removeEntry, getDirectory: async () => ({ removeEntry }) };
}

afterEach(() => {
  vi.unstubAllGlobals();
  localStorage.clear();
  sessionStorage.clear();
});

describe("clearLegacyBrowserStorage", () => {
  it("clears per-tab value stats even after a different tab migrated the profile", async () => {
    localStorage.setItem(LEGACY_STORAGE_MARKER, "1");
    sessionStorage.setItem("flp:value-stats:v1:a", "old");
    sessionStorage.setItem("fla:value-stats:v1:a", "keep");
    await clearLegacyBrowserStorage();
    expect(sessionStorage.getItem("flp:value-stats:v1:a")).toBeNull();
    expect(sessionStorage.getItem("fla:value-stats:v1:a")).toBe("keep");
  });

  it("removes the flp-named caches, dashboard keys and OPFS store, keeping saved views and fla storage", async () => {
    const caches = fakeCaches([
      "flp-parquet-v1",
      "flp-parquet-rollup-v4",
      "flp-ops-parquet-v1:alice:admin",
      "flp-manifest-v1:1",
      "fla-parquet-v1",
      "other-app",
    ]);
    const opfs = fakeOpfs(["flp-parquet-opfs-v1", "fla-parquet-opfs-v1"]);
    vi.stubGlobal("caches", caches.api);
    vi.stubGlobal("navigator", { storage: { getDirectory: opfs.getDirectory } });
    localStorage.setItem("flp-dashboard-cache-session", "s");
    localStorage.setItem("flp-dashboard-cache-identity", "i");
    localStorage.setItem("flp-saved-views-v2:svc", "[]");
    localStorage.setItem("fla-dashboard-cache-session", "keep");

    await clearLegacyBrowserStorage();

    expect([...caches.live].sort()).toEqual(["fla-parquet-v1", "other-app"]);
    expect([...opfs.live]).toEqual(["fla-parquet-opfs-v1"]);
    expect(localStorage.getItem("flp-dashboard-cache-session")).toBeNull();
    expect(localStorage.getItem("flp-dashboard-cache-identity")).toBeNull();
    expect(localStorage.getItem("flp-saved-views-v2:svc")).toBe("[]");
    expect(localStorage.getItem("fla-dashboard-cache-session")).toBe("keep");
    expect(localStorage.getItem(LEGACY_STORAGE_MARKER)).toBe("1");
  });

  it("runs once per browser profile", async () => {
    const caches = fakeCaches(["flp-parquet-v1"]);
    vi.stubGlobal("caches", caches.api);
    vi.stubGlobal("navigator", { storage: { getDirectory: fakeOpfs([]).getDirectory } });
    localStorage.setItem(LEGACY_STORAGE_MARKER, "1");

    await clearLegacyBrowserStorage();

    expect(caches.api.keys).not.toHaveBeenCalled();
    expect([...caches.live]).toEqual(["flp-parquet-v1"]);
  });

  it("tolerates a browser without CacheStorage or OPFS and an already missing OPFS store", async () => {
    vi.stubGlobal("caches", undefined);
    vi.stubGlobal("navigator", { storage: { getDirectory: fakeOpfs([]).getDirectory } });
    localStorage.setItem("flp-dashboard-cache-ready", "1");

    await clearLegacyBrowserStorage();

    expect(localStorage.getItem("flp-dashboard-cache-ready")).toBeNull();
    expect(localStorage.getItem(LEGACY_STORAGE_MARKER)).toBe("1");
  });

  it("leaves the marker unset when a deletion fails, so the next load retries", async () => {
    vi.stubGlobal("caches", {
      keys: async () => ["flp-parquet-v1"],
      delete: async () => {
        throw new Error("quota");
      },
    });
    vi.stubGlobal("navigator", { storage: { getDirectory: fakeOpfs([]).getDirectory } });

    await expect(clearLegacyBrowserStorage()).rejects.toThrow("quota");
    expect(localStorage.getItem(LEGACY_STORAGE_MARKER)).toBeNull();
  });
});
