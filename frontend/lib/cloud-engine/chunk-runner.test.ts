import { describe, expect, it, vi } from "vitest";
import { streamCloudRange } from "./chunk-runner";
import { CloudBudgetError, ensureCloudRange } from "./range-loader";
import { getDuckDBEngine, type DuckDBReadContext } from "./dashboard/duckdb";

vi.mock("./range-loader", async (importOriginal) => ({
  ...await importOriginal<typeof import("./range-loader")>(),
  ensureCloudRange: vi.fn(),
}));

describe("streamCloudRange", () => {
  it("streams CloudBudgetError.chunks sequentially and calls release + evictUnpinned between chunks", async () => {
    const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned").mockImplementation(async () => {});
    const seen: string[] = [];
    const releases: ReturnType<typeof vi.fn>[] = [];
    try {
      vi.mocked(ensureCloudRange)
        .mockRejectedValueOnce(
          new CloudBudgetError("over", { unit: "bytes", needed: 120, limit: 64 }, [
            { from: "2026-11-05T00:00:00Z", to: "2026-11-05T12:00:00Z", fileKeys: new Set(["f1"]) },
            { from: "2026-11-05T12:00:00Z", to: "2026-11-06T00:00:00Z", fileKeys: new Set(["f2"]) },
          ]),
        )
        .mockImplementation(async (from, _to, _sig, _ds, opts) => {
          const release = vi.fn();
          releases.push(release);
          return {
            assertCurrent: () => {},
            release,
            getPresentColumns: async () => new Set<string>(),
            getCustomColumnTypes: () => new Map(),
            executeSql: async () => [{ from, fileKeys: [...(opts?.fileKeys ?? [])] }],
          } as unknown as DuckDBReadContext;
        });

      const chunks = await streamCloudRange(
        "2026-11-05T00:00:00Z",
        "2026-11-06T00:00:00Z",
        new AbortController().signal,
        ["request"],
        {},
        async (read) => {
          const rows = await read.executeSql<{ from: string; fileKeys: string[] }>("SELECT 1");
          seen.push(`${rows[0].from}:${rows[0].fileKeys.join(",")}`);
        },
      );

      expect(chunks).toEqual({ chunksProcessed: 2, wasChunked: true });
      expect(seen).toEqual([
        "2026-11-05T00:00:00Z:f1",
        "2026-11-05T12:00:00Z:f2",
      ]);
      expect(releases.every((r) => r.mock.calls.length === 1)).toBe(true);
      expect(evictSpy).toHaveBeenCalledTimes(2);
    } finally {
      evictSpy.mockRestore();
      vi.mocked(ensureCloudRange).mockReset();
    }
  });

  it("supports newestFirst and early shouldStop termination across bisected windows", async () => {
    const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned").mockImplementation(async () => {});
    const seen: string[] = [];
    try {
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to) => {
        if (Date.parse(String(to)) - Date.parse(String(from)) > 3_600_000) {
          throw new CloudBudgetError("over", { unit: "bytes", needed: 120, limit: 64 });
        }
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set<string>(),
          getCustomColumnTypes: () => new Map(),
          executeSql: async () => [{ from, to }],
        } as unknown as DuckDBReadContext;
      });

      const chunks = await streamCloudRange(
        "2026-11-05T20:00:00Z",
        "2026-11-06T00:00:00Z",
        new AbortController().signal,
        ["rum"],
        {},
        async (read) => {
          const rows = await read.executeSql<{ from: string; to: string }>("SELECT 1");
          seen.push(`${rows[0].from}..${rows[0].to}`);
        },
        { newestFirst: true, shouldStop: () => seen.length >= 2 },
      );

      expect(chunks).toEqual({ chunksProcessed: 2, wasChunked: true });
      expect(seen).toEqual([
        "2026-11-05T23:00:00.000Z..2026-11-06T00:00:00Z",
        "2026-11-05T22:00:00.000Z..2026-11-05T23:00:00.000Z",
      ]);
    } finally {
      evictSpy.mockRestore();
      vi.mocked(ensureCloudRange).mockReset();
    }
  });

  it("splits the top-level window immediately when initialSplit is true", async () => {
    const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned").mockImplementation(async () => {});
    const requested: Array<[string, string]> = [];
    try {
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to) => {
        requested.push([String(from), String(to)]);
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set<string>(),
          getCustomColumnTypes: () => new Map(),
          executeSql: async () => [],
        } as unknown as DuckDBReadContext;
      });

      const chunks = await streamCloudRange(
        "2026-11-05T00:00:00Z",
        "2026-11-06T00:00:00Z",
        new AbortController().signal,
        ["request"],
        {},
        async () => {},
        { initialSplit: true },
      );

      expect(chunks).toEqual({ chunksProcessed: 2, wasChunked: true });
      expect(requested).toEqual([
        ["2026-11-05T00:00:00Z", "2026-11-05T12:00:00.000Z"],
        ["2026-11-05T12:00:00.000Z", "2026-11-06T00:00:00Z"],
      ]);
    } finally {
      evictSpy.mockRestore();
      vi.mocked(ensureCloudRange).mockReset();
    }
  });
});
