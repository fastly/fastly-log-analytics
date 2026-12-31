// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { createNodeBackend } from "./duckdb";
import {
  defaultFooterProbeBytes,
  FOOTER_PROBE_BYTES,
  LARGE_FOOTER_PROBE_BYTES,
  parquetFooterIdentity,
  planParquetProjection,
  readParquetFooter,
  readsWholeFirst,
  shouldFallbackToWhole,
  SMALL_FOOTER_PROBE_BYTES,
  wholeReadLimits,
} from "./parquet-projection";
import {
  derivedProjectionIdentity,
  derivedWholeIdentity,
  effectiveProjectedColumnCount,
  evictCachedFooters,
  MAX_PERSISTENT_RANGE_BYTES,
  MIN_PERSISTENT_RANGE_BYTES,
  persistentRangeIdentity,
  prefersWholeForWideProjection,
  projectedReader,
  readPersistentRange,
  readSharedCachedRange,
  readSharedParquetFooter,
  resetProjectedReadCache,
  wholeFileIdentity,
  writePersistentRange,
  type ProjectionSource,
} from "./projected-read";
import { bumpStoreMetaEpoch, DERIVED_BYTES_HEADER, STORE_META_CACHE } from "./file-store";
import { browserSource, CACHE_NAME, getStoreStats } from "./sources";
import type { ManifestFile } from "./manifest";

const tableRows = (table: unknown) => (table as { toArray(): Record<string, unknown>[] }).toArray();

let seed = 42;
const noise = (length: number) => Array.from({ length }, () => {
  seed = (seed * 1103515245 + 12345) % 2147483648;
  return String.fromCharCode(33 + (seed % 90));
}).join("");

async function query(files: Record<string, ArrayBuffer>, sql: string) {
  const backend = await createNodeBackend();
  try {
    for (const [name, bytes] of Object.entries(files)) {
      await backend.registerFileBuffer(name, new Uint8Array(bytes.slice(0)));
    }
    return tableRows(await backend.query(sql)).map((row) => ({ ...row }));
  } finally {
    await backend.dispose();
  }
}

function makeLargeCompact(options?: { statusValue?: number; rowGroupSize?: number; rowGroups?: number; noiseWidth?: number }) {
  const rowGroupSize = options?.rowGroupSize ?? 700;
  const rowGroups = options?.rowGroups ?? 4;
  const totalRows = rowGroupSize * rowGroups;
  const noiseWidth = options?.noiseWidth ?? 700;
  const statusValue = options?.statusValue ?? 200;
  const startMs = Date.parse("2026-12-24T00:00:00Z");
  const bytes = parquetWriteBuffer({
    codec: "UNCOMPRESSED",
    rowGroupSize,
    columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
      { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => statusValue) },
      { name: "shared_wide", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
      { name: "col_a", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
      { name: "col_b", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
      { name: "col_c", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
    ],
  });
  return { bytes, startMs, endMs: startMs + totalRows * 1000, totalRows };
}

function createMockCacheSource(
  bytesRef: { current: ArrayBuffer },
  cacheScope: string,
  options?: {
    withDerived?: boolean;
    onFetchRange?: (start: number, end: number, signal?: AbortSignal) => Promise<ArrayBuffer>;
    sharedDerived?: Map<string, { bytes: ArrayBuffer; meta: string }>;
    sharedWhole?: Map<string, ArrayBuffer>;
  },
) {
  const derived = options?.sharedDerived ?? new Map<string, { bytes: ArrayBuffer; meta: string }>();
  const whole = options?.sharedWhole ?? new Map<string, ArrayBuffer>();
  const stats = {
    rangeCalls: [] as Array<{ start: number; end: number }>,
    dataRangeCalls: [] as Array<{ start: number; end: number }>,
    dataRangeBytes: 0,
    wholeCalls: 0,
    wholeBytes: 0,
  };
  const source: ProjectionSource = {
    cacheScope,
    async fetchRange(_file, start, end, signal) {
      stats.rangeCalls.push({ start, end });
      const size = bytesRef.current.byteLength;
      if (end < size) {
        stats.dataRangeCalls.push({ start, end });
        stats.dataRangeBytes += end - start;
      }
      if (options?.onFetchRange) return options.onFetchRange(start, end, signal);
      return bytesRef.current.slice(start, end);
    },
    async fetchFile(_key, _signal, mode) {
      const id = mode?.identity ?? "";
      const hit = whole.get(id);
      if (hit) return { bytes: hit.slice(0), cached: true };
      stats.wholeCalls += 1;
      stats.wholeBytes += bytesRef.current.byteLength;
      whole.set(id, bytesRef.current.slice(0));
      return { bytes: bytesRef.current.slice(0), cached: false };
    },
    async hasFile(_key, mode) {
      return whole.has(mode?.identity ?? "");
    },
    ...(options?.withDerived === false ? {} : {
      async readDerivedFile(key: string, identity: string) {
        const hit = derived.get(JSON.stringify([key, identity]));
        if (!hit) return null;
        return { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) };
      },
      async writeDerivedFile(key: string, identity: string, bytes: ArrayBuffer, meta: string) {
        derived.set(JSON.stringify([key, identity]), { bytes: bytes.slice(0), meta });
      },
    }),
  };
  return { source, stats, derived, whole };
}

const DEFAULT_LIMITS = { ...wholeReadLimits };

beforeEach(() => {
  Object.assign(wholeReadLimits, DEFAULT_LIMITS);
  resetProjectedReadCache();
});

afterEach(() => {
  Object.assign(wholeReadLimits, DEFAULT_LIMITS);
  resetProjectedReadCache();
});

describe("projectedReader residual compact deduplication", () => {
  it("reuses identical and overlapping byte ranges across distinct projections in the same session", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact();
    expect(bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);

    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=dedup-same-session.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-same-session"',
    };
    const window = { fromMs: startMs + 1000, toMs: endMs };
    expect(readsWholeFirst(entry)).toBe(false);
    expect(prefersWholeForWideProjection(entry, effectiveProjectedColumnCount(["timestamp", "status", "shared_wide"]), window)).toBe(false);

    const { source, stats } = createMockCacheSource({ current: bytes }, "sess:svc-dedup");
    const routeA = await (await projectedReader(source, ["timestamp", "status", "shared_wide"], undefined, window)(entry)).read();
    expect(stats.wholeCalls).toBe(0);
    const afterRouteADataBytes = stats.dataRangeBytes;
    expect(afterRouteADataBytes).toBeGreaterThan(0);

    // Distinct column set whose needed chunk is strictly covered by route A's cached range.
    const routeB = await (await projectedReader(source, ["timestamp", "shared_wide"], undefined, window)(entry)).read();
    expect(stats.wholeCalls).toBe(0);
    expect(stats.dataRangeBytes).toBe(afterRouteADataBytes);
    expect(routeB.cached).toBe(true);
    expect(routeB.downloaded).toBe(0);

    // Reversed overlap: route A+B cached [timestamp..shared_wide], route C adds col_a slightly past shared_wide.
    // It should only fetch the uncovered col_a delta rather than re-fetching shared_wide.
    const footer = await readParquetFooter(bytes.byteLength, async (_s, e) => bytes.slice(_s, e));
    const planC = planParquetProjection(footer, new Set(["timestamp", "status", "shared_wide", "col_a"]));
    const planCRangeBytes = planC.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    const beforeRouteCBytes = stats.dataRangeBytes;

    const routeC = await (await projectedReader(source, ["timestamp", "status", "shared_wide", "col_a"], undefined, window)(entry)).read();
    const routeCDelta = stats.dataRangeBytes - beforeRouteCBytes;
    expect(stats.wholeCalls).toBe(0);
    expect(routeCDelta).toBeGreaterThan(0);
    expect(routeCDelta).toBeLessThan(planCRangeBytes * 0.6);

    expect(await query({ "a.parquet": routeA.bytes }, "SELECT count(*)::INT AS n FROM 'a.parquet'")).toEqual([{ n: totalRows }]);
    expect(await query({ "b.parquet": routeB.bytes }, "SELECT count(*)::INT AS n FROM 'b.parquet'")).toEqual([{ n: totalRows }]);
    expect(await query({ "c.parquet": routeC.bytes }, "SELECT count(*)::INT AS n FROM 'c.parquet'")).toEqual([{ n: totalRows }]);
  });

  it("coalesces concurrent in-flight range reads and keeps abort signals independent", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact();
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=inflight.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-inflight"',
    };
    const window = { fromMs: startMs + 1000, toMs: endMs };

    let releaseData!: () => void;
    const gate = new Promise<void>((resolve) => { releaseData = resolve; });
    let dataStarted = 0;
    const { source, stats } = createMockCacheSource({ current: bytes }, "sess:svc-inflight", {
      async onFetchRange(start, end, signal) {
        if (end < bytes.byteLength) {
          dataStarted += 1;
          await new Promise<void>((resolve, reject) => {
            const onAbort = () => reject(signal?.reason ?? new Error("aborted"));
            if (signal?.aborted) {
              onAbort();
              return;
            }
            signal?.addEventListener("abort", onAbort, { once: true });
            void gate.then(() => {
              signal?.removeEventListener("abort", onAbort);
              resolve();
            });
          });
        }
        return bytes.slice(start, end);
      },
    });

    const ctrlA = new AbortController();
    const ctrlB = new AbortController();
    const readA = await projectedReader(source, ["timestamp", "status", "shared_wide"], ctrlA.signal, window)(entry);
    const readB = await projectedReader(source, ["timestamp", "status", "shared_wide"], ctrlB.signal, window)(entry);

    const promiseA = readA.read();
    const promiseB = readB.read();
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(stats.dataRangeCalls.length).toBeGreaterThan(0);
    const dataCallsWhileInFlight = stats.dataRangeCalls.length;
    expect(dataStarted).toBe(dataCallsWhileInFlight);

    ctrlA.abort(new Error("route-a-cancelled"));
    await expect(promiseA).rejects.toThrow("route-a-cancelled");

    releaseData();
    const resultB = await promiseB;
    expect(stats.dataRangeCalls.length).toBe(dataCallsWhileInFlight);
    expect(await query({ "b.parquet": resultB.bytes }, "SELECT count(*)::INT AS n FROM 'b.parquet'"))
      .toEqual([{ n: totalRows }]);
  });

  it("promotes a multi-route partial-window day compact to one shared fetchFile across page reloads", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact();
    expect(bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);

    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=cross-route.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-cross-route"',
    };
    // Partial day-compact window prevents readsWholeFirst; <= 5 columns prevents prefersWholeForWideProjection.
    const window = { fromMs: startMs + 1000, toMs: endMs };
    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const sharedWhole = new Map<string, ArrayBuffer>();
    let totalNetworkRangeCalls = 0;
    let totalNetworkRangeBytes = 0;
    let totalWholeCalls = 0;
    let totalWholeBytes = 0;

    const visitRoute = async (columns: string[]) => {
      // Simulate a fresh page.goto() JS heap sharing only CacheStorage (derived + whole).
      resetProjectedReadCache();
      const { source, stats } = createMockCacheSource({ current: bytes }, "sess:svc-cross", {
        sharedDerived,
        sharedWhole,
      });
      const projected = await (await projectedReader(source, columns, undefined, window)(entry)).read();
      totalNetworkRangeCalls += stats.dataRangeCalls.length;
      totalNetworkRangeBytes += stats.dataRangeBytes;
      totalWholeCalls += stats.wholeCalls;
      totalWholeBytes += stats.wholeBytes;
      return { projected, stats };
    };

    // Route 1 (~25%): stays ranged, records the residual ledger entry.
    const r1 = await visitRoute(["timestamp", "status", "shared_wide"]);
    expect(r1.stats.wholeCalls).toBe(0);
    expect(r1.stats.dataRangeCalls.length).toBeGreaterThan(0);

    // Route 2 (~25%, cumulative ~50% < 60%): stays ranged, updates the ledger.
    const r2 = await visitRoute(["timestamp", "status", "col_a"]);
    expect(r2.stats.wholeCalls).toBe(0);
    expect(r2.stats.dataRangeCalls.length).toBeGreaterThan(0);

    // Route 3 (~25%, cumulative ~75% >= 60%): promotes via tail-stitch [0, tail.start) and persists derived whole.
    const r3 = await visitRoute(["timestamp", "status", "col_b"]);
    expect(r3.stats.wholeCalls).toBe(0);
    expect(r3.stats.dataRangeCalls).toHaveLength(1);
    expect(r3.stats.dataRangeCalls[0].start).toBe(0);
    expect(r3.stats.dataRangeCalls[0].end).toBeGreaterThan(0);
    expect(r3.stats.dataRangeCalls[0].end).toBeLessThan(bytes.byteLength);

    // Routes 4 and 5: reuse the cached derived whole file with zero network reads.
    const r4 = await visitRoute(["timestamp", "status", "col_c"]);
    const r5 = await visitRoute(["timestamp", "shared_wide", "col_b"]);
    expect(r4.stats.wholeCalls).toBe(0);
    expect(r4.stats.dataRangeCalls.length).toBe(0);
    expect(r4.projected.downloaded).toBe(0);
    expect(r5.stats.wholeCalls).toBe(0);
    expect(r5.stats.dataRangeCalls.length).toBe(0);
    expect(r5.projected.downloaded).toBe(0);

    expect(totalWholeCalls).toBe(0);
    expect(totalWholeBytes).toBe(0);
    expect(totalNetworkRangeCalls).toBe(r1.stats.dataRangeCalls.length + r2.stats.dataRangeCalls.length + 1);
    expect(totalNetworkRangeBytes).toBeLessThan(bytes.byteLength * 2);

    expect(await query({ "r5.parquet": r5.projected.bytes }, "SELECT count(*)::INT AS n FROM 'r5.parquet'"))
      .toEqual([{ n: totalRows }]);
  });

  it("isolates cached ranges and promotion ledgers by etag", async () => {
    const first = makeLargeCompact({ statusValue: 200 });
    const second = makeLargeCompact({ statusValue: 503 });
    expect(second.bytes.byteLength).toBe(first.bytes.byteLength);

    const bytesRef = { current: first.bytes };
    const { source, stats } = createMockCacheSource(bytesRef, "sess:svc-etag");
    const baseEntry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=etag.parquet",
      start: new Date(first.startMs).toISOString(),
      end: new Date(first.endMs).toISOString(),
      size: first.bytes.byteLength,
      rows: first.totalRows,
      etag: '"etag-v1"',
    };
    const window = { fromMs: first.startMs + 1000, toMs: first.endMs };

    const p1 = await (await projectedReader(source, ["timestamp", "status", "shared_wide"], undefined, window)(baseEntry)).read();
    expect(await query({ "v1.parquet": p1.bytes }, "SELECT min(status)::INT AS s FROM 'v1.parquet'"))
      .toEqual([{ s: 200 }]);
    const v1DataBytes = stats.dataRangeBytes;

    // Replace underlying bytes under a new ETag of identical size.
    bytesRef.current = second.bytes;
    const p2 = await (await projectedReader(source, ["timestamp", "status", "shared_wide"], undefined, window)({
      ...baseEntry,
      etag: '"etag-v2"',
    })).read();
    expect(stats.dataRangeBytes).toBe(v1DataBytes * 2);
    expect(stats.wholeCalls).toBe(0);
    expect(await query({ "v2.parquet": p2.bytes }, "SELECT min(status)::INT AS s FROM 'v2.parquet'"))
      .toEqual([{ s: 503 }]);
  });

  it("ignores a residual ledger entry from a different etag across reloads", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact();
    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const sharedWhole = new Map<string, ArrayBuffer>();
    const baseEntry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=ledger-etag.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-old"',
    };
    const window = { fromMs: startMs + 1000, toMs: endMs };

    const s1 = createMockCacheSource({ current: bytes }, "sess:svc-ledger-etag", { sharedDerived, sharedWhole });
    await (await projectedReader(s1.source, ["timestamp", "status", "shared_wide"], undefined, window)(baseEntry)).read();
    resetProjectedReadCache();
    const s2 = createMockCacheSource({ current: bytes }, "sess:svc-ledger-etag", { sharedDerived, sharedWhole });
    await (await projectedReader(s2.source, ["timestamp", "status", "col_a"], undefined, window)(baseEntry)).read();
    resetProjectedReadCache();

    // A new ETag must not inherit the prior ETag's accumulated byte count and prematurely promote to fetchFile.
    const s3 = createMockCacheSource({ current: bytes }, "sess:svc-ledger-etag", { sharedDerived, sharedWhole });
    await (await projectedReader(s3.source, ["timestamp", "status", "col_b"], undefined, window)({
      ...baseEntry,
      etag: '"etag-new"',
    })).read();
    expect(s3.stats.wholeCalls).toBe(0);
    expect(s3.stats.dataRangeCalls.length).toBeGreaterThan(0);
  });

  it("evicts least-recently-used ranges once the 16 MiB memory range cap is exceeded", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact({ rowGroups: 4, rowGroupSize: 1000, noiseWidth: 700 });
    expect(bytes.byteLength).toBeGreaterThan(8 * 1024 * 1024);

    // Disable whole-file promotion via closedHourUpToBytes = 0 so this exercises only the LRU byte cap.
    wholeReadLimits.closedHourUpToBytes = 0;
    const { source, stats } = createMockCacheSource({ current: bytes }, "sess:svc-lru", { withDerived: false });
    const makeEntry = (idx: number): ManifestFile => ({
      key: `processed/request/year=2026/month=12/day=24/compact=lru-${idx}.parquet`,
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: `"etag-lru-${idx}"`,
    });
    const window = { fromMs: startMs + 1000, toMs: endMs };

    // Read 7 distinct files (~3 MiB range each -> ~21 MiB > 16 MiB LRU cap).
    const entries = Array.from({ length: 7 }, (_, i) => makeEntry(i));
    for (const entry of entries) {
      await (await projectedReader(source, ["timestamp", "status", "shared_wide"], undefined, window)(entry)).read();
    }

    // Most recent file (entries[6]) must still be cached (0 data range bytes).
    const beforeNewest = stats.dataRangeBytes;
    await (await projectedReader(source, ["timestamp", "shared_wide"], undefined, window)(entries[6])).read();
    expect(stats.dataRangeBytes).toBe(beforeNewest);

    // Oldest file (entries[0]) must have been evicted and re-fetched.
    const beforeOldest = stats.dataRangeBytes;
    await (await projectedReader(source, ["timestamp", "shared_wide"], undefined, window)(entries[0])).read();
    expect(stats.dataRangeBytes).toBeGreaterThan(beforeOldest);
  });

  it("stitches [0, tail.start) on shouldFallbackToWhole, persists byte-identical derived whole, and reuses it across reloads", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact({ rowGroups: 8, rowGroupSize: 250, noiseWidth: 600 });
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=stitch.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-stitch"',
    };
    const allCols = ["timestamp", "status", "shared_wide", "col_b", "col_c"];
    const footer = await readParquetFooter(bytes.byteLength, async (s, e) => bytes.slice(s, e));
    const expectedTailStart = footer.tail!.start;
    expect(expectedTailStart).toBeGreaterThan(0);
    expect(expectedTailStart).toBeLessThan(bytes.byteLength);

    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const sharedWhole = new Map<string, ArrayBuffer>();
    const first = createMockCacheSource({ current: bytes }, "sess:svc-stitch", { sharedDerived, sharedWhole });
    const res1 = await (await projectedReader(first.source, allCols, undefined, undefined)(entry)).read();
    expect(first.stats.wholeCalls).toBe(0);
    expect(first.stats.dataRangeCalls).toEqual([{ start: 0, end: expectedTailStart }]);
    expect(res1.downloaded).toBe(bytes.byteLength);
    expect(res1.cached).toBe(false);

    const derivedId = derivedWholeIdentity("sess:svc-stitch", entry, "request");
    const persisted = sharedDerived.get(JSON.stringify([entry.key, derivedId]));
    expect(persisted?.meta).toBe("whole");
    expect(new Uint8Array(persisted!.bytes)).toEqual(new Uint8Array(bytes));
    expect(await query({ "s1.parquet": res1.bytes }, "SELECT count(*)::INT AS n FROM 's1.parquet'"))
      .toEqual([{ n: totalRows }]);

    // Reload: fresh in-memory cache reuses derived whole with zero range or whole fetches.
    resetProjectedReadCache();
    const second = createMockCacheSource({ current: bytes }, "sess:svc-stitch", { sharedDerived, sharedWhole });
    const res2 = await (await projectedReader(second.source, ["timestamp", "status"], undefined, undefined)(entry)).read();
    expect(second.stats.wholeCalls).toBe(0);
    expect(second.stats.rangeCalls).toEqual([]);
    expect(res2.cached).toBe(true);
    expect(res2.downloaded).toBe(0);
    expect(await query({ "s2.parquet": res2.bytes }, "SELECT count(*)::INT AS n FROM 's2.parquet'"))
      .toEqual([{ n: totalRows }]);
  });

  it("falls back to fetchFile when tail.start <= 0 or head range fails or mismatches, and stops on abort", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact({ rowGroups: 8, rowGroupSize: 250, noiseWidth: 600 });
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    const allCols = ["timestamp", "status", "shared_wide", "col_b", "col_c"];

    // 1. Cached tail with start === 0 must not stitch; falls back to fetchFile.
    const zeroTailEntry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=zero-tail.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-zero-tail"',
    };
    const zeroDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>([
      [JSON.stringify([zeroTailEntry.key, parquetFooterIdentity("sess:svc-fb", zeroTailEntry)]), { bytes: bytes.slice(0), meta: "0" }],
    ]);
    const zeroCase = createMockCacheSource({ current: bytes }, "sess:svc-fb", { sharedDerived: zeroDerived });
    const zeroRes = await (await projectedReader(zeroCase.source, allCols)(zeroTailEntry)).read();
    expect(zeroCase.stats.wholeCalls).toBe(1);
    expect(zeroCase.stats.dataRangeCalls).toEqual([]);
    expect(zeroDerived.has(JSON.stringify([zeroTailEntry.key, derivedWholeIdentity("sess:svc-fb", zeroTailEntry, "request")]))).toBe(false);
    expect(await query({ "z.parquet": zeroRes.bytes }, "SELECT count(*)::INT AS n FROM 'z.parquet'")).toEqual([{ n: totalRows }]);

    // 2. Non-206 / error on head range falls back to fetchFile.
    const errEntry = { ...zeroTailEntry, key: "processed/request/year=2026/month=12/day=24/compact=head-err.parquet", etag: '"etag-head-err"' };
    const errCase = createMockCacheSource({ current: bytes }, "sess:svc-fb", {
      async onFetchRange(start, end) {
        if (start === 0) throw new Error("Range read failed (200): the exact 206 Content-Range is required");
        return bytes.slice(start, end);
      },
    });
    const errRes = await (await projectedReader(errCase.source, allCols)(errEntry)).read();
    expect(errCase.stats.wholeCalls).toBe(1);
    expect(await query({ "e.parquet": errRes.bytes }, "SELECT count(*)::INT AS n FROM 'e.parquet'")).toEqual([{ n: totalRows }]);

    // 3. Byte-length mismatch on head range falls back to fetchFile.
    const shortEntry = { ...zeroTailEntry, key: "processed/request/year=2026/month=12/day=24/compact=head-short.parquet", etag: '"etag-head-short"' };
    const shortCase = createMockCacheSource({ current: bytes }, "sess:svc-fb", {
      async onFetchRange(start, end) {
        if (start === 0) return bytes.slice(0, Math.max(0, end - 17));
        return bytes.slice(start, end);
      },
    });
    const shortRes = await (await projectedReader(shortCase.source, allCols)(shortEntry)).read();
    expect(shortCase.stats.wholeCalls).toBe(1);
    expect(await query({ "s.parquet": shortRes.bytes }, "SELECT count(*)::INT AS n FROM 's.parquet'")).toEqual([{ n: totalRows }]);

    // 4. Signal abort during head range rethrows without calling fetchFile or persisting derived whole.
    const abortEntry = { ...zeroTailEntry, key: "processed/request/year=2026/month=12/day=24/compact=head-abort.parquet", etag: '"etag-head-abort"' };
    const controller = new AbortController();
    const abortCase = createMockCacheSource({ current: bytes }, "sess:svc-fb", {
      async onFetchRange(start, end) {
        if (start === 0) {
          controller.abort(new Error("head-aborted"));
          throw controller.signal.reason;
        }
        return bytes.slice(start, end);
      },
    });
    await expect((await projectedReader(abortCase.source, allCols, controller.signal)(abortEntry)).read())
      .rejects.toThrow("head-aborted");
    expect(abortCase.stats.wholeCalls).toBe(0);
    expect(abortCase.derived.has(JSON.stringify([abortEntry.key, derivedWholeIdentity("sess:svc-fb", abortEntry, "request")]))).toBe(false);
  });

  it("shares an in-memory bounded footer cache and coalesces in-flight footer reads across projectedReader and readSharedParquetFooter even while writeDerivedFile is stalled", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact({ rowGroups: 4, rowGroupSize: 500, noiseWidth: 700 });
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=shared-footer.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-shared-footer"',
    };
    const window = { fromMs: startMs + 1000, toMs: endMs };
    const footerKey = parquetFooterIdentity("sess:svc-sf", entry);

    let footerRangeCalls = 0;
    let releaseFooter!: () => void;
    const footerGate = new Promise<void>((resolve) => {
      releaseFooter = resolve;
    });
    const stalledWrites: Array<Promise<void>> = [];
    const fetchRange: NonNullable<ProjectionSource["fetchRange"]> = async (_file, start, end, signal) => {
      if (end === bytes.byteLength) {
        footerRangeCalls += 1;
        await new Promise<void>((resolve, reject) => {
          const onAbort = () => reject(signal?.reason ?? new Error("aborted"));
          if (signal?.aborted) {
            onAbort();
            return;
          }
          signal?.addEventListener("abort", onAbort, { once: true });
          void footerGate.then(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
          });
        });
      }
      return bytes.slice(start, end);
    };
    const source: ProjectionSource = {
      cacheScope: "sess:svc-sf",
      fetchRange,
      async readDerivedFile() {
        // Simulates CacheStorage still empty because storeQueue hasn't drained yet.
        return null;
      },
      writeDerivedFile() {
        const neverSettled = new Promise<void>(() => {});
        stalledWrites.push(neverSettled);
        return neverSettled;
      },
    };

    const ctrlA = new AbortController();
    const ctrlB = new AbortController();
    const pA = projectedReader(source, ["timestamp", "status"], ctrlA.signal, window)(entry);
    const pB = readSharedParquetFooter({
      fileKey: entry.key,
      size: entry.size,
      footerKey,
      readDerivedFile: source.readDerivedFile,
      writeDerivedFile: source.writeDerivedFile,
      fetchRange: (start, end, sig) => fetchRange(entry, start, end, sig),
      signal: ctrlB.signal,
      canPersist: () => !ctrlB.signal.aborted,
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(footerRangeCalls).toBe(1);

    // Aborting caller A must NOT abort the coalesced footer fetch for caller B.
    ctrlA.abort(new Error("caller-a-aborted"));
    await expect(pA).rejects.toThrow("caller-a-aborted");
    releaseFooter();
    const sharedRes = await pB;
    expect(sharedRes.fromCache).toBe(false);
    expect(footerRangeCalls).toBe(1);
    expect(stalledWrites).toHaveLength(1);

    // Subsequent projectedReader and readSharedParquetFooter calls hit the in-memory footer cache
    // with 0 extra footer Range fetches even though writeDerivedFile never resolved.
    const nextProj = await projectedReader(source, ["timestamp", "shared_wide"], undefined, window)(entry);
    expect(nextProj.bytes).toBeGreaterThan(0);
    const cachedRes = await readSharedParquetFooter({
      fileKey: entry.key,
      size: entry.size,
      footerKey,
      readDerivedFile: source.readDerivedFile,
      writeDerivedFile: source.writeDerivedFile,
      fetchRange: (start, end, sig) => fetchRange(entry, start, end, sig),
    });
    expect(cachedRes.fromCache).toBe(true);
    expect(footerRangeCalls).toBe(1);

    // Evicting by file key forces a fresh fetch; resetProjectedReadCache also invalidates cleanly.
    evictCachedFooters(entry.key);
    const afterEvict = await readSharedParquetFooter({
      fileKey: entry.key,
      size: entry.size,
      footerKey,
      readDerivedFile: source.readDerivedFile,
      writeDerivedFile: source.writeDerivedFile,
      fetchRange: (start, end, sig) => fetchRange(entry, start, end, sig),
    });
    expect(afterEvict.fromCache).toBe(false);
    expect(footerRangeCalls).toBe(2);

    resetProjectedReadCache();
    const afterReset = await readSharedParquetFooter({
      fileKey: entry.key,
      size: entry.size,
      footerKey,
      readDerivedFile: source.readDerivedFile,
      writeDerivedFile: source.writeDerivedFile,
      fetchRange: (start, end, sig) => fetchRange(entry, start, end, sig),
    });
    expect(afterReset.fromCache).toBe(false);
    expect(footerRangeCalls).toBe(3);
  });

  it("honors optional probeBytes in readSharedParquetFooter and defaults to defaultFooterProbeBytes(size)", async () => {
    const { bytes } = makeLargeCompact({ rowGroups: 2, rowGroupSize: 100, noiseWidth: 200 });
    const size = 400 * 1024;
    const probeSizes: number[] = [];
    const fetchTail = async (start: number, end: number) => {
      probeSizes.push(end - start);
      return bytes.slice(bytes.byteLength - (end - start));
    };

    await readSharedParquetFooter({
      fileKey: "processed/summary/request/summary=small-probe.parquet",
      size,
      footerKey: "footer-explicit-probe",
      fetchRange: fetchTail,
      cacheInMemory: false,
      probeBytes: SMALL_FOOTER_PROBE_BYTES,
    });
    expect(probeSizes[0]).toBe(SMALL_FOOTER_PROBE_BYTES);

    probeSizes.length = 0;
    await readSharedParquetFooter({
      fileKey: "processed/summary_bundle/request/hour_bundle=default-probe.parquet",
      size,
      footerKey: "footer-default-probe",
      fetchRange: fetchTail,
      cacheInMemory: false,
    });
    expect(probeSizes[0]).toBe(defaultFooterProbeBytes(size));
  });

  it("reuses a valid cached footer tail when a caller requests a larger probeBytes", async () => {
    const { bytes } = makeLargeCompact({ rowGroups: 2, rowGroupSize: 100, noiseWidth: 200 });
    const size = 5 * 1024 * 1024;
    const footerLength = new DataView(bytes).getUint32(bytes.byteLength - 8, true);
    expect(footerLength + 8).toBeLessThan(FOOTER_PROBE_BYTES);
    const cachedTail = new Uint8Array(FOOTER_PROBE_BYTES);
    cachedTail.set(new Uint8Array(bytes).subarray(Math.max(0, bytes.byteLength - FOOTER_PROBE_BYTES)), Math.max(0, FOOTER_PROBE_BYTES - bytes.byteLength));
    const tailStart = size - FOOTER_PROBE_BYTES;
    const calls: Array<[number, number]> = [];
    const writeDerivedFile = vi.fn(async () => {});

    const result = await readSharedParquetFooter({
      fileKey: "processed/summary_bundle/request/hour_bundle=cached-tail.parquet",
      size,
      footerKey: "footer-cached-256k",
      readDerivedFile: async () => ({
        byteLength: cachedTail.byteLength,
        meta: String(tailStart),
        bytes: async () => cachedTail.slice(0).buffer,
      }),
      writeDerivedFile,
      fetchRange: async (start, end) => {
        calls.push([start, end]);
        throw new Error(`unexpected fetchRange(${start}, ${end})`);
      },
      cacheInMemory: false,
      probeBytes: LARGE_FOOTER_PROBE_BYTES,
    });

    expect(calls).toEqual([]);
    expect(writeDerivedFile).not.toHaveBeenCalled();
    expect(result.footer.footerLength).toBe(footerLength);
    expect(result.footer.tail?.start).toBe(tailStart);
    expect(result.footer.tail?.bytes.byteLength).toBe(FOOTER_PROBE_BYTES);
  });

  it("falls back to fetchRange when a cached footer tail is shorter than footerLength + 8 or corrupt", async () => {
    const { bytes } = makeLargeCompact({ rowGroups: 2, rowGroupSize: 100, noiseWidth: 200 });
    const size = 5 * 1024 * 1024;
    const footerLength = new DataView(bytes).getUint32(bytes.byteLength - 8, true);
    const fullTailLen = Math.max(LARGE_FOOTER_PROBE_BYTES, footerLength + 8);
    const fullTail = new Uint8Array(fullTailLen);
    const src = new Uint8Array(bytes);
    const copyLen = Math.min(src.byteLength, fullTailLen);
    fullTail.set(src.subarray(src.byteLength - copyLen), fullTailLen - copyLen);
    const fetchTailSlice = async (start: number, end: number) =>
      fullTail.slice(fullTailLen - (size - start), fullTailLen - (size - end)).buffer;

    const shortLen = Math.min(256, footerLength);
    expect(shortLen).toBeGreaterThanOrEqual(8);
    expect(shortLen).toBeLessThan(footerLength + 8);
    const shortTail = fullTail.slice(fullTailLen - shortLen);

    // Same-sized probe as cached short tail fetches only the missing prefix.
    const prefixCalls: Array<[number, number]> = [];
    const prefixRes = await readSharedParquetFooter({
      fileKey: "processed/summary_bundle/request/hour_bundle=short-tail.parquet",
      size,
      footerKey: "footer-short-prefix",
      readDerivedFile: async () => ({
        byteLength: shortTail.byteLength,
        meta: String(size - shortLen),
        bytes: async () => shortTail.slice(0).buffer,
      }),
      fetchRange: async (start, end) => {
        prefixCalls.push([start, end]);
        return fetchTailSlice(start, end);
      },
      cacheInMemory: false,
      probeBytes: shortLen,
    });
    expect(prefixCalls).toEqual([[size - footerLength - 8, size - shortLen]]);
    expect(prefixRes.footer.footerLength).toBe(footerLength);

    // Larger probe than cached short tail preserves retry semantics and fetches the probe range.
    const retryCalls: Array<[number, number]> = [];
    const retryRes = await readSharedParquetFooter({
      fileKey: "processed/summary_bundle/request/hour_bundle=short-tail-retry.parquet",
      size,
      footerKey: "footer-short-retry",
      readDerivedFile: async () => ({
        byteLength: shortTail.byteLength,
        meta: String(size - shortLen),
        bytes: async () => shortTail.slice(0).buffer,
      }),
      fetchRange: async (start, end) => {
        retryCalls.push([start, end]);
        return fetchTailSlice(start, end);
      },
      cacheInMemory: false,
      probeBytes: LARGE_FOOTER_PROBE_BYTES,
    });
    expect(retryCalls).toEqual([[size - LARGE_FOOTER_PROBE_BYTES, size]]);
    expect(retryRes.footer.footerLength).toBe(footerLength);

    // Corrupt Thrift body inside a tail with valid magic/length falls back to fetchRange and replaces cache.
    const corruptTail = fullTail.slice(fullTailLen - FOOTER_PROBE_BYTES);
    corruptTail[FOOTER_PROBE_BYTES - 8 - footerLength] ^= 0xff;
    const corruptCalls: Array<[number, number]> = [];
    const writeDerivedFile = vi.fn(async () => {});
    const corruptRes = await readSharedParquetFooter({
      fileKey: "processed/summary_bundle/request/hour_bundle=corrupt-tail.parquet",
      size,
      footerKey: "footer-corrupt",
      readDerivedFile: async () => ({
        byteLength: corruptTail.byteLength,
        meta: String(size - FOOTER_PROBE_BYTES),
        bytes: async () => corruptTail.slice(0).buffer,
      }),
      writeDerivedFile,
      fetchRange: async (start, end) => {
        corruptCalls.push([start, end]);
        return fetchTailSlice(start, end);
      },
      cacheInMemory: false,
      probeBytes: FOOTER_PROBE_BYTES,
    });
    expect(corruptCalls).toEqual([[size - FOOTER_PROBE_BYTES, size]]);
    expect(corruptRes.footer.footerLength).toBe(footerLength);
    expect(writeDerivedFile).toHaveBeenCalledTimes(1);
  });

  it("reads only the exact footer tail when knownFooterLen is valid and falls back when missing or invalid", async () => {
    const { bytes } = makeLargeCompact({ rowGroups: 2, rowGroupSize: 100, noiseWidth: 200 });
    const size = 5 * 1024 * 1024;
    const footerLength = new DataView(bytes).getUint32(bytes.byteLength - 8, true);
    expect(footerLength + 8).toBeLessThan(SMALL_FOOTER_PROBE_BYTES);
    const fullTailLen = Math.max(LARGE_FOOTER_PROBE_BYTES, footerLength + 8);
    const fullTail = new Uint8Array(fullTailLen);
    const src = new Uint8Array(bytes);
    fullTail.set(src.subarray(Math.max(0, src.byteLength - fullTailLen)), Math.max(0, fullTailLen - src.byteLength));
    const calls: Array<[number, number]> = [];
    const fetchTail = async (start: number, end: number) => {
      calls.push([start, end]);
      return fullTail.slice(fullTailLen - (size - start), fullTailLen - (size - end)).buffer;
    };

    const exact = await readSharedParquetFooter({
      fileKey: "processed/request/year=2026/month=12/day=24/compact=exact-footer.parquet",
      size,
      footerKey: "footer-exact-known",
      fetchRange: fetchTail,
      cacheInMemory: false,
      knownFooterLen: footerLength,
    });
    expect(calls).toEqual([[size - footerLength - 8, size]]);
    expect(exact.footer.footerLength).toBe(footerLength);
    expect(exact.footer.tail?.start).toBe(size - footerLength - 8);
    expect(exact.footer.tail?.bytes.byteLength).toBe(footerLength + 8);

    // Invalid knownFooterLen values ignore the hint and fall back to the default probe.
    for (const [idx, badLen] of [undefined, 0, -1, 12.5, Number.NaN, size - 11].entries()) {
      calls.length = 0;
      const fallback = await readSharedParquetFooter({
        fileKey: `processed/request/year=2026/month=12/day=24/compact=bad-footer-${idx}.parquet`,
        size,
        footerKey: `footer-bad-known-${idx}`,
        fetchRange: fetchTail,
        cacheInMemory: false,
        knownFooterLen: badLen,
      });
      expect(calls).toEqual([[size - LARGE_FOOTER_PROBE_BYTES, size]]);
      expect(fallback.footer.footerLength).toBe(footerLength);
    }

    // A syntactically valid hint that is smaller than the real footer fetches only the missing prefix.
    const shortHint = Math.min(256, footerLength - 16);
    expect(shortHint).toBeGreaterThan(0);
    calls.length = 0;
    const recovered = await readSharedParquetFooter({
      fileKey: "processed/request/year=2026/month=12/day=24/compact=short-hint.parquet",
      size,
      footerKey: "footer-short-hint",
      fetchRange: fetchTail,
      cacheInMemory: false,
      knownFooterLen: shortHint,
    });
    expect(calls).toEqual([
      [size - shortHint - 8, size],
      [size - footerLength - 8, size - shortHint - 8],
    ]);
    expect(recovered.footer.footerLength).toBe(footerLength);
  });

  it("projectedReader requests only the exact footer bytes when ManifestFile.footer_len is present", async () => {
    const { bytes } = makeLargeCompact({ rowGroups: 4, rowGroupSize: 100, noiseWidth: 300 });
    const footerLength = new DataView(bytes).getUint32(bytes.byteLength - 8, true);
    expect(footerLength + 8).toBeLessThan(defaultFooterProbeBytes(bytes.byteLength));
    const entryBase: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=proj-footer.parquet",
      start: "2026-12-24T00:00:00.000Z",
      end: "2026-12-24T01:00:00.000Z",
      size: bytes.byteLength,
      rows: 400,
      etag: '"proj-footer-v1"',
    };

    const withHintRanges: Array<[number, number]> = [];
    const readWithHint = projectedReader(
      {
        cacheScope: "sess:proj-footer-with",
        fetchRange: async (_file, start, end) => {
          withHintRanges.push([start, end]);
          return bytes.slice(start, end);
        },
      },
      ["timestamp", "status"],
      undefined,
      undefined,
      "request",
      { preferRanges: true },
    );
    const planWithHint = await readWithHint({ ...entryBase, footer_len: footerLength });
    await planWithHint.read();
    expect(withHintRanges[0]).toEqual([bytes.byteLength - footerLength - 8, bytes.byteLength]);

    const withoutHintRanges: Array<[number, number]> = [];
    const readWithoutHint = projectedReader(
      {
        cacheScope: "sess:proj-footer-without",
        fetchRange: async (_file, start, end) => {
          withoutHintRanges.push([start, end]);
          return bytes.slice(start, end);
        },
      },
      ["timestamp", "status"],
      undefined,
      undefined,
      "request",
      { preferRanges: true },
    );
    const planWithoutHint = await readWithoutHint(entryBase);
    await planWithoutHint.read();
    expect(withoutHintRanges[0]).toEqual([
      Math.max(0, bytes.byteLength - defaultFooterProbeBytes(bytes.byteLength)),
      bytes.byteLength,
    ]);
  });

  it("does not persist a redundant projected entry when whole or derivedWhole is written or resident", async () => {
    const { bytes, startMs, endMs, totalRows } = makeLargeCompact({ rowGroups: 8, rowGroupSize: 250, noiseWidth: 600 });
    const hasProjectionFor = (map: Map<string, { bytes: ArrayBuffer; meta: string }>, fileKey: string) =>
      [...map.keys()].some((k) => k.startsWith(JSON.stringify([fileKey]).slice(0, -1)) && k.includes("\\\"projection\\\""));

    // 1. Whole-first read via fetchFile must not write a duplicate projection entry.
    const wholeEntry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=no-dup-whole.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-no-dup-whole"',
    };
    Object.assign(wholeReadLimits, { anyUpToBytes: bytes.byteLength + 1, closedHourUpToBytes: bytes.byteLength + 1 });
    const wholeCase = createMockCacheSource({ current: bytes }, "sess:svc-nodup");
    const wholeRes1 = await (await projectedReader(wholeCase.source, ["timestamp", "status"])(wholeEntry)).read();
    expect(wholeCase.stats.wholeCalls).toBe(1);
    expect(wholeCase.whole.has(wholeFileIdentity("sess:svc-nodup", wholeEntry, "request"))).toBe(true);
    expect(hasProjectionFor(wholeCase.derived, wholeEntry.key)).toBe(false);
    expect(await query({ "w1.parquet": wholeRes1.bytes }, "SELECT count(*)::INT AS n FROM 'w1.parquet'"))
      .toEqual([{ n: totalRows }]);

    // Reload reuses whole without network fetch or writing a projection entry.
    resetProjectedReadCache();
    const wholeReload = createMockCacheSource({ current: bytes }, "sess:svc-nodup", {
      sharedDerived: wholeCase.derived,
      sharedWhole: wholeCase.whole,
    });
    const wholeRes2 = await (await projectedReader(wholeReload.source, ["timestamp", "status"])(wholeEntry)).read();
    expect(wholeReload.stats.wholeCalls).toBe(0);
    expect(wholeReload.stats.rangeCalls).toEqual([]);
    expect(wholeRes2.cached).toBe(true);
    expect(hasProjectionFor(wholeReload.derived, wholeEntry.key)).toBe(false);

    // 2. Tail-stitch (derivedWhole) persists derivedWhole without a duplicate projection entry.
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    const stitchEntry: ManifestFile = {
      ...wholeEntry,
      key: "processed/request/year=2026/month=12/day=24/compact=no-dup-stitch.parquet",
      etag: '"etag-no-dup-stitch"',
    };
    const stitchCase = createMockCacheSource({ current: bytes }, "sess:svc-nodup");
    const allCols = ["timestamp", "status", "shared_wide", "col_b", "col_c"];
    await (await projectedReader(stitchCase.source, allCols)(stitchEntry)).read();
    expect(stitchCase.stats.wholeCalls).toBe(0);
    expect(stitchCase.derived.has(JSON.stringify([stitchEntry.key, derivedWholeIdentity("sess:svc-nodup", stitchEntry, "request")]))).toBe(true);
    expect(hasProjectionFor(stitchCase.derived, stitchEntry.key)).toBe(false);

    // Reload from cached derivedWhole must also avoid writing a duplicate projection entry.
    resetProjectedReadCache();
    const stitchReload = createMockCacheSource({ current: bytes }, "sess:svc-nodup", {
      sharedDerived: stitchCase.derived,
      sharedWhole: stitchCase.whole,
    });
    const stitchRes2 = await (await projectedReader(stitchReload.source, ["timestamp", "status"])(stitchEntry)).read();
    expect(stitchReload.stats.wholeCalls).toBe(0);
    expect(stitchReload.stats.rangeCalls).toEqual([]);
    expect(stitchRes2.cached).toBe(true);
    expect(hasProjectionFor(stitchReload.derived, stitchEntry.key)).toBe(false);

    // 3. Pure ranged read (no whole/derivedWhole) still persists its projection entry.
    resetProjectedReadCache();
    const rangeEntry: ManifestFile = {
      ...wholeEntry,
      key: "processed/request/year=2026/month=12/day=24/compact=keep-range-proj.parquet",
      etag: '"etag-keep-range-proj"',
    };
    const rangeCase = createMockCacheSource({ current: bytes }, "sess:svc-nodup");
    await (await projectedReader(rangeCase.source, ["timestamp", "status"], undefined, { fromMs: startMs + 1000, toMs: endMs })(rangeEntry)).read();
    expect(hasProjectionFor(rangeCase.derived, rangeEntry.key)).toBe(true);
  });
});

function makeWideRangeCompact(options?: { statusValue?: number; rowGroupSize?: number; rowGroups?: number; noiseWidth?: number }) {
  const rowGroupSize = options?.rowGroupSize ?? 1000;
  const rowGroups = options?.rowGroups ?? 2;
  const totalRows = rowGroupSize * rowGroups;
  const noiseWidth = options?.noiseWidth ?? 900;
  const statusValue = options?.statusValue ?? 200;
  const startMs = Date.parse("2026-12-24T00:00:00Z");
  const bytes = parquetWriteBuffer({
    codec: "UNCOMPRESSED",
    rowGroupSize,
    columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
      { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => statusValue) },
      { name: "shared_wide", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
      { name: "filler_1", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
      { name: "filler_2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
      { name: "filler_3", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
      { name: "col_c", type: "STRING", data: Array.from({ length: totalRows }, () => noise(noiseWidth)) },
    ],
  });
  return { bytes, startMs, endMs: startMs + totalRows * 1000, totalRows };
}

function makeFakeCacheStorage() {
  const stores = new Map<string, Map<string, { body: ArrayBuffer; status: number; headers: Headers }>>();
  const ensureStore = (name: string) => {
    let store = stores.get(name);
    if (!store) {
      store = new Map();
      stores.set(name, store);
    }
    return store;
  };
  const cacheFor = (name: string) => {
    const store = ensureStore(name);
    return {
      store,
      match: async (url: string) => {
        const entry = store.get(url);
        return entry ? new Response(entry.body.slice(0), { status: entry.status, headers: entry.headers }) : undefined;
      },
      put: async (url: string, res: Response) => {
        const body = await res.arrayBuffer();
        store.set(url, { body, status: res.status, headers: new Headers(res.headers) });
      },
      delete: async (url: string) => store.delete(url),
      keys: async () => [...store.keys()].map((url) => ({ url })),
    };
  };
  vi.stubGlobal("caches", {
    open: async (name: string) => cacheFor(name),
    keys: async () => [...stores.keys()],
    delete: async (name: string) => stores.delete(name),
  });
  return { stores, cacheFor };
}

describe("persistent byte-range cache and unified projection identity", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("normalizes trailing colon, deduplicates/sorts columns, and isolates projection/range keys by scope, revision, and rowGroups", () => {
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=key-test.parquet",
      start: "2026-12-24T00:00:00.000Z",
      end: "2026-12-24T01:00:00.000Z",
      size: 1024 * 1024,
      rows: 100,
      etag: '"etag-v1"',
      schema_version: "2",
    };

    expect(derivedProjectionIdentity("sess:", entry, ["url", "timestamp", "url"]))
      .toBe(derivedProjectionIdentity("sess", entry, ["timestamp", "url"]));
    expect(derivedProjectionIdentity("sess:svc-a", entry, ["timestamp", "url"]))
      .not.toBe(derivedProjectionIdentity("sess:svc-b", entry, ["timestamp", "url"]));
    expect(derivedProjectionIdentity("sess:svc-a", entry, ["timestamp", "url"], [0, 2]))
      .not.toBe(derivedProjectionIdentity("sess:svc-a", entry, ["timestamp", "url"]));
    expect(derivedProjectionIdentity("sess:svc-a", entry, ["timestamp", "url"]))
      .not.toBe(derivedProjectionIdentity("sess:svc-a", { ...entry, etag: '"etag-v2"' }, ["timestamp", "url"]));
    expect(derivedProjectionIdentity("sess:svc-a", entry, ["timestamp", "url"]))
      .not.toBe(derivedProjectionIdentity("sess:svc-a", { ...entry, size: entry.size + 1 }, ["timestamp", "url"]));
    expect(derivedProjectionIdentity("sess:svc-a", entry, ["timestamp", "url"]))
      .not.toBe(derivedProjectionIdentity("sess:svc-a", { ...entry, schema_version: "3" }, ["timestamp", "url"]));

    expect(persistentRangeIdentity("sess:", entry, 0, 65536))
      .toBe(persistentRangeIdentity("sess", entry, 0, 65536));
    expect(persistentRangeIdentity("sess:svc-a", entry, 0, 65536))
      .not.toBe(persistentRangeIdentity("sess:svc-b", entry, 0, 65536));
    expect(persistentRangeIdentity("sess:svc-a", entry, 0, 65536))
      .not.toBe(persistentRangeIdentity("sess:svc-a", { ...entry, etag: '"etag-v2"' }, 0, 65536));
    expect(persistentRangeIdentity("sess:svc-a", entry, 0, 65536))
      .not.toBe(persistentRangeIdentity("sess:svc-a", { ...entry, size: entry.size + 1 }, 0, 65536));
    expect(persistentRangeIdentity("sess:svc-a", entry, 0, 65536))
      .not.toBe(persistentRangeIdentity("sess:svc-a", { ...entry, schema_version: "3" }, 0, 65536));
    expect(persistentRangeIdentity("sess:svc-a", entry, 0, 65536))
      .not.toBe(persistentRangeIdentity("sess:svc-a", entry, 0, 65537));
  });

  it("reuses persisted coalesced byte ranges across reload for different column sets with zero duplicate fetchRange calls", async () => {
    const { bytes, startMs, endMs, totalRows } = makeWideRangeCompact();
    expect(bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);

    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=persist-range-reload.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-persist-1"',
    };

    const sharedDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const sharedWhole = new Map<string, ArrayBuffer>();
    const first = createMockCacheSource({ current: bytes }, "sess:svc-a", { sharedDerived, sharedWhole });
    const res1 = await (await projectedReader(first.source, ["timestamp", "status", "shared_wide"])(entry)).read();
    expect(first.stats.dataRangeCalls.length).toBeGreaterThan(0);
    expect(first.stats.wholeCalls).toBe(0);
    const firstRanges = first.stats.dataRangeCalls.filter(
      (r) => r.end - r.start >= MIN_PERSISTENT_RANGE_BYTES && r.end - r.start <= MAX_PERSISTENT_RANGE_BYTES,
    );
    expect(firstRanges.length).toBeGreaterThan(0);
    for (const r of firstRanges) {
      expect(sharedDerived.has(JSON.stringify([entry.key, persistentRangeIdentity("sess:svc-a", entry, r.start, r.end)]))).toBe(true);
    }
    expect(await query({ "r1.parquet": res1.bytes }, "SELECT count(*)::INT AS n FROM 'r1.parquet'"))
      .toEqual([{ n: totalRows }]);

    // Simulate full page.goto() reload: clear all in-memory caches and construct a fresh source.
    resetProjectedReadCache();
    const second = createMockCacheSource({ current: bytes }, "sess:svc-a", { sharedDerived, sharedWhole });
    const res2 = await (await projectedReader(second.source, ["timestamp", "status", "shared_wide", "col_c"])(entry)).read();
    expect(second.stats.wholeCalls).toBe(0);
    const firstRangeSet = new Set(firstRanges.map((r) => `${r.start}-${r.end}`));
    const dupes = second.stats.dataRangeCalls.filter((r) => firstRangeSet.has(`${r.start}-${r.end}`));
    expect(dupes).toEqual([]);
    // Only the new col_c ranges were fetched over the network.
    expect(second.stats.dataRangeCalls.length).toBeGreaterThan(0);
    expect(second.stats.dataRangeBytes).toBeLessThan(res2.bytes.byteLength);
    expect(await query({ "r2.parquet": res2.bytes }, "SELECT count(*)::INT AS n, count(col_c)::INT AS c FROM 'r2.parquet'"))
      .toEqual([{ n: totalRows, c: totalRows }]);
  });

  it("enforces 32 KiB..4 MiB bounds, isolates etag/scope/serviceId, and never double-stores ranges on whole or derivedWhole", async () => {
    const { bytes, startMs, endMs, totalRows } = makeWideRangeCompact();
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=bounds.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-bounds-1"',
    };

    const hasRangeFor = (map: Map<string, { bytes: ArrayBuffer; meta: string }>, key: string) =>
      [...map.keys()].some((k) => k.startsWith(JSON.stringify([key]).slice(0, -1)) && k.includes("parquet-range-v1"));

    // 1. Range strictly under 32 KiB is NOT persisted; 32 KiB exact IS persisted.
    const smallShared = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const smallCase = createMockCacheSource({ current: bytes }, "sess:svc-a", { sharedDerived: smallShared });
    const footer = await readParquetFooter(bytes.byteLength, async (s, e) => bytes.slice(s, e));
    const smallEnd = MIN_PERSISTENT_RANGE_BYTES - 1;
    const exactStart = footer.metadata.row_groups[0].columns[0].meta_data!.data_page_offset;
    expect(exactStart).toBeDefined();
    // Seed a sub-32KiB read via narrow timestamp+status projection, then check only >=32KiB persisted.
    await (await projectedReader(smallCase.source, ["status"])(entry)).read();
    for (const [k, v] of smallShared.entries()) {
      if (k.includes("parquet-range-v1")) {
        expect(v.bytes.byteLength).toBeGreaterThanOrEqual(MIN_PERSISTENT_RANGE_BYTES);
        expect(v.bytes.byteLength).toBeLessThanOrEqual(MAX_PERSISTENT_RANGE_BYTES);
      }
    }
    expect(smallEnd).toBe(32 * 1024 - 1);

    // Directly verify exact 32 KiB / 4 MiB persistence boundaries (32 KiB - 1 and 4 MiB + 1 skipped).
    const boundaryShared = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const boundaryCase = createMockCacheSource({ current: bytes }, "sess:svc-a", { sharedDerived: boundaryShared });
    const boundaryEntry: ManifestFile = {
      ...entry,
      key: "processed/request/year=2026/month=12/day=24/compact=boundary-exact.parquet",
      size: 10 * 1024 * 1024,
      etag: '"etag-b-exact"',
    };
    expect(writePersistentRange("sess:svc-a", boundaryCase.source.writeDerivedFile, boundaryEntry, 0, MIN_PERSISTENT_RANGE_BYTES - 1, new ArrayBuffer(MIN_PERSISTENT_RANGE_BYTES - 1))).toBeUndefined();
    await writePersistentRange("sess:svc-a", boundaryCase.source.writeDerivedFile, boundaryEntry, 0, MIN_PERSISTENT_RANGE_BYTES, new Uint8Array(MIN_PERSISTENT_RANGE_BYTES).fill(1).buffer);
    await writePersistentRange("sess:svc-a", boundaryCase.source.writeDerivedFile, boundaryEntry, 0, MAX_PERSISTENT_RANGE_BYTES, new Uint8Array(MAX_PERSISTENT_RANGE_BYTES).fill(2).buffer);
    expect(writePersistentRange("sess:svc-a", boundaryCase.source.writeDerivedFile, boundaryEntry, 0, MAX_PERSISTENT_RANGE_BYTES + 1, new ArrayBuffer(MAX_PERSISTENT_RANGE_BYTES + 1))).toBeUndefined();
    expect(await readPersistentRange("sess:svc-a", boundaryCase.source.readDerivedFile, boundaryEntry, 0, MIN_PERSISTENT_RANGE_BYTES - 1)).toBeNull();
    expect((await readPersistentRange("sess:svc-a", boundaryCase.source.readDerivedFile, boundaryEntry, 0, MIN_PERSISTENT_RANGE_BYTES))?.byteLength).toBe(MIN_PERSISTENT_RANGE_BYTES);
    expect((await readPersistentRange("sess:svc-a", boundaryCase.source.readDerivedFile, boundaryEntry, 0, MAX_PERSISTENT_RANGE_BYTES))?.byteLength).toBe(MAX_PERSISTENT_RANGE_BYTES);
    expect(await readPersistentRange("sess:svc-a", boundaryCase.source.readDerivedFile, boundaryEntry, 0, MAX_PERSISTENT_RANGE_BYTES + 1)).toBeNull();
    expect(boundaryShared.size).toBe(2);

    // Use real range sizes on a second wide file to confirm etag and scope isolation.
    const { bytes: bytesV2 } = makeWideRangeCompact({ statusValue: 404 });
    const isoShared = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const isoEntry: ManifestFile = {
      ...entry,
      key: "processed/request/year=2026/month=12/day=24/compact=iso.parquet",
      etag: '"etag-iso-v1"',
    };
    const iso1 = createMockCacheSource({ current: bytes }, "sess-1:svc-a", { sharedDerived: isoShared });
    await (await projectedReader(iso1.source, ["timestamp", "status", "shared_wide"])(isoEntry)).read();
    expect(hasRangeFor(isoShared, isoEntry.key)).toBe(true);

    // Etag change must miss persistent range cache and return updated status=404 rows.
    resetProjectedReadCache();
    const isoEtag = createMockCacheSource({ current: bytesV2 }, "sess-1:svc-a", { sharedDerived: isoShared });
    const etagRes = await (await projectedReader(isoEtag.source, ["timestamp", "status", "shared_wide", "col_c"])({
      ...isoEntry,
      size: bytesV2.byteLength,
      etag: '"etag-iso-v2"',
    })).read();
    expect(isoEtag.stats.dataRangeCalls.length).toBeGreaterThan(0);
    expect(await query({ "etag.parquet": etagRes.bytes }, "SELECT DISTINCT status FROM 'etag.parquet'"))
      .toEqual([{ status: 404 }]);

    // Scope change (user switch) must miss persistent range cache.
    resetProjectedReadCache();
    const isoScope = createMockCacheSource({ current: bytesV2 }, "sess-2:svc-a", { sharedDerived: isoShared });
    const scopeRes = await (await projectedReader(isoScope.source, ["timestamp", "status", "shared_wide", "col_c"])(isoEntry)).read();
    expect(isoScope.stats.dataRangeCalls.length).toBeGreaterThan(0);
    expect(await query({ "scope.parquet": scopeRes.bytes }, "SELECT DISTINCT status FROM 'scope.parquet'"))
      .toEqual([{ status: 404 }]);

    // Whole-first and tail-stitch (derivedWhole) must NOT double-store parquet-range-v1 entries.
    resetProjectedReadCache();
    const wholeDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const wholeStore = new Map<string, ArrayBuffer>();
    Object.assign(wholeReadLimits, { anyUpToBytes: bytes.byteLength + 1, closedHourUpToBytes: bytes.byteLength + 1 });
    try {
      const wholeCase = createMockCacheSource({ current: bytes }, "sess:svc-a", { sharedDerived: wholeDerived, sharedWhole: wholeStore });
      await (await projectedReader(wholeCase.source, ["timestamp", "status", "shared_wide"])(entry)).read();
      expect(hasRangeFor(wholeDerived, entry.key)).toBe(false);
    } finally {
      Object.assign(wholeReadLimits, DEFAULT_LIMITS);
    }

    resetProjectedReadCache();
    Object.assign(wholeReadLimits, { anyUpToBytes: 0, closedHourUpToBytes: 0 });
    try {
      const { bytes: stitchBytes, startMs: stitchStart, endMs: stitchEnd, totalRows: stitchRows } =
        makeLargeCompact({ rowGroups: 8, rowGroupSize: 250, noiseWidth: 600 });
      const stitchDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
      const stitchEntry: ManifestFile = {
        ...entry,
        key: "processed/request/year=2026/month=12/day=24/compact=stitch-no-range.parquet",
        start: new Date(stitchStart).toISOString(),
        end: new Date(stitchEnd).toISOString(),
        size: stitchBytes.byteLength,
        rows: stitchRows,
        etag: '"etag-stitch-1"',
      };
      const stitchCase = createMockCacheSource({ current: stitchBytes }, "sess:svc-a", { sharedDerived: stitchDerived });
      await (await projectedReader(stitchCase.source, ["timestamp", "status", "shared_wide", "col_b", "col_c"])(stitchEntry)).read();
      expect(stitchDerived.has(JSON.stringify([stitchEntry.key, derivedWholeIdentity("sess:svc-a", stitchEntry, "request")]))).toBe(true);
      expect(hasRangeFor(stitchDerived, stitchEntry.key)).toBe(false);
    } finally {
      Object.assign(wholeReadLimits, DEFAULT_LIMITS);
    }
  });

  it("persists range entries through real browserSource with exact StoreIndex bytes and non-zero LRU timestamp", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.setSystemTime(Date.parse("2026-12-27T15:00:00Z"));
    const MiB = 1024 * 1024;
    const { stores, cacheFor } = makeFakeCacheStorage();
    const usedBytes = () =>
      [...(stores.get(CACHE_NAME)?.values() ?? [])].reduce((sum, entry) => {
        const cl = Number(entry.headers.get("content-length") ?? 0);
        const db = Number(entry.headers.get(DERIVED_BYTES_HEADER) ?? 0);
        return sum + (cl > 0 ? cl : db);
      }, 0);
    vi.stubGlobal("navigator", {
      storage: {
        estimate: async () => ({ usage: usedBytes(), quota: 20 * MiB }),
      },
    });
    const wholeBody = new Uint8Array(MiB).fill(3).buffer;
    const { bytes, startMs, endMs, totalRows } = makeWideRangeCompact();
    const compactEntry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=store-index-range.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-si-1"',
    };
    const oldWholeKey = (i: number) => `processed/request/year=2026/month=12/day=20/w-${i}.parquet`;
    vi.stubGlobal("fetch", vi.fn(async (rawUrl: string) => {
      const url = new URL(rawUrl, "http://localhost");
      const key = url.pathname.startsWith("/fos/") ? decodeURIComponent(url.pathname.slice(5)) : url.searchParams.get("key") ?? "";
      return new Response(wholeBody.slice(0), {
        status: 200,
        headers: { "content-length": String(MiB), etag: `"w-${key}"` },
      });
    }));

    const source1 = browserSource("", { serviceId: "svc-si" }, { cacheScope: "si-session" });
    // Populate 11 older 1 MiB whole files (11 MiB total, t0..t10) inside 80% of 20 MiB = 16 MiB.
    for (let i = 0; i < 11; i += 1) {
      await source1.fetchFile(oldWholeKey(i));
      await source1.drainPendingStores();
      vi.advanceTimersByTime(1_000);
    }

    const fetchedRanges: Array<{ start: number; end: number }> = [];
    const projSource1: ProjectionSource = {
      cacheScope: source1.cacheScope,
      readDerivedFile: source1.readDerivedFile,
      writeDerivedFile: source1.writeDerivedFile,
      fetchFile: source1.fetchFile,
      hasFile: source1.hasFile,
      fetchRange: async (_f, start, end) => {
        if (end < bytes.byteLength) fetchedRanges.push({ start, end });
        return bytes.slice(start, end);
      },
    };
    await (await projectedReader(projSource1, ["timestamp", "status", "shared_wide"])(compactEntry)).read();
    await source1.drainPendingStores();
    await vi.advanceTimersByTimeAsync(2_200);
    // Drain the meta cache flush triggered by StoreIndex timer.
    await source1.drainPendingStores();
    await Promise.resolve();

    const fileCache = cacheFor(CACHE_NAME).store;
    const rangeEntries = [...fileCache.entries()].filter(([url]) => url.includes("parquet-range-v1"));
    expect(rangeEntries.length).toBeGreaterThan(0);
    const derivedEntriesForCompact = [...fileCache.entries()].filter(([url]) => url.includes("store-index-range.parquet"));
    const maxDerivedBytes = Math.max(...derivedEntriesForCompact.map(([, entry]) => Number(entry.headers.get(DERIVED_BYTES_HEADER))));
    for (const [, entry] of rangeEntries) {
      const headerBytes = Number(entry.headers.get(DERIVED_BYTES_HEADER));
      expect(headerBytes).toBe(entry.body.byteLength);
      expect(headerBytes).toBeGreaterThanOrEqual(MIN_PERSISTENT_RANGE_BYTES);
      expect(headerBytes).toBeLessThanOrEqual(MAX_PERSISTENT_RANGE_BYTES);
    }

    const stats = await getStoreStats();
    const metaIndexRes = stores.get(STORE_META_CACHE)?.get("/__fla_store_index?v=1");
    expect(metaIndexRes).toBeDefined();
    const metaIndex = JSON.parse(new TextDecoder().decode(metaIndexRes!.body)) as Record<string, [number, number]>;
    expect(metaIndex[compactEntry.key]).toBeDefined();
    expect(metaIndex[compactEntry.key][0]).toBeGreaterThan(0);
    // StoreIndex records exact max derived size for compactEntry (never 0, never missing).
    expect(metaIndex[compactEntry.key][1]).toBe(maxDerivedBytes);
    expect(stats.indexedBytes).toBeGreaterThanOrEqual(11 * MiB + maxDerivedBytes);

    // Push past 80% of 20 MiB (16 MiB): oldest whole file w-0 MUST be evicted BEFORE the range entry (at > 0).
    vi.advanceTimersByTime(1_000);
    for (let i = 11; i < 15; i += 1) {
      await source1.fetchFile(oldWholeKey(i));
      await source1.drainPendingStores();
      vi.advanceTimersByTime(1_000);
    }
    const remainingUrls = [...fileCache.keys()];
    expect(remainingUrls.some((url) => url.includes("w-0.parquet"))).toBe(false);
    expect(remainingUrls.some((url) => url.includes("parquet-range-v1"))).toBe(true);

    // Simulate full reload: wipe in-memory range/footer/derived caches and create a fresh browserSource.
    resetProjectedReadCache();
    source1.clearMemoryCache?.();
    const source2 = browserSource("", { serviceId: "svc-si" }, { cacheScope: "si-session" });
    const reloadFetchedRanges: Array<{ start: number; end: number }> = [];
    const projSource2: ProjectionSource = {
      cacheScope: source2.cacheScope,
      readDerivedFile: source2.readDerivedFile,
      writeDerivedFile: source2.writeDerivedFile,
      fetchFile: source2.fetchFile,
      hasFile: source2.hasFile,
      fetchRange: async (_f, start, end) => {
        if (end < bytes.byteLength) reloadFetchedRanges.push({ start, end });
        return bytes.slice(start, end);
      },
    };
    await (await projectedReader(projSource2, ["timestamp", "status", "shared_wide", "col_c"])(compactEntry)).read();
    const firstSet = new Set(fetchedRanges.map((r) => `${r.start}-${r.end}`));
    expect(reloadFetchedRanges.filter((r) => firstSet.has(`${r.start}-${r.end}`))).toEqual([]);
    expect(reloadFetchedRanges.length).toBeGreaterThan(0);
  });
});

describe("readSharedCachedRange", () => {
  it("coalesces exact and subset in-flight reads, isolates AbortSignal, honors active waiter canPersist, and enforces etag/epoch safety", async () => {
    const fileBytes = new Uint8Array(96 * 1024);
    for (let i = 0; i < fileBytes.length; i++) fileBytes[i] = i % 251;
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=shared-range.parquet",
      start: "2026-12-24T00:00:00.000Z",
      end: "2026-12-24T01:00:00.000Z",
      size: fileBytes.byteLength,
      rows: 100,
      etag: '"sr-v1"',
    };
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const readDerivedFile = async (key: string, identity: string) => {
      const hit = derived.get(JSON.stringify([key, identity]));
      return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
    };
    const writeDerivedFile = async (key: string, identity: string, bytes: ArrayBuffer, meta: string) => {
      derived.set(JSON.stringify([key, identity]), { bytes: bytes.slice(0), meta });
    };

    let fetchCalls = 0;
    let release!: () => void;
    let sharedSignalSeen: AbortSignal | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const fetchRange = async (start: number, end: number, sig: AbortSignal) => {
      fetchCalls += 1;
      sharedSignalSeen = sig;
      await new Promise<void>((resolve, reject) => {
        const onAbort = () => reject(sig.reason);
        if (sig.aborted) {
          onAbort();
          return;
        }
        sig.addEventListener("abort", onAbort, { once: true });
        void gate.then(() => {
          sig.removeEventListener("abort", onAbort);
          resolve();
        });
      });
      return fileBytes.buffer.slice(start, end);
    };

    // Creator (A) requests [0, 48 KiB) with persistRange=false and aborts; subset waiter (B) asks for [4 KiB, 20 KiB) with persistRange=true.
    const ctrlA = new AbortController();
    const ctrlB = new AbortController();
    const pA = readSharedCachedRange({
      cacheScope: "sess:svc-sr",
      file: entry,
      start: 0,
      end: 48 * 1024,
      readDerivedFile,
      writeDerivedFile,
      fetchRange,
      signal: ctrlA.signal,
      canPersist: () => false,
      persistRange: false,
    });
    const pB = readSharedCachedRange({
      cacheScope: "sess:svc-sr",
      file: entry,
      start: 4 * 1024,
      end: 20 * 1024,
      readDerivedFile,
      writeDerivedFile,
      fetchRange,
      signal: ctrlB.signal,
      canPersist: () => true,
      persistRange: true,
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(fetchCalls).toBe(1);

    ctrlA.abort(new Error("creator-aborted"));
    await expect(pA).rejects.toThrow("creator-aborted");
    expect(sharedSignalSeen?.aborted).toBe(false);

    release();
    const resB = await pB;
    expect(fetchCalls).toBe(1);
    expect(resB.networkBytes).toBe(0);
    expect(new Uint8Array(resB.bytes)).toEqual(fileBytes.slice(4 * 1024, 20 * 1024));
    expect(derived.has(JSON.stringify([entry.key, persistentRangeIdentity("sess:svc-sr", entry, 0, 48 * 1024)]))).toBe(true);

    // Waiter B's active canPersist populated the shared LRU, so subsequent subset read hits memory with 0 fetches.
    const cachedHit = await readSharedCachedRange({
      cacheScope: "sess:svc-sr",
      file: entry,
      start: 8 * 1024,
      end: 16 * 1024,
      fetchRange,
    });
    expect(fetchCalls).toBe(1);
    expect(cachedHit.networkBytes).toBe(0);
    expect(new Uint8Array(cachedHit.bytes)).toEqual(fileBytes.slice(8 * 1024, 16 * 1024));

    // Different ETag misses the LRU and fetches fresh bytes.
    const updatedBytes = new Uint8Array(fileBytes.length).fill(7);
    const v2 = await readSharedCachedRange({
      cacheScope: "sess:svc-sr",
      file: { ...entry, etag: '"sr-v2"' },
      start: 8 * 1024,
      end: 16 * 1024,
      fetchRange: async (s, e) => {
        fetchCalls += 1;
        return updatedBytes.buffer.slice(s, e);
      },
    });
    expect(fetchCalls).toBe(2);
    expect(new Uint8Array(v2.bytes)).toEqual(updatedBytes.slice(8 * 1024, 16 * 1024));

    // Bumping store meta epoch clears the in-memory range LRU.
    bumpStoreMetaEpoch();
    const afterEpoch = await readSharedCachedRange({
      cacheScope: "sess:svc-sr",
      file: entry,
      start: 8 * 1024,
      end: 16 * 1024,
      fetchRange: async (s, e) => {
        fetchCalls += 1;
        return fileBytes.buffer.slice(s, e);
      },
    });
    expect(fetchCalls).toBe(3);
    expect(afterEpoch.networkBytes).toBe(8 * 1024);

    // Aborting all waiters aborts the underlying fetch signal.
    let allAborted = false;
    const ctrl1 = new AbortController();
    const ctrl2 = new AbortController();
    const abortFetch = async (_s: number, _e: number, sig: AbortSignal) =>
      new Promise<ArrayBuffer>((_resolve, reject) => {
        sig.addEventListener("abort", () => {
          allAborted = true;
          reject(sig.reason);
        }, { once: true });
      });
    const w1 = readSharedCachedRange({
      cacheScope: "sess:svc-sr",
      file: entry,
      start: 48 * 1024,
      end: 80 * 1024,
      fetchRange: abortFetch,
      signal: ctrl1.signal,
    });
    const w2 = readSharedCachedRange({
      cacheScope: "sess:svc-sr",
      file: entry,
      start: 52 * 1024,
      end: 76 * 1024,
      fetchRange: abortFetch,
      signal: ctrl2.signal,
    });
    ctrl1.abort(new Error("w1-abort"));
    await expect(w1).rejects.toThrow("w1-abort");
    expect(allAborted).toBe(false);
    ctrl2.abort(new Error("w2-abort"));
    await expect(w2).rejects.toThrow("w2-abort");
    expect(allAborted).toBe(true);

    // Files without etag never share cache or coalesce in-flight requests.
    const noEtag: ManifestFile = { ...entry, etag: undefined };
    let noEtagCalls = 0;
    const noEtagFetch = async (s: number, e: number) => {
      noEtagCalls += 1;
      return fileBytes.buffer.slice(s, e);
    };
    await Promise.all([
      readSharedCachedRange({ cacheScope: "sess:svc-sr", file: noEtag, start: 0, end: 4096, fetchRange: noEtagFetch }),
      readSharedCachedRange({ cacheScope: "sess:svc-sr", file: noEtag, start: 0, end: 4096, fetchRange: noEtagFetch }),
    ]);
    expect(noEtagCalls).toBe(2);
  });

  it("coalesces concurrent missing gap fetches when savedBytes >= 32 KiB", async () => {
    const fileBytes = new Uint8Array(96 * 1024);
    for (let i = 0; i < fileBytes.length; i++) fileBytes[i] = (i * 7) % 253;
    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=shared-stitch.parquet",
      start: "2026-12-24T00:00:00.000Z",
      end: "2026-12-24T01:00:00.000Z",
      size: fileBytes.byteLength,
      rows: 100,
      etag: '"stitch-v1"',
    };
    await readSharedCachedRange({
      cacheScope: "sess:svc-st",
      file: entry,
      start: 0,
      end: 36 * 1024,
      fetchRange: async (s, e) => fileBytes.buffer.slice(s, e),
    });

    let gapCalls = 0;
    let releaseGap!: () => void;
    const gapGate = new Promise<void>((resolve) => {
      releaseGap = resolve;
    });
    const fetchGap = async (s: number, e: number) => {
      gapCalls += 1;
      await gapGate;
      return fileBytes.buffer.slice(s, e);
    };
    const [r1, r2] = await Promise.all([
      readSharedCachedRange({ cacheScope: "sess:svc-st", file: entry, start: 0, end: 80 * 1024, fetchRange: fetchGap }),
      readSharedCachedRange({ cacheScope: "sess:svc-st", file: entry, start: 0, end: 80 * 1024, fetchRange: fetchGap }),
      new Promise<void>((resolve) => setTimeout(() => { releaseGap(); resolve(); }, 10)),
    ]);
    expect(gapCalls).toBe(1);
    expect(new Uint8Array(r1.bytes)).toEqual(fileBytes.slice(0, 80 * 1024));
    expect(new Uint8Array(r2.bytes)).toEqual(fileBytes.slice(0, 80 * 1024));
    expect(r1.networkBytes + r2.networkBytes).toBe(44 * 1024);
  });

  it("skips whole-file fallback when cached ranges already cover the projection or exceed uncovered bytes", async () => {
    const { bytes, totalRows } = makeLargeCompact({ rowGroups: 6, rowGroupSize: 200, noiseWidth: 600 });
    const cols = ["timestamp", "status", "shared_wide", "col_b"];
    const footer = await readParquetFooter(bytes.byteLength, async (s, e) => bytes.slice(s, e));
    const plan = planParquetProjection(footer, new Set(cols));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeGreaterThanOrEqual(5);
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(true);

    const entry: ManifestFile = {
      key: "processed/request/year=2026/month=12/day=24/compact=cached-no-fallback.parquet",
      start: "2026-12-24T00:00:00.000Z",
      end: "2026-12-24T01:00:00.000Z",
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-cached-no-fallback"',
    };
    const cacheScope = "sess:svc-cached-nofb";
    const fullCase = createMockCacheSource({ current: bytes }, cacheScope);
    // Warm every planned range in the shared LRU without populating the derived projection key.
    for (const r of plan.ranges) {
      await readSharedCachedRange({
        cacheScope,
        file: entry,
        start: r.start,
        end: r.end,
        fetchRange: async (s, e) => bytes.slice(s, e),
      });
    }
    const fullRes = await (await projectedReader(
      fullCase.source,
      cols,
      undefined,
      undefined,
      "request",
      { preferRanges: true },
    )(entry)).read();
    expect(fullCase.stats.wholeCalls).toBe(0);
    expect(fullCase.stats.dataRangeCalls).toEqual([]);
    expect(fullCase.stats.dataRangeBytes).toBe(0);
    expect(fullRes.downloaded).toBe(bytes.byteLength - footer.tail!.start);
    expect(await query({ "full.parquet": fullRes.bytes }, "SELECT count(*)::INT AS n FROM 'full.parquet'"))
      .toEqual([{ n: totalRows }]);

    // Pre-warm just over half of the planned bytes so savedBytes >= uncoveredBytes, keeping ranged reads.
    resetProjectedReadCache();
    const partialEntry: ManifestFile = {
      ...entry,
      key: "processed/request/year=2026/month=12/day=24/compact=partial-no-fallback.parquet",
      etag: '"etag-partial-no-fallback"',
    };
    const partialCase = createMockCacheSource({ current: bytes }, cacheScope);
    const tailStart = footer.tail!.start;
    const headRanges = plan.ranges
      .map((r) => ({ start: r.start, end: Math.min(r.end, tailStart) }))
      .filter((r) => r.end > r.start);
    const headTotal = headRanges.reduce((sum, r) => sum + (r.end - r.start), 0);
    let warmedBytes = 0;
    const uncachedHeadRanges: Array<{ start: number; end: number }> = [];
    for (const r of headRanges) {
      if (warmedBytes * 2 < headTotal) {
        await readSharedCachedRange({
          cacheScope,
          file: partialEntry,
          start: r.start,
          end: r.end,
          fetchRange: async (s, e) => bytes.slice(s, e),
        });
        warmedBytes += r.end - r.start;
      } else {
        uncachedHeadRanges.push(r);
      }
    }
    const uncoveredBytes = uncachedHeadRanges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(warmedBytes).toBeGreaterThanOrEqual(uncoveredBytes);
    expect(uncachedHeadRanges.length).toBeGreaterThan(0);

    const partialRes = await (await projectedReader(
      partialCase.source,
      cols,
      undefined,
      undefined,
      "request",
      { preferRanges: true },
    )(partialEntry)).read();
    expect(partialCase.stats.wholeCalls).toBe(0);
    expect(partialCase.stats.dataRangeCalls).toEqual(uncachedHeadRanges);
    expect(partialCase.stats.dataRangeBytes).toBe(uncoveredBytes);
    expect(await query({ "part.parquet": partialRes.bytes }, "SELECT count(*)::INT AS n FROM 'part.parquet'"))
      .toEqual([{ n: totalRows }]);
  });
});
