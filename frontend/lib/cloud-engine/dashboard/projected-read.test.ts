// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { createNodeBackend } from "./duckdb";
import {
  defaultFooterProbeBytes,
  parquetFooterIdentity,
  planParquetProjection,
  readParquetFooter,
  readsWholeFirst,
  SMALL_FOOTER_PROBE_BYTES,
  wholeReadLimits,
} from "./parquet-projection";
import {
  derivedWholeIdentity,
  effectiveProjectedColumnCount,
  evictCachedFooters,
  prefersWholeForWideProjection,
  projectedReader,
  readSharedParquetFooter,
  resetProjectedReadCache,
  wholeFileIdentity,
  type ProjectionSource,
} from "./projected-read";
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
