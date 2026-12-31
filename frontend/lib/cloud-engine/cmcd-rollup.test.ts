// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { resetAsnNamesForTest, setAsnNamesForTest } from "./asn-names";
import { emptyCmcdAggregates, queryCmcdAggregates } from "./cmcd";
import { DuckDBAnalyticalEngine } from "./dashboard/duckdb";
import {
  clearCmcdRollupCache,
  cmcdFromRollup,
  cmcdRollupEligible,
  getCmcdResidualSections,
  isCmcdPartial,
  MAX_CMCD_ROLLUP_FILES,
  MAX_CMCD_WINDOW_BYTES,
  type CmcdRollupSource,
} from "./cmcd-rollup";
import { MissingCloudFileError } from "./dashboard/file-errors";
import { Histogram } from "./dashboard/histogram";
import { Hll } from "./dashboard/hll";
import { clearManifestCache, observeManifestCommit, type ManifestFile } from "./dashboard/manifest";
import * as parquetMod from "./dashboard/parquet";
import type { RollupTelemetry } from "./dashboard/rollup-query";
import { wholeFileIdentity } from "./dashboard/projected-read";

const T0 = 1_800_000_000_000;
const MIN_5 = 300_000;
const HOUR = 3_600_000;
const CATALOG_HASH = "a".repeat(64);
const CATALOGED_RAW_KEY = `processed/request/catalog1/${CATALOG_HASH}/part-0.parquet`;

function hllBytes(items: string[]): Uint8Array {
  const h = new Hll();
  for (const item of items) h.add(item);
  return h.toBytes();
}

function histBytes(valuesMs: number[]): Uint8Array | null {
  const h = new Histogram();
  for (const ms of valuesMs) h.add(Math.round(ms * 1000));
  return h.toBytes();
}

function makeSummaryBuffer(rows: Array<Record<string, unknown>>): ArrayBuffer {
  const str = (k: string) => rows.map((r) => (r[k] as string | undefined) ?? null);
  const i64 = (k: string) => rows.map((r) => (r[k] == null ? null : BigInt(r[k] as number)));
  const f64 = (k: string) => rows.map((r) => (r[k] as number | undefined) ?? null);
  const bool = (k: string) => rows.map((r) => (r[k] as boolean | undefined) ?? null);
  const bin = (k: string) => rows.map((r) => (r[k] as Uint8Array | undefined) ?? null);
  return parquetWriteBuffer({
    codec: "SNAPPY",
    columnData: [
      { name: "kind", type: "STRING", data: str("kind") },
      { name: "bucket", type: "INT64", data: i64("bucket") },
      { name: "key", type: "STRING", data: str("key") },
      { name: "label", type: "STRING", data: str("label") },
      { name: "truncated", type: "BOOLEAN", data: bool("truncated") },
      { name: "reqs", type: "INT64", data: i64("reqs") },
      { name: "sid_hll", type: "BYTE_ARRAY", data: bin("sid_hll") },
      { name: "rebuffer_events", type: "INT64", data: i64("rebuffer_events") },
      { name: "rebuffer_sid_hll", type: "BYTE_ARRAY", data: bin("rebuffer_sid_hll") },
      { name: "has_bs", type: "INT64", data: i64("has_bs") },
      { name: "has_su", type: "INT64", data: i64("has_su") },
      { name: "has_ot", type: "INT64", data: i64("has_ot") },
      { name: "has_bl", type: "INT64", data: i64("has_bl") },
      { name: "has_br", type: "INT64", data: i64("has_br") },
      { name: "has_mtp", type: "INT64", data: i64("has_mtp") },
      { name: "has_cid", type: "INT64", data: i64("has_cid") },
      { name: "br_sum", type: "DOUBLE", data: f64("br_sum") },
      { name: "br_n", type: "INT64", data: i64("br_n") },
      { name: "tb_sum", type: "DOUBLE", data: f64("tb_sum") },
      { name: "tb_n", type: "INT64", data: i64("tb_n") },
      { name: "bl_sum", type: "DOUBLE", data: f64("bl_sum") },
      { name: "bl_n", type: "INT64", data: i64("bl_n") },
      { name: "mtp_sum", type: "DOUBLE", data: f64("mtp_sum") },
      { name: "mtp_n", type: "INT64", data: i64("mtp_n") },
      { name: "v_br_sum", type: "DOUBLE", data: f64("v_br_sum") },
      { name: "v_br_n", type: "INT64", data: i64("v_br_n") },
      { name: "v_tb_sum", type: "DOUBLE", data: f64("v_tb_sum") },
      { name: "v_tb_n", type: "INT64", data: i64("v_tb_n") },
      { name: "v_bl_sum", type: "DOUBLE", data: f64("v_bl_sum") },
      { name: "v_bl_n", type: "INT64", data: i64("v_bl_n") },
      { name: "util_sum", type: "DOUBLE", data: f64("util_sum") },
      { name: "util_n", type: "INT64", data: i64("util_n") },
      { name: "util_all_sum", type: "DOUBLE", data: f64("util_all_sum") },
      { name: "util_all_n", type: "INT64", data: i64("util_all_n") },
      { name: "startup_requests", type: "INT64", data: i64("startup_requests") },
      { name: "su_bl_sum", type: "DOUBLE", data: f64("su_bl_sum") },
      { name: "su_bl_n", type: "INT64", data: i64("su_bl_n") },
      { name: "su_ttfb_sum", type: "DOUBLE", data: f64("su_ttfb_sum") },
      { name: "su_ttfb_n", type: "INT64", data: i64("su_ttfb_n") },
      { name: "v_bl_hist", type: "BYTE_ARRAY", data: bin("v_bl_hist") },
      { name: "bl_hist", type: "BYTE_ARRAY", data: bin("bl_hist") },
      { name: "v_mtp_hist", type: "BYTE_ARRAY", data: bin("v_mtp_hist") },
      { name: "mtp_hist", type: "BYTE_ARRAY", data: bin("mtp_hist") },
      { name: "min_ts", type: "INT64", data: i64("min_ts") },
      { name: "max_ts", type: "INT64", data: i64("max_ts") },
      { name: "first_ts", type: "INT64", data: i64("first_ts") },
      { name: "last_ts", type: "INT64", data: i64("last_ts") },
    ],
  });
}

function makeFile(
  key: string,
  startMs = T0,
  endMs = T0 + MIN_5,
  overrides: Partial<ManifestFile> = {},
): ManifestFile {
  return {
    key,
    start: new Date(startMs).toISOString(),
    end: new Date(endMs).toISOString(),
    size: 1024,
    rows: 1,
    ...overrides,
  };
}

function rangeParams(startMs = T0, endMs = T0 + MIN_5, extra: Record<string, unknown> = {}) {
  return {
    start_time: new Date(startMs).toISOString(),
    end_time: new Date(endMs).toISOString(),
    ...extra,
  };
}

function simpleBucketRow(bucketMs: number, reqs = 1, extra: Record<string, unknown> = {}) {
  return {
    kind: "bucket",
    bucket: bucketMs,
    reqs,
    sid_hll: hllBytes(["s1"]),
    ...extra,
  };
}

function fileResponse(bytes: ArrayBuffer) {
  return { bytes, cached: false };
}

function staticSource(
  files: ManifestFile[],
  buffers: Record<string, ArrayBuffer>,
  opts: { scope?: string; fetchedKeys?: string[]; listedUrls?: string[] } = {},
): CmcdRollupSource {
  const fetchJson = Object.assign(
    async (url: string) => {
      opts.listedUrls?.push(url);
      return { files, next_cursor: null, complete: true };
    },
    opts.scope ? { manifestCacheScope: () => opts.scope! } : {},
  );
  return {
    fetchJson,
    async fetchFile(key: string) {
      opts.fetchedKeys?.push(key);
      const bytes = buffers[key];
      if (!bytes) throw new MissingCloudFileError(key);
      return fileResponse(bytes);
    },
  };
}

beforeEach(() => {
  clearCmcdRollupCache();
  clearManifestCache();
  resetAsnNamesForTest();
});

afterEach(() => {
  clearCmcdRollupCache();
  clearManifestCache();
  resetAsnNamesForTest();
  vi.restoreAllMocks();
});

describe("cmcdRollupEligible", () => {
  it("accepts default and >= 300s buckets with empty filters or a single exact +status include filter and non-residual sections", () => {
    expect(cmcdRollupEligible({})).toBe(true);
    expect(cmcdRollupEligible({ bucket_seconds: 300 })).toBe(true);
    expect(cmcdRollupEligible({ bucket_seconds: 900 })).toBe(true);
    expect(cmcdRollupEligible({ filters: { country: { mode: "include", values: [] } } })).toBe(true);
    expect(cmcdRollupEligible({ filters: { filter_mode: "and" } as never })).toBe(true);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["200"] } } })).toBe(true);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["0"] } } })).toBe(true);
    expect(
      cmcdRollupEligible({
        filters: {
          filter_mode: "and",
          status: { mode: "include", values: ["200"] },
          country: { mode: "include", values: [] },
        } as never,
      }),
    ).toBe(true);
    expect(cmcdRollupEligible({ sections: ["overview", "sessions_ts", "top_content"] })).toBe(true);
    expect(cmcdRollupEligible({ sections: [] })).toBe(true);
  });

  it("rejects multi-filters, negations, wildcards, non-status filters, custom_filters, residual sections, and buckets below 300s", () => {
    expect(cmcdRollupEligible({ filters: { country: { mode: "include", values: ["US"] } } })).toBe(false);
    expect(cmcdRollupEligible({ filters: { pop: { mode: "include", values: ["IAD"] } } })).toBe(false);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["200", "206"] } } })).toBe(false);
    expect(cmcdRollupEligible({ filters: { status: { mode: "exclude", values: ["200"] } } })).toBe(false);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["20*"] } } })).toBe(false);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["0200"] } } })).toBe(false);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["abc"] } } })).toBe(false);
    expect(
      cmcdRollupEligible({
        filters: {
          status: { mode: "include", values: ["200"] },
          country: { mode: "include", values: ["US"] },
        },
      }),
    ).toBe(false);
    expect(
      cmcdRollupEligible({
        filters: { status: { mode: "include", values: ["200"] } },
        custom_filters: { response_1: { mode: "include", values: ["vip"] } },
      }),
    ).toBe(false);
    expect(cmcdRollupEligible({ custom_filters: { response_1: { mode: "include", values: ["vip"] } } })).toBe(false);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["200"] } }, sections: ["bitrate_ladder"] })).toBe(false);
    expect(cmcdRollupEligible({ sections: ["bitrate_ladder"] })).toBe(false);
    expect(cmcdRollupEligible({ sections: ["overview", "stream_type_dist"] })).toBe(false);
    expect(cmcdRollupEligible({ filters: { status: { mode: "include", values: ["200"] } }, bucket_seconds: 60 })).toBe(false);
    expect(cmcdRollupEligible({ bucket_seconds: 299 })).toBe(false);
    expect(cmcdRollupEligible({ bucket_seconds: 0 })).toBe(false);
    expect(cmcdRollupEligible({ bucket_seconds: -60 })).toBe(false);
    expect(cmcdRollupEligible({ bucket_seconds: Number.NaN })).toBe(false);
  });
});

describe("cmcdFromRollup guards and listing", () => {
  it("returns null for ineligible params and invalid or empty time ranges", async () => {
    const fetchJson = vi.fn();
    const fetchFile = vi.fn();
    const source = { fetchJson, fetchFile };

    expect(await cmcdFromRollup(rangeParams(T0, T0 + MIN_5, { bucket_seconds: 60 }), source)).toBeNull();
    expect(await cmcdFromRollup({ start_time: "not-a-date", end_time: new Date(T0).toISOString() }, source)).toBeNull();
    expect(await cmcdFromRollup(rangeParams(T0, T0), source)).toBeNull();
    expect(await cmcdFromRollup(rangeParams(T0 + MIN_5, T0), source)).toBeNull();
    expect(fetchJson).not.toHaveBeenCalled();
    expect(fetchFile).not.toHaveBeenCalled();
  });

  it("requests view=summary first and skips rows === 0 files", async () => {
    const goodKey = "processed/request/cmcd_summary/window=good.parquet";
    const zeroKey = "processed/request/cmcd_summary/window=zero.parquet";
    const listedUrls: string[] = [];
    const fetchedKeys: string[] = [];
    const files = [
      makeFile(zeroKey, T0, T0 + MIN_5, { rows: 0, size: MAX_CMCD_WINDOW_BYTES + 1 }),
      makeFile(goodKey, T0, T0 + MIN_5, { rows: 2 }),
    ];
    const buffers = {
      [goodKey]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 2 },
        simpleBucketRow(T0, 2),
      ]),
    };

    const res = await cmcdFromRollup(rangeParams(), staticSource(files, buffers, { listedUrls, fetchedKeys }));
    expect(res?.summary.total_requests).toBe(2);
    expect(fetchedKeys).toEqual([goodKey]);
    expect(listedUrls).toHaveLength(1);
    const url = new URL(listedUrls[0], "http://x");
    expect(url.searchParams.get("dataset")).toBe("cmcd_summary");
    expect(url.searchParams.get("view")).toBe("summary");
  });

  it("falls back to unbundled per-window listing when view=summary fails with a non-abort error", async () => {
    const winKey = "processed/request/cmcd_summary/window=fallback.parquet";
    const listedUrls: string[] = [];
    const buffer = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 3 },
      simpleBucketRow(T0, 3),
    ]);
    const source: CmcdRollupSource = {
      async fetchJson(url) {
        listedUrls.push(url);
        if (new URL(url, "http://x").searchParams.get("view") === "summary") {
          throw new Error("unsupported view");
        }
        return { files: [makeFile(winKey)], next_cursor: null, complete: true };
      },
      async fetchFile() {
        return fileResponse(buffer);
      },
    };

    const res = await cmcdFromRollup(rangeParams(), source);
    expect(res?.summary.total_requests).toBe(3);
    expect(listedUrls.map((u) => new URL(u, "http://x").searchParams.get("view"))).toEqual(["summary", null]);
  });

  it("rethrows instead of falling back when aborted during view=summary listing", async () => {
    const controller = new AbortController();
    const listedUrls: string[] = [];
    const source: CmcdRollupSource = {
      async fetchJson(url) {
        listedUrls.push(url);
        controller.abort(new DOMException("cancelled", "AbortError"));
        throw new DOMException("cancelled", "AbortError");
      },
      async fetchFile() {
        throw new Error("should not fetch file");
      },
    };

    await expect(cmcdFromRollup(rangeParams(), source, controller.signal)).rejects.toThrow("cancelled");
    expect(listedUrls).toHaveLength(1);
  });

  it("lets hour and day bundles bypass both file-count and byte caps while unbundled windows enforce them", async () => {
    const sampleBuf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0, 1),
    ]);
    const hourKey = "processed/summary_bundle/cmcd_summary/hour_bundle=0.parquet";
    const dayKey = "processed/summary_bundle/cmcd_summary/day_bundle=0.parquet";
    const bundleFiles: ManifestFile[] = [
      makeFile(hourKey, T0, T0 + HOUR, { kind: "hour", size: MAX_CMCD_WINDOW_BYTES + 1 }),
      makeFile(dayKey, T0, T0 + HOUR, { kind: "day", size: MAX_CMCD_WINDOW_BYTES + 1 }),
      ...Array.from({ length: MAX_CMCD_ROLLUP_FILES }, (_, i) =>
        makeFile(`processed/request/cmcd_summary/w=${i}.parquet`, T0, T0 + MIN_5, { kind: "window", size: 1 }),
      ),
    ];
    const fetchFile = vi.fn(async () => fileResponse(sampleBuf));
    const okBundles = await cmcdFromRollup(rangeParams(T0, T0 + HOUR), {
      async fetchJson() {
        return { files: bundleFiles, next_cursor: null, complete: true };
      },
      fetchFile,
    });
    expect(okBundles?.summary.total_requests).toBe(MAX_CMCD_ROLLUP_FILES + 2);

    const tooManyWindows = Array.from({ length: MAX_CMCD_ROLLUP_FILES + 1 }, (_, i) =>
      makeFile(`processed/request/cmcd_summary/w=${i}.parquet`, T0, T0 + MIN_5, { kind: "window", size: 1 }),
    );
    const fetchFileNever = vi.fn();
    expect(await cmcdFromRollup(rangeParams(), {
      async fetchJson() {
        return { files: tooManyWindows, next_cursor: null, complete: true };
      },
      fetchFile: fetchFileNever,
    })).toBeNull();

    const exactBytes = [
      makeFile("processed/request/cmcd_summary/a.parquet", T0, T0 + MIN_5, { kind: "window", size: MAX_CMCD_WINDOW_BYTES }),
    ];
    expect((await cmcdFromRollup(rangeParams(), {
      async fetchJson() {
        return { files: exactBytes, next_cursor: null, complete: true };
      },
      fetchFile: async () => fileResponse(sampleBuf),
    }))?.summary.total_requests).toBe(1);

    const overBytes = [
      makeFile("processed/request/cmcd_summary/a.parquet", T0, T0 + MIN_5, { kind: "window", size: MAX_CMCD_WINDOW_BYTES }),
      makeFile("processed/request/cmcd_summary/b.parquet", T0, T0 + MIN_5, { kind: "window", size: 1 }),
    ];
    expect(await cmcdFromRollup(rangeParams(), {
      async fetchJson() {
        return { files: overBytes, next_cursor: null, complete: true };
      },
      fetchFile: fetchFileNever,
    })).toBeNull();
    expect(fetchFileNever).not.toHaveBeenCalled();
  });

  it("paginates up to 64 pages, deduplicates keys, and returns null past page 64 or without a cursor", async () => {
    const dupKey = "processed/request/cmcd_summary/w=dup.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0, 1),
    ]);

    const cursors64: Array<string | null> = [];
    const ok64 = await cmcdFromRollup(rangeParams(), {
      async fetchJson(url) {
        const cursor = new URL(url, "http://x").searchParams.get("cursor");
        cursors64.push(cursor);
        const idx = cursor ? Number(cursor) : 0;
        return {
          files: idx === 0 || idx === 63 ? [makeFile(dupKey)] : [],
          next_cursor: idx < 63 ? String(idx + 1) : null,
          complete: idx === 63,
        };
      },
      async fetchFile() {
        return fileResponse(buf);
      },
    });
    expect(cursors64).toHaveLength(64);
    expect(ok64?.summary.total_requests).toBe(1);

    let pages65 = 0;
    const fetchFileNever = vi.fn();
    const tooManyPages = await cmcdFromRollup(rangeParams(), {
      async fetchJson(url) {
        pages65 += 1;
        const idx = Number(new URL(url, "http://x").searchParams.get("cursor") ?? "0");
        return { files: [], next_cursor: String(idx + 1), complete: false };
      },
      fetchFile: fetchFileNever,
    });
    expect(tooManyPages).toBeNull();
    expect(pages65).toBe(64);

    expect(await cmcdFromRollup(rangeParams(), {
      async fetchJson() {
        return { files: [makeFile(dupKey)], next_cursor: null, complete: false };
      },
      fetchFile: fetchFileNever,
    })).toBeNull();
    expect(fetchFileNever).not.toHaveBeenCalled();
  });

  it("coalesces concurrent cmcd_summary listings and keeps surviving waiters alive on abort", async () => {
    const winKey = "processed/request/cmcd_summary/window=shared.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 4 },
      simpleBucketRow(T0, 4),
    ]);
    let listCalls = 0;
    let release!: () => void;
    let abortedSignal: AbortSignal | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const fetchJson = Object.assign(
      vi.fn(async (_url: string, signal?: AbortSignal) => {
        listCalls += 1;
        abortedSignal = signal;
        await gate;
        signal?.throwIfAborted();
        return { files: [makeFile(winKey)], next_cursor: null, complete: true };
      }),
      { manifestCacheScope: () => "cmcd-coalesce-scope" },
    );
    const source: CmcdRollupSource = {
      fetchJson,
      fetchFile: async () => fileResponse(buf),
    };

    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = cmcdFromRollup(rangeParams(), source, ac1.signal);
    const p2 = cmcdFromRollup(rangeParams(), source, ac2.signal);
    await vi.waitFor(() => expect(listCalls).toBe(1));
    ac1.abort(new DOMException("cancelled", "AbortError"));
    await expect(p1).rejects.toThrow("cancelled");
    expect(abortedSignal?.aborted).toBe(false);
    release();
    const res2 = await p2;
    expect(res2?.summary.total_requests).toBe(4);
    expect(listCalls).toBe(1);
  });

  it("does not coalesce across a catalog commit or resync and bypasses in-flight listing on MissingCloudFileError recovery", async () => {
    const oldBundle = "processed/summary_bundle/cmcd_summary/open_bundle=stale.parquet";
    const newBundle = "processed/summary_bundle/cmcd_summary/open_bundle=fresh.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 5 },
      simpleBucketRow(T0, 5),
    ]);
    let listCalls = 0;
    let returnOld = true;
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const fetchJson = Object.assign(
      vi.fn(async () => {
        listCalls += 1;
        if (returnOld && listCalls === 1) {
          await firstGate;
          return { files: [makeFile(oldBundle, T0, T0 + HOUR, { kind: "hour" })], next_cursor: null, complete: true };
        }
        return { files: [makeFile(newBundle, T0, T0 + HOUR, { kind: "hour" })], next_cursor: null, complete: true };
      }),
      { manifestCacheScope: () => "cmcd-commit-isolation-scope" },
    );
    const source: CmcdRollupSource = {
      fetchJson,
      async fetchFile(key) {
        if (key === oldBundle) throw new MissingCloudFileError(key);
        return fileResponse(buf);
      },
    };

    const p1 = cmcdFromRollup(rangeParams(T0, T0 + HOUR), source);
    await vi.waitFor(() => expect(listCalls).toBe(1));
    observeManifestCommit(fetchJson, { type: "commit", generation: 5 });
    const p2 = cmcdFromRollup(rangeParams(T0, T0 + HOUR), source);
    await vi.waitFor(() => expect(listCalls).toBe(2));
    releaseFirst();
    const [r1, r2] = await Promise.all([p1, p2]);
    expect(r1?.summary.total_requests).toBe(5);
    expect(r2?.summary.total_requests).toBe(5);
    // p1 relists freshly after MissingCloudFileError rather than joining stale in-flight state.
    expect(listCalls).toBe(3);

    returnOld = false;
    listCalls = 0;
    const p3 = cmcdFromRollup(rangeParams(T0, T0 + HOUR), source);
    await vi.waitFor(() => expect(listCalls).toBe(1));
    observeManifestCommit(fetchJson, { type: "resync", generation: 6 });
    const p4 = cmcdFromRollup(rangeParams(T0, T0 + HOUR), source);
    await vi.waitFor(() => expect(listCalls).toBe(2));
    await Promise.all([p3, p4]);
    expect(listCalls).toBe(2);
  });

  it("aborts shared cmcd_summary listing only when all waiters abort", async () => {
    const winKey = "processed/request/cmcd_summary/window=all-abort.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0, 1),
    ]);
    let listCalls = 0;
    let sharedSignal: AbortSignal | undefined;
    let rejectFetch!: (reason: unknown) => void;
    const fetchJson = Object.assign(
      vi.fn(async (_url: string, signal?: AbortSignal) => {
        listCalls += 1;
        sharedSignal = signal;
        return new Promise<never>((_resolve, reject) => {
          rejectFetch = reject;
          signal?.addEventListener("abort", () => reject(signal.reason), { once: true });
        });
      }),
      { manifestCacheScope: () => "cmcd-all-abort-scope" },
    );
    const source: CmcdRollupSource = {
      fetchJson,
      fetchFile: async () => fileResponse(buf),
    };

    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = cmcdFromRollup(rangeParams(), source, ac1.signal);
    const p2 = cmcdFromRollup(rangeParams(), source, ac2.signal);
    await vi.waitFor(() => expect(listCalls).toBe(1));
    ac1.abort(new DOMException("first cancelled", "AbortError"));
    await expect(p1).rejects.toThrow("first cancelled");
    expect(sharedSignal?.aborted).toBe(false);
    ac2.abort(new DOMException("second cancelled", "AbortError"));
    await expect(p2).rejects.toThrow("second cancelled");
    expect(sharedSignal?.aborted).toBe(true);
    rejectFetch(new DOMException("second cancelled", "AbortError"));
  });
});

describe("cmcdFromRollup empty listing handling", () => {
  it("returns emptyCmcdAggregates(available) only when raw manifest is complete and fully cataloged", async () => {
    const makeEmptySource = (rawFiles: ManifestFile[]) => ({
      async fetchJson(url: string) {
        const dataset = new URL(url, "http://x").searchParams.get("dataset");
        return {
          files: dataset === "cmcd_summary" ? [] : rawFiles,
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile() {
        throw new Error("should not fetch any file");
      },
    });

    expect(await cmcdFromRollup(rangeParams(), makeEmptySource([]))).toEqual(emptyCmcdAggregates(true));
    expect(await cmcdFromRollup(rangeParams(T0, T0 + MIN_5, { available: false }), makeEmptySource([makeFile(CATALOGED_RAW_KEY)])))
      .toEqual(emptyCmcdAggregates(false));
    expect(await cmcdFromRollup(rangeParams(), makeEmptySource([makeFile("processed/request/window=legacy.parquet")])))
      .toBeNull();
  });

  it("propagates manifest page-limit error when the raw manifest exceeds MAX_PAGES", async () => {
    await expect(cmcdFromRollup(rangeParams(), {
      async fetchJson(url) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("dataset") === "cmcd_summary") {
          return { files: [], next_cursor: null, complete: true };
        }
        const next = Number(params.get("cursor") ?? "0") + 1;
        return { files: [], next_cursor: String(next), complete: false };
      },
      async fetchFile() {
        throw new Error("should not fetch any file");
      },
    })).rejects.toThrow("File manifest exceeded the page limit");
  });
});

describe("cmcdFromRollup MissingCloudFileError recovery", () => {
  const winBuf = (reqs: number) =>
    makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs },
      simpleBucketRow(T0, reqs),
    ]);

  it("rethrows MissingCloudFileError for non-bundle window files without relisting", async () => {
    const winKey = "processed/request/cmcd_summary/window=gone.parquet";
    const listedUrls: string[] = [];
    const source: CmcdRollupSource = {
      async fetchJson(url) {
        listedUrls.push(url);
        return { files: [makeFile(winKey, T0, T0 + MIN_5, { kind: "window" })], next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        throw new MissingCloudFileError(key);
      },
    };

    await expect(cmcdFromRollup(rangeParams(), source)).rejects.toThrow(MissingCloudFileError);
    expect(listedUrls).toHaveLength(1);
  });

  it("relists view=summary for a successor snapshot when an hour bundle disappears", async () => {
    const oldBundle = "processed/summary_bundle/cmcd_summary/open_bundle=1.parquet";
    const newBundle = "processed/summary_bundle/cmcd_summary/open_bundle=2.parquet";
    const buf = winBuf(7);
    let summaryCalls = 0;
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const source: CmcdRollupSource = {
      async fetchJson() {
        summaryCalls += 1;
        const key = summaryCalls === 1 ? oldBundle : newBundle;
        return { files: [makeFile(key, T0, T0 + HOUR, { kind: "hour" })], next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        if (key === oldBundle) throw new MissingCloudFileError(key);
        return fileResponse(buf);
      },
    };

    const res = await cmcdFromRollup(rangeParams(T0, T0 + HOUR), source);
    expect(res?.summary.total_requests).toBe(7);
    expect(summaryCalls).toBe(2);
    expect(warn).not.toHaveBeenCalled();
  });

  it("falls back to unbundled windows when relisted summary still names the missing day bundle or its successor is also missing", async () => {
    const dayKey = "processed/summary_bundle/cmcd_summary/day_bundle=1.parquet";
    const succKey = "processed/summary_bundle/cmcd_summary/day_bundle=2.parquet";
    const winKey = "processed/request/cmcd_summary/window=recovered.parquet";
    const buf = winBuf(9);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});

    let staleCalls = 0;
    const staleRes = await cmcdFromRollup(rangeParams(T0, T0 + HOUR), {
      async fetchJson(url) {
        if (new URL(url, "http://x").searchParams.get("view") === "summary") {
          staleCalls += 1;
          return { files: [makeFile(dayKey, T0, T0 + HOUR, { kind: "day" })], next_cursor: null, complete: true };
        }
        return { files: [makeFile(winKey, T0, T0 + MIN_5, { kind: "window" })], next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        if (key === dayKey) throw new MissingCloudFileError(key);
        return fileResponse(buf);
      },
    });
    expect(staleCalls).toBe(2);
    expect(staleRes?.summary.total_requests).toBe(9);
    expect(warn).toHaveBeenCalledTimes(1);

    let succCalls = 0;
    const succRes = await cmcdFromRollup(rangeParams(T0, T0 + HOUR), {
      async fetchJson(url) {
        if (new URL(url, "http://x").searchParams.get("view") === "summary") {
          succCalls += 1;
          const key = succCalls === 1 ? dayKey : succKey;
          return { files: [makeFile(key, T0, T0 + HOUR, { kind: "day" })], next_cursor: null, complete: true };
        }
        return { files: [makeFile(winKey, T0, T0 + MIN_5, { kind: "window" })], next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        if (key === dayKey || key === succKey) throw new MissingCloudFileError(key);
        return fileResponse(buf);
      },
    });
    expect(succCalls).toBe(2);
    expect(succRes?.summary.total_requests).toBe(9);
    expect(warn).toHaveBeenCalledTimes(2);
  });

  it("returns null when fallback unbundled listing after a missing bundle is empty", async () => {
    const hourKey = "processed/summary_bundle/cmcd_summary/hour_bundle=empty.parquet";
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const res = await cmcdFromRollup(rangeParams(T0, T0 + HOUR), {
      async fetchJson(url) {
        if (new URL(url, "http://x").searchParams.get("view") === "summary") {
          return { files: [makeFile(hourKey, T0, T0 + HOUR, { kind: "hour" })], next_cursor: null, complete: true };
        }
        return { files: [], next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        throw new MissingCloudFileError(key);
      },
    });
    expect(res).toBeNull();
  });

  it("rethrows on abort during MissingCloudFileError handling", async () => {
    const controller = new AbortController();
    const hourKey = "processed/summary_bundle/cmcd_summary/hour_bundle=abort.parquet";
    const listedUrls: string[] = [];
    const source: CmcdRollupSource = {
      async fetchJson(url) {
        listedUrls.push(url);
        return { files: [makeFile(hourKey, T0, T0 + HOUR, { kind: "hour" })], next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        controller.abort(new DOMException("aborted", "AbortError"));
        throw new MissingCloudFileError(key);
      },
    };

    await expect(cmcdFromRollup(rangeParams(T0, T0 + HOUR), source, controller.signal)).rejects.toThrow(MissingCloudFileError);
    expect(listedUrls).toHaveLength(1);
  });
});

describe("cmcdFromRollup decoding cache and LRU eviction", () => {
  it("isolates cache entries by manifestCacheScope, fetchFile identity, etag/size, rows, and clearCmcdRollupCache", async () => {
    const key = "processed/request/cmcd_summary/window=cache.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0, 1),
    ]);
    const fetchedKeys: string[] = [];

    const scopeA = staticSource([makeFile(key, T0, T0 + MIN_5, { etag: '"e1"', rows: 1 })], { [key]: buf }, { scope: "tenant-a", fetchedKeys });
    await cmcdFromRollup(rangeParams(), scopeA);
    await cmcdFromRollup(rangeParams(), scopeA);
    expect(fetchedKeys).toHaveLength(1);

    const scopeB = staticSource([makeFile(key, T0, T0 + MIN_5, { etag: '"e1"', rows: 1 })], { [key]: buf }, { scope: "tenant-b", fetchedKeys });
    await cmcdFromRollup(rangeParams(), scopeB);
    expect(fetchedKeys).toHaveLength(2);

    const scopeAEtag2 = staticSource([makeFile(key, T0, T0 + MIN_5, { etag: '"e2"', rows: 1 })], { [key]: buf }, { scope: "tenant-a", fetchedKeys });
    await cmcdFromRollup(rangeParams(), scopeAEtag2);
    expect(fetchedKeys).toHaveLength(3);

    const scopeARows2 = staticSource([makeFile(key, T0, T0 + MIN_5, { etag: '"e2"', rows: 2 })], { [key]: buf }, { scope: "tenant-a", fetchedKeys });
    await cmcdFromRollup(rangeParams(), scopeARows2);
    expect(fetchedKeys).toHaveLength(4);

    const scopeASize2 = staticSource([makeFile(key, T0, T0 + MIN_5, { size: 2048, rows: 1 })], { [key]: buf }, { scope: "tenant-a", fetchedKeys });
    await cmcdFromRollup(rangeParams(), scopeASize2);
    await cmcdFromRollup(rangeParams(), staticSource([makeFile(key, T0, T0 + MIN_5, { size: 2049, rows: 1 })], { [key]: buf }, { scope: "tenant-a", fetchedKeys }));
    expect(fetchedKeys).toHaveLength(6);

    const unscoped1 = staticSource([makeFile(key)], { [key]: buf }, { fetchedKeys });
    const unscoped2 = staticSource([makeFile(key)], { [key]: buf }, { fetchedKeys });
    await cmcdFromRollup(rangeParams(), unscoped1);
    await cmcdFromRollup(rangeParams(), unscoped1);
    await cmcdFromRollup(rangeParams(), unscoped2);
    expect(fetchedKeys).toHaveLength(8);

    clearCmcdRollupCache();
    await cmcdFromRollup(rangeParams(), unscoped1);
    expect(fetchedKeys).toHaveLength(9);
  });

  it("evicts the least-recently-used file once decoded cache exceeds 256 entries", async () => {
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0, 1),
    ]);
    const keys = Array.from({ length: 257 }, (_, i) => `processed/request/cmcd_summary/lru=${i}.parquet`);
    const buffers = Object.fromEntries(keys.map((k) => [k, buf]));
    const fetchedKeys: string[] = [];
    const fetchOne = async (key: string) => {
      const source: CmcdRollupSource = {
        fetchJson: Object.assign(async () => ({ files: [makeFile(key)], next_cursor: null, complete: true }), {
          manifestCacheScope: () => "lru-scope",
        }),
        async fetchFile(k) {
          fetchedKeys.push(k);
          return fileResponse(buffers[k]);
        },
      };
      await cmcdFromRollup(rangeParams(), source);
    };

    for (let i = 0; i < 256; i++) {
      await fetchOne(keys[i]);
    }
    expect(fetchedKeys).toHaveLength(256);

    await fetchOne(keys[0]);
    expect(fetchedKeys).toHaveLength(256);

    await fetchOne(keys[256]);
    expect(fetchedKeys).toHaveLength(257);

    fetchedKeys.length = 0;
    await fetchOne(keys[0]);
    expect(fetchedKeys).toEqual([]);

    await fetchOne(keys[1]);
    expect(fetchedKeys).toEqual([keys[1]]);
  });
});

describe("cmcdFromRollup merge, clipping, and shaping", () => {
  it("clips buckets and sessions to [fromMs, toMs), ignores truncated totals rows, and merges spanning sessions", async () => {
    const k1 = "processed/request/cmcd_summary/clip-1.parquet";
    const k2 = "processed/request/cmcd_summary/clip-2.parquet";
    const buffers = {
      [k1]: makeSummaryBuffer([
        { kind: "totals", key: "content", reqs: 999, truncated: true },
        { kind: "dim_totals", key: "cmcd_sid", reqs: 2 },
        simpleBucketRow(T0 - MIN_5, 50),
        simpleBucketRow(T0, 2, { sid_hll: hllBytes(["s1", "span"]), has_bs: 2, has_bl: 2, has_br: 2, has_mtp: 2, has_su: 2, has_ot: 2, has_cid: 2 }),
        simpleBucketRow(T0 + 2 * MIN_5, 60),
        { kind: "session", key: "too-early", reqs: 1, first_ts: T0 - 5000, last_ts: T0 - 1 },
        { kind: "session", key: "edge-in", reqs: 1, first_ts: T0 - 5000, last_ts: T0 },
        { kind: "session", key: "too-late", reqs: 1, first_ts: T0 + 2 * MIN_5, last_ts: T0 + 2 * MIN_5 + 1000 },
        { kind: "session", key: "span", reqs: 1, first_ts: T0 + 1000, last_ts: T0 + 11_000 },
      ]),
      [k2]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        simpleBucketRow(T0 + MIN_5, 1, { sid_hll: hllBytes(["span"]) }),
        { kind: "session", key: "span", reqs: 2, first_ts: T0 + 10_000, last_ts: T0 + 121_000 },
      ]),
    };
    const res = await cmcdFromRollup(
      rangeParams(T0, T0 + 2 * MIN_5),
      staticSource([makeFile(k1, T0, T0 + MIN_5), makeFile(k2, T0 + MIN_5, T0 + 2 * MIN_5)], buffers),
    );
    expect(res?.summary.total_requests).toBe(3);
    expect(res?.summary.active_sessions).toBe(2);
    expect(res?.sessions_ts.map((r) => [r.bucket, r.new_sessions])).toEqual([
      [new Date(T0).toISOString(), 1],
      [new Date(T0 + MIN_5).toISOString(), 0],
    ]);
    expect(res?.session_duration_dist).toEqual([
      { bucket: "<30s", duration_bucket: "<30s", session_count: 1, sessions: 1, pct: 50 },
      { bucket: "2–5m", duration_bucket: "2–5m", session_count: 1, sessions: 1, pct: 50 },
    ]);
    expect(res?.overview.avg_session_duration).toBe(63);
    expect(res?.summary.avg_session_duration).toBe(62.5);
  });

  it("returns emptyCmcdAggregates(available) when all bucket rows fall outside the query window", async () => {
    const key = "processed/request/cmcd_summary/all-clipped.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0 - MIN_5, 10),
    ]);
    const res = await cmcdFromRollup(rangeParams(T0, T0 + MIN_5, { available: false }), staticSource([makeFile(key)], { [key]: buf }));
    expect(res).toEqual(emptyCmcdAggregates(false));
  });

  it("sets sessionsKnown false and sorts by requests when any file lacks cmcd_sid dim_totals", async () => {
    const k1 = "processed/request/cmcd_summary/dim-1.parquet";
    const k2 = "processed/request/cmcd_summary/dim-2.parquet";
    const buffers = {
      [k1]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 5 },
        simpleBucketRow(T0, 5, { sid_hll: hllBytes(["s1", "s2"]), has_bs: 5, has_cid: 5, has_bl: 5, has_br: 5 }),
        { kind: "content", key: "few-reqs-many-sids", reqs: 2, sid_hll: hllBytes(["a", "b", "c"]) },
        { kind: "content", key: "many-reqs-one-sid", reqs: 10, sid_hll: hllBytes(["x"]) },
        { kind: "country", key: "US", reqs: 5, sid_hll: hllBytes(["s1"]), rebuffer_events: 1, rebuffer_sid_hll: hllBytes(["s1"]) },
        { kind: "asn", key: "15169", label: "Google", reqs: 5, sid_hll: hllBytes(["s1"]), rebuffer_events: 1, rebuffer_sid_hll: hllBytes(["s1"]) },
        { kind: "sf", key: "d", reqs: 8, sid_hll: hllBytes(["x"]) },
        { kind: "sf", key: "h", reqs: 2, sid_hll: hllBytes(["a", "b", "c"]) },
        { kind: "session", key: "s1", reqs: 1, first_ts: T0, last_ts: T0 + 10_000 },
      ]),
      [k2]: makeSummaryBuffer([
        simpleBucketRow(T0, 1, { sid_hll: hllBytes(["s3"]) }),
      ]),
    };

    const res = await cmcdFromRollup(
      rangeParams(T0, T0 + MIN_5),
      staticSource([makeFile(k1), makeFile(k2)], buffers),
    );
    expect(res?.overview).toMatchObject({
      active_sessions: null,
      peak_viewers: null,
      avg_session_duration: null,
      rebuffer_rate: null,
    });
    expect(res?.summary).toMatchObject({
      active_sessions: null,
      peak_viewers: null,
      avg_session_duration: null,
    });
    expect(res?.sessions_ts).toEqual([]);
    expect(res?.session_duration_dist).toEqual([]);
    expect(res?.rebuffer_by_country).toEqual([]);
    expect(res?.rebuffer_by_asn).toEqual([]);
    expect(res?.top_content.map((c) => [c.content_id, c.sessions, c.rebuffer_rate])).toEqual([
      ["many-reqs-one-sid", null, null],
      ["few-reqs-many-sids", null, null],
    ]);
    expect(res?.streaming_format_dist.map((s) => [s.format, s.session_count])).toEqual([
      ["d", null],
      ["h", null],
    ]);
  });

  it("uses video-only metrics when has_ot > 0 and falls back to all-object metrics when has_ot === 0", async () => {
    const withOtKey = "processed/request/cmcd_summary/ot-on.parquet";
    const noOtKey = "processed/request/cmcd_summary/ot-off.parquet";
    const rowBase = {
      has_bl: 2, has_br: 2, has_mtp: 2, has_cid: 2, has_bs: 2,
      br_sum: 2000, br_n: 2, tb_sum: 4000, tb_n: 2, bl_sum: 1000, bl_n: 2, mtp_sum: 6000, mtp_n: 2,
      v_br_sum: 5000, v_br_n: 1, v_tb_sum: 10000, v_tb_n: 1, v_bl_sum: 4000, v_bl_n: 1,
      util_sum: 50, util_n: 1, util_all_sum: 25, util_all_n: 1,
      v_bl_hist: histBytes([4000]), bl_hist: histBytes([1000]),
      v_mtp_hist: histBytes([9000]), mtp_hist: histBytes([3000]),
    };
    const build = (hasOt: number) =>
      makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 2 },
        simpleBucketRow(T0, 2, { ...rowBase, has_ot: hasOt }),
        { kind: "content", key: "c1", reqs: 2, sid_hll: hllBytes(["s1"]), br_sum: 2000, br_n: 2, v_br_sum: 5000, v_br_n: 1, bl_sum: 1000, bl_n: 2, v_bl_sum: 4000, v_bl_n: 1 },
        { kind: "country", key: "US", reqs: 2, sid_hll: hllBytes(["s1"]), v_mtp_hist: histBytes([9000]), mtp_hist: histBytes([3000]) },
        { kind: "asn", key: "64500", label: "Example", reqs: 2, sid_hll: hllBytes(["s1"]), br_sum: 2000, br_n: 2, v_br_sum: 5000, v_br_n: 1, bl_sum: 1000, bl_n: 2, v_bl_sum: 4000, v_bl_n: 1, mtp_sum: 6000, mtp_n: 2 },
      ]);

    const withOt = await cmcdFromRollup(rangeParams(), staticSource([makeFile(withOtKey)], { [withOtKey]: build(1) }));
    expect(withOt?.overview).toMatchObject({ avg_bitrate: 5000, avg_buffer_length: 4000, median_throughput: 9000 });
    expect(withOt?.bitrate_ts[0]).toMatchObject({ avg_bitrate: 5000, avg_top_bitrate: 10000, utilization_ratio: 50 });
    expect(withOt?.buffer_health_ts[0]).toMatchObject({ p50_buffer: 4000, avg_buffer_ms: 500 });
    expect(withOt?.throughput_ts[0]).toMatchObject({ p50: 9000, avg_throughput_kbps: 3000 });
    expect(withOt?.top_content[0]).toMatchObject({ avg_bitrate: 5000, avg_buffer_length: 4000 });
    expect(withOt?.rebuffer_by_country[0]).toMatchObject({ median_throughput: 9000 });
    expect(withOt?.rebuffer_by_asn[0]).toMatchObject({ avg_bitrate: 5000, avg_buffer_length: 4000 });

    const noOt = await cmcdFromRollup(rangeParams(), staticSource([makeFile(noOtKey)], { [noOtKey]: build(0) }));
    expect(noOt?.overview).toMatchObject({ avg_bitrate: 1000, avg_buffer_length: 500, median_throughput: 3000 });
    expect(noOt?.bitrate_ts[0]).toMatchObject({ avg_bitrate: 1000, avg_top_bitrate: 2000, utilization_ratio: 25 });
    expect(noOt?.buffer_health_ts[0]).toMatchObject({ p50_buffer: 1000 });
    expect(noOt?.throughput_ts[0]).toMatchObject({ p50: 3000 });
    expect(noOt?.top_content[0]).toMatchObject({ avg_bitrate: 1000, avg_buffer_length: 500 });
    expect(noOt?.rebuffer_by_country[0]).toMatchObject({ median_throughput: 3000 });
    expect(noOt?.rebuffer_by_asn[0]).toMatchObject({ avg_bitrate: 1000, avg_buffer_length: 500 });
  });

  it("derives hasBsEffective from has_bs || has_bl and gates optional sections", async () => {
    const build = (hasBs: number, hasBl: number) =>
      makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 2 },
        simpleBucketRow(T0, 2, {
          sid_hll: hllBytes(["s1", "s2"]),
          rebuffer_events: 1,
          rebuffer_sid_hll: hllBytes(["s1"]),
          has_bs: hasBs,
          has_bl: hasBl,
          has_su: 0,
          has_cid: 0,
        }),
        { kind: "content", key: "c1", reqs: 2, sid_hll: hllBytes(["s1", "s2"]), rebuffer_sid_hll: hllBytes(["s1"]) },
        { kind: "country", key: "US", reqs: 2, sid_hll: hllBytes(["s1", "s2"]), rebuffer_events: 1, rebuffer_sid_hll: hllBytes(["s1"]) },
        { kind: "asn", key: "13335", label: "Cloudflare", reqs: 2, sid_hll: hllBytes(["s1", "s2"]), rebuffer_events: 1, rebuffer_sid_hll: hllBytes(["s1"]) },
      ]);

    const key = "processed/request/cmcd_summary/bs.parquet";
    const blOnly = await cmcdFromRollup(rangeParams(), staticSource([makeFile(key)], { [key]: build(0, 2) }));
    expect(blOnly?.overview.rebuffer_rate).toBe(50);
    expect(blOnly?.sessions_ts[0].rebuffer_session_pct).toBe(50);
    expect(blOnly?.buffer_health_ts[0].starvation_rate).toBe(50);
    expect(blOnly?.rebuffer_by_country).toHaveLength(1);
    expect(blOnly?.rebuffer_by_asn).toHaveLength(1);
    expect(blOnly?.startup_ts).toEqual([]);
    expect(blOnly?.top_content).toEqual([]);

    const bsOnly = await cmcdFromRollup(rangeParams(), staticSource([makeFile(key)], { [key]: build(2, 0) }));
    expect(bsOnly?.overview.rebuffer_rate).toBe(50);
    expect(bsOnly?.buffer_health_ts).toEqual([]);
    expect(bsOnly?.rebuffer_by_country).toHaveLength(1);

    const neither = await cmcdFromRollup(rangeParams(), staticSource([makeFile(key)], { [key]: build(0, 0) }));
    expect(neither?.overview.rebuffer_rate).toBeNull();
    expect(neither?.sessions_ts[0].rebuffer_session_pct).toBeNull();
    expect(neither?.buffer_health_ts).toEqual([]);
    expect(neither?.rebuffer_by_country).toEqual([]);
    expect(neither?.rebuffer_by_asn).toEqual([]);
  });

  it("rebuckets 300s rows into wider buckets and clamps bucket_seconds to 14400s", async () => {
    const key = "processed/request/cmcd_summary/rebucket.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 3 },
      simpleBucketRow(T0, 1, { sid_hll: hllBytes(["s1"]), rebuffer_events: 0, has_bl: 1, has_br: 1, has_mtp: 1, bl_sum: 1000, bl_n: 1, br_sum: 2000, br_n: 1, mtp_sum: 4000, mtp_n: 1 }),
      simpleBucketRow(T0 + MIN_5, 2, { sid_hll: hllBytes(["s1", "s2"]), rebuffer_events: 1, has_bl: 2, has_br: 2, has_mtp: 2, bl_sum: 5000, bl_n: 2, br_sum: 4000, br_n: 2, mtp_sum: 8000, mtp_n: 2 }),
      { kind: "session", key: "s1", reqs: 2, first_ts: T0 + 1000, last_ts: T0 + MIN_5 + 1000 },
      { kind: "session", key: "s2", reqs: 1, first_ts: T0 + MIN_5 + 2000, last_ts: T0 + MIN_5 + 3000 },
    ]);

    const res600 = await cmcdFromRollup(
      rangeParams(T0, T0 + 2 * MIN_5, { bucket_seconds: 600 }),
      staticSource([makeFile(key)], { [key]: buf }),
    );
    expect(res600?.sessions_ts).toHaveLength(1);
    expect(res600?.sessions_ts[0]).toMatchObject({
      bucket: new Date(T0).toISOString(),
      concurrent_sessions: 2,
      new_sessions: 2,
      rebuffer_events: 1,
      rebuffer_rate: 33.33,
    });
    expect(res600?.bitrate_ts[0]).toMatchObject({ avg_bitrate: 2000 });
    expect(res600?.buffer_health_ts[0]).toMatchObject({ avg_buffer_ms: 2000 });

    const resClamped = await cmcdFromRollup(
      rangeParams(T0, T0 + 28_800_000, { bucket_seconds: 99_999 }),
      staticSource([makeFile(key)], { [key]: buf }),
    );
    expect(resClamped?.sessions_ts).toHaveLength(2);
    const stepMs = Date.parse(String(resClamped!.sessions_ts[1].bucket)) - Date.parse(String(resClamped!.sessions_ts[0].bucket));
    expect(stepMs).toBe(14_400_000);
  });

  it("shapes and sorts top_content, rebuffer_by_country, rebuffer_by_asn, object_type_dist, and streaming_format_dist", async () => {
    setAsnNamesForTest([[64512, "Catalog Org"]]);
    const k1 = "processed/request/cmcd_summary/shape-1.parquet";
    const k2 = "processed/request/cmcd_summary/shape-2.parquet";
    const buffers = {
      [k1]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 10 },
        simpleBucketRow(T0, 10, { sid_hll: hllBytes(["s1", "s2"]), has_bs: 10, has_cid: 10 }),
        { kind: "content", key: "c-low", reqs: 1, sid_hll: hllBytes(["s1"]) },
        { kind: "content", key: "c-top", reqs: 5, sid_hll: hllBytes(["s1", "s2"]), rebuffer_sid_hll: hllBytes(["s1"]) },
        { kind: "content", key: "c-mid", reqs: 4, sid_hll: hllBytes(["s1", "s2"]) },
        { kind: "country", key: "ZERO", reqs: 1 },
        { kind: "country", key: "US", reqs: 6, sid_hll: hllBytes(["s1", "s2"]), rebuffer_events: 1, rebuffer_sid_hll: hllBytes(["s1"]), mtp_hist: histBytes([5000]) },
        { kind: "country", key: "CA", reqs: 4, sid_hll: hllBytes(["s1"]), mtp_hist: histBytes([7000]) },
        { kind: "asn", key: "64512", label: "AS64512", reqs: 4, sid_hll: hllBytes(["s1"]) },
        { kind: "asn", key: "15169", label: "Zeta Net", reqs: 6, sid_hll: hllBytes(["s1", "s2"]), rebuffer_events: 1, rebuffer_sid_hll: hllBytes(["s1"]), mtp_sum: 9000, mtp_n: 3 },
        { kind: "asn", key: "99999", reqs: 1 },
        { kind: "ot", key: "a", reqs: 3 },
        { kind: "ot", key: "v", reqs: 7 },
        { kind: "sf", key: "d", reqs: 3, sid_hll: hllBytes(["s1"]) },
        { kind: "sf", key: "h", reqs: 7, sid_hll: hllBytes(["s1", "s2"]) },
      ]),
      [k2]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        { kind: "asn", key: "15169", label: "Alpha Net", reqs: 1, sid_hll: hllBytes(["s1"]) },
      ]),
    };

    const res = await cmcdFromRollup(
      rangeParams(T0, T0 + MIN_5, { top_n: 2 }),
      staticSource([makeFile(k1), makeFile(k2)], buffers),
    );
    expect(res?.top_content.map((c) => c.content_id)).toEqual(["c-mid", "c-top"]);
    expect(res?.rebuffer_by_country.map((c) => [c.country, c.sessions, c.median_throughput])).toEqual([
      ["US", 2, 5000],
      ["CA", 1, 7000],
    ]);
    expect(res?.rebuffer_by_asn).toEqual([
      expect.objectContaining({ asn: 15169, as_name: "Alpha Net", label: "Alpha Net (15169)", sessions: 2, rebuffer_rate: 50, avg_throughput_kbps: 3000 }),
      expect.objectContaining({ asn: 64512, as_name: "Catalog Org (64512)", label: "Catalog Org (64512)", sessions: 1 }),
    ]);
    expect(res?.object_type_dist).toEqual([
      { object_type: "v", request_count: 7, requests: 7, pct: 70 },
      { object_type: "a", request_count: 3, requests: 3, pct: 30 },
    ]);
    expect(res?.streaming_format_dist).toEqual([
      { format: "h", streaming_format: "h", session_count: 2, requests: 7, pct: 70 },
      { format: "d", streaming_format: "d", session_count: 1, requests: 3, pct: 30 },
    ]);
  });

  it("computes partial_sections from explicit dim_totals markers, falls back heuristically when missing, and clears when sections are specified", async () => {
    const k1 = "processed/request/cmcd_summary/part-1.parquet";
    const k2 = "processed/request/cmcd_summary/part-2.parquet";

    const explicitZero = await cmcdFromRollup(
      rangeParams(),
      staticSource([makeFile(k1)], {
        [k1]: makeSummaryBuffer([
          { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
          { kind: "dim_totals", key: "bitrate_ladder", reqs: 0 },
          { kind: "dim_totals", key: "stream_type_dist", reqs: 0 },
          simpleBucketRow(T0, 1, { has_br: 1 }),
          { kind: "sf", key: "h", reqs: 1, sid_hll: hllBytes(["s1"]) },
        ]),
      }),
    );
    expect(explicitZero).toMatchObject({ partial_sections: [] });
    expect(isCmcdPartial(explicitZero)).toBe(false);

    const explicitPositive = await cmcdFromRollup(
      rangeParams(),
      staticSource([makeFile(k1)], {
        [k1]: makeSummaryBuffer([
          { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
          { kind: "dim_totals", key: "bitrate_ladder", reqs: 1 },
          { kind: "dim_totals", key: "stream_type_dist", reqs: 2 },
          simpleBucketRow(T0, 1),
        ]),
      }),
    );
    expect(explicitPositive).toMatchObject({ partial_sections: ["bitrate_ladder", "stream_type_dist"] });
    expect(isCmcdPartial(explicitPositive)).toBe(true);
    expect(getCmcdResidualSections(explicitPositive)).toEqual(["bitrate_ladder", "stream_type_dist"]);
    expect(getCmcdResidualSections({ partial_sections: ["bitrate_ladder", "not_a_section", 42] })).toEqual(["bitrate_ladder"]);

    const mixedFallback = await cmcdFromRollup(
      rangeParams(),
      staticSource([makeFile(k1), makeFile(k2)], {
        [k1]: makeSummaryBuffer([
          { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
          { kind: "dim_totals", key: "bitrate_ladder", reqs: 0 },
          { kind: "dim_totals", key: "stream_type_dist", reqs: 0 },
          simpleBucketRow(T0, 1, { has_br: 1 }),
        ]),
        [k2]: makeSummaryBuffer([
          { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
          { kind: "sf", key: "h", reqs: 1, sid_hll: hllBytes(["s1"]) },
        ]),
      }),
    );
    expect(mixedFallback).toMatchObject({ partial_sections: ["bitrate_ladder", "stream_type_dist"] });

    const scopedSections = await cmcdFromRollup(
      rangeParams(T0, T0 + MIN_5, { sections: ["overview"] }),
      staticSource([makeFile(k1)], {
        [k1]: makeSummaryBuffer([
          { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
          { kind: "dim_totals", key: "bitrate_ladder", reqs: 1 },
          { kind: "dim_totals", key: "stream_type_dist", reqs: 1 },
          simpleBucketRow(T0, 1, { has_br: 1 }),
          { kind: "sf", key: "h", reqs: 1, sid_hll: hllBytes(["s1"]) },
        ]),
      }),
    );
    expect(scopedSections).toMatchObject({ partial_sections: [] });
  });
});

describe("cmcdFromRollup single-pass Parquet decode and fetch identity", () => {
  it("parses each CMCD file once while preserving binary columns and forwarding canonical identity and expectedEtag", async () => {
    const key = "processed/request/cmcd_summary/window=single-pass.parquet";
    const sidHll = hllBytes(["s1", "s2"]);
    const rebSidHll = hllBytes(["s1"]);
    const vBlHist = histBytes([3000])!;
    const vMtpHist = histBytes([8000])!;
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 2 },
      simpleBucketRow(T0, 2, {
        sid_hll: sidHll,
        rebuffer_events: 1,
        rebuffer_sid_hll: rebSidHll,
        has_bs: 2,
        has_ot: 2,
        has_bl: 2,
        has_mtp: 2,
        v_bl_hist: vBlHist,
        v_mtp_hist: vMtpHist,
      }),
      { kind: "content", key: "café", reqs: 2, sid_hll: sidHll },
    ]);
    const file = makeFile(key, T0, T0 + MIN_5, { etag: '"cmcd-v1"', size: buf.byteLength, rows: 3 });
    const cacheScope = "fixture-session:svc-cmcd";
    const fetchFile = vi.fn(async (
      _key: string,
      _signal?: AbortSignal,
      _mode?: { identity?: string; expectedEtag?: string },
    ) => fileResponse(buf));
    const readSpy = vi.spyOn(parquetMod, "readColumns");

    const res = await cmcdFromRollup(rangeParams(), {
      cacheScope,
      async fetchJson() {
        return { files: [file], next_cursor: null, complete: true };
      },
      fetchFile,
    });

    expect(readSpy).toHaveBeenCalledTimes(1);
    const [, wanted, utf8, options] = readSpy.mock.calls[0];
    expect(utf8).toBe(true);
    expect(wanted).toContain("kind");
    expect(wanted).toContain("sid_hll");
    expect(wanted).not.toContain("min_ts");
    expect(wanted).not.toContain("max_ts");
    expect([...(options?.binaryColumns ?? [])].sort()).toEqual([
      "bl_hist", "mtp_hist", "rebuffer_sid_hll", "sid_hll", "v_bl_hist", "v_mtp_hist",
    ]);
    expect(fetchFile).toHaveBeenCalledWith(key, undefined, {
      identity: wholeFileIdentity(cacheScope, file),
      expectedEtag: '"cmcd-v1"',
    });
    expect(res?.overview).toMatchObject({
      active_sessions: 2,
      rebuffer_rate: 50,
      median_throughput: 8000,
    });
    expect(res?.buffer_health_ts[0]).toMatchObject({ p50_buffer: 3000 });
  });

  it("forwards wholeFileIdentity with undefined cacheScope when cacheScope is omitted", async () => {
    const key = "processed/request/cmcd_summary/window=no-scope.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0, 1),
    ]);
    const file = makeFile(key, T0, T0 + MIN_5, { etag: '"cmcd-v2"', size: buf.byteLength, rows: 2 });
    const fetchFile = vi.fn(async () => fileResponse(buf));

    await cmcdFromRollup(rangeParams(), {
      async fetchJson() {
        return { files: [file], next_cursor: null, complete: true };
      },
      fetchFile,
    });

    expect(fetchFile).toHaveBeenCalledWith(key, undefined, {
      identity: wholeFileIdentity(undefined, file),
      expectedEtag: '"cmcd-v2"',
    });
  });

  it("decodes unannotated plain BYTE_ARRAY text columns as UTF-8 while keeping binaryColumns raw", async () => {
    const invalidUtf8 = new Uint8Array([0xff, 0xfe, 0x00, 0x80]);
    const plainBytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      columnData: [
        { name: "plain_text", type: "BYTE_ARRAY", data: [new TextEncoder().encode("café"), null] },
        { name: "raw_blob", type: "BYTE_ARRAY", data: [invalidUtf8, null] },
      ],
    });

    const decoded = await parquetMod.readColumns(plainBytes, ["plain_text", "raw_blob"], true, {
      binaryColumns: new Set(["raw_blob"]),
    });

    expect(decoded.rows).toBe(2);
    expect(decoded.columns.get("plain_text")).toEqual(["café", null]);
    const rawCol = decoded.columns.get("raw_blob");
    expect(rawCol?.[0]).toBeInstanceOf(Uint8Array);
    expect(Array.from(rawCol?.[0] as Uint8Array)).toEqual([0xff, 0xfe, 0x00, 0x80]);
    expect(rawCol?.[1]).toBeNull();
  });
});

describe("cmcdFromRollup status pivot", () => {
  const status200Filter = { status: { mode: "include" as const, values: ["200"] } };
  const sKey = (status: string, orig: string) => JSON.stringify([status, orig]);

  function status200Rows(): Array<Record<string, unknown>> {
    return [
      simpleBucketRow(T0, 3, {
        sid_hll: hllBytes(["s\"1", "s2"]),
        rebuffer_events: 1,
        rebuffer_sid_hll: hllBytes(["s\"1"]),
        has_bs: 3,
        has_su: 1,
        has_ot: 3,
        has_bl: 3,
        has_br: 3,
        has_mtp: 3,
        has_cid: 3,
        br_sum: 9000,
        br_n: 3,
        tb_sum: 15000,
        tb_n: 3,
        bl_sum: 6000,
        bl_n: 3,
        mtp_sum: 24000,
        mtp_n: 3,
        v_br_sum: 8000,
        v_br_n: 2,
        v_tb_sum: 10000,
        v_tb_n: 2,
        v_bl_sum: 5000,
        v_bl_n: 2,
        util_sum: 1.6,
        util_n: 2,
        util_all_sum: 1.8,
        util_all_n: 3,
        startup_requests: 1,
        su_bl_sum: 1200,
        su_bl_n: 1,
        su_ttfb_sum: 50,
        su_ttfb_n: 1,
        v_bl_hist: histBytes([2000, 3000]),
        bl_hist: histBytes([1000, 2000, 3000]),
        v_mtp_hist: histBytes([7000, 9000]),
        mtp_hist: histBytes([7000, 8000, 9000]),
        min_ts: T0 + 1000,
        max_ts: T0 + 31_000,
      }),
      { kind: "session", key: "s\"1", reqs: 2, first_ts: T0 + 1000, last_ts: T0 + 31_000 },
      { kind: "session", key: "s2", reqs: 1, first_ts: T0 + 2000, last_ts: T0 + 62_000 },
      {
        kind: "content",
        key: "cid\"a",
        reqs: 3,
        sid_hll: hllBytes(["s\"1", "s2"]),
        rebuffer_sid_hll: hllBytes(["s\"1"]),
        has_bs: 3,
        v_br_sum: 8000,
        v_br_n: 2,
        br_sum: 9000,
        br_n: 3,
        v_bl_sum: 5000,
        v_bl_n: 2,
        bl_sum: 6000,
        bl_n: 3,
      },
      {
        kind: "country",
        key: "US",
        reqs: 3,
        sid_hll: hllBytes(["s\"1", "s2"]),
        rebuffer_events: 1,
        rebuffer_sid_hll: hllBytes(["s\"1"]),
        has_bs: 3,
        v_mtp_hist: histBytes([7000, 9000]),
        mtp_hist: histBytes([7000, 8000, 9000]),
      },
      {
        kind: "asn",
        key: "13335",
        label: "Cloudflare",
        reqs: 3,
        sid_hll: hllBytes(["s\"1", "s2"]),
        rebuffer_events: 1,
        rebuffer_sid_hll: hllBytes(["s\"1"]),
        has_bs: 3,
        v_br_sum: 8000,
        v_br_n: 2,
        br_sum: 9000,
        br_n: 3,
        v_bl_sum: 5000,
        v_bl_n: 2,
        bl_sum: 6000,
        bl_n: 3,
        mtp_sum: 24000,
        mtp_n: 3,
      },
      { kind: "ot", key: "v", reqs: 2 },
      { kind: "ot", key: "a", reqs: 1 },
      { kind: "sf", key: "h", reqs: 3, sid_hll: hllBytes(["s\"1", "s2"]) },
    ];
  }

  function toStatusRows(status: string, baseRows: Array<Record<string, unknown>>) {
    return baseRows.map((row) => ({
      ...row,
      kind: `s_${String(row.kind)}`,
      key: sKey(status, row.kind === "bucket" ? "" : String(row.key)),
    }));
  }

  it("matches unfiltered aggregation restricted to +status:200 and reuses the decoded file cache", async () => {
    const unfilteredKey = "processed/request/cmcd_summary/unfiltered-200.parquet";
    const pivotedKey = "processed/request/cmcd_summary/pivoted.parquet";
    const base200 = status200Rows();
    const unfilteredBuf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 3 },
      { kind: "dim_totals", key: "bitrate_ladder", reqs: 0 },
      { kind: "dim_totals", key: "stream_type_dist", reqs: 0 },
      ...base200,
    ]);
    const pivotedBuf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 99 },
      { kind: "dim_totals", key: "status_pivot", reqs: 2 },
      { kind: "totals", key: "status_pivot", reqs: 2, truncated: false },
      { kind: "totals", key: "s_session", reqs: 10, truncated: true },
      // Decoy unfiltered and status 404 rows that must be ignored for +status:200.
      simpleBucketRow(T0, 99, { sid_hll: hllBytes(["decoy"]), has_ot: 99, has_br: 99 }),
      { kind: "ot", key: "v", reqs: 99 },
      { kind: "s_bucket", bucket: T0, key: sKey("404", ""), reqs: 10, sid_hll: hllBytes(["s404"]) },
      { kind: "s_ot", key: sKey("404", "v"), reqs: 10 },
      { kind: "s_dim_totals", key: sKey("200", "bitrate_ladder"), reqs: 0 },
      { kind: "s_dim_totals", key: sKey("200", "stream_type_dist"), reqs: 0 },
      ...toStatusRows("200", base200),
    ]);

    const expected = await cmcdFromRollup(
      rangeParams(),
      staticSource([makeFile(unfilteredKey)], { [unfilteredKey]: unfilteredBuf }),
    );
    const fetchedKeys: string[] = [];
    const source = staticSource([makeFile(pivotedKey)], { [pivotedKey]: pivotedBuf }, { fetchedKeys });
    await cmcdFromRollup(rangeParams(), source);
    const actual = await cmcdFromRollup(rangeParams(T0, T0 + MIN_5, { filters: status200Filter }), source);

    expect(fetchedKeys).toEqual([pivotedKey]);
    expect(actual).toEqual(expected);
    expect(isCmcdPartial(actual)).toBe(false);
  });

  it("handles mixed-file s_dim_totals presence and falls back heuristically when s_dim_totals is omitted", async () => {
    const k1 = "processed/request/cmcd_summary/sdim-1.parquet";
    const k2 = "processed/request/cmcd_summary/sdim-2.parquet";
    const buffers = {
      [k1]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        { kind: "dim_totals", key: "status_pivot", reqs: 1 },
        { kind: "totals", key: "status_pivot", reqs: 1, truncated: false },
        { kind: "s_bucket", bucket: T0, key: sKey("200", ""), reqs: 1, sid_hll: hllBytes(["s1"]), has_br: 1 },
        { kind: "s_sf", key: sKey("200", "h"), reqs: 1, sid_hll: hllBytes(["s1"]) },
        { kind: "s_dim_totals", key: sKey("200", "bitrate_ladder"), reqs: 0 },
        { kind: "s_dim_totals", key: sKey("200", "stream_type_dist"), reqs: 0 },
      ]),
      // File 2 captured status pivot with only status 404 rows, contributing 0 to status 200.
      [k2]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        { kind: "dim_totals", key: "status_pivot", reqs: 1 },
        { kind: "totals", key: "status_pivot", reqs: 1, truncated: false },
        { kind: "s_bucket", bucket: T0, key: sKey("404", ""), reqs: 1, sid_hll: hllBytes(["s2"]), has_br: 1 },
        { kind: "s_dim_totals", key: sKey("404", "bitrate_ladder"), reqs: 1 },
        { kind: "s_dim_totals", key: sKey("404", "stream_type_dist"), reqs: 1 },
      ]),
    };

    const suppressed = await cmcdFromRollup(
      rangeParams(T0, T0 + MIN_5, { filters: status200Filter }),
      staticSource([makeFile(k1), makeFile(k2)], buffers),
    );
    expect(suppressed).toMatchObject({ partial_sections: [] });

    const heuristicKey = "processed/request/cmcd_summary/sdim-missing.parquet";
    const heuristicBuf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      { kind: "dim_totals", key: "status_pivot", reqs: 1 },
      { kind: "totals", key: "status_pivot", reqs: 1, truncated: false },
      { kind: "s_bucket", bucket: T0, key: sKey("200", ""), reqs: 1, sid_hll: hllBytes(["s1"]), has_br: 1 },
      { kind: "s_sf", key: sKey("200", "h"), reqs: 1, sid_hll: hllBytes(["s1"]) },
    ]);
    const heuristic = await cmcdFromRollup(
      rangeParams(T0, T0 + MIN_5, { filters: status200Filter }),
      staticSource([makeFile(heuristicKey)], { [heuristicKey]: heuristicBuf }),
    );
    expect(heuristic).toMatchObject({ partial_sections: ["bitrate_ladder", "stream_type_dist"] });
  });

  it("returns emptyCmcdAggregates when all files carry an untruncated status_pivot with no matching rows", async () => {
    const key = "processed/request/cmcd_summary/status-empty.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      { kind: "dim_totals", key: "status_pivot", reqs: 1 },
      { kind: "totals", key: "status_pivot", reqs: 1, truncated: false },
      { kind: "s_bucket", bucket: T0, key: sKey("404", ""), reqs: 1, sid_hll: hllBytes(["s1"]) },
    ]);
    const res = await cmcdFromRollup(
      rangeParams(T0, T0 + MIN_5, { filters: status200Filter, available: false }),
      staticSource([makeFile(key)], { [key]: buf }),
    );
    expect(res).toEqual(emptyCmcdAggregates(false));
  });

  it("falls back to null when any file lacks status_pivot or reports status_pivot truncated", async () => {
    const goodKey = "processed/request/cmcd_summary/status-good.parquet";
    const oldKey = "processed/request/cmcd_summary/status-old.parquet";
    const truncKey = "processed/request/cmcd_summary/status-trunc.parquet";
    const buffers = {
      [goodKey]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        { kind: "dim_totals", key: "status_pivot", reqs: 1 },
        { kind: "totals", key: "status_pivot", reqs: 1, truncated: false },
        { kind: "s_bucket", bucket: T0, key: sKey("200", ""), reqs: 1, sid_hll: hllBytes(["s1"]) },
      ]),
      [oldKey]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        simpleBucketRow(T0, 1),
      ]),
      [truncKey]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        { kind: "dim_totals", key: "status_pivot", reqs: 17 },
        { kind: "totals", key: "status_pivot", reqs: 17, truncated: true },
      ]),
    };

    expect(
      await cmcdFromRollup(
        rangeParams(T0, T0 + MIN_5, { filters: status200Filter }),
        staticSource([makeFile(goodKey), makeFile(oldKey)], buffers),
      ),
    ).toBeNull();
    expect(
      await cmcdFromRollup(
        rangeParams(T0, T0 + MIN_5, { filters: status200Filter }),
        staticSource([makeFile(goodKey), makeFile(truncKey)], buffers),
      ),
    ).toBeNull();
    expect(
      await cmcdFromRollup(
        rangeParams(T0, T0 + MIN_5, { filters: status200Filter }),
        staticSource([makeFile(truncKey)], buffers),
      ),
    ).toBeNull();
  });

  it("stops launching remaining file reads once status_pivot is missing and emits onRollupTelemetry", async () => {
    const files: ManifestFile[] = [];
    const buffers: Record<string, ArrayBuffer> = {};
    for (let i = 0; i < 20; i++) {
      const key = `processed/request/cmcd_summary/early-bail-${i}.parquet`;
      files.push(makeFile(key, T0 + i * MIN_5, T0 + (i + 1) * MIN_5));
      buffers[key] = i === 0
        ? makeSummaryBuffer([{ kind: "dim_totals", key: "cmcd_sid", reqs: 1 }, simpleBucketRow(T0, 1)])
        : makeSummaryBuffer([
            { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
            { kind: "dim_totals", key: "status_pivot", reqs: 1 },
            { kind: "totals", key: "status_pivot", reqs: 1, truncated: false },
            { kind: "s_bucket", bucket: T0 + i * MIN_5, key: sKey("200", ""), reqs: 1, sid_hll: hllBytes(["s1"]) },
          ]);
    }
    const fetchedKeys: string[] = [];
    const telemetry: RollupTelemetry[] = [];
    const res = await cmcdFromRollup(
      rangeParams(T0, T0 + 20 * MIN_5, { filters: status200Filter }),
      {
        ...staticSource(files, buffers, { fetchedKeys }),
        onRollupTelemetry: (sample) => telemetry.push(sample),
      },
    );
    expect(res).toBeNull();
    expect(fetchedKeys.length).toBeLessThan(20);
    expect(telemetry.some((t) => t.rejectedCount >= 1 && t.rejectedReason === "missing_parts")).toBe(true);
  });

  it("emits onRollupTelemetry on successful cmcdFromRollup reads and decodes escaped status keys", async () => {
    const key = "processed/request/cmcd_summary/telemetry-ok.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 2 },
      { kind: "dim_totals", key: "status_pivot", reqs: 1 },
      { kind: "totals", key: "status_pivot", reqs: 1, truncated: false },
      { kind: "s_bucket", bucket: T0, key: sKey("200", ""), reqs: 2, has_cid: 2, sid_hll: hllBytes(["s1"]) },
      { kind: "s_content", key: sKey("200", 'cid"with\\esc'), reqs: 2, sid_hll: hllBytes(["s1"]) },
    ]);
    const telemetry: RollupTelemetry[] = [];
    const res = await cmcdFromRollup(
      rangeParams(T0, T0 + MIN_5, { filters: status200Filter }),
      {
        ...staticSource([makeFile(key)], { [key]: buf }),
        onRollupTelemetry: (sample) => telemetry.push(sample),
      },
    );
    expect(res?.top_content[0]?.content_id).toBe('cid"with\\esc');
    expect(telemetry).toHaveLength(1);
    expect(telemetry[0].rejectedCount).toBe(0);
    expect(telemetry[0].rejectedReason).toBeNull();
    expect(telemetry[0].planMs).toBeGreaterThanOrEqual(0);
    expect(telemetry[0].decodeMs).toBeGreaterThanOrEqual(0);
    expect(telemetry[0].mergeMs).toBeGreaterThanOrEqual(0);
  });

  it("reports wall-clock union for concurrent fetchWaitMs and cacheLookupMs instead of summing overlaps", async () => {
    const perGroup = 4;
    const total = perGroup * 2;
    const files: ManifestFile[] = [];
    const buffers: Record<string, ArrayBuffer> = {};
    const cachedKeys = new Set<string>();
    for (let i = 0; i < total; i++) {
      const start = T0 + i * MIN_5;
      const key = `processed/request/cmcd_summary/r19-par-${i}.parquet`;
      files.push(makeFile(key, start, start + MIN_5, { etag: `"r19-par-${i}"` }));
      buffers[key] = makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        simpleBucketRow(start, 1),
      ]);
      if (i >= perGroup) cachedKeys.add(key);
    }

    let arrivedFetch = 0;
    let releaseFetch!: () => void;
    const fetchBarrier = new Promise<void>((resolve) => {
      releaseFetch = resolve;
    });
    let arrivedCache = 0;
    let releaseCache!: () => void;
    const cacheBarrier = new Promise<void>((resolve) => {
      releaseCache = resolve;
    });
    const fetchDurations: number[] = [];
    const cacheDurations: number[] = [];
    const telemetry: RollupTelemetry[] = [];

    const source: CmcdRollupSource = {
      cacheScope: "r19-cmcd-parallel-telemetry",
      onRollupTelemetry: (sample) => telemetry.push(sample),
      fetchJson: async () => ({ files, next_cursor: null, complete: true }),
      async fetchFile(key: string) {
        const isCached = cachedKeys.has(key);
        const t0 = performance.now();
        if (isCached) {
          arrivedCache += 1;
          if (arrivedCache === perGroup) setTimeout(releaseCache, 40);
          await cacheBarrier;
          cacheDurations.push(performance.now() - t0);
        } else {
          arrivedFetch += 1;
          if (arrivedFetch === perGroup) setTimeout(releaseFetch, 60);
          await fetchBarrier;
          fetchDurations.push(performance.now() - t0);
        }
        return { bytes: buffers[key].slice(0), cached: isCached };
      },
    };

    const wallStart = performance.now();
    const res = await cmcdFromRollup(rangeParams(T0, T0 + total * MIN_5), source);
    const wallMs = performance.now() - wallStart;

    expect(res?.summary.total_requests).toBe(total);
    expect(telemetry).toHaveLength(1);
    expect(fetchDurations).toHaveLength(perGroup);
    expect(cacheDurations).toHaveLength(perGroup);
    const summedFetch = fetchDurations.reduce((sum, d) => sum + d, 0);
    const summedCache = cacheDurations.reduce((sum, d) => sum + d, 0);
    expect(telemetry[0].fetchWaitMs).toBeGreaterThanOrEqual(50);
    expect(telemetry[0].fetchWaitMs).toBeLessThanOrEqual(wallMs + 10);
    expect(telemetry[0].fetchWaitMs).toBeLessThan(summedFetch * 0.6);
    expect(telemetry[0].cacheLookupMs).toBeGreaterThanOrEqual(30);
    expect(telemetry[0].cacheLookupMs).toBeLessThanOrEqual(wallMs + 10);
    expect(telemetry[0].cacheLookupMs).toBeLessThan(summedCache * 0.6);
  });

  it("warns once with redacted bundle kind distinguishing missing and truncated status_pivot", async () => {
    const missingKeyA = "processed/request/cmcd_summary/r19-missing-a.parquet";
    const missingKeyB = "processed/request/cmcd_summary/r19-missing-b.parquet";
    const truncKey = "processed/request/cmcd_summary/r19-trunc.parquet";
    const buffers: Record<string, ArrayBuffer> = {
      [missingKeyA]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        simpleBucketRow(T0, 1),
      ]),
      [missingKeyB]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        simpleBucketRow(T0 + MIN_5, 1),
      ]),
      [truncKey]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        { kind: "dim_totals", key: "status_pivot", reqs: 17 },
        { kind: "totals", key: "status_pivot", reqs: 17, truncated: true },
      ]),
    };
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      expect(
        await cmcdFromRollup(
          rangeParams(T0, T0 + 2 * MIN_5, { filters: status200Filter }),
          staticSource([makeFile(missingKeyA), makeFile(missingKeyB, T0 + MIN_5, T0 + 2 * MIN_5)], buffers),
        ),
      ).toBeNull();
      expect(warn).toHaveBeenCalledTimes(1);
      const missingMsg = String(warn.mock.calls[0]?.[0] ?? "");
      expect(missingMsg).toContain("reason=missing");
      expect(missingMsg).toContain("kind=summary");
      expect(missingMsg).not.toContain(missingKeyA);
      expect(missingMsg).not.toContain(missingKeyB);
      expect(missingMsg).not.toContain("200");

      warn.mockClear();
      expect(
        await cmcdFromRollup(
          rangeParams(T0, T0 + MIN_5, { filters: status200Filter }),
          staticSource([makeFile(truncKey)], buffers),
        ),
      ).toBeNull();
      expect(warn).toHaveBeenCalledTimes(1);
      const truncMsg = String(warn.mock.calls[0]?.[0] ?? "");
      expect(truncMsg).toContain("reason=truncated");
      expect(truncMsg).toContain("kind=summary");
      expect(truncMsg).not.toContain(truncKey);
      expect(truncMsg).not.toContain("200");
    } finally {
      warn.mockRestore();
    }
  });

  it("recovers missing and truncated status_pivot bundles from raw Parquet with full-raw parity while keeping valid summaries", async () => {
    setAsnNamesForTest([[13335, "Cloudflare"]]);
    const h0 = T0;
    const h1 = T0 + HOUR;
    const h2 = T0 + 2 * HOUR;
    const h3 = T0 + 26 * HOUR;
    const marker = "0000000000000000000000000000000000000000000000000000000000000000:cmcd_sid";
    type RawCmcdRow = {
      ts: number;
      status: number;
      sid: string;
      cid: string;
      br: number;
      tb: number;
      bl: number;
      bs: boolean | null;
      mtp: number;
      ot: string;
      sf: string;
      st: string;
      su: boolean | null;
      country: string;
      asn: number;
      asName: string;
      ttfbMs: number | null;
      sampleProb?: number;
      marker?: string;
    };
    const writeRaw = (rows: RawCmcdRow[]) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.ts)) },
        { name: "ts_ms", type: "INT64", data: rows.map((r) => BigInt(r.ts)) },
        { name: "status", type: "INT64", data: rows.map((r) => BigInt(r.status)) },
        { name: "sample_prob", type: "DOUBLE", data: rows.map((r) => r.sampleProb ?? 1) },
        { name: "_fla_source_fields_v1", type: "STRING", data: rows.map((r) => r.marker ?? marker) },
        { name: "cmcd_sid", type: "STRING", data: rows.map((r) => r.sid) },
        { name: "cmcd_cid", type: "STRING", data: rows.map((r) => r.cid) },
        { name: "cmcd_br", type: "DOUBLE", data: rows.map((r) => r.br) },
        { name: "cmcd_tb", type: "DOUBLE", data: rows.map((r) => r.tb) },
        { name: "cmcd_bl", type: "DOUBLE", data: rows.map((r) => r.bl) },
        { name: "cmcd_bs", type: "BOOLEAN", data: rows.map((r) => r.bs) },
        { name: "cmcd_mtp", type: "DOUBLE", data: rows.map((r) => r.mtp) },
        { name: "cmcd_ot", type: "STRING", data: rows.map((r) => r.ot) },
        { name: "cmcd_sf", type: "STRING", data: rows.map((r) => r.sf) },
        { name: "cmcd_st", type: "STRING", data: rows.map((r) => r.st) },
        { name: "cmcd_su", type: "BOOLEAN", data: rows.map((r) => r.su) },
        { name: "geo_country", type: "STRING", data: rows.map((r) => r.country) },
        { name: "client_asn", type: "INT64", data: rows.map((r) => BigInt(r.asn)) },
        { name: "as_name", type: "STRING", data: rows.map((r) => r.asName) },
        { name: "ttfb_ms", type: "DOUBLE", data: rows.map((r) => r.ttfbMs) },
      ],
    });
    const h0Rows: RawCmcdRow[] = [
      { ts: h0 + 10_000, status: 200, sid: "span-1", cid: "show-a", br: 2000, tb: 4000, bl: 3000, bs: false, mtp: 6000, ot: "v", sf: "h", st: "v", su: true, country: "US", asn: 13335, asName: "Cloudflare", ttfbMs: 40 },
      { ts: h0 + 20_000, status: 404, sid: "drop-0", cid: "show-x", br: 9999, tb: 9999, bl: 100, bs: true, mtp: 500, ot: "v", sf: "h", st: "v", su: false, country: "DE", asn: 99999, asName: "DropNet", ttfbMs: null },
    ];
    const h1Rows: RawCmcdRow[] = [
      { ts: h1 + 10_000, status: 200, sid: "span-1", cid: "show-a", br: 2500, tb: 5000, bl: 2000, bs: true, mtp: 4000, ot: "v", sf: "h", st: "v", su: false, country: "US", asn: 13335, asName: "Cloudflare", ttfbMs: null },
      { ts: h1 + 15_000, status: 200, sid: "span-1", cid: "show-a", br: 2500, tb: 5000, bl: 2500, bs: false, mtp: 5000, ot: "v", sf: "h", st: "v", su: false, country: "US", asn: 13335, asName: "Cloudflare", ttfbMs: null },
      { ts: h1 + 20_000, status: 200, sid: "only-h1", cid: "show-b", br: 1500, tb: 3000, bl: 5000, bs: false, mtp: 8000, ot: "v", sf: "d", st: "l", su: true, country: "CA", asn: 15169, asName: "Google", ttfbMs: 60 },
      { ts: h1 + 30_000, status: 500, sid: "drop-1", cid: "show-y", br: 9999, tb: 9999, bl: 50, bs: true, mtp: 100, ot: "v", sf: "h", st: "v", su: false, country: "FR", asn: 88888, asName: "ErrNet", ttfbMs: null },
    ];
    const h2Rows: RawCmcdRow[] = [
      { ts: h2 + 10_000, status: 200, sid: "only-h2", cid: "show-b", br: 3000, tb: 6000, bl: 4000, bs: false, mtp: 10000, ot: "v", sf: "d", st: "l", su: false, country: "CA", asn: 15169, asName: "Google", ttfbMs: null },
      { ts: h2 + 15_000, status: 200, sid: "only-h2", cid: "show-b", br: 3000, tb: 6000, bl: 4000, bs: false, mtp: 9000, ot: "v", sf: "d", st: "l", su: false, country: "CA", asn: 15169, asName: "Google", ttfbMs: null },
      { ts: h2 + 25_000, status: 200, sid: "only-h2", cid: "show-b", br: 3000, tb: 6000, bl: 4000, bs: false, mtp: 11000, ot: "v", sf: "d", st: "l", su: false, country: "GB", asn: 15169, asName: "Google", ttfbMs: null },
      { ts: h2 + 20_000, status: 206, sid: "drop-2", cid: "show-z", br: 1000, tb: 2000, bl: 1000, bs: false, mtp: 2000, ot: "a", sf: "h", st: "v", su: false, country: "GB", asn: 77777, asName: "Other", ttfbMs: null },
    ];

    const raw0 = writeRaw(h0Rows);
    const raw1 = writeRaw(h1Rows);
    const raw2 = writeRaw(h2Rows);
    const rawFiles: ManifestFile[] = [
      makeFile("processed/request/raw/h0.parquet", h0, h1, { size: raw0.byteLength, rows: h0Rows.length }),
      makeFile("processed/request/raw/h1.parquet", h1, h2, { size: raw1.byteLength, rows: h1Rows.length }),
      makeFile("processed/request/raw/h2.parquet", h2, h3, { size: raw2.byteLength, rows: h2Rows.length }),
    ];
    const rawBuffers: Record<string, ArrayBuffer> = {
      "processed/request/raw/h0.parquet": raw0,
      "processed/request/raw/h1.parquet": raw1,
      "processed/request/raw/h2.parquet": raw2,
    };

    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([]);
    let expected: Awaited<ReturnType<typeof queryCmcdAggregates>>;
    try {
      for (const rf of rawFiles) {
        await lease.ingestFile(rf.key, `${rf.key}.parquet`, rawBuffers[rf.key], undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
      expected = await queryCmcdAggregates({
        ...rangeParams(h0, h3, { filters: status200Filter }),
        engine: lease.readContext(),
        available: true,
      });
    } finally {
      lease.release();
      await engine.reset();
    }

    const sum0Key = "processed/request/cmcd_summary/hour_bundle=00.parquet";
    const sum1Key = "processed/request/cmcd_summary/hour_bundle=01.parquet";
    const sum2Key = "processed/request/cmcd_summary/day_bundle=02.parquet";
    const sumFiles: ManifestFile[] = [
      makeFile(sum0Key, h0, h1, { kind: "hour", rows: h0Rows.length }),
      makeFile(sum1Key, h1, h2, { kind: "hour", rows: h1Rows.length }),
      makeFile(sum2Key, h2, h3, { kind: "day", rows: h2Rows.length }),
    ];
    const sumBuffers: Record<string, ArrayBuffer> = {
      [sum0Key]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
        { kind: "dim_totals", key: "bitrate_ladder", reqs: 1 },
        { kind: "dim_totals", key: "stream_type_dist", reqs: 1 },
        { kind: "dim_totals", key: "status_pivot", reqs: 2 },
        { kind: "totals", key: "status_pivot", reqs: 2, truncated: false },
        {
          kind: "s_bucket", bucket: h0, key: sKey("200", ""), reqs: 1, sid_hll: hllBytes(["span-1"]),
          has_bs: 1, has_su: 1, has_ot: 1, has_bl: 1, has_br: 1, has_mtp: 1, has_cid: 1,
          br_sum: 2000, br_n: 1, tb_sum: 4000, tb_n: 1, bl_sum: 3000, bl_n: 1, mtp_sum: 6000, mtp_n: 1,
          v_br_sum: 2000, v_br_n: 1, v_tb_sum: 4000, v_tb_n: 1, v_bl_sum: 3000, v_bl_n: 1,
          util_sum: 0.5, util_n: 1, util_all_sum: 0.5, util_all_n: 1,
          startup_requests: 1, su_bl_sum: 3000, su_bl_n: 1, su_ttfb_sum: 40, su_ttfb_n: 1,
          bl_hist: histBytes([3000]), v_bl_hist: histBytes([3000]),
          mtp_hist: histBytes([6000]), v_mtp_hist: histBytes([6000]),
          min_ts: h0 + 10_000, max_ts: h0 + 10_000,
        },
        { kind: "s_session", key: sKey("200", "span-1"), reqs: 1, first_ts: h0 + 10_000, last_ts: h0 + 10_000 },
        { kind: "s_content", key: sKey("200", "show-a"), reqs: 1, sid_hll: hllBytes(["span-1"]), has_bs: 1, br_sum: 2000, br_n: 1, v_br_sum: 2000, v_br_n: 1, bl_sum: 3000, bl_n: 1, v_bl_sum: 3000, v_bl_n: 1 },
        { kind: "s_country", key: sKey("200", "US"), reqs: 1, sid_hll: hllBytes(["span-1"]), has_bs: 1, mtp_hist: histBytes([6000]), v_mtp_hist: histBytes([6000]) },
        { kind: "s_asn", key: sKey("200", "13335"), label: "Cloudflare", reqs: 1, sid_hll: hllBytes(["span-1"]), has_bs: 1, br_sum: 2000, br_n: 1, v_br_sum: 2000, v_br_n: 1, bl_sum: 3000, bl_n: 1, v_bl_sum: 3000, v_bl_n: 1, mtp_sum: 6000, mtp_n: 1 },
        { kind: "s_ot", key: sKey("200", "v"), reqs: 1 },
        { kind: "s_sf", key: sKey("200", "h"), reqs: 1, sid_hll: hllBytes(["span-1"]) },
        { kind: "s_dim_totals", key: sKey("200", "bitrate_ladder"), reqs: 1 },
        { kind: "s_dim_totals", key: sKey("200", "stream_type_dist"), reqs: 1 },
      ]),
      // h1 lacks status_pivot completely.
      [sum1Key]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 3 },
        simpleBucketRow(h1, 3),
      ]),
      // h2 day bundle reports status_pivot truncated.
      [sum2Key]: makeSummaryBuffer([
        { kind: "dim_totals", key: "cmcd_sid", reqs: 2 },
        { kind: "dim_totals", key: "status_pivot", reqs: 17 },
        { kind: "totals", key: "status_pivot", reqs: 17, truncated: true },
      ]),
    };

    const fetchedRaw: string[] = [];
    const rangeCalls: string[] = [];
    const telemetry: RollupTelemetry[] = [];
    const mixedSource: CmcdRollupSource = {
      cacheScope: "r24-cmcd-mixed",
      onRollupTelemetry: (sample) => telemetry.push(sample),
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "raw") {
          return { files: rawFiles, next_cursor: null, complete: true };
        }
        return { files: sumFiles, next_cursor: null, complete: true };
      },
      async fetchFile(key: string) {
        if (key.includes("/raw/")) fetchedRaw.push(key);
        const buf = sumBuffers[key] ?? rawBuffers[key];
        if (!buf) throw new MissingCloudFileError(key);
        return { bytes: buf.slice(0), cached: false };
      },
      async fetchRange(file: ManifestFile, start: number, end: number) {
        rangeCalls.push(file.key);
        const buf = rawBuffers[file.key];
        if (!buf) throw new MissingCloudFileError(file.key);
        return buf.slice(start, end);
      },
    };

    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const actual = await cmcdFromRollup(
        rangeParams(h0, h3, { filters: status200Filter }),
        mixedSource,
      );
      expect(actual).not.toBeNull();
      // Healthy h0 raw file must never be downloaded or ranged.
      expect(fetchedRaw).not.toContain("processed/request/raw/h0.parquet");
      expect(rangeCalls).not.toContain("processed/request/raw/h0.parquet");
      expect([...new Set([...fetchedRaw, ...rangeCalls])].sort()).toEqual([
        "processed/request/raw/h1.parquet",
        "processed/request/raw/h2.parquet",
      ]);

      expect(actual!.summary).toEqual(expected.summary);
      expect(actual!.overview).toMatchObject({
        active_sessions: expected.overview.active_sessions,
        peak_viewers: expected.overview.peak_viewers,
        avg_session_duration: expected.overview.avg_session_duration,
        rebuffer_rate: expected.overview.rebuffer_rate,
        avg_bitrate: expected.overview.avg_bitrate,
        avg_buffer_length: expected.overview.avg_buffer_length,
      });
      // Histogram bucket width is ~2%, matching expected median_throughput on odd sample counts.
      expect(actual!.overview.median_throughput).toBeGreaterThanOrEqual(expected.overview.median_throughput! * 0.98);
      expect(actual!.overview.median_throughput).toBeLessThanOrEqual(expected.overview.median_throughput! * 1.02);
      expect(actual!.top_content).toEqual(expected.top_content);
      expect(actual!.rebuffer_by_country.map(({ median_throughput: _m, ...rest }) => rest)).toEqual(
        expected.rebuffer_by_country.map(({ median_throughput: _m, ...rest }) => rest),
      );
      for (const countryRow of actual!.rebuffer_by_country) {
        const wantRow = expected.rebuffer_by_country.find((r) => r.country === countryRow.country)!;
        const wantMedian = Number(wantRow.median_throughput);
        expect(countryRow.median_throughput).toBeGreaterThanOrEqual(wantMedian * 0.98);
        expect(countryRow.median_throughput).toBeLessThanOrEqual(wantMedian * 1.02);
      }
      expect(actual!.rebuffer_by_asn).toEqual(expected.rebuffer_by_asn);
      expect(actual!.object_type_dist).toEqual(expected.object_type_dist);
      expect(actual!.streaming_format_dist).toEqual(expected.streaming_format_dist);
      expect(actual!.session_duration_dist).toEqual(expected.session_duration_dist);
      expect(getCmcdResidualSections(actual)).toEqual(["bitrate_ladder", "stream_type_dist"]);
      expect(telemetry).toHaveLength(1);
      expect(telemetry[0].rejectedCount).toBe(2);
      expect(telemetry[0].rejectedReason).toBe("missing_parts");
      expect(telemetry[0].rejectedKinds).toEqual({ hour: 1, day: 1 });
      expect(telemetry[0].replanCount).toBe(1);
    } finally {
      warn.mockRestore();
    }

    // Raw file carrying flp_cmcd_summary metadata is refused cleanly.
    const badRaw = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_cmcd_summary", value: "1" }],
      columnData: [{ name: "kind", type: "STRING", data: ["bucket"] }],
    });
    const badSource: CmcdRollupSource = {
      cacheScope: "r24-cmcd-bad-raw",
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "raw") {
          return { files: [makeFile("processed/request/raw/fake.parquet", h1, h2)], next_cursor: null, complete: true };
        }
        return { files: [sumFiles[1]], next_cursor: null, complete: true };
      },
      async fetchFile(key: string) {
        return { bytes: (key === sum1Key ? sumBuffers[sum1Key] : badRaw).slice(0), cached: false };
      },
    };
    expect(await cmcdFromRollup(rangeParams(h1, h2, { filters: status200Filter }), badSource)).toBeNull();

    // Missing cmcd_sid marker and sample_prob weighting propagate accurately from raw residual.
    const sampledRaw = writeRaw([
      { ts: h1 + 10_000, status: 200, sid: "", cid: "show-s", br: 2000, tb: 4000, bl: 3000, bs: false, mtp: 5000, ot: "v", sf: "h", st: "v", su: false, country: "US", asn: 13335, asName: "Cloudflare", ttfbMs: null, sampleProb: 0.5, marker: "0000000000000000000000000000000000000000000000000000000000000000:" },
    ]);
    const sampledSource: CmcdRollupSource = {
      cacheScope: "r24-cmcd-sampled",
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "raw") {
          return { files: [makeFile("processed/request/raw/sampled.parquet", h1, h2, { size: sampledRaw.byteLength })], next_cursor: null, complete: true };
        }
        return { files: [sumFiles[1]], next_cursor: null, complete: true };
      },
      async fetchFile(key: string) {
        return { bytes: (key === sum1Key ? sumBuffers[sum1Key] : sampledRaw).slice(0), cached: false };
      },
    };
    const sampledOut = await cmcdFromRollup(rangeParams(h1, h2, { filters: status200Filter }), sampledSource);
    expect(sampledOut?.summary.total_requests).toBe(2);
    expect(sampledOut?.overview.active_sessions).toBeNull();
    expect(sampledOut?.sessions_ts).toEqual([]);
    expect(sampledOut).toMatchObject({ sampling: { weighted: true, min_sample_prob: 0.5 } });

    // Raw file lacking status column contributes zero matching rows.
    const noStatusRaw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(h1 + 10_000)] },
        { name: "ts_ms", type: "INT64", data: [BigInt(h1 + 10_000)] },
        { name: "cmcd_sid", type: "STRING", data: ["s-no-status"] },
      ],
    });
    const noStatusSource: CmcdRollupSource = {
      cacheScope: "r24-cmcd-no-status",
      async fetchJson(url: string) {
        const params = new URL(url, "http://x").searchParams;
        if (params.get("view") === "raw") {
          return { files: [makeFile("processed/request/raw/nostatus.parquet", h1, h2, { size: noStatusRaw.byteLength })], next_cursor: null, complete: true };
        }
        return { files: [sumFiles[1]], next_cursor: null, complete: true };
      },
      async fetchFile(key: string) {
        return { bytes: (key === sum1Key ? sumBuffers[sum1Key] : noStatusRaw).slice(0), cached: false };
      },
    };
    expect(await cmcdFromRollup(rangeParams(h1, h2, { filters: status200Filter, available: true }), noStatusSource)).toEqual(
      emptyCmcdAggregates(true),
    );
  });

  it("classifies sub_bundle files as hour bundles in rejection telemetry even without kind", async () => {
    const subKey =
      "processed/summary_bundle/cmcd_summary/year=2027/month=01/day=15/sub_bundle=08-00-c3-n9-h0123456789abcdef.parquet";
    const subBuf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 1 },
      simpleBucketRow(T0, 1),
    ]);
    const telemetry: RollupTelemetry[] = [];
    const source: CmcdRollupSource = {
      cacheScope: "r61-cmcd-sub-bundle-kind",
      async fetchJson(url: string) {
        if (new URL(url, "http://x").searchParams.get("view") === "raw") {
          return { files: [], next_cursor: null, complete: true };
        }
        return {
          files: [makeFile(subKey, T0, T0 + 15 * 60_000, { kind: undefined })],
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile() {
        return fileResponse(subBuf);
      },
      onRollupTelemetry: (sample) => telemetry.push(sample),
    };
    const res = await cmcdFromRollup(rangeParams(T0, T0 + 15 * 60_000, { filters: status200Filter }), source);
    expect(res).toBeNull();
    expect(telemetry[0]?.rejectedKinds).toEqual({ hour: 1 });
  });

  it.each([
    [
      "processed/summary_bundle/cmcd_summary/year=2027/month=01/day=15/sub_bundle=08-00-c3-n9-h0123456789abcdef.parquet",
      "hour",
    ],
    [
      "processed/summary_bundle/cmcd_summary/year=2027/month=01/day=15/open_bundle=08-00-c3-n9-h0123456789abcdef.parquet",
      "open",
    ],
    [
      "processed/summary_bundle/cmcd_summary/year=2027/month=01/day=15/hour_bundle=08-c3-n9-h0123456789abcdef.parquet",
      "hour",
    ],
    [
      "processed/summary_bundle/cmcd_summary/year=2027/month=01/day=15/day_bundle=15-c3-n9-h0123456789abcdef.parquet",
      "day",
    ],
  ] as const)("relists and falls back when a missing %s lacks kind", async (bundleKey, expectedKind) => {
    const winKey = "processed/request/cmcd_summary/window=recovered-no-kind.parquet";
    const buf = makeSummaryBuffer([
      { kind: "dim_totals", key: "cmcd_sid", reqs: 6 },
      simpleBucketRow(T0, 6),
    ]);
    const telemetry: RollupTelemetry[] = [];
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    let summaryCalls = 0;
    let windowCalls = 0;
    const source: CmcdRollupSource = {
      cacheScope: `r63-missing-no-kind-${bundleKey}`,
      async fetchJson(url: string) {
        if (new URL(url, "http://x").searchParams.get("view") === "summary") {
          summaryCalls += 1;
          return {
            files: [makeFile(bundleKey, T0, T0 + HOUR, { kind: undefined })],
            next_cursor: null,
            complete: true,
          };
        }
        windowCalls += 1;
        return {
          files: [makeFile(winKey, T0, T0 + MIN_5, { kind: "window" })],
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile(key: string) {
        if (key === bundleKey) throw new MissingCloudFileError(key);
        return fileResponse(buf);
      },
      onRollupTelemetry: (sample) => telemetry.push(sample),
    };

    try {
      const res = await cmcdFromRollup(rangeParams(T0, T0 + HOUR), source);
      expect(res?.summary.total_requests).toBe(6);
      expect(summaryCalls).toBe(2);
      expect(windowCalls).toBe(1);
      expect(telemetry[0]?.replanCount).toBe(1);
      expect(telemetry[0]?.rejectedKinds).toEqual({ [expectedKind]: 1 });
      expect(warn).toHaveBeenCalledOnce();
    } finally {
      warn.mockRestore();
    }
  });
});
