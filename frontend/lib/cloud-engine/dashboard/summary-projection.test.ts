// @vitest-environment node
import { parquetMetadata } from "hyparquet";
import { parquetWriteBuffer } from "hyparquet-writer";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import type { ManifestFile, SummaryIndex } from "./manifest";
import * as parquetMod from "./parquet";
import { readColumns } from "./parquet";
import { loadSummaryFixtures } from "./summary-fixtures";
import { LAYOUT_B, withSummaryLayout } from "./summary-layout-fixture";
import {
  defineSummarySpec, hasSummaryProjection, MAX_SUMMARY_RANGE_CACHE_BYTES, readSummaryColumns, readSummaryProjection,
  resetSummaryProjectionRangeCache, summaryLayout, summaryProjectionLimits,
  type SummaryProjectionSource, type SummarySpec,
} from "./summary-projection";
import { bumpStoreMetaEpoch } from "./file-store";
import {
  FOOTER_PROBE_BYTES,
  LARGE_FOOTER_PROBE_BYTES,
  SMALL_FOOTER_PROBE_BYTES,
} from "./parquet-projection";
import { projectedReader, resetSharedFooterCache } from "./projected-read";

const DASH = loadSummaryFixtures("../dashboard/__fixtures__/summaries");
const SOURCES = [...DASH.files("hour"), ...DASH.files("day")].map((file) => DASH.buffers[file.key]);
const KEY = "processed/summary/request/year=2027/month=01/day=15/hour=08/hour_bundle=08-c9-n9-h0.parquet";
const DEFAULT_LIMITS = { ...summaryProjectionLimits };

let layoutBytes: ArrayBuffer;
let legacyBytes: ArrayBuffer;
beforeAll(async () => {
  layoutBytes = await withSummaryLayout(SOURCES);
  legacyBytes = await withSummaryLayout(SOURCES, null);
}, 60_000);
afterEach(() => {
  Object.assign(summaryProjectionLimits, DEFAULT_LIMITS);
  resetSummaryProjectionRangeCache();
  resetSharedFooterCache();
});

const anySize = () => Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: 1 });

const manifestFile = (bytes: ArrayBuffer): ManifestFile => ({
  key: KEY, start: "2027-01-15T08:00:00.000Z", end: "2027-01-15T09:00:00.000Z", size: bytes.byteLength, rows: 1,
});

function fakeSource(bytes: ArrayBuffer) {
  const net = { whole: [] as string[], ranges: [] as [number, number][], priorities: [] as (string | undefined)[] };
  const wholeCache = new Map<string, ArrayBuffer>();
  const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
  return {
    net,
    derived,
    cacheScope: "test",
    async fetchJson(): Promise<unknown> {
      throw new Error("unused");
    },
    async fetchFile(key: string) {
      const hit = wholeCache.get(key);
      if (hit) return { bytes: hit.slice(0), cached: true };
      net.whole.push(key);
      wholeCache.set(key, bytes.slice(0));
      return { bytes: bytes.slice(0), cached: false };
    },
    async hasFile(key: string) {
      return wholeCache.has(key);
    },
    async fetchRange(file: ManifestFile, start: number, end: number, _signal?: AbortSignal, priority?: string) {
      expect(file.key).toBe(KEY);
      net.ranges.push([start, end]);
      net.priorities.push(priority);
      return bytes.slice(start, end);
    },
    async readDerivedFile(key: string, identity: string) {
      const hit = derived.get(`${key}|${identity}`);
      return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
    },
    async writeDerivedFile(key: string, identity: string, data: ArrayBuffer, meta: string) {
      derived.set(`${key}|${identity}`, { bytes: data.slice(0), meta });
    },
  };
}

const text = (value: unknown) => (value instanceof Uint8Array ? new TextDecoder().decode(value) : String(value));
const metaOf = (bytes: ArrayBuffer) => parquetMetadata(bytes);
const names = (bytes: ArrayBuffer) => metaOf(bytes).schema.slice(1).map((element) => element.name);

function spans(bytes: ArrayBuffer, rowGroup: number) {
  const chunks = metaOf(bytes).row_groups[rowGroup].columns.map((chunk) => {
    const meta = chunk.meta_data!;
    const data = Number(meta.data_page_offset);
    const dict = meta.dictionary_page_offset === undefined ? NaN : Number(meta.dictionary_page_offset);
    const start = dict >= 4 && dict < data ? dict : data;
    return { name: meta.path_in_schema[0], start, end: start + Number(meta.total_compressed_size) };
  });
  return {
    start: Math.min(...chunks.map((c) => c.start)),
    end: Math.max(...chunks.map((c) => c.end)),
    chunk: (name: string) => chunks.find((c) => c.name === name)!,
  };
}

const overlaps = ([start, end]: [number, number], span: { start: number; end: number }) =>
  start < span.end && span.start < end;

/** Ranges before the footer (the probe ends at the file's end; a footer longer than the probe takes one more read). */
const dataRanges = (net: { ranges: [number, number][] }, bytes: ArrayBuffer) => {
  const footerStart = bytes.byteLength - metaOf(bytes).metadata_length - 8;
  return net.ranges.filter(([start, end]) => end !== bytes.byteLength && start < footerStart);
};

async function groupRows(parts: readonly ArrayBuffer[], spec: SummarySpec, columns: string[]) {
  const { rows, columns: decoded } = await readSummaryColumns(parts, columns);
  const out: Record<string, unknown>[] = [];
  for (let i = 0; i < rows; i++) {
    const row = Object.fromEntries(columns.map((name) => [name, decoded.get(name)?.[i] ?? null]));
    const group = String(row.bundle === "dim_totals" ? row.value : row.bundle);
    if (spec.groups.has(String(row.bundle)) && (row.bundle !== "dim_totals" || spec.groups.has(group))) out.push(row);
  }
  return out;
}

const HEAD = defineSummarySpec({ groups: ["overview", "time_series"], columns: ["requests"] });
const DIMS = defineSummarySpec({ groups: ["dims", "dim_totals"], columns: ["requests", "count"] });
const FIELDS = defineSummarySpec({ groups: ["all_fields", "field_totals", "series5", "dim_totals"], columns: ["count", "requests"] });

describe("readSummaryProjection", () => {
  it("(a) fetches only the chunks of the row groups and columns a spec reads", async () => {
    anySize();
    const source = fakeSource(layoutBytes);
    const read = await readSummaryProjection(source, manifestFile(layoutBytes), HEAD);
    expect(read.whole).toBe(false);
    expect(read.parts).toHaveLength(1);
    expect(metaOf(read.parts[0]).row_groups).toHaveLength(1);
    expect(names(read.parts[0])).toEqual(["bundle", "bucket", "field", "value", "truncated", "requests"]);
    const head = spans(layoutBytes, 0);
    const data = dataRanges(source.net, layoutBytes);
    expect(data.length).toBeGreaterThan(0);
    for (const range of data) expect(range[0] >= head.start && range[1] <= head.end).toBe(true);
    const fetched = data.reduce((sum, [start, end]) => sum + end - start, 0);
    expect(fetched).toBeLessThan((head.end - head.start) / 2);
    expect(source.net.whole).toEqual([]);
    expect(new Set(source.net.priorities)).toEqual(new Set(["high"]));
    expect(read.downloadedBytes).toBe(source.net.ranges.reduce((sum, [start, end]) => sum + end - start, 0));
  });

  it("(b) projects only columns from a file without a layout, keeping every row", async () => {
    anySize();
    const source = fakeSource(legacyBytes);
    const read = await readSummaryProjection(source, manifestFile(legacyBytes), DIMS);
    expect(read.whole).toBe(false);
    expect(read.parts).toHaveLength(1);
    expect(Number(metaOf(read.parts[0]).num_rows)).toBe(Number(metaOf(legacyBytes).num_rows));
    expect(names(read.parts[0])).toEqual(["bundle", "bucket", "field", "value", "count", "truncated", "requests"]);
    const sketch = spans(legacyBytes, 0).chunk("ip_sketch");
    for (const range of dataRanges(source.net, legacyBytes)) expect(overlaps(range, sketch)).toBe(false);
    expect(await groupRows(read.parts, DIMS, ["bundle", "field", "value", "requests"]))
      .toEqual(await groupRows([legacyBytes], DIMS, ["bundle", "field", "value", "requests"]));
  });

  it("(c) serves a cached whole file without any network call", async () => {
    anySize();
    const source = fakeSource(layoutBytes);
    await source.fetchFile(KEY);
    source.net.whole.length = 0;
    const read = await readSummaryProjection(source, manifestFile(layoutBytes), HEAD);
    expect(read).toMatchObject({ whole: true, cached: true, downloadedBytes: 0 });
    expect(new Uint8Array(read.parts[0])).toEqual(new Uint8Array(layoutBytes));
    expect(source.net).toEqual({ whole: [], ranges: [], priorities: [] });
  });

  it("(d) never stores a projection where the whole file is looked up", async () => {
    anySize();
    const source = fakeSource(layoutBytes);
    await readSummaryProjection(source, manifestFile(layoutBytes), HEAD);
    expect(await source.hasFile(KEY)).toBe(false);
    const whole = await source.fetchFile(KEY);
    expect(source.net.whole).toEqual([KEY]);
    expect(whole.cached).toBe(false);
    expect(new Uint8Array(whole.bytes)).toEqual(new Uint8Array(layoutBytes));
  });

  it("(e) reads spec A then spec B of one file exactly as the whole file, with one footer read and warm repeats", async () => {
    anySize();
    const source = fakeSource(layoutBytes);
    const file = manifestFile(layoutBytes);
    const columns = ["bundle", "bucket", "field", "value", "truncated", "count", "requests"];
    for (const spec of [DIMS, FIELDS]) {
      const read = await readSummaryProjection(source, file, spec);
      expect(read.whole).toBe(false);
      const want = await groupRows([layoutBytes], spec, columns.filter((name) => name !== "count" || spec.columns.has(name)));
      expect(want.length).toBeGreaterThan(10);
      expect(await groupRows(read.parts, spec, columns.filter((name) => name !== "count" || spec.columns.has(name))))
        .toEqual(want);
    }
    expect(source.net.ranges.filter(([, end]) => end === layoutBytes.byteLength)).toHaveLength(1);
    const before = source.net.ranges.length;
    const again = await readSummaryProjection(source, file, DIMS);
    expect(again).toMatchObject({ whole: false, cached: true, downloadedBytes: 0 });
    expect(source.net.ranges).toHaveLength(before);
  });

  it("reads a column for the row groups of the groups that need it only", async () => {
    anySize();
    const spec = defineSummarySpec({
      groups: ["overview", "time_series", "field_totals", "all_fields"],
      columns: ["count", "requests", "ip_sketch"],
      only: { ip_sketch: ["overview"] },
    });
    const source = fakeSource(layoutBytes);
    const read = await readSummaryProjection(source, manifestFile(layoutBytes), spec);
    expect(read.parts.map((part) => names(part).includes("ip_sketch"))).toEqual([true, false]);
    const fieldsSketch = spans(layoutBytes, LAYOUT_B.findIndex((groups) => groups.includes("all_fields"))).chunk("ip_sketch");
    for (const range of dataRanges(source.net, layoutBytes)) expect(overlaps(range, fieldsSketch)).toBe(false);
    const projected = await readSummaryColumns(read.parts, ["bundle", "ip_sketch"], false);
    const whole = await readColumns(layoutBytes, ["bundle", "ip_sketch"], false);
    const sketches = (columns: Map<string, ArrayLike<unknown>>, rows: number) =>
      Array.from({ length: rows }, (_, i) => i).filter((i) => columns.get("bundle")![i] !== undefined)
        .flatMap((i) => (text(columns.get("bundle")![i]) === "overview" ? [columns.get("ip_sketch")![i]] : []));
    expect(sketches(projected.columns, projected.rows)).toEqual(sketches(whole.columns, whole.rows));
    expect(sketches(projected.columns, projected.rows).length).toBeGreaterThan(0);
  });

  it("knows a spec of a file is local once projected or cached whole, and only then", async () => {
    anySize();
    const file = manifestFile(layoutBytes);
    const source = fakeSource(layoutBytes);
    expect(await hasSummaryProjection(source, file, HEAD)).toBe(false);
    await readSummaryProjection(source, file, HEAD);
    expect(await hasSummaryProjection(source, file, HEAD)).toBe(true);
    expect(await hasSummaryProjection(source, file, DIMS)).toBe(false);
    expect(await hasSummaryProjection(source, { ...file, size: file.size + 1 }, HEAD)).toBe(false);
    await source.fetchFile(KEY);
    expect(await hasSummaryProjection(source, file, DIMS)).toBe(true);
  });

  it("reads small files, and files a projection would mostly cover, whole", async () => {
    const small = fakeSource(DASH.buffers[DASH.files("hour")[0].key]);
    const smallFile = { ...manifestFile(SOURCES[0]), size: SOURCES[0].byteLength };
    expect((await readSummaryProjection(small, smallFile, HEAD)).whole).toBe(true);
    expect(small.net.ranges).toEqual([]);
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0 });
    const all = names(layoutBytes).filter((name) => !["bundle", "bucket", "field", "value", "truncated"].includes(name));
    const source = fakeSource(layoutBytes);
    const read = await readSummaryProjection(source, manifestFile(layoutBytes),
      defineSummarySpec({ groups: LAYOUT_B.flat(), columns: all }));
    expect(read.whole).toBe(true);
    expect(source.net.whole).toEqual([]);
    expect(read.downloadedBytes).toBe(layoutBytes.byteLength);
    expect(source.net.ranges.reduce((sum, [s, e]) => sum + (e - s), 0)).toBe(layoutBytes.byteLength);
    expect(new Uint8Array(read.parts[0])).toEqual(new Uint8Array(layoutBytes));
  });

  it("assembles whole fallback from an already-fetched footer tail without re-downloading the tail", async () => {
    const largeBuf = await withSummaryLayout(Array.from({ length: 12 }, () => SOURCES).flat());
    expect(largeBuf.byteLength).toBeGreaterThan(256 * 1024);
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: 0.2 });
    const source = fakeSource(largeBuf);
    const wideSpec = defineSummarySpec({
      groups: ["overview", "field_totals", "all_fields", "dims", "series5", "urls", "value", "dim_totals"],
      columns: ["count", "requests", "errors", "resp_bytes_sum", "elapsed_count", "elapsed_hist"],
    });
    const read = await readSummaryProjection(source, manifestFile(largeBuf), wideSpec);
    expect(read.whole).toBe(true);
    expect(source.net.whole).toEqual([]);
    expect(read.downloadedBytes).toBe(largeBuf.byteLength);
    expect(source.net.ranges.reduce((sum, [s, e]) => sum + (e - s), 0)).toBe(largeBuf.byteLength);
    expect(new Uint8Array(read.parts[0])).toEqual(new Uint8Array(largeBuf));
  }, 60_000);

  it("does not block returning projected parts on slow derived cache writes", async () => {
    anySize();
    const file = manifestFile(layoutBytes);
    const base = fakeSource(layoutBytes);
    let writeCalls = 0;
    const pendingWrites: Array<() => void> = [];
    const slowSource: typeof base = {
      ...base,
      writeDerivedFile: (key: string, id: string, bytes: ArrayBuffer, meta: string) => {
        writeCalls++;
        return new Promise<void>((resolve) => {
          pendingWrites.push(() => {
            void base.writeDerivedFile!(key, id, bytes, meta).then(resolve);
          });
        });
      },
    };
    const read = await readSummaryProjection(slowSource, file, HEAD);
    expect(read.whole).toBe(false);
    expect(read.parts.length).toBeGreaterThan(0);
    expect(writeCalls).toBe(2);
    for (const flush of pendingWrites) flush();
    expect(await hasSummaryProjection(base, file, HEAD)).toBe(true);
  });

  it("prunes row groups and spec.only columns when reading columns from a whole layout file", async () => {
    const spec = defineSummarySpec({
      groups: ["overview", "dims", "dim_totals"],
      columns: ["requests", "ip_sketch"],
      only: { ip_sketch: ["overview"] },
    });
    const whole = await readSummaryColumns([layoutBytes], ["bundle", "requests", "ip_sketch"], false);
    const pruned = await readSummaryColumns([layoutBytes], ["bundle", "requests", "ip_sketch"], false, spec);
    expect(pruned.rows).toBeLessThan(whole.rows);
    expect(pruned.rows).toBeGreaterThan(0);
    const bundles = Array.from({ length: pruned.rows }, (_, i) => text(pruned.columns.get("bundle")![i]));
    const bundleSet = new Set(bundles);
    expect(bundleSet.has("overview")).toBe(true);
    expect(bundleSet.has("dims")).toBe(true);
    expect(bundleSet.has("all_fields")).toBe(false);
    expect(bundleSet.has("sample")).toBe(false);
    const dimsIndices = bundles.flatMap((b, i) => (b === "dims" ? [i] : []));
    expect(dimsIndices.length).toBeGreaterThan(0);
    for (const i of dimsIndices) {
      expect(pruned.columns.get("ip_sketch")?.[i]).toBeUndefined();
    }
    const overviewSketches = (columns: Map<string, ArrayLike<unknown>>, rows: number) =>
      Array.from({ length: rows }, (_, i) => i)
        .filter((i) => text(columns.get("bundle")![i]) === "overview")
        .map((i) => columns.get("ip_sketch")![i]);
    expect(overviewSketches(pruned.columns, pruned.rows)).toEqual(overviewSketches(whole.columns, whole.rows));
  });

  it("coalesces adjacent data ranges across multiple column-set plans in one file", async () => {
    anySize();
    const spec = defineSummarySpec({
      groups: ["overview", "time_series", "field_totals", "all_fields"],
      columns: ["count", "requests", "ip_sketch"],
      only: {
        ip_sketch: ["overview"],
        count: ["all_fields", "field_totals"],
        requests: ["overview", "time_series"],
      },
    });
    const source = fakeSource(layoutBytes);
    const read = await readSummaryProjection(source, manifestFile(layoutBytes), spec);
    expect(read.whole).toBe(false);
    expect(read.parts.length).toBeGreaterThanOrEqual(2);
    expect(dataRanges(source.net, layoutBytes).length).toBeLessThan(read.parts.length);
    const want = await groupRows([layoutBytes], spec, ["bundle", "bucket", "field", "value", "truncated", "count", "requests"]);
    expect(await groupRows(read.parts, spec, ["bundle", "bucket", "field", "value", "truncated", "count", "requests"]))
      .toEqual(want);
  });

  it("soft-merges summary gaps up to 128 KiB and leaves larger gaps separate while honoring wholeAboveShare", async () => {
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: 0.6 });
    const buildGapped = (gapBytes: number, tailBytes: number) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{
        key: "flp_summary_layout",
        value: JSON.stringify({ v: 1, rg: [["overview"], ["sessions"], ["ins_source"], ["asset_urls"]] }),
      }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["overview", "sessions", "ins_source", "asset_urls"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(0), new Date(0), new Date(0), new Date(0)] },
        { name: "field", type: "STRING", data: ["", "", "", ""] },
        { name: "value", type: "STRING", data: ["", "", "", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(1), BigInt(2), BigInt(3), BigInt(4)] },
        { name: "payload", type: "STRING", data: ["a", "x".repeat(gapBytes), "b", "y".repeat(tailBytes)] },
      ],
    });
    const spec = defineSummarySpec({ groups: ["overview", "ins_source"], columns: ["requests"] });

    const mergeable = buildGapped(100 * 1024, 400 * 1024);
    const mergeSource = fakeSource(mergeable);
    const mergedRead = await readSummaryProjection(mergeSource, manifestFile(mergeable), spec);
    expect(mergedRead.whole).toBe(false);
    expect(dataRanges(mergeSource.net, mergeable)).toHaveLength(1);

    const separate = buildGapped(180 * 1024, 600 * 1024);
    const separateSource = fakeSource(separate);
    const separateRead = await readSummaryProjection(separateSource, manifestFile(separate), spec);
    expect(separateRead.whole).toBe(false);
    expect(dataRanges(separateSource.net, separate)).toHaveLength(2);
  });

  it("collapses 5 non-adjacent ranges on a >1 MiB bundle to avoid HTTP 206 fan-out while preserving sparse large-bundle projection", async () => {
    const buildMultiGap = (sections: { group: string; payloadBytes: number }[]) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{
        key: "flp_summary_layout",
        value: JSON.stringify({ v: 1, rg: sections.map((s) => [s.group]) }),
      }],
      columnData: [
        { name: "bundle", type: "STRING", data: sections.map((s) => s.group) },
        { name: "bucket", type: "TIMESTAMP", data: sections.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: sections.map(() => "") },
        { name: "value", type: "STRING", data: sections.map(() => "") },
        { name: "truncated", type: "BOOLEAN", data: sections.map(() => false) },
        { name: "requests", type: "INT64", data: sections.map((_, i) => BigInt(i + 1)) },
        { name: "payload", type: "STRING", data: sections.map((s) => "x".repeat(s.payloadBytes)) },
      ],
    });
    const wantedSpec = defineSummarySpec({
      groups: ["ins_source", "series5", "dims", "quality", "transport"],
      columns: ["requests", "payload"],
    });

    // ~1.15 MiB bundle (> default 1 MiB wholeBelowBytes) with 5 wanted row groups separated by 160 KiB gaps
    // spanning > 60% of the file: falls back to whole using the already-fetched footer tail (1 range fetch).
    const fiveGapBundle = buildMultiGap([
      { group: "ins_source", payloadBytes: 30 * 1024 },
      { group: "value", payloadBytes: 160 * 1024 },
      { group: "series5", payloadBytes: 30 * 1024 },
      { group: "urls", payloadBytes: 160 * 1024 },
      { group: "dims", payloadBytes: 30 * 1024 },
      { group: "origin", payloadBytes: 160 * 1024 },
      { group: "quality", payloadBytes: 30 * 1024 },
      { group: "filtered_rollups", payloadBytes: 160 * 1024 },
      { group: "transport", payloadBytes: 30 * 1024 },
      { group: "asset_urls", payloadBytes: 360 * 1024 },
    ]);
    expect(fiveGapBundle.byteLength).toBeGreaterThan(1024 * 1024);
    const fiveGapSource = fakeSource(fiveGapBundle);
    const fiveGapRead = await readSummaryProjection(fiveGapSource, manifestFile(fiveGapBundle), wantedSpec);
    expect(fiveGapRead.whole).toBe(true);
    expect(fiveGapSource.net.whole).toEqual([]);
    expect(dataRanges(fiveGapSource.net, fiveGapBundle)).toHaveLength(1);
    expect(fiveGapRead.downloadedBytes).toBe(fiveGapBundle.byteLength);
    expect(new Uint8Array(fiveGapRead.parts[0])).toEqual(new Uint8Array(fiveGapBundle));

    // ~2.5 MiB bundle with 5 non-adjacent ranges spanning < 60% of the file: coalesces into 1 contiguous range
    // without downloading the large unneeded tail.
    const mediumBundle = buildMultiGap([
      { group: "ins_source", payloadBytes: 30 * 1024 },
      { group: "value", payloadBytes: 160 * 1024 },
      { group: "series5", payloadBytes: 30 * 1024 },
      { group: "urls", payloadBytes: 160 * 1024 },
      { group: "dims", payloadBytes: 30 * 1024 },
      { group: "origin", payloadBytes: 160 * 1024 },
      { group: "quality", payloadBytes: 30 * 1024 },
      { group: "filtered_rollups", payloadBytes: 160 * 1024 },
      { group: "transport", payloadBytes: 30 * 1024 },
      { group: "asset_urls", payloadBytes: 1700 * 1024 },
    ]);
    const mediumSource = fakeSource(mediumBundle);
    const mediumRead = await readSummaryProjection(mediumSource, manifestFile(mediumBundle), wantedSpec);
    expect(mediumRead.whole).toBe(false);
    expect(dataRanges(mediumSource.net, mediumBundle)).toHaveLength(1);
    expect(await groupRows(mediumRead.parts, wantedSpec, ["bundle", "requests"]))
      .toEqual(await groupRows([mediumBundle], wantedSpec, ["bundle", "requests"]));

    // ~3.8 MiB bundle with 2 tight pairs separated by a 2.2 MiB gap: merges the small gaps into 2 ranges.
    const clusteredSpec = defineSummarySpec({
      groups: ["ins_source", "series5", "quality", "transport"],
      columns: ["requests", "payload"],
    });
    const clusteredBundle = buildMultiGap([
      { group: "ins_source", payloadBytes: 40 * 1024 },
      { group: "value", payloadBytes: 160 * 1024 },
      { group: "series5", payloadBytes: 40 * 1024 },
      { group: "urls", payloadBytes: 2200 * 1024 },
      { group: "quality", payloadBytes: 40 * 1024 },
      { group: "filtered_rollups", payloadBytes: 160 * 1024 },
      { group: "transport", payloadBytes: 40 * 1024 },
      { group: "asset_urls", payloadBytes: 1200 * 1024 },
    ]);
    const clusteredSource = fakeSource(clusteredBundle);
    const clusteredRead = await readSummaryProjection(clusteredSource, manifestFile(clusteredBundle), clusteredSpec);
    expect(clusteredRead.whole).toBe(false);
    expect(dataRanges(clusteredSource.net, clusteredBundle)).toHaveLength(2);
    expect(await groupRows(clusteredRead.parts, clusteredSpec, ["bundle", "requests"]))
      .toEqual(await groupRows([clusteredBundle], clusteredSpec, ["bundle", "requests"]));

    // > 4 MiB bundle with 4 widely separated ranges whose merges exceed 60%: stays ranged rather than fetching whole.
    const largeSparseBundle = buildMultiGap([
      { group: "ins_source", payloadBytes: 40 * 1024 },
      { group: "value", payloadBytes: 1200 * 1024 },
      { group: "series5", payloadBytes: 40 * 1024 },
      { group: "urls", payloadBytes: 1200 * 1024 },
      { group: "quality", payloadBytes: 40 * 1024 },
      { group: "filtered_rollups", payloadBytes: 1200 * 1024 },
      { group: "transport", payloadBytes: 40 * 1024 },
      { group: "asset_urls", payloadBytes: 900 * 1024 },
    ]);
    expect(largeSparseBundle.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const largeSparseSource = fakeSource(largeSparseBundle);
    const largeSparseRead = await readSummaryProjection(largeSparseSource, manifestFile(largeSparseBundle), clusteredSpec);
    expect(largeSparseRead.whole).toBe(false);
    expect(dataRanges(largeSparseSource.net, largeSparseBundle)).toHaveLength(4);

    // ~6 MiB bundle with 4 wanted sections separated by 200/250/300 KiB gaps (<= 8% per gap, <= 15% total extra):
    // collapses from 4 data ranges to 1 while staying ranged and exact.
    const largeModerateBundle = buildMultiGap([
      { group: "ins_source", payloadBytes: 400 * 1024 },
      { group: "value", payloadBytes: 200 * 1024 },
      { group: "series5", payloadBytes: 400 * 1024 },
      { group: "urls", payloadBytes: 250 * 1024 },
      { group: "quality", payloadBytes: 400 * 1024 },
      { group: "filtered_rollups", payloadBytes: 300 * 1024 },
      { group: "transport", payloadBytes: 400 * 1024 },
      { group: "asset_urls", payloadBytes: 3800 * 1024 },
    ]);
    expect(largeModerateBundle.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const largeModerateSource = fakeSource(largeModerateBundle);
    const largeModerateRead = await readSummaryProjection(largeModerateSource, manifestFile(largeModerateBundle), clusteredSpec);
    expect(largeModerateRead.whole).toBe(false);
    expect(dataRanges(largeModerateSource.net, largeModerateBundle)).toHaveLength(1);
    expect(largeModerateRead.downloadedBytes).toBeLessThanOrEqual(largeModerateBundle.byteLength * 0.6);
    expect(await groupRows(largeModerateRead.parts, clusteredSpec, ["bundle", "requests"]))
      .toEqual(await groupRows([largeModerateBundle], clusteredSpec, ["bundle", "requests"]));

    // ~6 MiB bundle with two moderate gaps (200/250 KiB) and one wide gap (900 KiB > 8%):
    // merges the moderate gaps to 2 data ranges without bridging the wide gap.
    const largeMixedGapBundle = buildMultiGap([
      { group: "ins_source", payloadBytes: 400 * 1024 },
      { group: "value", payloadBytes: 200 * 1024 },
      { group: "series5", payloadBytes: 400 * 1024 },
      { group: "urls", payloadBytes: 900 * 1024 },
      { group: "quality", payloadBytes: 400 * 1024 },
      { group: "filtered_rollups", payloadBytes: 250 * 1024 },
      { group: "transport", payloadBytes: 400 * 1024 },
      { group: "asset_urls", payloadBytes: 3200 * 1024 },
    ]);
    expect(largeMixedGapBundle.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const largeMixedSource = fakeSource(largeMixedGapBundle);
    const largeMixedRead = await readSummaryProjection(largeMixedSource, manifestFile(largeMixedGapBundle), clusteredSpec);
    expect(largeMixedRead.whole).toBe(false);
    expect(dataRanges(largeMixedSource.net, largeMixedGapBundle)).toHaveLength(2);
    expect(largeMixedRead.downloadedBytes).toBeLessThanOrEqual(largeMixedGapBundle.byteLength * 0.6);
    expect(await groupRows(largeMixedRead.parts, clusteredSpec, ["bundle", "requests"]))
      .toEqual(await groupRows([largeMixedGapBundle], clusteredSpec, ["bundle", "requests"]));
  });

  it("counts the Parquet footer once across multi-column-set plans instead of forcing whole-file fallback", async () => {
    const groups = ["field_totals", "ins_source", "series5", "shield_routes", "dims", "urls", "ins_url", "sessions"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
        { key: "pad_meta", value: "m".repeat(160 * 1024) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: groups.map(() => "") },
        { name: "value", type: "STRING", data: groups.map(() => "") },
        { name: "truncated", type: "BOOLEAN", data: groups.map(() => false) },
        { name: "c0", type: "STRING", data: groups.map((g) => (g === "sessions" ? "s".repeat(1100 * 1024) : "a")) },
        { name: "c1", type: "STRING", data: groups.map(() => "b".repeat(8 * 1024)) },
        { name: "c2", type: "STRING", data: groups.map(() => "c".repeat(8 * 1024)) },
        { name: "c3", type: "STRING", data: groups.map(() => "d".repeat(8 * 1024)) },
        { name: "c4", type: "STRING", data: groups.map(() => "e".repeat(8 * 1024)) },
        { name: "c5", type: "STRING", data: groups.map(() => "f".repeat(8 * 1024)) },
        { name: "c6", type: "STRING", data: groups.map(() => "g".repeat(8 * 1024)) },
      ],
    });
    const footerLen = metaOf(bundle).metadata_length;
    const spec = defineSummarySpec({
      groups: groups.slice(0, 7),
      columns: ["c0", "c1", "c2", "c3", "c4", "c5", "c6"],
      only: {
        c0: ["field_totals"],
        c1: ["ins_source"],
        c2: ["series5"],
        c3: ["shield_routes"],
        c4: ["dims"],
        c5: ["urls"],
        c6: ["ins_url"],
      },
      wholeBelowBytes: 512 * 1024,
    });
    // Sanity check: 7x footer overhead would exceed 60% of file, while 1x footer stays well under 60%.
    expect(7 * (footerLen + 12)).toBeGreaterThan(bundle.byteLength * 0.6);
    expect(footerLen + 12).toBeLessThan(bundle.byteLength * 0.15);

    const source = fakeSource(bundle);
    const read = await readSummaryProjection(source, manifestFile(bundle), spec);
    expect(read.whole).toBe(false);
    expect(read.parts).toHaveLength(7);
    expect(dataRanges(source.net, bundle)).toHaveLength(1);
    expect(read.downloadedBytes).toBeLessThan(bundle.byteLength * 0.6);
    const projected = await readSummaryColumns(read.parts, ["bundle", "c1"], true, spec);
    const whole = await readSummaryColumns([bundle], ["bundle", "c1"], true, spec);
    expect(projected).toEqual(whole);
  });

  it("reads hour bundles up to 256 KiB whole in one request and projects larger bundles", async () => {
    expect(summaryProjectionLimits.wholeBelowBytes).toBe(256 * 1024);
    const source = fakeSource(layoutBytes);
    const smallHourBundle = { ...manifestFile(layoutBytes), size: 200_000 };
    const read = await readSummaryProjection(source, smallHourBundle, FIELDS);
    expect(read.whole).toBe(true);
    expect(source.net.whole).toEqual([KEY]);
    expect(source.net.ranges).toEqual([]);

    const mediumSource = fakeSource(layoutBytes);
    const mediumHourBundle = { ...manifestFile(layoutBytes), size: 800_000 };
    await expect(readSummaryProjection(mediumSource, mediumHourBundle, FIELDS)).rejects.toThrow();
    expect(mediumSource.net.whole).toEqual([]);
    expect(mediumSource.net.ranges.length).toBeGreaterThan(0);
  });

  it("projects bundles above a spec's own wholeBelowBytes limit while keeping global 256 KiB default", async () => {
    const insightsLikeSpec = defineSummarySpec({
      groups: ["overview", "time_series"],
      columns: ["requests"],
      wholeBelowBytes: 128,
    });
    const source = fakeSource(layoutBytes);
    const read = await readSummaryProjection(source, manifestFile(layoutBytes), insightsLikeSpec);
    expect(read.whole).toBe(false);
    expect(source.net.whole).toEqual([]);
    expect(dataRanges(source.net, layoutBytes).length).toBeGreaterThan(0);

    const defaultSource = fakeSource(layoutBytes);
    const wholeRead = await readSummaryProjection(defaultSource, { ...manifestFile(layoutBytes), size: 200_000 }, HEAD);
    expect(wholeRead.whole).toBe(true);
    expect(defaultSource.net.ranges).toEqual([]);
  });

  it("caches plan.kind === whole under spec-agnostic wholeDerivedId and reuses it across specs while source.hasFile remains false", async () => {
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: 0.6 });
    const source = fakeSource(layoutBytes);
    const file = manifestFile(layoutBytes);
    const wideSpec = defineSummarySpec({
      groups: ["overview", "field_totals", "all_fields", "dims", "series5", "urls", "value", "dim_totals"],
      columns: ["count", "requests", "errors", "resp_bytes_sum", "elapsed_count", "elapsed_hist"],
    });
    const first = await readSummaryProjection(source, file, wideSpec);
    expect(first.whole).toBe(true);
    expect(await source.hasFile(KEY)).toBe(false);
    await new Promise((r) => setTimeout(r, 0));

    source.net.ranges.length = 0;
    source.net.whole.length = 0;
    expect(await hasSummaryProjection(source, file, HEAD)).toBe(true);

    const second = await readSummaryProjection(source, file, HEAD);
    expect(second).toMatchObject({ whole: true, cached: true, downloadedBytes: 0 });
    expect(new Uint8Array(second.parts[0])).toEqual(new Uint8Array(layoutBytes));
    expect(source.net.ranges).toEqual([]);
    expect(source.net.whole).toEqual([]);
    expect(await source.hasFile(KEY)).toBe(false);
  });

  it("reuses wholeDerivedId when a higher wholeBelowBytes spec or non-range source calls hasSummaryProjection and readSummaryProjection", async () => {
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{
        key: "flp_summary_layout",
        value: JSON.stringify({ v: 1, rg: [["overview"], ["dims"], ["series5"]] }),
      }],
      columnData: [
        { name: "bundle", type: "STRING", data: ["overview", "dims", "series5"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(0), new Date(0), new Date(0)] },
        { name: "field", type: "STRING", data: ["", "", ""] },
        { name: "value", type: "STRING", data: ["", "", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(1), BigInt(2), BigInt(3)] },
        { name: "payload", type: "STRING", data: ["a".repeat(400 * 1024), "b".repeat(400 * 1024), "c".repeat(400 * 1024)] },
      ],
    });
    expect(bundle.byteLength).toBeGreaterThan(512 * 1024);
    expect(bundle.byteLength).toBeLessThan(3.5 * 1024 * 1024);

    const specA = defineSummarySpec({
      groups: ["overview", "dims", "series5"],
      columns: ["requests", "payload"],
      wholeBelowBytes: 512 * 1024,
    });
    const specB = defineSummarySpec({
      groups: ["overview"],
      columns: ["requests"],
      wholeBelowBytes: 3.5 * 1024 * 1024,
    });

    const source = fakeSource(bundle);
    const file = manifestFile(bundle);
    const first = await readSummaryProjection(source, file, specA);
    expect(first.whole).toBe(true);
    expect(source.net.whole).toEqual([]);
    expect(await source.hasFile(KEY)).toBe(false);
    await new Promise((r) => setTimeout(r, 0));

    source.net.ranges.length = 0;
    source.net.whole.length = 0;
    expect(await hasSummaryProjection(source, file, specB)).toBe(true);
    const second = await readSummaryProjection(source, file, specB);
    expect(second).toMatchObject({ whole: true, cached: true, downloadedBytes: 0 });
    expect(new Uint8Array(second.parts[0])).toEqual(new Uint8Array(bundle));
    expect(source.net.ranges).toEqual([]);
    expect(source.net.whole).toEqual([]);
    expect(await source.hasFile(KEY)).toBe(false);

    const noRangeSource: SummaryProjectionSource = {
      cacheScope: source.cacheScope,
      fetchFile: source.fetchFile,
      hasFile: source.hasFile,
      readDerivedFile: source.readDerivedFile,
    };
    expect(await hasSummaryProjection(noRangeSource, file, specB)).toBe(true);
    const third = await readSummaryProjection(noRangeSource, file, specB);
    expect(third).toMatchObject({ whole: true, cached: true, downloadedBytes: 0 });
    expect(new Uint8Array(third.parts[0])).toEqual(new Uint8Array(bundle));
    expect(source.net.whole).toEqual([]);
    expect(await source.hasFile(KEY)).toBe(false);
  });

  it("falls back to whole-file fetch when coalesced summary wire ranges exceed wholeAboveShare", async () => {
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: 0.6 });
    const source = fakeSource(layoutBytes);
    const wideSpec = defineSummarySpec({
      groups: ["overview", "field_totals", "all_fields", "dims", "series5", "urls", "value", "dim_totals"],
      columns: ["count", "requests", "errors", "resp_bytes_sum", "elapsed_count", "elapsed_hist"],
    });
    const read = await readSummaryProjection(source, manifestFile(layoutBytes), wideSpec);
    expect(read.whole).toBe(true);
    expect(source.net.whole).toEqual([]);
    expect(read.downloadedBytes).toBe(layoutBytes.byteLength);
    // Only the footer probe and remaining prefix before it were fetched (zero re-downloaded bytes).
    expect(dataRanges(source.net, layoutBytes).every(([s]) => s === 0)).toBe(true);
    expect(new Uint8Array(read.parts[0])).toEqual(new Uint8Array(layoutBytes));
  });

  it("bounds concurrent whole-file summary bundle downloads through the summary fetch lane", async () => {
    let active = 0;
    let peak = 0;
    const base = fakeSource(layoutBytes);
    const source = {
      ...base,
      fetchFile: async () => {
        active++;
        peak = Math.max(peak, active);
        await new Promise((resolve) => setTimeout(resolve, 10));
        active--;
        return { bytes: layoutBytes.slice(0), cached: false };
      },
    };
    const files = Array.from({ length: 36 }, (_, i) => ({
      ...manifestFile(layoutBytes),
      key: `processed/summary_bundle/request/sha256=bundle-${i}.parquet`,
      size: 200_000,
    }));
    const results = await Promise.all(files.map((file) => readSummaryProjection(source, file, FIELDS)));
    expect(results).toHaveLength(36);
    expect(results.every((r) => r.whole)).toBe(true);
    expect(peak).toBeLessThanOrEqual(16);
    expect(peak).toBeGreaterThan(1);
  });

  it("checks hasFile and derived caches concurrently before starting footer range reads", async () => {
    anySize();
    const base = fakeSource(layoutBytes);
    let releaseHasFile!: (value: boolean) => void;
    let derivedReadsWhileHasFilePending = 0;
    let hasFileSettled = false;
    const concurrentSource: typeof base = {
      ...base,
      hasFile: () =>
        new Promise<boolean>((resolve) => {
          releaseHasFile = (value) => {
            hasFileSettled = true;
            resolve(value);
          };
        }),
      readDerivedFile: async (key: string, identity: string) => {
        if (!hasFileSettled) derivedReadsWhileHasFilePending += 1;
        return base.readDerivedFile(key, identity);
      },
    };
    const pending = readSummaryProjection(concurrentSource, manifestFile(layoutBytes), HEAD);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(derivedReadsWhileHasFilePending).toBeGreaterThanOrEqual(1);
    releaseHasFile(false);
    const read = await pending;
    expect(read.whole).toBe(false);
  });
});

describe("summaryLayout", () => {
  const meta = (value: string | undefined, rowGroups = 2) => ({
    key_value_metadata: value === undefined ? [] : [{ key: "flp_summary_layout", value }],
    row_groups: Array.from({ length: rowGroups }, () => ({})),
  });

  it("reads the groups of each row group, and treats anything else as one row group of every group", () => {
    expect(summaryLayout(meta(JSON.stringify({ v: 1, rg: [["overview"], ["dims", "x"]] }))))
      .toEqual([new Set(["overview"]), new Set(["dims", "x"])]);
    for (const bad of [undefined, "nope", "{}", JSON.stringify({ v: 2, rg: [["a"], ["b"]] }),
      JSON.stringify({ v: 1, rg: [["a"]] }), JSON.stringify({ v: 1, rg: [["a"], [1]] })]) {
      expect(summaryLayout(meta(bad))).toBeNull();
    }
  });
});

describe("shared Parquet footer cache", () => {
  it("reuses a footer persisted by readSummaryProjection inside projectedReader without another tail fetch", async () => {
    anySize();
    const source = fakeSource(layoutBytes);
    const file = manifestFile(layoutBytes);
    await readSummaryProjection(source, file, HEAD);
    const footerStart = layoutBytes.byteLength - metaOf(layoutBytes).metadata_length - 8;
    const before = source.net.ranges.filter(([, end]) => end === layoutBytes.byteLength && end > footerStart).length;
    expect(before).toBe(1);

    const project = projectedReader(source, ["bundle", "requests"]);
    await project(file);
    const after = source.net.ranges.filter(([, end]) => end === layoutBytes.byteLength && end > footerStart).length;
    expect(after).toBe(1);
  });

  it("shares in-memory footer cache and coalesces in-flight footer probes with projectedReader for strong-ETag files while writes stall", async () => {
    anySize();
    const file = { ...manifestFile(layoutBytes), etag: '"shared-sf"' };
    const footerStart = layoutBytes.byteLength - metaOf(layoutBytes).metadata_length - 8;

    let footerRangeCalls = 0;
    let releaseFooter!: () => void;
    const footerGate = new Promise<void>((resolve) => {
      releaseFooter = resolve;
    });
    const stalledWrites: Array<Promise<void>> = [];
    const src: SummaryProjectionSource & { fetchRange: NonNullable<SummaryProjectionSource["fetchRange"]> } = {
      cacheScope: "shared-sf-scope",
      fetchFile: async () => ({ bytes: layoutBytes.slice(0), cached: false }),
      hasFile: async () => false,
      fetchRange: async (_file, start, end, signal) => {
        if (end === layoutBytes.byteLength && end > footerStart) {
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
        return layoutBytes.slice(start, end);
      },
      readDerivedFile: async () => null,
      writeDerivedFile: () => {
        const neverSettled = new Promise<void>(() => {});
        stalledWrites.push(neverSettled);
        return neverSettled;
      },
    };

    const ctrlA = new AbortController();
    const ctrlB = new AbortController();
    const pSummary = readSummaryProjection(src, file, HEAD, ctrlA.signal);
    const pProj = projectedReader(src, ["bundle", "requests"], ctrlB.signal)(file);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(footerRangeCalls).toBe(1);

    ctrlA.abort(new Error("summary-cancelled"));
    await expect(pSummary).rejects.toThrow("summary-cancelled");
    releaseFooter();
    const projRead = await pProj;
    expect(projRead.bytes).toBeGreaterThan(0);
    expect(footerRangeCalls).toBe(1);
    expect(stalledWrites).toHaveLength(1);

    // Subsequent readSummaryProjection reuses the in-memory footer populated by projectedReader.
    const sumAfterProj = await readSummaryProjection(src, file, HEAD);
    expect(sumAfterProj.whole).toBe(false);
    expect(footerRangeCalls).toBe(1);

    // Warm from readSummaryProjection first, then verify projectedReader hits the same in-memory footer.
    resetSharedFooterCache();
    resetSummaryProjectionRangeCache();
    footerRangeCalls = 0;
    await readSummaryProjection(src, file, HEAD);
    expect(footerRangeCalls).toBe(1);
    const projAfterSum = await projectedReader(src, ["bundle", "requests"])(file);
    expect(projAfterSum.bytes).toBeGreaterThan(0);
    expect(footerRangeCalls).toBe(1);
  });
});

describe("summary footer probe sizing", () => {
  it("uses SMALL_FOOTER_PROBE_BYTES for loose summary= files between 300 KiB and 1 MiB while keeping FOOTER_PROBE_BYTES for summary_bundle/", async () => {
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 128, wholeAboveShare: 0.6 });
    const fakeSized = (key: string, targetSize: number) => {
      const probeSizes: number[] = [];
      const pad = new ArrayBuffer(targetSize);
      const src: SummaryProjectionSource = {
        cacheScope: `probe:${key}`,
        fetchFile: async () => ({ bytes: layoutBytes, cached: false }),
        fetchRange: async (_file, start, end) => {
          probeSizes.push(end - start);
          if (end === targetSize && start >= targetSize - layoutBytes.byteLength) {
            return layoutBytes.slice(layoutBytes.byteLength - (end - start));
          }
          return pad.slice(start, end);
        },
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      return { src, probeSizes };
    };
    const size = 400 * 1024;
    const looseKey = "processed/summary/request/year=2027/month=01/day=15/hour=08/summary=1800000000-1800000060-p1-n1.parquet";
    const loose = fakeSized(looseKey, size);
    await readSummaryProjection(loose.src, { ...manifestFile(layoutBytes), key: looseKey, size }, HEAD).catch(() => {});
    expect(loose.probeSizes[0]).toBe(SMALL_FOOTER_PROBE_BYTES);

    const bundleKey = "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h0000000000000001.parquet";
    const bundled = fakeSized(bundleKey, size);
    await readSummaryProjection(bundled.src, { ...manifestFile(layoutBytes), key: bundleKey, size }, HEAD).catch(() => {});
    expect(bundled.probeSizes[0]).toBe(FOOTER_PROBE_BYTES);
  });
});

describe("readSummaryColumns binaryColumns", () => {
  it("decodes text columns as UTF-8 and binaryColumns as raw bytes in a single readColumns pass", async () => {
    const spec = defineSummarySpec({
      groups: ["overview", "dims", "dim_totals"],
      columns: ["requests", "ip_sketch"],
      only: { ip_sketch: ["overview"] },
    });
    const textCols = ["bundle", "field", "value", "requests"];
    const binaryCols = ["ip_sketch"];
    const [expectedText, expectedBinary] = await Promise.all([
      readSummaryColumns([layoutBytes], textCols, true, spec),
      readSummaryColumns([layoutBytes], binaryCols, false, spec),
    ]);
    const spy = vi.spyOn(parquetMod, "readColumns");
    try {
      const combined = await readSummaryColumns(
        [layoutBytes],
        [...textCols, ...binaryCols],
        true,
        spec,
        undefined,
        new Set(binaryCols),
      );
      expect(combined.rows).toBe(expectedText.rows);
      expect(spy).toHaveBeenCalledTimes(2);
      for (const call of spy.mock.calls) {
        expect(call[3]?.binaryColumns).toEqual(new Set(binaryCols));
      }
      for (const name of textCols) {
        expect(combined.columns.get(name)).toEqual(expectedText.columns.get(name));
      }
      expect(combined.columns.get("ip_sketch")).toEqual(expectedBinary.columns.get("ip_sketch"));
      const sketches = Array.from(combined.columns.get("ip_sketch") ?? []).filter((v) => v != null);
      expect(sketches.length).toBeGreaterThan(0);
      expect(sketches.every((v) => v instanceof Uint8Array)).toBe(true);
      const bundles = Array.from(combined.columns.get("bundle") ?? []).filter((v) => v != null);
      expect(bundles.length).toBeGreaterThan(0);
      expect(bundles.every((v) => typeof v === "string")).toBe(true);
    } finally {
      spy.mockRestore();
    }

    const wholeSpy = vi.spyOn(parquetMod, "readColumns");
    try {
      const expectedWholeText = await readSummaryColumns([legacyBytes], textCols, true);
      const expectedWholeBinary = await readSummaryColumns([legacyBytes], binaryCols, false);
      wholeSpy.mockClear();
      const combinedWhole = await readSummaryColumns(
        [legacyBytes],
        [...textCols, ...binaryCols],
        true,
        undefined,
        undefined,
        new Set(binaryCols),
      );
      expect(wholeSpy).toHaveBeenCalledTimes(1);
      for (const name of textCols) {
        expect(combinedWhole.columns.get(name)).toEqual(expectedWholeText.columns.get(name));
      }
      expect(combinedWhole.columns.get("ip_sketch")).toEqual(expectedWholeBinary.columns.get("ip_sketch"));
    } finally {
      wholeSpy.mockRestore();
    }
  });
});

describe("summary byte-range LRU cache", () => {
  const HEAD_PLUS = defineSummarySpec({
    groups: ["overview", "time_series", "dims", "dim_totals"],
    columns: ["requests", "count"],
  });
  const totalBytes = (ranges: [number, number][]) => ranges.reduce((sum, [s, e]) => sum + (e - s), 0);
  const uncachedSource = (bytes: ArrayBuffer, cacheScope: string) => {
    const net = { ranges: [] as [number, number][] };
    const src: SummaryProjectionSource = {
      cacheScope,
      fetchFile: async () => ({ bytes: bytes.slice(0), cached: false }),
      fetchRange: async (_file, start, end) => {
        net.ranges.push([start, end]);
        return bytes.slice(start, end);
      },
      readDerivedFile: async () => null,
      writeDerivedFile: async () => {},
    };
    return { net, src };
  };

  it("reuses overlapping byte ranges across specs for strong-ETag files (full hit and partial stitch)", async () => {
    anySize();
    const file = { ...manifestFile(layoutBytes), etag: '"v1"' };
    const cols = ["bundle", "bucket", "field", "value", "truncated", "requests"];

    const full = uncachedSource(layoutBytes, "range-lru-full");
    await readSummaryProjection(full.src, file, HEAD_PLUS);
    full.net.ranges.length = 0;
    const hit = await readSummaryProjection(full.src, file, HEAD);
    expect(hit).toMatchObject({ whole: false, cached: true, downloadedBytes: 0 });
    expect(dataRanges(full.net, layoutBytes)).toEqual([]);
    expect(await groupRows(hit.parts, HEAD, cols)).toEqual(await groupRows([layoutBytes], HEAD, cols));

    resetSummaryProjectionRangeCache();
    const baseline = uncachedSource(layoutBytes, "range-lru-baseline");
    await readSummaryProjection(baseline.src, file, HEAD_PLUS);
    const baselineDataBytes = totalBytes(dataRanges(baseline.net, layoutBytes));

    resetSummaryProjectionRangeCache();
    const partial = uncachedSource(layoutBytes, "range-lru-partial");
    await readSummaryProjection(partial.src, file, HEAD);
    partial.net.ranges.length = 0;
    const stitched = await readSummaryProjection(partial.src, file, HEAD_PLUS);
    const stitchedDataBytes = totalBytes(dataRanges(partial.net, layoutBytes));
    expect(stitched.whole).toBe(false);
    expect(stitchedDataBytes).toBeLessThan(baselineDataBytes);
    expect(await groupRows(stitched.parts, HEAD_PLUS, [...cols, "count"]))
      .toEqual(await groupRows([layoutBytes], HEAD_PLUS, [...cols, "count"]));
  });

  it("isolates entries by ETag and cacheScope and bypasses the cache without a strong ETag", async () => {
    anySize();
    const base = manifestFile(layoutBytes);
    const v1 = uncachedSource(layoutBytes, "range-lru-iso");
    await readSummaryProjection(v1.src, { ...base, etag: '"v1"' }, HEAD);
    v1.net.ranges.length = 0;
    const v2Read = await readSummaryProjection(v1.src, { ...base, etag: '"v2"' }, HEAD);
    expect(v2Read.downloadedBytes).toBeGreaterThan(0);
    expect(dataRanges(v1.net, layoutBytes).length).toBeGreaterThan(0);

    const otherScope = uncachedSource(layoutBytes, "range-lru-other");
    const scopedRead = await readSummaryProjection(otherScope.src, { ...base, etag: '"v1"' }, HEAD);
    expect(scopedRead.downloadedBytes).toBeGreaterThan(0);
    expect(dataRanges(otherScope.net, layoutBytes).length).toBeGreaterThan(0);

    const untagged = uncachedSource(layoutBytes, "range-lru-untagged");
    await readSummaryProjection(untagged.src, base, HEAD_PLUS);
    untagged.net.ranges.length = 0;
    const untaggedRead = await readSummaryProjection(untagged.src, base, HEAD);
    expect(untaggedRead.downloadedBytes).toBeGreaterThan(0);
    expect(dataRanges(untagged.net, layoutBytes).length).toBeGreaterThan(0);
  });

  it("enforces the bounded >16 MiB LRU cap and clears on store meta epoch bump", async () => {
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: 0 });
    expect(MAX_SUMMARY_RANGE_CACHE_BYTES).toBeGreaterThan(16 * 1024 * 1024);
    expect(MAX_SUMMARY_RANGE_CACHE_BYTES).toBe(64 * 1024 * 1024);
    const size = 4 * 1024 * 1024;
    const tailLen = FOOTER_PROBE_BYTES;
    const tailStart = size - tailLen;
    const slotCount = Math.floor(MAX_SUMMARY_RANGE_CACHE_BYTES / tailStart);
    const footerSliceLen = metaOf(layoutBytes).metadata_length + 8;
    const tailBuf = new Uint8Array(tailLen);
    tailBuf.set(new Uint8Array(layoutBytes, layoutBytes.byteLength - footerSliceLen, footerSliceLen), tailLen - footerSliceLen);
    const ranges: [number, number][] = [];
    const src: SummaryProjectionSource = {
      cacheScope: "range-lru-cap",
      fetchFile: async () => ({ bytes: new ArrayBuffer(size), cached: false }),
      fetchRange: async (_file, start, end) => {
        ranges.push([start, end]);
        return start >= tailStart
          ? tailBuf.slice(start - tailStart, end - tailStart).buffer
          : new ArrayBuffer(end - start);
      },
      readDerivedFile: async () => null,
      writeDerivedFile: async () => {},
    };
    const fileFor = (rev: string): ManifestFile => ({ ...manifestFile(layoutBytes), size, etag: `"${rev}"` });
    for (let i = 1; i <= slotCount; i++) {
      await readSummaryProjection(src, fileFor(`r${i}`), HEAD);
    }
    ranges.length = 0;
    const r1Touch = await readSummaryProjection(src, fileFor("r1"), HEAD);
    expect(r1Touch.downloadedBytes).toBe(0);
    expect(ranges).toEqual([]);

    await readSummaryProjection(src, fileFor(`r${slotCount + 1}`), HEAD);
    ranges.length = 0;
    const r1Kept = await readSummaryProjection(src, fileFor("r1"), HEAD);
    expect(r1Kept.downloadedBytes).toBe(0);
    expect(ranges).toEqual([]);

    const r2Evicted = await readSummaryProjection(src, fileFor("r2"), HEAD);
    expect(r2Evicted.downloadedBytes).toBe(size - tailLen);
    expect(ranges.length).toBeGreaterThan(0);

    bumpStoreMetaEpoch();
    ranges.length = 0;
    const r1AfterEpoch = await readSummaryProjection(src, fileFor("r1"), HEAD);
    expect(r1AfterEpoch.downloadedBytes).toBe(size);
    expect(ranges.length).toBeGreaterThan(0);
  });

  it("keeps cached ranges on abort and evicts them on non-abort range errors", async () => {
    anySize();
    const file = { ...manifestFile(layoutBytes), etag: '"v1"' };
    let mode: "ok" | "abort" | "fail" = "ok";
    const controller = new AbortController();
    const ranges: [number, number][] = [];
    const src: SummaryProjectionSource = {
      cacheScope: "range-lru-errors",
      fetchFile: async () => ({ bytes: layoutBytes.slice(0), cached: false }),
      fetchRange: async (_file, start, end) => {
        if (mode === "abort") {
          controller.abort();
          throw new DOMException("Aborted", "AbortError");
        }
        if (mode === "fail") {
          throw new Error("Precondition Failed");
        }
        ranges.push([start, end]);
        return layoutBytes.slice(start, end);
      },
      readDerivedFile: async () => null,
      writeDerivedFile: async () => {},
    };
    await readSummaryProjection(src, file, HEAD);

    mode = "abort";
    await expect(readSummaryProjection(src, file, HEAD_PLUS, controller.signal)).rejects.toThrow();
    mode = "ok";
    ranges.length = 0;
    const afterAbort = await readSummaryProjection(src, file, HEAD);
    expect(afterAbort.downloadedBytes).toBe(0);
    expect(ranges).toEqual([]);

    mode = "fail";
    await expect(readSummaryProjection(src, file, HEAD_PLUS)).rejects.toThrow("Precondition Failed");
    mode = "ok";
    ranges.length = 0;
    const afterFail = await readSummaryProjection(src, file, HEAD);
    expect(afterFail.downloadedBytes).toBeGreaterThan(0);
    expect(ranges.length).toBeGreaterThan(0);
  });

  it("lets a spec raise wholeBelowBytes above the 256 KiB default while honoring explicit test overrides", async () => {
    const twoMiBSpec = defineSummarySpec({
      groups: ["overview", "time_series"],
      columns: ["requests"],
      wholeBelowBytes: 2 * 1024 * 1024,
    });
    const mediumSource = fakeSource(layoutBytes);
    const mediumBundle = { ...manifestFile(layoutBytes), size: 1_500_000 };
    const mediumRead = await readSummaryProjection(mediumSource, mediumBundle, twoMiBSpec);
    expect(mediumRead.whole).toBe(true);
    expect(mediumSource.net.whole).toEqual([KEY]);
    expect(mediumSource.net.ranges).toEqual([]);

    const largeSource = fakeSource(layoutBytes);
    const largeBundle = { ...manifestFile(layoutBytes), size: 3 * 1024 * 1024 };
    await expect(readSummaryProjection(largeSource, largeBundle, twoMiBSpec)).rejects.toThrow();
    expect(largeSource.net.whole).toEqual([]);
    expect(largeSource.net.ranges).toEqual([
      [largeBundle.size - 256 * 1024, largeBundle.size],
    ]);

    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: 0.6 });
    const overrideSource = fakeSource(layoutBytes);
    const overrideRead = await readSummaryProjection(overrideSource, manifestFile(layoutBytes), twoMiBSpec);
    expect(overrideRead.whole).toBe(false);
    expect(overrideSource.net.whole).toEqual([]);
    expect(overrideSource.net.ranges.length).toBeGreaterThan(0);
  });
});

describe("requiredGroups footer pre-check", () => {
  const buildLayoutBundle = (groups: readonly string[] | null, payloadBytes = 400 * 1024) => {
    const names = [...(groups ?? ["overview", "dims"])];
    return parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: groups
        ? [{ key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: names.map((g) => [g]) }) }]
        : [],
      columnData: [
        { name: "bundle", type: "STRING", data: names },
        { name: "bucket", type: "TIMESTAMP", data: names.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: names.map(() => "") },
        { name: "value", type: "STRING", data: names.map(() => "") },
        { name: "truncated", type: "BOOLEAN", data: names.map(() => false) },
        { name: "requests", type: "INT64", data: names.map((_, i) => BigInt(i + 1)) },
        { name: "payload", type: "STRING", data: names.map((_, i) => (i === 0 || i === names.length - 1 ? "p".repeat(payloadBytes) : "q")) },
      ],
    });
  };

  function trackedSource(key: string, bytes: ArrayBuffer) {
    const net = { whole: [] as string[], ranges: [] as [number, number][] };
    const writes: { key: string; identity: string; meta: string }[] = [];
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const source: SummaryProjectionSource = {
      cacheScope: `req-groups:${key}`,
      async fetchFile(k) {
        net.whole.push(k);
        return { bytes: bytes.slice(0), cached: false };
      },
      async hasFile() {
        return false;
      },
      async fetchRange(_file, start, end) {
        net.ranges.push([start, end]);
        return bytes.slice(start, end);
      },
      async readDerivedFile(k, identity) {
        const hit = derived.get(`${k}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      async writeDerivedFile(k, identity, data, meta) {
        writes.push({ key: k, identity, meta });
        derived.set(`${k}|${identity}`, { bytes: data.slice(0), meta });
      },
    };
    return { net, writes, source };
  }

  it("exposes requiredGroups as a ReadonlySet and isolates spec.id from specs with or without fields", () => {
    const base = defineSummarySpec({ groups: ["filtered_sec", "dim_totals"], columns: ["requests"] });
    const req = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      requiredGroups: ["filtered_sec", "filtered_sec"],
    });
    const otherReq = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      requiredGroups: ["other_group"],
    });
    const withFields = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      fields: { dim_totals: ["status:req_header_size"] },
    });
    const withFieldsAndReq = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      fields: { dim_totals: ["status:req_header_size"] },
      requiredGroups: ["filtered_sec"],
    });
    expect(base.requiredGroups).toBeUndefined();
    expect(req.requiredGroups).toEqual(new Set(["filtered_sec"]));
    expect(new Set([base.id, req.id, otherReq.id, withFields.id, withFieldsAndReq.id]).size).toBe(5);
  });

  it("rejects pre-R4 hour and day bundles missing a required group after reading only the footer", async () => {
    anySize();
    const spec = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      requiredGroups: ["filtered_sec"],
    });
    const preR4 = buildLayoutBundle(["overview", "dims", "dim_totals"]);
    for (const bundleKey of [
      "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=08-c9-n9-h0.parquet",
      "processed/summary_day_bundle/request/year=2027/month=01/day=15/day_bundle=15-c9-n9-d0.parquet",
    ]) {
      const { net, writes, source } = trackedSource(bundleKey, preR4);
      const file: ManifestFile = {
        ...manifestFile(preR4),
        key: bundleKey,
        size: preR4.byteLength,
      };
      const read = await readSummaryProjection(source, file, spec);
      expect(read).toEqual({ parts: [], whole: false, cached: false, downloadedBytes: 0 });
      expect(net.whole).toEqual([]);
      expect(dataRanges(net, preR4)).toEqual([]);
      expect(writes.filter((w) => w.identity.includes("summary-proj-v2") || w.identity.includes("summary-whole-v2"))).toEqual([]);
      expect(await hasSummaryProjection(source, file, spec)).toBe(false);
    }
  });

  it("falls through normally for legacy bundles without flp_summary_layout", async () => {
    anySize();
    const spec = defineSummarySpec({
      groups: ["overview", "filtered_sec"],
      columns: ["requests"],
      requiredGroups: ["filtered_sec"],
    });
    const legacy = buildLayoutBundle(null);
    const { net, source } = trackedSource("legacy-no-layout", legacy);
    const read = await readSummaryProjection(source, manifestFile(legacy), spec);
    expect(read.parts).toHaveLength(1);
    expect(dataRanges(net, legacy).length).toBeGreaterThan(0);
  });

  it("reads R4 bundles that include the required group in flp_summary_layout", async () => {
    anySize();
    const spec = defineSummarySpec({
      groups: ["filtered_sec", "dim_totals"],
      columns: ["requests"],
      requiredGroups: ["filtered_sec"],
    });
    const r4 = buildLayoutBundle(["overview", "filtered_sec", "dim_totals"]);
    const { net, source } = trackedSource("r4-has-filtered-sec", r4);
    const read = await readSummaryProjection(source, manifestFile(r4), spec);
    expect(read.whole).toBe(false);
    expect(read.parts).toHaveLength(1);
    expect(dataRanges(net, r4).length).toBeGreaterThan(0);
    expect(await groupRows(read.parts, spec, ["bundle", "requests"]))
      .toEqual(await groupRows([r4], spec, ["bundle", "requests"]));
  });
});

describe("R26 summary projection optimizations", () => {
  it("persists and reuses isolated ins_source base-column slices across specs and reloads on strong-ETag bundles", async () => {
    const groups = ["overview", "ins_source", "middle_gap", "filtered_net", "filtered_origin", "asset_urls"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{
        key: "flp_summary_layout",
        value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }),
      }],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", "!sampling:unsampled_v2", "", "status:country", "status:overall", ""] },
        { name: "value", type: "STRING", data: ["", "ins_source", "", "US", "", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(10), BigInt(0), BigInt(99), BigInt(7), BigInt(8), BigInt(1)] },
        { name: "payload", type: "STRING", data: ["o".repeat(8 * 1024), "", "m".repeat(1200 * 1024), "n".repeat(120 * 1024), "p".repeat(120 * 1024), "a".repeat(400 * 1024)] },
      ],
    });
    expect(bundle.byteLength).toBeGreaterThan(1024 * 1024);
    const key = "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h0000000000000002.parquet";
    const fileV1: ManifestFile = { ...manifestFile(bundle), key, size: bundle.byteLength, etag: '"r26-v1"' };
    const net = { ranges: [] as [number, number][] };
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const source: SummaryProjectionSource = {
      cacheScope: "r26-ins-source",
      async fetchFile() {
        return { bytes: bundle.slice(0), cached: false };
      },
      async hasFile() {
        return false;
      },
      async fetchRange(_file, start, end) {
        net.ranges.push([start, end]);
        return bundle.slice(start, end);
      },
      async readDerivedFile(k, identity) {
        const hit = derived.get(`${k}|${identity}`);
        return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
      },
      async writeDerivedFile(k, identity, data, meta) {
        derived.set(`${k}|${identity}`, { bytes: data.slice(0), meta });
      },
    };
    const dashSpec = defineSummarySpec({
      groups: ["overview", "ins_source"],
      columns: ["requests"],
      only: { requests: ["overview"] },
    });
    const filteredNetSpec = defineSummarySpec({
      groups: ["filtered_net", "ins_source"],
      columns: ["requests", "payload"],
      only: { requests: ["filtered_net"], payload: ["filtered_net"] },
    });
    const filteredOriginSpec = defineSummarySpec({
      groups: ["filtered_origin", "ins_source"],
      columns: ["requests", "payload"],
      only: { requests: ["filtered_origin"], payload: ["filtered_origin"] },
    });

    // Dashboard warms ins_source in a single contiguous read.
    const dash = await readSummaryProjection(source, fileV1, dashSpec);
    expect(dash.whole).toBe(false);
    expect(dataRanges(net, bundle)).toHaveLength(1);
    await new Promise((resolve) => setTimeout(resolve, 0));

    // Simulate reload: in-memory range LRU is wiped while CacheStorage derived entries remain.
    resetSummaryProjectionRangeCache();
    net.ranges.length = 0;
    const filteredNet = await readSummaryProjection(source, fileV1, filteredNetSpec);
    expect(filteredNet.whole).toBe(false);
    expect(dataRanges(net, bundle)).toHaveLength(1);
    expect(await readSummaryColumns(filteredNet.parts, ["bundle", "field", "value", "requests"], true, filteredNetSpec))
      .toEqual(await readSummaryColumns([bundle], ["bundle", "field", "value", "requests"], true, filteredNetSpec));

    // Cold read on a new ETag must not reuse v1's ins_source and must keep the 1.2 MiB gap split.
    const fileV2: ManifestFile = { ...fileV1, etag: '"r26-v2"' };
    resetSummaryProjectionRangeCache();
    net.ranges.length = 0;
    const coldNet = await readSummaryProjection(source, fileV2, filteredNetSpec);
    expect(coldNet.whole).toBe(false);
    expect(dataRanges(net, bundle)).toHaveLength(2);
    await new Promise((resolve) => setTimeout(resolve, 0));

    // Subsequent filtered spec on v2 after reload reuses the persisted ins_source slice.
    resetSummaryProjectionRangeCache();
    net.ranges.length = 0;
    const originV2 = await readSummaryProjection(source, fileV2, filteredOriginSpec);
    expect(originV2.whole).toBe(false);
    expect(dataRanges(net, bundle)).toHaveLength(1);
    expect(await readSummaryColumns(originV2.parts, ["bundle", "field", "value", "requests"], true, filteredOriginSpec))
      .toEqual(await readSummaryColumns([bundle], ["bundle", "field", "value", "requests"], true, filteredOriginSpec));
  });

  it("coalesces 2 ranges across <= 10% (<= 512 KiB) gap on > 4 MiB bundles without bridging wide gaps", async () => {
    const buildTwoGap = (gapBytes: number, tailBytes: number) => {
      const groups = ["ins_source", "gap", "filtered_net", "asset_urls"];
      return parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: 1,
        kvMetadata: [{
          key: "flp_summary_layout",
          value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }),
        }],
        columnData: [
          { name: "bundle", type: "STRING", data: groups },
          { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
          { name: "field", type: "STRING", data: ["", "", "", ""] },
          { name: "value", type: "STRING", data: ["", "", "", ""] },
          { name: "truncated", type: "BOOLEAN", data: [false, false, false, false] },
          { name: "requests", type: "INT64", data: [BigInt(1), BigInt(2), BigInt(3), BigInt(4)] },
          { name: "payload", type: "STRING", data: ["a".repeat(200 * 1024), "g".repeat(gapBytes), "b".repeat(400 * 1024), "t".repeat(tailBytes)] },
        ],
      });
    };
    const spec = defineSummarySpec({ groups: ["ins_source", "filtered_net"], columns: ["requests", "payload"] });

    // ~4.5 MiB bundle with 380 KiB gap (~8.3% of file size, > old 8% and only 2 ranges).
    const moderate = buildTwoGap(380 * 1024, 3600 * 1024);
    expect(moderate.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const moderateSource = fakeSource(moderate);
    const moderateRead = await readSummaryProjection(moderateSource, manifestFile(moderate), spec);
    expect(moderateRead.whole).toBe(false);
    expect(dataRanges(moderateSource.net, moderate)).toHaveLength(1);
    expect(moderateRead.downloadedBytes).toBeLessThanOrEqual(moderate.byteLength * 0.6);
    expect(await groupRows(moderateRead.parts, spec, ["bundle", "requests"]))
      .toEqual(await groupRows([moderate], spec, ["bundle", "requests"]));

    // ~4.6 MiB bundle with 1.2 MiB gap (~26%): must stay split into 2 ranges.
    const wide = buildTwoGap(1200 * 1024, 2900 * 1024);
    expect(wide.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const wideSource = fakeSource(wide);
    const wideRead = await readSummaryProjection(wideSource, manifestFile(wide), spec);
    expect(wideRead.whole).toBe(false);
    expect(dataRanges(wideSource.net, wide)).toHaveLength(2);
  });

  it("caps hour_bundle= footer probes at FOOTER_PROBE_BYTES while keeping LARGE_FOOTER_PROBE_BYTES for day_bundle=", async () => {
    const size = 5 * 1024 * 1024;
    const probeFor = async (key: string) => {
      const probeSizes: number[] = [];
      const src: SummaryProjectionSource = {
        cacheScope: `r26-probe:${key}`,
        fetchFile: async () => ({ bytes: layoutBytes, cached: false }),
        fetchRange: async (_file, start, end) => {
          probeSizes.push(end - start);
          return layoutBytes.slice(layoutBytes.byteLength - (end - start));
        },
        readDerivedFile: async () => null,
        writeDerivedFile: async () => {},
      };
      await readSummaryProjection(src, { ...manifestFile(layoutBytes), key, size }, HEAD).catch(() => {});
      return probeSizes[0];
    };
    const hourKey = "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h0000000000000001.parquet";
    const dayKey = "processed/summary_day_bundle/request/year=2027/month=01/day=15/day_bundle=15-c1-n1-d0000000000000001.parquet";
    expect(await probeFor(hourKey)).toBe(FOOTER_PROBE_BYTES);
    expect(await probeFor(dayKey)).toBe(LARGE_FOOTER_PROBE_BYTES);
  });

  it("coalesces concurrent in-flight range reads across different specs on the same etag bundle", async () => {
    const groups = ["overview", "dims", "tail_gap"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{
        key: "flp_summary_layout",
        value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }),
      }],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", "country", ""] },
        { name: "value", type: "STRING", data: ["", "US", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(10), BigInt(20), BigInt(30)] },
        { name: "payload", type: "STRING", data: ["a".repeat(64 * 1024), "b".repeat(64 * 1024), "c".repeat(600 * 1024)] },
      ],
    });
    const file: ManifestFile = { ...manifestFile(bundle), size: bundle.byteLength, etag: '"inflight-coalesce-1"' };
    const specWide = defineSummarySpec({ groups: ["overview", "dims"], columns: ["requests", "payload"] });
    const specNarrow = defineSummarySpec({ groups: ["overview"], columns: ["requests", "payload"] });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const ranges: [number, number][] = [];
    const base = fakeSource(bundle);
    const source: SummaryProjectionSource = {
      ...base,
      fetchRange: async (_f, start, end) => {
        ranges.push([start, end]);
        const isData = end !== bundle.byteLength;
        if (isData) {
          if (ranges.filter(([, e]) => e !== bundle.byteLength).length === 1) {
            queueMicrotask(release);
          }
          await gate;
        }
        return bundle.slice(start, end);
      },
    };
    const [wide, narrow] = await Promise.all([
      readSummaryProjection(source, file, specWide),
      readSummaryProjection(source, file, specNarrow),
    ]);
    const footerStart = bundle.byteLength - metaOf(bundle).metadata_length - 8;
    const fetchedData = ranges.filter(([start, end]) => end !== bundle.byteLength && start < footerStart);
    expect(fetchedData).toHaveLength(1);
    expect(wide.downloadedBytes).toBeGreaterThan(0);
    expect(narrow.downloadedBytes).toBe(0);
    expect(await groupRows(wide.parts, specWide, ["bundle", "requests"]))
      .toEqual(await groupRows([bundle], specWide, ["bundle", "requests"]));
    expect(await groupRows(narrow.parts, specNarrow, ["bundle", "requests"]))
      .toEqual(await groupRows([bundle], specNarrow, ["bundle", "requests"]));
  });

  it("keeps a surviving waiter alive when another concurrent waiter aborts, and aborts on cache reset", async () => {
    const groups = ["overview", "dims", "tail_gap"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{
        key: "flp_summary_layout",
        value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }),
      }],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", "country", ""] },
        { name: "value", type: "STRING", data: ["", "US", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(10), BigInt(20), BigInt(30)] },
        { name: "payload", type: "STRING", data: ["a".repeat(64 * 1024), "b".repeat(64 * 1024), "c".repeat(600 * 1024)] },
      ],
    });
    const file: ManifestFile = { ...manifestFile(bundle), size: bundle.byteLength, etag: '"inflight-abort-1"' };
    const specWide = defineSummarySpec({ groups: ["overview", "dims"], columns: ["requests", "payload"] });
    const specNarrow = defineSummarySpec({ groups: ["overview"], columns: ["requests", "payload"] });
    let release!: () => void;
    let enteredData!: () => void;
    const dataEntered = new Promise<void>((resolve) => { enteredData = resolve; });
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const base = fakeSource(bundle);
    const dataFetches: [number, number][] = [];
    const source: SummaryProjectionSource = {
      ...base,
      fetchRange: async (_f, start, end, sig) => {
        if (end !== bundle.byteLength) {
          dataFetches.push([start, end]);
          enteredData();
          await gate;
          sig?.throwIfAborted();
        }
        return bundle.slice(start, end);
      },
    };
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = readSummaryProjection(source, file, specWide, ac1.signal);
    const p2 = readSummaryProjection(source, file, specNarrow, ac2.signal);
    await dataEntered;
    ac1.abort(new Error("caller 1 cancelled"));
    release();
    await expect(p1).rejects.toThrow();
    const res2 = await p2;
    expect(dataFetches).toHaveLength(1);
    expect(await groupRows(res2.parts, specNarrow, ["bundle", "requests"]))
      .toEqual(await groupRows([bundle], specNarrow, ["bundle", "requests"]));

    resetSummaryProjectionRangeCache();
    let enteredReset!: () => void;
    const resetEntered = new Promise<void>((resolve) => { enteredReset = resolve; });
    let releaseReset!: () => void;
    const resetGate = new Promise<void>((resolve) => { releaseReset = resolve; });
    const resetSource: SummaryProjectionSource = {
      ...fakeSource(bundle),
      fetchRange: async (_f, start, end, sig) => {
        if (end !== bundle.byteLength) {
          enteredReset();
          await resetGate;
          sig?.throwIfAborted();
        }
        return bundle.slice(start, end);
      },
    };
    const resetFile: ManifestFile = { ...manifestFile(bundle), size: bundle.byteLength, etag: '"inflight-reset-1"' };
    const pReset = readSummaryProjection(resetSource, resetFile, specWide);
    await resetEntered;
    bumpStoreMetaEpoch();
    releaseReset();
    await expect(pReset).rejects.toThrow();
  });
});

describe("R28 flp_ins_source footer metadata", () => {
  const buildBundle = (insMeta?: string) => {
    const groups = ["overview", "ins_source", "middle_gap", "filtered_net", "asset_urls"];
    const kvMetadata = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
      ...(insMeta !== undefined ? [{ key: "flp_ins_source", value: insMeta }] : []),
    ];
    return parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata,
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", "!sampling:unsampled_v2", "", "status:country", ""] },
        { name: "value", type: "STRING", data: ["", "ins_source", "", "US", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(10), BigInt(0), BigInt(99), BigInt(7), BigInt(1)] },
        { name: "payload", type: "STRING", data: ["o".repeat(8 * 1024), "", "m".repeat(1200 * 1024), "n".repeat(120 * 1024), "a".repeat(400 * 1024)] },
      ],
    });
  };

  const spec = defineSummarySpec({
    groups: ["filtered_net", "ins_source", "dim_totals"],
    columns: ["requests", "payload"],
    only: { requests: ["filtered_net"], payload: ["filtered_net"] },
  });

  it("skips the ins_source row-group range read and derived cache when flp_ins_source is valid", async () => {
    const bundle = buildBundle(JSON.stringify({ v: 1, f: ["!sampling:unsampled_v2", "country"] }));
    const file: ManifestFile = { ...manifestFile(bundle), size: bundle.byteLength, etag: '"r28-valid"' };
    const source = fakeSource(bundle);
    const read = await readSummaryProjection(source, file, spec);
    expect(read.whole).toBe(false);
    const data = dataRanges(source.net, bundle);
    expect(data).toHaveLength(1);
    const insRg = spans(bundle, 1);
    for (const range of data) expect(overlaps(range, insRg)).toBe(false);
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect([...source.derived.values()].some((entry) => entry.meta === "ins-source-v1")).toBe(false);
    expect(metaOf(read.parts[0]).key_value_metadata?.find((kv) => kv.key === "flp_ins_source")?.value)
      .toBe(JSON.stringify({ v: 1, f: ["!sampling:unsampled_v2", "country"] }));
  });

  it("falls back to reading the ins_source row group when flp_ins_source is absent or malformed", async () => {
    for (const [label, meta] of [
      ["absent", undefined],
      ["invalid-json", "{bad"],
      ["wrong-version", JSON.stringify({ v: 2, f: ["!sampling:unsampled_v2"] })],
      ["non-string", JSON.stringify({ v: 1, f: [123] })],
      ["empty-field", JSON.stringify({ v: 1, f: [""] })],
    ] as const) {
      resetSummaryProjectionRangeCache();
      resetSharedFooterCache();
      const bundle = buildBundle(meta);
      const file: ManifestFile = { ...manifestFile(bundle), size: bundle.byteLength, etag: `"r28-${label}"` };
      const source = fakeSource(bundle);
      const read = await readSummaryProjection(source, file, spec);
      expect(read.whole, label).toBe(false);
      const data = dataRanges(source.net, bundle);
      expect(data, label).toHaveLength(2);
      const insRg = spans(bundle, 1);
      expect(data.some((range) => overlaps(range, insRg)), label).toBe(true);
    }
  });
});

describe("R37 summary_index 1-RTT concurrent fetch", () => {
  const buildBundle = (insMeta?: string) => {
    const groups = ["overview", "ins_source", "middle_gap", "filtered_net", "asset_urls"];
    const kvMetadata = [
      { key: "flp_summary", value: "4" },
      { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
      ...(insMeta !== undefined ? [{ key: "flp_ins_source", value: insMeta }] : []),
    ];
    return parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata,
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", "!sampling:unsampled_v2", "", "status:country", ""] },
        { name: "value", type: "STRING", data: ["", "ins_source", "", "US", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(10), BigInt(0), BigInt(99), BigInt(7), BigInt(1)] },
        { name: "payload", type: "STRING", data: ["o".repeat(8 * 1024), "i".repeat(4 * 1024), "m".repeat(1200 * 1024), "n".repeat(120 * 1024), "a".repeat(400 * 1024)] },
      ],
    });
  };

  const makeIndex = (bytes: ArrayBuffer, insSource?: string[]): SummaryIndex => {
    const view = new DataView(bytes);
    const footerLen = view.getUint32(bytes.byteLength - 8, true);
    const meta = metaOf(bytes);
    const rg = JSON.parse(
      meta.key_value_metadata!.find((kv) => kv.key === "flp_summary_layout")!.value!,
    ).rg as string[][];
    const rgBytes = meta.row_groups.map((_, i) => {
      const s = spans(bytes, i);
      return [s.start, s.end] as const;
    });
    return {
      footer_len: footerLen,
      rg,
      rg_bytes: rgBytes,
      ...(insSource !== undefined ? { ins_source: insSource } : {}),
    };
  };

  const spec = defineSummarySpec({
    groups: ["filtered_net", "ins_source", "dim_totals"],
    columns: ["requests", "payload"],
    only: { requests: ["filtered_net"], payload: ["filtered_net"] },
  });

  it("fetches exact needed data range and exact footer tail concurrently in 1 RTT without speculative probe", async () => {
    const insFields = ["!sampling:unsampled_v2", "country"];
    const bundle = buildBundle(JSON.stringify({ v: 1, f: insFields }));
    const idx = makeIndex(bundle, insFields);
    const filteredRg = spans(bundle, 3);
    const insRg = spans(bundle, 1);
    const tailStart = bundle.byteLength - idx.footer_len - 8;

    const seen: [number, number][] = [];
    let bothInFlight!: () => void;
    const barrier = new Promise<void>((resolve) => { bothInFlight = resolve; });
    const base = fakeSource(bundle);
    const source: SummaryProjectionSource = {
      ...base,
      fetchRange: async (_f, start, end) => {
        seen.push([start, end]);
        if (seen.length === 2) bothInFlight();
        await barrier;
        return bundle.slice(start, end);
      },
    };
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r37-1rtt"',
      summary_index: idx,
    };
    const read = await Promise.race([
      readSummaryProjection(source, file, spec),
      new Promise<never>((_, reject) =>
        setTimeout(() => reject(new Error(`expected 2 concurrent ranges, saw ${JSON.stringify(seen)}`)), 500),
      ),
    ]);
    expect(read.whole).toBe(false);
    expect(read.cached).toBe(false);
    expect(seen).toEqual([
      [filteredRg.start, filteredRg.end],
      [tailStart, bundle.byteLength],
    ]);
    expect(overlaps(seen[0], insRg)).toBe(false);
    expect(read.downloadedBytes).toBe((filteredRg.end - filteredRg.start) + (bundle.byteLength - tailStart));
    expect(await readSummaryColumns(read.parts, ["bundle", "requests"], true, spec))
      .toEqual({
        rows: 1,
        columns: new Map<string, unknown[]>([
          ["bundle", ["filtered_net"]],
          ["requests", [BigInt(7)]],
        ]),
      });
  });

  it("uses cached footer without re-fetching footer tail over network when summary_index is present", async () => {
    const insFields = ["!sampling:unsampled_v2"];
    const bundle = buildBundle(JSON.stringify({ v: 1, f: insFields }));
    const idx = makeIndex(bundle, insFields);
    const tailStart = bundle.byteLength - idx.footer_len - 8;
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r37-warm-footer"',
      summary_index: idx,
    };
    const source = fakeSource(bundle);
    const footerKey = `["parquet-footer-v1","test","${KEY}","\\"r37-warm-footer\\"",${bundle.byteLength},"","strong-etag-v1"]`;
    await source.writeDerivedFile(KEY, footerKey, bundle.slice(tailStart), String(tailStart));
    const read = await readSummaryProjection(source, file, spec);
    expect(read.whole).toBe(false);
    expect(source.net.ranges.some(([s, e]) => s === tailStart && e === bundle.byteLength)).toBe(false);
    expect(await readSummaryColumns(read.parts, ["bundle", "requests"], true, spec))
      .toEqual({
        rows: 1,
        columns: new Map<string, unknown[]>([
          ["bundle", ["filtered_net"]],
          ["requests", [BigInt(7)]],
        ]),
      });
  });

  it("falls back seamlessly when summary_index is absent, invalid, or stale/mismatched", async () => {
    const insFields = ["!sampling:unsampled_v2"];
    const bundle = buildBundle(JSON.stringify({ v: 1, f: insFields }));
    const validIdx = makeIndex(bundle, insFields);
    const bundleWithoutInsMeta = buildBundle(undefined);
    const validNoMetaIdx = makeIndex(bundleWithoutInsMeta, insFields);

    const cases: { name: string; bytes: ArrayBuffer; idx: SummaryIndex | undefined; checkSpec?: SummarySpec }[] = [
      { name: "absent", bytes: bundle, idx: undefined },
      { name: "wrong-footer-len", bytes: bundle, idx: { ...validIdx, footer_len: validIdx.footer_len + 16 } },
      { name: "stale-rg-bytes", bytes: bundle, idx: { ...validIdx, rg_bytes: validIdx.rg_bytes.map(() => [4, 20] as const) } },
      { name: "stale-rg-map", bytes: bundle, idx: { ...validIdx, rg: [["filtered_net"], ["ins_source"], ["middle_gap"], ["overview"], ["asset_urls"]] } },
      { name: "false-ins-source-claim", bytes: bundleWithoutInsMeta, idx: validNoMetaIdx },
      {
        name: "required-group-missing-in-stale-index",
        bytes: bundle,
        idx: { ...validIdx, rg: [["overview"], ["ins_source"], ["middle_gap"], ["overview"], ["asset_urls"]] },
        checkSpec: defineSummarySpec({
          groups: ["filtered_net"],
          columns: ["requests"],
          requiredGroups: ["filtered_net"],
        }),
      },
      { name: "negative-offset", bytes: bundle, idx: { ...validIdx, rg_bytes: [[-1, 10], ...validIdx.rg_bytes.slice(1)] } },
      { name: "empty-rg", bytes: bundle, idx: { ...validIdx, rg: [], rg_bytes: [] } },
      { name: "length-mismatch", bytes: bundle, idx: { ...validIdx, rg_bytes: validIdx.rg_bytes.slice(1) } },
      { name: "empty-ins-source-field", bytes: bundle, idx: { ...validIdx, ins_source: [""] } },
      {
        name: "oversized-share-falls-back-to-footer",
        bytes: bundle,
        idx: validIdx,
        checkSpec: defineSummarySpec({
          groups: ["overview", "middle_gap"],
          columns: ["requests", "payload"],
        }),
      },
      {
        name: "cols-without-rg-cols",
        bytes: bundle,
        idx: { ...validIdx, cols: ["payload"] },
      },
      {
        name: "rg-cols-out-of-bounds-col",
        bytes: bundle,
        idx: {
          ...validIdx,
          cols: ["payload"],
          rg_cols: validIdx.rg_bytes.map(() => [[1, 0, 1]] as const),
        },
      },
      {
        name: "rg-cols-outside-rg-bounds",
        bytes: bundle,
        idx: {
          ...validIdx,
          cols: ["payload"],
          rg_cols: validIdx.rg_bytes.map(([s, e], i) =>
            i === 3 ? [[0, s - 1, e]] as const : [] as const
          ),
        },
      },
      {
        name: "rg-cols-overlapping",
        bytes: bundle,
        idx: {
          ...validIdx,
          cols: ["payload"],
          rg_cols: validIdx.rg_bytes.map(([s, e], i) =>
            i === 3 && e - s > 20 ? [[0, s, s + 10], [0, s + 5, s + 15]] as const : [] as const
          ),
        },
      },
      {
        name: "stale-rg-cols-omits-wanted-chunk",
        bytes: bundle,
        idx: {
          ...validIdx,
          cols: ["unused_col"],
          rg_cols: validIdx.rg_bytes.map(([s, e], i) =>
            i === 3 ? [[0, s, Math.min(e, s + 64 * 1024)]] as const : [] as const
          ),
        },
      },
    ];

    for (const tc of cases) {
      resetSummaryProjectionRangeCache();
      resetSharedFooterCache();
      const targetSpec = tc.checkSpec ?? spec;
      const baselineSource = fakeSource(tc.bytes);
      const baseline = await readSummaryProjection(
        baselineSource,
        { ...manifestFile(tc.bytes), size: tc.bytes.byteLength, etag: `"r37-base-${tc.name}"` },
        targetSpec,
      );
      resetSummaryProjectionRangeCache();
      resetSharedFooterCache();
      const source = fakeSource(tc.bytes);
      const file: ManifestFile = {
        ...manifestFile(tc.bytes),
        size: tc.bytes.byteLength,
        etag: `"r37-${tc.name}"`,
        ...(tc.idx !== undefined ? { summary_index: tc.idx } : {}),
      };
      const read = await readSummaryProjection(source, file, targetSpec);
      expect(await readSummaryColumns(read.parts, ["bundle", "requests"], true, targetSpec), tc.name)
        .toEqual(await readSummaryColumns(baseline.parts, ["bundle", "requests"], true, targetSpec));
      if (tc.name === "false-ins-source-claim") {
        const insRg = spans(tc.bytes, 1);
        expect(dataRanges(source.net, tc.bytes).some((r) => overlaps(r, insRg)), tc.name).toBe(true);
      }
      if (tc.name === "oversized-share-falls-back-to-footer") {
        expect(read.whole, tc.name).toBe(true);
      }
    }
  });

  const makeColumnIndex = (bytes: ArrayBuffer, minBytes: number, insSource?: string[]): SummaryIndex => {
    const base = makeIndex(bytes, insSource);
    const meta = metaOf(bytes);
    const cols: string[] = [];
    const colIds = new Map<string, number>();
    const rgCols: [number, number, number][][] = meta.row_groups.map((rg) => {
      const entries: [number, number, number][] = [];
      for (const chunk of rg.columns) {
        const cm = chunk.meta_data;
        if (!cm || cm.path_in_schema.length !== 1) continue;
        const data = Number(cm.data_page_offset);
        const dict = cm.dictionary_page_offset === undefined ? NaN : Number(cm.dictionary_page_offset);
        const start = dict >= 4 && dict < data ? dict : data;
        const length = Number(cm.total_compressed_size);
        if (length < minBytes) continue;
        const name = cm.path_in_schema[0];
        let id = colIds.get(name);
        if (id === undefined) {
          id = cols.length;
          colIds.set(name, id);
          cols.push(name);
        }
        entries.push([id, start, start + length]);
      }
      entries.sort((a, b) => a[1] - b[1] || a[2] - b[2]);
      return entries;
    });
    return { ...base, cols, rg_cols: rgCols };
  };

  it("fetches disjoint row-group spans in 1 RTT without bridging >512 KiB gaps (old SummaryIndex without cols/rg_cols)", async () => {
    const insFields = ["!sampling:unsampled_v2"];
    const bundle = buildBundle(JSON.stringify({ v: 1, f: insFields }));
    const oldIdx = makeIndex(bundle, insFields);
    const overviewRg = spans(bundle, 0);
    const filteredRg = spans(bundle, 3);
    const middleRg = spans(bundle, 2);
    const tailStart = bundle.byteLength - oldIdx.footer_len - 8;
    const disjointSpec = defineSummarySpec({
      groups: ["overview", "filtered_net"],
      columns: ["requests"],
    });

    const seen: [number, number][] = [];
    let allInFlight!: () => void;
    const barrier = new Promise<void>((resolve) => { allInFlight = resolve; });
    const base = fakeSource(bundle);
    const source: SummaryProjectionSource = {
      ...base,
      fetchRange: async (_f, start, end) => {
        seen.push([start, end]);
        if (seen.length === 3) allInFlight();
        await barrier;
        return bundle.slice(start, end);
      },
    };
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r44-disjoint-legacy-index"',
      summary_index: oldIdx,
    };
    const read = await Promise.race([
      readSummaryProjection(source, file, disjointSpec),
      new Promise<never>((_, reject) =>
        setTimeout(() => reject(new Error(`expected 3 concurrent ranges, saw ${JSON.stringify(seen)}`)), 500),
      ),
    ]);
    expect(read.whole).toBe(false);
    expect(seen).toEqual([
      [overviewRg.start, overviewRg.end],
      [filteredRg.start, filteredRg.end],
      [tailStart, bundle.byteLength],
    ]);
    expect(seen.some((r) => overlaps(r, middleRg))).toBe(false);
    expect(await readSummaryColumns(read.parts, ["bundle", "requests"], true, disjointSpec)).toEqual({
      rows: 2,
      columns: new Map<string, unknown[]>([
        ["bundle", ["overview", "filtered_net"]],
        ["requests", [BigInt(10), BigInt(7)]],
      ]),
    });
  });

  it("prunes unwanted heavy columns on /insights and /network shapes via cols/rg_cols in 1 RTT without footer probes", async () => {
    const groups = ["all_fields", "urls", "origin", "series5", "dims", "shield_routes", "transport", "ins_url", "asset_urls"];
    const insFields = ["!sampling:unsampled_v2"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
        { key: "flp_ins_source", value: JSON.stringify({ v: 1, f: insFields }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: groups.map((g) => g) },
        { name: "value", type: "STRING", data: groups.map(() => "v") },
        { name: "truncated", type: "BOOLEAN", data: groups.map(() => false) },
        { name: "requests", type: "INT64", data: groups.map((_, i) => BigInt(i + 1)) },
        { name: "ttfb_hist", type: "STRING", data: groups.map((g) => (["series5", "dims", "urls", "origin"].includes(g) ? "t".repeat(180 * 1024) : "")) },
        { name: "elapsed_hist", type: "STRING", data: groups.map((g) => (["series5", "urls"].includes(g) ? "e".repeat(180 * 1024) : "")) },
        { name: "rtt_hist", type: "STRING", data: groups.map((g) => (["series5", "dims", "transport"].includes(g) ? "r".repeat(180 * 1024) : "")) },
        { name: "ottfb_hist", type: "STRING", data: groups.map((g) => (["series5", "dims"].includes(g) ? "f".repeat(220 * 1024) : "")) },
        { name: "ottlb_hist", type: "STRING", data: groups.map((g) => (["series5", "dims", "origin"].includes(g) ? "l".repeat(220 * 1024) : "")) },
        { name: "pad_origin", type: "STRING", data: groups.map((g) => (g === "origin" ? "o".repeat(260 * 1024) : "")) },
        { name: "pad_assets", type: "STRING", data: groups.map((g) => (g === "asset_urls" ? "a".repeat(2000 * 1024) : "")) },
      ],
    });
    const idx = makeColumnIndex(bundle, 4096, insFields);
    const tailStart = bundle.byteLength - idx.footer_len - 8;

    const netLikeSpec = defineSummarySpec({
      groups: ["dims", "series5", "shield_routes", "transport", "dim_totals", "ins_source"],
      columns: ["requests", "rtt_hist", "ttfb_hist"],
      only: {
        requests: ["dims", "series5", "shield_routes", "transport"],
        rtt_hist: ["dims", "series5", "transport"],
        ttfb_hist: ["dims"],
      },
    });
    const insightsLikeSpec = defineSummarySpec({
      groups: ["all_fields", "urls", "series5", "dims", "shield_routes", "ins_url", "dim_totals", "ins_source"],
      columns: ["requests", "elapsed_hist"],
      only: {
        requests: ["series5", "dims", "shield_routes", "ins_url"],
        elapsed_hist: ["urls"],
      },
    });

    const netRgSpanBytes =
      spans(bundle, groups.indexOf("transport")).end - spans(bundle, groups.indexOf("series5")).start;
    const insRgSpanBytes =
      spans(bundle, groups.indexOf("ins_url")).end - spans(bundle, groups.indexOf("all_fields")).start;

    for (const [label, targetSpec, fullRgBytes, maxRatio] of [
      ["network", netLikeSpec, netRgSpanBytes, 0.6],
      ["insights", insightsLikeSpec, insRgSpanBytes, 0.45],
    ] as const) {
      resetSummaryProjectionRangeCache();
      resetSharedFooterCache();
      const source = fakeSource(bundle);
      const file: ManifestFile = {
        ...manifestFile(bundle),
        size: bundle.byteLength,
        etag: `"r44-${label}"`,
        summary_index: idx,
      };
      const read = await readSummaryProjection(source, file, targetSpec);
      expect(read.whole, label).toBe(false);
      // Exact footer tail fetched, no speculative FOOTER_PROBE_BYTES tail.
      expect(source.net.ranges.filter(([_s, e]) => e === bundle.byteLength), label).toEqual([
        [tailStart, bundle.byteLength],
      ]);
      const dataBytes = read.downloadedBytes - (bundle.byteLength - tailStart);
      expect(dataBytes, label).toBeLessThan(fullRgBytes * maxRatio);
      // Also verify exact decoded rows match whole-file read (parts are grouped by column set).
      const rowsFor = async (parts: readonly ArrayBuffer[]) => {
        const { rows, columns } = await readSummaryColumns(parts, ["bundle", "requests"], true, targetSpec);
        return Array.from({ length: rows }, (_, i) => ({
          bundle: columns.get("bundle")?.[i] ?? null,
          requests: columns.get("requests")?.[i] ?? null,
        })).sort((a, b) => String(a.bundle).localeCompare(String(b.bundle)));
      };
      expect(await rowsFor(read.parts), label).toEqual(await rowsFor([bundle]));
    }
  });

  it("reuses preloaded disjoint ranges without re-fetching a skipped >128 KiB hole", async () => {
    const groups = ["dims", "tail_pad"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", ""] },
        { name: "value", type: "STRING", data: ["", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false] },
        { name: "requests", type: "INT64", data: [BigInt(42), BigInt(1)] },
        // 160 KiB hole: > SUMMARY_SOFT_MERGE_MAX_GAP (128 KiB), so both planSummaryIndexRead and planSummary skip it.
        { name: "skipped_hist", type: "STRING", data: ["h".repeat(160 * 1024), ""] },
        { name: "wanted_col", type: "STRING", data: ["w".repeat(40 * 1024), ""] },
        { name: "pad_tail", type: "STRING", data: ["", "z".repeat(2000 * 1024)] },
      ],
    });
    const idx = makeColumnIndex(bundle, 4096);
    const tailStart = bundle.byteLength - idx.footer_len - 8;
    const bridgeSpec = defineSummarySpec({
      groups: ["dims"],
      columns: ["requests", "wanted_col"],
    });
    const source = fakeSource(bundle);
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r44-no-bridge-refetch"',
      summary_index: idx,
    };
    const read = await readSummaryProjection(source, file, bridgeSpec);
    expect(read.whole).toBe(false);
    const data = dataRanges(source.net, bundle);
    expect(data).toHaveLength(2);
    expect(read.downloadedBytes - (bundle.byteLength - tailStart)).toBeLessThan(
      spans(bundle, 0).end - spans(bundle, 0).start - 40 * 1024,
    );
    expect(await readSummaryColumns(read.parts, ["bundle", "requests", "wanted_col"], true, bridgeSpec)).toEqual({
      rows: 1,
      columns: new Map<string, unknown[]>([
        ["bundle", ["dims"]],
        ["requests", [BigInt(42)]],
        ["wanted_col", ["w".repeat(40 * 1024)]],
      ]),
    });
  });

  it("persists strong-ETag summary byte ranges across reloads and isolates by etag, size, key, and scope", async () => {
    const groups = ["overview", "dims", "series5", "tail_pad"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{ key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) }],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", "country", "overall", ""] },
        { name: "value", type: "STRING", data: ["", "US", "", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(10), BigInt(20), BigInt(30), BigInt(40)] },
        { name: "payload", type: "STRING", data: ["a".repeat(64 * 1024), "b".repeat(64 * 1024), "c".repeat(64 * 1024), "z".repeat(800 * 1024)] },
      ],
    });
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const makePersistentSource = (scope: string) => {
      const ranges: [number, number][] = [];
      const src: SummaryProjectionSource = {
        cacheScope: scope,
        async fetchFile() { return { bytes: bundle.slice(0), cached: false }; },
        async hasFile() { return false; },
        async fetchRange(_f, start, end) {
          ranges.push([start, end]);
          return bundle.slice(start, end);
        },
        async readDerivedFile(k, identity) {
          const hit = derived.get(`${k}|${identity}`);
          return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
        },
        async writeDerivedFile(k, identity, data, meta) {
          derived.set(`${k}|${identity}`, { bytes: data.slice(0), meta });
        },
      };
      return { src, ranges };
    };
    const wideSpec = defineSummarySpec({ groups: ["overview", "dims", "series5"], columns: ["requests", "payload"] });
    const subSpec = defineSummarySpec({ groups: ["dims"], columns: ["requests", "payload"] });
    const fileV1: ManifestFile = { ...manifestFile(bundle), size: bundle.byteLength, etag: '"persist-v1"' };

    const s1 = makePersistentSource("persist-scope-a");
    await readSummaryProjection(s1.src, fileV1, wideSpec);
    await new Promise((r) => setTimeout(r, 0));
    expect([...derived.values()].some((v) => v.meta === "range")).toBe(true);

    // Wipe in-memory LRU to simulate full browser reload; subSpec must hit persisted covering range with 0 data fetches.
    resetSummaryProjectionRangeCache();
    resetSharedFooterCache();
    const s2 = makePersistentSource("persist-scope-a");
    const hit = await readSummaryProjection(s2.src, fileV1, subSpec);
    expect(hit).toMatchObject({ whole: false, cached: true, downloadedBytes: 0 });
    expect(dataRanges({ ranges: s2.ranges }, bundle)).toEqual([]);
    expect(await readSummaryColumns(hit.parts, ["bundle", "requests"], true, subSpec)).toEqual({
      rows: 1,
      columns: new Map<string, unknown[]>([["bundle", ["dims"]], ["requests", [BigInt(20)]]]),
    });

    // ETag change, scope change, and key change must miss persisted ranges.
    resetSummaryProjectionRangeCache();
    resetSharedFooterCache();
    const sEtag = makePersistentSource("persist-scope-a");
    const missEtag = await readSummaryProjection(sEtag.src, { ...fileV1, etag: '"persist-v2"' }, subSpec);
    expect(missEtag.downloadedBytes).toBeGreaterThan(0);
    expect(dataRanges({ ranges: sEtag.ranges }, bundle).length).toBeGreaterThan(0);

    resetSummaryProjectionRangeCache();
    resetSharedFooterCache();
    const sKey = makePersistentSource("persist-scope-a");
    const missKey = await readSummaryProjection(sKey.src, { ...fileV1, key: `${KEY}.other` }, subSpec);
    expect(missKey.downloadedBytes).toBeGreaterThan(0);
    expect(dataRanges({ ranges: sKey.ranges }, bundle).length).toBeGreaterThan(0);

    resetSummaryProjectionRangeCache();
    resetSharedFooterCache();
    const sScope = makePersistentSource("persist-scope-b");
    const missScope = await readSummaryProjection(sScope.src, fileV1, subSpec);
    expect(missScope.downloadedBytes).toBeGreaterThan(0);
    expect(dataRanges({ ranges: sScope.ranges }, bundle).length).toBeGreaterThan(0);

    // Whole-file fallback must not persist [0, tailStart) as a parquet-range-v1 entry.
    resetSummaryProjectionRangeCache();
    resetSharedFooterCache();
    const wholeDerived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const wholeSpec = defineSummarySpec({ groups, columns: ["requests", "payload"] });
    const wholeSrc: SummaryProjectionSource = {
      cacheScope: "persist-whole-no-range",
      async fetchFile() { return { bytes: bundle.slice(0), cached: false }; },
      async hasFile() { return false; },
      async fetchRange(_f, start, end) { return bundle.slice(start, end); },
      async readDerivedFile(k, id) {
        const h = wholeDerived.get(`${k}|${id}`);
        return h ? { byteLength: h.bytes.byteLength, meta: h.meta, bytes: async () => h.bytes.slice(0) } : null;
      },
      async writeDerivedFile(k, id, data, meta) {
        wholeDerived.set(`${k}|${id}`, { bytes: data.slice(0), meta });
      },
    };
    const wholeRead = await readSummaryProjection(wholeSrc, { ...fileV1, etag: '"persist-whole"' }, wholeSpec);
    expect(wholeRead.whole).toBe(true);
    await new Promise((r) => setTimeout(r, 0));
    expect([...wholeDerived.values()].some((v) => v.meta === "range")).toBe(false);
  });

  it("reads whole directly in 1 RTT when planSummaryIndexRead exceeds wholeAboveShare without a speculative footer probe", async () => {
    const insFields = ["!sampling:unsampled_v2"];
    const bundle = buildBundle(JSON.stringify({ v: 1, f: insFields }));
    const idx = makeIndex(bundle, insFields);
    const wholeSpec = defineSummarySpec({
      groups: ["overview", "middle_gap"],
      columns: ["requests", "payload"],
    });
    const source = fakeSource(bundle);
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r50-index-whole"',
      summary_index: idx,
    };
    const read = await readSummaryProjection(source, file, wholeSpec);
    expect(read.whole).toBe(true);
    expect(source.net.whole).toEqual([]);
    expect(source.net.ranges).toEqual([[0, bundle.byteLength]]);
    expect(read.downloadedBytes).toBe(bundle.byteLength);
    expect(await source.hasFile(KEY)).toBe(false);
    expect(new Uint8Array(read.parts[0])).toEqual(new Uint8Array(bundle));
  });

  it("coalesces tiny trailing spans adjacent to a large range in planSummaryIndexRead without bridging large relative gaps", async () => {
    const groups = ["dims", "tail_pad"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{ key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) }],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", ""] },
        { name: "value", type: "STRING", data: ["", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false] },
        { name: "requests", type: "INT64", data: [BigInt(7), BigInt(1)] },
        { name: "big_col", type: "STRING", data: ["b".repeat(2600 * 1024), ""] },
        { name: "gap_a", type: "STRING", data: ["x".repeat(64 * 1024), ""] },
        { name: "trail_a", type: "STRING", data: ["a".repeat(48 * 1024), ""] },
        { name: "gap_b", type: "STRING", data: ["y".repeat(64 * 1024), ""] },
        { name: "trail_b", type: "STRING", data: ["c".repeat(20 * 1024), ""] },
        { name: "pad_tail", type: "STRING", data: ["", "z".repeat(4000 * 1024)] },
      ],
    });
    const idx = makeColumnIndex(bundle, 4096);
    const tailStart = bundle.byteLength - idx.footer_len - 8;
    const netSpec = defineSummarySpec({
      groups: ["dims"],
      columns: ["requests", "big_col", "trail_a", "trail_b"],
    });
    const source = fakeSource(bundle);
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r50-coalesce-trailing"',
      summary_index: idx,
    };
    const read = await readSummaryProjection(source, file, netSpec);
    expect(read.whole).toBe(false);
    expect(dataRanges(source.net, bundle)).toHaveLength(1);
    expect(source.net.ranges.filter(([, e]) => e === bundle.byteLength)).toEqual([[tailStart, bundle.byteLength]]);
    expect(await readSummaryColumns(read.parts, ["bundle", "requests", "trail_a", "trail_b"], true, netSpec)).toEqual({
      rows: 1,
      columns: new Map<string, unknown[]>([
        ["bundle", ["dims"]],
        ["requests", [BigInt(7)]],
        ["trail_a", ["a".repeat(48 * 1024)]],
        ["trail_b", ["c".repeat(20 * 1024)]],
      ]),
    });
  });

  it("passes top-level file.footer_len without summary_index as knownFooterLen to avoid a blind tail probe", async () => {
    const bundle = buildBundle(JSON.stringify({ v: 1, f: ["!sampling:unsampled_v2", "country"] }));
    const footerLen = new DataView(bundle).getUint32(bundle.byteLength - 8, true);
    const tailStart = bundle.byteLength - footerLen - 8;
    expect(tailStart).toBeGreaterThan(0);
    expect(footerLen + 8).toBeLessThan(FOOTER_PROBE_BYTES);

    const source = fakeSource(bundle);
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r63-top-level-footer-len"',
      footer_len: footerLen,
    };
    const read = await readSummaryProjection(source, file, spec);
    expect(read.whole).toBe(false);
    expect(source.net.ranges.filter(([, end]) => end === bundle.byteLength)).toEqual([
      [tailStart, bundle.byteLength],
    ]);
  });

  it("(a) merges a tiny ~40-byte fragment between 64 KiB skipped columns instead of emitting a separate 206", async () => {
    const groups = ["dims", "tail_pad"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{ key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) }],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["f", ""] },
        { name: "value", type: "STRING", data: ["v", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false] },
        { name: "col_a", type: "STRING", data: ["a".repeat(20 * 1024), ""] },
        { name: "skip_a", type: "STRING", data: ["x".repeat(64 * 1024), ""] },
        { name: "tiny_frag", type: "STRING", data: ["t".repeat(24), ""] },
        { name: "skip_b", type: "STRING", data: ["y".repeat(64 * 1024), ""] },
        { name: "col_b", type: "STRING", data: ["b".repeat(20 * 1024), ""] },
        { name: "requests", type: "INT64", data: [BigInt(12), BigInt(1)] },
        { name: "pad_tail", type: "STRING", data: ["", "z".repeat(900 * 1024)] },
      ],
    });
    const tinyChunk = spans(bundle, 0).chunk("tiny_frag");
    expect(tinyChunk.end - tinyChunk.start).toBeGreaterThan(20);
    expect(tinyChunk.end - tinyChunk.start).toBeLessThan(128);
    const idx = makeColumnIndex(bundle, 4096);
    const tailStart = bundle.byteLength - idx.footer_len - 8;
    const fragSpec = defineSummarySpec({
      groups: ["dims"],
      columns: ["requests", "col_a", "tiny_frag", "col_b"],
    });
    const source = fakeSource(bundle);
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r66-tiny-frag"',
      summary_index: idx,
    };
    const read = await readSummaryProjection(source, file, fragSpec);
    expect(read.whole).toBe(false);
    expect(dataRanges(source.net, bundle)).toHaveLength(1);
    expect(source.net.ranges.some(([s, e]) => e - s < 1024)).toBe(false);
    expect(source.net.ranges.filter(([, e]) => e === bundle.byteLength)).toEqual([[tailStart, bundle.byteLength]]);
    const wantCols = ["bundle", "requests", "col_a", "tiny_frag", "col_b"];
    expect(await readSummaryColumns(read.parts, wantCols, true, fragSpec))
      .toEqual(await readSummaryColumns([bundle], wantCols, true, fragSpec));
  });

  it("(b) collapses <= 4 MiB summary_index plans to 1-2 ranges or whole", async () => {
    const buildRgBundle = (sections: { group: string; payloadBytes: number }[]) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{ key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: sections.map((s) => [s.group]) }) }],
      columnData: [
        { name: "bundle", type: "STRING", data: sections.map((s) => s.group) },
        { name: "bucket", type: "TIMESTAMP", data: sections.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: sections.map(() => "") },
        { name: "value", type: "STRING", data: sections.map(() => "") },
        { name: "truncated", type: "BOOLEAN", data: sections.map(() => false) },
        { name: "requests", type: "INT64", data: sections.map((_, i) => BigInt(i + 1)) },
        { name: "payload", type: "STRING", data: sections.map((s) => "p".repeat(s.payloadBytes)) },
      ],
    });
    const checkRows = async (parts: readonly ArrayBuffer[], targetSpec: SummarySpec) =>
      readSummaryColumns(parts, ["bundle", "requests"], true, targetSpec);

    // 1 range (3 wanted row groups with 180 KiB gaps in ~2.4 MiB bundle)
    const threeSpec = defineSummarySpec({ groups: ["g1", "g2", "g3"], columns: ["requests", "payload"] });
    const oneRangeBundle = buildRgBundle([
      { group: "g1", payloadBytes: 30 * 1024 },
      { group: "skip1", payloadBytes: 180 * 1024 },
      { group: "g2", payloadBytes: 30 * 1024 },
      { group: "skip2", payloadBytes: 180 * 1024 },
      { group: "g3", payloadBytes: 30 * 1024 },
      { group: "tail", payloadBytes: 1900 * 1024 },
    ]);
    expect(oneRangeBundle.byteLength).toBeLessThanOrEqual(4 * 1024 * 1024);
    const oneSrc = fakeSource(oneRangeBundle);
    const oneRead = await readSummaryProjection(
      oneSrc,
      { ...manifestFile(oneRangeBundle), size: oneRangeBundle.byteLength, etag: '"r66-4m-1"', summary_index: makeIndex(oneRangeBundle) },
      threeSpec,
    );
    expect(oneRead.whole).toBe(false);
    expect(dataRanges(oneSrc.net, oneRangeBundle)).toHaveLength(1);
    expect(await checkRows(oneRead.parts, threeSpec)).toEqual(await checkRows([oneRangeBundle], threeSpec));

    // 2 ranges (2 pairs separated by 2.2 MiB gap, <= 0.45 * fileSize)
    const fourSpec = defineSummarySpec({ groups: ["g1", "g2", "g3", "g4"], columns: ["requests", "payload"] });
    const twoRangeBundle = buildRgBundle([
      { group: "g1", payloadBytes: 40 * 1024 },
      { group: "skip1", payloadBytes: 180 * 1024 },
      { group: "g2", payloadBytes: 40 * 1024 },
      { group: "mid", payloadBytes: 2200 * 1024 },
      { group: "g3", payloadBytes: 40 * 1024 },
      { group: "skip2", payloadBytes: 180 * 1024 },
      { group: "g4", payloadBytes: 40 * 1024 },
      { group: "tail", payloadBytes: 1100 * 1024 },
    ]);
    expect(twoRangeBundle.byteLength).toBeLessThanOrEqual(4 * 1024 * 1024);
    const twoSrc = fakeSource(twoRangeBundle);
    const twoRead = await readSummaryProjection(
      twoSrc,
      { ...manifestFile(twoRangeBundle), size: twoRangeBundle.byteLength, etag: '"r66-4m-2"', summary_index: makeIndex(twoRangeBundle) },
      fourSpec,
    );
    expect(twoRead.whole).toBe(false);
    expect(dataRanges(twoSrc.net, twoRangeBundle)).toHaveLength(2);
    expect(await checkRows(twoRead.parts, fourSpec)).toEqual(await checkRows([twoRangeBundle], fourSpec));

    // whole (4 wanted row groups separated by 200 KiB gaps spanning > 60% of ~1.2 MiB file)
    const wholeBundle = buildRgBundle([
      { group: "g1", payloadBytes: 30 * 1024 },
      { group: "skip1", payloadBytes: 200 * 1024 },
      { group: "g2", payloadBytes: 30 * 1024 },
      { group: "skip2", payloadBytes: 200 * 1024 },
      { group: "g3", payloadBytes: 30 * 1024 },
      { group: "skip3", payloadBytes: 200 * 1024 },
      { group: "g4", payloadBytes: 30 * 1024 },
      { group: "tail", payloadBytes: 400 * 1024 },
    ]);
    expect(wholeBundle.byteLength).toBeLessThanOrEqual(4 * 1024 * 1024);
    const wholeSrc = fakeSource(wholeBundle);
    const wholeRead = await readSummaryProjection(
      wholeSrc,
      { ...manifestFile(wholeBundle), size: wholeBundle.byteLength, etag: '"r66-4m-w"', summary_index: makeIndex(wholeBundle) },
      fourSpec,
    );
    expect(wholeRead.whole).toBe(true);
    expect(wholeSrc.net.ranges).toEqual([[0, wholeBundle.byteLength]]);
    expect(new Uint8Array(wholeRead.parts[0])).toEqual(new Uint8Array(wholeBundle));
  });

  it("(c) respects 512 KiB gap cap and 15% extra-byte budget on > 4 MiB summary_index plans", async () => {
    const buildRgBundle = (sections: { group: string; payloadBytes: number }[]) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [{ key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: sections.map((s) => [s.group]) }) }],
      columnData: [
        { name: "bundle", type: "STRING", data: sections.map((s) => s.group) },
        { name: "bucket", type: "TIMESTAMP", data: sections.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: sections.map(() => "") },
        { name: "value", type: "STRING", data: sections.map(() => "") },
        { name: "truncated", type: "BOOLEAN", data: sections.map(() => false) },
        { name: "requests", type: "INT64", data: sections.map((_, i) => BigInt(i + 1)) },
        { name: "payload", type: "STRING", data: sections.map((s) => "p".repeat(s.payloadBytes)) },
      ],
    });
    const fourSpec = defineSummarySpec({ groups: ["g1", "g2", "g3", "g4"], columns: ["requests", "payload"] });

    // Within 512 KiB gap and 15% extra budget (~6 MiB -> 900 KiB budget; 200+250+300 = 750 KiB <= 900 KiB)
    const withinBudget = buildRgBundle([
      { group: "g1", payloadBytes: 120 * 1024 },
      { group: "skip1", payloadBytes: 200 * 1024 },
      { group: "g2", payloadBytes: 120 * 1024 },
      { group: "skip2", payloadBytes: 250 * 1024 },
      { group: "g3", payloadBytes: 120 * 1024 },
      { group: "skip3", payloadBytes: 300 * 1024 },
      { group: "g4", payloadBytes: 120 * 1024 },
      { group: "tail", payloadBytes: 4900 * 1024 },
    ]);
    expect(withinBudget.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const inSrc = fakeSource(withinBudget);
    const inRead = await readSummaryProjection(
      inSrc,
      { ...manifestFile(withinBudget), size: withinBudget.byteLength, etag: '"r66-gt4m-in"', summary_index: makeIndex(withinBudget) },
      fourSpec,
    );
    expect(inRead.whole).toBe(false);
    expect(dataRanges(inSrc.net, withinBudget)).toHaveLength(1);
    expect(await readSummaryColumns(inRead.parts, ["bundle", "requests"], true, fourSpec))
      .toEqual(await readSummaryColumns([withinBudget], ["bundle", "requests"], true, fourSpec));

    // Over 15% extra budget (~5 MiB -> ~750 KiB budget; three 350 KiB gaps = 1050 KiB > 750 KiB, so 2 gaps merge -> 2 ranges; tail 200 KiB would exceed 15% so stays separate)
    const overBudget = buildRgBundle([
      { group: "g1", payloadBytes: 100 * 1024 },
      { group: "skip1", payloadBytes: 350 * 1024 },
      { group: "g2", payloadBytes: 100 * 1024 },
      { group: "skip2", payloadBytes: 350 * 1024 },
      { group: "g3", payloadBytes: 100 * 1024 },
      { group: "skip3", payloadBytes: 350 * 1024 },
      { group: "g4", payloadBytes: 100 * 1024 },
      { group: "tail", payloadBytes: 3650 * 1024 },
    ]);
    expect(overBudget.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const overSrc = fakeSource(overBudget);
    const overRead = await readSummaryProjection(
      overSrc,
      { ...manifestFile(overBudget), size: overBudget.byteLength, etag: '"r66-gt4m-over"', summary_index: makeIndex(overBudget) },
      fourSpec,
    );
    expect(overRead.whole).toBe(false);
    expect(dataRanges(overSrc.net, overBudget)).toHaveLength(2);
    expect(await readSummaryColumns(overRead.parts, ["bundle", "requests"], true, fourSpec))
      .toEqual(await readSummaryColumns([overBudget], ["bundle", "requests"], true, fourSpec));

    // Over 512 KiB gap cap (600 KiB gap in ~6 MiB bundle where 15% budget is ~900 KiB -> stays 2 ranges)
    const twoSpec = defineSummarySpec({ groups: ["g1", "g2"], columns: ["requests", "payload"] });
    const wideGap = buildRgBundle([
      { group: "g1", payloadBytes: 120 * 1024 },
      { group: "skip1", payloadBytes: 600 * 1024 },
      { group: "g2", payloadBytes: 120 * 1024 },
      { group: "tail", payloadBytes: 5300 * 1024 },
    ]);
    expect(wideGap.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const wideSrc = fakeSource(wideGap);
    const wideRead = await readSummaryProjection(
      wideSrc,
      { ...manifestFile(wideGap), size: wideGap.byteLength, etag: '"r66-gt4m-wide"', summary_index: makeIndex(wideGap) },
      twoSpec,
    );
    expect(wideRead.whole).toBe(false);
    expect(dataRanges(wideSrc.net, wideGap)).toHaveLength(2);

    // Shared 15% extra budget blocks coalescing a 200 KiB tail when data merges already spent 700 KiB of ~750 KiB budget
    const sharedTailBudget = buildRgBundle([
      { group: "g1", payloadBytes: 100 * 1024 },
      { group: "skip1", payloadBytes: 350 * 1024 },
      { group: "g2", payloadBytes: 100 * 1024 },
      { group: "skip2", payloadBytes: 350 * 1024 },
      { group: "g3", payloadBytes: 100 * 1024 },
      { group: "mid", payloadBytes: 3800 * 1024 },
      { group: "g4", payloadBytes: 100 * 1024 },
      { group: "tail", payloadBytes: 200 * 1024 },
    ]);
    expect(sharedTailBudget.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const sharedTailIdx = makeIndex(sharedTailBudget);
    const sharedTailStart = sharedTailBudget.byteLength - sharedTailIdx.footer_len - 8;
    const sharedTailSrc = fakeSource(sharedTailBudget);
    const sharedTailRead = await readSummaryProjection(
      sharedTailSrc,
      { ...manifestFile(sharedTailBudget), size: sharedTailBudget.byteLength, etag: '"r66-gt4m-tail-budget"', summary_index: sharedTailIdx },
      fourSpec,
    );
    expect(sharedTailRead.whole).toBe(false);
    expect(sharedTailSrc.net.ranges.filter(([, e]) => e === sharedTailBudget.byteLength)).toEqual([
      [sharedTailStart, sharedTailBudget.byteLength],
    ]);
    expect(await readSummaryColumns(sharedTailRead.parts, ["bundle", "requests"], true, fourSpec))
      .toEqual(await readSummaryColumns([sharedTailBudget], ["bundle", "requests"], true, fourSpec));
  });

  it("(d) & (e) coalesces tail into the last data range on cold bundles, slices exact footerBuf, and preserves all columns", async () => {
    const groups = ["skip_head", "dims", "tail_skip"];
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: groups },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(0)) },
        { name: "field", type: "STRING", data: ["", "country", ""] },
        { name: "value", type: "STRING", data: ["", "US", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(1), BigInt(77), BigInt(2)] },
        { name: "col_a", type: "STRING", data: ["h".repeat(700 * 1024), "a".repeat(48 * 1024), ""] },
        { name: "col_b", type: "STRING", data: ["", "b".repeat(48 * 1024), "t".repeat(64 * 1024)] },
      ],
    });
    const idx = makeIndex(bundle);
    const dimsSpan = spans(bundle, 1);
    const tailStart = bundle.byteLength - idx.footer_len - 8;
    expect(tailStart - dimsSpan.end).toBeGreaterThan(0);
    expect(tailStart - dimsSpan.end).toBeLessThanOrEqual(128 * 1024);

    const specTail = defineSummarySpec({
      groups: ["dims"],
      columns: ["requests", "col_a", "col_b"],
    });
    const source = fakeSource(bundle);
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r66-tail-coalesce"',
      summary_index: idx,
    };
    const read = await readSummaryProjection(source, file, specTail);
    expect(read.whole).toBe(false);
    expect(source.net.ranges).toEqual([[dimsSpan.start, bundle.byteLength]]);
    expect(read.downloadedBytes).toBe(bundle.byteLength - dimsSpan.start);

    const footerKey = `["parquet-footer-v1","test","${KEY}","\\"r66-tail-coalesce\\"",${bundle.byteLength},"","strong-etag-v1"]`;
    const cachedFooter = await source.readDerivedFile(KEY, footerKey);
    expect(cachedFooter).not.toBeNull();
    expect(cachedFooter!.meta).toBe(String(tailStart));
    expect(new Uint8Array(await cachedFooter!.bytes())).toEqual(new Uint8Array(bundle.slice(tailStart)));

    const wantCols = ["bundle", "bucket", "field", "value", "truncated", "requests", "col_a", "col_b"];
    expect(await readSummaryColumns(read.parts, wantCols, true, specTail))
      .toEqual(await readSummaryColumns([bundle], wantCols, true, specTail));
  });

  it("batches persisted rangeDirId writes once per multi-range indexed read", async () => {
    const payload = "x".repeat(40 * 1024);
    const bundle = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "4" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: [["g1"], ["skip1"], ["g2"], ["skip2"]] }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: ["g1", "skip1", "g2", "skip2"] },
        { name: "bucket", type: "TIMESTAMP", data: [0, 1, 2, 3].map((i) => new Date(i * 1000)) },
        { name: "field", type: "STRING", data: ["", "", "", ""] },
        { name: "value", type: "STRING", data: ["", "", "", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false, false, false] },
        { name: "requests", type: "INT64", data: [BigInt(1), BigInt(2), BigInt(3), BigInt(4)] },
        { name: "pad", type: "STRING", data: [payload, "s".repeat(256 * 1024), payload, "t".repeat(256 * 1024)] },
      ],
    });
    const idx = makeIndex(bundle);
    const base = fakeSource(bundle);
    const rangeDirWrites: string[] = [];
    const rangeBlobWrites: string[] = [];
    const source: SummaryProjectionSource = {
      ...base,
      async writeDerivedFile(key, identity, data, meta) {
        if (identity.includes("summary-range-dir-v1")) rangeDirWrites.push(meta);
        if (identity.includes("parquet-range-v1")) rangeBlobWrites.push(identity);
        await base.writeDerivedFile(key, identity, data, meta);
      },
    };
    const spec = defineSummarySpec({ groups: ["g1", "g2"], columns: ["requests", "pad"] });
    const file: ManifestFile = {
      ...manifestFile(bundle),
      size: bundle.byteLength,
      etag: '"r76-range-dir-batch"',
      summary_index: idx,
    };
    const read = await readSummaryProjection(source, file, spec);
    expect(read.whole).toBe(false);
    expect(rangeBlobWrites.length).toBeGreaterThanOrEqual(2);
    expect(rangeDirWrites).toHaveLength(1);
    expect(JSON.parse(rangeDirWrites[0])).toHaveLength(rangeBlobWrites.length);
  });
});
