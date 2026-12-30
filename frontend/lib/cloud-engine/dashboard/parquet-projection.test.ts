// @vitest-environment node
import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { parquetMetadata, type SchemaElement } from "hyparquet";
import { parquetWriteBuffer } from "hyparquet-writer";
import { createNodeBackend } from "./duckdb";
import {
  assembleProjectedParquet, defaultFooterProbeBytes, fetchProjectedRanges, filterRowGroupFilter, FOOTER_PROBE_BYTES,
  LARGE_FOOTER_PROBE_BYTES, MAX_PASS1_FALLBACK_RANGES, MAX_RANGES_PER_FILE, parquetFooterIdentity, parquetQuerySchema,
  planCoalescedProjectedRanges, planParquetProjection, readParquetFooter, readsWholeFirst, RANGE_MERGE_GAP,
  RANGE_REQUEST_COST_BYTES, requireAnyColumnsRowGroupFilter, shouldFallbackToWhole, SMALL_FOOTER_PROBE_BYTES,
  TARGET_RANGES_PER_FILE, WHOLE_FALLBACK_FANOUT_MIN_RATIO, wholeReadLimits, type ParquetProjection,
} from "./parquet-projection";
import {
  effectiveProjectedColumnCount,
  isPartialCompactWindow,
  prefersWholeForWideProjection,
  projectedReader,
  resetProjectedReadCache,
} from "./projected-read";
import { ASSETS_SCAN_COLUMNS, assetsScanColumns } from "../assets";
import { valueScanColumns } from "../value";
import { fetchLanes } from "../fetch-lanes";

const tableRows = (table: unknown) => (table as { toArray(): Record<string, unknown>[] }).toArray();

const rows = 5000;
let seed = 1;
const noise = (length: number) => Array.from({ length }, () => {
  seed = (seed * 1103515245 + 12345) % 2147483648;
  return String.fromCharCode(33 + seed % 90);
}).join("");
const fixture = () => parquetWriteBuffer({
  codec: "SNAPPY",
  rowGroupSize: 1500,
  columnData: [
    { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(1700000000000 + i * 1000)) },
    { name: "wide", type: "STRING", data: Array.from({ length: rows }, () => noise(400)) },
    { name: "url", type: "STRING", data: Array.from({ length: rows }, (_, i) => `/path/${i % 7}`) },
    { name: "status", type: "INT32", data: Array.from({ length: rows }, (_, i) => i % 11 ? 200 : 503) },
    { name: "elapsed", type: "DOUBLE", data: Array.from({ length: rows }, (_, i) => i % 13 ? i / 3 : null) },
    { name: "other", type: "STRING", data: Array.from({ length: rows }, () => noise(300)) },
    { name: "city", type: "STRING", data: Array.from({ length: rows }, (_, i) => i % 5 ? `c${i % 3}` : null) },
  ],
});

function ranged(bytes: ArrayBuffer) {
  const reads: [number, number][] = [];
  return {
    reads,
    fetchRange: async (start: number, end: number) => {
      expect(start).toBeGreaterThanOrEqual(0);
      expect(end).toBeLessThanOrEqual(bytes.byteLength);
      reads.push([start, end]);
      return bytes.slice(start, end);
    },
  };
}

async function query(buffers: Record<string, ArrayBuffer>, sql: string) {
  const backend = await createNodeBackend();
  try {
    for (const [name, bytes] of Object.entries(buffers)) await backend.registerFileBuffer(name, new Uint8Array(bytes));
    return tableRows(await backend.query(sql)).map((row) => ({ ...row }));
  } finally {
    await backend.dispose();
  }
}

describe("column-projected Parquet", () => {
  it("pins hyparquet-writer exactly, since the projection imports its internal metadata module", () => {
    const pkg = JSON.parse(readFileSync(path.resolve(process.cwd(), "package.json"), "utf8"));
    expect(pkg.dependencies["hyparquet-writer"]).toMatch(/^\d+\.\d+\.\d+$/);
  });

  it("rebuilds only the needed column chunks and answers them exactly", async () => {
    const bytes = fixture();
    const columns = new Set(["timestamp", "url", "status", "elapsed", "city"]);
    const source = ranged(bytes);
    const footer = await readParquetFooter(bytes.byteLength, source.fetchRange);
    expect(footer.metadata.row_groups.length).toBeGreaterThan(3);
    const plan = planParquetProjection(footer, columns);
    expect(plan.presentColumns).toEqual(["timestamp", "wide", "url", "status", "elapsed", "other", "city"]);
    const groups = footer.metadata.row_groups;
    const needed = groups.flatMap((group) => group.columns)
      .filter((chunk) => columns.has(chunk.meta_data!.path_in_schema[0]))
      .reduce((sum, chunk) => sum + Number(chunk.meta_data!.total_compressed_size), 0);
    expect(plan.neededBytes).toBe(needed);
    expect(needed).toBeLessThan(bytes.byteLength / 3);

    const footerReads = source.reads.length;
    const ranges = await fetchProjectedRanges(plan, source.fetchRange);
    const dataReads = source.reads.slice(footerReads);
    expect(dataReads.reduce((sum, [start, end]) => sum + end - start, 0)).toBeLessThan(bytes.byteLength / 2);
    const projected = assembleProjectedParquet(plan, ranges);
    expect(projected.byteLength).toBeLessThanOrEqual(plan.projectedBytes);

    const select = (file: string) => `SELECT epoch_ms("timestamp") AS ts, url, status, elapsed, city FROM read_parquet('${file}') ORDER BY ts`;
    const aggregate = (file: string) => `SELECT url, count(*) AS n, quantile_cont(elapsed, 0.95) AS p95,
      count(*) FILTER (WHERE status >= 500) AS errors, count(DISTINCT city) AS cities
      FROM read_parquet('${file}') GROUP BY url ORDER BY url`;
    const backend = await createNodeBackend();
    let full, projectedRows, fullAggregate, projectedAggregate, schema;
    try {
      await backend.registerFileBuffer("full.parquet", new Uint8Array(bytes));
      await backend.registerFileBuffer("projected.parquet", new Uint8Array(projected));
      const run = async (sql: string) => tableRows(await backend.query(sql)).map((row) => ({ ...row }));
      full = await run(select("full.parquet"));
      projectedRows = await run(select("projected.parquet"));
      fullAggregate = await run(aggregate("full.parquet"));
      projectedAggregate = await run(aggregate("projected.parquet"));
      schema = await run("DESCRIBE SELECT * FROM read_parquet('projected.parquet')");
    } finally {
      await backend.dispose();
    }
    expect(projectedRows).toHaveLength(rows);
    expect(projectedRows).toEqual(full);
    expect(projectedAggregate).toEqual(fullAggregate);
    expect(schema.map((row) => row.column_name)).toEqual(["timestamp", "url", "status", "elapsed", "city"]);
  });

  it("serves needed chunks inside the footer probe from it instead of fetching them again", async () => {
    const small = parquetWriteBuffer({ codec: "SNAPPY", rowGroupSize: 100, columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 300 }, (_, i) => new Date(1700000000000 + i)) },
      { name: "status", type: "INT32", data: Array.from({ length: 300 }, (_, i) => 200 + i % 3) },
    ] });
    expect(small.byteLength).toBeLessThan(FOOTER_PROBE_BYTES);
    const smallSource = ranged(small);
    const smallPlan = planParquetProjection(await readParquetFooter(small.byteLength, smallSource.fetchRange), new Set(["status"]));
    const smallParts = await fetchProjectedRanges(smallPlan, smallSource.fetchRange);
    expect(smallSource.reads).toHaveLength(1);
    expect(await query({ "p.parquet": assembleProjectedParquet(smallPlan, smallParts) },
      "SELECT CAST(sum(status) AS INTEGER) AS total FROM read_parquet('p.parquet')")).toEqual([{ total: 100 * 603 }]);

    const bytes = fixture();
    const source = ranged(bytes);
    const footer = await readParquetFooter(bytes.byteLength, source.fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "url", "status", "elapsed", "city"]));
    const parts = await fetchProjectedRanges(plan, source.fetchRange);
    const probeStart = bytes.byteLength - FOOTER_PROBE_BYTES;
    for (const [start, end] of source.reads.slice(1)) expect(start < probeStart && end <= probeStart).toBe(true);
    parts.forEach((part, index) => expect(new Uint8Array(part))
      .toEqual(new Uint8Array(bytes.slice(plan.ranges[index].start, plan.ranges[index].end))));
  });

  it("reads a ~100 KiB multi-row-group compact footer in a single range request", async () => {
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 10,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 2000 }, (_, i) => new Date(1700000000000 + i)) },
        ...Array.from({ length: 12 }, (_, c) => ({ name: `c${c}`, type: "INT32" as const, data: Array.from({ length: 2000 }, (_, i) => i + c) })),
      ],
    });
    const source = ranged(bytes);
    const footer = await readParquetFooter(bytes.byteLength, source.fetchRange);
    expect(footer.footerLength).toBeGreaterThan(64 * 1024);
    expect(footer.footerLength).toBeLessThan(FOOTER_PROBE_BYTES);
    expect(source.reads).toHaveLength(1);
    expect(footer.metadata.row_groups).toHaveLength(200);
  });

  it("reads a footer longer than the tail probe with one more range", async () => {
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 2,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 4000 }, (_, i) => new Date(1700000000000 + i)) },
        ...Array.from({ length: 6 }, (_, c) => ({ name: `c${c}`, type: "INT32" as const, data: Array.from({ length: 4000 }, (_, i) => i + c) })),
      ],
    });
    const source = ranged(bytes);
    const footer = await readParquetFooter(bytes.byteLength, source.fetchRange);
    expect(footer.footerLength).toBeGreaterThan(64 * 1024);
    expect(source.reads).toHaveLength(2);
    expect(footer.metadata.row_groups).toHaveLength(2000);
    // The second read fetches only the footer bytes the probe missed.
    const probeStart = bytes.byteLength - FOOTER_PROBE_BYTES;
    expect(source.reads[1]).toEqual([bytes.byteLength - footer.footerLength - 8, probeStart]);
    expect(footer.tail!.start).toBe(source.reads[1][0]);
    expect(new Uint8Array(footer.tail!.bytes)).toEqual(new Uint8Array(bytes.slice(footer.tail!.start)));
  });

  it("does not fetch unneeded columns of compacted files with many small row groups", async () => {
    const count = 6000;
    const bytes = parquetWriteBuffer({ codec: "SNAPPY", rowGroupSize: 500, columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(1700000000000 + i)) },
      { name: "rid", type: "STRING", data: Array.from({ length: count }, () => noise(24)) },
      { name: "status", type: "INT32", data: Array.from({ length: count }, (_, i) => i % 11 ? 200 : 503) },
      { name: "referer", type: "STRING", data: Array.from({ length: count }, () => noise(24)) },
      { name: "city", type: "STRING", data: Array.from({ length: count }, (_, i) => `c${i % 3}`) },
    ] });
    const source = ranged(bytes);
    const footer = await readParquetFooter(bytes.byteLength, source.fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(12);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status", "city"]));
    expect(plan.ranges.reduce((sum, range) => sum + range.end - range.start, 0)).toBeLessThan(bytes.byteLength);
    const parts = await fetchProjectedRanges(plan, source.fetchRange);
    expect(await query({ "p.parquet": assembleProjectedParquet(plan, parts) },
      "SELECT count(*) AS n, count(*) FILTER (WHERE status = 503) AS errors FROM read_parquet('p.parquet')"))
      .toEqual([{ n: BigInt(count), errors: BigInt(546) }]);
  });

  it("merges needed chunks separated by small gaps and keeps large gaps apart", async () => {
    const bytes = fixture();
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status"]));
    for (let i = 1; i < plan.ranges.length; i++)
      expect(plan.ranges[i].start - plan.ranges[i - 1].end).toBeGreaterThan(RANGE_MERGE_GAP);
    for (const chunk of plan.chunks)
      expect(plan.ranges.some((range) => range.start <= chunk.start && chunk.start + chunk.length <= range.end)).toBe(true);
  });

  it("trades a few unneeded columns for far fewer requests on a file of many narrow row groups", async () => {
    const count = 24000;
    const columnData = Array.from({ length: 60 }, (_, c) => ({
      name: c % 4 === 0 ? `want_${c}` : `skip_${c}`, type: "STRING" as const,
      data: Array.from({ length: count }, () => noise(6)),
    }));
    const bytes = parquetWriteBuffer({ codec: "SNAPPY", rowGroupSize: 1000, columnData });
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(24);
    const wanted = new Set(columnData.map((column) => column.name).filter((name) => name.startsWith("want_")));
    const plan = planParquetProjection(footer, wanted);
    const tight: { start: number; end: number }[] = [];
    for (const chunk of [...plan.chunks].sort((a, b) => a.start - b.start)) {
      const last = tight[tight.length - 1];
      if (last && chunk.start - last.end <= RANGE_MERGE_GAP) last.end = Math.max(last.end, chunk.start + chunk.length);
      else tight.push({ start: chunk.start, end: chunk.start + chunk.length });
    }
    const fetched = (ranges: { start: number; end: number }[]) => ranges.reduce((sum, range) => sum + range.end - range.start, 0);
    expect(tight.length).toBeGreaterThan(100);
    expect(plan.ranges.length).toBeLessThanOrEqual(tight.length / 4);
    expect(fetched(plan.ranges) + plan.ranges.length * RANGE_REQUEST_COST_BYTES)
      .toBeLessThan(fetched(tight) + tight.length * RANGE_REQUEST_COST_BYTES);
    for (const chunk of plan.chunks)
      expect(plan.ranges.some((range) => range.start <= chunk.start && chunk.start + chunk.length <= range.end)).toBe(true);
  });

  it("keeps only the selected row groups and the file's key-value metadata", async () => {
    const count = 3000;
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: 1000,
      kvMetadata: [{ key: "flp_summary", value: "3" }, { key: "flp_summary_layout", value: "{}" }],
      columnData: [
        { name: "a", type: "INT32", data: Array.from({ length: count }, (_, i) => i) },
        { name: "wide", type: "STRING", data: Array.from({ length: count }, () => noise(200)) },
        { name: "b", type: "STRING", data: Array.from({ length: count }, (_, i) => `b${i % 17}`) },
        { name: "c", type: "INT32", data: Array.from({ length: count }, (_, i) => i * 2) },
      ],
    });
    const source = ranged(bytes);
    const footer = await readParquetFooter(bytes.byteLength, source.fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(3);
    const plan = planParquetProjection(footer, new Set(["a", "b"]), (rowGroup) => rowGroup === 1);
    expect(new Set(plan.chunks.map((chunk) => chunk.rowGroup))).toEqual(new Set([1]));
    const group = footer.metadata.row_groups[1].columns;
    const chunkBytes = [0, 2].reduce((sum, c) => sum + Number(group[c].meta_data!.total_compressed_size), 0);
    expect(plan.neededBytes).toBe(chunkBytes);

    const parts = await fetchProjectedRanges(plan, source.fetchRange);
    expect(plan.ranges).toHaveLength(2);
    expect(parts.reduce((sum, part) => sum + part.byteLength, 0)).toBe(chunkBytes);

    const projected = assembleProjectedParquet(plan, parts);
    const metadata = parquetMetadata(projected);
    expect(metadata.row_groups).toHaveLength(1);
    expect(Number(metadata.num_rows)).toBe(1000);
    expect(metadata.key_value_metadata).toEqual([
      { key: "flp_summary", value: "3" }, { key: "flp_summary_layout", value: "{}" },
    ]);
    expect(await query({ "p.parquet": projected }, "SELECT a, b FROM read_parquet('p.parquet') ORDER BY a"))
      .toEqual(Array.from({ length: 1000 }, (_, i) => ({ a: 1000 + i, b: `b${(1000 + i) % 17}` })));
  });

  it("avoids collapsing uniform multi-row-group compacts into a single whole-file range", async () => {
    // 40 uniform row groups (> MAX_RANGES_PER_FILE = 32), each with a large (~80 KiB)
    // unneeded payload column between narrow wanted columns. Power-of-2 uniform gap doubling
    // previously jumped past the uniform gap and collapsed all 40 row groups into 1 range
    // covering ~98% of the file, triggering whole-file fallback in range-loader.
    const rowGroupSize = 500;
    const rowGroups = 40;
    const count = rowGroupSize * rowGroups;
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: count }, (_, i) => i % 10 === 0 ? 503 : 200) },
        { name: "wide_unneeded", type: "STRING", data: Array.from({ length: count }, () => noise(600)) },
      ],
    });
    const source = ranged(bytes);
    const footer = await readParquetFooter(bytes.byteLength, source.fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(rowGroups);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status"]));
    const plannedBytes = plan.ranges.reduce((sum, range) => sum + (range.end - range.start), 0);
    expect(plan.ranges.length).toBeLessThanOrEqual(MAX_RANGES_PER_FILE);
    expect(plan.ranges.length).toBeGreaterThan(1);
    expect(plannedBytes).toBeLessThan(bytes.byteLength * 0.55);
    for (const chunk of plan.chunks) {
      expect(plan.ranges.some((range) => range.start <= chunk.start && chunk.start + chunk.length <= range.end)).toBe(true);
    }
    const parts = await fetchProjectedRanges(plan, source.fetchRange);
    expect(await query({ "p.parquet": assembleProjectedParquet(plan, parts) },
      "SELECT count(*) AS n, count(*) FILTER (WHERE status = 503) AS errors FROM read_parquet('p.parquet')"))
      .toEqual([{ n: BigInt(count), errors: BigInt(count / 10) }]);
  });

  it("avoids swallowing wide unneeded columns on multi-row-group Cloud-shaped compacts", async () => {
    const rowGroupSize = 500;
    const rowGroups = 36;
    const count = rowGroupSize * rowGroups;
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "cache", type: "STRING", data: Array.from({ length: count }, (_, i) => i % 2 ? "HIT" : "MISS") },
        { name: "url", type: "STRING", data: Array.from({ length: count }, () => noise(60)) },
        { name: "proto", type: "STRING", data: Array.from({ length: count }, () => "HTTP/3") },
        { name: "ua", type: "STRING", data: Array.from({ length: count }, () => noise(80)) },
        { name: "referer", type: "STRING", data: Array.from({ length: count }, () => noise(60)) },
        { name: "digest", type: "STRING", data: Array.from({ length: count }, () => noise(64)) },
        { name: "edge", type: "STRING", data: Array.from({ length: count }, () => "1") },
        { name: "rid", type: "STRING", data: Array.from({ length: count }, () => noise(48)) },
        { name: "waf", type: "STRING", data: Array.from({ length: count }, () => "allow") },
      ],
    });
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(rowGroups);
    const plan = planParquetProjection(footer, new Set(["timestamp", "cache", "proto", "edge", "waf"]));
    const plannedBytes = plan.ranges.reduce((sum, range) => sum + (range.end - range.start), 0);
    expect(plan.ranges.length).toBeLessThanOrEqual(MAX_RANGES_PER_FILE);
    expect(plannedBytes).toBeLessThan(bytes.byteLength * 0.45);
  });

  it("coalesces medium inter-chunk gaps down to TARGET_RANGES_PER_FILE to cut HTTP 206s", async () => {
    // 18 row groups where each unneeded column chunk is ~50 KiB (above baseGap, below SOFT_MERGE_MAX_GAP),
    // shaped like /assets-shield compact files: soft coalescing should merge down toward TARGET_RANGES_PER_FILE
    // (4) rather than leaving 18 separate HTTP 206 range requests.
    const rowGroupSize = 500;
    const rowGroups = 18;
    const count = rowGroupSize * rowGroups;
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: count }, () => 200) },
        { name: "medium_unneeded", type: "STRING", data: Array.from({ length: count }, () => noise(110)) },
      ],
    });
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(rowGroups);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status"]));
    expect(TARGET_RANGES_PER_FILE).toBe(4);
    expect(plan.ranges.length).toBeLessThan(rowGroups);
    expect(plan.ranges.length).toBeLessThanOrEqual(4);
  });

  it("coalesces multi-row-group compact= files down to 4 ranges within 45% of file size", async () => {
    const rowGroupSize = 500;
    const rowGroups = 12;
    const count = rowGroupSize * rowGroups;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "gap", type: "STRING", data: Array.from({ length: count }, () => noise(190)) },
        { name: "status", type: "INT32", data: Array.from({ length: count }, () => 200) },
      ],
    });
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(rowGroups);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status"]), (rg) => rg >= 4);
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeLessThanOrEqual(TARGET_RANGES_PER_FILE);
    expect(plannedBytes).toBeLessThanOrEqual(Math.floor(bytes.byteLength * 0.45));
  });

  it("prunes row groups using Parquet column chunk statistics for include/exclude filters", async () => {
    const rowGroupSize = 200;
    const pops = [
      ...Array.from({ length: rowGroupSize }, () => "AMS"),
      ...Array.from({ length: rowGroupSize }, () => "IAD"),
      ...Array.from({ length: rowGroupSize }, () => "SJC"),
      ...Array.from({ length: rowGroupSize }, () => "SJC"),
    ];
    const statuses = [
      ...Array.from({ length: rowGroupSize }, () => 200),
      ...Array.from({ length: rowGroupSize }, () => 503),
      ...Array.from({ length: rowGroupSize }, () => 200),
      ...Array.from({ length: rowGroupSize }, () => 404),
    ];
    const edges = [
      ...Array.from({ length: rowGroupSize }, () => true),
      ...Array.from({ length: rowGroupSize }, () => true),
      ...Array.from({ length: rowGroupSize }, () => false),
      ...Array.from({ length: rowGroupSize }, () => true),
    ];
    const tags = [
      ...Array.from({ length: rowGroupSize }, () => null),
      ...Array.from({ length: rowGroupSize }, () => "canary"),
      ...Array.from({ length: rowGroupSize }, () => null),
      ...Array.from({ length: rowGroupSize }, () => "prod"),
    ];
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowGroupSize * 4 }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "pop", type: "STRING", data: pops },
        { name: "status", type: "INT32", data: statuses },
        { name: "edge", type: "BOOLEAN", data: edges },
        { name: "tag", type: "STRING", data: tags },
      ],
    });
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(4);

    const byPop = planParquetProjection(
      footer,
      new Set(["timestamp", "pop"]),
      filterRowGroupFilter(footer.metadata, [{ field: "pop", mode: "include", values: ["IAD"] }]),
    );
    expect(byPop.rowGroups).toEqual([1]);

    const byStatus = planParquetProjection(
      footer,
      new Set(["timestamp", "status"]),
      filterRowGroupFilter(footer.metadata, [{ field: "status", mode: "include", values: ["503"] }]),
    );
    expect(byStatus.rowGroups).toEqual([1]);

    const byEdge = planParquetProjection(
      footer,
      new Set(["timestamp", "edge"]),
      filterRowGroupFilter(footer.metadata, [{ field: "edge", mode: "include", values: ["true"] }]),
    );
    expect(byEdge.rowGroups).toEqual([0, 1, 3]);

    const excludeSjc = planParquetProjection(
      footer,
      new Set(["timestamp", "pop"]),
      filterRowGroupFilter(footer.metadata, [{ field: "pop", mode: "exclude", values: ["SJC"] }]),
    );
    expect(excludeSjc.rowGroups).toEqual([0, 1]);

    const byTag = planParquetProjection(
      footer,
      new Set(["timestamp", "tag"]),
      filterRowGroupFilter(footer.metadata, [{ field: "tag", mode: "include", values: ["prod"] }]),
    );
    expect(byTag.rowGroups).toEqual([3]);

    const wildcard = planParquetProjection(
      footer,
      new Set(["timestamp", "pop"]),
      filterRowGroupFilter(footer.metadata, [
        { field: "pop", mode: "include", values: ["IA*"] },
        { field: "missing_col", mode: "include", values: ["x"] },
      ]),
    );
    expect(wildcard.rowGroups).toEqual([0, 1, 2, 3]);
  });

  it("rejects a footer whose chunk offsets fall outside the file", async () => {
    const bytes = fixture();
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(() => planParquetProjection({ ...footer, size: footer.footerLength + 100 }, new Set(["url"])))
      .toThrow(/outside the file/);
  });
});

describe("whole-file reads of small finished-hour files", () => {
  const smallFile = () => parquetWriteBuffer({
    codec: "SNAPPY",
    rowGroupSize: 200,
    columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 4000 }, (_, i) => new Date(1700000000000 + i * 1000)) },
      { name: "wide", type: "STRING", data: Array.from({ length: 4000 }, () => noise(400)) },
      { name: "status", type: "INT32", data: Array.from({ length: 4000 }, (_, i) => i % 11 ? 200 : 503) },
    ],
  });
  const reader = (bytes: ArrayBuffer) => {
    const calls = { ranges: 0, files: 0 };
    const read = projectedReader({
      cacheScope: "t",
      fetchRange: async (_file, start, end) => {
        calls.ranges++;
        return bytes.slice(start, end);
      },
      fetchFile: async () => {
        calls.files++;
        return { bytes: bytes.slice(0), cached: false };
      },
    }, ["timestamp", "status"]);
    return { calls, read };
  };
  const entry = (bytes: ArrayBuffer, endMs: number) => ({
    key: "processed/request/f.parquet",
    start: new Date(endMs - 600_000).toISOString(),
    end: new Date(endMs).toISOString(),
    size: bytes.byteLength,
    rows: 4000,
  });

  it("fetches a closed-hour file below the threshold once, with no footer or column ranges", async () => {
    const bytes = smallFile();
    expect(bytes.byteLength).toBeGreaterThan(256 * 1024);
    const { calls, read } = reader(bytes);
    const projected = await (await read(entry(bytes, Date.now() - 2 * 3_600_000))).read();
    expect(calls).toEqual({ ranges: 0, files: 1 });
    expect(projected.downloaded).toBe(bytes.byteLength);
    expect(await query({ "p.parquet": projected.bytes },
      "SELECT count(*)::INT AS n, count(*) FILTER (WHERE status = 503)::INT AS errors FROM 'p.parquet'"))
      .toEqual([{ n: 4000, errors: 364 }]);
    expect(parquetMetadata(projected.bytes).schema.slice(1).map((field) => field.name)).toEqual(["timestamp", "status"]);
  });

  it("keeps footer-planned ranges for an open-hour file above the small-file size", async () => {
    const bytes = smallFile();
    const { calls, read } = reader(bytes);
    await (await read(entry(bytes, Date.now() + 60_000))).read();
    expect(calls.files).toBe(0);
    expect(calls.ranges).toBeGreaterThan(1);
  });
});

describe("query schemas from footers", () => {
  const typed = (timestamp: Record<string, unknown>, n = 1) => parquetWriteBuffer({
    rowGroupSize: 100,
    schema: [
      { name: "root", num_children: 3 },
      { name: "timestamp", repetition_type: "OPTIONAL", ...timestamp },
      { name: "status", type: "INT32", repetition_type: "OPTIONAL" },
      { name: "wide", type: "BYTE_ARRAY", repetition_type: "OPTIONAL", logical_type: { type: "STRING" } },
    ] as SchemaElement[],
    columnData: [
      { name: "timestamp", data: Array.from({ length: n }, (_, i) => timestamp.type === "BYTE_ARRAY" ? `t${i}`
        : timestamp.logical_type ? new Date(1700000000000 + i * 1000) : BigInt(1700000000000 + i * 1000)) },
      { name: "status", data: Array.from({ length: n }, (_, i) => (i % 5 ? 200 : 503)) },
      { name: "wide", data: Array.from({ length: n }, () => noise(300)) },
    ],
  });
  const describeFile = async (bytes: ArrayBuffer) =>
    (await query({ "f.parquet": bytes }, "DESCRIBE SELECT * FROM read_parquet('f.parquet')"))
      .map((row) => [row.column_name, row.column_type]);

  it("names DuckDB's timestamp type when the footer settles it, and nothing otherwise", async () => {
    const logical = (isAdjustedToUTC: boolean, unit: string) =>
      ({ type: "INT64", logical_type: { type: "TIMESTAMP", isAdjustedToUTC, unit } });
    for (const timestamp of [logical(true, "MILLIS"), logical(false, "MILLIS"), logical(true, "MICROS"), logical(false, "MICROS")]) {
      const bytes = typed(timestamp);
      const described = await describeFile(bytes);
      const schema = parquetQuerySchema(parquetMetadata(bytes).schema);
      expect(schema?.columns).toEqual(described.map(([name]) => name));
      expect(schema?.timestampType, JSON.stringify(timestamp)).toBe(described[0][1]);
    }
    for (const timestamp of [
      logical(true, "NANOS"),
      { type: "INT64", converted_type: "TIMESTAMP_MILLIS" },
      { type: "INT64" },
      { type: "BYTE_ARRAY", logical_type: { type: "STRING" } },
    ]) {
      expect(parquetQuerySchema(parquetMetadata(typed(timestamp)).schema), JSON.stringify(timestamp)).toBeNull();
    }
    const utc = parquetQuerySchema(parquetMetadata(typed(logical(true, "MILLIS"))).schema)!;
    expect(parquetQuerySchema(parquetMetadata(typed(logical(true, "MILLIS"), 3)).schema)!.signature).toBe(utc.signature);
    expect(parquetQuerySchema(parquetMetadata(typed(logical(true, "MICROS"))).schema)!.signature).not.toBe(utc.signature);
  });

  it("describes the file a projected read rebuilds, by ranges or from a whole read", async () => {
    const bytes = typed({ type: "INT64", logical_type: { type: "TIMESTAMP", isAdjustedToUTC: true, unit: "MILLIS" } }, 2000);
    expect(bytes.byteLength).toBeGreaterThan(256 * 1024);
    const read = projectedReader({
      cacheScope: "t",
      fetchRange: async (_file, start, end) => bytes.slice(start, end),
      fetchFile: async () => ({ bytes: bytes.slice(0), cached: false }),
    }, ["timestamp", "status"]);
    for (const endMs of [Date.now() - 2 * 3_600_000, Date.now() + 60_000]) {
      const projected = await (await read({
        key: "processed/request/f.parquet",
        start: new Date(endMs - 600_000).toISOString(),
        end: new Date(endMs).toISOString(),
        size: bytes.byteLength,
        rows: 2000,
      })).read();
      expect(projected.schema).toEqual(parquetQuerySchema(parquetMetadata(projected.bytes).schema));
      expect(projected.schema?.columns).toEqual(["timestamp", "status"]);
      expect(projected.schema?.timestampType).toBe("TIMESTAMP WITH TIME ZONE");
    }
  });

  it("passes canonical wholeFileIdentity to fetchFile on whole-first reads so range-loader shares the cache entry", async () => {
    const bytes = typed({ type: "INT64", logical_type: { type: "TIMESTAMP", isAdjustedToUTC: true, unit: "MILLIS" } }, 200);
    const seenModes: Array<{ identity?: string } | undefined> = [];
    const read = projectedReader({
      cacheScope: "fixture-session:svc-a",
      fetchRange: async (_file, start, end) => bytes.slice(start, end),
      fetchFile: async (_key, _sig, mode) => {
        seenModes.push(mode);
        return { bytes: bytes.slice(0), cached: false };
      },
    }, ["timestamp", "status"]);
    const entry = {
      key: "processed/request/f.parquet",
      start: new Date(Date.now() - 600_000).toISOString(),
      end: new Date(Date.now() - 60_000).toISOString(),
      size: bytes.byteLength,
      rows: 200,
      etag: "\"etag-shared\"",
    };
    await (await read(entry)).read();
    expect(seenModes).toEqual([
      { identity: JSON.stringify(["fixture-session:svc-a", "request", entry.key, "\"etag-shared\"", bytes.byteLength, ""]), expectedEtag: entry.etag },
    ]);
  });

  it("shouldFallbackToWhole caps high HTTP 206 fan-out while preserving narrow range reads", () => {
    const planWith = (rangeCount: number) => ({
      ranges: Array.from({ length: rangeCount }, (_, i) => ({ start: i * 100, end: i * 100 + 50 })),
    });
    const fileSize = 4 * 1024 * 1024;
    const largeFile = 20 * 1024 * 1024;
    expect(shouldFallbackToWhole(planWith(0), fileSize, 0)).toBe(false);
    expect(shouldFallbackToWhole(planWith(1), fileSize, Math.ceil(fileSize * 0.85))).toBe(true);
    expect(shouldFallbackToWhole(planWith(7), fileSize, Math.floor(fileSize * 0.45))).toBe(false);
    // Medium compacts (<= 8 MiB) stay ranged at 8–15 ranges unless planned bytes >= 60%,
    // preventing multi-second whole-file downloads after footer probes on 4–8 MiB compacts.
    expect(shouldFallbackToWhole(planWith(8), fileSize, Math.floor(fileSize * 0.35))).toBe(false);
    expect(shouldFallbackToWhole(planWith(8), fileSize, Math.floor(fileSize * 0.55))).toBe(false);
    expect(shouldFallbackToWhole(planWith(8), fileSize, Math.ceil(fileSize * 0.60))).toBe(true);
    expect(shouldFallbackToWhole(planWith(8), fileSize, Math.floor(fileSize * 0.10))).toBe(false);
    expect(shouldFallbackToWhole(planWith(13), 1_650_000, Math.floor(1_650_000 * 0.37))).toBe(false);
    // Sub-4 MiB compacts at 8–15 ranges fall back to whole GET at >= 45% to avoid high HTTP 206 fan-out.
    expect(shouldFallbackToWhole(planWith(8), 1_650_000, Math.floor(1_650_000 * 0.44))).toBe(false);
    expect(shouldFallbackToWhole(planWith(8), 1_650_000, Math.ceil(1_650_000 * 0.45))).toBe(true);
    expect(shouldFallbackToWhole(planWith(10), 2 * 1024 * 1024, Math.floor(2 * 1024 * 1024 * 0.55))).toBe(true);
    expect(shouldFallbackToWhole(planWith(7), 2 * 1024 * 1024, Math.floor(2 * 1024 * 1024 * 0.55))).toBe(true);
    expect(shouldFallbackToWhole(planWith(5), Math.floor(2.6 * 1024 * 1024), Math.ceil(2.6 * 1024 * 1024 * 0.45))).toBe(true);
    expect(shouldFallbackToWhole(planWith(4), Math.floor(2.6 * 1024 * 1024), Math.ceil(2.6 * 1024 * 1024 * 0.45))).toBe(false);
    expect(shouldFallbackToWhole(planWith(5), 6 * 1024 * 1024, Math.ceil(6 * 1024 * 1024 * 0.60))).toBe(true);
    expect(shouldFallbackToWhole(planWith(4), 6 * 1024 * 1024, Math.ceil(6 * 1024 * 1024 * 0.60))).toBe(false);
    expect(shouldFallbackToWhole(planWith(5), 10 * 1024 * 1024, Math.floor(10 * 1024 * 1024 * 0.40))).toBe(false);
    // High fan-out (16-23 ranges) keeps the 30% floor so narrow projections stay ranged.
    expect(shouldFallbackToWhole(planWith(16), fileSize, Math.floor(fileSize * 0.19))).toBe(false);
    expect(shouldFallbackToWhole(planWith(16), 7 * 1024 * 1024, Math.floor(7 * 1024 * 1024 * 0.05))).toBe(false);
    expect(shouldFallbackToWhole(planWith(16), fileSize, Math.floor(fileSize * 0.25))).toBe(false);
    expect(shouldFallbackToWhole(planWith(16), fileSize, Math.ceil(fileSize * 0.30))).toBe(true);
    const eightMibFile = 8 * 1024 * 1024;
    const mediumLargeFile = 12 * 1024 * 1024;
    const sixteenMibFile = 16 * 1024 * 1024;
    expect(shouldFallbackToWhole(planWith(23), fileSize, Math.floor(fileSize * 0.29))).toBe(false);
    expect(shouldFallbackToWhole(planWith(23), eightMibFile, Math.floor(eightMibFile * 0.29))).toBe(false);
    expect(shouldFallbackToWhole(planWith(23), eightMibFile, Math.ceil(eightMibFile * 0.30))).toBe(true);
    expect(shouldFallbackToWhole(planWith(23), mediumLargeFile, Math.floor(mediumLargeFile * 0.29))).toBe(false);
    expect(shouldFallbackToWhole(planWith(23), sixteenMibFile, Math.floor(sixteenMibFile * 0.29))).toBe(false);
    expect(shouldFallbackToWhole(planWith(8), largeFile, Math.ceil(largeFile * 0.60))).toBe(true);
    expect(shouldFallbackToWhole(planWith(8), largeFile, Math.floor(largeFile * 0.55))).toBe(false);
    expect(shouldFallbackToWhole(planWith(12), mediumLargeFile, Math.floor(mediumLargeFile * 0.35))).toBe(false);
    expect(shouldFallbackToWhole(planWith(16), largeFile, Math.ceil(largeFile * 0.45))).toBe(true);
    expect(shouldFallbackToWhole(planWith(16), largeFile, Math.floor(largeFile * 0.35))).toBe(false);
    // Extreme fan-out (>= 24 ranges) falls back to whole on <= 16 MiB regardless of byte ratio.
    expect(shouldFallbackToWhole(planWith(24), eightMibFile, Math.floor(eightMibFile * 0.05))).toBe(true);
    expect(shouldFallbackToWhole(planWith(24), eightMibFile, Math.floor(eightMibFile * 0.29))).toBe(true);
    expect(shouldFallbackToWhole(planWith(24), mediumLargeFile, Math.floor(mediumLargeFile * 0.05))).toBe(true);
    expect(shouldFallbackToWhole(planWith(24), mediumLargeFile, Math.floor(mediumLargeFile * 0.29))).toBe(true);
    expect(shouldFallbackToWhole(planWith(24), sixteenMibFile, Math.floor(sixteenMibFile * 0.05))).toBe(true);
    expect(shouldFallbackToWhole(planWith(24), sixteenMibFile + 1, Math.floor((sixteenMibFile + 1) * 0.29))).toBe(false);
    expect(shouldFallbackToWhole(planWith(24), largeFile, Math.ceil(largeFile * 0.30))).toBe(true);
    expect(shouldFallbackToWhole(planWith(24), largeFile, Math.floor(largeFile * 0.20))).toBe(false);
  });

  it("keeps a narrow 16-23 range multi-cluster compact ranged instead of inflating past the fallback threshold in Pass 2", async () => {
    const rgRows = 500;
    const rowGroups = 11;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-12-24T04:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: totalRows }, () => noise(100)) },
        { name: "wide0", type: "STRING", data: Array.from({ length: totalRows }, () => noise(350)) },
        { name: "proto", type: "STRING", data: Array.from({ length: totalRows }, () => noise(100)) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => true) },
        { name: "wide1", type: "STRING", data: Array.from({ length: totalRows }, () => noise(350)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThan(8 * 1024 * 1024);
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status", "cache", "proto", "edge"]));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeLessThan(rowGroups * 2);
    expect(plannedBytes).toBeLessThan(bytes.byteLength * WHOLE_FALLBACK_FANOUT_MIN_RATIO);
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(false);
  });

  it("coalesces high-range-count sparse plans to a bounded mid-cap instead of reverting to unmerged Pass 1", async () => {
    const rgRows = 550;
    const rowGroups = 16;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-12-24T06:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "g1", type: "STRING", data: Array.from({ length: totalRows }, () => noise(62)) },
        { name: "c2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(20)) },
        { name: "g2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(62)) },
        { name: "c3", type: "STRING", data: Array.from({ length: totalRows }, () => noise(20)) },
        { name: "inter", type: "STRING", data: Array.from({ length: totalRows }, () => noise(316)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThan(8 * 1024 * 1024);
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "c2", "c3"]));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeLessThanOrEqual(MAX_PASS1_FALLBACK_RANGES);
    expect(plannedBytes).toBeLessThan(bytes.byteLength * 0.45);
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(false);
    const parts = await fetchProjectedRanges(plan, ranged(bytes).fetchRange);
    expect(await query({ "s.parquet": assembleProjectedParquet(plan, parts) },
      "SELECT count(*)::INT AS n FROM 's.parquet'")).toEqual([{ n: totalRows }]);
  });

  it("keeps extreme-fanout sparse plans >= 24 ranges when merging to the mid-cap would exceed 0.45 so callers fall back whole", async () => {
    const rgRows = 550;
    const rowGroups = 18;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-12-24T06:30:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "g1", type: "STRING", data: Array.from({ length: totalRows }, () => noise(68)) },
        { name: "c2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(20)) },
        { name: "g2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(68)) },
        { name: "c3", type: "STRING", data: Array.from({ length: totalRows }, () => noise(20)) },
        { name: "inter", type: "STRING", data: Array.from({ length: totalRows }, () => noise(296)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(4 * 1024 * 1024);
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "c2", "c3"]));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeGreaterThanOrEqual(24);
    expect(plannedBytes).toBeLessThan(bytes.byteLength * WHOLE_FALLBACK_FANOUT_MIN_RATIO);
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(true);
  });

  it("falls back to shared tail-stitched derived whole in projectedReader on high-fan-out multi-row-group compacts", async () => {
    const rgRows = 500;
    const rowGroups = 20;
    const totalRows = rgRows * rowGroups;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => noise(260)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => noise(260)) },
        { name: "ja4", type: "STRING", data: Array.from({ length: totalRows }, (_, i) => `t13d${i % 19}`) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => (i % 10 === 0 ? 503 : 200)) },
      ],
    });
    const entry = {
      key: "processed/request/year=2026/month=11/day=24/hour=07/catalog1/compact.parquet",
      start: new Date(1700000000000).toISOString(),
      end: new Date(Date.now() + 60_000).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: "\"etag-sec\"",
    };
    expect(readsWholeFirst(entry)).toBe(false);
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);

    const wholeCache = new Map<string, ArrayBuffer>();
    const derivedCache = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    let networkWholeFetches = 0;
    const dataRangeCalls: { start: number; end: number }[] = [];
    const source = {
      cacheScope: "fixture-session:svc-sec",
      hasFile: async (_key: string, mode?: { identity?: string }) => wholeCache.has(mode?.identity ?? ""),
      fetchRange: async (_file: unknown, start: number, end: number) => {
        if (end < bytes.byteLength) dataRangeCalls.push({ start, end });
        return bytes.slice(start, end);
      },
      fetchFile: async (_key: string, _sig?: AbortSignal, mode?: { identity?: string }) => {
        const id = mode?.identity ?? "";
        const hit = wholeCache.get(id);
        if (hit) return { bytes: hit.slice(0), cached: true };
        networkWholeFetches++;
        wholeCache.set(id, bytes.slice(0));
        return { bytes: bytes.slice(0), cached: false };
      },
      readDerivedFile: async (key: string, identity: string) => {
        const hit = derivedCache.get(JSON.stringify([key, identity]));
        if (!hit) return null;
        return { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) };
      },
      writeDerivedFile: async (key: string, identity: string, data: ArrayBuffer, meta: string) => {
        derivedCache.set(JSON.stringify([key, identity]), { bytes: data.slice(0), meta });
      },
    };

    const bundleRead = projectedReader(source, ["timestamp", "ua", "status"]);
    const threatRead = projectedReader(source, ["timestamp", "ja4", "status"]);

    const bundleProj = await (await bundleRead(entry)).read();
    const threatProj = await (await threatRead(entry)).read();

    expect(networkWholeFetches).toBe(0);
    expect(dataRangeCalls).toEqual([{ start: 0, end: footer.tail!.start }]);
    expect(threatProj.cached).toBe(true);
    expect(threatProj.downloaded).toBe(0);
    expect(await query({ "b.parquet": bundleProj.bytes }, "SELECT count(*)::INT AS n FROM 'b.parquet'"))
      .toEqual([{ n: totalRows }]);
    expect(await query({ "t.parquet": threatProj.bytes }, "SELECT count(*)::INT AS n FROM 't.parquet'"))
      .toEqual([{ n: totalRows }]);
  });

  it("coalesces a single pruned row group in a large compact into one HTTP 206 range", async () => {
    // 10 row groups where only the last row group matches the window; intra-row-group gaps
    // (~50 KiB) are above baseGap (32 KiB) but below SOFT_MERGE_MAX_GAP (128 KiB), and the
    // pruned row group is < 15% of the file, so Pass 2 collapses all chunks into 1 range.
    const rowGroupSize = 500;
    const rowGroups = 10;
    const count = rowGroupSize * rowGroups;
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: count }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "gap1", type: "STRING", data: Array.from({ length: count }, () => noise(110)) },
        { name: "status", type: "INT32", data: Array.from({ length: count }, () => 200) },
        { name: "gap2", type: "STRING", data: Array.from({ length: count }, () => noise(110)) },
        { name: "edge", type: "STRING", data: Array.from({ length: count }, () => "1") },
        { name: "wide_unneeded", type: "STRING", data: Array.from({ length: count }, () => noise(300)) },
      ],
    });
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(rowGroups);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status", "edge"]), (rg) => rg === rowGroups - 1);
    expect(plan.rowGroups).toEqual([rowGroups - 1]);
    expect(plan.ranges).toHaveLength(1);
    const plannedBytes = plan.ranges[0].end - plan.ranges[0].start;
    expect(plannedBytes).toBeLessThan(bytes.byteLength * 0.15);
  });

  it("prefersWholeForWideProjection gates on column count, file size, and window overlap", () => {
    const startMs = Date.parse("2026-11-25T04:04:00Z");
    const endMs = Date.parse("2026-11-25T04:32:00Z");
    const compact = { size: 20 * 1024 * 1024, start: new Date(startMs).toISOString(), end: new Date(endMs).toISOString() };

    expect(prefersWholeForWideProjection(compact, 20, { fromMs: startMs + 9_000, toMs: endMs + 3_600_000 })).toBe(false);
    expect(prefersWholeForWideProjection(compact, 16)).toBe(false);
    expect(prefersWholeForWideProjection(compact, 15, { fromMs: startMs + 9_000, toMs: endMs + 3_600_000 })).toBe(false);
    expect(prefersWholeForWideProjection(compact, 11, { fromMs: startMs + 9_000, toMs: endMs + 3_600_000 })).toBe(false);
    expect(prefersWholeForWideProjection(compact, 20, { fromMs: endMs - 4 * 60_000, toMs: endMs + 3_600_000 })).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 40 * 1024 * 1024 }, 20)).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 6 * 1024 * 1024 }, 20)).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 7 * 1024 * 1024 }, 20)).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 7 * 1024 * 1024 }, 30)).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 12 * 1024 * 1024 }, 30)).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 12 * 1024 * 1024 + 1 }, 30)).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 8 * 1024 * 1024 }, 25, { fromMs: startMs + 9_000, toMs: endMs + 3_600_000 })).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 8 * 1024 * 1024 }, 25, { fromMs: endMs - 4 * 60_000, toMs: endMs + 3_600_000 })).toBe(false);
    expect(prefersWholeForWideProjection({ ...compact, size: 5 * 1024 * 1024 }, 30)).toBe(true);
  });

  it("reads a high-overlap boundary compact whole-first on wide projections without footer probes", async () => {
    const prevClosedLimit = wholeReadLimits.closedHourUpToBytes;
    wholeReadLimits.closedHourUpToBytes = 2 * 1024 * 1024;
    try {
      const rgRows = 500;
      const rowGroups = 6;
      const totalRows = rgRows * rowGroups;
      const startMs = 1795579440_000;
      const stepMs = 500;
      const endMs = startMs + totalRows * stepMs;
      const bytes = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: rgRows,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
          { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
          { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => noise(400)) },
          { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => noise(400)) },
        ],
      });
      expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
      const entry = {
        key: "processed/request/year=2026/month=11/day=25/hour=04/catalog1/compact-edge.parquet",
        start: new Date(startMs).toISOString(),
        end: new Date(endMs).toISOString(),
        size: bytes.byteLength,
        rows: totalRows,
        etag: "\"etag-edge\"",
      };
      const wideCols = [
        "timestamp", "status", "cache", "resp_bytes", "edge", "url",
        "ua", "referer", "ip", "host", "country", "asn",
        "pop", "method", "proto", "tls",
      ];
      let rangeCalls = 0;
      let fileCalls = 0;
      const source = {
        cacheScope: "fixture-session:svc-edge",
        fetchRange: async (_file: unknown, start: number, end: number) => {
          rangeCalls++;
          return bytes.slice(start, end);
        },
        fetchFile: async () => {
          fileCalls++;
          return { bytes: bytes.slice(0), cached: false };
        },
      };

      // High overlap (99%): skips footer probes and downloads once via fetchFile.
      const highOverlap = projectedReader(source, wideCols, undefined, { fromMs: startMs + 9_000, toMs: endMs + 3_600_000 });
      const highResult = await (await highOverlap(entry)).read();
      expect(fileCalls).toBe(1);
      expect(rangeCalls).toBe(0);
      expect(await query({ "h.parquet": highResult.bytes }, "SELECT count(*)::INT AS n FROM 'h.parquet'"))
        .toEqual([{ n: totalRows }]);

      // Low overlap (~15%): stays on footer + range reads and avoids downloading the whole file.
      rangeCalls = 0;
      fileCalls = 0;
      const lowOverlap = projectedReader(source, wideCols, undefined, {
        fromMs: endMs - Math.floor((endMs - startMs) * 0.15),
        toMs: endMs + 3_600_000,
      });
      const lowResult = await (await lowOverlap(entry)).read();
      expect(fileCalls).toBe(0);
      expect(rangeCalls).toBeGreaterThan(0);
      const [{ n: lowRows }] = await query({ "l.parquet": lowResult.bytes }, "SELECT count(*)::INT AS n FROM 'l.parquet'") as [{ n: number }];
      expect(lowRows).toBeGreaterThan(0);
      expect(lowRows).toBeLessThan(totalRows);
    } finally {
      wholeReadLimits.closedHourUpToBytes = prevClosedLimit;
    }
  });

  it("uses 512 KiB tail probes for >= 4 MiB files and keeps open-hour compact= files above 256 KiB ranged", () => {
    expect(defaultFooterProbeBytes(100 * 1024)).toBe(SMALL_FOOTER_PROBE_BYTES);
    expect(defaultFooterProbeBytes(1024 * 1024)).toBe(FOOTER_PROBE_BYTES);
    expect(defaultFooterProbeBytes(4 * 1024 * 1024)).toBe(LARGE_FOOTER_PROBE_BYTES);

    const nowMs = Date.parse("2026-11-25T10:53:00Z");
    const openEnd = "2026-11-25T10:24:00Z";
    const closedEnd = "2026-11-25T09:59:00Z";
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=10/compact=1795601880-1795602240-c16-n8012-abc.parquet",
      end: openEnd,
      size: 256 * 1024,
    }, nowMs)).toBe(true);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=10/compact=1795601880-1795602240-c16-n8012-abc.parquet",
      end: openEnd,
      size: 1_200_000,
    }, nowMs)).toBe(false);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=10/compact=1795601520-1795602120-c32-n42943-abc.parquet",
      end: openEnd,
      size: 5 * 1024 * 1024,
    }, nowMs)).toBe(false);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=10/compact=1795601520-1795602120-c32-n42943-abc.parquet",
      end: openEnd,
      size: 6 * 1024 * 1024,
    }, nowMs)).toBe(false);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=10/compact=1795601520-1795602120-c32-n42943-abc.parquet",
      end: openEnd,
      size: 7 * 1024 * 1024,
    }, nowMs)).toBe(false);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=09/compact=1795601520-1795602120-c32-n42943-abc.parquet",
      end: closedEnd,
      size: 1_200_000,
    }, nowMs)).toBe(true);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=09/compact=1795601520-1795602120-c32-n42943-abc.parquet",
      end: closedEnd,
      size: 6 * 1024 * 1024,
    }, nowMs)).toBe(true);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=09/compact=1795601520-1795602120-c32-n42943-abc.parquet",
      end: closedEnd,
      size: 7 * 1024 * 1024,
    }, nowMs)).toBe(false);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=10/compact=1795601520-1795602120-c32-n42943-abc.parquet",
      end: "",
      size: 1_200_000,
    }, nowMs)).toBe(false);
    expect(readsWholeFirst({
      key: "processed/request/year=2026/month=11/day=25/hour=10/window=1795602240.parquet",
      end: openEnd,
      size: 1_200_000,
    }, nowMs)).toBe(false);
  });

  it("projects 11-20 columns via footer+ranges on a ~12 MiB compact= file instead of blind whole-file HTTP 200", async () => {
    const rgRows = 500;
    const rowGroups = 16;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-11-25T04:00:00Z");
    const stepMs = 1000;
    const endMs = startMs + totalRows * stepMs;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "cache", type: "STRING", data: Array.from({ length: totalRows }, () => "HIT") },
        { name: "resp_bytes", type: "INT32", data: Array.from({ length: totalRows }, () => 1024) },
        { name: "edge", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => true) },
        { name: "pop", type: "STRING", data: Array.from({ length: totalRows }, () => "IAD") },
        { name: "country", type: "STRING", data: Array.from({ length: totalRows }, () => "US") },
        { name: "proto", type: "STRING", data: Array.from({ length: totalRows }, () => "HTTP/2") },
        { name: "tls", type: "STRING", data: Array.from({ length: totalRows }, () => "TLSv1.3") },
        { name: "method", type: "STRING", data: Array.from({ length: totalRows }, () => "GET") },
        { name: "host", type: "STRING", data: Array.from({ length: totalRows }, () => "example.com") },
        { name: "wide_url", type: "STRING", data: Array.from({ length: totalRows }, () => noise(500)) },
        { name: "wide_ua", type: "STRING", data: Array.from({ length: totalRows }, () => noise(500)) },
        { name: "wide_referer", type: "STRING", data: Array.from({ length: totalRows }, () => noise(500)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(11 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThan(14 * 1024 * 1024);
    const entry = {
      key: "processed/request/year=2026/month=11/day=25/hour=04/compact=1795579200-1795587200-c16-n8000-abc.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: "\"etag-12mib\"",
    };
    const narrow11Cols = [
      "timestamp", "status", "cache", "resp_bytes", "edge",
      "pop", "country", "proto", "tls", "method", "host",
    ];
    let rangeCalls = 0;
    let fileCalls = 0;
    const source = {
      cacheScope: "fixture-session:svc-12mib",
      fetchRange: async (_file: unknown, start: number, end: number) => {
        rangeCalls++;
        return bytes.slice(start, end);
      },
      fetchFile: async () => {
        fileCalls++;
        return { bytes: bytes.slice(0), cached: false };
      },
    };

    const read11 = projectedReader(source, narrow11Cols, undefined, { fromMs: startMs, toMs: endMs });
    const projected11 = await (await read11(entry)).read();
    expect(fileCalls).toBe(0);
    expect(rangeCalls).toBeGreaterThan(0);
    expect(projected11.downloaded).toBeLessThan(bytes.byteLength * 0.45);
    expect(await query({ "p11.parquet": projected11.bytes }, "SELECT count(*)::INT AS n FROM 'p11.parquet'"))
      .toEqual([{ n: totalRows }]);

    rangeCalls = 0;
    fileCalls = 0;
    resetProjectedReadCache();
    const mid15Cols = [...narrow11Cols, "col12", "col13", "col14", "col15"];
    const read15 = projectedReader(source, mid15Cols, undefined, { fromMs: startMs, toMs: endMs });
    const projected15 = await (await read15(entry)).read();
    expect(fileCalls).toBe(0);
    expect(rangeCalls).toBeGreaterThan(0);
    expect(projected15.downloaded).toBeLessThan(bytes.byteLength * 0.45);

    rangeCalls = 0;
    fileCalls = 0;
    resetProjectedReadCache();
    const wide20Cols = [
      ...mid15Cols, "col16", "col17", "col18", "col19", "col20",
    ];
    const read20 = projectedReader(source, wide20Cols, undefined, {
      fromMs: startMs + Math.floor((endMs - startMs) * 0.25),
      toMs: endMs,
    });
    const projected20 = await (await read20(entry)).read();
    expect(fileCalls).toBe(0);
    expect(rangeCalls).toBeGreaterThan(0);
    expect(projected20.downloaded).toBeLessThan(bytes.byteLength * 0.45);
    expect(await query({ "p20.parquet": projected20.bytes }, "SELECT count(*)::INT AS n FROM 'p20.parquet'"))
      .toEqual([{ n: 6000 }]);
  });

  it("holds >2 MiB whole-file reads in projectedReader behind active summaries and caps concurrency at 2", async () => {
    const rgRows = 500;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-11-25T11:00:00Z");
    const stepMs = 500;
    const endMs = startMs + totalRows * stepMs;
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => noise(400)) },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => noise(400)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);

    let inFlight = 0;
    let peak = 0;
    let startedWhileSummary = 0;
    let summaryActive = true;
    const priorities: (RequestPriority | undefined)[] = [];
    const source = {
      cacheScope: "fixture-session:svc-lanes",
      fetchRange: async (_file: unknown, start: number, end: number) => bytes.slice(start, end),
      fetchFile: async (_key: string, _signal?: AbortSignal, mode?: { priority?: RequestPriority }) => {
        if (summaryActive) startedWhileSummary++;
        priorities.push(mode?.priority);
        inFlight++;
        peak = Math.max(peak, inFlight);
        await new Promise((r) => setTimeout(r, 15));
        inFlight--;
        return { bytes: bytes.slice(0), cached: false };
      },
    };
    const entries = Array.from({ length: 4 }, (_, i) => ({
      key: `processed/request/year=2026/month=11/day=25/hour=11/compact=c4-n${i}.parquet`,
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: `"etag-${i}"`,
    }));

    let releaseSummary!: () => void;
    const summaryPromise = fetchLanes.run("summary", () => new Promise<void>((resolve) => {
      releaseSummary = () => {
        summaryActive = false;
        resolve();
      };
    }));
    const reader = projectedReader(source, ["timestamp", "status"]);
    const readsPromise = Promise.all(entries.map(async (entry) => (await reader(entry)).read()));

    await new Promise((r) => setTimeout(r, 20));
    expect(startedWhileSummary).toBe(0);
    releaseSummary();
    await summaryPromise;
    await readsPromise;

    expect(peak).toBe(2);
    expect(priorities).toEqual(["low", "low", "low", "low"]);
  });

  it("effectiveProjectedColumnCount collapses mutually-aliased schema names while keeping raw names for projection", () => {
    expect(effectiveProjectedColumnCount([
      "timestamp", "ts_ms",
      "cache_status", "cache",
      "resp_body_size", "resp_body_bytes", "resp_bytes",
      "time_elapsed_usec", "elapsed",
      "fastly_is_shield", "is_shield", "edge",
      "protocol", "proto",
      "is_ssl", "tls_version", "tls",
      "is_ipv6", "ipv6",
      "content_type", "resp_header_content_type",
      "waf_action", "ngwaf_decision",
      "bot_verified", "verified_bot",
      "_bot_name", "ngwaf_bot_name", "bot_category",
      "io_output_format", "ofmt",
      "io_input_format", "ifmt",
    ])).toBe(14);

    const summaryFilteredCols = valueScanColumns({
      sections: ["overview", "caching", "network"],
      filters: { status: { mode: "include", values: ["200"] } },
    })!;
    expect(summaryFilteredCols.length).toBe(25);
    expect(effectiveProjectedColumnCount(summaryFilteredCols)).toBe(13);

    const splitSummaryRawCols = valueScanColumns({
      sections: ["caching", "network"],
      filters: { status: { mode: "include", values: ["200"] } },
    })!;
    expect(splitSummaryRawCols.length).toBe(19);
    expect(effectiveProjectedColumnCount(splitSummaryRawCols)).toBe(9);

    const fullSevenSectionCols = valueScanColumns({})!;
    expect(fullSevenSectionCols.length).toBe(41);
    expect(effectiveProjectedColumnCount(fullSevenSectionCols)).toBe(23);

    const startMs = Date.parse("2026-11-25T04:00:00Z");
    const endMs = Date.parse("2026-11-25T05:00:00Z");
    const compact20Mib = {
      size: 20 * 1024 * 1024,
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
    };
    const window = { fromMs: startMs, toMs: endMs };
    expect(prefersWholeForWideProjection(compact20Mib, effectiveProjectedColumnCount(summaryFilteredCols), window)).toBe(false);
    expect(prefersWholeForWideProjection(compact20Mib, effectiveProjectedColumnCount(splitSummaryRawCols), window)).toBe(false);
    expect(prefersWholeForWideProjection(compact20Mib, effectiveProjectedColumnCount(fullSevenSectionCols), window)).toBe(false);
    const compact4Mib = { ...compact20Mib, size: 4 * 1024 * 1024 };
    const prevClosedLimit = wholeReadLimits.closedHourUpToBytes;
    wholeReadLimits.closedHourUpToBytes = 2 * 1024 * 1024;
    try {
      expect(prefersWholeForWideProjection(compact4Mib, effectiveProjectedColumnCount(fullSevenSectionCols), window)).toBe(true);
    } finally {
      wholeReadLimits.closedHourUpToBytes = prevClosedLimit;
    }

    expect(effectiveProjectedColumnCount([
      "resp_header_content_encoding", "content_encoding",
      "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt",
      "ploss", "client_ploss",
      "rtt_var", "tcpi_rtt_var", "client_tcpi_rttvar",
      "retrans", "tcpi_total_retrans", "client_tcpi_delta_retrans",
      "fastly_is_shield", "is_shield", "edge", "is_edge",
    ])).toBe(6);

    expect(ASSETS_SCAN_COLUMNS).toContain("_fla_source_fields_v1");
    expect(effectiveProjectedColumnCount(ASSETS_SCAN_COLUMNS)).toBe(12);
    expect(prefersWholeForWideProjection(compact20Mib, effectiveProjectedColumnCount(ASSETS_SCAN_COLUMNS), window)).toBe(false);
    const filteredAssetsCols = assetsScanColumns([
      { column: "status", operator: "=", value: "200" },
      { column: "cache_status", operator: "=", value: "HIT" },
      { column: "country", operator: "=", value: "US" },
      { column: "pop", operator: "=", value: "IAD" },
    ])!;
    expect(filteredAssetsCols).toContain("_fla_source_fields_v1");
    expect(effectiveProjectedColumnCount(filteredAssetsCols)).toBe(14);
    expect(prefersWholeForWideProjection(compact20Mib, effectiveProjectedColumnCount(filteredAssetsCols), window)).toBe(false);
  });

  it("keeps >6 MiB compacts projected via ranges for filtered Summary valueScanColumns while preserving aliases", async () => {
    const prevClosedLimit = wholeReadLimits.closedHourUpToBytes;
    wholeReadLimits.closedHourUpToBytes = 2 * 1024 * 1024;
    try {
      const rgRows = 500;
      const rowGroups = 6;
      const totalRows = rgRows * rowGroups;
      const startMs = Date.parse("2026-11-25T04:00:00Z");
      const endMs = startMs + totalRows * 1000;
      const bytes = parquetWriteBuffer({
        codec: "UNCOMPRESSED",
        rowGroupSize: rgRows,
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
          { name: "status", type: "INT32", data: Array.from({ length: totalRows }, () => 200) },
          { name: "cache_status", type: "STRING", data: Array.from({ length: totalRows }, () => "HIT") },
          { name: "resp_body_size", type: "INT32", data: Array.from({ length: totalRows }, () => 512) },
          { name: "time_elapsed_usec", type: "INT32", data: Array.from({ length: totalRows }, () => 1200) },
          { name: "protocol", type: "STRING", data: Array.from({ length: totalRows }, () => "HTTP/2") },
          { name: "tls_version", type: "STRING", data: Array.from({ length: totalRows }, () => "TLSv1.3") },
          { name: "ipv6", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => false) },
          { name: "fastly_is_shield", type: "BOOLEAN", data: Array.from({ length: totalRows }, () => false) },
          { name: "waf_action", type: "STRING", data: Array.from({ length: totalRows }, () => "ALLOW") },
          { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => noise(400)) },
          { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => noise(400)) },
        ],
      });
      expect(bytes.byteLength).toBeGreaterThan(2 * 1024 * 1024);
      const entry = {
        key: "processed/request/year=2026/month=11/day=25/hour=04/compact=summary-filtered.parquet",
        start: new Date(startMs).toISOString(),
        end: new Date(endMs).toISOString(),
        size: bytes.byteLength,
        rows: totalRows,
        etag: "\"etag-summary\"",
      };
      const summaryCols = valueScanColumns({
        sections: ["overview", "caching", "network"],
        filters: { status: { mode: "include", values: ["200"] } },
      })!;
      let rangeCalls = 0;
      let fileCalls = 0;
      const source = {
        cacheScope: "fixture-session:svc-value-summary",
        fetchRange: async (_file: unknown, start: number, end: number) => {
          rangeCalls++;
          return bytes.slice(start, end);
        },
        fetchFile: async () => {
          fileCalls++;
          return { bytes: bytes.slice(0), cached: false };
        },
      };

      const reader = projectedReader(source, summaryCols, undefined, { fromMs: startMs, toMs: endMs });
      const projected = await (await reader(entry)).read();
      expect(fileCalls).toBe(0);
      expect(rangeCalls).toBeGreaterThan(0);
      expect(projected.downloaded).toBeLessThan(bytes.byteLength * 0.45);
      expect(await query({ "v.parquet": projected.bytes },
        "SELECT count(*)::INT AS n, any_value(cache_status) AS cs, any_value(protocol) AS proto FROM 'v.parquet'"))
        .toEqual([{ n: totalRows, cs: "HIT", proto: "HTTP/2" }]);
    } finally {
      wholeReadLimits.closedHourUpToBytes = prevClosedLimit;
    }
  });

  it("keeps 10-14 range projections at <45% of >6 MiB compact= files ranged without whole-file fallback", async () => {
    const mediumLargeFile = 10 * 1024 * 1024;
    expect(shouldFallbackToWhole(
      { ranges: Array.from({ length: 10 }, (_, i) => ({ start: i * 100, end: i * 100 + 50 })) },
      mediumLargeFile,
      Math.floor(mediumLargeFile * 0.40),
    )).toBe(false);
    expect(shouldFallbackToWhole(
      { ranges: Array.from({ length: 14 }, (_, i) => ({ start: i * 100, end: i * 100 + 50 })) },
      mediumLargeFile,
      Math.floor(mediumLargeFile * 0.44),
    )).toBe(false);

    const rgRows = 650;
    const rowGroups = 14;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-11-26T04:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => (i % 10 === 0 ? 503 : 200)) },
        { name: "host", type: "STRING", data: Array.from({ length: totalRows }, () => noise(280)) },
        { name: "cache", type: "STRING", data: Array.from({ length: totalRows }, () => "HIT") },
        { name: "ua", type: "STRING", data: Array.from({ length: totalRows }, () => noise(320)) },
        { name: "url", type: "STRING", data: Array.from({ length: totalRows }, () => noise(320)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);

    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status", "host", "cache"]));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBe(14);
    expect(plannedBytes).toBeLessThan(bytes.byteLength * 0.45);
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(false);

    const entry = {
      key: "processed/request/year=2026/month=11/day=26/hour=04/compact=1795665600-1795669200-c14-n9100-abc.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(Date.now() + 60_000).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: "\"etag-14range\"",
    };
    let dataRangeCalls = 0;
    let fileCalls = 0;
    const source = {
      cacheScope: "fixture-session:svc-14range",
      fetchRange: async (_file: unknown, start: number, end: number) => {
        if (end < bytes.byteLength) dataRangeCalls++;
        return bytes.slice(start, end);
      },
      fetchFile: async () => {
        fileCalls++;
        return { bytes: bytes.slice(0), cached: false };
      },
    };
    const read = projectedReader(source, ["timestamp", "status", "host", "cache"]);
    const projected = await (await read(entry)).read();
    expect(fileCalls).toBe(0);
    expect(dataRangeCalls).toBe(14);
    expect(await query({ "c.parquet": projected.bytes },
      "SELECT count(*)::INT AS n, count(*) FILTER (WHERE status = 503)::INT AS errors FROM 'c.parquet'"))
      .toEqual([{ n: totalRows, errors: totalRows / 10 }]);
  });

  it("keeps 16-range projections at 22-25% of 6-8 MiB request compacts ranged without whole-file fallback", async () => {
    const rgRows = 500;
    const rowGroups = 16;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-12-24T05:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "status", type: "INT32", data: Array.from({ length: totalRows }, (_, i) => (i % 10 === 0 ? 503 : 200)) },
        { name: "meta", type: "STRING", data: Array.from({ length: totalRows }, () => noise(190)) },
        { name: "wide0", type: "STRING", data: Array.from({ length: totalRows }, () => noise(325)) },
        { name: "wide1", type: "STRING", data: Array.from({ length: totalRows }, () => noise(325)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);
    expect(bytes.byteLength).toBeLessThan(8 * 1024 * 1024);

    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "status", "meta"]));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBe(16);
    expect(plannedBytes / bytes.byteLength).toBeGreaterThanOrEqual(0.22);
    expect(plannedBytes / bytes.byteLength).toBeLessThanOrEqual(0.25);
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(false);

    const entry = {
      key: "processed/request/year=2026/month=12/day=24/hour=05/compact=request-value-filtered.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(Date.now() + 60_000).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: "\"etag-16range-value\"",
    };
    let dataRangeCalls = 0;
    let dataRangeBytes = 0;
    let fileCalls = 0;
    const source = {
      cacheScope: "fixture-session:svc-16range-value",
      fetchRange: async (_file: unknown, start: number, end: number) => {
        if (end < bytes.byteLength) {
          dataRangeCalls++;
          dataRangeBytes += end - start;
        }
        return bytes.slice(start, end);
      },
      fetchFile: async () => {
        fileCalls++;
        return { bytes: bytes.slice(0), cached: false };
      },
    };
    const read = projectedReader(source, ["timestamp", "status", "meta"]);
    const projected = await (await read(entry)).read();
    expect(fileCalls).toBe(0);
    // The 512 KiB footer tail probe can already cover the last row group's range.
    expect(dataRangeCalls).toBeGreaterThanOrEqual(15);
    expect(dataRangeCalls).toBeLessThanOrEqual(plan.ranges.length);
    expect(dataRangeBytes).toBeGreaterThan(0);
    expect(dataRangeBytes).toBeLessThanOrEqual(plannedBytes);
    expect(dataRangeBytes).toBeLessThan(bytes.byteLength * 0.30);
    expect(await query({ "v.parquet": projected.bytes },
      "SELECT count(*)::INT AS n, count(*) FILTER (WHERE status = 503)::INT AS errors FROM 'v.parquet'"))
      .toEqual([{ n: totalRows, errors: totalRows / 10 }]);
  });

  it("skips footer probe in projectedReader when effective column count >= 25 on open-hour files", async () => {
    const rgRows = 200;
    const rowGroups = 3;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-11-26T04:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "payload", type: "STRING", data: Array.from({ length: totalRows }, () => noise(600)) },
        ...Array.from({ length: 24 }, (_, i) => ({
          name: `col_${i}`,
          type: "INT32" as const,
          data: Array.from({ length: totalRows }, () => i),
        })),
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(bytes.byteLength).toBeLessThan(wholeReadLimits.closedHourUpToBytes);

    const entry = {
      key: "processed/request/year=2026/month=11/day=26/hour=04/window=open-25cols.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(Date.now() + 60_000).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
    };
    const cols25 = ["timestamp", ...Array.from({ length: 24 }, (_, i) => `col_${i}`)];
    let rangeCalls = 0;
    let fileCalls = 0;
    const source = {
      cacheScope: "fixture-session:svc-25cols",
      fetchRange: async (_file: unknown, start: number, end: number) => {
        rangeCalls++;
        return bytes.slice(start, end);
      },
      fetchFile: async () => {
        fileCalls++;
        return { bytes: bytes.slice(0), cached: false };
      },
    };
    const read = projectedReader(source, cols25);
    const projected = await (await read(entry)).read();
    expect(fileCalls).toBe(1);
    expect(rangeCalls).toBe(0);
    expect(projected.downloaded).toBe(bytes.byteLength);

    const prevClosed = wholeReadLimits.closedHourUpToBytes;
    wholeReadLimits.closedHourUpToBytes = 0;
    try {
      rangeCalls = 0;
      fileCalls = 0;
      const optOutRead = projectedReader({ ...source, cacheScope: "fixture-session:svc-25cols-optout" }, cols25);
      await (await optOutRead(entry)).read();
      expect(fileCalls).toBe(0);
      expect(rangeCalls).toBeGreaterThan(0);
    } finally {
      wholeReadLimits.closedHourUpToBytes = prevClosed;
    }
  });

  it("prunes row groups where all requireAnyColumns are 100% null or absent via requireAnyColumnsRowGroupFilter", async () => {
    const rgRows = 100;
    // RG 0: edge_score all null, edge_sid all null -> pruned
    // RG 1: edge_score has one non-null, edge_sid all null -> kept
    // RG 2: edge_score all null, edge_sid has one non-null -> kept
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rgRows * 3 }, (_, i) => new Date(1700000000000 + i * 1000)) },
        {
          name: "edge_score",
          type: "INT32",
          data: Array.from({ length: rgRows * 3 }, (_, i) => (i === rgRows + 5 ? 88 : null)),
        },
        {
          name: "edge_sid",
          type: "STRING",
          data: Array.from({ length: rgRows * 3 }, (_, i) => (i === rgRows * 2 + 10 ? "sid-1" : null)),
        },
      ],
    });
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    expect(footer.metadata.row_groups).toHaveLength(3);

    const scoreOnly = planParquetProjection(
      footer,
      new Set(["timestamp", "edge_score"]),
      requireAnyColumnsRowGroupFilter(footer.metadata, ["edge_score"]),
    );
    expect(scoreOnly.rowGroups).toEqual([1]);

    const eitherCol = planParquetProjection(
      footer,
      new Set(["timestamp", "edge_score", "edge_sid"]),
      requireAnyColumnsRowGroupFilter(footer.metadata, ["edge_score", "edge_sid"]),
    );
    expect(eitherCol.rowGroups).toEqual([1, 2]);

    const missingCol = planParquetProjection(
      footer,
      new Set(["timestamp"]),
      requireAnyColumnsRowGroupFilter(footer.metadata, ["nonexistent_col"]),
    );
    expect(missingCol.rowGroups).toEqual([]);

    const emptyStrBytes = parquetWriteBuffer({
      codec: "SNAPPY",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rgRows * 2 }, (_, i) => new Date(1700000000000 + i * 1000)) },
        { name: "cmcd_sid", type: "STRING", data: Array.from({ length: rgRows * 2 }, (_, i) => (i >= rgRows ? "s-1" : "")) },
        { name: "cmcd_br", type: "INT32", data: Array.from({ length: rgRows * 2 }, () => null) },
      ],
    });
    const emptyStrFooter = await readParquetFooter(emptyStrBytes.byteLength, ranged(emptyStrBytes).fetchRange);
    const emptyStrPlan = planParquetProjection(
      emptyStrFooter,
      new Set(["timestamp", "cmcd_sid", "cmcd_br"]),
      requireAnyColumnsRowGroupFilter(emptyStrFooter.metadata, ["cmcd_sid", "cmcd_br"]),
    );
    expect(emptyStrPlan.rowGroups).toEqual([1]);
  });

  it("counts client_cwnd and q_rtt_var aliases once", () => {
    expect(effectiveProjectedColumnCount(["fastly_is_shield", "is_shield", "edge", "is_edge"])).toBe(1);
    expect(effectiveProjectedColumnCount(["cwnd", "q_cwnd", "tcpi_snd_cwnd", "client_cwnd"])).toBe(1);
    expect(effectiveProjectedColumnCount(["rtt_var", "q_rtt_var", "tcpi_rtt_var", "client_tcpi_rttvar"])).toBe(1);
  });

  it("skips closedHourUpToBytes whole-file reads when projecting rid or prid columns", () => {
    const nowMs = Date.parse("2026-11-25T10:30:00Z");
    const closedCompact4MiB = {
      size: 4 * 1024 * 1024,
      end: "2026-11-25T09:00:00Z",
      key: "processed/request/year=2026/month=11/day=25/hour=08/compact=c4-n1.parquet",
    };
    const tiny200KiB = {
      size: 200 * 1024,
      end: "2026-11-25T09:00:00Z",
      key: "processed/request/year=2026/month=11/day=25/hour=08/compact=c1-n1.parquet",
    };
    expect(readsWholeFirst(closedCompact4MiB, nowMs, ["timestamp", "rid", "prid", "edge", "pop", "ottfb"])).toBe(false);
    expect(readsWholeFirst(tiny200KiB, nowMs, ["timestamp", "rid", "prid"])).toBe(true);
    expect(readsWholeFirst(closedCompact4MiB, nowMs, ["timestamp", "status"])).toBe(true);
  });

  it("skips closedHourUpToBytes whole-file reads when preferRanges is true while keeping default and tiny-file behavior", () => {
    const nowMs = Date.parse("2026-11-25T10:30:00Z");
    const controlRoomCols = ["timestamp", "ts_ms", "status", "url", "pop", "ip"];
    const closedCompact = {
      size: 5_498_414,
      end: "2026-11-25T09:00:00Z",
      key: "processed/request/year=2026/month=11/day=25/hour=08/compact=c4-n1.parquet",
    };
    const openCompact = {
      ...closedCompact,
      end: "2026-11-25T10:24:00Z",
    };
    const tiny200KiB = {
      ...closedCompact,
      size: 200 * 1024,
    };
    expect(readsWholeFirst(closedCompact, nowMs, controlRoomCols)).toBe(true);
    expect(readsWholeFirst(closedCompact, nowMs, controlRoomCols, false)).toBe(true);
    expect(readsWholeFirst(closedCompact, nowMs, controlRoomCols, true)).toBe(false);
    expect(readsWholeFirst(openCompact, nowMs, controlRoomCols)).toBe(false);
    expect(readsWholeFirst(openCompact, nowMs, controlRoomCols, true)).toBe(false);
    expect(readsWholeFirst(tiny200KiB, nowMs, controlRoomCols, true)).toBe(true);
  });

  it("shares parquetFooterIdentity across empty service suffixes and isolates revisions/services", () => {
    const file = { key: "processed/request/a.parquet", etag: '"e1"', size: 1024, schema_version: "1" };
    const bare = parquetFooterIdentity('["s","id"]', file);
    const trailing = parquetFooterIdentity('["s","id"]:', file);
    expect(bare).toBe(trailing);
    expect(parquetFooterIdentity('["s","id"]:svcA', file)).not.toBe(parquetFooterIdentity('["s","id"]:svcB', file));
    expect(parquetFooterIdentity('["s","id"]:svcA', file)).not.toBe(
      parquetFooterIdentity('["s","id"]:svcA', { ...file, etag: '"e2"' }),
    );
    expect(parquetFooterIdentity('["s","id"]:svcA', file)).not.toBe(
      parquetFooterIdentity('["s","id"]:svcA', { ...file, size: 2048 }),
    );
    expect(parquetFooterIdentity('["s","id"]:svcA', file)).not.toBe(
      parquetFooterIdentity('["s","id"]:svcA', { ...file, schema_version: "2" }),
    );
  });

  it("respects smallFootprintMaxFileRatio and targetRanges in planCoalescedProjectedRanges", () => {
    const fileSize = 1_000_000;
    const plan = {
      footer: { size: fileSize },
      ranges: [
        { start: 0, end: 30_000 },
        { start: 100_000, end: 130_000 },
        { start: 200_000, end: 230_000 },
      ],
    } as ParquetProjection;
    expect(planCoalescedProjectedRanges([plan])).toHaveLength(3);
    expect(
      planCoalescedProjectedRanges([plan], {
        targetRanges: 1,
        softMergeMaxGap: 128 * 1024,
        softMergeMaxFileRatio: 0.6,
        smallFootprintMaxFileRatio: 0.6,
      }),
    ).toEqual([{ start: 0, end: 230_000 }]);
    expect(
      planCoalescedProjectedRanges([plan], {
        targetRanges: 4,
        softMergeMaxGap: 128 * 1024,
        softMergeMaxFileRatio: 0.6,
        smallFootprintMaxFileRatio: 0.18,
      }),
    ).toEqual([
      { start: 0, end: 130_000 },
      { start: 200_000, end: 230_000 },
    ]);
  });

  it("caps Pass 1 fallback to MAX_PASS1_FALLBACK_RANGES within 0.45 even when a gap exceeds 2 * softMergeMaxGap", async () => {
    const rgRows = 500;
    const rowGroups = 16;
    const totalRows = rgRows * rowGroups;
    const startMs = Date.parse("2026-12-24T08:00:00Z");
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * 1000)) },
        { name: "g1", type: "STRING", data: Array.from({ length: totalRows }, () => noise(76)) },
        { name: "c2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(16)) },
        { name: "g2", type: "STRING", data: Array.from({ length: totalRows }, () => noise(76)) },
        { name: "c3", type: "STRING", data: Array.from({ length: totalRows }, () => noise(16)) },
        { name: "g3", type: "STRING", data: Array.from({ length: totalRows }, () => noise(76)) },
        { name: "c4", type: "STRING", data: Array.from({ length: totalRows }, () => noise(16)) },
        { name: "inter", type: "STRING", data: Array.from({ length: totalRows }, () => noise(536)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(6 * 1024 * 1024);
    const footer = await readParquetFooter(bytes.byteLength, ranged(bytes).fetchRange);
    const plan = planParquetProjection(footer, new Set(["timestamp", "c2", "c3", "c4"]));
    const plannedBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(plan.ranges.length).toBeLessThanOrEqual(MAX_PASS1_FALLBACK_RANGES);
    expect(plannedBytes).toBeLessThanOrEqual(Math.floor(bytes.byteLength * 0.45));
    expect(shouldFallbackToWhole(plan, bytes.byteLength, plannedBytes)).toBe(false);
    const parts = await fetchProjectedRanges(plan, ranged(bytes).fetchRange);
    expect(await query({ "f.parquet": assembleProjectedParquet(plan, parts) },
      "SELECT count(*)::INT AS n FROM 'f.parquet'")).toEqual([{ n: totalRows }]);
  });

  it("merges 52 sparse ranges above softMergeMaxGap down to MAX_PASS1_FALLBACK_RANGES while respecting maxSoftBytes", () => {
    const buildSparsePlan = (count: number, chunkLen: number, smallGap: number, smallCount: number, largeGap: number) => {
      const ranges: { start: number; end: number }[] = [];
      let cursor = 4;
      for (let i = 0; i < count; i++) {
        ranges.push({ start: cursor, end: cursor + chunkLen });
        cursor += chunkLen + (i < smallCount ? smallGap : largeGap);
      }
      return { ranges, fileSize: cursor + 1024 };
    };
    const rangeBytes = (ranges: readonly { start: number; end: number }[]) =>
      ranges.reduce((sum, r) => sum + (r.end - r.start), 0);

    // 52 ranges with 37 gaps of 280 KiB (> 2 * SOFT_MERGE_MAX_GAP) and 14 gaps of 1.2 MiB:
    // merging the 37 smallest gaps lands at 15 ranges well under 0.45 * fileSize.
    const withinBudget = buildSparsePlan(52, 4 * 1024, 280 * 1024, 37, 1_200 * 1024);
    const withinPlan = { footer: { size: withinBudget.fileSize }, ranges: withinBudget.ranges } as ParquetProjection;
    const mergedDefault = planCoalescedProjectedRanges([withinPlan]);
    expect(mergedDefault).toHaveLength(MAX_PASS1_FALLBACK_RANGES);
    expect(rangeBytes(mergedDefault)).toBeLessThanOrEqual(Math.floor(withinBudget.fileSize * 0.45));
    expect(shouldFallbackToWhole({ ranges: mergedDefault }, withinBudget.fileSize, rangeBytes(mergedDefault))).toBe(false);
    for (const orig of withinBudget.ranges) {
      expect(mergedDefault.some((r) => r.start <= orig.start && orig.end <= r.end)).toBe(true);
    }

    // Explicit softMergeMaxFileRatio = 0.45 matches the default; 0 leaves all 52 ranges unmerged.
    expect(planCoalescedProjectedRanges([withinPlan], { softMergeMaxFileRatio: 0.45 })).toEqual(mergedDefault);
    expect(planCoalescedProjectedRanges([withinPlan], { softMergeMaxFileRatio: 0 })).toEqual(withinBudget.ranges);

    // Tight byte budget where reaching 15 ranges (or even merging one pair) exceeds maxSoftBytes leaves ranges unmerged.
    const tightBudget = buildSparsePlan(52, 4 * 1024, 280 * 1024, 51, 280 * 1024);
    const tightPlan = { footer: { size: tightBudget.fileSize }, ranges: tightBudget.ranges } as ParquetProjection;
    expect(planCoalescedProjectedRanges([tightPlan])).toEqual(tightBudget.ranges);
    expect(planCoalescedProjectedRanges([tightPlan], { softMergeMaxFileRatio: 0.25 })).toEqual(tightBudget.ranges);
    expect(planCoalescedProjectedRanges([tightPlan], { softMergeMaxFileRatio: 0.02 })).toEqual(tightBudget.ranges);

    // Single range stays untouched.
    const singlePlan = { footer: { size: 10 * 1024 * 1024 }, ranges: [{ start: 4, end: 4096 }] } as ParquetProjection;
    expect(planCoalescedProjectedRanges([singlePlan])).toEqual([{ start: 4, end: 4096 }]);
    expect(planCoalescedProjectedRanges([singlePlan], { softMergeMaxFileRatio: 0 })).toEqual([{ start: 4, end: 4096 }]);
  });

  it("collapses 16-23 sparse ranges on 7-8 MiB files when they would trigger shouldFallbackToWhole and fit within maxSoftBytes", () => {
    const fileSize = 7680 * 1024;
    const chunkLen = 130 * 1024;
    const smallGap = 140 * 1024;
    const largeGap = 240 * 1024;
    const ranges: { start: number; end: number }[] = [];
    let cursor = 4;
    for (let i = 0; i < 20; i++) {
      ranges.push({ start: cursor, end: cursor + chunkLen });
      cursor += chunkLen + (i < 5 ? smallGap : largeGap);
    }
    expect(ranges[ranges.length - 1].end).toBeLessThan(fileSize);
    const initialBytes = ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(initialBytes / fileSize).toBeGreaterThanOrEqual(WHOLE_FALLBACK_FANOUT_MIN_RATIO);
    expect(initialBytes / fileSize).toBeLessThanOrEqual(0.44);
    expect(shouldFallbackToWhole({ ranges }, fileSize, initialBytes)).toBe(true);

    const plan = { footer: { size: fileSize }, ranges } as ParquetProjection;
    const merged = planCoalescedProjectedRanges([plan]);
    const mergedBytes = merged.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(merged.length).toBeLessThanOrEqual(MAX_PASS1_FALLBACK_RANGES);
    expect(mergedBytes).toBeLessThanOrEqual(Math.floor(fileSize * 0.45));
    expect(shouldFallbackToWhole({ ranges: merged }, fileSize, mergedBytes)).toBe(false);
    for (const orig of ranges) {
      expect(merged.some((r) => r.start <= orig.start && orig.end <= r.end)).toBe(true);
    }
  });

  it("keeps 16-23 sparse ranges on 7-8 MiB files unmerged when below the 0.30 fallback floor", () => {
    const fileSize = 7680 * 1024;
    const chunkLen = 100 * 1024;
    const smallGap = 140 * 1024;
    const largeGap = 240 * 1024;
    const ranges: { start: number; end: number }[] = [];
    let cursor = 4;
    for (let i = 0; i < 20; i++) {
      ranges.push({ start: cursor, end: cursor + chunkLen });
      cursor += chunkLen + (i < 5 ? smallGap : largeGap);
    }
    expect(ranges[ranges.length - 1].end).toBeLessThan(fileSize);
    const initialBytes = ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(initialBytes / fileSize).toBeLessThan(WHOLE_FALLBACK_FANOUT_MIN_RATIO);
    expect(shouldFallbackToWhole({ ranges }, fileSize, initialBytes)).toBe(false);

    const plan = { footer: { size: fileSize }, ranges } as ParquetProjection;
    expect(planCoalescedProjectedRanges([plan])).toEqual(ranges);
  });

  it("keeps 16-23 sparse ranges on 7-8 MiB files unmerged when collapsing to 15 exceeds maxSoftBytes", () => {
    const fileSize = 7680 * 1024;
    const chunkLen = 130 * 1024;
    const gap = 200 * 1024;
    const ranges: { start: number; end: number }[] = [];
    let cursor = 4;
    for (let i = 0; i < 20; i++) {
      ranges.push({ start: cursor, end: cursor + chunkLen });
      cursor += chunkLen + gap;
    }
    expect(ranges[ranges.length - 1].end).toBeLessThan(fileSize);
    const initialBytes = ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(initialBytes / fileSize).toBeGreaterThanOrEqual(WHOLE_FALLBACK_FANOUT_MIN_RATIO);
    expect(initialBytes / fileSize).toBeLessThanOrEqual(0.44);
    expect(initialBytes + 5 * gap).toBeGreaterThan(Math.floor(fileSize * 0.45));
    expect(shouldFallbackToWhole({ ranges }, fileSize, initialBytes)).toBe(true);

    const plan = { footer: { size: fileSize }, ranges } as ParquetProjection;
    const result = planCoalescedProjectedRanges([plan]);
    expect(result).toEqual(ranges);
    expect(shouldFallbackToWhole({ ranges: result }, fileSize, initialBytes)).toBe(true);
  });

  it("coalesces 5-8 sparse ranges with 130-256 KiB gaps on <= 6 MiB files down to TARGET_RANGES_PER_FILE while preserving > 6 MiB selectivity", () => {
    const chunkLen = 40 * 1024;
    const gap = 160 * 1024;
    const ranges: { start: number; end: number }[] = [];
    let cursor = 4;
    for (let i = 0; i < 8; i++) {
      ranges.push({ start: cursor, end: cursor + chunkLen });
      cursor += chunkLen + gap;
    }
    const smallFileSize = Math.floor(2.6 * 1024 * 1024);
    const smallPlan = { footer: { size: smallFileSize }, ranges } as ParquetProjection;
    const mergedSmall = planCoalescedProjectedRanges([smallPlan]);
    const mergedSmallBytes = mergedSmall.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(mergedSmall.length).toBeLessThanOrEqual(TARGET_RANGES_PER_FILE);
    expect(mergedSmallBytes).toBeLessThanOrEqual(Math.floor(smallFileSize * 0.45));
    for (const orig of ranges) {
      expect(mergedSmall.some((r) => r.start <= orig.start && orig.end <= r.end)).toBe(true);
    }

    const largeFileSize = 7 * 1024 * 1024;
    const largePlan = { footer: { size: largeFileSize }, ranges } as ParquetProjection;
    expect(planCoalescedProjectedRanges([largePlan])).toEqual(ranges);
  });

  it("coalesces fragmented <= 4 MiB files with >= 6 ranges and 256-512 KiB gaps down to TARGET_RANGES_PER_FILE without touching > 4 MiB or < 6-range plans", () => {
    const buildRanges = (count: number, chunkLen: number, gap: number) => {
      const out: { start: number; end: number }[] = [];
      let cursor = 4;
      for (let i = 0; i < count; i++) {
        out.push({ start: cursor, end: cursor + chunkLen });
        cursor += chunkLen + gap;
      }
      return out;
    };
    const ranges8 = buildRanges(8, 40 * 1024, 300 * 1024);
    const smallFileSize = Math.floor(3.8 * 1024 * 1024);
    const mergedSmall = planCoalescedProjectedRanges([
      { footer: { size: smallFileSize }, ranges: ranges8 } as ParquetProjection,
    ]);
    const mergedBytes = mergedSmall.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(mergedSmall.length).toBeLessThanOrEqual(TARGET_RANGES_PER_FILE);
    expect(mergedBytes).toBeLessThanOrEqual(Math.floor(smallFileSize * 0.45));
    for (const orig of ranges8) {
      expect(mergedSmall.some((r) => r.start <= orig.start && orig.end <= r.end)).toBe(true);
    }

    const over4MiB = 5 * 1024 * 1024;
    expect(planCoalescedProjectedRanges([
      { footer: { size: over4MiB }, ranges: ranges8 } as ParquetProjection,
    ])).toEqual(ranges8);

    const ranges5 = buildRanges(5, 40 * 1024, 300 * 1024);
    expect(planCoalescedProjectedRanges([
      { footer: { size: smallFileSize }, ranges: ranges5 } as ParquetProjection,
    ])).toEqual(ranges5);

    const wideGapRanges = buildRanges(8, 40 * 1024, 520 * 1024);
    expect(planCoalescedProjectedRanges([
      { footer: { size: 4 * 1024 * 1024 }, ranges: wideGapRanges } as ParquetProjection,
    ])).toEqual(wideGapRanges);

    const twoMiB = 2 * 1024 * 1024;
    const pctCapRanges = buildRanges(7, 20 * 1024, 240 * 1024);
    expect(planCoalescedProjectedRanges([
      { footer: { size: twoMiB }, ranges: pctCapRanges } as ParquetProjection,
    ])).toEqual(pctCapRanges);
  });

  it("checks isPartialCompactWindow and forwards columns/preferRanges to readsWholeFirst in projectedReader", async () => {
    const startMs = Date.parse("2026-11-25T04:00:00Z");
    const endMs = startMs + 3_600_000;
    const hourCompact = {
      key: "processed/request/year=2026/month=11/day=25/hour=04/compact=1-2-c2-n10.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
    };
    const dayCompact = {
      key: "processed/request/year=2026/month=11/day=25/compact=1-2-c4-n20.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(startMs + 24 * 3_600_000).toISOString(),
    };
    // Hour compact: 2-min tail (< 50%) is partial; 61% overlap stays whole-first.
    expect(isPartialCompactWindow(hourCompact, { fromMs: endMs - 120_000, toMs: endMs })).toBe(true);
    expect(isPartialCompactWindow(hourCompact, { fromMs: startMs, toMs: startMs + Math.floor(0.61 * 3_600_000) })).toBe(false);
    // Day compact: any clipped window is partial.
    expect(isPartialCompactWindow(dayCompact, { fromMs: startMs + 1000, toMs: startMs + 24 * 3_600_000 })).toBe(true);

    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 500,
      columnData: Array.from({ length: 10 }, (_, idx) =>
        idx === 0
          ? { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 1000 }, (_, i) => new Date(startMs + i * 3600)) }
          : idx === 1
            ? { name: "rid", type: "STRING", data: Array.from({ length: 1000 }, (_, i) => `r-${i}`) }
            : { name: `pad_${idx}`, type: "STRING", data: Array.from({ length: 1000 }, () => noise(60)) },
      ),
    });
    expect(bytes.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(bytes.byteLength).toBeLessThan(wholeReadLimits.closedHourUpToBytes);
    const entry = {
      ...hourCompact,
      size: bytes.byteLength,
      rows: 1000,
      etag: '"etag-rid-proj"',
    };
    const makeSource = () => {
      let wholeCalls = 0;
      let rangeCalls = 0;
      return {
        source: {
          cacheScope: `proj-opts-${Math.random()}`,
          fetchRange: async (_file: unknown, start: number, end: number) => {
            rangeCalls++;
            return bytes.slice(start, end);
          },
          fetchFile: async () => {
            wholeCalls++;
            return { bytes: bytes.slice(0), cached: false };
          },
        },
        get wholeCalls() { return wholeCalls; },
        get rangeCalls() { return rangeCalls; },
      };
    };
    const ridSrc = makeSource();
    await (await projectedReader(ridSrc.source, ["timestamp", "rid"])(entry)).read();
    expect(ridSrc.wholeCalls).toBe(0);
    expect(ridSrc.rangeCalls).toBeGreaterThan(0);

    const prefSrc = makeSource();
    await (await projectedReader(prefSrc.source, ["timestamp", "pad_2"], undefined, undefined, "request", { preferRanges: true })(entry)).read();
    expect(prefSrc.wholeCalls).toBe(0);
    expect(prefSrc.rangeCalls).toBeGreaterThan(0);

    const partialSrc = makeSource();
    await (await projectedReader(partialSrc.source, ["timestamp", "pad_2"], undefined, { fromMs: endMs - 120_000, toMs: endMs })(entry)).read();
    expect(partialSrc.wholeCalls).toBe(0);
    expect(partialSrc.rangeCalls).toBeGreaterThan(0);
  });

  it("honors preferRanges on >=25-column projections instead of escalating to whole-first reads", async () => {
    const startMs = Date.parse("2026-11-25T05:00:00Z");
    const rgRows = 250;
    const rowGroups = 6;
    const totalRows = rgRows * rowGroups;
    const stepMs = 1_000;
    const endMs = startMs + totalRows * stepMs;
    const extraCols = Array.from({ length: 24 }, (_, i) => ({
      name: `col_${i}`,
      type: "INT32" as const,
      data: Array.from({ length: totalRows }, (_, r) => i + r),
    }));
    const bytes = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: rgRows,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: totalRows }, (_, i) => new Date(startMs + i * stepMs)) },
        ...extraCols,
        { name: "unrequested_wide", type: "STRING", data: Array.from({ length: totalRows }, () => noise(600)) },
      ],
    });
    expect(bytes.byteLength).toBeGreaterThan(wholeReadLimits.anyUpToBytes);
    expect(bytes.byteLength).toBeLessThan(12 * 1024 * 1024);
    const entry = {
      key: "processed/request/year=2026/month=11/day=25/hour=05/compact=wide-prefer-ranges.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: bytes.byteLength,
      rows: totalRows,
      etag: '"etag-wide-prefer-ranges"',
    };
    const wideCols = ["timestamp", ...extraCols.map((c) => c.name)];
    expect(effectiveProjectedColumnCount(wideCols)).toBe(25);
    const window = { fromMs: startMs, toMs: startMs + Math.floor(0.6 * (endMs - startMs)) };
    let wholeCalls = 0;
    let rangeCalls = 0;
    let downloaded = 0;
    const source = {
      cacheScope: `wide-prefer-ranges-${Math.random()}`,
      fetchRange: async (_file: unknown, start: number, end: number) => {
        rangeCalls++;
        downloaded += end - start;
        return bytes.slice(start, end);
      },
      fetchFile: async () => {
        wholeCalls++;
        return { bytes: bytes.slice(0), cached: false };
      },
    };
    const projected = await (await projectedReader(source, wideCols, undefined, window, "request", { preferRanges: true })(entry)).read();
    expect(wholeCalls).toBe(0);
    expect(rangeCalls).toBeGreaterThan(0);
    expect(downloaded).toBeLessThan(bytes.byteLength);
    expect(projected.downloaded).toBe(downloaded);
    expect(projected.bytes.byteLength).toBeLessThan(bytes.byteLength);
  });
});
