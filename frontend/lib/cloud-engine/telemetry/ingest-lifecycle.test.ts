// @vitest-environment node
import { describe, expect, it, beforeEach } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import {
  clearOpsDecodedCache,
  OPS_FETCH_CONCURRENCY,
  readFosDeletions,
  readIngestLifecycle,
  readLogs,
  type OpsSource,
} from "./engine";
import {
  createIngestLifecycleFold,
  deserializeIngestLifecycleFold,
  finalizeIngestLifecycle,
  foldIngestColumns,
  foldIngestRows,
  mergeIngestLifecycleFold,
  serializeIngestLifecycleFold,
  type IngestLifecycleFold,
} from "./ingest-lifecycle";
import { calculateStorageBilling } from "../usage/storageBilling";
import type { ManifestFile } from "../dashboard/manifest";
import { fetchIngestDeletedIntervals } from "../usage/summary";

const DAY_MS = 86_400_000;
const BASE_DAY = Date.UTC(2026, 10, 10, 0, 0, 0);

interface RawIngestRow {
  timestamp: number;
  event_id: string;
  raw_key?: string | null;
  raw_size?: number | null;
  status?: string | null;
  state_version?: number | null;
  output_keys_json?: string | null;
  raw_deleted?: boolean | null;
  raw_deleted_at?: number | null;
}

function makeIngestParquet(rows: RawIngestRow[]): ArrayBuffer {
  return parquetWriteBuffer({
    columnData: [
      {
        name: "timestamp",
        type: "TIMESTAMP",
        data: rows.map((r) => new Date(r.timestamp)),
      },
      { name: "event_id", type: "STRING", data: rows.map((r) => r.event_id) },
      { name: "raw_key", type: "STRING", data: rows.map((r) => r.raw_key ?? null) },
      { name: "raw_size", type: "DOUBLE", data: rows.map((r) => r.raw_size ?? null) },
      { name: "status", type: "STRING", data: rows.map((r) => r.status ?? null) },
      {
        name: "state_version",
        type: "INT32",
        data: rows.map((r) => r.state_version ?? null),
      },
      {
        name: "output_keys_json",
        type: "STRING",
        data: rows.map((r) => r.output_keys_json ?? null),
      },
      {
        name: "raw_deleted",
        type: "BOOLEAN",
        data: rows.map((r) => r.raw_deleted ?? null),
      },
      {
        name: "raw_deleted_at",
        type: "DOUBLE",
        data: rows.map((r) => r.raw_deleted_at ?? null),
      },
    ],
    codec: "SNAPPY",
  });
}

function makeSource(opts: {
  files: Record<string, ArrayBuffer>;
  manifestFiles: ManifestFile[];
  liveRows?: RawIngestRow[];
  cacheScope?: string;
  onFetchFile?: (key: string) => Promise<void> | void;
}) {
  const fetchCalls: string[] = [];
  const src: OpsSource = {
    cacheScope: opts.cacheScope,
    async fetchJson(url) {
      if (url.includes("/live")) {
        return {
          rows: opts.liveRows ?? [],
          next_cursor: null,
          status: null,
        };
      }
      return {
        files: opts.manifestFiles,
        next_cursor: null,
        complete: true,
      };
    },
    async fetchFile(key) {
      fetchCalls.push(key);
      await opts.onFetchFile?.(key);
      const bytes = opts.files[key];
      if (!bytes) throw new Error(`Missing test file: ${key}`);
      return { bytes, cached: false, cdn: "HIT" };
    },
    async cachedKeys() {
      return [];
    },
    async evict() {},
  };
  return { src, fetchCalls };
}

describe("readIngestLifecycle", () => {
  it.each([32, 33, 62])("folds a %i-day range plus billing history across bounded manifests", async (days) => {
    const from = BASE_DAY;
    const to = from + (days + 30) * DAY_MS;
    const created = from + DAY_MS;
    const deleted = to - 1000;
    const files = {
      first: makeIngestParquet([{ timestamp: created, event_id: "created", raw_key: "a", raw_size: 700 }]),
      last: makeIngestParquet([{ timestamp: deleted, event_id: "deleted", raw_key: "a",
        raw_deleted: true, raw_deleted_at: deleted, state_version: 2 }]),
      spanning: parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(deleted)] },
          { name: "op", type: "STRING", data: ["DELETE"] },
          { name: "bytes_deleted", type: "DOUBLE", data: [900] },
        ],
      }),
    };
    const iso = (ms: number) => new Date(ms).toISOString();
    const { src, fetchCalls } = makeSource({ files, manifestFiles: [] });
    const ranges: Record<string, number[][]> = {};
    src.fetchJson = async (url) => {
      if (url.includes("/live")) return { rows: [], next_cursor: null };
      const params = new URL(url, "http://localhost").searchParams;
      const start = Date.parse(params.get("from")!);
      const end = Date.parse(params.get("to")!);
      const dataset = params.get("dataset")!;
      expect(end - start).toBeLessThanOrEqual(60 * DAY_MS);
      (ranges[dataset] ??= []).push([start, end]);
      const file = (key: keyof typeof files, lo: number, hi: number) => ({
        key, start: iso(lo), end: iso(hi), size: files[key].byteLength, rows: 1,
      });
      return {
        files: dataset === "ops:fos_usage" ? [file("spanning", from, to)] : [
          ...(start <= created && created < end ? [file("first", created, created + 1)] : []),
          ...(start <= deleted && deleted < end ? [file("last", deleted, deleted + 1)] : []),
        ],
        next_cursor: null, complete: true,
      };
    };
    const bounds = { from: iso(from), to: iso(to) };
    const ingest = await readIngestLifecycle(src, bounds);
    const fos = await readFosDeletions(src, bounds);
    expect(ingest.intervals).toMatchObject([{ bytes: 700, createdAt: created, deletedAt: deleted, complete: true }]);
    expect(fos.rows).toMatchObject([{ bytes_deleted: 900 }]);
    expect(fetchCalls.sort()).toEqual(["first", "last", "spanning"]);
    for (const windows of Object.values(ranges)) {
      windows.sort((a, b) => a[0] - b[0]);
      expect(windows[0][0]).toBe(from);
      expect(windows.at(-1)![1]).toBe(to);
      for (let i = 1; i < windows.length; i++) expect(windows[i][0]).toBe(windows[i - 1][1]);
    }
  });

  it("deduplicates output shares by raw file across persisted folds, retries and live rows", () => {
    const row = { timestamp: BASE_DAY, status: "converted", output_keys_json: '[{"key":"p","bytes":40}]' };
    const first = createIngestLifecycleFold();
    foldIngestRows(first, [{ ...row, raw_key: "a" }, { ...row, raw_key: "b" }]);
    const second = createIngestLifecycleFold();
    foldIngestRows(second, [
      { ...row, raw_key: "a", output_keys_json: '[{"key":"p","bytes":40,"rows":1}]' },
      { ...row, raw_key: "c", output_keys_json: '[{"key":"p","bytes":20}]' },
    ]);
    mergeIngestLifecycleFold(second, deserializeIngestLifecycleFold(serializeIngestLifecycleFold(first))!);
    foldIngestRows(second, [{ ...row, raw_key: "b", timestamp: BASE_DAY + 1 }]);
    expect(finalizeIngestLifecycle(second).outputs).toEqual([{ key: "p", bytes: 100, createdAt: BASE_DAY }]);
  });

  it("preserves RUM raw deletions through columnar and persisted lifecycle reads", () => {
    const fold = createIngestLifecycleFold();
    foldIngestColumns(fold, {
      rows: 1,
      columns: new Map<string, unknown[]>([
        ["timestamp", [BASE_DAY]], ["dataset", ["rum"]], ["raw_key", ["a"]],
        ["raw_size", [42]], ["raw_deleted", [true]], ["raw_deleted_at", [BASE_DAY + 1]],
      ]),
    });
    const decoded = deserializeIngestLifecycleFold(serializeIngestLifecycleFold(fold))!;
    expect(finalizeIngestLifecycle(decoded).intervals).toMatchObject([{ id: "raw_rum:a", dataset: "raw_rum", bytes: 42 }]);
    expect(finalizeIngestLifecycle(decoded, { omitIntervals: true }).recentDeletedIds).toEqual(["raw_rum:a"]);
  });

  it("counts a converted file once when its raw delete repeats the status", () => {
    const row = { timestamp: BASE_DAY, raw_key: "a", raw_size: 10, status: "converted" };
    const fold = createIngestLifecycleFold();
    foldIngestRows(fold, [row, { ...row, raw_deleted: true, raw_deleted_at: BASE_DAY + 1000, state_version: 2 }]);
    expect(finalizeIngestLifecycle(fold).convertedFiles).toHaveLength(1);
  });

  it("reads a day's billing summary only while it covers the listed ledger files", async () => {
    const hour = 3_600_000;
    const minute = BASE_DAY / 60_000;
    const day = "year=2026/month=11/day=10/";
    const made = `processed/ops/ingest_files/${day}hour=00/window=${minute}-${minute}-aa-n2.parquet`;
    const gone = `processed/ops/ingest_files/${day}hour=01/window=${minute + 60}-${minute + 60}-bb-n2.parquet`;
    const part = `processed/ops/ingest_billing/${day}hour=23/window=${minute}-${minute + 1439}-billing00ff-n4.parquet`;
    const created = [["a", 100, 1000], ["b", 300, 2000]] as const;
    const column = (name: string, type: "STRING" | "DOUBLE" | "BOOLEAN", data: unknown[]) => ({ name, type, data });
    const nulls = [null, null, null, null];
    const files = {
      [made]: makeIngestParquet(created.map(([raw_key, raw_size, offset]) => (
        { timestamp: BASE_DAY + offset, event_id: raw_key, raw_key, raw_size, status: "converted" }
      ))),
      [gone]: makeIngestParquet(created.map(([raw_key, raw_size]) => (
        { timestamp: BASE_DAY + hour, event_id: `${raw_key}-gone`, raw_key, raw_size, status: "converted",
          state_version: 2, raw_deleted: true, raw_deleted_at: BASE_DAY + hour }
      ))),
      // Rows: the two source files, their deleted pair, and their conversions.
      [part]: parquetWriteBuffer({ columnData: [
        column("rec", "STRING", ["source", "source", "pair", "conv"]),
        column("name", "STRING", [made, gone, null, null]),
        column("rum", "BOOLEAN", [null, null, false, false]),
        column("c_ms", "DOUBLE", [BASE_DAY + 1000, BASE_DAY + hour, BASE_DAY + 1750, BASE_DAY]),
        column("d_ms", "DOUBLE", [BASE_DAY + 2000, BASE_DAY + hour, BASE_DAY + hour, null]),
        column("n", "DOUBLE", [2, 2, 2, 2]),
        column("bytes", "DOUBLE", [null, null, 400, 400]),
        column("raw_bytes", "DOUBLE", nulls),
        column("rows", "DOUBLE", nulls),
        column("sec_lo", "DOUBLE", [null, null, null, 6]),
        column("sec_hi", "DOUBLE", nulls),
        column("deleted", "BOOLEAN", nulls),
        column("seen", "BOOLEAN", nulls),
        column("row_at", "DOUBLE", nulls),
        column("version", "DOUBLE", nulls),
      ] }),
    };
    const read = async (listed: string[], extra: Partial<Parameters<typeof readIngestLifecycle>[1]> = {}) => {
      clearOpsDecodedCache();
      const { src, fetchCalls } = makeSource({ files, manifestFiles: [] });
      src.fetchJson = async (url) => {
        if (url.includes("/live")) return { rows: [], next_cursor: null };
        const dataset = new URL(url, "http://localhost").searchParams.get("dataset");
        return {
          files: listed
            .filter((key) => key.includes(dataset === "ops:ingest_billing" ? "/ingest_billing/" : "/ingest_files/"))
            .map((key) => ({ key, start: new Date(BASE_DAY).toISOString(), end: new Date(BASE_DAY + hour).toISOString(),
              size: files[key].byteLength, rows: 2 })),
          next_cursor: null,
          complete: true,
        };
      };
      const result = await readIngestLifecycle(src, {
        from: new Date(BASE_DAY).toISOString(),
        to: new Date(BASE_DAY + 31 * DAY_MS).toISOString(),
        omitIntervals: true,
        deletedParquetSinceMs: BASE_DAY + 20 * DAY_MS,
        billingWindow: { fromMs: BASE_DAY, toMs: BASE_DAY + 31 * DAY_MS },
        ...extra,
      });
      return { result, fetched: fetchCalls.sort() };
    };

    const ledger = await read([made, gone]);
    const summarized = await read([made, gone, part]);
    expect(ledger.fetched).toEqual([made, gone]);
    expect(summarized.fetched).toEqual([part]);
    expect(ledger.result.intervalCount).toBe(2);
    for (const key of ["intervalCount", "bytes", "complete", "deletedBytesByDataset", "recentDeletedIds"] as const) {
      expect(summarized.result[key]).toEqual(ledger.result[key]);
    }
    expect(summarized.result.billingSummary!.totalGbHours)
      .toBeCloseTo(ledger.result.billingSummary!.totalGbHours, 12);

    // One named file is gone, so the whole part is unusable.
    const stale = await read([made, part]);
    expect(stale.fetched).toEqual([part, made].sort());
    expect(stale.result.intervalCount).toBe(0);

    // The read needs output keys and deleted Parquet, which summaries leave out.
    expect((await read([made, gone, part], { deletedParquetSinceMs: undefined })).fetched).toEqual([made, gone]);

    const converted = await read([made, gone, part], { deletedParquetSinceMs: undefined, convertedOnly: true });
    expect(converted.fetched).toEqual([part]);
    expect(converted.result.convertedFiles).toEqual([
      { timestamp: BASE_DAY, status: "converted", raw_size: 400, rows: 0, count: 2, seconds: [6, 0] },
    ]);
  });

  beforeEach(() => {
    clearOpsDecodedCache();
  });

  it("matches row-based fetchIngestDeletedIntervals across compacts, fallback windows, live rows, and duplicate output_keys_json", async () => {
    const day10 = BASE_DAY;
    const day11 = BASE_DAY + DAY_MS;
    const sharedOutputJson = JSON.stringify([
      { key: "processed/logs/year=2026/month=11/day=10/part-a.parquet", bytes: 4096 },
      { key: "processed/logs/year=2026/month=11/day=10/part-b.parquet", bytes: 2048 },
    ]);
    const deletedJson = JSON.stringify([
      { key: "processed/logs/year=2026/month=11/day=10/part-b.parquet" },
    ]);

    const compactKey =
      "processed/ops/ingest_files/year=2026/month=11/day=10/compact=29900000-29900060-c1-n4.parquet";
    const badCompactKey =
      "processed/ops/ingest_files/year=2026/month=11/day=11/compact=29901440-29901500-c1-n99.parquet";
    const fallbackWinKey =
      "processed/ops/ingest_files/year=2026/month=11/day=11/hour=00/window=29901440-29901444-ab12-n2.parquet";

    const compactRows: RawIngestRow[] = [
      {
        timestamp: day10 + 1000,
        event_id: "e1",
        raw_key: "raw/a.gz",
        raw_size: 1000,
        status: "converted",
        state_version: 1,
        output_keys_json: sharedOutputJson,
        raw_deleted: false,
      },
      {
        timestamp: day10 + 2000,
        event_id: "e2",
        raw_key: "raw/b.gz",
        raw_size: 2000,
        status: "converted",
        state_version: 1,
        output_keys_json: sharedOutputJson,
        raw_deleted: false,
      },
      {
        timestamp: day10 + 3000,
        event_id: "e3",
        raw_key: "raw/a.gz",
        raw_size: 1000,
        status: "raw_deleted",
        state_version: 2,
        raw_deleted: true,
        raw_deleted_at: day10 + 3600_000,
      },
      {
        timestamp: day10 + 4000,
        event_id: "e4",
        status: "parquet_deleted",
        output_keys_json: deletedJson,
      },
    ];

    const fallbackRows: RawIngestRow[] = [
      {
        timestamp: day11 + 1000,
        event_id: "e5",
        raw_key: "raw/b.gz",
        raw_size: 2000,
        status: "raw_deleted",
        state_version: 2,
        raw_deleted: true,
        raw_deleted_at: day11 + 5000,
      },
      {
        timestamp: day11 + 2000,
        event_id: "e6",
        raw_key: "raw/only-deleted.gz",
        raw_size: 500,
        status: "raw_deleted",
        state_version: 1,
        raw_deleted: true,
        raw_deleted_at: day11 + 2000,
      },
    ];

    const liveRows: RawIngestRow[] = [
      {
        timestamp: day11 + 10_000,
        event_id: "e7",
        raw_key: "raw/c.gz",
        raw_size: 3000,
        status: "converted",
        state_version: 1,
        output_keys_json: JSON.stringify([
          { key: "processed/logs/year=2026/month=11/day=11/part-c.parquet", bytes: 8192 },
        ]),
        raw_deleted: false,
      },
      {
        timestamp: day11 + 12_000,
        event_id: "e8",
        raw_key: "raw/c.gz",
        raw_size: 3000,
        status: "raw_deleted",
        state_version: 2,
        raw_deleted: true,
        raw_deleted_at: day11 + 12_000,
      },
    ];

    const files = {
      [compactKey]: makeIngestParquet(compactRows),
      [badCompactKey]: makeIngestParquet([fallbackRows[0]]),
      [fallbackWinKey]: makeIngestParquet(fallbackRows),
    };
    const manifestFiles: ManifestFile[] = [
      { key: compactKey, start: "", end: "", size: 100, rows: 4 },
      { key: badCompactKey, start: "", end: "", size: 100, rows: 99 },
      { key: fallbackWinKey, start: "", end: "", size: 100, rows: 2 },
    ];

    const fromIso = new Date(day10).toISOString();
    const toIso = new Date(day11 + DAY_MS).toISOString();

    const { src: srcColumnar } = makeSource({
      files,
      manifestFiles,
      liveRows,
      cacheScope: "parity-scope",
    });
    const columnar = await readIngestLifecycle(srcColumnar, {
      from: fromIso,
      to: toIso,
      minimumBilledDays: 30,
    });

    const { src: srcRow } = makeSource({
      files,
      manifestFiles,
      liveRows,
    });
    const rowBased = await fetchIngestDeletedIntervals(
      { from: day10, to: day11 + DAY_MS },
      { user: "alice", role: "admin" },
      async (kind, range, options) =>
        readLogs(srcRow, {
          kind,
          from: range.from,
          to: range.to,
          columns: options?.columns,
          dedupe: options?.dedupe,
          sort: options?.sort,
        }),
      { minimumBilledDays: 30 },
    );

    const byId = <T extends { id: string }>(arr: T[]) =>
      [...arr].sort((a, b) => a.id.localeCompare(b.id));
    const byKey = <T extends { key: string }>(arr: T[]) =>
      [...arr].sort((a, b) => a.key.localeCompare(b.key));

    expect(byId(columnar.intervals)).toEqual(byId(rowBased.intervals));
    expect(byKey(columnar.outputs)).toEqual(byKey(rowBased.outputs));
    expect([...columnar.deletedParquetKeys].sort()).toEqual(
      [...(rowBased.deletedParquetKeys ?? [])].sort(),
    );
    expect(columnar.bytes).toBe(rowBased.bytes);
    expect(columnar.complete).toBe(rowBased.complete);
    expect(columnar.provenance).toBe(rowBased.provenance);
    expect(columnar.stats?.ignoredCompact).toBe(1);
  });

  it("caches per-file folds for interior files while re-filtering boundary files", async () => {
    const day10 = BASE_DAY;
    const day11 = BASE_DAY + DAY_MS;
    const day12 = BASE_DAY + 2 * DAY_MS;

    const interiorKey =
      "processed/ops/ingest_files/year=2026/month=11/day=11/compact=29901440-29901500-c1-n2.parquet";
    const boundaryKey =
      "processed/ops/ingest_files/year=2026/month=11/day=10/compact=29900000-29900060-c1-n2.parquet";

    const files = {
      [interiorKey]: makeIngestParquet([
        {
          timestamp: day11 + 1000,
          event_id: "i1",
          raw_key: "raw/interior.gz",
          raw_size: 500,
          status: "converted",
          state_version: 1,
          raw_deleted: false,
        },
        {
          timestamp: day11 + 2000,
          event_id: "i2",
          raw_key: "raw/interior.gz",
          raw_size: 500,
          status: "raw_deleted",
          state_version: 2,
          raw_deleted: true,
          raw_deleted_at: day11 + 2000,
        },
      ]),
      [boundaryKey]: makeIngestParquet([
        {
          timestamp: day10 + 1000,
          event_id: "b1",
          raw_key: "raw/early.gz",
          raw_size: 700,
          status: "raw_deleted",
          state_version: 1,
          raw_deleted: true,
          raw_deleted_at: day10 + 1000,
        },
        {
          timestamp: day10 + 12 * 3_600_000,
          event_id: "b2",
          raw_key: "raw/late.gz",
          raw_size: 800,
          status: "raw_deleted",
          state_version: 1,
          raw_deleted: true,
          raw_deleted_at: day10 + 12 * 3_600_000,
        },
      ]),
    };
    const manifestFiles: ManifestFile[] = [
      { key: interiorKey, start: "", end: "", size: 100, rows: 2 },
      { key: boundaryKey, start: "", end: "", size: 100, rows: 2 },
    ];

    const { src, fetchCalls } = makeSource({
      files,
      manifestFiles,
      cacheScope: "fold-cache-scope",
    });

    // First query: [day10 + 6h, day12) -> day11 is interior, day10 is boundary
    const first = await readIngestLifecycle(src, {
      from: new Date(day10 + 6 * 3_600_000).toISOString(),
      to: new Date(day12).toISOString(),
    });
    expect(fetchCalls).toEqual([interiorKey, boundaryKey]);
    expect(first.intervals.map((i) => i.id).sort()).toEqual([
      "raw_request:raw/interior.gz",
      "raw_request:raw/late.gz",
    ]);

    const second = await readIngestLifecycle(src, {
      from: new Date(day10 + 18 * 3_600_000).toISOString(),
      to: new Date(day12).toISOString(),
    });
    expect(fetchCalls).toEqual([interiorKey, boundaryKey, boundaryKey]);
    expect(second.intervals.map((i) => i.id)).toEqual([
      "raw_request:raw/interior.gz",
    ]);
  });

  it("persists interior file folds via writeIngestFold and serves post-clear loads from readIngestFold without fetching Parquet", async () => {
    const day10 = BASE_DAY;
    const day11 = BASE_DAY + DAY_MS;
    const day12 = BASE_DAY + 2 * DAY_MS;
    const interiorKey =
      "processed/ops/ingest_files/year=2026/month=11/day=11/compact=29901440-29901500-c1-n2.parquet";
    const files = {
      [interiorKey]: makeIngestParquet([
        {
          timestamp: day11 + 1000,
          event_id: "p1",
          raw_key: "raw/persisted.gz",
          raw_size: 1234,
          status: "converted",
          state_version: 1,
          output_keys_json: JSON.stringify([{ key: "processed/request/out.parquet", bytes: 456 }]),
          raw_deleted: false,
        },
        {
          timestamp: day11 + 2000,
          event_id: "p2",
          raw_key: "raw/persisted.gz",
          raw_size: 1234,
          status: "raw_deleted",
          state_version: 2,
          raw_deleted: true,
          raw_deleted_at: day11 + 2000,
        },
      ]),
    };
    const manifestFiles: ManifestFile[] = [
      { key: interiorKey, start: "", end: "", size: 100, rows: 2 },
    ];
    const persistedStore = new Map<string, ArrayBuffer>();
    const { src, fetchCalls } = makeSource({
      files,
      manifestFiles,
      cacheScope: "persisted-fold-scope",
    });
    const persistentSrc: OpsSource = {
      ...src,
      async readIngestFold(key) {
        const raw = persistedStore.get(key);
        return raw ? deserializeIngestLifecycleFold(raw) : null;
      },
      async writeIngestFold(key, fold: IngestLifecycleFold) {
        persistedStore.set(key, serializeIngestLifecycleFold(fold));
      },
    };

    const first = await readIngestLifecycle(persistentSrc, {
      from: new Date(day10).toISOString(),
      to: new Date(day12).toISOString(),
    });
    expect(fetchCalls).toEqual([interiorKey]);
    await new Promise((r) => setTimeout(r, 10));
    expect(persistedStore.has(interiorKey)).toBe(true);

    // Clear in-memory decoded cache (simulating fresh worker on warm navigation).
    clearOpsDecodedCache();
    fetchCalls.length = 0;

    const second = await readIngestLifecycle(persistentSrc, {
      from: new Date(day10).toISOString(),
      to: new Date(day12).toISOString(),
    });
    expect(fetchCalls).toEqual([]);
    expect(second.intervals).toEqual(first.intervals);
    expect(second.outputs).toEqual(first.outputs);
    expect(second.deletedParquetKeys).toEqual(first.deletedParquetKeys);
    expect(second.bytes).toBe(first.bytes);
  });

  it("fetches ops files up to OPS_FETCH_CONCURRENCY (32) in parallel", async () => {
    expect(OPS_FETCH_CONCURRENCY).toBe(32);
    const totalFiles = 40;
    const files: Record<string, ArrayBuffer> = {};
    const manifestFiles: ManifestFile[] = [];
    const sampleBuf = makeIngestParquet([
      {
        timestamp: BASE_DAY + 1000,
        event_id: "c1",
        raw_key: "raw/k.gz",
        raw_size: 10,
        status: "converted",
        state_version: 1,
        raw_deleted: false,
      },
    ]);
    for (let i = 0; i < totalFiles; i++) {
      const key = `processed/ops/ingest_files/year=2026/month=11/day=10/hour=00/window=${29900000 + i * 5}-${29900004 + i * 5}-ab${String(i).padStart(2, "0")}-n1.parquet`;
      files[key] = sampleBuf;
      manifestFiles.push({ key, start: "", end: "", size: 100, rows: 1 });
    }

    let inFlight = 0;
    let maxInFlight = 0;
    const { src } = makeSource({
      files,
      manifestFiles,
      async onFetchFile() {
        inFlight += 1;
        if (inFlight > maxInFlight) maxInFlight = inFlight;
        await new Promise((r) => setTimeout(r, 15));
        inFlight -= 1;
      },
    });

    await readIngestLifecycle(src, {
      from: new Date(BASE_DAY).toISOString(),
      to: new Date(BASE_DAY + DAY_MS).toISOString(),
    });
    expect(maxInFlight).toBe(32);
  });

  it("collects convertedFiles (raw_size, raw_bytes, rows) in IngestLifecycleFold and preserves them across serialize/deserialize", async () => {
    const key = "processed/ops/ingest_files/year=2026/month=11/day=10/compact=29900000-29900060-c1-n2.parquet";
    const buf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(BASE_DAY + 1000), new Date(BASE_DAY + 2000)] },
        { name: "event_id", type: "STRING", data: ["c1", "c2"] },
        { name: "raw_key", type: "STRING", data: ["raw/1.zst", "raw/2.zst"] },
        { name: "raw_size", type: "INT64", data: [BigInt(1200), BigInt(800)] },
        { name: "raw_bytes", type: "INT64", data: [BigInt(6000), BigInt(4000)] },
        { name: "rows", type: "INT64", data: [BigInt(50), BigInt(30)] },
        { name: "status", type: "STRING", data: ["converted", "raw_deleted"] },
        { name: "state_version", type: "INT32", data: [1, 2] },
        { name: "output_keys_json", type: "STRING", data: [null, null] },
        { name: "raw_deleted", type: "BOOLEAN", data: [false, true] },
        { name: "raw_deleted_at", type: "DOUBLE", data: [null, BASE_DAY + 2000] },
      ],
      codec: "SNAPPY",
    });
    const persisted = new Map<string, ArrayBuffer>();
    const { src, fetchCalls } = makeSource({
      files: { [key]: buf },
      manifestFiles: [{ key, start: "", end: "", size: buf.byteLength, rows: 2 }],
      cacheScope: "converted-fold-scope",
    });
    const persistentSrc: OpsSource = {
      ...src,
      async readIngestFold(k) {
        const raw = persisted.get(k);
        return raw ? deserializeIngestLifecycleFold(raw) : null;
      },
      async writeIngestFold(k, fold) {
        persisted.set(k, serializeIngestLifecycleFold(fold));
      },
    };
    const first = await readIngestLifecycle(persistentSrc, {
      from: new Date(BASE_DAY).toISOString(),
      to: new Date(BASE_DAY + DAY_MS).toISOString(),
    });
    expect((first as { convertedFiles?: unknown[] }).convertedFiles).toEqual([
      { timestamp: BASE_DAY + 1000, status: "converted", raw_size: 1200, raw_bytes: 6000, rows: 50 },
    ]);
    await new Promise((r) => setTimeout(r, 10));
    clearOpsDecodedCache();
    fetchCalls.length = 0;
    const second = await readIngestLifecycle(persistentSrc, {
      from: new Date(BASE_DAY).toISOString(),
      to: new Date(BASE_DAY + DAY_MS).toISOString(),
    });
    expect(fetchCalls).toEqual([]);
    expect((second as { convertedFiles?: unknown[] }).convertedFiles).toEqual([
      { timestamp: BASE_DAY + 1000, status: "converted", raw_size: 1200, raw_bytes: 6000, rows: 50 },
    ]);
  });

  it("rejects malformed tuple entries in deserializeIngestLifecycleFold without throwing", () => {
    const encoder = new TextEncoder();
    const badSamples = [
      { v: 3, r: 1, min: 0, max: 1, l: [["bad-tuple"]], o: [], d: [], c: [] },
      { v: 3, r: 1, min: 0, max: 1, l: [], o: [["key", 1, [2]]], d: [], c: [] },
      { v: 3, r: 1, min: 0, max: 1, l: [], o: [], d: [42], c: [] },
      { v: 3, r: 1, min: 0, max: 1, l: [], o: [], d: [], c: ["not-a-tuple"] },
    ];
    for (const bad of badSamples) {
      expect(deserializeIngestLifecycleFold(encoder.encode(JSON.stringify(bad)).buffer)).toBeNull();
    }
  });

  it("omitIntervals computes exact billingSummary, intervalCount, and filtered outputs without transferring full intervals", async () => {
    const oldDeletedAt = BASE_DAY + 2 * 3_600_000;
    const recentDeletedAt = BASE_DAY + 20 * 3_600_000;
    const snapshotObservedAt = BASE_DAY + 19 * 3_600_000;
    const fold = serializeIngestLifecycleFold({
      rowCount: 3,
      minTs: BASE_DAY,
      maxTs: BASE_DAY + DAY_MS,
      lifecycles: new Map([
        [
          "raw/old.gz",
          {
            dataset: "raw_request",
            earliestTs: BASE_DAY + 1000,
            sawNonDeleted: true,
            knownSize: 100_000_000,
            latest: { deleted: true, deletedAt: oldDeletedAt, rowAt: oldDeletedAt, version: 2 },
          },
        ],
        [
          "raw/recent.gz",
          {
            dataset: "raw_request",
            earliestTs: recentDeletedAt - 60_000,
            sawNonDeleted: true,
            knownSize: 50_000_000,
            latest: { deleted: true, deletedAt: recentDeletedAt, rowAt: recentDeletedAt, version: 2 },
          },
        ],
      ]),
      outputs: new Map([
        ["processed/old.parquet", { shares: new Map([["raw/old.gz", 1024]]), createdAt: BASE_DAY + 1000 }],
        ["processed/new.parquet", { shares: new Map([["raw/recent.gz", 2048]]), createdAt: recentDeletedAt }],
      ]),
      deletedParquetKeys: new Set(),
      seenDeletedJson: new Set(),
      convertedFiles: [],
    });
    const decoded = deserializeIngestLifecycleFold(fold)!;
    const billingWindow = { fromMs: BASE_DAY, toMs: BASE_DAY + DAY_MS };
    const full = finalizeIngestLifecycle(decoded, { minimumBilledDays: 30 });
    const expectedSummary = calculateStorageBilling(full.intervals, billingWindow.fromMs, billingWindow.toMs);
    const omitted = finalizeIngestLifecycle(decoded, {
      minimumBilledDays: 30,
      omitIntervals: true,
      billingWindow,
      outputsFromMs: snapshotObservedAt,
    } as never) as unknown as {
      intervals: unknown[];
      intervalCount?: number;
      recentDeletedIds?: string[];
      billingSummary?: unknown;
      outputs: { key: string }[];
      bytes: number;
    };
    expect(omitted.intervals).toEqual([]);
    expect(omitted.intervalCount).toBe(2);
    expect(omitted.bytes).toBe(full.bytes);
    expect(omitted.recentDeletedIds).toEqual(["raw_request:raw/recent.gz"]);
    expect(omitted.outputs.map((o) => o.key)).toEqual(["processed/new.parquet"]);
    expect(omitted.billingSummary).toEqual(expectedSummary);
  });

  it("bills deleted Parquet outputs with known creation size, offsets deletedBytesByDataset, and preserves ops dataset", () => {
    const fold = createIngestLifecycleFold();
    const createdAt = BASE_DAY + 1_000;
    const deletedAt = BASE_DAY + 3_600_000;
    const pqReqKey = "processed/request/year=2026/month=11/day=10/part-1.parquet";
    const pqRumKey = "processed/rum/year=2026/month=11/day=10/part-1.parquet";
    const pqOpsKey = "processed/ops/fos_usage/part-1.parquet";
    const missingKey = "processed/request/year=2026/month=10/day=01/unseen.parquet";

    foldIngestRows(fold, [
      {
        timestamp: createdAt,
        dataset: "request",
        status: "compacted",
        output_keys_json: JSON.stringify([{ key: pqReqKey, bytes: 4096 }]),
      },
      {
        timestamp: createdAt + 500,
        dataset: "rum",
        status: "compacted",
        output_keys_json: JSON.stringify([{ key: pqRumKey, bytes: 2048 }]),
      },
      {
        timestamp: createdAt + 1000,
        dataset: "ops",
        status: "compacted",
        output_keys_json: JSON.stringify([{ key: pqOpsKey, bytes: 1024 }]),
      },
      {
        timestamp: deletedAt,
        dataset: "request",
        status: "parquet_deleted",
        output_keys_json: JSON.stringify([pqReqKey, missingKey]),
      },
      {
        timestamp: deletedAt + 100,
        dataset: "rum",
        status: "parquet_deleted",
        output_keys_json: JSON.stringify([pqRumKey]),
      },
      {
        timestamp: deletedAt + 200,
        dataset: "ops",
        status: "parquet_deleted",
        output_keys_json: JSON.stringify([pqOpsKey]),
      },
      {
        timestamp: createdAt,
        dataset: "ops",
        raw_key: "ops/raw-1.gz",
        raw_size: 512,
        status: "converted",
        state_version: 1,
        raw_deleted: false,
      },
      {
        timestamp: deletedAt,
        dataset: "ops",
        raw_key: "ops/raw-1.gz",
        raw_size: 512,
        status: "raw_deleted",
        state_version: 2,
        raw_deleted: true,
        raw_deleted_at: deletedAt,
      },
    ]);

    const roundTripped = deserializeIngestLifecycleFold(serializeIngestLifecycleFold(fold))!;
    expect(roundTripped).not.toBeNull();
    const billingWindow = { fromMs: BASE_DAY, toMs: BASE_DAY + DAY_MS };
    const full = finalizeIngestLifecycle(roundTripped, {
      minimumBilledDays: 30,
      referenceMs: billingWindow.toMs,
    });
    expect(full.deletedBytesByDataset).toEqual({
      pq_request: 4096,
      pq_rum: 2048,
      pq_ops: 1024,
      ops: 512,
    });
    expect(full.recentDeletedBytesByDataset).toEqual({
      pq_request: 4096,
      pq_rum: 2048,
      pq_ops: 1024,
      ops: 512,
    });
    expect(full.currentDeletedBytesByDataset).toEqual({
      pq_request: 4096,
      pq_rum: 2048,
      pq_ops: 1024,
      ops: 512,
    });
    const pqInterval = full.intervals.find((iv) => iv.id === `pq_request:${pqReqKey}`);
    expect(pqInterval).toEqual({
      id: `pq_request:${pqReqKey}`,
      dataset: "pq_request",
      kind: "minimum_billed",
      bytes: 4096,
      createdAt,
      deletedAt,
      billedFrom: createdAt,
      billedUntil: createdAt + 30 * DAY_MS,
      complete: true,
      provenance: "cloud:ingest_files",
    });
    const expectedSummary = calculateStorageBilling(full.intervals, billingWindow.fromMs, billingWindow.toMs);
    const omitted = finalizeIngestLifecycle(roundTripped, {
      minimumBilledDays: 30,
      omitIntervals: true,
      billingWindow,
      referenceMs: billingWindow.toMs,
      deletedSinceMs: deletedAt - 10,
    });
    expect(omitted.billingSummary).toEqual(expectedSummary);
    expect(omitted.recentDeletedIds).toContain(`pq_request:${pqReqKey}`);
    expect(omitted.recentDeletedIds).toContain(`pq_rum:${pqRumKey}`);
    expect(omitted.recentDeletedIds).toContain(`pq_ops:${pqOpsKey}`);
    expect(omitted.deletedBytesByDataset).toEqual(full.deletedBytesByDataset);
    expect(omitted.intervalCount).toBe(full.intervals.length);
  });

  it("seeds deleted ops Parquet size from parquet_deleted metadata without double-counting creation rows", () => {
    const createdAt = BASE_DAY + 2_000;
    const deletedAt = BASE_DAY + 3_600_000;
    const opsKey = "processed/ops/api_telemetry/year=2026/month=11/day=10/window=100-200-n5.parquet";
    const bothKey = "processed/request/year=2026/month=11/day=10/part-2.parquet";

    const delOnly = createIngestLifecycleFold();
    foldIngestRows(delOnly, [
      {
        timestamp: deletedAt,
        dataset: "ops",
        status: "parquet_deleted",
        output_keys_json: JSON.stringify([
          { key: opsKey, bytes: 3072, created_at: createdAt },
          { key: bothKey, bytes: 4096, created_at: createdAt },
        ]),
      },
    ]);
    const created = createIngestLifecycleFold();
    foldIngestRows(created, [
      {
        timestamp: createdAt,
        dataset: "request",
        raw_key: "raw/a.gz",
        status: "converted",
        output_keys_json: JSON.stringify([{ key: bothKey, bytes: 4096 }]),
      },
    ]);

    const delFirst = createIngestLifecycleFold();
    mergeIngestLifecycleFold(delFirst, delOnly);
    mergeIngestLifecycleFold(delFirst, created);

    const createdFirst = createIngestLifecycleFold();
    mergeIngestLifecycleFold(createdFirst, created);
    mergeIngestLifecycleFold(createdFirst, delOnly);

    for (const merged of [delFirst, createdFirst]) {
      const res = finalizeIngestLifecycle(merged, {
        minimumBilledDays: 30,
        referenceMs: BASE_DAY + DAY_MS,
      });
      expect(res.deletedBytesByDataset).toEqual({
        pq_ops: 3072,
        pq_request: 4096,
      });
    }
  });
});
