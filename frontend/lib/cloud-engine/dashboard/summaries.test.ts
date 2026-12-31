// @vitest-environment node
import { parquetMetadata } from "hyparquet";
import { parquetWriteBuffer } from "hyparquet-writer";
import { readFileSync } from "node:fs";
import path from "node:path";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  CARD_FIELDS,
  COUNT_EPS,
  SUPPORTED_SUMMARY_VERSIONS,
  SUMMARY_VERSION,
  countsEqual,
  customCards,
  fingerprint,
  normalizeDashboardValue,
  parseSummaryMinSampleProb,
  planCoarsestFirst,
  planCompactsFromWindows,
  planFilteredSummaries,
  planSummaries,
  samplingMeta,
  SLICE_GROUPS,
  summaryValue,
  type CustomField,
} from "./summaries";
import { decodeRollup, mergeRollups, rollupToDecodedSummary } from "./rollup-query";
import {
  Aggregator,
  classifySummaryAgainstFilters,
  clearDashboardMemo,
  DASHBOARD_FILTERED_SUMMARY_SPEC,
  DASHBOARD_SUMMARY_SPEC,
  resolveSummaryFromSlices,
  runDashboard,
  searchFieldValues,
  type DashboardResult,
  type FileSource,
} from "./engine";
import type { DashboardFilter } from "./filters";
import { compactTag, fnv1a32 } from "../parquet-key";
import { Hll } from "./hll";
import type { ManifestFile } from "./manifest";
import { readColumns } from "./parquet";
import { editSummaryRows, LAYOUT_B, withRawCapture, withSummaryLayout } from "./summary-layout-fixture";
import { defineSummarySpec, readSummaryProjection, summaryProjectionLimits } from "./summary-projection";
import { fixtureSource, fixtureSourceMarker, parquetFixture, projectingSource, rangedReadsOnly } from "./test-fixtures";
import { insightsDeferredDetectors } from "../insights-rollup";
import { GENERATED_INSIGHT_SUMMARY_CONTRACT } from "../../generated/catalogMeta.generated";

async function decodeSummary(
  data: ArrayBuffer | readonly ArrayBuffer[],
  fromMs: number,
  toMs: number,
  custom: readonly CustomField[] = [],
  options: { slices?: boolean } = {},
) {
  const rollup = await decodeRollup(data, 300_000);
  return rollup ? rollupToDecodedSummary(rollup, fromMs, toMs, custom, options) : null;
}

// Written by `cargo test --test summary -- --ignored write_dashboard_fixtures`:
// raw windows of 2027-01-15 08:00-10:00Z, their summaries and the bundles the
// server builds from them (hour 08 urls exceed the bundle top K).
const DIR = path.join(__dirname, "__fixtures__", "summaries");
type IndexEntry = {
  key: string;
  file: string;
  size: number;
  kind: "raw" | "window" | "hour" | "day";
  start: number;
  end: number;
  rows: number;
  sources?: number;
  early?: boolean;
};
const INDEX: IndexEntry[] = JSON.parse(
  readFileSync(path.join(DIR, "index.json"), "utf8"),
);
const BUFFERS: Record<string, ArrayBuffer> = Object.fromEntries(
  INDEX.map((entry) => {
    const bytes = readFileSync(path.join(DIR, entry.file));
    return [
      entry.key,
      bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.length),
    ];
  }),
);
const LEGACY_BUFFERS = { ...BUFFERS };
beforeAll(async () => {
  const captured = ["timestamp", "status", "cache", "resp_bytes", "host", "url", "method", "country",
    "asn", "pop", "edge", "is_ipv6", "ttl", "age", "ua", "ip"];
  for (const entry of INDEX.filter((e) => e.kind === "raw")) {
    BUFFERS[entry.key] = await withRawCapture(BUFFERS[entry.key], captured);
    entry.size = BUFFERS[entry.key].byteLength;
  }
  const rawSchemas = INDEX.filter((e) => e.kind === "raw").map((e) =>
    new Set(parquetMetadata(BUFFERS[e.key]).schema.slice(1).map((field) => field.name)),
  );
  const fields = captured.filter((field) =>
    rawSchemas.every((schema) => schema.has(field)),
  );
  for (const entry of INDEX.filter((e) => e.kind !== "raw")) {
    const marked = await editSummaryRows(BUFFERS[entry.key], (rows) => [
      ...rows,
      ...fields.map((field) => ({
        bundle: "dim_totals", field, value: "ins_source", truncated: false,
      })),
    ]);
    BUFFERS[entry.key] = await withSummaryLayout(marked);
    entry.size = BUFFERS[entry.key].byteLength;
  }
}, 60_000);
const iso = (s: number) => new Date(s * 1000).toISOString();
const entry = (e: IndexEntry): ManifestFile => ({
  key: e.key,
  start: iso(e.start),
  end: iso(e.end),
  size: e.size,
  rows: e.rows,
  ...(e.kind === "raw" ? {} : { kind: e.kind, sources: e.sources }),
});
const RAW = INDEX.filter((e) => e.kind === "raw").map(entry);
const pick = (
  kind: IndexEntry["kind"],
  pred: (e: IndexEntry) => boolean = () => true,
) => INDEX.filter((e) => e.kind === kind && pred(e)).map(entry);
const HOUR_09 = 1_800_003_600;
const page = (files: ManifestFile[]) => ({
  files,
  next_cursor: null,
  complete: true,
});

async function run(
  from: string,
  to: string,
  raw: ManifestFile[],
  summaries: ManifestFile[],
  extra: Record<string, ArrayBuffer> = {},
) {
  const source = fixtureSource(
    [page(raw)],
    { ...BUFFERS, ...extra },
    { json: [], files: [] },
    [page(summaries)],
  );
  const result = await runDashboard(source, { from, to });
  return { result, files: source.log.files };
}

function withoutInlineSummaries(body: unknown): unknown {
  const { summary_files: _omitted, ...page } = body as Record<string, unknown>;
  return page;
}

function expectMatchesRaw(summary: DashboardResult, raw: DashboardResult) {
  expect(summary.totalRequests).toBe(raw.totalRequests);
  expect(summary.hasBytes).toBe(raw.hasBytes);
  expect(summary.buckets).toEqual(raw.buckets);
  const approximate: string[] = [];
  for (const field of CARD_FIELDS) {
    const card = summary.cards[field];
    const exact = raw.cards[field];
    if (!card.approximate) {
      const sorted = (c: typeof card) => ({
        ...c,
        all: c.all?.toSorted((x, y) =>
          String(x.value).localeCompare(String(y.value)),
        ),
      });
      expect(sorted(card), field).toEqual(sorted(exact));
      continue;
    }
    approximate.push(field);
    expect(card.total, field).toBe(exact.total);
    expect(card.top[0].count, field).toBeLessThanOrEqual(exact.top[0].count);
    const slack = card.unattributed ?? NaN;
    expect(slack, field).toBeGreaterThanOrEqual(0);
    expect(slack, field).toBeLessThanOrEqual(card.total);
    const shown = new Map(card.top.map((e) => [e.value, e.count]));
    for (const entry of exact.top) {
      const seen = shown.get(entry.value);
      if (seen !== undefined) {
        expect(entry.count - seen, field).toBeLessThanOrEqual(slack);
      }
    }
    if (field === "ip") {
      expect(
        Math.abs(card.distinct - exact.distinct) / exact.distinct,
        field,
      ).toBeLessThan(0.15);
    } else {
      expect(card.distinct, field).toBeLessThanOrEqual(exact.distinct);
    }
  }
  return approximate;
}

describe("summary readers", () => {
  it("reserves whole-file budget for actual raw reads before summary-covered fallback windows", async () => {
    const from = "2027-01-15T07:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const compactKey = "historical-compact-without-summary";
    const compactBytes = await parquetFixture([
      {
        timestamp: Date.parse("2027-01-15T07:00:01Z"),
        host: "historical.example",
        status: 200,
        cache: "HIT",
        resp_bytes: 7,
      },
    ]);
    const files = [
      ...RAW.map((file) => ({ ...file, size: 1024 * 1024 })),
      {
        key: compactKey,
        start: "2027-01-15T07:00:00Z",
        end: "2027-01-15T07:01:00Z",
        rows: 1,
        size: compactBytes.byteLength,
      },
    ];
    expect(RAW.length).toBeGreaterThanOrEqual(8);
    const downloaded = new Set<string>();
    const persisted = new Set<string>();
    const source = {
      cacheScope: "summary-covered-prefetch-budget",
      fetchJson: async () => {
        throw new Error("unexpected manifest request");
      },
      fetchFile: async (key: string) => {
        const cached = downloaded.has(key);
        downloaded.add(key);
        return { bytes: BUFFERS[key], cached };
      },
      persistFile: async (file: ManifestFile) => {
        const downloaded = !persisted.has(file.key);
        persisted.add(file.key);
        return { downloaded };
      },
      openParquet: async (file: ManifestFile) => {
        expect(file.key).toBe(compactKey);
        expect(persisted.has(file.key)).toBe(true);
        return {
          kind: "buffer" as const,
          bytes: compactBytes.slice(0),
          cached: true,
        };
      },
    };
    const options = {
      from,
      to,
      wallNow: () => Date.parse(to),
      manifest: { files, summaryFiles: pick("window"), complete: true },
    };
    const cold = await runDashboard(source, options);
    const warm = await runDashboard(source, options);
    const baseline = await run(from, to, files, [], {
      [compactKey]: compactBytes,
    });
    expectMatchesRaw(cold, baseline.result);
    expect(warm.totalRequests).toBe(cold.totalRequests);
    expect(warm.cards).toEqual(cold.cards);
    expect([...persisted]).toEqual([compactKey]);
    expect(warm.stats.fetched).toBe(0);
    expect(warm.stats.cached).toBe(warm.stats.listed);
  });

  it("serves warm summaries from decodedSummaries memory cache without re-reading storage when openParquet is present", async () => {
    const from = "2027-01-15T07:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const files = RAW.map((file) => ({ ...file, size: 1024 * 1024 }));
    const summaryFiles = pick("window");
    const fetchCounts = new Map<string, number>();
    const hasFileCalls: string[] = [];
    const source = {
      ...fixtureSource([page(files)], BUFFERS, undefined, [page(summaryFiles)]),
      cacheScope: "summary-warm-memory-cache",
      hasFile: async (key: string) => {
        hasFileCalls.push(key);
        return fetchCounts.has(key);
      },
      fetchFile: async (key: string) => {
        const prev = fetchCounts.get(key) ?? 0;
        fetchCounts.set(key, prev + 1);
        return { bytes: BUFFERS[key], cached: prev > 0 };
      },
      openParquet: async (file: ManifestFile) => ({
        kind: "buffer" as const,
        bytes: BUFFERS[file.key].slice(0),
        cached: true,
      }),
    };
    const options = {
      from,
      to,
      wallNow: () => Date.parse(to),
      manifest: { files, summaryFiles, complete: true },
    };
    const cold = await runDashboard(source, options);
    const summaryKeys = summaryFiles.map((f) => f.key);
    const coldSummaryFetches = summaryKeys.reduce(
      (sum, k) => sum + (fetchCounts.get(k) ?? 0),
      0,
    );
    expect(coldSummaryFetches).toBeGreaterThan(0);

    hasFileCalls.length = 0;
    const warm = await runDashboard(source, options);
    const warmSummaryFetches = summaryKeys.reduce(
      (sum, k) => sum + (fetchCounts.get(k) ?? 0),
      0,
    );
    expect(warmSummaryFetches).toBe(coldSummaryFetches);
    expect(hasFileCalls.filter((k) => summaryKeys.includes(k))).toEqual([]);
    expect(warm.totalRequests).toBe(cold.totalRequests);
    expect(warm.cards).toEqual(cold.cards);
    expect(warm.stats.fetched).toBe(0);
    expect(warm.stats.cached).toBe(warm.stats.listed);
  });

  it("restores each card field's raw type from the catalog", () => {
    const catalog = JSON.parse(
      readFileSync(
        path.join(
          __dirname,
          "../../../../compute/cloud/src/logging/catalog.json",
        ),
        "utf8",
      ),
    ) as { fields: { id: string; duckdb_type: string }[] };
    const types = new Map(catalog.fields.map((f) => [f.id, f.duckdb_type]));
    for (const field of CARD_FIELDS) {
      const type = types.get(field);
      const expected =
        type === "VARCHAR"
          ? "x"
          : type === "BOOLEAN"
            ? true
            : 12.5;
      const text =
        type === "BOOLEAN" ? "true" : type === "VARCHAR" ? "x" : "12.5";
      expect(summaryValue(field, text), field).toBe(expected);
    }
  });

  it("normalizes v2-compatible dashboard card values", () => {
    expect(summaryValue("host", "")).toBeNull();
    expect(summaryValue("io_input_format", "")).toBeNull();
    expect(normalizeDashboardValue("ttl", 3600.027)).toBe(3600);
    expect(normalizeDashboardValue("age", 0.5)).toBe(1);
    expect(normalizeDashboardValue("conn_requests", 1)).toBe("1");
    expect(normalizeDashboardValue("conn_requests", 2)).toBe("2–5");
    expect(normalizeDashboardValue("conn_requests", 6)).toBe("6–20");
    expect(normalizeDashboardValue("conn_requests", 21)).toBe("21+");
    expect(normalizeDashboardValue("conn_requests", 101)).toBe("21+");
  });

  it("fingerprints names like bundle.rs", () => {
    expect(fingerprint([])).toBe(BigInt("0xcbf29ce484222325"));
    const day = pick("day")[0].key;
    const hours = pick("hour", (e) => !e.early).map((f) =>
      f.key.slice(f.key.lastIndexOf("/") + 1),
    );
    expect(day).toContain(
      `-h${fingerprint(hours.sort()).toString(16).padStart(16, "0")}.parquet`,
    );
  });

  it("plans the day bundle, hour bundles with late windows, and raw boundaries", () => {
    const day = pick("day");
    const dayStart = Date.parse("2027-01-15T00:00:00Z");
    const all = planSummaries(RAW, day, dayStart, dayStart + 86_400_000);
    expect(all.summaries.map((s) => s.file.key)).toEqual([day[0].key]);
    expect(all.summaries[0].covers).toHaveLength(8);
    expect(all.raw).toEqual([]);

    const early = pick("hour", (e) => e.start === HOUR_09 && Boolean(e.early));
    const late = pick("window", (e) => e.start === HOUR_09 + 2700);
    const hour = planSummaries(
      RAW,
      [...early, ...late],
      HOUR_09 * 1000,
      (HOUR_09 + 3600) * 1000,
    );
    expect(hour.summaries.map((s) => s.covers.length)).toEqual([1, 3]);
    expect(hour.raw.map((f) => f.key)).toEqual(
      RAW.filter((f) => Date.parse(f.start) < HOUR_09 * 1000).map((f) => f.key),
    );

    const missing = planSummaries(
      RAW,
      early,
      HOUR_09 * 1000,
      (HOUR_09 + 3600) * 1000,
    );
    expect(missing.summaries).toEqual([]);

    const compact08: ManifestFile = {
      key: "svc/processed/request/year=2027/month=01/day=15/hour=08/catalog1/67833a44755110bf1c8a9d63cf1b51f33610f7fb58e7657d76f83685ce42fc01/compact=1800000000-1800002700-c2-n800-027f2a0d05906a11.parquet",
      start: "2027-01-15T08:00:00Z",
      end: "2027-01-15T08:47:00Z",
      rows: 800,
      size: 4096,
      sources: 2,
    };
    const rawWithCompact08 = [
      compact08,
      ...RAW.filter((f) => Date.parse(f.start) >= HOUR_09 * 1000),
    ];
    const hour08Bundle = pick("hour", (e) => e.start < HOUR_09);
    const plannedHour08 = planSummaries(
      rawWithCompact08,
      hour08Bundle,
      dayStart,
      dayStart + 86_400_000,
    );
    expect(plannedHour08.summaries.map((s) => s.file.key)).toEqual([
      hour08Bundle[0].key,
    ]);
    expect(plannedHour08.summaries[0].covers).toEqual([compact08]);
    const mismatchedCompact08: ManifestFile = {
      ...compact08,
      key: compact08.key.replace("-n800-", "-n81-"),
      rows: 81,
    };
    expect(
      planSummaries(
        [mismatchedCompact08],
        hour08Bundle,
        dayStart,
        dayStart + 86_400_000,
      ).summaries,
    ).toEqual([]);
    const plannedDayWithCompact = planSummaries(
      rawWithCompact08,
      day,
      dayStart,
      dayStart + 86_400_000,
    );
    expect(plannedDayWithCompact.summaries.map((s) => s.file.key)).toEqual([
      day[0].key,
    ]);
    expect(plannedDayWithCompact.raw).toEqual([]);
  });

  it("plan uses the open bundle and only later windows", () => {
    const windows09 = pick("window", (e) => e.start >= HOUR_09).sort(
      (a, b) => Date.parse(a.start) - Date.parse(b.start),
    );
    expect(windows09).toHaveLength(4);
    const covered = windows09.slice(0, 3);
    const later = windows09.slice(3);
    const endMs = Date.parse(covered[covered.length - 1].end);
    const rows = covered.reduce((sum, w) => sum + w.rows, 0);
    const fp = fingerprint(
      covered.map((w) => w.key.slice(w.key.lastIndexOf("/") + 1)).sort(),
    )
      .toString(16)
      .padStart(16, "0");
    const openKey = `processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=09-${endMs}-c${covered.length}-n${rows}-h${fp}.parquet`;
    const openFile: ManifestFile = {
      key: openKey,
      start: covered[0].start,
      end: covered[covered.length - 1].end,
      size: 1024,
      rows,
      kind: "hour",
      sources: covered.length,
    };
    const plan = planSummaries(
      RAW,
      [openFile, ...windows09],
      HOUR_09 * 1000,
      (HOUR_09 + 3600) * 1000,
    );
    expect(plan.summaries.map((s) => s.file.key)).toEqual([
      openKey,
      ...later.map((w) => w.key),
    ]);
    expect(plan.summaries.map((s) => s.covers.length)).toEqual([3, 1]);
    expect(
      plan.raw.filter((f) => Date.parse(f.start) >= HOUR_09 * 1000),
    ).toEqual([]);
  });

  it("plan uses an open bundle covering a set while a late window it does not cover is listed", () => {
    const windows09 = pick("window", (e) => e.start >= HOUR_09).sort(
      (a, b) => Date.parse(a.start) - Date.parse(b.start),
    );
    const covered = [windows09[0], windows09[2]];
    const listed = [windows09[1], windows09[3]];
    const rows = covered.reduce((sum, w) => sum + w.rows, 0);
    const fp = fingerprint(
      covered.map((w) => w.key.slice(w.key.lastIndexOf("/") + 1)).sort(),
    )
      .toString(16)
      .padStart(16, "0");
    const openKey = `processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=09-${Date.parse(windows09[2].end)}-c2-n${rows}-h${fp}.parquet`;
    const openFile: ManifestFile = {
      key: openKey,
      start: covered[0].start,
      end: covered[1].end,
      size: 1024,
      rows,
      kind: "hour",
      sources: 2,
    };
    const from = HOUR_09 * 1000;
    const to = (HOUR_09 + 3600) * 1000;
    for (const plan of [
      planSummaries(RAW, [openFile, ...listed], from, to),
      planCoarsestFirst(RAW, [openFile, ...listed], from, to),
    ]) {
      expect(
        plan.summaries.map((s) => [s.file.key, s.covers.length]).sort(),
      ).toEqual(
        [[openKey, 2], ...listed.map((w) => [w.key, 1])].sort(),
      );
      expect(plan.raw.filter((f) => Date.parse(f.start) >= from)).toEqual([]);
    }
    const missing = planSummaries(RAW, [openFile, windows09[3]], from, to);
    expect(missing.summaries.map((s) => s.file.key)).toEqual([windows09[3].key]);
    expect(
      missing.raw.filter((f) => Date.parse(f.start) >= from),
    ).toHaveLength(3);
  });

  it("fingerprint mismatch falls back to windows", () => {
    const windows09 = pick("window", (e) => e.start >= HOUR_09).sort(
      (a, b) => Date.parse(a.start) - Date.parse(b.start),
    );
    const covered = windows09.slice(0, 3);
    const endMs = Date.parse(covered[covered.length - 1].end);
    const rows = covered.reduce((sum, w) => sum + w.rows, 0);
    const openKey = `processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=09-${endMs}-c${covered.length}-n${rows}-h0000000000000000.parquet`;
    const badOpenFile: ManifestFile = {
      key: openKey,
      start: covered[0].start,
      end: covered[covered.length - 1].end,
      size: 1024,
      rows,
      kind: "hour",
      sources: covered.length,
    };
    const plan = planSummaries(
      RAW,
      [badOpenFile, ...windows09],
      HOUR_09 * 1000,
      (HOUR_09 + 3600) * 1000,
    );
    expect(plan.summaries.map((s) => s.file.key)).toEqual(
      windows09.map((w) => w.key),
    );
    expect(
      plan.raw.filter((f) => Date.parse(f.start) >= HOUR_09 * 1000),
    ).toEqual([]);
  });

  it("merges the Rust IP sketches into what TS builds from the raw IPs", async () => {
    const day = await decodeSummary(BUFFERS[pick("day")[0].key], 0, 4e12);
    const hll = new Hll();
    for (const file of RAW) {
      const { columns } = await readColumns(BUFFERS[file.key], [
        "ip",
        "timestamp",
      ]);
      const timestamps = Array.from(columns.get("timestamp") ?? []);
      Array.from(columns.get("ip") ?? []).forEach((ip, i) => {
        if (typeof ip === "string" && timestamps[i] != null) hll.add(ip);
      });
    }
    expect(day?.ipSketch?.toBytes()).toEqual(hll.toBytes());
  });

  it("decodes typed custom fields and rejects a summary without one", async () => {
    const t = Date.parse("2027-01-15T08:00:00Z");
    const rows: [string, string | null, string | null, number][] = [
      ["time_series", null, null, 6],
      ["field_totals", "tenant", null, 6],
      ["all_fields", "tenant", "acme", 4],
      ["all_fields", "tenant", "beta", 2],
      ["field_totals", "score", null, 6],
      ["all_fields", "score", "1", 6],
      ["field_totals", "probe_id", null, 6],
      ["all_fields", "probe_id", "42", 3],
      ["all_fields", "probe_id", "9007199254740992", 2],
      ["all_fields", "probe_id", "9007199254740993", 1],
      ["dim_totals", "probe_id", "ins_source", 0],
      ["field_totals", "flag", null, 2],
      ["all_fields", "flag", "true", 2],
      ["field_totals", "cmcd_br", null, 6],
      ["all_fields", "cmcd_br", "3000", 6],
    ];
    const write = (version: string) =>
      parquetWriteBuffer({
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r[0]) },
          {
            name: "bucket",
            type: "TIMESTAMP",
            data: rows.map(() => new Date(t)),
          },
          { name: "field", type: "STRING", data: rows.map((r) => r[1]) },
          { name: "value", type: "STRING", data: rows.map((r) => r[2]) },
          {
            name: "count",
            type: "INT64",
            data: rows.map((r) =>
              r[0] === "time_series" ? null : BigInt(r[3]),
            ),
          },
          {
            name: "requests",
            type: "INT64",
            data: rows.map((r) =>
              r[0] === "time_series" ? BigInt(r[3]) : null,
            ),
          },
        ],
        kvMetadata: [{ key: "flp_summary", value: version }],
      });
    const summary = write("3");
    const custom = [
      { id: "tenant", type: "string" },
      { id: "score", type: "number" },
      { id: "probe_id", type: "bigint" },
      { id: "flag", type: "boolean" },
    ] as const;
    const decoded = await decodeSummary(summary, t, t + 3_600_000, custom);
    expect(decoded?.rollup.counts.tenant).toEqual([
      ["acme", 4],
      ["beta", 2],
    ]);
    expect(decoded?.rollup.counts.score).toEqual([[1, 6]]);
    expect(decoded?.rollup.counts.probe_id).toEqual([[42, 3], ["9007199254740992", 2], ["9007199254740993", 1]]);
    expect(classifySummaryAgainstFilters(decoded!, [
      { field: "probe_id", value: "9007199254740993.0", mode: "include", customType: "bigint" },
    ])).toBe("partial");
    expect(classifySummaryAgainstFilters(decoded!, [
      { field: "probe_id", value: "10000000000000000", mode: ">", customType: "bigint" },
    ])).toBe("none");
    expect(decoded?.rollup.counts.flag).toEqual([[true, 2]]);
    expect(decoded?.rollup.nonNull).toMatchObject({ tenant: 6, flag: 2 });
    expect(decoded?.rollup.counts.cmcd_br).toBeUndefined();
    expect(
      (await decodeSummary(summary, t, t + 3_600_000))?.rollup.counts.tenant,
    ).toBeUndefined();
    // A summary written before the field existed would undercount it.
    expect(
      await decodeSummary(summary, t, t + 3_600_000, [
        ...custom,
        { id: "region_tag", type: "string" },
      ]),
    ).toBeNull();
    expect(
      await decodeSummary(write("2"), t, t + 3_600_000, custom),
    ).toBeNull();
  });

  it("projects a synthetic custom field and preserves its coverage through merging", async () => {
    const t = Date.parse("2027-01-15T08:00:00Z");
    const make = (captured: boolean, values: boolean) => {
      const rows: [string, string | null, string | null, number][] = [
        ["time_series", null, null, 6],
        ["field_totals", "extension_probe", null, values ? 5 : 0],
        ["field_totals", "decoy", null, 6],
        ["all_fields", "decoy", "unrequested", 6],
        ["dim_totals", "ip_win", "ins_ip", 0],
      ];
      if (captured) rows.push(["dim_totals", "extension_probe", "ins_source", 0]);
      if (values) rows.push(["all_fields", "extension_probe", "alpha", 4], ["all_fields", "extension_probe", "beta", 1]);
      return parquetWriteBuffer({
        columnData: [
          { name: "bundle", type: "STRING", data: rows.map((r) => r[0]) },
          { name: "bucket", type: "TIMESTAMP", data: rows.map(() => new Date(t)) },
          { name: "field", type: "STRING", data: rows.map((r) => r[1]) },
          { name: "value", type: "STRING", data: rows.map((r) => r[2]) },
          { name: "count", type: "INT64", data: rows.map((r) => r[0] === "time_series" ? null : BigInt(r[3])) },
          { name: "requests", type: "INT64", data: rows.map((r) => r[0] === "time_series" ? BigInt(r[3]) : null) },
        ],
        kvMetadata: [{ key: "flp_summary", value: "3" }],
      });
    };
    const requirementGroups = Object.values(GENERATED_INSIGHT_SUMMARY_CONTRACT).flatMap((requirement) =>
      [...requirement.all ?? [], ...requirement.window_all ?? [], ...(requirement.any ?? []).map((choice) => choice.group)]
        .map((key) => key.split("/")[0]),
    );
    const spec = defineSummarySpec({
      groups: ["time_series", "all_fields", "field_totals", "field_ip_totals", "dim_totals", "ins_source", "ins_ip", ...requirementGroups],
      columns: ["count", "requests"],
      fields: { all_fields: ["extension_probe"], ins_source: ["extension_probe"] },
    });
    const decode = async (bytes: ArrayBuffer) => {
      const key = "processed/summary/request/extension-probe.parquet";
      const buffers = { [key]: bytes };
      const source = projectingSource(fixtureSource([], buffers), buffers);
      const projection = await readSummaryProjection(source, {
        key, start: new Date(t).toISOString(), end: new Date(t + 300_000).toISOString(), size: bytes.byteLength, rows: 1,
      }, spec);
      expect(projection.whole).toBe(false);
      const rollup = await decodeRollup(projection.parts, 300_000, spec);
      expect(rollup).not.toBeNull();
      return rollup!;
    };
    const savedLimits = { ...summaryProjectionLimits };
    Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: Infinity });
    GENERATED_INSIGHT_SUMMARY_CONTRACT.extension_probe_detector = {
      all: ["ins_ip/ip_win"], required_fields: ["extension_probe"],
    };
    try {
      const captured = await decode(make(true, true));
      const empty = await decode(make(true, false));
      const unknown = await decode(make(false, false));
      expect(rollupToDecodedSummary(captured, t, t + 300_000, [{ id: "extension_probe", type: "string" }]))
        .toMatchObject({ rollup: { counts: { extension_probe: [["alpha", 4], ["beta", 1]] }, nonNull: { extension_probe: 5 } } });
      expect(captured.fields.has("decoy")).toBe(false);
      expect(captured.fieldTotals?.has("decoy")).toBe(false);
      expect(empty.present?.has("ins_source/extension_probe")).toBe(true);
      expect(empty.fieldTotals?.get("extension_probe")).toBe(0);
      expect(unknown.present?.has("ins_source/extension_probe")).toBe(false);
      expect(mergeRollups([captured, unknown]).present?.has("ins_source/extension_probe")).toBe(false);
      expect(insightsDeferredDetectors(captured).has("extension_probe_detector")).toBe(false);
      expect(insightsDeferredDetectors(empty).has("extension_probe_detector")).toBe(false);
      expect(insightsDeferredDetectors(unknown).has("extension_probe_detector")).toBe(true);
      expect(insightsDeferredDetectors(mergeRollups([captured, unknown])).has("extension_probe_detector")).toBe(true);
    } finally {
      delete GENERATED_INSIGHT_SUMMARY_CONTRACT.extension_probe_detector;
      Object.assign(summaryProjectionLimits, savedLimits);
    }
  });

  it("rejects a summary of another version or reaching outside the range", async () => {
    const key = pick("hour", (e) => e.start === HOUR_09 && !e.early)[0].key;
    const decoded = await decodeSummary(
      BUFFERS[key],
      HOUR_09 * 1000,
      (HOUR_09 + 3600) * 1000,
    );
    expect(decoded?.rollup.totalRequests).toBe(796);
    expect(decoded?.ipSketch).toBeInstanceOf(Hll);
    expect(
      await decodeSummary(
        BUFFERS[key],
        HOUR_09 * 1000,
        (HOUR_09 + 1800) * 1000,
      ),
    ).toBeNull();
    expect(
      await decodeSummary(BUFFERS[RAW[0].key], 0, Number.MAX_SAFE_INTEGER),
    ).toBeNull();
  });

  it("answers a whole day from its bundle as raw Parquet would", async () => {
    const from = "2027-01-15T00:00:00Z";
    const to = "2027-01-16T00:00:00Z";
    const raw = await run(from, to, RAW, []);
    const summary = await run(from, to, RAW, pick("day"));
    expect(summary.files).toEqual(pick("day").map((f) => f.key));
    expect(summary.result.stats.listed).toBe(1);
    expect(summary.result.stats.rows).toBe(raw.result.stats.rows);
    const approximate = expectMatchesRaw(summary.result, raw.result);
    expect(approximate).toContain("url");
    expect(approximate.length).toBeLessThan(CARD_FIELDS.length / 2);
  });

  it("answers closed hours from hour bundles and late window summaries", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const raw = await run(from, to, RAW, []);
    const hours = await run(
      from,
      to,
      RAW,
      pick("hour", (e) => !e.early),
    );
    expect(hours.files).toHaveLength(2);
    expect(expectMatchesRaw(hours.result, raw.result)).toEqual(["ip"]);

    const lateWindow = pick("window", (e) => e.start === HOUR_09 + 2700);
    const early = await run(from, to, RAW, [
      ...pick("hour", (e) => e.start < HOUR_09 && !e.early),
      ...pick("hour", (e) => e.start === HOUR_09 && Boolean(e.early)),
      ...lateWindow,
    ]);
    expect(early.files).toHaveLength(3);
    expectMatchesRaw(early.result, raw.result);
  });

  it("reads raw Parquet for partial windows and exactly matches window summaries", async () => {
    const from = "2027-01-15T08:07:00Z";
    const to = "2027-01-15T09:30:00Z";
    const raw = await run(from, to, RAW, []);
    const mixed = await run(
      from,
      to,
      RAW,
      pick(
        "window",
        (e) => e.start >= 1_800_000_900 && e.end <= HOUR_09 + 1800,
      ),
    );
    expect(mixed.files.filter((k) => k.includes("/window="))).toEqual([
      RAW[0].key,
    ]);
    expect(expectMatchesRaw(mixed.result, raw.result)).toEqual([]);
  });

  it("reads raw Parquet for an hour whose bundle misses a window", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const extraKey =
      "processed/request/year=2027/month=01/day=15/hour=09/window=1800006300-1800007200-p2s0-n2.parquet";
    const extra = {
      [extraKey]: parquetFixture([
        {
          timestamp: (HOUR_09 + 3000) * 1000,
          status: 503,
          cache: "MISS",
          resp_bytes: 7,
          host: "late.example",
        },
        {
          timestamp: (HOUR_09 + 3001) * 1000,
          status: 200,
          cache: "HIT",
          resp_bytes: 9,
          host: "late.example",
        },
      ]),
    };
    const files = [
      ...RAW,
      {
        key: extraKey,
        start: iso(HOUR_09 + 2700),
        end: iso(HOUR_09 + 3600),
        size: 1,
        rows: 2,
      },
    ];
    const raw = await run(from, to, files, [], extra);
    const summarySource = fixtureSource(
      [page(files)],
      { ...BUFFERS, ...extra },
      { json: [], files: [] },
      [page(pick("hour", (e) => !e.early))],
    );
    const summaryResult = await runDashboard(summarySource, {
      from,
      to,
      manifest: {
        files,
        complete: true,
        summaryFiles: pick("hour", (e) => !e.early),
        summaryRange: { from, to },
      },
    });
    expect(
      summarySource.log.files.filter((k) => k.includes("hour=09/window=")),
    ).toHaveLength(5);
    expect(summaryResult.cards.host.top[0]).toBeDefined();
    expectMatchesRaw(summaryResult, raw.result);
  });

  it("falls back to raw Parquet when the summary listing fails", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const raw = await run(from, to, RAW, []);
    const source = fixtureSource([page(RAW)], BUFFERS);
    const failing = {
      ...source,
      async fetchJson(url: string, signal?: AbortSignal) {
        if (url.includes("view=summary")) throw new Error("503");
        return withoutInlineSummaries(await source.fetchJson(url, signal));
      },
    };
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const result = await runDashboard(failing, { from, to });
      expect(expectMatchesRaw(result, raw.result)).toEqual([]);
      expect(result.stats).toMatchObject({
        summaryListing: "failed",
        summaryFiles: 0,
      });
      expect(warn).toHaveBeenCalledWith(
        "fla: summary listing failed; reading raw Parquet",
        expect.any(Error),
      );
    } finally {
      warn.mockRestore();
    }
  });

  it("reports an incomplete summary listing and how many summaries a run used", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const raw = await run(from, to, RAW, []);
    const incomplete = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [
        {
          files: pick("hour", (e) => !e.early),
          next_cursor: null,
          complete: false,
        },
      ],
    );
    const legacy = {
      ...incomplete,
      async fetchJson(url: string, signal?: AbortSignal) {
        return withoutInlineSummaries(await incomplete.fetchJson(url, signal));
      },
    };
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const result = await runDashboard(legacy, { from, to });
      expect(expectMatchesRaw(result, raw.result)).toEqual([]);
      expect(result.stats).toMatchObject({
        summaryListing: "incomplete",
        summaryFiles: 0,
      });
      expect(warn).toHaveBeenCalledWith(
        "fla: summary listing incomplete; reading raw Parquet",
      );
    } finally {
      warn.mockRestore();
    }
    const listed = await run(
      from,
      to,
      RAW,
      pick("hour", (e) => !e.early),
    );
    expect(listed.result.stats).toMatchObject({
      summaryListing: "listed",
      summaryFiles: 2,
    });
  });

  it("lists summaries when the raw listing omits them", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const hours = pick("hour", (e) => !e.early);
    const source = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [page(hours)],
    );
    const legacy = {
      ...source,
      async fetchJson(url: string, signal?: AbortSignal) {
        const body = await source.fetchJson(url, signal);
        return url.includes("view=summary") ? body : withoutInlineSummaries(body);
      },
    };
    const result = await runDashboard(legacy, { from, to });
    expect(source.log.summary).toHaveLength(1);
    expect(result.stats).toMatchObject({
      summaryListing: "listed",
      summaryFiles: 2,
    });
    const listed = await run(from, to, RAW, hours);
    expect(source.log.files.toSorted()).toEqual(listed.files.toSorted());
  });

  it("lists view=summary first without calling view=raw when bundles cover the range", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const hours = pick("hour", (e) => !e.early);
    const listed = await run(from, to, RAW, hours);
    const source = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [page(hours)],
    );
    const result = await runDashboard(source, { from, to });
    expect(result.stats).toMatchObject({ summaryListing: "listed", summaryFiles: 2 });
    expect(source.log.files.toSorted()).toEqual(listed.files.toSorted());
    expect(source.log.summary).toHaveLength(1);
    expect(source.log.json).toEqual([]);
  });

  it("classifies summaries against filters and edgeOnly while respecting truncated fields", async () => {
    const dayKey = pick("day")[0].key;
    const h08Key = pick("hour", (e) => e.start < HOUR_09 && !e.early)[0].key;
    const h09Key = pick("hour", (e) => e.start === HOUR_09 && !e.early)[0].key;
    const day = (await decodeSummary(BUFFERS[dayKey], 0, 4e12))!;
    const h08 = (await decodeSummary(BUFFERS[h08Key], 0, 4e12))!;
    const h09 = (await decodeSummary(BUFFERS[h09Key], 0, 4e12))!;
    expect(day.truncated).toContain("url");
    expect(h08.truncated).toContain("ip");
    expect(h09.truncated).not.toContain("url");

    const f = (
      mode: DashboardFilter["mode"],
      field: string,
      value: string,
    ): DashboardFilter => ({ mode, field, value });

    // Non-truncated field with 0 matches -> "none"; 0 excluded matches -> "all".
    expect(
      classifySummaryAgainstFilters(h08, [f("include", "country", "FR")]),
    ).toBe("none");
    expect(
      classifySummaryAgainstFilters(h08, [f("exclude", "country", "FR")]),
    ).toBe("all");
    expect(
      classifySummaryAgainstFilters(h08, [f("include", "country", "US")]),
    ).toBe("partial");

    // In hour 09, `url` is NOT truncated and only has `/q/*` and `/hot/*` URLs.
    expect(
      classifySummaryAgainstFilters(h09, [f("include", "url", "/p/0")]),
    ).toBe("none");
    expect(
      classifySummaryAgainstFilters(h09, [f("exclude", "url", "/p/*")]),
    ).toBe("all");

    // In the day bundle, `url` IS truncated (`unattributed > 0`), so a value missing
    // from the kept top-K list must NOT be pruned as "none" or merged as "all".
    const keptDayUrls = new Set(day.rollup.counts.url.map(([v]) => String(v)));
    const droppedUrl = Array.from({ length: 620 }, (_, i) => `/p/${i}`).find(
      (u) => !keptDayUrls.has(u),
    )!;
    expect(droppedUrl).toBeDefined();
    expect(
      classifySummaryAgainstFilters(day, [f("include", "url", droppedUrl)]),
    ).toBe("partial");
    expect(
      classifySummaryAgainstFilters(day, [f("exclude", "url", droppedUrl)]),
    ).toBe("partial");

    expect(classifySummaryAgainstFilters(h08, [], true)).toBe("partial");
    const allEdgeSummary = {
      ...h09,
      rollup: {
        ...h09.rollup,
        counts: {
          ...h09.rollup.counts,
          edge: [[true, h09.rollup.totalRequests] as [boolean, number]],
        },
        nonNull: { ...h09.rollup.nonNull, edge: h09.rollup.totalRequests },
      },
    };
    expect(classifySummaryAgainstFilters(allEdgeSummary, [], true)).toBe("all");
    const allShieldSummary = {
      ...h09,
      rollup: {
        ...h09.rollup,
        counts: {
          ...h09.rollup.counts,
          edge: [[false, h09.rollup.totalRequests] as [boolean, number]],
        },
        nonNull: { ...h09.rollup.nonNull, edge: h09.rollup.totalRequests },
      },
    };
    expect(classifySummaryAgainstFilters(allShieldSummary, [], true)).toBe(
      "none",
    );
  });

  it("reuses cached summaries from the prior load to prune 0%-match and merge 100%-match hours on filtered runs", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const hourBundles = pick("hour", (e) => !e.early);
    const source = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [page(hourBundles)],
    );

    const initial = await runDashboard(source, { from, to });
    expect(initial.stats).toMatchObject({ listed: 2, fetched: 2, cached: 0 });
    expect(source.log.files).toHaveLength(2);

    const runRawFiltered = async (filters: DashboardFilter[]) => {
      const rawSource = fixtureSource([page(RAW)], BUFFERS);
      return runDashboard(rawSource, { from, to, filters });
    };

    const noneFilters: DashboardFilter[] = [
      { mode: "include", field: "country", value: "FR" },
    ];
    const noneResult = await runDashboard(source, {
      from,
      to,
      filters: noneFilters,
    });
    expect(noneResult.stats).toMatchObject({
      listed: 2,
      fetched: 0,
      cached: 2,
    });
    expect(source.log.files).toHaveLength(2);
    expectMatchesRaw(noneResult, await runRawFiltered(noneFilters));

    const allFilters: DashboardFilter[] = [
      { mode: "exclude", field: "country", value: "FR" },
    ];
    const allResult = await runDashboard(source, {
      from,
      to,
      filters: allFilters,
    });
    expect(allResult.stats).toMatchObject({ listed: 2, fetched: 0, cached: 2 });
    expect(source.log.files).toHaveLength(2);
    expectMatchesRaw(allResult, await runRawFiltered(allFilters));

    const excludePFilters: DashboardFilter[] = [
      { mode: "exclude", field: "url", value: "/p/*" },
    ];
    const excludePResult = await runDashboard(source, {
      from,
      to,
      filters: excludePFilters,
    });
    expect(excludePResult.stats).toMatchObject({
      listed: 5,
      fetched: 4,
      cached: 1,
    });
    expect(
      source.log.files.slice(2).every((k) => k.includes("hour=08/window=")),
    ).toBe(true);
    expectMatchesRaw(excludePResult, await runRawFiltered(excludePFilters));

    const includeP0Filters: DashboardFilter[] = [
      { mode: "include", field: "url", value: "/p/0" },
    ];
    const includeP0Result = await runDashboard(source, {
      from,
      to,
      filters: includeP0Filters,
    });
    expect(includeP0Result.totalRequests).toBeGreaterThan(0);
    expect(includeP0Result.stats).toMatchObject({
      listed: 5,
      fetched: 0,
      cached: 5,
    });
    expect(source.log.files).toHaveLength(6);
    expectMatchesRaw(includeP0Result, await runRawFiltered(includeP0Filters));
  });

  it("falls back from a partial cached day bundle to cached hour bundles before fetching raw windows", async () => {
    const from = "2027-01-15T00:00:00Z";
    const to = "2027-01-16T00:00:00Z";
    const dayBundles = pick("day");
    const hourBundles = pick("hour", (e) => !e.early);
    const day = (await decodeSummary(BUFFERS[dayBundles[0].key], 0, 4e12))!;
    const h08 = (await decodeSummary(
      BUFFERS[hourBundles.find((f) => f.key.includes("hour_bundle=08"))!.key],
      0,
      4e12,
    ))!;
    const keptDayUrls = new Set(day.rollup.counts.url.map(([v]) => String(v)));
    const droppedFromDayUrl = h08.rollup.counts.url
      .map(([v]) => String(v))
      .find((u) => u.startsWith("/p/") && !keptDayUrls.has(u))!;
    expect(droppedFromDayUrl).toBeDefined();

    const source = fixtureSource([page(RAW)], BUFFERS);

    await runDashboard(source, {
      from: "2027-01-15T08:00:00Z",
      to: "2027-01-15T10:00:00Z",
      manifest: { complete: true, files: RAW, summaryFiles: hourBundles },
    });
    await runDashboard(source, {
      from,
      to,
      manifest: { complete: true, files: RAW, summaryFiles: dayBundles },
    });
    const filesBeforeFilter = source.log.files.length;
    expect(filesBeforeFilter).toBe(3);

    // Filter on 24h range for a `/p/*` URL truncated from `day_bundle` (`unattributed > 0`):
    // - `day_bundle` must NOT be falsely pruned as "none"; it classifies as "partial"
    // - falls back to `hour_bundle=08` ("partial") and `hour_bundle=09` ("none", pruned!)
    // - fetches only hour 08's 4 raw windows.
    const filters: DashboardFilter[] = [
      { mode: "include", field: "url", value: droppedFromDayUrl },
    ];
    const filtered = await runDashboard(source, {
      from,
      to,
      filters,
      manifest: { complete: true, files: RAW, summaryFiles: dayBundles },
    });
    expect(filtered.totalRequests).toBeGreaterThan(0);
    const newlyFetched = source.log.files.slice(filesBeforeFilter);
    expect(newlyFetched).toHaveLength(4);
    expect(newlyFetched.every((k) => k.includes("hour=08/window="))).toBe(true);

    const rawSource = fixtureSource([page(RAW)], BUFFERS);
    const rawFiltered = await runDashboard(rawSource, { from, to, filters });
    expectMatchesRaw(filtered, rawFiltered);
  });
});

describe("pivot slices", () => {
  afterEach(() => clearDashboardMemo());
  const from = "2027-01-15T08:00:00Z";
  const to = "2027-01-15T10:00:00Z";
  const rawFiltered = (filters: DashboardFilter[], edgeOnly = false) =>
    runDashboard(fixtureSource([page(RAW)], BUFFERS), {
      from,
      to,
      filters,
      edgeOnly,
    });
  const coldFiltered = async (
    summaries: ManifestFile[],
    filters: DashboardFilter[],
    edgeOnly = false,
    range = { from, to },
  ) => {
    const source = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [page(summaries)],
    );
    const result = await runDashboard(source, { ...range, filters, edgeOnly });
    return { result, files: source.log.files };
  };
  const status = (value: string, mode: DashboardFilter["mode"] = "include") =>
    ({ field: "status", value, mode }) as DashboardFilter;

  it("does not classify missing field counts without source coverage as empty", async () => {
    const [hour] = pick("hour", (e) => !e.early);
    const decoded = (await decodeSummary(LEGACY_BUFFERS[hour.key], 0, 4e12, [], { slices: true }))!;
    const { country: _countryCounts, ...counts } = decoded.rollup.counts;
    const { country: _countryNonNull, ...nonNull } = decoded.rollup.nonNull;
    const summary = { ...decoded, rollup: { ...decoded.rollup, counts, nonNull } };
    expect(classifySummaryAgainstFilters(summary, [{ field: "country", value: "US", mode: "include" }])).toBe("partial");
    expect(classifySummaryAgainstFilters(summary, [{ field: "country", value: "US", mode: "exclude" }])).toBe("partial");
    expect(resolveSummaryFromSlices(summary, [status("418")])).toBeNull();
    expect(classifySummaryAgainstFilters(summary, [{ field: "country", value: "", mode: "include" }])).toBe("all");
    const empty = { ...summary, rollup: { ...summary.rollup, totalRequests: 0 } };
    expect(classifySummaryAgainstFilters(empty, [{ field: "country", value: "US", mode: "include" }])).toBe("none");
  });

  it("does not prune captured filters when the summary omitted their counts, even on a pivot", async () => {
    const [hour] = pick("hour", (e) => !e.early);
    const stale = await editSummaryRows(BUFFERS[hour.key], (rows) =>
      rows.filter((row) => row.field !== "country" || row.bundle === "dim_totals"),
    );
    const summary = (await decodeSummary(stale, 0, 4e12, [], { slices: true }))!;
    const country = { field: "country", value: "US", mode: "include" } as const;
    expect(summary.missingFields).toContain("country");
    expect(classifySummaryAgainstFilters(summary, [country])).toBe("partial");
    expect(classifySummaryAgainstFilters(summary, [{ ...country, mode: "exclude" }])).toBe("partial");
    expect(resolveSummaryFromSlices(summary, [status("200"), country])).toBeNull();
  });

  it("treats a covered empty field as empty, but a legacy part makes its coverage unknown", async () => {
    const [hour] = pick("hour", (e) => !e.early);
    const covered = await editSummaryRows(LEGACY_BUFFERS[hour.key], (rows) => [
      ...rows.filter((row) => row.field !== "country"),
      { ...rows[0], bundle: "dim_totals", field: "country", value: "ins_source", truncated: false },
      { ...rows[0], bundle: "field_totals", field: "country", count: BigInt(0), truncated: false },
    ]);
    const legacy = await editSummaryRows(LEGACY_BUFFERS[hour.key], (rows) =>
      rows.filter((row) => row.field !== "country"),
    );
    const filter = [{ field: "country", value: "US", mode: "include" }] as const;
    const coveredRollup = (await decodeRollup(covered, 300_000, DASHBOARD_FILTERED_SUMMARY_SPEC))!;
    const decoded = rollupToDecodedSummary(coveredRollup, 0, 4e12)!;
    expect(classifySummaryAgainstFilters(decoded, filter)).toBe("none");
    expect(classifySummaryAgainstFilters(decoded, [{ field: "country", value: "US", mode: "exclude" }])).toBe("all");
    const withoutSlices = (await decodeRollup(covered, 300_000, DASHBOARD_SUMMARY_SPEC))!;
    expect(classifySummaryAgainstFilters(rollupToDecodedSummary(withoutSlices, 0, 4e12)!, filter)).toBe("none");
    const legacyRollup = (await decodeRollup(legacy, 300_000, DASHBOARD_FILTERED_SUMMARY_SPEC))!;
    const mixed = rollupToDecodedSummary(mergeRollups([coveredRollup, legacyRollup]), 0, 4e12)!;
    expect(classifySummaryAgainstFilters(mixed, filter)).toBe("partial");
  });

  it("splits every summary's time-series rows across its status slices", async () => {
    for (const file of INDEX.filter((e) => e.kind !== "raw").map(entry)) {
      const decoded = (await decodeSummary(BUFFERS[file.key], 0, 4e12, [], {
        slices: true,
      }))!;
      const pivot = decoded.slices?.get("status");
      expect(pivot, file.key).toBeDefined();
      expect(pivot!.truncated).toBe(false);
      const slices = [...pivot!.values.values()];
      expect(
        slices.reduce((sum, s) => sum + s.rollup.totalRequests, 0),
        file.key,
      ).toBe(decoded.rollup.totalRequests);
      expect(
        (await decodeSummary(BUFFERS[file.key], 0, 4e12))!.slices,
      ).toBeUndefined();
    }
  });

  it.each([
    ["one value", [status("200")]],
    ["several values", [status("200"), status("304")]],
    ["a wildcard", [status("5*")]],
    ["an exclude", [status("200", "exclude")]],
    ["include and exclude", [status("*"), status("404", "exclude")]],
    ["no value present", [status("418")]],
  ])(
    "answers a status filter with %s from cold hour bundles without raw reads",
    async (_, filters) => {
      const hours = pick("hour", (e) => !e.early);
      const { result, files } = await coldFiltered(hours, filters);
      expect(files.sort()).toEqual(hours.map((f) => f.key).sort());
      expect(result.stats).toMatchObject({ listed: 2, fetched: 2, cached: 0 });
      const raw = await rawFiltered(filters);
      expectMatchesRaw(result, raw);
      expect(result.cards.ip.distinct).toBeGreaterThanOrEqual(
        filters[0].value === "418" ? 0 : 1,
      );
    },
  );

  it("answers from windows and from the day bundle as from raw", async () => {
    const filters = [status("200"), status("503")];
    const windows = pick("window");
    const fromWindows = await coldFiltered(windows, filters);
    expect(fromWindows.files.every((k) => k.includes("/summary="))).toBe(true);
    expect(expectMatchesRaw(fromWindows.result, await rawFiltered(filters))).toEqual(
      [],
    );
    const range = { from: "2027-01-15T00:00:00Z", to: "2027-01-16T00:00:00Z" };
    const day = await coldFiltered(pick("day"), filters, false, range);
    expect(day.files).toEqual(pick("day").map((f) => f.key));
    expectMatchesRaw(
      day.result,
      await runDashboard(fixtureSource([page(RAW)], BUFFERS), {
        ...range,
        filters,
      }),
    );
  });

  it("narrows by other filters within a slice, and reads raw when the slice only partly matches them", async () => {
    const hours = pick("hour", (e) => !e.early);
    const whole = [status("404"), { field: "method", value: "GET", mode: "include" } as const];
    const sliced = await coldFiltered(hours, whole);
    expect(sliced.files.every((k) => k.includes("hour_bundle="))).toBe(true);
    expectMatchesRaw(sliced.result, await rawFiltered(whole));
    const none = [status("404"), { field: "method", value: "POST", mode: "include" } as const];
    const pruned = await coldFiltered(hours, none);
    expect(pruned.result.totalRequests).toBe(0);
    expect(pruned.files.every((k) => k.includes("hour_bundle="))).toBe(true);
    const partial = [status("200"), { field: "country", value: "US", mode: "include" } as const];
    const mixed = await coldFiltered(hours, partial);
    expect(mixed.files.some((k) => k.includes("/window="))).toBe(true);
    expectMatchesRaw(mixed.result, await rawFiltered(partial));
    const edge = await coldFiltered(hours, [status("200")], true);
    expectMatchesRaw(edge.result, await rawFiltered([status("200")], true));
  });

  it("leaves cut pivots, and excludes over rows no slice holds, to the whole summary", async () => {
    const [hour] = pick("hour", (e) => !e.early);
    const decoded = (await decodeSummary(BUFFERS[hour.key], 0, 4e12, [], {
      slices: true,
    }))!;
    const pivot = decoded.slices!.get("status")!;
    const ok = resolveSummaryFromSlices(decoded, [status("200")]);
    expect(ok).not.toBeNull();
    expect(ok).not.toBe("none");
    const cut = { ...decoded, slices: new Map([["status", { ...pivot, truncated: true }]]) };
    expect(resolveSummaryFromSlices(cut, [status("200")])).toBeNull();
    const values = new Map(pivot.values);
    values.delete("304");
    const nulls = { ...decoded, slices: new Map([["status", { ...pivot, values }]]) };
    expect(resolveSummaryFromSlices(nulls, [status("200")])).toEqual(ok);
    expect(resolveSummaryFromSlices(nulls, [status("200", "exclude")])).toBeNull();
    expect(resolveSummaryFromSlices(decoded, [status("200", "exclude")])).not.toBeNull();
  });

  it("answers an open hour's compacts from the window summaries they name", async () => {
    // The ingest worker compacts an open hour's windows before its bundle catches up; their
    // summaries stay listed and the compact's name tags them.
    const windows09 = RAW.filter((f) => f.key.includes("/hour=09/"));
    const compacts = windows09.slice(0, 2).map((window): ManifestFile => {
      const name = /window=(\d+)-(\d+)-(.+)-n(\d+)\.parquet$/.exec(window.key)!;
      const tag = fnv1a32(`window=${name[1]}-${name[2]}-${name[3]}-n${name[4]}.parquet`)
        .toString(16)
        .padStart(8, "0");
      return {
        ...window,
        key: window.key.replace(/window=.*$/, `compact=${name[1]}-${name[2]}-c1-n${name[4]}-${tag}.parquet`),
        sources: 1,
      };
    });
    const raw = [...RAW.filter((f) => !windows09.slice(0, 2).includes(f)), ...compacts];
    const buffers = { ...BUFFERS };
    compacts.forEach((compact, i) => (buffers[compact.key] = BUFFERS[windows09[i].key]));
    const summaries = [
      ...pick("hour", (e) => !e.early && e.key.includes("hour_bundle=08")),
      ...pick("window", (e) => e.key.includes("/hour=09/")),
    ];
    const filters = [status("200"), status("304")];
    const source = fixtureSource([page(raw)], buffers, { json: [], files: [] }, [page(summaries)]);
    const result = await runDashboard(source, { from, to, filters });
    expect(source.log.files.filter((k) => !k.includes("summary"))).toEqual([]);
    expectMatchesRaw(result, await rawFiltered(filters));

    // One compact of two windows, one of whose summaries predates slices: the compact reads
    // raw and neither summary counts its rows.
    const pair = windows09.slice(0, 2);
    const names = pair.map((w) => /window=(.+)\.parquet$/.exec(w.key)![1]);
    const tags = names.map((n) => fnv1a32(`window=${n}.parquet`).toString(16).padStart(8, "0"));
    const compact: ManifestFile = {
      ...pair[0],
      key: pair[0].key.replace(/window=.*$/, `compact=1800003600-1800005400-c2-n${pair[0].rows! + pair[1].rows!}-${tags.join("")}.parquet`),
      end: pair[1].end,
      rows: pair[0].rows! + pair[1].rows!,
      sources: 2,
    };
    let second: Record<string, unknown>[] = [];
    await editSummaryRows(BUFFERS[pair[1].key], (rows) => (second = rows));
    const mixed = { ...BUFFERS, [compact.key]: await editSummaryRows(BUFFERS[pair[0].key], (rows) => [...rows, ...second]) };
    const [, unsliced] = summaries.filter((f) => f.key.includes("/hour=09/"));
    mixed[unsliced.key] = await editSummaryRows(BUFFERS[unsliced.key], (rows) =>
      rows.filter((row) => !SLICE_GROUPS.includes(String(row.bundle))),
    );
    const mixedSource = fixtureSource(
      [page([...RAW.filter((f) => !pair.includes(f)), compact])],
      mixed,
      { json: [], files: [] },
      [page(summaries.map((f) => (f.key === unsliced.key ? { ...f, size: mixed[f.key].byteLength } : f)))],
    );
    const fallback = await runDashboard(mixedSource, { from, to, filters });
    expect(mixedSource.log.files.filter((k) => !k.includes("summary"))).toEqual([compact.key]);
    expectMatchesRaw(fallback, await rawFiltered(filters));
  });

  it("answers an open hour's 16-hex tagged compact from exactly the window summaries it names", () => {
    const windows09 = RAW.filter((f) => f.key.includes("/hour=09/"));
    const pair = windows09.slice(0, 2);
    // A third window whose raw file is gone but whose summary is still listed: only the name
    // tags tell it apart from the compact's sources.
    const orphan = windows09[2];
    const names = pair.map((w) => /window=(.+)\.parquet$/.exec(w.key)![1]);
    const tags = names.map((n) => compactTag(`window=${n}.parquet`, true)).sort();
    const compact: ManifestFile = {
      ...pair[0],
      key: pair[0].key.replace(/window=.*$/, `compact=1800003600-1800005400-c2-n${pair[0].rows! + pair[1].rows!}-${tags.join("")}.parquet`),
      end: pair[1].end,
      rows: pair[0].rows! + pair[1].rows!,
      sources: 2,
    };
    const summaries = pick("window", (e) => e.key.includes("/hour=09/"));
    const plan = planCompactsFromWindows(
      [...RAW.filter((f) => !pair.includes(f) && f !== orphan), compact],
      summaries,
      Date.parse(from),
      Date.parse(to),
    );
    expect(plan.raw.map((f) => f.key)).not.toContain(compact.key);
    expect(plan.summaries.map((use) => use.file.key).sort()).toEqual(
      summaries.filter((f) => names.some((n) => f.key.includes(n))).map((f) => f.key).sort(),
    );
  });

  it("answers an open hour's compacts from their window summaries unfiltered", async () => {
    // The open bundle lags the compacts, so only the window summaries the compact names hold
    // their rows; a group with an unreadable summary reads its compact raw and counts nothing else.
    const pair = RAW.filter((f) => f.key.includes("/hour=09/")).slice(0, 2);
    const names = pair.map((w) => /window=(.+)\.parquet$/.exec(w.key)![1]);
    const tags = names.map((n) => fnv1a32(`window=${n}.parquet`).toString(16).padStart(8, "0"));
    const compact: ManifestFile = {
      ...pair[0],
      key: pair[0].key.replace(/window=.*$/, `compact=1800003600-1800005400-c2-n${pair[0].rows! + pair[1].rows!}-${tags.join("")}.parquet`),
      end: pair[1].end,
      rows: pair[0].rows! + pair[1].rows!,
      sources: 2,
    };
    let second: Record<string, unknown>[] = [];
    await editSummaryRows(BUFFERS[pair[1].key], (rows) => (second = rows));
    const buffers = { ...BUFFERS, [compact.key]: await editSummaryRows(BUFFERS[pair[0].key], (rows) => [...rows, ...second]) };
    const raw = [...RAW.filter((f) => !pair.includes(f)), compact];
    const summaries = [
      ...pick("hour", (e) => !e.early && e.key.includes("hour_bundle=08")),
      ...pick("window", (e) => e.key.includes("/hour=09/")),
    ];
    const exact = await runDashboard(fixtureSource([page(raw)], buffers), { from, to });
    clearDashboardMemo();

    const source = fixtureSource([page(raw)], buffers, { json: [], files: [] }, [page(summaries)]);
    const cold = await runDashboard(source, { from, to });
    expect(source.log.files.filter((k) => !k.includes("summary"))).toEqual([]);
    expectMatchesRaw(cold, exact);
    const warm = await runDashboard(source, { from, to });
    expect(source.log.files.filter((k) => !k.includes("summary"))).toEqual([]);
    expectMatchesRaw(warm, exact);
    clearDashboardMemo();

    const [unreadable] = summaries.filter((f) => f.key.includes(names[1]));
    const broken = fixtureSource([page(raw)], { ...buffers, [unreadable.key]: new ArrayBuffer(8) }, { json: [], files: [] }, [page(summaries)]);
    const fallback = await runDashboard(broken, { from, to });
    expect(broken.log.files.filter((k) => !k.includes("summary"))).toEqual([compact.key]);
    expectMatchesRaw(fallback, exact);
  });

  it("reads high-fanout compacts raw when window summaries exceed MAX_WINDOWS_PER_DASHBOARD_COMPACT", async () => {
    const windows09 = RAW.filter((f) => f.key.includes("/hour=09/"));
    const pair = windows09.slice(0, 2);
    const names = pair.map((w) => /window=(.+)\.parquet$/.exec(w.key)![1]);
    const tags = names.map((n) => fnv1a32(`window=${n}.parquet`).toString(16).padStart(8, "0"));
    const smallCompact: ManifestFile = {
      ...pair[0],
      key: pair[0].key.replace(
        /window=.*$/,
        `compact=1800003600-1800005400-c2-n${pair[0].rows! + pair[1].rows!}-${tags.join("")}.parquet`,
      ),
      end: pair[1].end,
      rows: pair[0].rows! + pair[1].rows!,
      sources: 2,
    };
    let second: Record<string, unknown>[] = [];
    await editSummaryRows(BUFFERS[pair[1].key], (rows) => (second = rows));

    const hourDir = "processed/request/year=2027/month=01/day=15/hour=09/";
    const sumDir = "processed/summary/request/year=2027/month=01/day=15/hour=09/";
    const fanoutRows = Array.from({ length: 11 }, (_, i) => ({
      timestamp: (HOUR_09 + 2800 + i) * 1000,
      status: 200,
      cache: "HIT",
      resp_bytes: 10,
      host: "fanout.example",
    }));
    const fanoutWinNames = Array.from({ length: 11 }, (_, i) =>
      `${HOUR_09 + 2700 + i * 60}-${HOUR_09 + 2760 + i * 60}-f${i}-n1`,
    );
    const fanoutTags = fanoutWinNames
      .map((n) => fnv1a32(`window=${n}.parquet`))
      .sort((a, b) => a - b)
      .map((t) => t.toString(16).padStart(8, "0"))
      .join("");
    const fanoutCompact: ManifestFile = {
      key: `${hourDir}compact=${HOUR_09 + 2700}-${HOUR_09 + 3360}-c11-n11-${fanoutTags}.parquet`,
      start: iso(HOUR_09 + 2700),
      end: iso(HOUR_09 + 3360),
      rows: 11,
      size: 1024,
      sources: 11,
    };
    const fanoutSummaries: ManifestFile[] = fanoutWinNames.map((n, i) => ({
      key: `${sumDir}summary=${n}.parquet`,
      start: iso(HOUR_09 + 2700 + i * 60),
      end: iso(HOUR_09 + 2760 + i * 60),
      rows: 1,
      size: 1024,
      kind: "window",
    }));

    const buffers: Record<string, ArrayBuffer> = {
      ...BUFFERS,
      [smallCompact.key]: await editSummaryRows(BUFFERS[pair[0].key], (rows) => [...rows, ...second]),
      [fanoutCompact.key]: await parquetFixture(fanoutRows),
    };
    for (const s of fanoutSummaries) {
      buffers[s.key] = BUFFERS[pick("window", (e) => e.start === HOUR_09 + 2700)[0].key];
    }

    const raw = [
      ...RAW.filter((f) => f.key.includes("/hour=08/")),
      smallCompact,
      ...windows09.slice(2),
      fanoutCompact,
    ];
    const summaries = [
      ...pick("hour", (e) => !e.early && e.key.includes("hour_bundle=08")),
      ...pick("window", (e) => e.key.includes("/hour=09/")),
      ...fanoutSummaries,
    ];
    const exact = await runDashboard(fixtureSource([page(raw)], buffers), { from, to });
    clearDashboardMemo();

    const source = fixtureSource([page(raw)], buffers, { json: [], files: [] }, [page(summaries)]);
    const result = await runDashboard(source, { from, to });
    expect(source.log.files).toContain(fanoutCompact.key);
    for (const s of fanoutSummaries) {
      expect(source.log.files).not.toContain(s.key);
    }
    expect(source.log.files).not.toContain(smallCompact.key);
    expectMatchesRaw(result, exact);
  });

  it("fetches the summaries of a filtered run and of an open hour's compacts in parallel", async () => {
    const overlapping = <S extends { fetchFile: (key: string, ...a: never[]) => Promise<unknown> }>(
      source: S,
      watched: (key: string) => boolean = () => true,
    ) => {
      let inFlight = 0;
      const seen = { peak: 0 };
      const fetchFile = source.fetchFile.bind(source);
      source.fetchFile = (async (key: string, ...args: never[]) => {
        if (!watched(key)) return fetchFile(key, ...args);
        seen.peak = Math.max(seen.peak, ++inFlight);
        await new Promise((resolve) => setTimeout(resolve, 5));
        try {
          return await fetchFile(key, ...args);
        } finally {
          inFlight--;
        }
      }) as S["fetchFile"];
      return seen;
    };
    const filters = [status("200"), status("503")];
    const windows = pick("window");
    const filteredSource = fixtureSource([page(RAW)], BUFFERS, { json: [], files: [] }, [page(windows)]);
    const filtered = overlapping(filteredSource);
    const fromWindows = await runDashboard(filteredSource, { from, to, filters });
    expect(filteredSource.log.files.every((k) => k.includes("/summary="))).toBe(true);
    expect(filtered.peak).toBeGreaterThan(1);
    expectMatchesRaw(fromWindows, await rawFiltered(filters));
    clearDashboardMemo();

    const pair = RAW.filter((f) => f.key.includes("/hour=09/")).slice(0, 2);
    const names = pair.map((w) => /window=(.+)\.parquet$/.exec(w.key)![1]);
    const tags = names.map((n) => fnv1a32(`window=${n}.parquet`).toString(16).padStart(8, "0"));
    const compact: ManifestFile = {
      ...pair[0],
      key: pair[0].key.replace(/window=.*$/, `compact=1800003600-1800005400-c2-n${pair[0].rows! + pair[1].rows!}-${tags.join("")}.parquet`),
      end: pair[1].end,
      rows: pair[0].rows! + pair[1].rows!,
      sources: 2,
    };
    let second: Record<string, unknown>[] = [];
    await editSummaryRows(BUFFERS[pair[1].key], (rows) => (second = rows));
    const buffers = { ...BUFFERS, [compact.key]: await editSummaryRows(BUFFERS[pair[0].key], (rows) => [...rows, ...second]) };
    const raw = [...RAW.filter((f) => !pair.includes(f)), compact];
    const summaries = pick("window", (e) => e.key.includes("/hour=09/"));
    const exact = await runDashboard(fixtureSource([page(raw)], buffers), { from, to });
    clearDashboardMemo();
    const source = fixtureSource([page(raw)], buffers, { json: [], files: [] }, [page(summaries)]);
    const unfiltered = overlapping(source, (key) => names.some((n) => key.includes(`summary=${n}`)));
    const cold = await runDashboard(source, { from, to });
    expect(source.log.files.filter((k) => !k.includes("summary"))).not.toContain(compact.key);
    expect(unfiltered.peak).toBeGreaterThan(1);
    expectMatchesRaw(cold, exact);
  });

  it("reads raw for summaries written before slices", async () => {
    const hours = pick("hour", (e) => !e.early);
    const buffers = { ...BUFFERS };
    const old = await Promise.all(
      hours.map(async (file) => {
        buffers[file.key] = await editSummaryRows(BUFFERS[file.key], (rows) =>
          rows.filter((row) => !SLICE_GROUPS.includes(String(row.bundle))),
        );
        return { ...file, size: buffers[file.key].byteLength };
      }),
    );
    const source = fixtureSource([page(RAW)], buffers, { json: [], files: [] }, [
      page(old),
    ]);
    const filters = [status("200")];
    const result = await runDashboard(source, { from, to, filters });
    expect(source.log.files.filter((k) => k.includes("/window="))).toHaveLength(8);
    expectMatchesRaw(result, await rawFiltered(filters));
  });
});

describe("custom cards", () => {
  it("drops system-managed and load-test fields", () => {
    const ids = customCards(
      [
        "tenant",
        "cmcd_br",
        "edge_x",
        "rum_lcp",
        "lt_run_id",
        "lt_request_id",
        "fastly_req_id",
      ].map((id) => ({ id, label: id, type: "string" as const })),
    ).map((card) => card.id);
    expect(ids).toEqual(["tenant"]);
  });

  it("drops underscore fields, which summaries never carry", () => {
    const ids = customCards(
      ["tenant", "_bot_name", "_ngwaf_bot_name"].map((id) => ({
        id,
        label: id,
        type: "string" as const,
      })),
    ).map((card) => card.id);
    expect(ids).toEqual(["tenant"]);
  });
});

describe("summary field value search", () => {
  it("answers untruncated searchFieldValues from summaries and hits shared rollup warm cache", async () => {
    const hours = pick("hour", (e) => !e.early);
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const source = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [page(hours)],
    );
    const exact = await searchFieldValues(fixtureSource([page(RAW)], BUFFERS), {
      from,
      to,
      column: "host",
      query: "EXAMPLE",
    });
    const cold = await searchFieldValues(source, {
      from,
      to,
      column: "host",
      query: "EXAMPLE",
    });
    expect(cold).toEqual(exact);
    expect([...source.log.files].sort()).toEqual(hours.map((f) => f.key).sort());

    const fetchCountAfterCold = source.log.files.length;
    const warm = await searchFieldValues(source, {
      from,
      to,
      column: "host",
      query: "EXAMPLE",
    });
    expect(warm).toEqual(exact);
    expect(source.log.files.length).toBe(fetchCountAfterCold);
  });

  it("uses coarse bundles on empty popup open and falls back to covered raw windows on search when truncated", async () => {
    const days = pick("day");
    const from = "2027-01-15T00:00:00Z";
    const to = "2027-01-16T00:00:00Z";
    const exactAll = await searchFieldValues(fixtureSource([page(RAW)], BUFFERS), {
      from,
      to,
      column: "url",
      query: "",
      limit: 100,
    });
    const openSource = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [page(days)],
    );
    const popupOpen = await searchFieldValues(openSource, {
      from,
      to,
      column: "url",
      query: "",
      limit: 100,
    });
    expect(popupOpen.length).toBeGreaterThan(0);
    expect(popupOpen.length).toBeLessThanOrEqual(100);
    const exactTop = new Map(exactAll.map((e) => [e.value, e.count]));
    for (const row of popupOpen) {
      expect(exactTop.get(row.value)).toBeGreaterThanOrEqual(row.count);
    }
    expect(openSource.log.files).toEqual([days[0].key]);

    const searchSource = fixtureSource(
      [page(RAW)],
      BUFFERS,
      { json: [], files: [] },
      [page(days)],
    );
    const exactFiltered = await searchFieldValues(fixtureSource([page(RAW)], BUFFERS), {
      from,
      to,
      column: "url",
      query: "/",
      limit: 100,
    });
    const searchFiltered = await searchFieldValues(searchSource, {
      from,
      to,
      column: "url",
      query: "/",
      limit: 100,
    });
    expect(searchFiltered).toEqual(exactFiltered);
    expect(searchSource.log.files).toContain(days[0].key);
    expect(searchSource.log.files.some((k) => RAW.some((f) => f.key === k))).toBe(true);
  });

  it("normalizes ttl, age, and conn_requests buckets in searchFieldValues identically to dashboard cards", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T08:05:00Z";
    const key = "norm-test.parquet";
    const bytes = parquetWriteBuffer({ columnData: [
      {
        name: "timestamp",
        type: "TIMESTAMP",
        data: [
          new Date(from),
          new Date(Date.parse(from) + 1000),
          new Date(Date.parse(from) + 2000),
        ],
      },
      { name: "ttl", type: "DOUBLE", data: [3600.027, 3600.4, 60.1] },
      { name: "age", type: "DOUBLE", data: [0.4, 0.49, 12.1] },
      { name: "conn_requests", type: "INT64", data: [BigInt(2), BigInt(4), BigInt(25)] },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(3).fill(fixtureSourceMarker(["ttl", "age", "conn_requests"])) },
    ] });
    const source = fixtureSource([{
      files: [{ key, start: from, end: to, size: bytes.byteLength, rows: 3 }],
      next_cursor: null,
      complete: true,
    }], { [key]: bytes });
    expect(await searchFieldValues(source, { from, to, column: "ttl", query: "" })).toEqual([
      { value: 3600, count: 2 },
      { value: 60, count: 1 },
    ]);
    expect(await searchFieldValues(source, { from, to, column: "age", query: "" })).toEqual([
      { value: 0, count: 2 },
      { value: 12, count: 1 },
    ]);
    expect(await searchFieldValues(source, { from, to, column: "conn_requests", query: "" })).toEqual([
      { value: "2–5", count: 2 },
      { value: "21+", count: 1 },
    ]);
    expect(await searchFieldValues(source, { from, to, column: "conn_requests", query: "21+" })).toEqual([
      { value: "21+", count: 1 },
    ]);
  });

  it("uses projected column range reads for raw searchFieldValues on HTTP openParquet sources", async () => {
    rangedReadsOnly();
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const rawSized = RAW.map((file) => ({ ...file, size: BUFFERS[file.key].byteLength }));
    const base = fixtureSource([page(rawSized)], BUFFERS, { json: [], files: [] });
    const projected = projectingSource(
      {
        ...base,
        openParquet: async (file: ManifestFile) => ({
          kind: "http" as const,
          url: `http://invalid.local/${file.key}`,
          cached: false,
        }),
      },
      BUFFERS,
    );
    const exact = await searchFieldValues(fixtureSource([page(RAW)], BUFFERS), {
      from,
      to,
      column: "host",
      query: "EXAMPLE",
    });
    const result = await searchFieldValues(projected, {
      from,
      to,
      column: "host",
      query: "EXAMPLE",
    });
    expect(result).toEqual(exact);
    expect(projected.ranges.length).toBeGreaterThan(0);
    expect(base.log.files).toEqual([]);
  });
});

describe("projected dashboard summaries", () => {
  const LIMITS = { ...summaryProjectionLimits };
  // The fixtures are a few KiB and mostly footer, which a projection would otherwise read whole.
  beforeEach(() => Object.assign(summaryProjectionLimits, { wholeBelowBytes: 0, wholeAboveShare: Infinity }));
  afterEach(() => {
    Object.assign(summaryProjectionLimits, LIMITS);
    clearDashboardMemo();
  });

  const SUMMARIES = INDEX.filter((e) => e.kind !== "raw").map(entry);
  const BASE = new Set(["bundle", "bucket", "field", "value", "truncated"]);
  const projected = async (file: ManifestFile, bytes: ArrayBuffer, spec = DASHBOARD_SUMMARY_SPEC) => {
    const buffers = { [file.key]: bytes };
    const source = projectingSource(fixtureSource([], buffers), buffers);
    const read = await readSummaryProjection(source, { ...file, size: bytes.byteLength }, spec);
    expect(read.whole).toBe(false);
    expect(source.log.files).toEqual([]);
    return read.parts;
  };

  it.each(SUMMARIES.flatMap((file) => [false, true].map((layout) => ({
    file,
    layout,
    name: `${file.key} (${layout ? "announced" : "current"} layout)`,
  }))))("decodes $name from its projection as from the whole file", async ({ file, layout }) => {
    const bytes = layout ? await withSummaryLayout(BUFFERS[file.key]) : BUFFERS[file.key];
    const whole = await decodeSummary(bytes, 0, 4e12);
    expect(whole?.ipSketch, file.key).toBeTruthy();
    expect(await decodeSummary(await projected(file, bytes), 0, 4e12), file.key).toEqual(whole);
    const sliced = await decodeSummary(bytes, 0, 4e12, [], { slices: true });
    expect(sliced?.slices?.get("status")?.values.size, file.key).toBeGreaterThan(1);
    expect(
      await decodeSummary(await projected(file, bytes, DASHBOARD_FILTERED_SUMMARY_SPEC), 0, 4e12, [], { slices: true }),
      file.key,
    ).toEqual(sliced);
  });

  it("needs every group and column of its spec", async () => {
    const spec = DASHBOARD_SUMMARY_SPEC;
    // One row group per group, so a spec without a group skips its rows.
    const split = Object.fromEntries(await Promise.all(SUMMARIES.map(async (file) =>
      [file.key, await withSummaryLayout(BUFFERS[file.key], LAYOUT_B.flat().map((group) => [group]))] as const)));
    const only = Object.fromEntries([...spec.only].map(([column, of]) => [column, [...of]]));
    const reduced = [
      ...[...spec.groups].map((group) => [`group ${group}`, defineSummarySpec({
        groups: [...spec.groups].filter((g) => g !== group), columns: [...spec.columns], only,
      })] as const),
      ...[...spec.columns].filter((column) => !BASE.has(column)).map((column) => [`column ${column}`, defineSummarySpec({
        groups: [...spec.groups],
        columns: [...spec.columns].filter((c) => c !== column),
        only: Object.fromEntries(Object.entries(only).filter(([c]) => c !== column)),
      })] as const),
    ];
    const unchanged: string[] = [];
    for (const [name, without] of reduced) {
      let changed = false;
      for (const file of SUMMARIES) {
        const bytes = split[file.key];
        const got = await decodeRollup(await projected(file, bytes, without), 300_000, without)
          .then((rollup) => rollup && rollupToDecodedSummary(rollup, 0, 4e12))
          .catch(() => "threw");
        const normalize = (_: string, value: unknown) =>
          value instanceof Hll ? [...value.toBytes()] : value instanceof Set ? [...value].sort() : value;
        if (JSON.stringify(got, normalize)
          !== JSON.stringify(await decodeSummary(bytes, 0, 4e12), normalize)) {
          changed = true;
          break;
        }
      }
      if (!changed) unchanged.push(name);
    }
    expect(unchanged).toEqual([]);
  }, 45_000);

  it("reads under half the data bytes from a file announcing its layout as from today's", async () => {
    const [file] = pick("hour");
    const bytes = await withSummaryLayout([...pick("hour"), ...pick("day")].map((f) => LEGACY_BUFFERS[f.key]));
    const buffers = { [file.key]: bytes };
    const source = projectingSource(fixtureSource([], buffers), buffers);
    const legacy = await withSummaryLayout([...pick("hour"), ...pick("day")].map((f) => LEGACY_BUFFERS[f.key]), null);
    const legacyBuffers = { [file.key]: legacy };
    const legacySource = projectingSource(fixtureSource([], legacyBuffers), legacyBuffers);
    const sized = (data: ArrayBuffer) => ({ ...file, size: data.byteLength });
    const read = await readSummaryProjection(source, sized(bytes), DASHBOARD_SUMMARY_SPEC);
    const readLegacy = await readSummaryProjection(legacySource, sized(legacy), DASHBOARD_SUMMARY_SPEC);
    expect(await decodeSummary(read.parts, 0, 4e12)).toEqual(await decodeSummary(bytes, 0, 4e12));
    // A footer is read once and cached; one row group per layout entry makes it larger, which
    // can move the file into a bigger footer-probe tier, so compare the column data each read keeps.
    const dataBytes = (parts: readonly ArrayBuffer[]) =>
      parts.reduce((sum, part) => sum + part.byteLength - parquetMetadata(part).metadata_length - 12, 0);
    expect([read.whole, readLegacy.whole]).toEqual([false, false]);
    expect(dataBytes(read.parts)).toBeLessThan(dataBytes(readLegacy.parts) / 2);
  });

  it("answers the dashboard from projections, from their cache once the memo is gone, and filtered runs from them", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const buffers = { ...BUFFERS };
    const hours = await Promise.all(pick("hour", (e) => !e.early).map(async (file) => {
      buffers[file.key] = await withSummaryLayout(BUFFERS[file.key]);
      return { ...file, size: buffers[file.key].byteLength };
    }));
    const whole = await runDashboard(fixtureSource([page(RAW)], buffers, { json: [], files: [] }, [page(hours)]), { from, to });
    clearDashboardMemo();
    const source = projectingSource(fixtureSource([page(RAW)], buffers, { json: [], files: [] }, [page(hours)]), buffers);
    const result = await runDashboard(source, { from, to });
    expect({ ...result, stats: undefined }).toEqual({ ...whole, stats: undefined });
    expect(result.stats).toMatchObject({ listed: 2, fetched: 2, cached: 0 });
    expect(source.log.files).toEqual([]);
    expect(new Set(source.ranges)).toEqual(new Set(hours.map((file) => file.key)));

    clearDashboardMemo();
    const ranges = source.ranges.length;
    const warm = await runDashboard(source, { from, to });
    expect({ ...warm, stats: undefined }).toEqual({ ...whole, stats: undefined });
    expect(warm.stats).toMatchObject({ listed: 2, fetched: 0, cached: 2 });
    expect(source.ranges).toHaveLength(ranges);

    const filters: DashboardFilter[] = [{ mode: "include", field: "country", value: "FR" }];
    const filtered = await runDashboard(source, { from, to, filters });
    expect(filtered.stats).toMatchObject({ listed: 2, fetched: 0, cached: 2 });
    expect(source.log.files).toEqual([]);
    expectMatchesRaw(filtered, await runDashboard(fixtureSource([page(RAW)], BUFFERS), { from, to, filters }));
  });

  it("reports no cached bytes for a cold filtered run that downloads projected summaries", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const windows = pick("window", (e) => e.key.includes("/hour=09/"));
    const source = projectingSource(fixtureSource([page(RAW)], BUFFERS, { json: [], files: [] }, [page(windows)]), BUFFERS);
    const reports: { cachedBytes: number; downloadedBytes: number }[] = [];
    const filters: DashboardFilter[] = [{ mode: "include", field: "status", value: "200" }];
    const result = await runDashboard(source, { from, to, filters, onProgress: (p) => reports.push({ ...p }) });
    expect(result.stats).toMatchObject({ cached: 0 });
    expect(reports.length).toBeGreaterThan(0);
    for (const report of reports) {
      expect(report.cachedBytes).toBe(0);
      expect(report.downloadedBytes).toBeGreaterThan(0);
    }
  });

  it("bounds filtered summary counts before the selective budget check on openParquet", async () => {
    const from = "2027-01-15T08:00:00Z";
    const to = "2027-01-15T10:00:00Z";
    const stringFields = [
      "ip", "host", "url", "ua", "referer", "digest", "city", "region", "country",
      "pop", "backend", "server_region", "tls", "waf_resp", "p_type", "p_desc",
      "ja3", "ja4", "tls_ciphers_sha", "io_input_format", "io_output_format",
      "method", "cache", "proto", "transport", "c_speed",
    ];
    const templateRow = {
      bundle: "slice_fields",
      bucket: null,
      field: "url",
      value: "/seeded",
      count: BigInt(1),
      requests: null,
      status_4xx: null,
      status_5xx: null,
      hits: null,
      cache_total: null,
      resp_bytes_sum: null,
      truncated: false,
      pivot: "status",
      pivot_value: "200",
      ip_sketch: null,
    };
    const crowdedBytes = await Promise.all(
      pick("hour", (e) => !e.early).map((file, fileIdx) =>
        editSummaryRows(BUFFERS[file.key], (existing) => {
          const sample = existing.find((r) => r.bundle === "slice_fields") ?? templateRow;
          const extra: Record<string, unknown>[] = [];
          for (const field of stringFields) {
            for (let i = 0; i < 4100; i++) {
              extra.push({
                ...sample,
                bundle: "slice_fields",
                pivot: "status",
                pivot_value: "200",
                field,
                value: `${field}-${fileIdx}-${i}`,
                count: BigInt(1),
              });
            }
          }
          return [...existing, ...extra];
        }),
      ),
    );
    const hours = pick("hour", (e) => !e.early).map((file, i) => ({
      ...file,
      size: crowdedBytes[i].byteLength,
    }));
    const rawTailKey = "processed/request/year=2027/month=01/day=15/hour=09/window=1800007080-1800007200-tail-n1.parquet";
    const rawTailBytes = await parquetFixture([
      {
        timestamp: (HOUR_09 + 3500) * 1000,
        status: 404,
        cache: "MISS",
        resp_bytes: 10,
        host: "tail.example",
      },
    ]);
    const rawTail: ManifestFile = {
      key: rawTailKey,
      start: iso(HOUR_09 + 3480),
      end: iso(HOUR_09 + 3600),
      size: rawTailBytes.byteLength,
      rows: 1,
    };
    const buffers = {
      ...BUFFERS,
      [hours[0].key]: crowdedBytes[0],
      [hours[1].key]: crowdedBytes[1],
      [rawTailKey]: rawTailBytes,
    };
    const baseSource = fixtureSource([page([...RAW, rawTail])], buffers, { json: [], files: [] }, [page(hours)]);
    const source: FileSource = {
      ...baseSource,
      openParquet: async (file) => ({
        kind: "buffer",
        bytes: buffers[file.key],
        cached: false,
      }),
    };
    const result = await runDashboard(source, {
      from,
      to,
      filters: [{ mode: "include", field: "status", value: "200" }],
    });
    expect(result.totalRequests).toBeGreaterThan(0);
    expect(result.cards.url.top.length).toBeGreaterThan(0);
  }, 45_000);

  it("covers open-hour compacts via open_bundle + window summaries even when an in-progress tail RAW_WINDOW crosses toMs", () => {
    const fromMs = Date.parse("2026-11-21T00:00:00Z");
    const toMs = Date.parse("2026-11-21T01:21:00Z");
    const dayDir = "year=2026/month=11/day=21/";
    const hourDir = `processed/request/${dayDir}hour=01/`;
    const sumDir = `processed/summary/request/${dayDir}hour=01/`;
    const bundleDir = `processed/summary_bundle/request/${dayDir}`;

    const compactA: ManifestFile = {
      key: `${hourDir}compact=1795222800-1795223880-c10-n1000-deadbeef.parquet`,
      start: "2026-11-21T01:00:00Z",
      end: "2026-11-21T01:18:00Z",
      size: 50_000,
      rows: 1000,
      sources: 10,
    };
    const tailLiveWindow: ManifestFile = {
      key: `${hourDir}window=1795224000-1795224120-aaa-n50.parquet`,
      start: "2026-11-21T01:20:00Z",
      end: "2026-11-21T01:22:00Z",
      size: 4_000,
      rows: 50,
    };
    const openBundle: ManifestFile = {
      key: `${bundleDir}open_bundle=01-1795223640-c8-n800-h0123456789abcdef.parquet`,
      start: "2026-11-21T01:00:00Z",
      end: "2026-11-21T01:14:00Z",
      size: 20_000,
      rows: 800,
      kind: "hour",
    };
    const compactedWin1: ManifestFile = {
      key: `${sumDir}summary=1795223640-1795223760-w1-n100.parquet`,
      start: "2026-11-21T01:14:00Z",
      end: "2026-11-21T01:16:00Z",
      size: 4_000,
      rows: 100,
      kind: "window",
    };
    const compactedWin2: ManifestFile = {
      key: `${sumDir}summary=1795223760-1795223880-w2-n100.parquet`,
      start: "2026-11-21T01:16:00Z",
      end: "2026-11-21T01:18:00Z",
      size: 4_000,
      rows: 100,
      kind: "window",
    };
    const tailLiveWinSummary: ManifestFile = {
      key: `${sumDir}summary=1795224000-1795224120-aaa-n50.parquet`,
      start: "2026-11-21T01:20:00Z",
      end: "2026-11-21T01:22:00Z",
      size: 3_000,
      rows: 50,
      kind: "window",
    };

    const plan = planCompactsFromWindows(
      [compactA, tailLiveWindow],
      [openBundle, compactedWin1, compactedWin2, tailLiveWinSummary],
      fromMs,
      toMs,
    );
    expect(plan.raw.map((f) => f.key)).toEqual([tailLiveWindow.key]);
    expect(plan.summaries.map((s) => s.file.key).sort()).toEqual(
      [openBundle.key, compactedWin1.key, compactedWin2.key].sort(),
    );
  });

  it("answers an open hour's compacts and bundled windows from its open_bundle while late windows keep their own summaries", () => {
    const fromMs = Date.parse("2026-11-22T18:00:00Z");
    const toMs = Date.parse("2026-11-22T18:57:00Z");
    const hourDir = "processed/request/year=2026/month=11/day=22/hour=18/";
    const sumDir = "processed/summary/request/year=2026/month=11/day=22/hour=18/";
    const raw = (name: string, start: string, end: string, rows: number, sources?: number): ManifestFile => ({
      key: `${hourDir}${name}`, start: `2026-11-22T${start}:00Z`, end: `2026-11-22T${end}:00Z`, size: 10_000, rows,
      ...sources ? { sources } : {},
    });
    const compacts = [
      raw("compact=1795370400-1795371600-c32-n300-aa.parquet", "18:00", "18:20", 300, 32),
      raw("compact=1795371600-1795373040-c13-n200-bb.parquet", "18:20", "18:44", 200, 13),
    ];
    const bundled = [
      raw("window=1795373280-1795373400-a6s1-n30.parquet", "18:48", "18:50", 30),
      raw("window=1795373280-1795373400-a6s2-n20.parquet", "18:48", "18:50", 20),
    ];
    const late = [
      raw("window=1795373280-1795373400-b1s0-n1.parquet", "18:48", "18:50", 1),
      raw("window=1795373280-1795373400-c1s0-n41.parquet", "18:48", "18:50", 41),
    ];
    const openBundle: ManifestFile = {
      key: "processed/summary_bundle/request/year=2026/month=11/day=22/open_bundle=18-1795373400000-c47-n550-h0123456789abcdef.parquet",
      start: "2026-11-22T18:00:00Z", end: "2026-11-22T18:50:00Z", size: 20_000, rows: 550, kind: "hour",
    };
    const lateSummaries = late.map((file): ManifestFile => ({
      ...file, key: file.key.replace(hourDir, sumDir).replace("/window=", "/summary="), kind: "window",
    }));

    const plan = planSummaries([...compacts, ...bundled, ...late], [openBundle, ...lateSummaries], fromMs, toMs);

    expect(plan.raw).toEqual([]);
    expect(plan.summaries.map((use) => use.file.key).sort()).toEqual(
      [openBundle.key, ...lateSummaries.map((file) => file.key)].sort());
    expect(plan.summaries.find((use) => use.file === openBundle)?.covers.map((file) => file.key).sort())
      .toEqual([...compacts, ...bundled].map((file) => file.key).sort());

    const short = planSummaries([...compacts, ...bundled, ...late], [
      { ...openBundle, key: openBundle.key.replace("-n550-", "-n549-") }, ...lateSummaries,
    ], fromMs, toMs);
    expect(short.raw.map((file) => file.key).sort()).toEqual([...compacts, ...bundled].map((file) => file.key).sort());
  });

  it("claims interior tier-1 and tier-2 compacts in a mid-hour boundary hour while leaving straddling compacts raw", () => {
    const fromMs = Date.parse("2026-11-25T17:12:26Z");
    const toMs = Date.parse("2026-11-25T18:00:00Z");
    const hourDir = "processed/request/year=2026/month=11/day=25/hour=17/";
    const sumDir = "processed/summary/request/year=2026/month=11/day=25/hour=17/";
    const mkTime = (mm: number) => `2026-11-25T17:${String(mm).padStart(2, "0")}:00Z`;
    const mkEpoch = (mm: number) => Date.parse(mkTime(mm)) / 1000;

    const straddling: ManifestFile = {
      key: `${hourDir}compact=${mkEpoch(8)}-${mkEpoch(14)}-c21-n1000-deadbeef.parquet`,
      start: mkTime(8),
      end: mkTime(14),
      rows: 1000,
      size: 10_000,
      sources: 21,
    };
    const tier1WinNames = [
      `${mkEpoch(14)}-${mkEpoch(16)}-w1-n100`,
      `${mkEpoch(16)}-${mkEpoch(18)}-w2-n150`,
    ];
    const tier1Tags = tier1WinNames
      .map((n) => fnv1a32(`window=${n}.parquet`).toString(16).padStart(8, "0"))
      .join("");
    const tier1: ManifestFile = {
      key: `${hourDir}compact=${mkEpoch(14)}-${mkEpoch(18)}-c2-n250-${tier1Tags}.parquet`,
      start: mkTime(14),
      end: mkTime(18),
      rows: 250,
      size: 4_000,
      sources: 2,
    };
    const tier2: ManifestFile = {
      key: `${hourDir}compact=${mkEpoch(18)}-${mkEpoch(42)}-c2-n30244-1c067e82b4005d63.parquet`,
      start: mkTime(18),
      end: mkTime(42),
      rows: 30244,
      size: 50_000,
      sources: 2,
    };

    const straddlingSummaries: ManifestFile[] = Array.from({ length: 21 }, (_, i) => ({
      key: `${sumDir}summary=${mkEpoch(8) + i * 17}-${mkEpoch(8) + (i + 1) * 17}-s${i}-n40.parquet`,
      start: mkTime(8),
      end: mkTime(14),
      rows: 40,
      size: 1_000,
      kind: "window",
    }));
    const tier1Summaries: ManifestFile[] = [
      {
        key: `${sumDir}summary=${tier1WinNames[0]}.parquet`,
        start: mkTime(14),
        end: mkTime(16),
        rows: 100,
        size: 1_000,
        kind: "window",
      },
      {
        key: `${sumDir}summary=${tier1WinNames[1]}.parquet`,
        start: mkTime(16),
        end: mkTime(18),
        rows: 150,
        size: 1_000,
        kind: "window",
      },
    ];
    const tier2Summaries: ManifestFile[] = Array.from({ length: 12 }, (_, i) => {
      const startMin = 18 + i * 2;
      const endMin = startMin + 2;
      const rows = i === 11 ? 30244 - 11 * 2500 : 2500;
      return {
        key: `${sumDir}summary=${mkEpoch(startMin)}-${mkEpoch(endMin)}-t${i}-n${rows}.parquet`,
        start: mkTime(startMin),
        end: mkTime(endMin),
        rows,
        size: 1_000,
        kind: "window",
      };
    });

    const summaries = [...straddlingSummaries, ...tier1Summaries, ...tier2Summaries];
    const plan = planCompactsFromWindows(
      [straddling, tier1, tier2],
      summaries,
      fromMs,
      toMs,
    );
    expect(plan.raw.map((f) => f.key)).toEqual([straddling.key]);
    expect(plan.summaries.map((s) => s.file.key).sort()).toEqual(
      [...tier1Summaries, ...tier2Summaries].map((s) => s.key).sort(),
    );

    const mismatch = planCompactsFromWindows(
      [straddling, tier1, tier2],
      summaries.slice(0, -1),
      fromMs,
      toMs,
    );
    expect(mismatch.raw.map((f) => f.key).sort()).toEqual(
      [straddling.key, tier2.key].sort(),
    );
    expect(mismatch.summaries.map((s) => s.file.key).sort()).toEqual(
      tier1Summaries.map((s) => s.key).sort(),
    );

    const overlappingWin: ManifestFile = {
      key: `${hourDir}window=${mkEpoch(20)}-${mkEpoch(22)}-live-n5.parquet`,
      start: mkTime(20),
      end: mkTime(22),
      rows: 5,
      size: 500,
    };
    const overlapped = planCompactsFromWindows(
      [straddling, tier1, tier2, overlappingWin],
      summaries,
      fromMs,
      toMs,
    );
    expect(overlapped.raw.map((f) => f.key).sort()).toEqual(
      [straddling.key, tier2.key, overlappingWin.key].sort(),
    );

    const straddlingWinSummary: ManifestFile = {
      key: `${sumDir}summary=${mkEpoch(17)}-${mkEpoch(20)}-straddle-n1.parquet`,
      start: mkTime(17),
      end: mkTime(20),
      rows: 1,
      size: 500,
      kind: "window",
    };
    const straddled = planCompactsFromWindows(
      [straddling, tier1, tier2],
      [...summaries, straddlingWinSummary],
      fromMs,
      toMs,
    );
    expect(straddled.raw.map((f) => f.key).sort()).toEqual(
      [straddling.key, tier2.key].sort(),
    );
  });

  it("covers a compact merging open_bundle and newer window summaries in a partial hour alongside a tail window crossing toMs", () => {
    const fromMs = Date.parse("2026-11-21T01:05:00Z");
    const toMs = Date.parse("2026-11-21T01:21:00Z");
    const dayDir = "year=2026/month=11/day=21/";
    const hourDir = `processed/request/${dayDir}hour=01/`;
    const sumDir = `processed/summary/request/${dayDir}hour=01/`;
    const bundleDir = `processed/summary_bundle/request/${dayDir}`;

    const earlyCompact: ManifestFile = {
      key: `${hourDir}compact=1795222800-1795223160-c3-n300-11223344.parquet`,
      start: "2026-11-21T01:00:00Z",
      end: "2026-11-21T01:06:00Z",
      size: 10_000,
      rows: 300,
      sources: 3,
    };
    const mergedCompact: ManifestFile = {
      key: `${hourDir}compact=1795223160-1795223880-c6-n600-deadbeef.parquet`,
      start: "2026-11-21T01:06:00Z",
      end: "2026-11-21T01:18:00Z",
      size: 30_000,
      rows: 600,
      sources: 6,
    };
    const tailLiveWindow: ManifestFile = {
      key: `${hourDir}window=1795224000-1795224120-aaa-n50.parquet`,
      start: "2026-11-21T01:20:00Z",
      end: "2026-11-21T01:22:00Z",
      size: 4_000,
      rows: 50,
    };
    const openBundle: ManifestFile = {
      key: `${bundleDir}open_bundle=01-1795223640-c4-n400-h0123456789abcdef.parquet`,
      start: "2026-11-21T01:06:00Z",
      end: "2026-11-21T01:14:00Z",
      size: 16_000,
      rows: 400,
      kind: "hour",
    };
    const newerWin1: ManifestFile = {
      key: `${sumDir}summary=1795223640-1795223760-w1-n100.parquet`,
      start: "2026-11-21T01:14:00Z",
      end: "2026-11-21T01:16:00Z",
      size: 4_000,
      rows: 100,
      kind: "window",
    };
    const newerWin2: ManifestFile = {
      key: `${sumDir}summary=1795223760-1795223880-w2-n100.parquet`,
      start: "2026-11-21T01:16:00Z",
      end: "2026-11-21T01:18:00Z",
      size: 4_000,
      rows: 100,
      kind: "window",
    };
    const tailLiveWinSummary: ManifestFile = {
      key: `${sumDir}summary=1795224000-1795224120-aaa-n50.parquet`,
      start: "2026-11-21T01:20:00Z",
      end: "2026-11-21T01:22:00Z",
      size: 3_000,
      rows: 50,
      kind: "window",
    };

    const plan = planCompactsFromWindows(
      [earlyCompact, mergedCompact, tailLiveWindow],
      [openBundle, newerWin1, newerWin2, tailLiveWinSummary],
      fromMs,
      toMs,
    );
    expect(plan.raw.map((f) => f.key).sort()).toEqual(
      [earlyCompact.key, tailLiveWindow.key].sort(),
    );
    expect(plan.summaries.map((s) => s.file.key).sort()).toEqual(
      [openBundle.key, newerWin1.key, newerWin2.key].sort(),
    );

    const partialOverlapWin: ManifestFile = {
      key: `${sumDir}summary=1795223580-1795223700-ov-n100.parquet`,
      start: "2026-11-21T01:13:00Z",
      end: "2026-11-21T01:15:00Z",
      size: 4_000,
      rows: 100,
      kind: "window",
    };
    const overlapped = planCompactsFromWindows(
      [earlyCompact, mergedCompact, tailLiveWindow],
      [openBundle, partialOverlapWin, newerWin2, tailLiveWinSummary],
      fromMs,
      toMs,
    );
    expect(overlapped.raw.map((f) => f.key).sort()).toEqual(
      [earlyCompact.key, mergedCompact.key, tailLiveWindow.key].sort(),
    );
  });

  it("reverts filtered window-summary groups exceeding 10x raw compacts back to raw", () => {
    const reqDir = "processed/request/year=2026/month=11/day=21/hour=01/";
    const sumDir = "processed/summary/request/year=2026/month=11/day=21/hour=01/";
    const baseSec = 1795222800;
    const fromMs = baseSec * 1000;
    const toMs = (baseSec + 3600) * 1000;

    const makeTaggedCompact = (count: number, offsetMin: number) => {
      const wins: ManifestFile[] = [];
      const tags: string[] = [];
      for (let i = 0; i < count; i++) {
        const s = baseSec + (offsetMin + i) * 60;
        const winName = `${s}-${s + 60}-w${offsetMin}-${i}-n10.parquet`;
        wins.push({
          key: `${sumDir}summary=${winName}`,
          start: new Date(s * 1000).toISOString(),
          end: new Date((s + 60) * 1000).toISOString(),
          size: 1_000,
          rows: 10,
          kind: "window",
        });
        tags.push(fnv1a32(`window=${winName}`).toString(16).padStart(8, "0"));
      }
      tags.sort();
      const compactFile: ManifestFile = {
        key: `${reqDir}compact=${baseSec + offsetMin * 60}-${baseSec + (offsetMin + count) * 60}-c${count}-n${count * 10}-${tags.join("")}.parquet`,
        start: new Date((baseSec + offsetMin * 60) * 1000).toISOString(),
        end: new Date((baseSec + (offsetMin + count) * 60) * 1000).toISOString(),
        size: 10_000,
        rows: count * 10,
      };
      return { compactFile, wins };
    };

    const smallGroup = makeTaggedCompact(10, 0);
    const smallPlan = planFilteredSummaries([smallGroup.compactFile], smallGroup.wins, fromMs, toMs);
    expect(smallPlan.raw).toEqual([]);
    expect(smallPlan.groups).toHaveLength(1);
    expect(smallPlan.groups[0]).toHaveLength(10);

    const largeGroup = makeTaggedCompact(12, 20);
    const largePlan = planFilteredSummaries([largeGroup.compactFile], largeGroup.wins, fromMs, toMs);
    expect(largePlan.groups).toEqual([]);
    expect(largePlan.raw.map((f) => f.key)).toEqual([largeGroup.compactFile.key]);

    // When >10 loose summaries are smaller on the wire than the compact, keep the summaries.
    const bigCompact = { ...largeGroup.compactFile, size: 500_000 };
    const keptPlan = planFilteredSummaries([bigCompact], largeGroup.wins, fromMs, toMs);
    expect(keptPlan.raw).toEqual([]);
    expect(keptPlan.groups).toHaveLength(1);
    expect(keptPlan.groups[0]).toHaveLength(12);

    // Unknown/zero compact size still falls back to the 10x count cap.
    const unknownSizeCompact = { ...largeGroup.compactFile, size: 0 };
    const fallbackPlan = planFilteredSummaries([unknownSizeCompact], largeGroup.wins, fromMs, toMs);
    expect(fallbackPlan.groups).toEqual([]);
    expect(fallbackPlan.raw.map((f) => f.key)).toEqual([unknownSizeCompact.key]);
  });

  it("plans aligned 15-minute sub_bundle files in planCoarsestFirst before loose window summaries with zero double-count", () => {
    const dayPrefix = "year=2027/month=01/day=15/";
    const sha = "a".repeat(64);
    const h0 = Date.UTC(2027, 0, 15, 9, 0, 0) / 1000;
    const makeWindow = (startOff: number, endOff: number, rows: number, tag: string): { raw: ManifestFile; sum: ManifestFile; sumName: string } => {
      const startSec = h0 + startOff;
      const endSec = h0 + endOff;
      const suffix = `${startSec}-${endSec}-${tag}-n${rows}`;
      const raw: ManifestFile = {
        key: `processed/request/${dayPrefix}hour=09/window=${suffix}.parquet`,
        start: iso(startSec),
        end: iso(endSec),
        size: 1000,
        rows,
      };
      const sumName = `summary=${suffix}.parquet`;
      const sum: ManifestFile = {
        key: `processed/summary/request/${dayPrefix}hour=09/${sumName}`,
        start: iso(startSec),
        end: iso(endSec),
        size: 200,
        rows,
        kind: "window",
      };
      return { raw, sum, sumName };
    };
    const makeSub = (
      minute: number,
      wins: readonly { raw: ManifestFile; sumName: string }[],
      opts?: { keyMinute?: number; startOffset?: number; endOffset?: number; shaPrefix?: boolean; rowsOverride?: number; sourcesOverride?: number; fpOverride?: string; keySuffix?: string },
    ): ManifestFile => {
      const rows = opts?.rowsOverride ?? wins.reduce((s, w) => s + w.raw.rows, 0);
      const sources = opts?.sourcesOverride ?? wins.length;
      const fp = opts?.fpOverride ?? fingerprint(wins.map((w) => w.sumName).sort()).toString(16).padStart(16, "0");
      const mm = String(opts?.keyMinute ?? minute).padStart(2, "0");
      const prefix = opts?.shaPrefix === false ? "" : `sha256=${sha}/`;
      const startSec = h0 + (opts?.startOffset ?? minute * 60);
      const endSec = h0 + (opts?.endOffset ?? (minute + 15) * 60);
      return {
        key: `processed/summary_bundle/request/${prefix}${dayPrefix}sub_bundle=09-${mm}-c${sources}-n${rows}-h${fp}${opts?.keySuffix ?? ""}.parquet`,
        start: iso(startSec),
        end: iso(endSec),
        size: 400,
        rows,
        kind: "hour",
        sources,
      };
    };

    const q0 = [makeWindow(0, 360, 10, "a"), makeWindow(360, 720, 12, "b"), makeWindow(720, 900, 8, "c")];
    const q1 = [makeWindow(900, 1200, 15, "d"), makeWindow(1200, 1500, 15, "e")];
    const q1Late = makeWindow(1500, 1800, 5, "f");
    const q2 = [makeWindow(1800, 2100, 20, "g"), makeWindow(2100, 2700, 25, "h")];
    const q3 = [makeWindow(2700, 3150, 11, "i"), makeWindow(3150, 3600, 9, "j")];
    const allWins = [...q0, ...q1, ...q2, ...q3];

    const sub0 = makeSub(0, q0);
    const sub1 = makeSub(15, q1);
    const sub2 = makeSub(30, q2);
    const sub3 = makeSub(45, q3);
    const hourFp = fingerprint(allWins.map((w) => w.sumName).sort()).toString(16).padStart(16, "0");
    const hourRows = allWins.reduce((s, w) => s + w.raw.rows, 0);
    const hourBundle: ManifestFile = {
      key: `processed/summary_bundle/request/sha256=${sha}/${dayPrefix}hour_bundle=09-c${allWins.length}-n${hourRows}-h${hourFp}.parquet`,
      start: iso(h0),
      end: iso(h0 + 3600),
      size: 600,
      rows: hourRows,
      kind: "hour",
      sources: allWins.length,
    };

    // Partial hour [09:05, 10:00): Q0 falls back to loose summaries (+ raw straddling 09:05); Q1..Q3 use sub_bundle=.
    const partial = planCoarsestFirst(
      allWins.map((w) => w.raw),
      [sub0, sub1, sub2, sub3, ...allWins.map((w) => w.sum)],
      (h0 + 300) * 1000,
      (h0 + 3600) * 1000,
    );
    expect(partial.summaries.map((s) => s.file.key).sort()).toEqual(
      [sub1.key, sub2.key, sub3.key, q0[1].sum.key, q0[2].sum.key].sort(),
    );
    expect(partial.raw.map((f) => f.key)).toEqual([q0[0].raw.key]);
    const covered = partial.summaries.flatMap((s) => s.covers.map((f) => f.key));
    expect(new Set(covered).size).toBe(covered.length);
    expect(new Set([...covered, ...partial.raw.map((f) => f.key)])).toEqual(
      new Set(allWins.map((w) => w.raw.key)),
    );

    // Full hour with hour_bundle: hour_bundle wins over sub_bundle= and loose summaries.
    const full = planCoarsestFirst(
      allWins.map((w) => w.raw),
      [hourBundle, sub0, sub1, sub2, sub3, ...allWins.map((w) => w.sum)],
      h0 * 1000,
      (h0 + 3600) * 1000,
    );
    expect(full.summaries.map((s) => s.file.key)).toEqual([hourBundle.key]);
    expect(full.raw).toEqual([]);

    // Late window in Q1 when discovery omits covered loose summaries: sub1 covers q1, summary= covers q1Late.
    const withUnlisted = planCoarsestFirst(
      [...q1, q1Late].map((w) => w.raw),
      [sub1, q1Late.sum],
      (h0 + 900) * 1000,
      (h0 + 1800) * 1000,
    );
    expect(withUnlisted.summaries.map((s) => [s.file.key, s.covers.length]).sort()).toEqual(
      [[q1Late.sum.key, 1], [sub1.key, 2]].sort(),
    );
    expect(withUnlisted.raw).toEqual([]);

    // Stale sub_bundle alongside all listed loose summaries (including late window): falls back to loose summaries.
    const staleFallback = planCoarsestFirst(
      [...q1, q1Late].map((w) => w.raw),
      [sub1, ...q1.map((w) => w.sum), q1Late.sum],
      (h0 + 900) * 1000,
      (h0 + 1800) * 1000,
    );
    expect(staleFallback.summaries.map((s) => s.file.key).sort()).toEqual(
      [...q1.map((w) => w.sum.key), q1Late.sum.key].sort(),
    );
    expect(staleFallback.raw).toEqual([]);

    // Mismatched fingerprint or unaligned bounds fall back to loose summaries.
    const badFp = makeSub(15, q1, { fpOverride: "deadbeefdeadbeef" });
    const unaligned = makeSub(15, q1, { startOffset: 600, endOffset: 1500 });
    const rejected = planCoarsestFirst(
      q1.map((w) => w.raw),
      [badFp, unaligned, ...q1.map((w) => w.sum)],
      h0 * 1000,
      (h0 + 3600) * 1000,
    );
    expect(rejected.summaries.map((s) => s.file.key).sort()).toEqual(q1.map((w) => w.sum.key).sort());

    // Duplicate valid sub_bundle for the same quarter prefers higher sources, then rows, then lexical key.
    const sub2LexHigh = makeSub(30, q2, { shaPrefix: false });
    const sub2LexLow = makeSub(30, q2, { shaPrefix: true });
    const deduped = planCoarsestFirst(
      q2.map((w) => w.raw),
      [sub2LexLow, sub2LexHigh, ...q2.map((w) => w.sum)],
      (h0 + 1800) * 1000,
      (h0 + 2700) * 1000,
    );
    expect(deduped.summaries.map((s) => s.file.key)).toEqual([sub2LexHigh.key]);
    expect(deduped.raw).toEqual([]);

    // Compact wholly inside a quarter matches sub_bundle=; compact straddling the boundary blocks claiming sub_bundle=.
    const insideCompact: ManifestFile = {
      key: `processed/request/${dayPrefix}hour=09/compact=${h0 + 900}-${h0 + 1800}-c2-n30-0123456789abcdef.parquet`,
      start: iso(h0 + 900),
      end: iso(h0 + 1800),
      size: 2000,
      rows: 30,
    };
    const compactHit = planCoarsestFirst([insideCompact], [sub1], (h0 + 900) * 1000, (h0 + 1800) * 1000);
    expect(compactHit.raw).toEqual([]);
    expect(compactHit.summaries.map((s) => s.file.key)).toEqual([sub1.key]);

    const straddlingCompact: ManifestFile = {
      key: `processed/request/${dayPrefix}hour=09/compact=${h0 + 600}-${h0 + 1200}-c2-n30-fedcba9876543210.parquet`,
      start: iso(h0 + 600),
      end: iso(h0 + 1200),
      size: 2000,
      rows: 30,
    };
    const innerCompact: ManifestFile = {
      key: `processed/request/${dayPrefix}hour=09/compact=${h0 + 1200}-${h0 + 1800}-c2-n30-1122334455667788.parquet`,
      start: iso(h0 + 1200),
      end: iso(h0 + 1800),
      size: 2000,
      rows: 30,
    };
    const compactStraddle = planCoarsestFirst(
      [straddlingCompact, innerCompact],
      [sub1],
      h0 * 1000,
      (h0 + 3600) * 1000,
    );
    expect(compactStraddle.summaries).toEqual([]);
    expect(compactStraddle.raw.map((f) => f.key).sort()).toEqual(
      [innerCompact.key, straddlingCompact.key].sort(),
    );
  });

  it("plans whole-day day_compacts with a matching day_bundle in planCoarsestFirst", () => {
    const dayPrefix = "year=2026/month=12/day=03/";
    const d0 = Date.UTC(2026, 11, 3, 0, 0, 0) / 1000;
    const makeDayCompact = (startSec: number, endSec: number, sources: number, rows: number, id: number): ManifestFile => ({
      key: `processed/request/${dayPrefix}compact=${startSec}-${endSec}-c${sources}-n${rows}-${id.toString(16).padStart(16, "0")}.parquet`,
      start: iso(startSec),
      end: iso(endSec),
      size: 2_000_000,
      rows,
    });
    const dc0 = makeDayCompact(d0, d0 + 5 * 3600, 5, 5_000, 1);
    const dc1 = makeDayCompact(d0 + 5 * 3600 + 60, d0 + 10 * 3600 - 60, 5, 5_000, 2);
    const dc2 = makeDayCompact(d0 + 10 * 3600, d0 + 23 * 3600, 13, 13_000, 3);
    const dayBundle: ManifestFile = {
      key: `processed/summary_bundle/request/${dayPrefix}day_bundle=c23-n23000-h0123456789abcdef.parquet`,
      start: iso(d0),
      end: iso(d0 + 86_400),
      size: 500_000,
      rows: 23_000,
      kind: "day",
      sources: 23,
    };

    const fullDay = planCoarsestFirst([dc0, dc1, dc2], [dayBundle], d0 * 1000, (d0 + 86_400) * 1000);
    expect(fullDay.raw).toEqual([]);
    expect(fullDay.summaries).toHaveLength(1);
    expect(fullDay.summaries[0].file.key).toBe(dayBundle.key);
    expect(fullDay.summaries[0].covers.map((f) => f.key)).toEqual([dc0.key, dc1.key, dc2.key]);

    const clipped = planCoarsestFirst([dc0, dc1, dc2], [dayBundle], (d0 + 40 * 60) * 1000, (d0 + 86_400) * 1000);
    expect(clipped.summaries).toEqual([]);
    expect(clipped.raw.map((f) => f.key)).toEqual([dc0.key, dc1.key, dc2.key]);

    const badRowsBundle: ManifestFile = {
      ...dayBundle,
      key: `processed/summary_bundle/request/${dayPrefix}day_bundle=c23-n23001-h0123456789abcdef.parquet`,
      rows: 23_001,
    };
    const mismatched = planCoarsestFirst([dc0, dc1, dc2], [badRowsBundle], d0 * 1000, (d0 + 86_400) * 1000);
    expect(mismatched.summaries).toEqual([]);
    expect(mismatched.raw.map((f) => f.key)).toEqual([dc0.key, dc1.key, dc2.key]);
  });

  it("answers interior day_compacts on a rolling 24h range with hour_bundles without double-counting straddling hours", () => {
    const dayPrefix = "year=2026/month=12/day=03/";
    const d0 = Date.UTC(2026, 11, 3, 0, 0, 0) / 1000;
    const fromMs = (d0 + 40 * 60) * 1000;
    const toMs = (d0 + 86_400 + 40 * 60) * 1000;
    const makeDayCompact = (startSec: number, endSec: number, sources: number, rows: number, id: number): ManifestFile => ({
      key: `processed/request/${dayPrefix}compact=${startSec}-${endSec}-c${sources}-n${rows}-${id.toString(16).padStart(16, "0")}.parquet`,
      start: iso(startSec),
      end: iso(endSec),
      size: 2_000_000,
      rows,
    });
    const dc0 = makeDayCompact(d0, d0 + 5 * 3600, 5, 5_000, 1);
    const dc1 = makeDayCompact(d0 + 5 * 3600 + 60, d0 + 10 * 3600 - 60, 5, 5_000, 2);
    const dc2 = makeDayCompact(d0 + 10 * 3600, d0 + 23 * 3600, 13, 13_000, 3);
    const dayBundle: ManifestFile = {
      key: `processed/summary_bundle/request/${dayPrefix}day_bundle=c23-n23000-h0123456789abcdef.parquet`,
      start: iso(d0),
      end: iso(d0 + 86_400),
      size: 500_000,
      rows: 23_000,
      kind: "day",
      sources: 23,
    };
    const makeHourBundle = (h: number, rows = 1_000): ManifestFile => {
      const hh = String(h).padStart(2, "0");
      return {
        key: `processed/summary_bundle/request/${dayPrefix}hour_bundle=${hh}-c30-n${rows}-h${hh.repeat(8)}.parquet`,
        start: iso(d0 + h * 3600),
        end: iso(d0 + (h + 1) * 3600),
        size: 100_000,
        rows,
        kind: "hour",
        sources: 30,
      };
    };
    const hourBundles = Array.from({ length: 22 }, (_, i) => makeHourBundle(i + 1));

    const filtered = planFilteredSummaries([dc0, dc1, dc2], [dayBundle, ...hourBundles], fromMs, toMs);
    expect(filtered.raw.map((f) => f.key)).toEqual([dc0.key]);
    const usedHours = filtered.groups.flat().map((u) => u.file.key).sort();
    expect(usedHours).toEqual(hourBundles.slice(4).map((hb) => hb.key).sort());

    const splitDc0 = makeDayCompact(d0, d0 + 5 * 3600 + 1800, 5, 5_000, 1);
    const splitDc1 = makeDayCompact(d0 + 5 * 3600 + 1800, d0 + 10 * 3600, 5, 5_000, 2);
    const splitFiltered = planFilteredSummaries(
      [splitDc0, splitDc1, dc2],
      [dayBundle, ...hourBundles],
      fromMs,
      toMs,
    );
    expect(splitFiltered.raw.map((f) => f.key)).toEqual([splitDc0.key, splitDc1.key]);
    expect(splitFiltered.groups.flat().map((u) => u.file.key).sort()).toEqual(
      hourBundles.slice(9).map((hb) => hb.key).sort(),
    );

    const mismatchedHourBundles = hourBundles.map((hb) =>
      hb.key.includes("hour_bundle=07-") ? makeHourBundle(7, 999) : hb,
    );
    const mismatchFiltered = planFilteredSummaries(
      [dc0, dc1, dc2],
      [dayBundle, ...mismatchedHourBundles],
      fromMs,
      toMs,
    );
    expect(mismatchFiltered.raw.map((f) => f.key)).toEqual([dc0.key, dc1.key]);
    expect(mismatchFiltered.groups.flat().map((u) => u.file.key).sort()).toEqual(
      hourBundles.slice(9).map((hb) => hb.key).sort(),
    );
  });

  it("supplements virtual CSV fields missing from pre-existing summaries via projected range reads and preserves them across reuseMemo", async () => {
    clearDashboardMemo();
    const t0Sec = 1_800_000_000;
    const from = iso(t0Sec);
    const to = iso(t0Sec + 3600);
    const rawKey = `processed/request/year=2027/month=01/day=15/hour=08/window=${t0Sec}-${t0Sec + 3600}-p1s0-n2.parquet`;
    const rawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [1, 2].map((s) => new Date((t0Sec + s) * 1000)) },
        { name: "status", type: "INT32", data: [200, 200] },
        { name: "cache", type: "STRING", data: ["HIT", "MISS"] },
        { name: "resp_bytes", type: "INT64", data: [BigInt(100), BigInt(200)] },
        { name: "country", type: "STRING", data: ["US", "US"] },
        { name: "waf_sig", type: "STRING", data: ["sig-a,sig-b", "sig-b"] },
        { name: "edge_score_reason", type: "STRING", data: ["cookie-missing,rare-transition", "cookie-missing"] },
        { name: "probe_id", type: "INT64", data: [BigInt(42), BigInt("9007199254740993")] },
        {
          name: "_fla_source_fields_v1",
          type: "STRING",
          data: Array(2).fill(fixtureSourceMarker(["timestamp", "status", "cache", "resp_bytes", "country", "waf_sig", "edge_score_reason"])),
        },
      ],
    });
    const baseSummary = BUFFERS[INDEX.find((e) => e.kind === "window")!.key];
    const edited = await editSummaryRows(baseSummary, (rows) => {
      const ovTemplate = rows.find((r) => r.bundle === "overview")!;
      const tsTemplate = rows.find((r) => r.bundle === "time_series")!;
      const dimTemplate = rows.find((r) => r.bundle === "dim_totals")!;
      const ftTemplate = rows.find((r) => r.bundle === "field_totals")!;
      const afTemplate = rows.find((r) => r.bundle === "all_fields")!;
      return [
        { ...ovTemplate, bucket: BigInt(t0Sec * 1000), requests: BigInt(2), hit_requests: BigInt(1) },
        { ...tsTemplate, bucket: BigInt(t0Sec * 1000), requests: BigInt(2), hits: BigInt(1), cache_total: BigInt(2) },
        ...["timestamp", "status", "cache", "country", "waf_sig", "edge_score_reason"].map((field) => ({
          ...dimTemplate,
          bundle: "dim_totals",
          field,
          value: "ins_source",
          truncated: false,
        })),
        ...(["status", "cache", "country", "waf_sig_ind"] as const).map((field) => ({
          ...ftTemplate,
          bundle: "field_totals",
          field,
          value: "",
          requests: BigInt(field === "waf_sig_ind" ? 3 : 2),
          truncated: false,
        })),
        { ...afTemplate, bundle: "all_fields", field: "status", value: "200", count: BigInt(2) },
        { ...afTemplate, bundle: "all_fields", field: "cache", value: "HIT", count: BigInt(1) },
        { ...afTemplate, bundle: "all_fields", field: "cache", value: "MISS", count: BigInt(1) },
        { ...afTemplate, bundle: "all_fields", field: "country", value: "US", count: BigInt(2) },
        { ...afTemplate, bundle: "all_fields", field: "waf_sig_ind", value: "sig-b", count: BigInt(2) },
        { ...afTemplate, bundle: "all_fields", field: "waf_sig_ind", value: "sig-a", count: BigInt(1) },
      ];
    });
    const summaryBuf = await withSummaryLayout(edited);
    const sumKey = `processed/summary/request/year=2027/month=01/day=15/hour=08/summary=${t0Sec}-${t0Sec + 3600}-p1s0-n2.parquet`;
    const rawFile: ManifestFile = { key: rawKey, start: from, end: to, size: rawBuf.byteLength, rows: 2 };
    const sumFile: ManifestFile = {
      key: sumKey,
      start: from,
      end: to,
      size: summaryBuf.byteLength,
      rows: 2,
      kind: "window",
      sources: 1,
    };
    const rawPages = [{ files: [rawFile], next_cursor: null, complete: true }];
    const summaryPages = [{ files: [sumFile], next_cursor: null, complete: true }];
    const buffers = { [rawKey]: rawBuf, [sumKey]: summaryBuf };
    const makeSource = () => projectingSource(
      fixtureSource(rawPages, buffers, { json: [], files: [] }, summaryPages),
      buffers,
    );

    const narrow = makeSource();
    const chart = await runDashboard(narrow, { from, to, builtinFields: [] });
    expect(chart.totalRequests).toBe(2);
    expect(chart.cards).toEqual({});
    expect(narrow.ranges).not.toContain(rawKey);
    expect(narrow.log.files).not.toContain(rawKey);

    const custom = await runDashboard(narrow, {
      from, to, builtinFields: ["country"], customFields: [{ id: "probe_id", type: "bigint" }],
    });
    expect(custom.totalRequests).toBe(2);
    expect(custom.cards.country.top).toEqual([{ value: "US", count: 2 }]);
    expect(custom.cards.probe_id.top).toEqual(expect.arrayContaining([
      { value: 42, count: 1 }, { value: "9007199254740993", count: 1 },
    ]));
    expect(narrow.ranges).toContain(rawKey);
    expect(narrow.log.files).not.toContain(rawKey);
    expect(custom.stats).toMatchObject({ listed: 2, cached: 1, fetched: 1 });

    const source = makeSource();
    const cold = await runDashboard(source, { from, to });
    expect(cold.stats.summaryFiles).toBe(1);
    expect(source.ranges).toContain(rawKey);
    expect(source.log.files.filter((key) => key === rawKey)).toEqual([]);
    expect(cold.cards.waf_sig_ind?.top).toEqual([
      { value: "sig-b", count: 2 },
      { value: "sig-a", count: 1 },
    ]);
    expect(cold.cards.edge_score_reason_ind?.top).toEqual([
      { value: "cookie-missing", count: 2 },
      { value: "rare-transition", count: 1 },
    ]);
    expect(cold.cards.edge_score_reason_ind?.total).toBe(3);

    const warm = await runDashboard(source, { from, to });
    expect(warm.cards.edge_score_reason_ind?.top).toEqual([
      { value: "cookie-missing", count: 2 },
      { value: "rare-transition", count: 1 },
    ]);
    expect(warm.cards.edge_score_reason_ind?.total).toBe(3);
  });

  it("uses planSummaryFirstRollup for rolling 24h windows spanning straddling day-compacts and clips uncovered or fallback hours without double-counting", async () => {
    const day1Start = Date.UTC(2027, 0, 15, 0, 0, 0);
    const day2Start = day1Start + 86_400_000;
    const fromMs = day1Start + 12 * 3_600_000;
    const toMs = day2Start + 12 * 3_600_000;
    const from = new Date(fromMs).toISOString();
    const to = new Date(toMs).toISOString();
    const captured = ["timestamp", "status", "cache", "resp_bytes", "host"];
    const marker = fixtureSourceMarker(captured);
    const makeDayCompact = (dayPrefix: string, startMs: number, endMs: number, tsOffsets: number[], hostPrefix: string) => {
      const buf = parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: tsOffsets.map((ms) => new Date(ms)) },
          { name: "status", type: "INT32", data: tsOffsets.map(() => 200) },
          { name: "cache", type: "STRING", data: tsOffsets.map(() => "HIT") },
          { name: "resp_bytes", type: "INT64", data: tsOffsets.map(() => BigInt(100)) },
          { name: "host", type: "STRING", data: tsOffsets.map((_, i) => `${hostPrefix}-${i}.example`) },
          { name: "_fla_source_fields_v1", type: "STRING", data: tsOffsets.map(() => marker) },
        ],
      });
      const key = `processed/request/${dayPrefix}compact=${Math.floor(startMs / 1000)}-${Math.floor(endMs / 1000)}-c2-n${tsOffsets.length}-0123456789abcdef.parquet`;
      const file: ManifestFile = {
        key,
        start: new Date(startMs).toISOString(),
        end: new Date(endMs).toISOString(),
        size: buf.byteLength,
        rows: tsOffsets.length,
      };
      return { file, buf };
    };
    const d1 = makeDayCompact(
      "year=2027/month=01/day=15/",
      day1Start,
      day2Start,
      [
        day1Start + 11 * 3_600_000 + 1800_000, // outside [fromMs, toMs)
        day1Start + 12 * 3_600_000 + 1800_000, // hour 12
        day1Start + 23 * 3_600_000 + 1800_000, // hour 23
      ],
      "d1",
    );
    const d2 = makeDayCompact(
      "year=2027/month=01/day=16/",
      day2Start,
      day2Start + 13 * 3_600_000, // straddles toMs
      [
        day2Start + 1800_000, // hour 00
        day2Start + 11 * 3_600_000 + 1800_000, // hour 11
        day2Start + 12 * 3_600_000 + 1800_000, // outside [fromMs, toMs)
      ],
      "d2",
    );
    const baseSummary = BUFFERS[INDEX.find((e) => e.kind === "window")!.key];
    const makeHourBundle = async (dayPrefix: string, hour: number, eventMs?: number, host?: string) => {
      const hStart = dayPrefix.includes("day=15")
        ? day1Start + hour * 3_600_000
        : day2Start + hour * 3_600_000;
      const hEnd = hStart + 3_600_000;
      const edited = await editSummaryRows(baseSummary, (rows) => {
        const ovTemplate = rows.find((r) => r.bundle === "overview")!;
        const tsTemplate = rows.find((r) => r.bundle === "time_series")!;
        const dimTemplate = rows.find((r) => r.bundle === "dim_totals")!;
        const ftTemplate = rows.find((r) => r.bundle === "field_totals")!;
        const afTemplate = rows.find((r) => r.bundle === "all_fields")!;
        const out: Record<string, unknown>[] = [
          ...captured.map((field) => ({
            ...dimTemplate,
            bundle: "dim_totals",
            field,
            value: "ins_source",
            truncated: false,
          })),
        ];
        if (eventMs !== undefined && host !== undefined) {
          const bucketMs = Math.floor(eventMs / 60_000) * 60_000;
          out.push(
            { ...ovTemplate, bucket: BigInt(bucketMs), requests: BigInt(1), hit_requests: BigInt(1), cache_state_v2_requests: BigInt(1) },
            {
              ...tsTemplate,
              bucket: BigInt(bucketMs),
              requests: BigInt(1),
              status_4xx: BigInt(0),
              status_5xx: BigInt(0),
              hits: BigInt(1),
              miss_requests: BigInt(0),
              cache_total: BigInt(1),
              cache_state_v2_requests: BigInt(1),
              resp_bytes_sum: BigInt(100),
            },
            ...["status", "cache", "host"].map((field) => ({
              ...ftTemplate,
              bundle: "field_totals",
              field,
              value: "",
              count: BigInt(1),
              requests: BigInt(1),
              truncated: false,
            })),
            { ...afTemplate, bundle: "all_fields", field: "status", value: "200", count: BigInt(1) },
            { ...afTemplate, bundle: "all_fields", field: "cache", value: "HIT", count: BigInt(1) },
            { ...afTemplate, bundle: "all_fields", field: "host", value: host, count: BigInt(1) },
          );
        }
        return out;
      });
      const buf = await withSummaryLayout(edited);
      const hh = String(hour).padStart(2, "0");
      const key = `processed/summary_bundle/request/${dayPrefix}hour_bundle=${hh}-c1-n${eventMs !== undefined ? 1 : 0}-h${hh.repeat(8)}.parquet`;
      const file: ManifestFile = {
        key,
        start: new Date(hStart).toISOString(),
        end: new Date(hEnd).toISOString(),
        size: buf.byteLength,
        rows: eventMs !== undefined ? 1 : 0,
        kind: "hour",
        sources: 1,
      };
      return { file, buf };
    };
    const eventMap = new Map<string, [number, string]>([
      ["15:12", [day1Start + 12 * 3_600_000 + 1800_000, "d1-1.example"]],
      ["15:23", [day1Start + 23 * 3_600_000 + 1800_000, "d1-2.example"]],
      ["16:00", [day2Start + 1800_000, "d2-0.example"]],
      ["16:11", [day2Start + 11 * 3_600_000 + 1800_000, "d2-1.example"]],
    ]);
    const hourBundles: { file: ManifestFile; buf: ArrayBuffer }[] = [];
    for (let h = 12; h < 24; h++) {
      const ev = eventMap.get(`15:${h}`);
      hourBundles.push(await makeHourBundle("year=2027/month=01/day=15/", h, ev?.[0], ev?.[1]));
    }
    for (let h = 0; h < 12; h++) {
      const ev = eventMap.get(`16:${String(h).padStart(2, "0")}`);
      hourBundles.push(await makeHourBundle("year=2027/month=01/day=16/", h, ev?.[0], ev?.[1]));
    }
    const rawFiles = [d1.file, d2.file];
    const allBuffers: Record<string, ArrayBuffer> = {
      [d1.file.key]: d1.buf,
      [d2.file.key]: d2.buf,
      ...Object.fromEntries(hourBundles.map((hb) => [hb.file.key, hb.buf])),
    };
    const rawBaseline = await runDashboard(fixtureSource([page(rawFiles)], allBuffers), { from, to });
    expect(rawBaseline.totalRequests).toBe(4);
    clearDashboardMemo();

    // 1) All 24 interior hour_bundles present: zero raw day-compacts fetched despite neither raw file lying wholly inside [from, to).
    const allSource = fixtureSource(
      [page(rawFiles)],
      allBuffers,
      { json: [], files: [] },
      [page(hourBundles.map((hb) => hb.file))],
    );
    const allCovered = await runDashboard(allSource, { from, to });
    expect(allCovered.stats).toMatchObject({ summaryListing: "listed", summaryFiles: 24 });
    expect(allSource.log.json).toEqual([]);
    expect(allSource.log.files.filter((k) => k === d1.file.key || k === d2.file.key)).toEqual([]);
    expectMatchesRaw(allCovered, rawBaseline);
    clearDashboardMemo();

    // 2) Legacy server omitting inline summary_files still lists view=summary when straddling day-compacts overlap [from, to).
    const legacyBase = fixtureSource(
      [page(rawFiles)],
      allBuffers,
      { json: [], files: [] },
      [page(hourBundles.map((hb) => hb.file))],
    );
    const legacySource = {
      ...legacyBase,
      async fetchJson(url: string, signal?: AbortSignal) {
        const body = await legacyBase.fetchJson(url, signal);
        return url.includes("view=summary") ? body : withoutInlineSummaries(body);
      },
    };
    const legacyResult = await runDashboard(legacySource, { from, to });
    expect(legacyResult.stats).toMatchObject({ summaryListing: "listed", summaryFiles: 24 });
    expect(legacyBase.log.files.filter((k) => k === d1.file.key || k === d2.file.key)).toEqual([]);
    expectMatchesRaw(legacyResult, rawBaseline);
    clearDashboardMemo();

    // 3) Missing hour_bundle=23 on day 1 reads day 1 clipped to [23:00, 24:00) without double-counting hour 12.
    const withoutH23 = hourBundles.filter((hb) => !hb.file.key.includes("day=15/hour_bundle=23-"));
    const gapSource = fixtureSource(
      [page(rawFiles)],
      allBuffers,
      { json: [], files: [] },
      [page(withoutH23.map((hb) => hb.file))],
    );
    const gapResult = await runDashboard(gapSource, { from, to });
    expect(gapSource.log.files.filter((k) => k === d1.file.key)).toEqual([d1.file.key]);
    expect(gapSource.log.files.filter((k) => k === d2.file.key)).toEqual([]);
    expectMatchesRaw(gapResult, rawBaseline);
    clearDashboardMemo();

    // 4) Corrupt hour_bundle=12 on day 1 falls back to day 1 clipped to [12:00, 13:00) without double-counting hour 23.
    const h12Key = hourBundles.find((hb) => hb.file.key.includes("day=15/hour_bundle=12-"))!.file.key;
    const corruptSource = fixtureSource(
      [page(rawFiles)],
      { ...allBuffers, [h12Key]: new ArrayBuffer(8) },
      { json: [], files: [] },
      [page(hourBundles.map((hb) => hb.file))],
    );
    const corruptResult = await runDashboard(corruptSource, { from, to });
    expect(corruptSource.log.files.filter((k) => k === d1.file.key)).toEqual([d1.file.key]);
    expect(corruptSource.log.files.filter((k) => k === d2.file.key)).toEqual([]);
    expectMatchesRaw(corruptResult, rawBaseline);
  });
});

describe("round 9 summary version, epsilon, and sampling helpers", () => {
  it("bumps SUMMARY_VERSION to 4 and supports dual-read v3 and v4", () => {
    expect(SUMMARY_VERSION).toBe("4");
    expect([...SUPPORTED_SUMMARY_VERSIONS].sort()).toEqual(["3", "4"]);
    expect(SUPPORTED_SUMMARY_VERSIONS.has("2")).toBe(false);
    expect(SUPPORTED_SUMMARY_VERSIONS.has("5")).toBe(false);
  });

  it("compares float counts with scaled epsilon tolerance", () => {
    expect(COUNT_EPS).toBe(1e-9);
    expect(countsEqual(10 + 5e-10, 10)).toBe(true);
    expect(countsEqual(10 - 5e-9, 10)).toBe(true);
    expect(countsEqual(10 + 2e-8, 10)).toBe(false);
    expect(countsEqual(1e-10, 0)).toBe(true);
    expect(countsEqual(2e-9, 0)).toBe(false);
    expect(countsEqual(NaN, 10)).toBe(false);
  });

  it("parses finite sampling probabilities strictly inside (0, 1)", () => {
    expect(parseSummaryMinSampleProb([{ key: "flp_summary_min_sample_prob", value: "0.25" }])).toBe(0.25);
    for (const bad of ["", "0", "-0.1", "1", "1.5", "NaN", "Infinity", "abc"]) {
      expect(parseSummaryMinSampleProb([{ key: "flp_summary_min_sample_prob", value: bad }]), bad).toBeUndefined();
    }
    expect(parseSummaryMinSampleProb(undefined)).toBeUndefined();
    expect(samplingMeta(0.25)).toEqual({ sampling: { weighted: true, min_sample_prob: 0.25 } });
    expect(samplingMeta(1)).toEqual({});
    expect(samplingMeta(undefined)).toEqual({});
  });

  it("prunes buckets and cacheUnknown residue within 1e-9 in Aggregator.subtractRollup", () => {
    const t = Date.UTC(2027, 0, 15, 8, 0, 0);
    const agg = new Aggregator(t, t + 60_000);
    agg.mergeRollup({
      minTs: t,
      maxTs: t,
      totalRequests: 3,
      hasBytes: true,
      buckets: [{
        t,
        requests: 3,
        bytes: 300,
        s4xx: 0,
        s5xx: 0,
        hits: 0,
        misses: 0,
        cacheRows: 3,
        cacheUnknown: 3,
      }],
      counts: {},
      nonNull: {},
    });
    agg.subtractRollup({
      minTs: t,
      maxTs: t,
      totalRequests: 3 - 5e-10,
      hasBytes: true,
      buckets: [{
        t,
        requests: 3 - 5e-10,
        bytes: 300 - 5e-10,
        s4xx: 0,
        s5xx: 0,
        hits: 0,
        misses: 0,
        cacheRows: 3 - 5e-10,
        cacheUnknown: 3 - 5e-10,
      }],
      counts: {},
      nonNull: {},
    });
    expect(agg.buckets.size).toBe(0);
  });
});
