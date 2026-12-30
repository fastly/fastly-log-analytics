// @vitest-environment node
import { readFileSync } from "node:fs";
import path from "node:path";
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it, vi } from "vitest";
import type { ManifestFile } from "./dashboard/manifest";
import { wholeReadLimits } from "./dashboard/parquet-projection";
import { wholeFileIdentity } from "./dashboard/projected-read";
import { RumRows } from "./rum-residual";
import { decodeRumSummary, emptyRumSummary, queryRumWireFromRollup, type RumRollupSource } from "./rum-rollup";

/** Written by `write_rum_row_fixtures` in `compute/cloud/tests/rum_summary.rs`. */
function fixture(name: "vitals" | "errors" | "summary"): ArrayBuffer {
  const file = readFileSync(path.join(__dirname, "__fixtures__/rum-rows", `${name}.parquet`));
  return file.buffer.slice(file.byteOffset, file.byteOffset + file.byteLength) as ArrayBuffer;
}

const START = Date.UTC(2027, 0, 15, 8);
const WINDOW = 480_000;
const HOUR = 3_600_000;

function partition(ms: number): string {
  const [year, month, day, hour] = new Date(ms).toISOString().split(/[-T:]/);
  return `year=${year}/month=${month}/day=${day}/hour=${hour}`;
}

function windowFile(kind: "vitals" | "errors" | "summary", startMs: number, run: string): ManifestFile {
  const directory = kind === "summary" ? "summary" : `client_${kind}`;
  const span = `${startMs / 1000}-${(startMs + WINDOW) / 1000}-${run}-n1`;
  return listed(`processed/rum/${directory}/${partition(startMs)}/${kind === "summary" ? "summary" : "window"}=${span}.parquet`,
    startMs, startMs + WINDOW);
}

function listed(key: string, startMs: number, endMs: number): ManifestFile {
  return { key, start: new Date(startMs).toISOString(), end: new Date(endMs).toISOString(), size: 1000, rows: 1 } as ManifestFile;
}

/** A source holding `files`; `fetched` lists what a query reads from it. */
function sourceOf(files: [ManifestFile, ArrayBuffer][]): { source: RumRollupSource; fetched: string[] } {
  const fetched: string[] = [];
  const isSummary = ({ key }: ManifestFile) => key.includes("/summary");
  return {
    fetched,
    source: {
      async fetchJson(url) {
        const wanted = new URL(url, "http://localhost").searchParams.get("view") === "summary";
        return { files: files.map(([file]) => file).filter((file) => isSummary(file) === wanted), next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        fetched.push(key);
        return { bytes: files.find(([file]) => file.key === key)![1], cached: false };
      },
    },
  };
}

function rawVitals(rows: { at: number; req_id: string; metric_value: number }[]): ArrayBuffer {
  return parquetWriteBuffer({
    columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: rows.map((row) => new Date(row.at)) },
      { name: "metric_name", type: "STRING", data: rows.map(() => "LCP") },
      { name: "metric_value", type: "DOUBLE", data: rows.map((row) => row.metric_value) },
      { name: "pathname", type: "STRING", data: rows.map(() => "/") },
      { name: "req_id", type: "STRING", data: rows.map((row) => row.req_id) },
    ],
  });
}

describe("RUM rows no summary covers", () => {
  it("are counted exactly as the server counts them", async () => {
    const mine = emptyRumSummary();
    const rows = new RumRows(mine, -Infinity, Infinity);
    await rows.addVitals(fixture("vitals"));
    await rows.addErrors(fixture("errors"));
    expect(mine).toEqual(await decodeRumSummary(fixture("summary")));
    expect(mine.metrics.size).toBeGreaterThan(5);
  });

  it("are the only rows read when a range starts in the middle of a window", async () => {
    const before = START - WINDOW;
    const from = START - 100_000;
    const vitals = windowFile("vitals", before, "a");
    const summary = windowFile("summary", START, "b");
    const { source, fetched } = sourceOf([
      [vitals, rawVitals([{ at: from - 1, req_id: "too-early", metric_value: 9000 }, { at: from, req_id: "view-0", metric_value: 9000 }])],
      [windowFile("summary", before, "a"), new ArrayBuffer(0)],
      [windowFile("vitals", START, "b"), new ArrayBuffer(0)],
      [windowFile("errors", START, "b"), new ArrayBuffer(0)],
      [summary, fixture("summary")],
    ]);
    const wire = await queryRumWireFromRollup(source, { start_time: from, end_time: START + WINDOW });
    expect(fetched.sort()).toEqual([vitals.key, summary.key].sort());
    // The fixture has four page views; `view-2` has events on both sides of a 5-minute line.
    expect(wire).toMatchObject({ beacon_count: 6, pageview_count: 5, interaction_count: 2, error_count: 2 });
    expect(wire!.trends.pageviews).toEqual([1, 4]);
  });

  it("leave every summary of a window in use when several ingest runs wrote to it", async () => {
    const { source, fetched } = sourceOf(["a", "b"].flatMap((run): [ManifestFile, ArrayBuffer][] => [
      [windowFile("vitals", START, run), new ArrayBuffer(0)],
      [windowFile("summary", START, run), fixture("summary")],
    ]));
    const wire = await queryRumWireFromRollup(source, { start_time: START, end_time: START + WINDOW });
    expect(fetched).toHaveLength(2);
    expect(wire!.errors[0]).toMatchObject({ file: "app.js", count: 4, line: 10, col: 5 });
  });

  it.each([
    ["is replaced by its rows when it dropped metrics to fit the cap", null, 2],
    ["is used when it kept its metrics by hour instead", true, 0],
  ])("a day's summary %s", async (_name, hourly, rawReads) => {
    const day = Date.UTC(2027, 0, 15);
    const nextDay = day + 24 * HOUR;
    const metrics = Array.from({ length: 512 }, (_, i) => i);
    const daySummary = parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: metrics.map(() => "metric") },
        { name: "bucket", type: "INT64", data: metrics.map((i) => BigInt(day + Math.floor(i / 8) * 300_000)) },
        { name: "key", type: "STRING", data: metrics.map((i) => `METRIC_${i % 8}`) },
        { name: "count", type: "INT64", data: metrics.map(() => BigInt(1)) },
        { name: "truncated", type: "BOOLEAN", data: metrics.map(() => hourly) },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });
    const bundles = "processed/summary_bundle/rum/year=2027/month=01";
    const { source, fetched } = sourceOf([
      [windowFile("vitals", START, "a"), fixture("vitals")],
      [windowFile("errors", START, "a"), fixture("errors")],
      [listed(`${bundles}/day=15/day_bundle=c24-n900-h0123456789abcdef.parquet`, day, nextDay), daySummary],
      [listed(`${bundles}/day=16/hour_bundle=00-c1-n1-h0123456789abcdef.parquet`, nextDay, nextDay + HOUR), fixture("summary")],
      [windowFile("vitals", nextDay, "b"), new ArrayBuffer(0)],
    ]);
    const wire = await queryRumWireFromRollup(source, { start_time: day, end_time: nextDay + HOUR });
    expect(fetched.filter((key) => key.includes("/client_"))).toHaveLength(rawReads);
    expect(wire!.errors[0]).toMatchObject({ file: "app.js", count: rawReads ? 4 : 2 });
  });

  function truncatedDaySummary(day: number): ArrayBuffer {
    const metrics = Array.from({ length: 512 }, (_, i) => i);
    return parquetWriteBuffer({
      columnData: [
        { name: "kind", type: "STRING", data: metrics.map(() => "metric") },
        { name: "bucket", type: "INT64", data: metrics.map((i) => BigInt(day + Math.floor(i / 8) * 300_000)) },
        { name: "key", type: "STRING", data: metrics.map((i) => `METRIC_${i % 8}`) },
        { name: "count", type: "INT64", data: metrics.map(() => BigInt(1)) },
        { name: "truncated", type: "BOOLEAN", data: metrics.map(() => null) },
      ],
      kvMetadata: [{ key: "flp_rum_summary", value: "1" }],
    });
  }

  it("re-lists a truncated day bundle with allow_day=0 and uses its hour bundles across pages", async () => {
    const day = Date.UTC(2027, 0, 15);
    const nextDay = day + 24 * HOUR;
    const bundles = "processed/summary_bundle/rum/year=2027/month=01";
    const dayBundle = listed(`${bundles}/day=15/day_bundle=c24-n900-h0123456789abcdef.parquet`, day, nextDay);
    const day15Hour08 = listed(`${bundles}/day=15/hour_bundle=08-c1-n1-h0123456789abcdef.parquet`, START, START + HOUR);
    const day15Hour09 = listed(`${bundles}/day=15/hour_bundle=09-c1-n1-h0123456789abcdef.parquet`, START + HOUR, START + 2 * HOUR);
    const day16Hour00 = listed(`${bundles}/day=16/hour_bundle=00-c1-n1-h0123456789abcdef.parquet`, nextDay, nextDay + HOUR);
    const rawEntries = [
      [windowFile("vitals", START, "a"), fixture("vitals")],
      [windowFile("errors", START, "a"), fixture("errors")],
      [windowFile("vitals", nextDay, "b"), new ArrayBuffer(0)],
    ] as [ManifestFile, ArrayBuffer][];
    const allFiles = new Map<string, ArrayBuffer>([
      ...rawEntries.map(([f, b]) => [f.key, b] as const),
      [dayBundle.key, truncatedDaySummary(day)],
      [day15Hour08.key, fixture("summary")],
      [day15Hour09.key, fixture("summary")],
      [day16Hour00.key, fixture("summary")],
    ]);
    const allowDayUrls: string[] = [];
    const fetched: string[] = [];
    const source: RumRollupSource = {
      async fetchJson(url) {
        const parsed = new URL(url, "http://localhost");
        const view = parsed.searchParams.get("view");
        if (view !== "summary") {
          return { files: rawEntries.map(([file]) => file), next_cursor: null, complete: true };
        }
        if (parsed.searchParams.get("allow_day") === "0") {
          allowDayUrls.push(url);
          return parsed.searchParams.get("cursor") === "page-2"
            ? { files: [day15Hour09], next_cursor: null, complete: true }
            : { files: [day15Hour08], next_cursor: "page-2", complete: false };
        }
        return { files: [dayBundle, day16Hour00], next_cursor: null, complete: true };
      },
      async fetchFile(key) {
        fetched.push(key);
        return { bytes: allFiles.get(key)!, cached: false };
      },
    };

    const wire = await queryRumWireFromRollup(source, { start_time: day, end_time: nextDay + HOUR });
    expect(allowDayUrls).toHaveLength(2);
    for (const url of allowDayUrls) {
      const params = new URL(url, "http://localhost").searchParams;
      expect(params.get("dataset")).toBe("rum");
      expect(params.get("view")).toBe("summary");
      expect(params.get("allow_day")).toBe("0");
      expect(params.get("from")).toBe(new Date(day).toISOString());
      expect(params.get("to")).toBe(new Date(nextDay).toISOString());
    }
    expect(fetched.filter((key) => key.includes("/client_"))).toHaveLength(0);
    expect(fetched).toContain(day15Hour08.key);
    expect(fetched).toContain(day15Hour09.key);
    expect(fetched.filter((key) => key === day16Hour00.key)).toHaveLength(1);
    expect(wire!.errors[0]).toMatchObject({ file: "app.js", count: 6 });
  });

  it("falls back to raw rows when allow_day=0 returns no hour bundles or an incomplete listing", async () => {
    const day = Date.UTC(2027, 0, 15);
    const nextDay = day + 24 * HOUR;
    const bundles = "processed/summary_bundle/rum/year=2027/month=01";
    const dayBundle = listed(`${bundles}/day=15/day_bundle=c24-n900-h0123456789abcdef.parquet`, day, nextDay);
    const day15Window = windowFile("summary", START, "a");
    const day16Hour00 = listed(`${bundles}/day=16/hour_bundle=00-c1-n1-h0123456789abcdef.parquet`, nextDay, nextDay + HOUR);
    const rawEntries = [
      [windowFile("vitals", START, "a"), fixture("vitals")],
      [windowFile("errors", START, "a"), fixture("errors")],
      [windowFile("vitals", nextDay, "b"), new ArrayBuffer(0)],
    ] as [ManifestFile, ArrayBuffer][];
    const allFiles = new Map<string, ArrayBuffer>([
      ...rawEntries.map(([f, b]) => [f.key, b] as const),
      [dayBundle.key, truncatedDaySummary(day)],
      [day15Window.key, fixture("summary")],
      [day16Hour00.key, fixture("summary")],
    ]);

    for (const fallbackResponse of [
      { files: [day15Window], next_cursor: null, complete: true },
      { files: [listed(`${bundles}/day=15/hour_bundle=08-c1-n1-h0123456789abcdef.parquet`, START, START + HOUR)], next_cursor: null, complete: false },
    ]) {
      const fetched: string[] = [];
      const source: RumRollupSource = {
        async fetchJson(url) {
          const parsed = new URL(url, "http://localhost");
          if (parsed.searchParams.get("view") !== "summary") {
            return { files: rawEntries.map(([file]) => file), next_cursor: null, complete: true };
          }
          if (parsed.searchParams.get("allow_day") === "0") return fallbackResponse;
          return { files: [dayBundle, day16Hour00], next_cursor: null, complete: true };
        },
        async fetchFile(key) {
          fetched.push(key);
          return { bytes: allFiles.get(key)!, cached: false };
        },
      };
      const wire = await queryRumWireFromRollup(source, { start_time: day, end_time: nextDay + HOUR });
      expect(fetched.filter((key) => key.includes("/client_"))).toHaveLength(2);
      expect(wire!.errors[0]).toMatchObject({ file: "app.js", count: 4 });
    }
  });

  it("passes canonical rum wholeFileIdentity and expectedEtag on raw residual reads with and without fetchRange", async () => {
    const before = START - WINDOW;
    const from = START - 100_000;
    const vitalsBytes = rawVitals([{ at: from, req_id: "view-0", metric_value: 2100 }]);
    const errorsBytes = fixture("errors");
    const summaryBytes = fixture("summary");
    const vitals: ManifestFile = {
      ...windowFile("vitals", before, "a"),
      size: vitalsBytes.byteLength,
      etag: '"etag-vitals-1"',
    };
    const errors: ManifestFile = {
      ...windowFile("errors", before, "a"),
      size: errorsBytes.byteLength,
      etag: '"etag-errors-1"',
    };
    const summary: ManifestFile = {
      ...windowFile("summary", START, "b"),
      size: summaryBytes.byteLength,
      etag: '"etag-summary-1"',
    };
    const buffers = new Map<string, ArrayBuffer>([
      [vitals.key, vitalsBytes],
      [errors.key, errorsBytes],
      [summary.key, summaryBytes],
    ]);

    const savedLimits = { ...wholeReadLimits };
    try {
      for (const mode of ["no-range", "whole-first", "hasFile-hit"] as const) {
        Object.assign(
          wholeReadLimits,
          mode === "hasFile-hit" ? { anyUpToBytes: 0, closedHourUpToBytes: 0 } : savedLimits,
        );
        const withRange = mode !== "no-range";
        const hasFile = vi.fn(async () => mode === "hasFile-hit");
        const fetchFile = vi.fn(async (key: string) => ({
          bytes: buffers.get(key)!.slice(0),
          cached: mode === "hasFile-hit",
        }));
        const source: RumRollupSource = {
          cacheScope: "fixture-session:",
          async fetchJson(url) {
            const wanted = new URL(url, "http://localhost").searchParams.get("view") === "summary";
            return {
              files: wanted ? [summary] : [vitals, errors],
              next_cursor: null,
              complete: true,
            };
          },
          fetchFile,
          ...(withRange
            ? {
                hasFile,
                fetchRange: async (file: ManifestFile, start: number, end: number) =>
                  buffers.get(file.key)!.slice(start, end),
              }
            : {}),
        };

        const wire = await queryRumWireFromRollup(source, { start_time: from, end_time: START + WINDOW });
        expect(wire).not.toBeNull();
        for (const file of [vitals, errors, summary]) {
          const expectedIdentity = wholeFileIdentity("fixture-session", file, "rum");
          expect(expectedIdentity).toBe(wholeFileIdentity("fixture-session:", file, "rum"));
          expect(fetchFile).toHaveBeenCalledWith(file.key, undefined, {
            identity: expectedIdentity,
            expectedEtag: file.etag,
          });
          if (file !== summary) {
            if (withRange) {
              expect(hasFile).toHaveBeenCalledWith(file.key, {
                identity: expectedIdentity,
                expectedEtag: file.etag,
              });
            } else {
              expect(hasFile).not.toHaveBeenCalled();
            }
          }
        }
      }
    } finally {
      Object.assign(wholeReadLimits, savedLimits);
    }
  });

  it("defers dataset=rum view=raw listing when bundles cover the window and fetches it on uncovered gaps", async () => {
    const summaryBytes = fixture("summary");
    const hourStart = Date.UTC(2027, 0, 15, 8, 0, 0);
    const hourEnd = hourStart + HOUR;
    const hourBundle: ManifestFile = {
      ...listed(
        `processed/rum/summary/${partition(hourStart)}/hour_bundle=${hourStart / 1000}-${hourEnd / 1000}-v1.parquet`,
        hourStart,
        hourEnd,
      ),
      kind: "hour",
      size: summaryBytes.byteLength,
      etag: '"rum-hb-1"',
    };
    const views: string[] = [];
    const source: RumRollupSource = {
      cacheScope: "rum-defer-raw",
      async fetchJson(url) {
        const view = new URL(url, "http://localhost").searchParams.get("view") ?? "";
        views.push(view);
        return {
          files: view === "summary" ? [hourBundle] : [],
          next_cursor: null,
          complete: true,
        };
      },
      async fetchFile() {
        return { bytes: summaryBytes.slice(0), cached: false };
      },
    };

    const covered = await queryRumWireFromRollup(source, {
      start_time: hourStart,
      end_time: hourEnd,
    });
    expect(covered).not.toBeNull();
    expect(views).toEqual(["summary"]);

    views.length = 0;
    const withGap = await queryRumWireFromRollup(source, {
      start_time: hourStart,
      end_time: hourEnd + WINDOW,
    });
    expect(withGap).not.toBeNull();
    expect(views).toEqual(["summary", "raw"]);
  });

  it("overlaps dataset=rum view=raw with view=summary on unaligned or open-hour windows and skips it on closed aligned hours", async () => {
    const summaryBytes = fixture("summary");
    const openHourStart = Math.floor(Date.now() / HOUR) * HOUR;
    const closedHourStart = openHourStart - HOUR;
    const closedBundle: ManifestFile = {
      ...listed(
        `processed/rum/summary/${partition(closedHourStart)}/hour_bundle=${closedHourStart / 1000}-${openHourStart / 1000}-v1.parquet`,
        closedHourStart,
        openHourStart,
      ),
      kind: "hour",
      size: summaryBytes.byteLength,
      etag: '"rum-hb-closed"',
    };

    const runDeferred = async (
      startMs: number,
      endMs: number,
      summaryComplete = true,
      summaryFiles: ManifestFile[] = [],
      holdRaw = false,
    ) => {
      const views: string[] = [];
      let releaseSummary!: () => void;
      let releaseRaw!: () => void;
      let rawSignal: AbortSignal | undefined;
      const summaryPending = new Promise<void>((resolve) => {
        releaseSummary = resolve;
      });
      const rawPending = new Promise<void>((resolve) => {
        releaseRaw = resolve;
      });
      const source: RumRollupSource = {
        cacheScope: `rum-overlap:${startMs}:${endMs}:${summaryComplete}:${holdRaw}`,
        async fetchJson(url, signal) {
          const view = new URL(url, "http://localhost").searchParams.get("view") ?? "";
          views.push(view);
          if (view === "summary") {
            await summaryPending;
            return { files: summaryFiles, next_cursor: null, complete: summaryComplete };
          }
          rawSignal = signal;
          if (holdRaw) await rawPending;
          return { files: [], next_cursor: null, complete: true };
        },
        async fetchFile() {
          return { bytes: summaryBytes.slice(0), cached: false };
        },
      };
      const resultPromise = queryRumWireFromRollup(source, { start_time: startMs, end_time: endMs });
      await Promise.resolve();
      const viewsBeforeSummaryResolved = [...views];
      releaseSummary();
      let result: Awaited<typeof resultPromise> | undefined;
      let error: unknown;
      try {
        result = await resultPromise;
      } catch (err) {
        error = err;
      } finally {
        releaseRaw();
      }
      return { viewsBeforeSummaryResolved, views, rawAborted: rawSignal?.aborted ?? false, result, error };
    };

    const closed = await runDeferred(closedHourStart, openHourStart, true, [closedBundle]);
    expect(closed.error).toBeUndefined();
    expect(closed.viewsBeforeSummaryResolved).toEqual(["summary"]);
    expect(closed.views).toEqual(["summary"]);
    expect(closed.result).not.toBeNull();

    const unaligned = await runDeferred(closedHourStart, closedHourStart + WINDOW);
    expect(unaligned.error).toBeUndefined();
    expect(unaligned.viewsBeforeSummaryResolved).toEqual(["summary", "raw"]);
    expect(unaligned.rawAborted).toBe(false);

    const openAligned = await runDeferred(openHourStart, openHourStart + HOUR);
    expect(openAligned.error).toBeUndefined();
    expect(openAligned.viewsBeforeSummaryResolved).toEqual(["summary", "raw"]);
    expect(openAligned.rawAborted).toBe(false);

    const incompleteSummary = await runDeferred(openHourStart, openHourStart + HOUR, false, [], true);
    expect(incompleteSummary.viewsBeforeSummaryResolved).toEqual(["summary", "raw"]);
    expect(incompleteSummary.rawAborted).toBe(true);
    expect(incompleteSummary.error).toBeInstanceOf(Error);
    expect((incompleteSummary.error as Error).name).toBe("IncompleteManifestError");
  });

  it("weights residual RUM rows by 1/sample_rate while keeping beacon/cid/msg HLLs unweighted", async () => {
    const vitals = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(START + 1000), new Date(START + 2000)] },
        { name: "metric_name", type: "STRING", data: ["PAGE_LOAD", "LCP"] },
        { name: "metric_value", type: "DOUBLE", data: [2000, 1500] },
        { name: "pathname", type: "STRING", data: ["/p", "/p"] },
        { name: "browser", type: "STRING", data: ["Chrome", "Chrome"] },
        { name: "os", type: "STRING", data: ["Linux", "Linux"] },
        { name: "device", type: "STRING", data: ["Desktop", "Desktop"] },
        { name: "cid", type: "STRING", data: ["c1", "c2"] },
        { name: "req_id", type: "STRING", data: ["r1", "r2"] },
        { name: "sample_rate", type: "DOUBLE", data: [0.5, 0.25] },
      ],
    });
    const errors = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(START + 3000)] },
        { name: "pathname", type: "STRING", data: ["/p"] },
        { name: "error_message", type: "STRING", data: ["Boom"] },
        { name: "error_file", type: "STRING", data: ["app.js"] },
        { name: "error_line", type: "INT32", data: [10] },
        { name: "error_col", type: "INT32", data: [4] },
        { name: "cid", type: "STRING", data: ["c3"] },
        { name: "req_id", type: "STRING", data: ["r3"] },
        { name: "sample_rate", type: "DOUBLE", data: [0.5] },
      ],
    });
    const summary = emptyRumSummary();
    const rows = new RumRows(summary, START, START + WINDOW);
    await rows.addVitals(vitals);
    await rows.addErrors(errors);

    expect(summary.sampledUnweighted).toBe(false);
    expect(summary.minSampleRate).toBe(0.25);
    expect(summary.vitalsCount).toBe(6);
    expect(summary.errorsCount).toBe(2);
    expect(summary.vitalsCidHll?.count()).toBe(2);
    expect(summary.errorsCidHll?.count()).toBe(1);
    expect(summary.errorsMsgHll?.count()).toBe(1);
    expect(summary.buckets.get(Math.floor(START / 300_000) * 300_000)?.beaconHlls.get("all")?.count()).toBe(3);
    expect(summary.pages.get("/p")).toMatchObject({ count: 6, errors: 2, loadSumMs: 4000, loadCount: 2 });
    expect(summary.envs.browser.get("Chrome")).toBe(6);
    expect(summary.metrics.get("LCP")).toMatchObject({ count: 4, good: 4, poor: 0 });
    expect(summary.errors.get(JSON.stringify(["Boom", "app.js"]))).toMatchObject({ count: 2, minLine: 10, minCol: 4 });
  });
});
