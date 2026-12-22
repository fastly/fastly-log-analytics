// @vitest-environment node
import { readFileSync } from "node:fs";
import path from "node:path";
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it } from "vitest";
import type { ManifestFile } from "./dashboard/manifest";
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
});
