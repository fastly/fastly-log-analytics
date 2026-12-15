// @vitest-environment node
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { DuckDBAnalyticalEngine } from "./dashboard/duckdb";
import { decodeRollup, mergeRollups } from "./dashboard/rollup-query";
import { handleNetworkRequest, handleNetworkRequestChunked } from "./network";
import { NETWORK_SUMMARY_SPEC, transportFromRollup } from "./network-rollup";
import { NETWORK_RESIDUAL } from "./network-residual";

type Fixture = { file: string; key: string; kind: string; start: number; end: number; early?: boolean };
const directory = new URL("./__fixtures__/retrans-sampling/", import.meta.url);
const files = JSON.parse(readFileSync(new URL("index.json", directory), "utf8")) as Fixture[];
const rawFiles = files.filter((file) => file.kind === "raw").sort((a, b) => a.start - b.start);
const bytes = (file: Fixture): ArrayBuffer => Uint8Array.from(readFileSync(new URL(file.file, directory))).buffer;
const from = rawFiles[0].start * 1000;
const through = rawFiles[rawFiles.length - 1].end * 1000;

describe("retransmission sampling over actual Rust ingest/summary/compaction fixtures", () => {
  it("defers unequal, rounded and capped probabilities across raw, summaries and mixed tails", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([]);
    try {
      for (const file of rawFiles) {
        await lease.ingestFile(file.key, file.file, bytes(file), undefined, undefined, "request", { deferView: true });
      }
      await lease.publishView();
      const context = lease.readContext();
      const rates = await context.executeSql<{ observed: number; weighted: number }>(`SELECT
        count(*) FILTER (WHERE retrans > 0) * 100.0 / count(*) AS observed,
        sum(CASE WHEN retrans > 0 THEN 1.0 / sample_prob ELSE 0 END) * 100.0
          / sum(1.0 / sample_prob) AS weighted
        FROM requests WHERE transport = 'tcp'`);
      expect(rates[0].observed).toBeCloseTo(66.67, 2);
      expect(rates[0].weighted).toBeCloseTo(1.57, 2);
      const params = { engine: context, sections: ["transport"], start_time: from, end_time: through };
      expect(await handleNetworkRequest("/api/network/bundle", params)).toHaveProperty("transport.retrans_rate_pct", null);
      expect(await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
        await read(context);
      })).toHaveProperty("transport.retrans_rate_pct", null);
      for (const kind of ["window", "hour", "day"]) {
        const parts = await Promise.all(files.filter((file) => file.kind === kind
          && (kind !== "hour" || file.key.includes("-c2-"))).map((file) => decodeRollup(bytes(file), 300_000, NETWORK_SUMMARY_SPEC)));
        const rollup = mergeRollups(parts.map((part) => part!));
        if (kind === "window") {
          const tcp = rollup.groups?.get("transport")?.get("connection")?.get("tcp");
          expect(tcp?.requests).toBe(105);
          expect(tcp?.retrans).toBe(5);
          expect(tcp!.retrans * 100 / tcp!.requests).toBeCloseTo(4.76, 2);
        }
        expect(transportFromRollup({ rollup, dataFromMs: from, dataThroughMs: through }))
          .toHaveProperty("retrans_rate_pct", null);
      }
      const accumulator = NETWORK_RESIDUAL.accumulate(from, through);
      await accumulator.add(bytes(rawFiles[1]));
      const tail = accumulator.finish();
      for (const prefix of files.filter((file) => file.early || (file.kind === "window" && file.start === rawFiles[0].start))) {
        expect(transportFromRollup({
          rollup: mergeRollups([(await decodeRollup(bytes(prefix), 300_000, NETWORK_SUMMARY_SPEC))!, tail]),
          dataFromMs: from, dataThroughMs: through,
        })).toHaveProperty("retrans_rate_pct", null);
      }
    } finally {
      lease.release();
      await engine.reset();
    }
  });
});
