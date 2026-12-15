// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it } from "vitest";
import { cacheOutcomesKnown, decodeRollup, deserializeDecodedRollup, serializeDecodedRollup } from "./rollup-query";
import { withSummaryLayout } from "./summary-layout-fixture";

const T0 = Date.UTC(2027, 0, 15, 8);

type Row = { bundle: string; field?: string; value?: string; t?: number; requests: number; v2?: number };

async function summary(rows: Row[], withV2 = true) {
  const n = rows.length;
  const i64 = (pick: (r: Row) => number) => rows.map((r) => BigInt(pick(r)));
  return withSummaryLayout(parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
      { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => new Date(r.t ?? T0)) },
      { name: "field", type: "STRING", data: rows.map((r) => r.field ?? "") },
      { name: "value", type: "STRING", data: rows.map((r) => r.value ?? "") },
      { name: "truncated", type: "BOOLEAN", data: Array(n).fill(false) },
      { name: "requests", type: "INT64", data: i64((r) => r.requests) },
      { name: "hits", type: "INT64", data: i64((r) => (r.bundle === "time_series" ? 2 : 0)) },
      { name: "miss_requests", type: "INT64", data: i64(() => 1) },
      { name: "cache_hits", type: "INT64", data: i64((r) => (r.bundle === "dims" ? 2 : 0)) },
      ...withV2 ? [{ name: "cache_state_v2_requests", type: "INT64" as const, data: i64((r) => r.v2 ?? 0) }] : [],
    ],
  }));
}

describe("cache_state_v2_requests", () => {
  it("marks minute buckets whose rows an older producer counted and keeps pure buckets unmarked", async () => {
    const rollup = (await decodeRollup(await summary([
      { bundle: "time_series", t: T0, requests: 4, v2: 4 },
      { bundle: "time_series", t: T0 + 60_000, requests: 4, v2: 3 },
      { bundle: "time_series", t: T0 + 120_000, requests: 4, v2: 0 },
    ]), 300_000))!;
    expect(rollup.timeSeries!.map((b) => [b.hits, b.misses, b.cacheUnknown])).toEqual([
      [2, 1, undefined],
      [2, 1, 4],
      [2, 1, 4],
    ]);
  });

  it("marks every bucket of a summary written before the column existed", async () => {
    const rollup = (await decodeRollup(await summary([{ bundle: "time_series", requests: 4 }], false), 300_000))!;
    expect(rollup.timeSeries![0].cacheUnknown).toBe(4);
  });

  it("sums the classified request count beside dimension sums, so merged mixes fail cacheOutcomesKnown", async () => {
    const rollup = (await decodeRollup(await summary([
      { bundle: "dims", field: "pop", value: "IAD", requests: 5, v2: 5 },
      { bundle: "dims", field: "pop", value: "LHR", requests: 5, v2: 2 },
    ]), 300_000))!;
    const pops = rollup.dims.get("pop")!;
    expect(cacheOutcomesKnown(pops.get("IAD")!)).toBe(true);
    expect(cacheOutcomesKnown(pops.get("LHR")!)).toBe(false);
    const roundTrip = deserializeDecodedRollup(serializeDecodedRollup(rollup))!;
    expect(roundTrip.dims.get("pop")!.get("LHR")!.cacheV2Requests).toBe(2);
  });
});
