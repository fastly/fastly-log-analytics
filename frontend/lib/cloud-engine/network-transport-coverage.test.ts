// @vitest-environment node
import { describe, expect, it } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { DuckDBAnalyticalEngine, fixtureSourceMarker } from "./dashboard/test-fixtures";
import { decodeRollup, mergeRollups, type RollupResult } from "./dashboard/rollup-query";
import { handleNetworkRequest, handleNetworkRequestChunked } from "./network";
import { NETWORK_SUMMARY_SPEC, transportFromRollup } from "./network-rollup";
import { NETWORK_RESIDUAL } from "./network-residual";

const captured = fixtureSourceMarker(["retrans"]);
const disabled = fixtureSourceMarker([]);

async function summary(covered: boolean, retrans = 0, samples: number | null = 2): Promise<RollupResult> {
  const rows = [
    ["dim_totals", "overall", "transport", 2, null],
    ["dim_totals", "proto", "transport", 2, null],
    ["transport", "overall", "", 2, retrans],
    ["transport", "proto", "HTTP/2", 2, retrans],
    ...(covered ? [["dim_totals", "retrans", "ins_source", 0, null]] : []),
  ];
  const bytes = parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: rows.map((r) => r[0] as string) },
      { name: "bucket", type: "TIMESTAMP", data: rows.map(() => new Date(0)) },
      { name: "field", type: "STRING", data: rows.map((r) => r[1] as string) },
      { name: "value", type: "STRING", data: rows.map((r) => r[2] as string) },
      { name: "requests", type: "INT64", data: rows.map((r) => BigInt(r[3] as number)) },
      { name: "count", type: "INT64", data: rows.map((r) => r[0] === "transport" && samples != null ? BigInt(samples) : null) },
      { name: "retrans_count", type: "INT64", data: rows.map((r) => r[4] == null ? null : BigInt(r[4] as number)) },
      { name: "truncated", type: "BOOLEAN", data: rows.map(() => false) },
    ],
  });
  return { rollup: (await decodeRollup(bytes, 300_000, NETWORK_SUMMARY_SPEC))!, dataFromMs: 0, dataThroughMs: 300_000 };
}

describe("Network Transport retransmission source coverage", () => {
  it.each([
    ["missing column", [], null],
    ["disabled field with padded zeros", [disabled, disabled], null],
    ["mixed enabled and disabled sources", [captured, disabled], null],
    ["mixed marked and historical sources", [captured, null], null],
    ["malformed provenance", ["broken", captured], null],
    ["captured zero", [captured, captured], 0],
    ["captured nonzero", [captured, captured], 50, 2],
    ["captured but missing value", [captured, captured], null, null],
  ] as readonly [string, readonly (string | null)[], number | null, (number | null)?][])(
    "%s is honest in raw and chunked reads", async (_name, markers, expected, retrans = 0) => {
      const engine = new DuckDBAnalyticalEngine();
      try {
        if (markers.length) {
          await engine.executeSql(`INSERT INTO requests
            (scoped_key, ts_ms, retrans, _fla_source_fields_v1)
            VALUES ('coverage', 1700000100000, 0, ?), ('coverage', 1700000100001, ?, ?)`,
          [markers[0], retrans, markers[1]]);
        } else {
          await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms)
            VALUES ('coverage', 1700000100000), ('coverage', 1700000100001)`);
        }
        const params = { engine, sections: ["transport"] };
        const raw = await handleNetworkRequest("/api/network/bundle", params);
        const chunked = await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
          await read(engine.readContext());
        });
        expect(raw).toHaveProperty("transport.total_requests", 2);
        expect(raw).toHaveProperty("transport.retrans_rate_pct", expected);
        expect(chunked).toHaveProperty("transport.retrans_rate_pct", expected);
      } finally {
        await engine.reset();
      }
    });

  it("does not restore complete coverage after an unmarked chunk", async () => {
    const engines = [new DuckDBAnalyticalEngine(), new DuckDBAnalyticalEngine()];
    try {
      for (const [i, engine] of engines.entries()) {
        await engine.executeSql(`INSERT INTO requests
          (scoped_key, ts_ms, retrans, _fla_source_fields_v1) VALUES ('coverage', 1700000100000, 0, ?)`,
        [i === 0 ? null : captured]);
      }
      const result = await handleNetworkRequestChunked("/api/network/bundle", { sections: ["transport"] }, async (read) => {
        for (const engine of engines) await read(engine.readContext());
      });
      expect(result).toHaveProperty("transport.total_requests", 2);
      expect(result).toHaveProperty("transport.retrans_rate_pct", null);
    } finally {
      for (const engine of engines) await engine.reset();
    }
  });

  it("keeps a sampled TCP/QUIC range unknown instead of treating QUIC null as zero", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS sample_prob DOUBLE");
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, proto, retrans, sample_prob, _fla_source_fields_v1)
        VALUES ('mixed', 1700000100000, 'HTTP/2', 0, 0.25, ?),
               ('mixed', 1700000100001, 'HTTP/3', NULL, 0.25, ?)`, [captured, captured]);
      const params = { engine, sections: ["transport"] };
      const raw = await handleNetworkRequest("/api/network/bundle", params);
      const chunked = await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
        await read(engine.readContext());
      });
      expect(raw).toHaveProperty("transport.total_requests", 2);
      expect(raw).toHaveProperty("transport.retrans_rate_pct", null);
      expect(chunked).toHaveProperty("transport.retrans_rate_pct", null);
      const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
      await accumulator.add(parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1), new Date(2)] },
          { name: "proto", type: "STRING", data: ["HTTP/2", "HTTP/3"] },
          { name: "retrans", type: "DOUBLE", data: [0, null] },
          { name: "sample_prob", type: "DOUBLE", data: [0.25, 0.25] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [captured, captured] },
        ],
      }));
      const known = await summary(true);
      expect(transportFromRollup({
        ...known, rollup: mergeRollups([known.rollup, accumulator.finish()]),
      })).toHaveProperty("retrans_rate_pct", null);
    } finally {
      await engine.reset();
    }
  });

  it("keeps unavailable summaries unknown, including mixed historical summary merges", async () => {
    const known = await summary(true);
    const legacy = await summary(false);
    expect(transportFromRollup(legacy)).toHaveProperty("retrans_rate_pct", null);
    expect(transportFromRollup({
      ...known, rollup: mergeRollups([known.rollup, legacy.rollup]),
    })).toHaveProperty("retrans_rate_pct", null);
    expect(transportFromRollup(known)).toHaveProperty("retrans_rate_pct", 0);
    expect(transportFromRollup(await summary(true, 1))).toHaveProperty("retrans_rate_pct", 50);
    expect(transportFromRollup(await summary(true, 1, 1))).toHaveProperty("retrans_rate_pct", null);
    expect(transportFromRollup(await summary(true, 0, null))).toHaveProperty("retrans_rate_pct", null);
    const oldCounts = await summary(true, 0, null);
    expect(transportFromRollup({
      ...known, rollup: mergeRollups([known.rollup, oldCounts.rollup]),
    })).toHaveProperty("retrans_rate_pct", null);
  });

  it("preserves complete capture across fresh raw tails but not mixed historical tails", async () => {
    const known = await summary(true, 1);
    for (const marker of [captured, disabled, null]) {
      const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
      await accumulator.add(parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1)] },
          { name: "retrans", type: "DOUBLE", data: [0] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
        ],
      }));
      const result = transportFromRollup({
        ...known, rollup: mergeRollups([known.rollup, accumulator.finish()]),
      });
      expect(result?.retrans_rate_pct).toBe(marker === captured ? 33.33 : null);
    }
  });
});
