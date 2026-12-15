// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { describe, expect, it, vi } from "vitest";
import { DuckDBAnalyticalEngine } from "./dashboard/duckdb";
import { fixtureSourceMarker } from "./dashboard/parquet-fixture";
import { mergeRollups } from "./dashboard/rollup-query";
import { handleNetworkRequest, handleNetworkRequestChunked, queryNetworkQuality } from "./network";
import { qualityFromRollup, transportFromRollup } from "./network-rollup";
import { NETWORK_RESIDUAL } from "./network-residual";

const captured = fixtureSourceMarker(["transport", "retrans"], { completeProbability: true });

vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["tcp_rtt", "retrans", "ploss", "delivery_rate"]),
}));

describe("retransmission values cannot borrow another field's capture proof", () => {
  it.each([
    [null, 2, 100],
    [0, 2, 100],
    [2, 0, 0],
    [2, 2, 100],
  ] as const)("preserves legacy residual total-counter semantics with delta=%s/total=%s", async (delta, total, expected) => {
    const bytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1)] },
        { name: "transport", type: "STRING", data: ["tcp"] },
        { name: "rtt", type: "INT64", data: [BigInt(10000)] },
        { name: "retrans", type: "INT64", data: [null] },
        { name: "client_tcpi_delta_retrans", type: "DOUBLE", data: [delta] },
        { name: "client_tcpi_total_retrans", type: "DOUBLE", data: [total] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [captured] },
      ],
    });
    const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
    await accumulator.add(bytes);
    const result = { rollup: accumulator.finish(), dataFromMs: 0, dataThroughMs: 300_000 };
    expect(qualityFromRollup(result, { active_log_field_ids: ["tcp_rtt"] })).toMatchObject({
      available: true,
      summary: { retrans_rate_pct: expected },
    });
    expect(transportFromRollup(result)).toHaveProperty("retrans_rate_pct", null);
  });

  it.each(["SELECT", "quality"])("preserves legacy floating counters for %s without claiming metric coverage", async (consumer) => {
    const bytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000100000)] },
        { name: "transport", type: "STRING", data: ["tcp"] },
        { name: "tcp_rtt", type: "INT64", data: [BigInt(10000)] },
        { name: "retrans", type: "DOUBLE", data: [2] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [captured] },
      ],
    });
    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile("legacy", "legacy.parquet", bytes, undefined, undefined, "request");
      const context = lease.readContext();
      if (consumer === "SELECT") {
        expect(await context.executeSql("SELECT retrans FROM requests")).toEqual([{ retrans: 2 }]);
      } else {
        expect(await queryNetworkQuality({ engine: context })).toHaveProperty("summary.retrans_rate_pct", 100);
      }
      expect(await handleNetworkRequest("/api/network/bundle", { engine: context, sections: ["transport"] }))
        .toHaveProperty("transport.retrans_rate_pct", null);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it.each([
    ["null canonical / fractional alias", null, 0.5, "INT64", null],
    ["missing canonical / positive alias", undefined, 2, "INT64", null],
    ["null canonical / positive alias", null, 2, "INT64", null],
    ["canonical zero / positive alias", BigInt(0), 2, "INT64", 0],
    ["canonical positive / zero alias", BigInt(2), 0, "INT64", 100],
    ["canonical negative / positive alias", BigInt(-1), 2, "INT64", null],
    ["canonical fraction / zero alias", 0.5, 0, "DOUBLE", null],
    ["rounded historical float / zero alias", 1, 0, "DOUBLE", null],
    ["canonical decimal string / zero alias", "0.99999999999999999", 0, "STRING", null],
    ["canonical exact string / positive alias", "0.000", 2, "STRING", 0],
    ["canonical exact string / zero alias", "2.000", 0, "STRING", 100],
    ["ASCII-space-padded counter", " 2.000 ", 0, "STRING", 100],
    ["tab-padded counter", "\t2\t", 0, "STRING", null],
    ["newline-padded counter", "\n2\n", 0, "STRING", null],
    ["mixed-space-and-tab counter", " \t2\t ", 0, "STRING", null],
    ["nonbreaking-space-padded counter", "\u00a02\u00a0", 0, "STRING", null],
    ["BOM-padded counter", "\ufeff2\ufeff", 0, "STRING", null],
    ["trailing-linefeed counter", "2\n", 0, "STRING", null],
    ["trailing-CRLF counter", "2\r\n", 0, "STRING", null],
    ["trailing-line-separator counter", "2\u2028", 0, "STRING", null],
    ["maximum native i64 counter", BigInt("9223372036854775807"), 0, "INT64", 100],
    ["maximum string i64 counter", "9223372036854775807", 0, "STRING", 100],
    ["maximum integral-decimal i64 counter", "9223372036854775807.0", 0, "STRING", 100],
    ["out-of-range string counter", "9223372036854775808", 0, "STRING", null],
    ["out-of-range integral-decimal counter", "9223372036854775808.0", 0, "STRING", null],
    ["out-of-range padded counter", "0009223372036854775808.000", 0, "STRING", null],
    ["legacy proof / positive alias", BigInt(0), 2, "INT64", null, fixtureSourceMarker(["transport", "retrans"])],
    ["alias-only proof / populated canonical", BigInt(0), 2, "INT64", null,
      fixtureSourceMarker(["transport", "client_tcpi_delta_retrans"], { completeProbability: true })],
  ] as const)("%s remains field-specific across Parquet readers", async (_name, canonical, alias, type, expected, marker = captured) => {
    const bytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1)] },
        { name: "transport", type: "STRING", data: ["tcp"] },
        ...(canonical === undefined ? [] : [{ name: "retrans", type, data: [canonical] }]),
        { name: "client_tcpi_delta_retrans", type: "DOUBLE", data: [alias] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
      ],
    });
    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([]);
    try {
      await lease.ingestFile("alias", "alias.parquet", bytes, undefined, undefined, "request");
      const context = lease.readContext();
      const params = { engine: context, sections: ["transport"] };
      expect(await handleNetworkRequest("/api/network/bundle", params)).toHaveProperty("transport.retrans_rate_pct", expected);
      expect(await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
        await read(context);
      })).toHaveProperty("transport.retrans_rate_pct", expected);
      const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
      await accumulator.add(bytes);
      expect(transportFromRollup({
        rollup: accumulator.finish(), dataFromMs: 0, dataThroughMs: 300_000,
      })).toHaveProperty("retrans_rate_pct", expected);
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it("does not fill partial canonical or legacy coverage from aliases across mixed files and tails", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([]);
    const parts = [];
    try {
      for (const [i, marker] of [
        captured,
        captured,
        fixtureSourceMarker(["transport", "retrans"]),
        fixtureSourceMarker(["transport", "client_tcpi_delta_retrans"], { completeProbability: true }),
      ].entries()) {
        const bytes = parquetWriteBuffer({
          columnData: [
            { name: "timestamp", type: "TIMESTAMP", data: [new Date(i + 1)] },
            { name: "transport", type: "STRING", data: ["tcp"] },
            { name: "retrans", type: "INT64", data: [i === 0 ? BigInt(0) : null] },
            { name: "client_tcpi_delta_retrans", type: "DOUBLE", data: [2] },
            { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
          ],
        });
        await lease.ingestFile(`mixed-${i}`, `mixed-${i}.parquet`, bytes, undefined, undefined, "request");
        const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
        await accumulator.add(bytes);
        parts.push(accumulator.finish());
        const params = { engine: lease.readContext(), sections: ["transport"] };
        expect(await handleNetworkRequest("/api/network/bundle", params))
          .toHaveProperty("transport.retrans_rate_pct", i === 0 ? 0 : null);
        expect(transportFromRollup({
          rollup: mergeRollups(parts), dataFromMs: 0, dataThroughMs: 300_000,
        })).toHaveProperty("retrans_rate_pct", i === 0 ? 0 : null);
      }
    } finally {
      lease.release();
      await engine.reset();
    }
  });
});
