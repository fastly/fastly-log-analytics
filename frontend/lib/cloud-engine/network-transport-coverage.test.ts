// @vitest-environment node
import { describe, expect, it } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { DuckDBAnalyticalEngine, fixtureSourceMarker } from "./dashboard/test-fixtures";
import { decodeRollup, mergeRollups, type RollupResult } from "./dashboard/rollup-query";
import { handleNetworkRequest, handleNetworkRequestChunked } from "./network";
import { NETWORK_SUMMARY_SPEC, transportFromRollup } from "./network-rollup";
import { NETWORK_RESIDUAL } from "./network-residual";

const captured = fixtureSourceMarker(["transport", "retrans"], { completeProbability: true });
const disabled = fixtureSourceMarker(["transport"], { completeProbability: true });
const withProbability = fixtureSourceMarker(["transport", "retrans", "sample_prob"], { completeProbability: true });

async function summary(covered: boolean, retrans = 0, samples: number | null = 2, quic = 0): Promise<RollupResult> {
  const rows = [
    ["dim_totals", "overall", "transport", 2, null],
    ["dim_totals", "proto", "transport", 2, null],
    ["transport", "overall", "", 2, retrans],
    ["transport", "proto", "HTTP/2", 2 - quic, retrans],
    ...(quic ? [["transport", "proto", "HTTP/3", quic, 0]] : []),
    ...(covered ? [
      ["dim_totals", "connection", "transport", 2, null],
      ["transport", "connection", "tcp", 2 - quic, retrans],
      ["dim_totals", "!sampling:unsampled_v2", "ins_source", 0, null],
      ...(quic ? [["transport", "connection", "quic", quic, 0]] : []),
    ] : []),
  ];
  const bytes = parquetWriteBuffer({
    kvMetadata: [{ key: "flp_summary", value: "3" }],
    columnData: [
      { name: "bundle", type: "STRING", data: rows.map((r) => r[0] as string) },
      { name: "bucket", type: "TIMESTAMP", data: rows.map(() => new Date(0)) },
      { name: "field", type: "STRING", data: rows.map((r) => r[1] as string) },
      { name: "value", type: "STRING", data: rows.map((r) => r[2] as string) },
      { name: "requests", type: "INT64", data: rows.map((r) => BigInt(r[3] as number)) },
      { name: "count", type: "INT64", data: rows.map((r) => r[0] !== "transport" || samples == null
        ? null : BigInt(r[1] === "connection" && r[2] === "quic" ? 0 : samples)) },
      { name: "retrans_count", type: "INT64", data: rows.map((r) => r[4] == null ? null : BigInt(r[4] as number)) },
      { name: "truncated", type: "BOOLEAN", data: rows.map(() => false) },
    ],
  });
  return { rollup: (await decodeRollup(bytes, 300_000, NETWORK_SUMMARY_SPEC))!, dataFromMs: 0, dataThroughMs: 300_000 };
}

describe("Network Transport retransmission source coverage", () => {
  it("preserves proven unsampled coverage across many valid log formats", async () => {
    const markers = Array.from({ length: 130 }, (_, i) =>
      `${captured}${captured.endsWith(":") ? "" : ","}custom_${i}`);
    const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
    await accumulator.add(parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: markers.map((_, i) => new Date(i + 1)) },
        { name: "transport", type: "STRING", data: markers.map(() => "tcp") },
        { name: "retrans", type: "INT64", data: markers.map(() => BigInt(0)) },
        { name: "_fla_source_fields_v1", type: "STRING", data: markers },
      ],
    }));
    expect(transportFromRollup({
      rollup: accumulator.finish(), dataFromMs: 0, dataThroughMs: 300_000,
    })).toHaveProperty("retrans_rate_pct", 0);
  });

  it.each([
    ["disabled probability with proof", captured, null, 0],
    ["enabled probability of one", withProbability, 1, 0],
    ["historical sampling ambiguity", fixtureSourceMarker(["transport", "retrans"]), null, null],
    ["enabled but missing probability", withProbability, null, null],
    ["disabled but populated probability", captured, 1, null],
    ["fractional probability", withProbability, 0.3, null],
    ["capped probability", withProbability, 0.003, null],
    ["invalid zero probability", withProbability, 0, null],
    ["invalid probability above one", withProbability, 2, null],
    ["unknown source-marker bits", `${captured.slice(0, 62)}c0${captured.slice(64)}`, null, null],
  ] as const)("%s never invents an unsampled retransmission rate", async (_name, marker, probability, expected) => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS transport VARCHAR");
      await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS sample_prob DOUBLE");
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, transport, retrans, sample_prob, _fla_source_fields_v1)
        VALUES ('sampling', 1700000100000, 'tcp', 0, ?, ?)`, [probability, marker]);
      const params = { engine, sections: ["transport"] };
      expect(await handleNetworkRequest("/api/network/bundle", params)).toHaveProperty("transport.retrans_rate_pct", expected);
      expect(await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
        await read(engine.readContext());
      })).toHaveProperty("transport.retrans_rate_pct", expected);
      const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
      await accumulator.add(parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1)] },
          { name: "transport", type: "STRING", data: ["tcp"] },
          { name: "retrans", type: "INT64", data: [BigInt(0)] },
          { name: "sample_prob", type: "DOUBLE", data: [probability] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
        ],
      }));
      expect(transportFromRollup({
        rollup: accumulator.finish(), dataFromMs: 0, dataThroughMs: 300_000,
      })).toHaveProperty("retrans_rate_pct", expected);
    } finally {
      await engine.reset();
    }
  });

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
        await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS transport VARCHAR");
        if (markers.length) {
          await engine.executeSql(`INSERT INTO requests
            (scoped_key, ts_ms, transport, retrans, _fla_source_fields_v1)
            VALUES ('coverage', 1700000100000, 'tcp', 0, ?), ('coverage', 1700000100001, 'tcp', ?, ?)`,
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
        await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS transport VARCHAR");
        await engine.executeSql(`INSERT INTO requests
          (scoped_key, ts_ms, transport, retrans, _fla_source_fields_v1) VALUES ('coverage', 1700000100000, 'tcp', 0, ?)`,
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

  it("excludes QUIC from a proven unsampled TCP request denominator without treating its null as zero", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS sample_prob DOUBLE");
      await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS transport VARCHAR");
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, proto, transport, retrans, sample_prob, _fla_source_fields_v1)
        VALUES ('mixed', 1700000100000, 'HTTP/2', 'tcp', 2, 1, ?),
               ('mixed', 1700000100001, 'HTTP/3', 'quic', NULL, 1, ?)`, [withProbability, withProbability]);
      const params = { engine, sections: ["transport"] };
      const raw = await handleNetworkRequest("/api/network/bundle", params);
      const chunked = await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
        await read(engine.readContext());
      });
      expect(raw).toHaveProperty("transport.total_requests", 2);
      expect(raw).toHaveProperty("transport.retrans_rate_pct", 100);
      expect(chunked).toHaveProperty("transport.retrans_rate_pct", 100);
      expect(transportFromRollup(await summary(true, 1, 1, 1))).toHaveProperty("retrans_rate_pct", 100);
      expect(transportFromRollup(await summary(true, 0, 0, 2))).toHaveProperty("retrans_rate_pct", null);
      const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
      await accumulator.add(parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1), new Date(2)] },
          { name: "proto", type: "STRING", data: ["HTTP/2", "HTTP/3"] },
          { name: "transport", type: "STRING", data: ["tcp", "quic"] },
          { name: "retrans", type: "INT64", data: [BigInt(2), null] },
          { name: "sample_prob", type: "DOUBLE", data: [1, 1] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [withProbability, withProbability] },
        ],
      }));
      const known = await summary(true, 2);
      expect(transportFromRollup({
        ...known, rollup: mergeRollups([known.rollup, accumulator.finish()]),
      })).toHaveProperty("retrans_rate_pct", 100);
    } finally {
      await engine.reset();
    }
  });

  it.each([
    ["tcp", 0, 0],
    ["tcp", 2, 100],
    ["tcp", null, null],
    ["tcp", -1, null],
    ["tcp", 0.5, null],
    ["tcp", -0.5, null],
    ["tcp", "0.99999999999999999", null],
    ["tcp", "-0.00000000000000001", null],
    ["tcp", "2.000", 100],
    ["tcp", true, null],
    ["tcp", false, null],
    ["quic", null, null],
    ["quic", 2, null],
    [null, 2, null],
    ["", 0, null],
    ["TCP", 0, null],
  ] as const)("requires explicit transport and valid TCP deltas: %s/%s", async (connection, retrans, expected) => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql("ALTER TABLE requests ADD COLUMN IF NOT EXISTS transport VARCHAR");
      const integer = typeof retrans === "number" && Number.isInteger(retrans);
      const type = typeof retrans === "string" ? "VARCHAR" : typeof retrans === "boolean" ? "BOOLEAN" : integer ? "BIGINT" : "DOUBLE";
      await engine.executeSql(`ALTER TABLE requests ADD COLUMN IF NOT EXISTS retrans ${type}`);
      await engine.executeSql(`INSERT INTO requests
        (scoped_key, ts_ms, proto, transport, retrans, _fla_source_fields_v1)
        VALUES ('classification', 1700000100000, 'HTTP/2', ?, ?, ?)`, [connection, retrans, captured]);
      const params = { engine, sections: ["transport"] };
      expect(await handleNetworkRequest("/api/network/bundle", params)).toHaveProperty("transport.retrans_rate_pct", expected);
      expect(await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
        await read(engine.readContext());
      })).toHaveProperty("transport.retrans_rate_pct", expected);
      const accumulator = NETWORK_RESIDUAL.accumulate(0, 300_000);
      const kind = typeof retrans === "string" ? "STRING" : typeof retrans === "boolean" ? "BOOLEAN" : integer ? "INT64" : "DOUBLE";
      await accumulator.add(parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(1)] },
          { name: "transport", type: "STRING", data: [connection] },
          { name: "retrans", type: kind, data: [integer ? BigInt(retrans) : retrans] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [captured] },
        ],
      }));
      expect(transportFromRollup({
        rollup: accumulator.finish(), dataFromMs: 0, dataThroughMs: 300_000,
      })).toHaveProperty("retrans_rate_pct", expected);
    } finally {
      await engine.reset();
    }
  });

  it("reports missing transport without making classification alone count as measurement data", async () => {
    const engine = new DuckDBAnalyticalEngine();
    try {
      for (const [active, missing, hasData] of [
        [["tcp_rtt", "retrans", "ploss", "delivery_rate"], ["transport"], true],
        [["transport"], ["tcp_rtt", "retrans", "ploss", "delivery_rate"], false],
      ] as const) {
        const params = { engine, sections: ["transport"], active_log_field_ids: [...active] };
        const raw = await handleNetworkRequest("/api/network/bundle", params);
        const chunked = await handleNetworkRequestChunked("/api/network/bundle", params, async (read) => {
          await read(engine.readContext());
        });
        const rollup = transportFromRollup(await summary(true), active);
        for (const result of [raw, chunked]) {
          expect(result).toHaveProperty("transport.missing_fields", missing);
          expect(result).toHaveProperty("transport.has_transport_data", hasData);
        }
        expect(rollup).toHaveProperty("missing_fields", missing);
        expect(rollup).toHaveProperty("has_transport_data", hasData);
      }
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
          { name: "retrans", type: "INT64", data: [BigInt(0)] },
          { name: "transport", type: "STRING", data: ["tcp"] },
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
