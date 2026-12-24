// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { parquetMetadata, type SchemaElement } from "hyparquet";
import { parquetWriteBuffer } from "hyparquet-writer";
import { createNodeBackend, DuckDBAnalyticalEngine, FIELD_DUCKDB_TYPES, RUM_ERRORS_COLUMNS, RUM_VITALS_COLUMNS } from "./duckdb";
import { parquetQuerySchema } from "./parquet-projection";
import { fixtureSourceMarker, parquetFixture } from "./test-fixtures";
import { Aggregator } from "./engine";
import { CARD_FIELDS } from "./summaries";
import { CloudBudgetError, MAX_REGISTERED_BYTES } from "./budget";
import { GENERATED_CLOUD_WIRE_SLOTS } from "../../generated/catalogMeta.generated";
import { SourceCoverageError } from "../source-coverage";

describe("bounded complete Parquet bindings", () => {
  it("retains adjacent BIGINT custom values in the resident view and filtered cards", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([{ id: "probe_id", type: "bigint" }]);
    const ts = 1700000000000;
    const ids = ["9007199254740992", "9007199254740993", "9223372036854775807"];
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: ids.map(() => new Date(ts)) },
      { name: "probe_id", type: "INT64", data: ids.map(BigInt) },
    ] });
    try {
      await lease.ingestFile("probe", "probe.parquet", bytes);
      const context = lease.readContext();
      expect(await context.executeSql("SELECT probe_id FROM logs ORDER BY probe_id"))
        .toEqual(ids.map(probe_id => ({ probe_id })));
      const agg = new Aggregator(ts, ts + 1000, ["probe_id"]);
      await engine.queryIntoAggregator(["probe"], ts, ts + 1000, [
        { field: "probe_id", mode: "include", value: "9007199254740993.0" },
      ], agg, { context });
      expect(agg.counts.get("probe_id")).toEqual(new Map([["9007199254740993", 1]]));
    } finally {
      lease.release();
      await engine.reset();
    }
  });

  it("keeps same-shaped request files tied to their own service, including unscoped files", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const leases = [engine.lease([], "first"), engine.lease([], "second"), engine.lease()];
    try {
      for (const [i, lease] of leases.entries()) {
        const bytes = parquetFixture([{ timestamp: 1700000000000, status: 200 + i, cache: "HIT", resp_bytes: 1 }]);
        await lease.ingestFile(`scope-${i}`, "same.parquet", bytes);
      }
      expect(await engine.executeSql("SELECT status, service_id FROM logs ORDER BY status")).toEqual([
        { status: 200, service_id: "first" },
        { status: 201, service_id: "second" },
        { status: 202, service_id: null },
      ]);
    } finally {
      for (const lease of leases) lease.release();
      await engine.reset();
    }
  });

  it("filters real legacy Parquet only when every historical status is present", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const t = 1700000000000;
    const file = (statuses: (number | null)[]) => parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: statuses.map((_, i) => new Date(t + i)) },
      { name: "status", type: "INT32", data: statuses },
    ] });
    const options = { sourceCoverageFields: ["status"] };
    const filters = [{ field: "status", value: "200", mode: "include" as const }];
    const target = () => new Aggregator(t, t + 60_000, ["status"]);
    try {
      const historical = file([200, 500, 200]);
      const agg = target();
      await engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes: historical }, t, t + 60_000, filters, agg, options,
      );
      expect(agg.totalRequests).toBe(2);
      await engine.ingestFile("old", "old.parquet", historical);
      const retained = target();
      await engine.queryIntoAggregator(["old"], t, t + 60_000, filters, retained, options);
      expect(retained.totalRequests).toBe(2);
      const perFile = target();
      await engine.queryParquetPerFile(
        [{ access: { kind: "buffer", bytes: historical }, target: perFile, fromMs: t, toMs: t + 60_000 }],
        filters, options,
      );
      expect(perFile.totalRequests).toBe(2);
      await expect(engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes: file([200, null]) }, t, t + 60_000, filters, target(), options,
      )).rejects.toBeInstanceOf(SourceCoverageError);
      const missingStatus = parquetWriteBuffer({ columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t)] },
      ] });
      await expect(engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes: missingStatus }, t, t + 60_000, filters, target(), options,
      )).rejects.toBeInstanceOf(SourceCoverageError);
      const truncated = parquetWriteBuffer({ columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(t)] },
        { name: "host", type: "STRING", data: [""] },
      ] });
      await expect(engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes: truncated }, t, t + 60_000,
        [{ field: "host", value: "example.com", mode: "exclude" }],
        new Aggregator(t, t + 60_000, ["host"]), { sourceCoverageFields: ["host"] },
      )).rejects.toBeInstanceOf(SourceCoverageError);
      for (const marker of ["00:", "invalid"]) {
        const marked = parquetWriteBuffer({ columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(t)] },
          { name: "status", type: "INT32", data: [200] },
          { name: "_fla_source_fields_v1", type: "STRING", data: [marker] },
        ] });
        await expect(engine.queryParquetIntoAggregator(
          { kind: "buffer", bytes: marked }, t, t + 60_000, filters, target(), options,
        )).rejects.toBeInstanceOf(SourceCoverageError);
      }
    } finally {
      await engine.reset();
    }
  });

  it("checks mixed old and new files over each file's requested time range", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const t = 1700000000000;
    const legacy = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(t), new Date(t + 1000)] },
      { name: "status", type: "INT32", data: [200, null] },
    ] });
    const current = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(t)] },
      { name: "status", type: "INT32", data: [200] },
      { name: "_fla_source_fields_v1", type: "STRING", data: [fixtureSourceMarker(["status"])] },
    ] });
    const filters = [{ field: "status", value: "200", mode: "include" as const }];
    const options = { sourceCoverageFields: ["status"] };
    const target = () => new Aggregator(t, t + 2000, ["status"]);
    const oldTarget = target();
    const newTarget = target();
    try {
      await engine.queryParquetPerFile([
        { access: { kind: "buffer", bytes: legacy }, target: oldTarget, fromMs: t, toMs: t + 1000 },
        { access: { kind: "buffer", bytes: current }, target: newTarget, fromMs: t, toMs: t + 2000 },
      ], filters, options);
      expect([oldTarget.totalRequests, newTarget.totalRequests]).toEqual([1, 1]);
      await expect(engine.queryParquetPerFile([
        { access: { kind: "buffer", bytes: legacy }, target: target(), fromMs: t, toMs: t + 2000 },
        { access: { kind: "buffer", bytes: current }, target: target(), fromMs: t, toMs: t + 2000 },
      ], filters, options)).rejects.toBeInstanceOf(SourceCoverageError);
      const empty = target();
      await engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes: legacy }, t + 3000, t + 4000, filters, empty, options,
      );
      expect(empty.totalRequests).toBe(0);
    } finally {
      await engine.reset();
    }
  });

  it("checks source coverage before applying a selective filter", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const t = 1700000000000;
    const slot = GENERATED_CLOUD_WIRE_SLOTS.country;
    const bits = new Uint8Array(Math.floor(slot / 8) + 1);
    bits[Math.floor(slot / 8)] = 1 << (slot % 8);
    const marker = `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:`;
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(t), new Date(t + 1)] },
      { name: "country", type: "STRING", data: ["US", null] },
      { name: "_fla_source_fields_v1", type: "STRING", data: [marker, null] },
    ] });
    try {
      await expect(engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes }, t, t + 60_000,
        [{ field: "country", value: "US", mode: "include" }],
        new Aggregator(t, t + 60_000, ["country"]),
        { sourceCoverageFields: ["country"] },
      )).rejects.toThrow(/source.*coverage/i);
    } finally {
      await engine.reset();
    }
  });

  it("checks retained and per-file reads while accepting covered empty fields and empty ranges", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const t = 1700000000000;
    const slot = GENERATED_CLOUD_WIRE_SLOTS.country;
    const bits = new Uint8Array(Math.floor(slot / 8) + 1);
    bits[Math.floor(slot / 8)] = 1 << (slot % 8);
    const marker = `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:`;
    const file = (markers: (string | null)[]) => ({ kind: "buffer" as const, bytes: parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: markers.map((_, i) => new Date(t + i)) },
      { name: "country", type: "STRING", data: markers.map(() => null) },
      { name: "_fla_source_fields_v1", type: "STRING", data: markers },
    ] }) });
    const unknown = file([marker, null]);
    const disabledThenEnabled = file(["00:", marker]);
    const covered = file([marker, marker]);
    const options = { sourceCoverageFields: ["country"] };
    const filters = [{ field: "country", value: "US", mode: "exclude" as const }];
    const target = () => new Aggregator(t, t + 60_000, ["country"]);
    try {
      await engine.ingestFile("unknown", "unknown.parquet", unknown.bytes);
      await expect(engine.queryIntoAggregator(["unknown"], t, t + 60_000, filters, target(), options))
        .rejects.toBeInstanceOf(SourceCoverageError);
      await expect(engine.queryParquetPerFile(
        [{ access: unknown, target: target(), fromMs: t, toMs: t + 60_000 }], filters, options,
      )).rejects.toBeInstanceOf(SourceCoverageError);
      await expect(engine.queryParquetPerFile(
        [{ access: disabledThenEnabled, target: target(), fromMs: t, toMs: t + 60_000 }], filters, options,
      )).rejects.toBeInstanceOf(SourceCoverageError);
      await expect(engine.queryParquetPerFile(
        [{ access: covered, target: target(), fromMs: t, toMs: t + 60_000 }], filters, options,
      )).resolves.toBeUndefined();
      await expect(engine.queryIntoAggregator(["unknown"], t + 60_000, t + 120_000, filters, target(), options))
        .resolves.toBeUndefined();
    } finally {
      await engine.reset();
    }
  });

  it("answers the complete filtered range without materializing unused wide columns", async () => {
    const engine = new DuckDBAnalyticalEngine();
    await engine.executeSql("SET memory_limit = '8MB'");
    const rows = 64;
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(1700000000000 + i)) },
        { name: "status", type: "INT32", data: Array.from({ length: rows }, (_, i) => i % 2 ? 500 : 200) },
        ...Object.entries(FIELD_DUCKDB_TYPES).filter(([, type]) => type === "VARCHAR")
          .map(([name]) => ({ name, type: "STRING" as const, data: Array.from({ length: rows }, () => name.repeat(1024)) })),
      ],
    });
    const original = new Uint8Array(bytes).slice();
    for (let i = 0; i < 4; i++) {
      await engine.ingestFile(`wide-${i}`, `wide-${i}.parquet`, bytes);
    }
    expect(await engine.executeSql("SELECT count(*) AS count, count(*) FILTER (WHERE status = 500) AS errors FROM logs"))
      .toEqual([{ count: rows * 4, errors: rows * 2 }]);
    expect(new Uint8Array(bytes)).toEqual(original);
    await engine.reset();
  });

  it("keeps empty datasets typed and rejects a read context after reset", async () => {
    const engine = new DuckDBAnalyticalEngine();
    await engine.ingestFile("one", "one.parquet", parquetFixture([
      { timestamp: 1700000000000, status: 200, cache: "HIT", resp_bytes: 1 },
    ]));
    const read = engine.readContext();
    await engine.reset();
    await expect(read.executeSql("SELECT count(*) FROM logs")).rejects.toThrow(/generation|expired/i);
    await expect(read.getPresentColumns()).rejects.toThrow(/generation|expired/i);
    await expect(engine.queryIntoAggregator([], 0, 1, [], new Aggregator(0, 1), { context: read }))
      .rejects.toThrow(/generation|expired/i);
    expect(await engine.executeSql("SELECT count(*) AS count FROM client_vitals WHERE metric_value > 0"))
      .toEqual([{ count: 0 }]);
    expect(await engine.executeSql("SELECT count(*) AS count FROM logs")).toEqual([{ count: 0 }]);
  });

  it("replaces a file without losing nullable and mixed timestamp/type semantics", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const integer = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "INT64", data: [BigInt(1700000000000)] },
      { name: "status", type: "INT32", data: [201] },
      { name: "ttl", type: "DOUBLE", data: [NaN] },
    ] });
    await engine.ingestFile("one", "one.parquet", integer);
    await engine.ingestFile("two", "two.parquet", parquetFixture([
      { timestamp: 1700000000001, status: 202, cache: "HIT", resp_bytes: 2 },
    ]));
    expect(await engine.executeSql("SELECT status, ts_ms, ttl, cache FROM requests ORDER BY status"))
      .toEqual([
        { status: 201, ts_ms: 1700000000000, ttl: null, cache: null },
        { status: 202, ts_ms: 1700000000001, ttl: null, cache: "HIT" },
      ]);
    await engine.retainFiles({ request: ["two"], vitals: [], errors: [] });
    expect(await engine.executeSql("SELECT status FROM logs")).toEqual([{ status: 202 }]);
    await engine.reset();
  });

  it("quarantines old queued SQL and recreates only on the next request", async () => {
    let factories = 0, disposed = 0;
    let fail = false;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      factories++;
      const backend = await createNodeBackend();
      return {
        ...backend,
        query: async (sql: string, signal?: AbortSignal) => {
          if (fail && sql === "SELECT status FROM requests") {
            fail = false;
            throw new Error("Out of Memory Error: could not allocate block");
          }
          return backend.query(sql, signal);
        },
        dispose: async () => { disposed++; await backend.dispose(); },
      };
    } });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 200, cache: "HIT", resp_bytes: 1 }]);
    await engine.ingestFile("one", "one.parquet", bytes);
    const old = engine.readContext();
    fail = true;
    const results = await Promise.allSettled([
      old.executeSql("SELECT status FROM requests"),
      old.executeSql("SELECT count(*) AS count FROM logs"),
    ]);
    expect(results.map((result) => result.status)).toEqual(["rejected", "rejected"]);
    expect(factories).toBe(1);
    expect(disposed).toBe(0);
    await engine.beginRequest();
    await engine.ingestFile("one", "one.parquet", bytes);
    expect(await engine.executeSql("SELECT status FROM requests")).toEqual([{ status: 200 }]);
    expect(factories).toBe(2);
    expect(disposed).toBe(1);
    await expect(old.getPresentColumns()).rejects.toThrow(/generation|expired/i);
    await engine.reset();
  });

  it("does not poison ordinary SQL errors or replace an unconfirmed old backend", async () => {
    let factories = 0, refuseCleanup = true;
    let fail = false;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      factories++;
      const backend = await createNodeBackend();
      return {
        ...backend,
        query: async (sql: string, signal?: AbortSignal) => {
          if (fail && sql === "SELECT 123 AS value") throw new Error("FATAL Error: database has been invalidated");
          return backend.query(sql, signal);
        },
        dispose: async () => {
          if (refuseCleanup) throw new Error("worker termination unconfirmed");
          await backend.dispose();
        },
      };
    } });
    await expect(engine.executeSql("SELECT missing_column FROM requests")).rejects.toThrow();
    expect(await engine.executeSql("SELECT 1 AS value")).toEqual([{ value: 1 }]);
    fail = true;
    await expect(engine.executeSql("SELECT 123 AS value")).rejects.toThrow(/FATAL/);
    await expect(engine.beginRequest()).rejects.toThrow(/cleanup|termination/i);
    expect(factories).toBe(1);
    await expect(engine.executeSql("SELECT 1 AS value")).rejects.toThrow();
    refuseCleanup = false;
    fail = false;
    await engine.beginRequest();
    expect(await engine.executeSql("SELECT 1 AS value")).toEqual([{ value: 1 }]);
    expect(factories).toBe(2);
    await engine.reset();
  });

  it("does not commit an old registration after reset or release replacement pins", async () => {
    let resume!: () => void, entered!: () => void;
    const waiting = new Promise<void>((resolve) => { resume = resolve; });
    const started = new Promise<void>((resolve) => { entered = resolve; });
    let delay = true;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, registerFileBuffer: async (name: string, buffer: Uint8Array) => {
        if (delay) { entered(); await waiting; }
        await backend.registerFileBuffer(name, buffer);
      } };
    } });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 200, cache: "HIT", resp_bytes: 1 }]);
    const oldLease = engine.lease();
    const pending = oldLease.ingestFile("one", "one.parquet", bytes);
    const rejected = expect(pending).rejects.toThrow(/generation|expired/i);
    await started;
    const reset = engine.reset();
    delay = false;
    resume();
    await rejected;
    await reset;
    const fresh = engine.lease();
    await fresh.ingestFile("one", "one.parquet", bytes);
    oldLease.release();
    await engine.retainFiles({ request: [], vitals: [], errors: [] });
    expect(await fresh.readContext().executeSql("SELECT count(*) AS count FROM requests")).toEqual([{ count: 1 }]);
    fresh.release();
    await engine.reset();
  });

  it("owns registration transfers and keeps the cached compressed bytes reusable", async () => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, registerFileBuffer: async (name, buffer) => {
        const delivered = buffer.slice();
        structuredClone(buffer.buffer, { transfer: [buffer.buffer] });
        await backend.registerFileBuffer(name, delivered);
      } };
    } });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 3 }]);
    const original = new Uint8Array(bytes).slice();
    await engine.ingestFile("service-a:v1", "one.parquet", bytes);
    expect(new Uint8Array(bytes)).toEqual(original);
    await engine.reset();
    await engine.ingestFile("service-b:v2", "one.parquet", bytes);
    expect(await engine.executeSql("SELECT scoped_key, status FROM logs"))
      .toEqual([{ scoped_key: "service-b:v2", status: 201 }]);
    expect(new Uint8Array(bytes)).toEqual(original);
    await engine.reset();
  });

  it("keeps the original publication OOM visible without running unsafe cleanup or replay", async () => {
    let fail = false, drops = 0, factories = 0;
    const oom = new Error("Out of Memory Error: synthetic view publication");
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      factories++;
      const backend = await createNodeBackend();
      return { ...backend,
        query: async (sql, signal) => {
          if (fail && sql.includes("read_parquet") && sql.startsWith("CREATE")) throw oom;
          return backend.query(sql, signal);
        },
        dropFile: async (name) => {
          drops++;
          if (fail) throw new Error("FATAL Error: database has been invalidated");
          await backend.dropFile(name);
        },
      };
    } });
    await engine.prewarm();
    fail = true;
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 3 }]);
    await expect(engine.ingestFile("one", "one.parquet", bytes)).rejects.toBe(oom);
    expect(drops).toBe(0);
    expect(factories).toBe(1);
    expect(() => engine.getFileMeta("one")).toThrow(oom);
    fail = false;
    await engine.beginRequest();
    await engine.ingestFile("one", "one.parquet", bytes);
    expect(await engine.executeSql("SELECT count(*) AS count FROM logs")).toEqual([{ count: 1 }]);
    expect(factories).toBe(2);
    await engine.reset();
  });

  it("retains typed empty custom fields and dataset-specific RUM aliases", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const lease = engine.lease([{ id: "custom_duration", type: "number" }]);
    expect(await lease.readContext().executeSql("SELECT count(*) AS count FROM requests WHERE custom_duration > 0"))
      .toEqual([{ count: 0 }]);
    const vitals = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "STRING", data: ["2023-11-14T22:13:20Z"] },
      { name: "req_id", type: "STRING", data: ["event-a"] },
      { name: "cid", type: "STRING", data: ["client-a"] },
      { name: "metric_rating", type: "STRING", data: ["good"] },
      { name: "metric_value", type: "DOUBLE", data: [NaN] },
      { name: "pathname", type: "STRING", data: ["/home"] },
      { name: "browser", type: "STRING", data: ["Example Browser"] },
    ] });
    const errors = parquetWriteBuffer({ columnData: [
      { name: "ts_ms", type: "INT64", data: [BigInt(1700000000001)] },
      { name: "error_file", type: "STRING", data: ["app.js"] },
      { name: "error_line", type: "INT32", data: [17] },
      { name: "error_col", type: "INT32", data: [4] },
    ] });
    await engine.syncRumFiles([{ key: "vitals", bytes: vitals }], [{ key: "errors", bytes: errors }]);
    expect(await engine.executeSql("SELECT ts_ms, request_event_id, client_id, session_id, rating, metric_value, page_url, browser_name FROM client_vitals"))
      .toEqual([{ ts_ms: 1700000000000, request_event_id: "event-a", client_id: "client-a", session_id: "client-a",
        rating: "good", metric_value: null, page_url: "/home", browser_name: "Example Browser" }]);
    expect(await engine.executeSql("SELECT ts_ms, filename, lineno, colno FROM client_errors"))
      .toEqual([{ ts_ms: 1700000000001, filename: "app.js", lineno: 17, colno: 4 }]);
    expect(await engine.getPresentColumns()).toEqual(new Set());
    lease.release();
    await engine.reset();
  });

  it("reads same-schema files through one view branch while keeping per-file scoped keys", async () => {
    const views: string[] = [];
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: async (sql, signal) => {
        if (sql.startsWith("CREATE OR REPLACE VIEW")) views.push(sql);
        return backend.query(sql, signal);
      } };
    } });
    const files = 300;
    const vitals = Array.from({ length: files }, (_, i) => ({
      key: `rum/vitals-${i}.parquet`,
      bytes: parquetWriteBuffer({ columnData: [
        { name: "ts_ms", type: "INT64", data: [BigInt(1700000000000 + i)] },
        { name: "cid", type: "STRING", data: [`client-${i}`] },
        { name: "metric_name", type: "STRING", data: ["LCP"] },
        { name: "metric_value", type: "DOUBLE", data: [i] },
      ] }),
    }));
    const other = parquetWriteBuffer({ columnData: [
      { name: "ts_ms", type: "INT64", data: [BigInt(1700000001000)] },
      { name: "metric_name", type: "STRING", data: ["CLS"] },
      { name: "metric_value", type: "DOUBLE", data: [0.5] },
    ] });
    const lease = engine.lease();
    for (const file of [...vitals, { key: "rum/other.parquet", bytes: other }])
      await lease.ingestFile(file.key, file.key, file.bytes, undefined, undefined, "vitals", { deferView: true });
    await lease.publishView();
    const view = views.filter((sql) => sql.includes("client_vitals")).at(-1)!;
    expect(view.split("read_parquet(").length - 1).toBe(2);
    expect(await engine.executeSql(
      "SELECT count(*) AS rows, count(DISTINCT scoped_key) AS keys, count(DISTINCT client_id) AS clients FROM client_vitals",
    )).toEqual([{ rows: files + 1, keys: files + 1, clients: files }]);
    expect(await engine.executeSql(
      "SELECT scoped_key, metric_value FROM client_vitals WHERE client_id = 'client-7' OR metric_name = 'CLS' ORDER BY metric_value",
    )).toEqual([
      { scoped_key: "rum/other.parquet", metric_value: 0.5 },
      { scoped_key: "rum/vitals-7.parquet", metric_value: 7 },
    ]);
    lease.release();
    await engine.reset();
  });

  it("refuses a registration over the compressed byte budget with a typed budget error", async () => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createNodeBackend });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 200, cache: "HIT", resp_bytes: 1 }]);
    Object.defineProperty(bytes, "byteLength", { value: MAX_REGISTERED_BYTES + 1 });
    const error = await engine.ingestFile("big", "big.parquet", bytes).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(CloudBudgetError);
    expect((error as CloudBudgetError).detail).toEqual({ unit: "bytes", needed: MAX_REGISTERED_BYTES + 1, limit: MAX_REGISTERED_BYTES });
    expect(engine.hasFile("big")).toBe(false);
    await engine.reset();
  });

  it("does not evict a binding pinned while compressed-budget admission awaits publication", async () => {
    let enter!: () => void, resume!: () => void, delay = false;
    const entered = new Promise<void>((resolve) => { enter = resolve; });
    const waiting = new Promise<void>((resolve) => { resume = resolve; });
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: async (sql, signal) => {
        if (delay && sql.startsWith("CREATE") && !sql.includes("read_parquet")) {
          delay = false;
          enter();
          await waiting;
        }
        return backend.query(sql, signal);
      } };
    } });
    const weighted = (status: number) => {
      const bytes = parquetFixture([{ timestamp: 1700000000000, status, cache: "HIT", resp_bytes: 1 }]);
      Object.defineProperty(bytes, "byteLength", { value: 40 * 1024 * 1024 });
      return bytes;
    };
    await engine.ingestFile("one", "one.parquet", weighted(201));
    const old = engine.readContext();
    delay = true;
    const pending = engine.ingestFile("two", "two.parquet", weighted(202));
    const rejected = expect(pending).rejects.toBeInstanceOf(CloudBudgetError);
    await entered;
    const queued = old.executeSql("SELECT status FROM logs");
    resume();
    await rejected;
    expect(await queued).toEqual([{ status: 201 }]);
    expect(engine.hasFile("one")).toBe(true);
    expect(engine.hasFile("two")).toBe(false);
    await engine.ingestFile("two", "two.parquet", weighted(202));
    expect(await engine.executeSql("SELECT status FROM logs")).toEqual([{ status: 202 }]);
    await expect(old.getPresentColumns()).rejects.toThrow(/expired/i);
    await engine.reset();
  });

  it("rejects old queued cancellation without poisoning a replacement range", async () => {
    let enter!: () => void, resume!: () => void, delay = false;
    const entered = new Promise<void>((resolve) => { enter = resolve; });
    const waiting = new Promise<void>((resolve) => { resume = resolve; });
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: async (sql, signal) => {
        if (delay && sql === "SELECT status FROM logs") {
          enter();
          await waiting;
        }
        return backend.query(sql, signal);
      } };
    } });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 1 }]);
    await engine.ingestFile("one", "one.parquet", bytes);
    const old = engine.readContext();
    delay = true;
    const running = old.executeSql("SELECT status FROM logs");
    const runningRejected = expect(running).rejects.toThrow(/generation|expired/i);
    await entered;
    const controller = new AbortController();
    const queued = old.executeSql("SELECT count(*) FROM logs", [], controller.signal);
    const queuedRejected = expect(queued).rejects.toMatchObject({ name: "AbortError" });
    controller.abort();
    const reset = engine.reset();
    delay = false;
    resume();
    await runningRejected;
    await queuedRejected;
    await reset;
    await engine.ingestFile("one", "one.parquet", bytes);
    expect(await engine.executeSql("SELECT status FROM logs")).toEqual([{ status: 201 }]);
    await engine.reset();
  });

  it("does not start a replacement after the owned backend cleanup deadline", async () => {
    let owned!: Awaited<ReturnType<typeof createNodeBackend>>, factories = 0;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      factories++;
      owned = await createNodeBackend();
      return { ...owned,
        query: async (sql, signal) => {
          if (sql === "SELECT 123") throw new Error("Out of Memory Error: synthetic cleanup timeout");
          return owned.query(sql, signal);
        },
        dispose: () => new Promise<void>(() => {}),
      };
    } });
    await expect(engine.executeSql("SELECT 123")).rejects.toThrow(/Out of Memory/);
    vi.useFakeTimers();
    try {
      const pending = engine.beginRequest();
      const rejected = expect(pending).rejects.toThrow(/cleanup failed.*replacement was not started/);
      await vi.advanceTimersByTimeAsync(2001);
      await rejected;
      expect(factories).toBe(1);
      await expect(engine.prewarm()).rejects.toThrow(/Out of Memory/);
    } finally {
      vi.useRealTimers();
      await owned.dispose();
    }
  });

  it("restores the complete old views before dropping a failed partial publication", async () => {
    let fail = false;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: async (sql, signal) => {
        if (fail && sql.startsWith("CREATE") && sql.includes("read_parquet([")) {
          fail = false;
          await backend.query(sql.split(";")[0], signal);
          throw new Error("Invalid Input Error: synthetic partial view publication");
        }
        return backend.query(sql, signal);
      } };
    } });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 1 }]);
    await engine.ingestFile("one", "one.parquet", bytes);
    fail = true;
    await expect(engine.ingestFile("two", "two.parquet", bytes)).rejects.toThrow(/partial view publication/);
    expect(await engine.executeSql("SELECT count(*) AS count FROM logs")).toEqual([{ count: 1 }]);
    expect(engine.hasFile("one")).toBe(true);
    expect(engine.hasFile("two")).toBe(false);
    await engine.reset();
  });

  it("quarantines a refused selective-file cleanup before reusing the backend", async () => {
    let fail = false, factories = 0, disposals = 0;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      factories++;
      const backend = await createNodeBackend();
      return { ...backend,
        dropFile: async (name) => {
          if (fail) throw new Error("Invalid Input Error: synthetic drop refusal");
          await backend.dropFile(name);
        },
        dispose: async () => { disposals++; await backend.dispose(); },
      };
    } });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 1 }]);
    await engine.prewarm();
    fail = true;
    await expect(engine.queryParquetIntoAggregator(
      { kind: "buffer", bytes }, 0, 1700000000001, [], new Aggregator(0, 1700000000001, ["status"]),
    )).rejects.toThrow(/drop refusal/);
    expect(() => engine.getCustomColumnTypes()).toThrow(/cleanup/i);
    expect(factories).toBe(1);
    await engine.beginRequest();
    fail = false;
    await engine.ingestFile("one", "one.parquet", bytes);
    expect(await engine.executeSql("SELECT count(*) AS count FROM logs")).toEqual([{ count: 1 }]);
    expect(factories).toBe(2);
    expect(disposals).toBe(1);
    await engine.reset();
  });

  it("answers several selective files in one pass per Parquet schema, as file by file would", async () => {
    let queries = 0;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: (sql, signal) => { queries++; return backend.query(sql, signal); } };
    } });
    const t = 1700000000000;
    const rows = (i: number) => [
      { timestamp: t + i, status: 200, cache: "HIT", resp_bytes: i, country: "US", edge: i % 2 === 0 },
      { timestamp: t + i + 1, status: 500, cache: "MISS", resp_bytes: 1, country: "DE", edge: true },
      { timestamp: t + i + 2, status: 200, cache: "MISS", resp_bytes: 3, country: `C${i}`, edge: false },
    ];
    const same = [0, 1, 2].map((i) => ({ kind: "buffer" as const, bytes: parquetFixture(rows(i)) }));
    const mixed = [
      ...same,
      { kind: "buffer" as const, bytes: parquetFixture(rows(3), ["edge"]) },
      { kind: "buffer" as const, bytes: parquetWriteBuffer({ columnData: [
        { name: "timestamp", type: "INT64", data: [BigInt(t + 4), BigInt(t + 5)] },
        { name: "status", type: "INT32", data: [200, 200] },
        { name: "country", type: "STRING", data: ["FR", "FR"] },
      ] }) },
    ];
    const filters = [{ mode: "include" as const, field: "status", value: "200" }];
    const fields = ["status", "country", "cache"];
    const options = { edgeOnly: true, topK: null, allValuesFields: [] };
    await engine.prewarm();

    const oneByOne = new Aggregator(t, t + 60_000, fields);
    for (const file of mixed) {
      await engine.queryParquetIntoAggregator(file, t, t + 60_000, filters, oneByOne, options);
    }
    const together = new Aggregator(t, t + 60_000, fields);
    await engine.queryParquetIntoAggregator(mixed, t, t + 60_000, filters, together, options);
    expect(together.result()).toEqual(oneByOne.result());
    expect(together.result().totalRequests).toBe(6);

    queries = 0;
    await engine.queryParquetIntoAggregator(same, t, t + 60_000, filters, new Aggregator(t, t + 60_000, fields), options);
    expect(queries).toBeLessThan(same.length * 2);
    await engine.reset();
  });

  it("reads each card group's columns once for its statistics and values", async () => {
    const statements: string[] = [];
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: (sql, signal) => { statements.push(sql); return backend.query(sql, signal); } };
    } });
    const t = 1700000000000;
    const rows = Array.from({ length: 40 }, (_, i) => ({
      timestamp: t + i * 1000,
      status: i % 4 === 0 ? 404 : 200,
      cache: i % 3 === 0 ? "MISS" : "HIT",
      resp_bytes: i,
      host: i % 5 === 0 ? null : `h${i % 2}`,
      country: i % 7 === 0 ? null : `C${i % 3}`,
      edge: i % 2 === 0,
      ttl: i % 6,
      age: i % 5 === 0 ? -0 : 2,
    }));
    const fields = ["status", "cache", "host", "country", "edge", "ttl", "age"];
    const filters = [{ mode: "include" as const, field: "status", value: "200" }];
    await engine.prewarm();
    const aggregator = new Aggregator(t, t + 60_000, fields);
    statements.length = 0;
    await engine.queryParquetIntoAggregator(
      { kind: "buffer", bytes: parquetFixture(rows) }, t, t + 60_000, filters, aggregator,
      { edgeOnly: false, topK: null },
    );
    // The backend's first raw read turns on the footer cache once; then DESCRIBE,
    // the minute buckets, and one statement per group of six cards.
    expect(statements[0]).toBe("SET parquet_metadata_cache = true");
    expect(statements).toHaveLength(3 + Math.ceil(fields.length / 6));

    const kept = rows.filter((row) => row.status === 200);
    const result = aggregator.result();
    expect(result.totalRequests).toBe(kept.length);
    for (const field of fields) {
      const counts = new Map<unknown, number>();
      for (const row of kept) {
        const raw = row[field as keyof typeof row];
        const value = Object.is(raw, -0) ? 0 : raw;
        if (value !== null) counts.set(value, (counts.get(value) ?? 0) + 1);
      }
      const card = result.cards[field];
      expect(card.total, field).toBe(kept.filter((row) => row[field as keyof typeof row] !== null).length);
      expect(card.distinct, field).toBe(counts.size);
      expect(new Map(card.top.map(({ value, count }) => [value, count])), field).toEqual(counts);
      expect(card.approximate, field).toBeFalsy();
    }

    const target = new Aggregator(t, t + 60_000, fields);
    statements.length = 0;
    await engine.queryParquetPerFile(
      [{ access: { kind: "buffer", bytes: parquetFixture(rows) }, target, fromMs: t, toMs: t + 60_000 }],
      filters,
      { edgeOnly: false, topK: null },
    );
    expect(statements).toHaveLength(2 + Math.ceil(fields.length / 6));
    expect(target.result()).toEqual(result);
    await engine.reset();
  });

  it("parses each registered file's footer once for all of a read's statements", async () => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createNodeBackend });
    await engine.prewarm();
    // The cache is a Parquet extension setting; starting the engine must not load
    // the extension, which jsdom can't and a browser would fetch for nothing.
    const parquetLoaded = async () => (await engine.executeSql<{ loaded: boolean }>(
      "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'parquet'",
    ))[0]?.loaded;
    expect(await parquetLoaded()).toBe(false);
    const t = 1700000000000;
    await engine.queryParquetIntoAggregator(
      { kind: "buffer", bytes: parquetFixture([{ timestamp: t, status: 200, cache: "HIT", resp_bytes: 1 }]) },
      t, t + 60_000, [], new Aggregator(t, t + 60_000, ["status"]), { edgeOnly: false, topK: null },
    );
    const [setting] = await engine.executeSql<{ on: boolean }>(
      "SELECT current_setting('parquet_metadata_cache') AS on",
    );
    expect(setting.on).toBe(true);
    await engine.reset();
  });

  it("takes each file's schema from its footer instead of describing it, with the same results", async () => {
    const statements: string[] = [];
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: (sql, signal) => { statements.push(sql); return backend.query(sql, signal); } };
    } });
    const t = 1700000000000;
    const liveLike = (offset: number, withEdge = true) => {
      const rows = Array.from({ length: 30 }, (_, i) => ({
        timestamp: new Date(t + (offset + i) * 1000),
        status: i % 4 === 0 ? 503 : 200,
        cache: i % 3 === 0 ? "MISS" : "HIT",
        resp_bytes: BigInt(i),
        host: i % 5 === 0 ? null : `h${(i + offset) % 3}`,
        edge: i % 2 === 0,
      }));
      const columns = [
        ["timestamp", { type: "INT64", logical_type: { type: "TIMESTAMP", isAdjustedToUTC: true, unit: "MILLIS" } }],
        ["status", { type: "INT32" }],
        ["cache", { type: "BYTE_ARRAY", logical_type: { type: "STRING" } }],
        ["resp_bytes", { type: "INT64" }],
        ["host", { type: "BYTE_ARRAY", logical_type: { type: "STRING" } }],
        ...(withEdge ? [["edge", { type: "BOOLEAN" }]] : []),
      ] as [keyof (typeof rows)[number], object][];
      const bytes = parquetWriteBuffer({
        schema: [
          { name: "root", num_children: columns.length },
          ...columns.map(([name, type]) => ({ name, repetition_type: "OPTIONAL", ...type })),
        ] as SchemaElement[],
        columnData: columns.map(([name]) => ({ name, data: rows.map((row) => row[name]) })),
      });
      return { bytes, schema: parquetQuerySchema(parquetMetadata(bytes).schema)! };
    };
    const files = [liveLike(0), liveLike(30), liveLike(60, false)];
    expect(files.every((file) => file.schema)).toBe(true);
    const fields = ["status", "cache", "host"];
    const filters = [{ mode: "include" as const, field: "status", value: "200" }];
    const options = { edgeOnly: true, topK: null };
    const described = (sql: string) => /DESCRIBE|parquet_schema/i.test(sql);
    await engine.prewarm();

    const single = async (schema?: typeof files[number]["schema"]) => {
      const aggregator = new Aggregator(t, t + 120_000, fields);
      statements.length = 0;
      await engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes: files[0].bytes, schema }, t, t + 120_000, filters, aggregator, options,
      );
      return { result: aggregator.result(), statements: [...statements] };
    };
    const describedSingle = await single();
    const footerSingle = await single(files[0].schema);
    expect(describedSingle.statements.filter(described)).toHaveLength(1);
    expect(footerSingle.statements.filter(described)).toEqual([]);
    expect(footerSingle.statements).toHaveLength(1 + Math.ceil(fields.length / 6));
    expect(footerSingle.result).toEqual(describedSingle.result);
    expect(footerSingle.result.totalRequests).toBe(7);

    const perFile = async (withSchema: boolean) => {
      const targets = files.map(() => new Aggregator(t, t + 120_000, fields));
      statements.length = 0;
      await engine.queryParquetPerFile(
        files.map((file, i) => ({
          access: { kind: "buffer" as const, bytes: file.bytes, ...(withSchema ? { schema: file.schema } : {}) },
          target: targets[i], fromMs: t, toMs: t + 120_000,
        })),
        filters,
        options,
      );
      return { results: targets.map((target) => target.result()), statements: [...statements] };
    };
    const describedFiles = await perFile(false);
    const footerFiles = await perFile(true);
    expect(describedFiles.statements.filter(described)).toHaveLength(3);
    expect(footerFiles.statements.filter(described)).toEqual([]);
    expect(footerFiles.statements.length).toBe(describedFiles.statements.length - 3);
    expect(footerFiles.results).toEqual(describedFiles.results);
    expect(footerFiles.results.map((result) => result.totalRequests)).toEqual([7, 7, 22]);
    await engine.reset();
  });

  it("keeps a raw card with empty-string values exact", async () => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createNodeBackend });
    const t = 1700000000000;
    const rows = (offset: number) => Array.from({ length: 12 }, (_, i) => ({
      timestamp: t + (offset + i) * 1000,
      status: 200,
      cache: "HIT",
      resp_bytes: i,
      host: i % 3 === 0 ? "" : `h${i % 2}`,
    }));
    const expectExact = (result: ReturnType<Aggregator["result"]>, kept: ReturnType<typeof rows>) => {
      const counts = new Map<string, number>();
      for (const { host } of kept) if (host !== "") counts.set(host, (counts.get(host) ?? 0) + 1);
      const card = result.cards.host;
      expect(card.approximate).toBeFalsy();
      expect(card.distinct).toBe(counts.size);
      expect(new Map(card.top.map(({ value, count }) => [value, count]))).toEqual(counts);
    };
    const options = { edgeOnly: false, topK: null };
    const aggregator = new Aggregator(t, t + 60_000, ["host"]);
    await engine.queryParquetIntoAggregator(
      { kind: "buffer", bytes: parquetFixture(rows(0)) }, t, t + 60_000, [], aggregator, options,
    );
    expectExact(aggregator.result(), rows(0));

    const targets = [0, 20].map(() => new Aggregator(t, t + 60_000, ["host"]));
    await engine.queryParquetPerFile(
      [0, 20].map((offset, i) => ({
        access: { kind: "buffer" as const, bytes: parquetFixture(rows(offset)) },
        target: targets[i], fromMs: t, toMs: t + 60_000,
      })),
      [],
      options,
    );
    expectExact(targets[0].result(), rows(0));
    expectExact(targets[1].result(), rows(20));
    await engine.reset();
  });

  it("answers several files in one pass per schema with a separate result for each", async () => {
    let queries = 0;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: (sql, signal) => { queries++; return backend.query(sql, signal); } };
    } });
    const t = 1700000000000;
    const rows = (i: number) => [
      { timestamp: t + i * 60_000, status: 200, cache: "HIT", resp_bytes: i, country: "US", edge: i % 2 === 0 },
      { timestamp: t + i * 60_000 + 1, status: 500, cache: "MISS", resp_bytes: 1, country: "DE", edge: true },
      { timestamp: t + i * 60_000 + 2, status: 200, cache: "MISS", resp_bytes: 3, country: `C${i}`, edge: false },
    ];
    const files = [
      ...[0, 1, 2].map((i) => ({ kind: "buffer" as const, bytes: parquetFixture(rows(i)) })),
      { kind: "buffer" as const, bytes: parquetFixture(rows(3), ["edge"]) },
      { kind: "buffer" as const, bytes: parquetFixture([{ timestamp: t, status: 404, cache: "HIT", resp_bytes: 1 }]) },
    ];
    const filters = [{ mode: "include" as const, field: "status", value: "200" }];
    const fields = ["status", "country", "cache"];
    const options = { edgeOnly: true, topK: null, allValuesFields: [] };
    const bounds = (i: number) => (i === 2 ? [t + 120_001, t + 180_000] : [-Infinity, Infinity]);
    await engine.prewarm();

    const expected = [];
    for (const [i, file] of files.entries()) {
      const [from, to] = bounds(i);
      const one = new Aggregator(from, to, fields);
      await engine.queryParquetIntoAggregator(file, from, to, filters, one, options);
      expected.push(one.result());
    }
    const targets = files.map(() => new Aggregator(-Infinity, Infinity, fields));
    queries = 0;
    await engine.queryParquetPerFile(
      files.map((access, i) => ({ access, target: targets[i], fromMs: bounds(i)[0], toMs: bounds(i)[1] })),
      filters,
      options,
    );
    expect(targets.map((target) => target.result())).toEqual(expected);
    expect(expected.map((result) => result.totalRequests)).toEqual([1, 0, 0, 2, 0]);
    expect(queries).toBeLessThan(files.length * 3);
    await engine.reset();
  });

  it("splits the per-file values pass so no batch returns more than the browser result budget", async () => {
    const valueRows: number[] = [];
    const engine = new DuckDBAnalyticalEngine({
      valuesBudget: { rows: 6, bytes: 1024 * 1024 },
      backendFactory: async () => {
        const backend = await createNodeBackend();
        return { ...backend, query: async (sql, signal) => {
          const table = await backend.query(sql, signal);
          if (sql.includes(" AS cnt ")) valueRows.push(table.numRows);
          return table;
        } };
      },
    });
    const t = 1700000000000;
    const files = [0, 1, 2, 3].map((i) => ({
      kind: "buffer" as const,
      bytes: parquetFixture([
        { timestamp: t + i, status: 200, cache: "HIT", resp_bytes: 1, country: `A${i}` },
        { timestamp: t + i + 1, status: 404, cache: "MISS", resp_bytes: 2, country: `B${i}` },
      ]),
    }));
    const fields = ["status", "country", "cache"];
    await engine.prewarm();
    const expected = [];
    for (const file of files) {
      const one = new Aggregator(-Infinity, Infinity, fields);
      await engine.queryParquetIntoAggregator(file, -Infinity, Infinity, [], one, { topK: null });
      expected.push(one.result());
    }
    const targets = files.map(() => new Aggregator(-Infinity, Infinity, fields));
    valueRows.length = 0;
    await engine.queryParquetPerFile(
      files.map((access, i) => ({ access, target: targets[i], fromMs: -Infinity, toMs: Infinity })),
      [],
      { topK: null },
    );
    expect(targets.map((target) => target.result())).toEqual(expected);
    expect(valueRows.length).toBeGreaterThan(1);
    expect(Math.max(...valueRows)).toBeLessThanOrEqual(6);
    await engine.reset();
  });

  it("identifies every RUM row without holding all of them in memory for each query", async () => {
    // A month of beacons ran the browser out of its 256 MB on a bare min and max of their times.
    const engine = new DuckDBAnalyticalEngine();
    const t = 1700000000000, files = 4, rows = 100_000;
    const vitals = Array.from({ length: files }, (_, n) => ({
      key: `rum/vitals-${n}.parquet`,
      bytes: parquetWriteBuffer({ codec: "SNAPPY", columnData: [
        { name: "ts_ms", type: "INT64", data: Array.from({ length: rows }, (_, i) => BigInt(t + n * rows + i)) },
        { name: "metric_name", type: "STRING", data: Array.from({ length: rows }, (_, i) => (i % 4 ? "LCP" : "ttlb")) },
        { name: "metric_value", type: "DOUBLE", data: Array.from({ length: rows }, (_, i) => i) },
      ] }),
    }));
    try {
      await engine.syncRumFiles(vitals, []);
      await engine.executeSql("SET memory_limit = '16MB'");
      expect(await engine.executeSql("SELECT min(ts_ms) AS first, max(ts_ms) AS last FROM client_vitals WHERE metric_name = 'ttlb'"))
        .toEqual([{ first: t, last: t + files * rows - 4 }]);
      expect(await engine.executeSql("SELECT count(*) AS n FROM client_vitals WHERE event_id = 'rum/vitals-2.parquet:7' AND metric_value = 6"))
        .toEqual([{ n: 1 }]);
      await engine.executeSql("SET memory_limit = '256MB'");
      expect(await engine.executeSql("SELECT count(DISTINCT event_id) AS n FROM client_vitals")).toEqual([{ n: files * rows }]);
    } finally {
      await engine.reset();
    }
  }, 60_000);

  it("aggregates every dashboard card of a hot raw hour within a fraction of the engine memory limit", async () => {
    // A load-test burst: one hour compact with ~265k rows whose ttl and age are
    // nearly unique per row ran the browser out of its 256 MB. Holding one hash
    // table per card in a single statement costs ~128 MB before any data.
    const engine = new DuckDBAnalyticalEngine();
    const t = 1700000000000;
    const rows = 60_000;
    const fields = CARD_FIELDS.filter((field) => field in FIELD_DUCKDB_TYPES);
    const column = (name: string, type: string) => {
      const at = (i: number) =>
        ["asn", "metro", "vcl_generation", "waf_resp"].includes(name) ? i
          : ["url", "digest"].includes(name) ? i % 1500
            : i % 7;
      if (type === "DOUBLE") return { name, type: "DOUBLE" as const, data: Array.from({ length: rows }, (_, i) => at(i) + 0.5) };
      if (type === "BIGINT") return { name, type: "INT64" as const, data: Array.from({ length: rows }, (_, i) => BigInt(at(i))) };
      if (type === "BOOLEAN") return { name, type: "BOOLEAN" as const, data: Array.from({ length: rows }, (_, i) => at(i) % 2 === 0) };
      return { name, type: "STRING" as const, data: Array.from({ length: rows }, (_, i) => `${name}-${at(i)}`) };
    };
    const bytes = parquetWriteBuffer({
      codec: "SNAPPY",
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(t + i)) },
        { name: "resp_bytes", type: "INT64", data: Array.from({ length: rows }, () => BigInt(100)) },
        ...fields.map((field) => column(field, FIELD_DUCKDB_TYPES[field])),
      ],
    });
    await engine.executeSql("SET memory_limit = '64MB'");
    try {
      const whole = new Aggregator(t, t + 3_600_000, fields);
      await engine.queryParquetIntoAggregator(
        { kind: "buffer", bytes }, t, t + 3_600_000, [], whole, { topK: null, allValuesFields: ["country"] },
      );
      const perFile = new Aggregator(-Infinity, Infinity, fields);
      await engine.queryParquetPerFile(
        [{ access: { kind: "buffer", bytes }, target: perFile, fromMs: -Infinity, toMs: Infinity }], [], { topK: null },
      );
      for (const result of [whole.result(), perFile.result()]) {
        expect(result.totalRequests).toBe(rows);
        expect(result.cards.asn).toMatchObject({ total: rows, approximate: true });
        expect(result.cards.url).toMatchObject({ total: rows, distinct: 1500 });
        expect(result.cards.url.approximate).toBeFalsy();
        expect(result.cards.country.top[0]).toEqual({ value: "country-0", count: Math.ceil(rows / 7) });
      }
    } finally {
      await engine.reset();
    }
  }, 90_000);

  it("answers a per-file batch of many small window files within a fraction of the engine memory limit", async () => {
    // A filtered 24h view batches up to 16 fresh window files into one per-file
    // pass. A scan per file inlined into every card branch, and one values
    // statement windowing every card per file, ran the browser's 256 MB out of
    // memory on a demo batch of 16 files of a few hundred rows each.
    const engine = new DuckDBAnalyticalEngine();
    const t = 1700000000000;
    const fields = CARD_FIELDS.filter((field) => field in FIELD_DUCKDB_TYPES);
    const file = (n: number) => {
      const rows = 20;
      const at = (i: number) => n * 100 + i;
      return parquetWriteBuffer({
        codec: "SNAPPY",
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rows }, (_, i) => new Date(t + at(i))) },
          { name: "resp_bytes", type: "INT64", data: Array.from({ length: rows }, () => BigInt(100)) },
          ...fields.map((name) => {
            const type = FIELD_DUCKDB_TYPES[name];
            if (name === "status") return { name, type: "INT64" as const, data: Array.from({ length: rows }, (_, i) => BigInt(i % 4 === 0 ? 404 : 200)) };
            if (type === "DOUBLE") return { name, type: "DOUBLE" as const, data: Array.from({ length: rows }, (_, i) => at(i) + 0.5) };
            if (type === "BIGINT") return { name, type: "INT64" as const, data: Array.from({ length: rows }, (_, i) => BigInt(at(i))) };
            if (type === "BOOLEAN") return { name, type: "BOOLEAN" as const, data: Array.from({ length: rows }, (_, i) => i % 2 === 0) };
            return { name, type: "STRING" as const, data: Array.from({ length: rows }, (_, i) => `${name}-${i % 3}`) };
          }),
        ],
      });
    };
    const files = Array.from({ length: 16 }, (_, n) => file(n));
    const filters = [{ mode: "include" as const, field: "status", value: "200" }];
    await engine.executeSql("SET memory_limit = '64MB'");
    try {
      const targets = files.map(() => new Aggregator(-Infinity, Infinity, fields));
      await engine.queryParquetPerFile(
        files.map((bytes, n) => ({
          access: { kind: "buffer" as const, bytes },
          target: targets[n],
          fromMs: n === 0 ? t + 10 : -Infinity,
          toMs: Infinity,
        })),
        filters,
        { topK: null },
      );
      expect(targets.map((target) => target.result().totalRequests)).toEqual([8, ...Array(15).fill(15)]);
      expect(targets[3].result().cards.method).toMatchObject({ total: 15, distinct: 3 });
      expect(targets[3].result().cards.method.top).toHaveLength(3);
      expect(targets[3].result().cards.asn).toMatchObject({ total: 15, distinct: 15 });
    } finally {
      await engine.reset();
    }
  }, 120_000);

  it("retains the query error when selective-file cleanup also fails", async () => {
    let fail = false, queryFailures = 0;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend,
        query: async (sql, signal) => {
          if (fail && !sql.startsWith("DESCRIBE") && sql.includes("selective_")) {
            queryFailures++;
            throw new Error("Invalid Input Error: synthetic query failure");
          }
          return backend.query(sql, signal);
        },
        dropFile: async (name) => {
          if (fail) throw new Error("synthetic drop refusal");
          await backend.dropFile(name);
        },
      };
    } });
    await engine.prewarm();
    fail = true;
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 1 }]);
    await expect(engine.queryParquetIntoAggregator(
      { kind: "buffer", bytes }, 0, 1700000000001, [], new Aggregator(0, 1700000000001, ["status"]),
    )).rejects.toThrow(/query failure.*drop refusal/);
    expect(queryFailures).toBe(1);
    fail = false;
    await engine.beginRequest();
  });

  it("holds RUM bindings through the same scoped lease and fences released reads", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 1 }]);
    await engine.syncRumFiles([{ key: "vitals", bytes }]);
    const lease = engine.lease();
    expect(lease.getFileMeta("vitals", "vitals")).toBeDefined();
    const read = lease.readContext();
    await engine.retainFiles({ request: [], vitals: [], errors: [] });
    expect(await read.executeSql("SELECT count(*) AS count FROM client_vitals")).toEqual([{ count: 1 }]);
    lease.release();
    await expect(read.executeSql("SELECT count(*) FROM client_vitals")).rejects.toThrow(/expired/i);
    await engine.reset();
  });

  it("isolates selected service files and custom schemas while both leases remain live", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const first = engine.lease([{ id: "custom_duration", type: "number" }]);
    await first.ingestFile("service-a:v1", "one.parquet", parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000000000)] },
      { name: "custom_duration", type: "DOUBLE", data: [3.5] },
    ] }));
    const firstRead = first.readContext();
    const second = engine.lease();
    await second.ingestFile("service-b:v2", "two.parquet", parquetFixture([
      { timestamp: 1700000000000, status: 202, cache: "HIT", resp_bytes: 1 },
    ]));
    const secondRead = second.readContext();
    expect(secondRead.getCustomColumnTypes().has("custom_duration")).toBe(false);
    await expect(secondRead.executeSql("SELECT custom_duration FROM logs")).rejects.toThrow(/column/i);
    expect(await secondRead.executeSql("SELECT scoped_key, status FROM logs"))
      .toEqual([{ scoped_key: "service-b:v2", status: 202 }]);
    expect(await firstRead.executeSql("SELECT custom_duration FROM logs")).toEqual([{ custom_duration: 3.5 }]);
    first.release();
    second.release();
    await engine.reset();
  });

  it("publishes a lease's deferred files with one view rebuild instead of one per file", async () => {
    let views = 0;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: async (sql, signal) => {
        if (sql.startsWith("CREATE OR REPLACE VIEW") && sql.includes("read_parquet")) views++;
        return backend.query(sql, signal);
      } };
    } });
    const lease = engine.lease();
    for (let i = 0; i < 20; i++) {
      await lease.ingestFile(`f${i}`, `f${i}.parquet`, parquetFixture([
        { timestamp: 1700000000000 + i, status: 200 + i, cache: "HIT", resp_bytes: 1 },
      ]), undefined, undefined, "request", { deferView: true });
    }
    expect(views).toBe(0);
    await lease.publishView();
    expect(views).toBe(1);
    const read = lease.readContext();
    expect(await read.executeSql("SELECT count(*) AS count, count(DISTINCT status) AS statuses FROM logs"))
      .toEqual([{ count: 20, statuses: 20 }]);
    expect(views).toBe(1);
    lease.release();
    await engine.reset();
  });

  it("retires a deferred batch whose view publication fails and keeps earlier files readable", async () => {
    let fail = false;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: async () => {
      const backend = await createNodeBackend();
      return { ...backend, query: async (sql, signal) => {
        if (fail && sql.startsWith("CREATE") && sql.includes("read_parquet([")) {
          fail = false;
          throw new Error("Invalid Input Error: synthetic batch view publication");
        }
        return backend.query(sql, signal);
      } };
    } });
    const bytes = parquetFixture([{ timestamp: 1700000000000, status: 201, cache: "HIT", resp_bytes: 1 }]);
    await engine.ingestFile("one", "one.parquet", bytes);
    const lease = engine.lease();
    await lease.ingestFile("two", "two.parquet", bytes, undefined, undefined, "request", { deferView: true });
    await lease.ingestFile("three", "three.parquet", bytes, undefined, undefined, "request", { deferView: true });
    fail = true;
    await expect(lease.publishView()).rejects.toThrow(/batch view publication/);
    lease.release();
    expect(engine.hasFile("two")).toBe(false);
    expect(engine.hasFile("three")).toBe(false);
    expect(await engine.executeSql("SELECT count(*) AS count FROM logs")).toEqual([{ count: 1 }]);
    await engine.reset();
  });

  it("does not mistake SQL input quoted in an ordinary error for a fatal database error", async () => {
    const engine = new DuckDBAnalyticalEngine();
    await expect(engine.executeSql("SELECT CAST('Out of Memory Error: user input' AS INTEGER)"))
      .rejects.toThrow(/Conversion Error/);
    expect(await engine.executeSql("SELECT 1 AS value")).toEqual([{ value: 1 }]);
    await engine.reset();
  });

  it("exposes sample_prob, trace_id, span_id, edge_sid, and rum_trace_id aliases across request and RUM schemas", async () => {
    expect(FIELD_DUCKDB_TYPES).toMatchObject({
      sample_prob: "DOUBLE",
      trace_id: "VARCHAR",
      span_id: "VARCHAR",
    });
    expect(RUM_VITALS_COLUMNS).toMatchObject({
      trace_id: "VARCHAR",
      edge_sid: "VARCHAR",
    });
    expect(RUM_ERRORS_COLUMNS).toMatchObject({
      trace_id: "VARCHAR",
      edge_sid: "VARCHAR",
    });

    const engine = new DuckDBAnalyticalEngine();
    const vitals = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "STRING", data: ["2023-11-14T22:13:20Z"] },
      { name: "req_id", type: "STRING", data: ["req-trace-1"] },
      { name: "rum_trace_id", type: "STRING", data: ["trace-abc-123"] },
      { name: "edge_sid", type: "STRING", data: ["esid-1"] },
      { name: "metric_name", type: "STRING", data: ["LCP"] },
      { name: "metric_value", type: "DOUBLE", data: [1400] },
      { name: "metric_rating", type: "STRING", data: ["good"] },
    ] });
    const errors = parquetWriteBuffer({ columnData: [
      { name: "ts_ms", type: "INT64", data: [BigInt(1700000000001)] },
      { name: "req_id", type: "STRING", data: ["req-trace-1"] },
      { name: "rum_trace_id", type: "STRING", data: ["trace-abc-123"] },
      { name: "edge_sid", type: "STRING", data: ["esid-1"] },
      { name: "error_message", type: "STRING", data: ["boom"] },
    ] });
    await engine.syncRumFiles([{ key: "vitals-trace", bytes: vitals }], [{ key: "errors-trace", bytes: errors }]);
    expect(await engine.executeSql("SELECT req_id, trace_id, edge_sid, rating FROM client_vitals"))
      .toEqual([{ req_id: "req-trace-1", trace_id: "trace-abc-123", edge_sid: "esid-1", rating: "good" }]);
    expect(await engine.executeSql("SELECT req_id, trace_id, edge_sid, error_message FROM client_errors"))
      .toEqual([{ req_id: "req-trace-1", trace_id: "trace-abc-123", edge_sid: "esid-1", error_message: "boom" }]);
    await engine.reset();
  });

  it("aliases requests.client_ip to ip when Parquet has ip without client_ip", async () => {
    const engine = new DuckDBAnalyticalEngine();
    const bytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000000000), new Date(1700000000001)] },
        { name: "status", type: "INT32", data: [200, 500] },
        { name: "ip", type: "STRING", data: ["203.0.113.42", "198.51.100.7"] },
      ],
    });
    await engine.ingestFile("ip-only", "ip-only.parquet", bytes);
    expect(
      await engine.executeSql("SELECT status, ip, client_ip FROM requests WHERE client_ip = '203.0.113.42'"),
    ).toEqual([{ status: 200, ip: "203.0.113.42", client_ip: "203.0.113.42" }]);
    await engine.reset();
  });

  it("evictUnpinned / dropReleased immediately drops released buffers while preserving pinned leases", async () => {
    const dropped: string[] = [];
    const engine = new DuckDBAnalyticalEngine({
      backendFactory: async () => {
        const backend = await createNodeBackend();
        return {
          ...backend,
          dropFile: async (name) => {
            dropped.push(name);
            await backend.dropFile(name);
          },
        };
      },
    });
    const weighted = (status: number, mb = 30) => {
      const bytes = parquetFixture([{ timestamp: 1700000000000, status, cache: "HIT", resp_bytes: 1 }]);
      Object.defineProperty(bytes, "byteLength", { value: mb * 1024 * 1024 });
      return bytes;
    };

    const pinnedLease = engine.lease();
    await pinnedLease.ingestFile("pinned", "pinned.parquet", weighted(200, 30));
    const releasedLease = engine.lease();
    await releasedLease.ingestFile("released", "released.parquet", weighted(201, 30));

    releasedLease.release();
    await engine.evictUnpinned();
    expect(dropped).toHaveLength(1);
    expect(engine.hasFile("released")).toBe(false);
    expect(engine.hasFile("pinned")).toBe(true);
    expect(await pinnedLease.readContext().executeSql("SELECT status FROM logs")).toEqual([{ status: 200 }]);

    const nextLease = engine.lease();
    await nextLease.ingestFile("next", "next.parquet", weighted(202, 34));
    expect(engine.hasFile("next")).toBe(true);

    pinnedLease.release();
    nextLease.release();
    await engine.dropReleased();
    expect(dropped).toHaveLength(3);
    expect(engine.hasFile("pinned")).toBe(false);
    expect(engine.hasFile("next")).toBe(false);
    await engine.reset();
  });
});
