// @vitest-environment node
import { describe, expect, it } from "vitest";
import { toTransferableIpc, batchesToIpc } from "./arrow-ipc";
import { tableFromIPC, tableFromJSON } from "apache-arrow";
import { arrowTableToRows } from "./duckdb";

describe("Arrow IPC bridge", () => {
  it("copies into an owned zero-offset Uint8Array when sub-slicing", () => {
    const parent = new Uint8Array(100);
    parent[50] = 42;
    parent[51] = 43;
    const sub = new Uint8Array(parent.buffer, 50, 10);
    const safe = toTransferableIpc(sub);
    expect(safe.byteLength).toBe(10);
    expect(safe.byteOffset).toBe(0);
    expect(safe.buffer.byteLength).toBe(safe.byteLength);
    expect(safe[0]).toBe(42);
    expect(safe.buffer).not.toBe(parent.buffer);
  });

  it("does not copy if entire buffer", () => {
    const full = new Uint8Array(100);
    const safe = toTransferableIpc(full);
    expect(safe).toBe(full);
    expect(safe.buffer).toBe(full.buffer);
  });

  it("preserves schema when encoding empty batches", () => {
    const emptySource = tableFromJSON([{ a: 1, b: "x" }]).slice(0, 0);
    const ipc = batchesToIpc([], emptySource.schema);
    const decoded = tableFromIPC(ipc);
    expect(decoded.numRows).toBe(0);
    expect(decoded.schema.fields.map((f) => f.name)).toEqual(["a", "b"]);
  });

  it("maintains IPC round-trip parity with BigInt/Timestamp/Nullable types", () => {
    const ts = new Date();
    const data = [
      { a: BigInt(1), b: ts, c: null },
      { a: BigInt(-42), b: new Date(ts.getTime() + 1000), c: "hello" }
    ];
    const table = tableFromJSON(data);
    const ipc = batchesToIpc(table.batches);
    const outTable = tableFromIPC(ipc);
    const out = arrowTableToRows(outTable as Parameters<typeof arrowTableToRows>[0]);

    // We expect arrowTableToRows to have converted bigints to numbers,
    // because that's what duckdb-wasm / arrowTableToRows does!
    const expected = data.map((row) => ({
      ...row,
      a: Number(row.a),
      b: row.b.getTime() // timestamps from arrow toJSON() are numbers (ms)
    }));

    expect(out).toEqual(expected);
  });
});
