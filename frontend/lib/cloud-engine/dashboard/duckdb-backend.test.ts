// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type ArrowTableLike, createBrowserBackend, DUCKDB_WASM_VERSION, DuckDBAnalyticalEngine } from "./duckdb";

type MockReader = AsyncIterable<ArrowTableLike> & { schema: { fields: { name: string }[] } };
const state = vi.hoisted(() => ({
  fail: "", cleanupFails: false, factories: 0, terminations: 0,
  queries: [] as string[], modules: [] as string[], workers: [] as EventTarget[],
  cancelSent: null as (() => Promise<void>) | null,
  instantiate: null as (() => Promise<void>) | null,
  send: null as ((sql: string) => Promise<MockReader>) | null,
  terminate: null as (() => Promise<void>) | null,
}));

function emptyReader(): MockReader {
  return { schema: { fields: [] }, async *[Symbol.asyncIterator]() { yield* []; } };
}

vi.mock("@duckdb/duckdb-wasm", () => ({
  PACKAGE_VERSION: "test",
  VoidLogger: class {},
  AsyncDuckDB: class {
    constructor() {
      state.factories++;
      if (state.fail === "constructor") throw new Error("synthetic constructor failure");
    }
    async instantiate(module: string) {
      state.modules.push(module);
      if (state.fail === "instantiate") throw new Error("synthetic instantiate failure");
      if (state.fail === "hang") await new Promise(() => {});
      await state.instantiate?.();
    }
    async open() { if (state.fail === "open") throw new Error("synthetic open failure"); }
    async connect() {
      if (state.fail === "connect") throw new Error("synthetic connect failure");
      return {
        send: async (sql: string) => {
          state.queries.push(sql);
          return state.send ? state.send(sql) : emptyReader();
        },
        cancelSent: async () => (state.cancelSent ? state.cancelSent() : undefined),
        query: async () => {
        if (state.fail === "extension") throw new Error("synthetic extension failure");
        return { numRows: 0, schema: { fields: [] }, getChild: () => null };
        },
      };
    }
    async terminate() {
      state.terminations++;
      if (state.cleanupFails) throw new Error("synthetic termination failure");
      await state.terminate?.();
    }
  },
}));

beforeEach(() => {
  Object.assign(state, {
    fail: "", cleanupFails: false, factories: 0, terminations: 0,
    queries: [], modules: [], workers: [], cancelSent: null, instantiate: null, send: null, terminate: null,
  });
  vi.stubGlobal("Worker", class extends EventTarget {
    constructor() { super(); state.workers.push(this); }
    terminate() { state.terminations++; }
  });
});

describe("browser native rejection and cancellation", () => {
  it("reduces each batch before fetching the next without relaxing the materialized result limit", async () => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
    const read = engine.readContext();
    const sql = "SELECT i FROM range(200001) t(i)";
    const schema = { fields: [{ name: "i" }] };
    let seen = 0;
    let streaming = false;
    state.send = async text => text !== sql ? emptyReader() : {
      schema,
      async *[Symbol.asyncIterator]() {
        for (let start = 0; start < 200_001; start += 2048) {
          if (streaming) expect(seen).toBe(start);
          const numRows = Math.min(2048, 200_001 - start);
          yield { schema, numRows, getChild: () => ({ toJSON: () => Array.from({ length: numRows }, (_, i) => start + i) }) };
        }
      },
    };
    try {
      await expect(read.executeSql(sql)).rejects.toThrow(/browser aggregate budget/);
      streaming = true;
      let sum = 0;
      await read.forEachRow(sql, row => { seen++; sum += Number(row.i); });
      expect({ seen, sum }).toEqual({ seen: 200_001, sum: 20_000_100_000 });
    } finally {
      await engine.reset();
    }
  });

  it("stops consuming a cancelled scan and releases the connection for the next read", async () => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
    const read = engine.readContext();
    const controller = new AbortController();
    const schema = { fields: [{ name: "i" }] };
    state.send = async text => text !== "SELECT i" ? emptyReader() : {
      schema,
      async *[Symbol.asyncIterator]() {
        for (const i of [1, 2]) yield { schema, numRows: 1, getChild: () => ({ toJSON: () => [i] }) };
      },
    };
    const seen: unknown[] = [];
    try {
      await expect(read.forEachRow("SELECT i", row => {
        seen.push(row.i);
        controller.abort();
      }, controller.signal)).rejects.toMatchObject({ name: "AbortError" });
      expect(seen).toEqual([1]);
      await expect(read.executeSql("SELECT next")).resolves.toEqual([]);
    } finally {
      await engine.reset();
    }
  });

  it.each([
    ["send", "Out of Memory Error: synthetic native failure"],
    ["send", "FATAL Error: database has been invalidated"],
    ["stream", "Out of Memory Error: synthetic native failure"],
    ["stream", "FATAL Error: database has been invalidated"],
  ])("quarantines an aborted native rejection from %s: %s", async (phase, message) => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
    await engine.prewarm();
    let entered!: () => void, rejectNative!: (error: Error) => void;
    const started = new Promise<void>((resolve) => { entered = resolve; });
    const pending = new Promise<never>((_, reject) => { rejectNative = reject; });
    state.send = async (sql) => {
      if (sql !== "SELECT pending") return emptyReader();
      if (phase === "send") { entered(); return pending; }
      return { schema: { fields: [] }, async *[Symbol.asyncIterator]() {
        entered();
        await pending;
        yield* [];
      } };
    };
    const old = engine.readContext();
    const controller = new AbortController();
    const failure = new Error(message);
    try {
      const failing = old.executeSql("SELECT pending", [], controller.signal);
      const queued = old.executeSql("SELECT queued");
      const settled = Promise.allSettled([failing, queued]);
      await started;
      controller.abort();
      rejectNative(failure);
      const results = await settled;
      expect(results).toEqual([
        { status: "rejected", reason: failure },
        { status: "rejected", reason: failure },
      ]);
      expect(state.queries).not.toContain("SELECT queued");
      await expect(old.getPresentColumns()).rejects.toBe(failure);
      expect(state).toMatchObject({ factories: 1, terminations: 0 });

      let finishCleanup!: () => void, cleanupEntered!: () => void;
      const cleanupStarted = new Promise<void>((resolve) => { cleanupEntered = resolve; });
      state.terminate = () => new Promise<void>((resolve) => {
        finishCleanup = resolve;
        cleanupEntered();
      });
      const recovery = engine.beginRequest();
      await cleanupStarted;
      try { expect(state.factories).toBe(1); }
      finally { finishCleanup(); await recovery; state.terminate = null; }
      state.send = null;
      await engine.prewarm();
      expect(state).toMatchObject({ factories: 2, terminations: 1 });
      await expect(old.executeSql("SELECT stale")).rejects.toThrow(/generation|expired/i);
      await expect(engine.executeSql("SELECT recovered")).resolves.toEqual([]);
    } finally {
      state.send = null;
      state.terminate = null;
      await engine.reset();
    }
  });

  it.each(["send", "stream"])("preserves an aborted ordinary rejection from %s without quarantine", async (phase) => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
    await engine.prewarm();
    let entered!: () => void, rejectNative!: (error: Error) => void;
    const started = new Promise<void>((resolve) => { entered = resolve; });
    const pending = new Promise<never>((_, reject) => { rejectNative = reject; });
    state.send = async (sql) => {
      if (sql !== "SELECT pending") return emptyReader();
      if (phase === "send") { entered(); return pending; }
      return { schema: { fields: [] }, async *[Symbol.asyncIterator]() {
        entered(); await pending; yield* [];
      } };
    };
    const controller = new AbortController();
    const aborted = new DOMException("Ordinary cancellation", "AbortError");
    try {
      const failing = engine.executeSql("SELECT pending", [], controller.signal);
      const rejected = expect(failing).rejects.toBe(aborted);
      await started;
      controller.abort(aborted);
      rejectNative(new Error("Conversion Error: quoted Out of Memory Error is ordinary input"));
      await rejected;
      state.send = null;
      await engine.beginRequest();
      await expect(engine.executeSql("SELECT healthy")).resolves.toEqual([]);
      expect(state).toMatchObject({ factories: 1, terminations: 0 });
    } finally {
      state.send = null;
      await engine.reset();
    }
  });

  it("does not poison a new generation with an old aborted native rejection", async () => {
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
    await engine.prewarm();
    let entered!: () => void, rejectNative!: (error: Error) => void;
    const started = new Promise<void>((resolve) => { entered = resolve; });
    const pending = new Promise<never>((_, reject) => { rejectNative = reject; });
    state.send = async (sql) => {
      if (sql !== "SELECT pending") return emptyReader();
      entered();
      return pending;
    };
    const old = engine.readContext();
    const controller = new AbortController();
    const failure = new Error("Out of Memory Error: old generation");
    try {
      const rejected = expect(old.executeSql("SELECT pending", [], controller.signal)).rejects.toBe(failure);
      await started;
      const resetting = engine.reset();
      controller.abort();
      rejectNative(failure);
      await rejected;
      await resetting;
      state.send = null;
      await expect(engine.executeSql("SELECT fresh")).resolves.toEqual([]);
      expect(() => old.getCustomColumnTypes()).toThrow(/generation|expired/i);
      expect(state).toMatchObject({ factories: 1, terminations: 0 });
    } finally {
      state.send = null;
      await engine.reset();
    }
  });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("owned browser backend initialization", () => {
  it.each(["constructor", "instantiate", "open", "connect", "extension"])(
    "terminates a failed %s backend and recreates only at the next request", async (phase) => {
      state.fail = phase;
      const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
      await expect(engine.prewarm()).rejects.toThrow(`synthetic ${phase} failure`);
      expect(state).toMatchObject({ factories: 1, terminations: 1 });
      await expect(engine.executeSql("SELECT 1")).rejects.toThrow(`synthetic ${phase} failure`);
      expect(state.factories).toBe(1);
      await engine.beginRequest();
      state.fail = "";
      await engine.prewarm();
      expect(state.factories).toBe(2);
      await engine.reset();
    },
  );

  it("does not replace an initialization failure whose worker cleanup was not confirmed", async () => {
    state.fail = "instantiate";
    state.cleanupFails = true;
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
    await expect(engine.prewarm()).rejects.toThrow(/instantiate failure.*cleanup was not confirmed/);
    state.fail = "";
    state.cleanupFails = false;
    await expect(engine.beginRequest()).rejects.toThrow(/cleanup failed.*replacement was not started/);
    expect(state.factories).toBe(1);
  });
});

describe("DuckDB module URL", () => {
  it("instantiates from the same-origin versioned module URL, never a Cache Storage blob: copy", async () => {
    const open = vi.fn();
    vi.stubGlobal("self", { location: { origin: "https://flp.test" } });
    vi.stubGlobal("caches", { open, keys: vi.fn(), delete: vi.fn() });
    const createObjectURL = vi.spyOn(URL, "createObjectURL");
    try {
      await (await createBrowserBackend()).dispose();
      expect(state.modules).toEqual([`https://flp.test/duckdb/${DUCKDB_WASM_VERSION}/duckdb-eh.wasm`]);
      expect(open).not.toHaveBeenCalled();
      expect(createObjectURL).not.toHaveBeenCalled();
    } finally {
      createObjectURL.mockRestore();
    }
  });
});

describe("DuckDB worker failure during initialization", () => {
  it("allows a slow worker to initialize after the old 15-second deadline", async () => {
    vi.useFakeTimers();
    let finishInstantiation!: () => void;
    state.instantiate = () => new Promise<void>((resolve) => {
      finishInstantiation = resolve;
    });

    const created = createBrowserBackend();
    const initialized = created.then(
      (backend) => ({ status: "resolved" as const, backend }),
      (error: unknown) => ({ status: "rejected" as const, error }),
    );
    await vi.advanceTimersByTimeAsync(0);
    expect(state.modules).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(16_000);
    finishInstantiation();
    await vi.advanceTimersByTimeAsync(0);

    const result = await initialized;
    expect(result.status).toBe("resolved");
    if (result.status === "rejected") throw result.error;
    await result.backend.dispose();
    expect(state.terminations).toBe(1);
  });

  it("rejects, rather than hanging, when the DuckDB worker fails before instantiate settles", async () => {
    state.fail = "hang";
    const created = createBrowserBackend();
    await vi.waitFor(() => expect(state.modules).toHaveLength(1));
    state.workers[0].dispatchEvent(Object.assign(new Event("error"), { message: "synthetic worker failure" }));
    await expect(created).rejects.toThrow("DuckDB worker failed: synthetic worker failure");
    expect(state.terminations).toBe(1);
  });

  it("rejects on initialization timeout and terminates the wedged worker", async () => {
    state.fail = "hang";
    const created = createBrowserBackend({ initTimeoutMs: 25 });
    await expect(created).rejects.toThrow(/DuckDB worker initialization timed out/);
    expect(state.terminations).toBe(1);
  });

  it("awaits cancelSent completion on abort before starting the next queued query", async () => {
    let finishCancel!: () => void;
    const cancelGate = new Promise<void>((resolve) => {
      finishCancel = resolve;
    });
    const cancelCalls: string[] = [];
    state.cancelSent = async () => {
      cancelCalls.push("start");
      await cancelGate;
      cancelCalls.push("done");
    };
    const engine = new DuckDBAnalyticalEngine({ backendFactory: createBrowserBackend });
    await engine.prewarm();
    let startedFirst!: () => void;
    let rejectFirst!: (err: Error) => void;
    const firstEntered = new Promise<void>((resolve) => {
      startedFirst = resolve;
    });
    const firstPending = new Promise<never>((_, reject) => {
      rejectFirst = reject;
    });
    state.send = async (sql) => {
      if (sql === "SELECT first") {
        startedFirst();
        return firstPending;
      }
      return emptyReader();
    };
    const ctx = engine.readContext();
    const ac = new AbortController();
    const first = ctx.executeSql("SELECT first", [], ac.signal);
    const second = ctx.executeSql("SELECT second");
    await firstEntered;
    ac.abort();
    rejectFirst(new Error("interrupted"));
    // Flush microtasks; queued SELECT second must not start while cancelSent is still pending.
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(cancelCalls).toEqual(["start"]);
    expect(state.queries.filter((q) => q.startsWith("SELECT"))).toEqual(["SELECT first"]);

    finishCancel();
    await expect(first).rejects.toThrow();
    await second;
    expect(cancelCalls).toEqual(["start", "done"]);
    expect(state.queries.filter((q) => q.startsWith("SELECT"))).toEqual(["SELECT first", "SELECT second"]);
    await engine.reset();
  });
});
