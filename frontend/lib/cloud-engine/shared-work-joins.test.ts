// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { queryRollup } from "./dashboard/rollup-query";
import { fixtureSource } from "./dashboard/test-fixtures";
import { runSharedFlight } from "./range-loader";
import { awaitSharedResidual } from "./security-residual";
import { getOrLaunchSharedWork } from "./security-rollup";

type Work = {
  starts: number;
  signal: AbortSignal;
  resolve: (value: unknown) => void;
  reject: (error: unknown) => void;
};

type Driver = {
  join: (signal: AbortSignal | undefined) => Promise<unknown>;
  work: () => Work;
};

const flush = async () => {
  for (let i = 0; i < 10; i++) await Promise.resolve();
};

function deferredWork(): { start: (signal: AbortSignal) => Promise<unknown>; work: () => Work } {
  const state: Partial<Work> & { starts: number } = { starts: 0 };
  return {
    start: (signal) => {
      state.starts += 1;
      state.signal = signal;
      return new Promise((resolve, reject) => {
        state.resolve = resolve;
        state.reject = reject;
      });
    },
    work: () => state as Work,
  };
}

function settled(promise: Promise<unknown>) {
  const out: { status: "pending" | "fulfilled" | "rejected"; value?: unknown } = { status: "pending" };
  promise.then(
    (value) => Object.assign(out, { status: "fulfilled", value }),
    (value: unknown) => Object.assign(out, { status: "rejected", value }),
  );
  return out;
}

function commonJoinCases(makeDriver: () => Driver) {
  it("keeps the work running when one of two waiters aborts, and resolves the other", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const b = new AbortController();
    const pa = settled(d.join(a.signal));
    const pb = settled(d.join(b.signal));
    expect(d.work().starts).toBe(1);
    const reasonA = new Error("a gone");
    a.abort(reasonA);
    await flush();
    expect(pa).toEqual({ status: "rejected", value: reasonA });
    expect(d.work().signal.aborted).toBe(false);
    d.work().resolve("value");
    await flush();
    expect(pb).toEqual({ status: "fulfilled", value: "value" });
    expect(d.work().signal.aborted).toBe(false);
  });

  it("aborts the work with the last waiter's reason when both waiters abort", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const b = new AbortController();
    const pa = settled(d.join(a.signal));
    const pb = settled(d.join(b.signal));
    const reasonA = new Error("a gone");
    const reasonB = new Error("b gone");
    a.abort(reasonA);
    await flush();
    expect(d.work().signal.aborted).toBe(false);
    b.abort(reasonB);
    await flush();
    expect(d.work().signal.aborted).toBe(true);
    expect(d.work().signal.reason).toBe(reasonB);
    expect(pa).toEqual({ status: "rejected", value: reasonA });
    expect(pb).toEqual({ status: "rejected", value: reasonB });
  });

  it("propagates the work's rejection to every waiter without aborting it", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const pa = settled(d.join(a.signal));
    const pb = settled(d.join(new AbortController().signal));
    const failure = new Error("boom");
    d.work().reject(failure);
    await flush();
    expect(pa).toEqual({ status: "rejected", value: failure });
    expect(pb).toEqual({ status: "rejected", value: failure });
    expect(d.work().signal.aborted).toBe(false);
    a.abort(new Error("late"));
    expect(d.work().signal.aborted).toBe(false);
  });

  it("ignores a waiter's abort once the work has resolved", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const pa = settled(d.join(a.signal));
    d.work().resolve(7);
    await flush();
    expect(pa).toEqual({ status: "fulfilled", value: 7 });
    a.abort(new Error("late"));
    await flush();
    expect(d.work().signal.aborted).toBe(false);
  });
}

describe("security-rollup getOrLaunchSharedWork", () => {
  const makeDriver = (): Driver => {
    const map = new Map();
    const { start, work } = deferredWork();
    return {
      join: (signal) => getOrLaunchSharedWork(map, "key", signal as AbortSignal, start),
      work,
    };
  };

  commonJoinCases(makeDriver);

  it("rejects an already-aborted signal before joining, leaving the launched work running", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const reason = new Error("pre-aborted");
    a.abort(reason);
    const pa = settled(d.join(a.signal));
    await flush();
    expect(pa).toEqual({ status: "rejected", value: reason });
    expect(d.work().starts).toBe(1);
    expect(d.work().signal.aborted).toBe(false);
    const pb = settled(d.join(new AbortController().signal));
    expect(d.work().starts).toBe(1);
    d.work().resolve("late joiner");
    await flush();
    expect(pb).toEqual({ status: "fulfilled", value: "late joiner" });
  });

  it("joins without a signal and settles with the work", async () => {
    const d = makeDriver();
    const pa = settled(d.join(undefined));
    d.work().resolve("no signal");
    await flush();
    expect(pa).toEqual({ status: "fulfilled", value: "no signal" });
  });
});

describe("security-residual awaitSharedResidual", () => {
  const makeDriver = (assertActive: () => void = () => {}): Driver & { waiters: () => number } => {
    const { start, work } = deferredWork();
    const controller = new AbortController();
    const active = {
      epoch: 0,
      wanted: new Set<string>(),
      controller,
      waiters: 0,
      settled: false,
      promise: undefined as unknown as Promise<{ key: string; summary: never }[]>,
    };
    active.promise = (start(controller.signal) as Promise<{ key: string; summary: never }[]>).finally(() => {
      active.settled = true;
    });
    return {
      join: (signal) => awaitSharedResidual(active, signal as AbortSignal, assertActive),
      work,
      waiters: () => active.waiters,
    };
  };

  commonJoinCases(makeDriver);

  it("rejects an already-aborted signal before joining", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const reason = new Error("pre-aborted");
    a.abort(reason);
    const pa = settled(d.join(a.signal));
    await flush();
    expect(pa).toEqual({ status: "rejected", value: reason });
    expect(d.waiters()).toBe(0);
    expect(d.work().signal.aborted).toBe(false);
  });

  it("rejects a waiter whose assertion fails after the work resolves, without aborting the work", async () => {
    const stale = new Error("stale epoch");
    let fail = false;
    const d = makeDriver(() => {
      if (fail) throw stale;
    });
    const pa = settled(d.join(new AbortController().signal));
    const pb = settled(d.join(new AbortController().signal));
    fail = true;
    d.work().resolve("value");
    await flush();
    expect(pa).toEqual({ status: "rejected", value: stale });
    expect(pb).toEqual({ status: "rejected", value: stale });
    expect(d.waiters()).toBe(0);
    expect(d.work().signal.aborted).toBe(false);
  });
});

describe("rollup-query queryRollup shared join", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  const EMPTY_PAGE = { files: [], next_cursor: null, complete: true };

  const makeDriver = (): Driver & { rawJoin: (signal: AbortSignal | undefined) => Promise<unknown>; starts: () => number } => {
    const source = fixtureSource([EMPTY_PAGE], {}, { json: [], files: [] }, [EMPTY_PAGE]);
    const fetchJson = source.fetchJson;
    let release!: () => void;
    let fail!: (error: unknown) => void;
    const gate = new Promise<void>((resolve, reject) => {
      release = resolve;
      fail = reject;
    });
    source.fetchJson = async (url, signal) => {
      await gate;
      return fetchJson(url, signal);
    };
    const created: AbortController[] = [];
    const Native = AbortController;
    class Recording extends Native {
      constructor() {
        super();
        created.push(this);
      }
    }
    const state = { starts: 0, controller: undefined as AbortController | undefined, value: undefined as unknown };
    const rawJoin = (signal: AbortSignal | undefined) => {
      const before = created.length;
      vi.stubGlobal("AbortController", Recording);
      try {
        return queryRollup(source, { fromMs: 0, toMs: 3_600_000, signal });
      } finally {
        vi.unstubAllGlobals();
        if (created.length > before) {
          state.starts += 1;
          state.controller ??= created[before];
        }
      }
    };
    return {
      rawJoin,
      starts: () => state.starts,
      join: rawJoin,
      work: () => ({
        starts: state.starts,
        signal: state.controller!.signal,
        resolve: () => release(),
        reject: (error) => fail(error),
      }),
    };
  };

  it("characterises the gated work's own result", async () => {
    const d = makeDriver();
    const p = settled(d.join(new AbortController().signal));
    d.work().resolve(undefined);
    await vi.waitFor(() => expect(p.status).not.toBe("pending"));
    expect(p).toEqual({ status: "fulfilled", value: null });
  });

  describe.each([["with signals"]])("%s", () => {
    it("keeps the work running when one of two waiters aborts, and resolves the other", async () => {
      const d = makeDriver();
      const a = new AbortController();
      const b = new AbortController();
      const pa = settled(d.join(a.signal));
      const pb = settled(d.join(b.signal));
      expect(d.work().starts).toBe(1);
      const reasonA = new Error("a gone");
      a.abort(reasonA);
      await flush();
      expect(pa).toEqual({ status: "rejected", value: reasonA });
      expect(d.work().signal.aborted).toBe(false);
      d.work().resolve(undefined);
      await vi.waitFor(() => expect(pb.status).not.toBe("pending"));
      expect(pb).toEqual({ status: "fulfilled", value: null });
      expect(d.work().signal.aborted).toBe(false);
    });

    it("aborts the work with the last waiter's reason when both waiters abort", async () => {
      const d = makeDriver();
      const a = new AbortController();
      const b = new AbortController();
      const pa = settled(d.join(a.signal));
      const pb = settled(d.join(b.signal));
      const reasonA = new Error("a gone");
      const reasonB = new Error("b gone");
      a.abort(reasonA);
      await flush();
      expect(d.work().signal.aborted).toBe(false);
      b.abort(reasonB);
      await flush();
      expect(d.work().signal.aborted).toBe(true);
      expect(d.work().signal.reason).toBe(reasonB);
      expect(pa).toEqual({ status: "rejected", value: reasonA });
      expect(pb).toEqual({ status: "rejected", value: reasonB });
    });

    it("propagates the work's rejection to every waiter without aborting it", async () => {
      const d = makeDriver();
      const pa = settled(d.join(new AbortController().signal));
      const pb = settled(d.join(new AbortController().signal));
      const failure = new Error("boom");
      d.work().reject(failure);
      await vi.waitFor(() => expect(pb.status).not.toBe("pending"));
      expect(pa).toEqual({ status: "rejected", value: failure });
      expect(pb).toEqual({ status: "rejected", value: failure });
      expect(d.work().signal.aborted).toBe(false);
    });

    it("ignores a waiter's abort once the work has resolved", async () => {
      const d = makeDriver();
      const a = new AbortController();
      const pa = settled(d.join(a.signal));
      d.work().resolve(undefined);
      await vi.waitFor(() => expect(pa.status).not.toBe("pending"));
      expect(pa).toEqual({ status: "fulfilled", value: null });
      a.abort(new Error("late"));
      expect(d.work().signal.aborted).toBe(false);
    });
  });

  it("throws an already-aborted signal synchronously without starting or joining work", () => {
    const d = makeDriver();
    const a = new AbortController();
    const reason = new Error("pre-aborted");
    a.abort(reason);
    expect(() => d.rawJoin(a.signal)).toThrow(reason);
    expect(d.starts()).toBe(0);
  });

  it("settles a signal-less waiter through the work's own promise chain", async () => {
    const d = makeDriver();
    const order: string[] = [];
    const signalless = d.join(undefined);
    const withSignal = d.join(new AbortController().signal);
    void signalless.then(() => order.push("signalless"));
    void withSignal.then(() => order.push("signal"));
    d.work().resolve(undefined);
    await expect(signalless).resolves.toBeNull();
    await expect(withSignal).resolves.toBeNull();
    expect(order).toEqual(["signal", "signalless"]);
    expect(d.work().signal.aborted).toBe(false);
  });

  it("aborts the work when its only signal-less waiter is gone only after it settles", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const pa = settled(d.join(a.signal));
    const signalless = d.join(undefined);
    a.abort(new Error("a gone"));
    await flush();
    expect(pa.status).toBe("rejected");
    expect(d.work().signal.aborted).toBe(false);
    d.work().resolve(undefined);
    await expect(signalless).resolves.toBeNull();
    expect(d.work().signal.aborted).toBe(false);
  });
});

describe("range-loader runSharedFlight", () => {
  const makeDriver = (persist: () => boolean = () => true) => {
    const flights = new Map();
    const { start, work } = deferredWork();
    let canPersist: () => boolean = () => {
      throw new Error("not started");
    };
    const join = (signal: AbortSignal | undefined, waiterCanPersist: () => boolean = persist) =>
      runSharedFlight(flights, "key", signal as AbortSignal, waiterCanPersist, (sharedSignal, shared) => {
        canPersist = shared;
        return start(sharedSignal);
      });
    return { join, work, canPersist: () => canPersist(), flights };
  };

  commonJoinCases(() => makeDriver());

  it("throws an already-aborted signal synchronously without starting or joining work", () => {
    const d = makeDriver();
    const a = new AbortController();
    const reason = new Error("pre-aborted");
    a.abort(reason);
    expect(() => d.join(a.signal)).toThrow(reason);
    expect(d.work().starts).toBe(0);
    expect(d.flights.size).toBe(0);
  });

  it("persists only while a waiter that can persist is still attached", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const b = new AbortController();
    const pa = settled(d.join(a.signal, () => true));
    const pb = settled(d.join(b.signal, () => false));
    expect(d.canPersist()).toBe(true);
    a.abort(new Error("a gone"));
    await flush();
    expect(pa.status).toBe("rejected");
    expect(d.canPersist()).toBe(false);
    const pc = settled(d.join(new AbortController().signal, () => true));
    expect(d.work().starts).toBe(1);
    expect(d.canPersist()).toBe(true);
    d.work().resolve("done");
    await flush();
    expect(pb).toEqual({ status: "fulfilled", value: "done" });
    expect(pc).toEqual({ status: "fulfilled", value: "done" });
    expect(d.canPersist()).toBe(false);
    expect(d.flights.size).toBe(0);
  });

  it("stops persisting once the last waiter aborts the flight", async () => {
    const d = makeDriver();
    const a = new AbortController();
    const seen: boolean[] = [];
    void d.join(a.signal).catch(() => undefined);
    d.work().signal.addEventListener("abort", () => seen.push(d.canPersist()));
    expect(d.canPersist()).toBe(true);
    a.abort(new Error("gone"));
    await flush();
    expect(seen).toEqual([false]);
    expect(d.canPersist()).toBe(false);
  });
});
