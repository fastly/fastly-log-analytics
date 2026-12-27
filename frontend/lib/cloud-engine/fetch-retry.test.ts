import { afterEach, describe, expect, it, vi } from "vitest";
import { fetchHttpRetrying, fetchRetrying, sleepWithAbort } from "./fetch-retry";

const networkFailure = () => new TypeError("Failed to fetch");

describe("fetchRetrying", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("retries a network failure and returns the eventual response", async () => {
    const fetchMock = vi.fn()
      .mockRejectedValueOnce(networkFailure())
      .mockRejectedValueOnce(networkFailure())
      .mockResolvedValueOnce(new Response("ok"));
    vi.stubGlobal("fetch", fetchMock);
    const response = await fetchRetrying("/api/file/x", undefined, [0, 0]);
    expect(await response.text()).toBe("ok");
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  it("gives up after the configured retries", async () => {
    const fetchMock = vi.fn().mockRejectedValue(networkFailure());
    vi.stubGlobal("fetch", fetchMock);
    await expect(fetchRetrying("/api/file/x", undefined, [0])).rejects.toBeInstanceOf(TypeError);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("does not retry aborts or non-network errors", async () => {
    const abort = new DOMException("Aborted", "AbortError");
    const fetchMock = vi.fn().mockRejectedValue(abort);
    vi.stubGlobal("fetch", fetchMock);
    await expect(fetchRetrying("/api/file/x", undefined, [0, 0])).rejects.toBe(abort);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("stops waiting when the signal aborts during the backoff", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const fetchMock = vi.fn().mockRejectedValue(networkFailure());
    vi.stubGlobal("fetch", fetchMock);
    const pending = fetchRetrying("/api/file/x", { signal: controller.signal }, [60_000]);
    const settled = pending.catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(10);
    controller.abort(new DOMException("Aborted", "AbortError"));
    const error = await settled;
    expect(error).toBeInstanceOf(DOMException);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("re-reads the request body on each attempt", async () => {
    const seen: string[] = [];
    const fetchMock = vi.fn(async (request: Request) => {
      seen.push(await request.text());
      if (seen.length === 1) throw networkFailure();
      return new Response("ok");
    });
    vi.stubGlobal("fetch", fetchMock);
    await fetchRetrying(new Request("http://x/api/files", { method: "POST", body: "payload" }), undefined, [0]);
    expect(seen).toEqual(["payload", "payload"]);
  });

  it("header timeout triggers retry and returns eventual response", async () => {
    vi.useFakeTimers();
    let attempt = 0;
    const fetchMock = vi.fn(async (req: Request, init?: RequestInit) => {
      attempt++;
      if (attempt === 1) {
        return new Promise<Response>((resolve, reject) => {
          if (init?.signal?.aborted) return reject(init.signal.reason);
          init?.signal?.addEventListener("abort", () => reject(init.signal?.reason));
        });
      }
      return new Response("ok");
    });
    vi.stubGlobal("fetch", fetchMock);
    const pending = fetchRetrying("/api/file/x", undefined, [0], 150);
    await vi.advanceTimersByTimeAsync(200);
    const response = await pending;
    expect(await response.text()).toBe("ok");
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("header timeout clears on headers resolution", async () => {
    vi.useFakeTimers();
    let fetchSignal: AbortSignal | null | undefined;
    const fetchMock = vi.fn(async (req: Request, init?: RequestInit) => {
      fetchSignal = init?.signal;
      return new Response("ok");
    });
    vi.stubGlobal("fetch", fetchMock);
    const pending = fetchRetrying("/api/file/x", undefined, [0], 150);
    const response = await pending;
    expect(await response.text()).toBe("ok");
    await vi.advanceTimersByTimeAsync(200);
    expect(fetchSignal?.aborted).toBe(false);
  });

  it("header timeout does NOT trigger retry if caller aborted", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const fetchMock = vi.fn(async (req: Request, init?: RequestInit) => {
      return new Promise<Response>((resolve, reject) => {
        if (init?.signal?.aborted) return reject(init.signal.reason);
        init?.signal?.addEventListener("abort", () => reject(init.signal?.reason));
      });
    });
    vi.stubGlobal("fetch", fetchMock);
    const pending = fetchRetrying("/api/file/x", { signal: controller.signal }, [0], 150);
    controller.abort(new DOMException("CallerAbort"));
    const error = await pending.catch(e => e);
    expect(error).toBeInstanceOf(DOMException);
    expect((error as DOMException).message).toBe("CallerAbort");
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("header timeout handles late fetch rejection without unhandledRejection", async () => {
    vi.useFakeTimers();
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", onUnhandled);
    try {
      let rejectStalled!: (reason: unknown) => void;
      const fetchMock = vi.fn(() => {
        return new Promise<Response>((_, reject) => {
          rejectStalled = reject;
        });
      });
      vi.stubGlobal("fetch", fetchMock);
      const pending = fetchRetrying("/fos/x", undefined, [], 150);
      const resultPromise = pending.catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(150);
      const error = await resultPromise;
      expect(error).toBeInstanceOf(TypeError);
      expect((error as TypeError).message).toBe("header timeout after 150ms");
      rejectStalled(new Error("late network reset"));
      await Promise.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(unhandled).toEqual([]);
      expect(fetchMock).toHaveBeenCalledTimes(1);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("header timeout cancels fetch via AbortSignal.any and retries when caller signal stays active", async () => {
    vi.useFakeTimers();
    const caller = new AbortController();
    const signals: (AbortSignal | null | undefined)[] = [];
    let attempt = 0;
    const fetchMock = vi.fn(async (_req: string | URL | Request, init?: RequestInit) => {
      signals.push(init?.signal);
      attempt++;
      if (attempt === 1) {
        return new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(init.signal?.reason), { once: true });
        });
      }
      return new Response("recovered");
    });
    vi.stubGlobal("fetch", fetchMock);
    const pending = fetchRetrying("/fos/x", { signal: caller.signal }, [0], 150);
    await vi.advanceTimersByTimeAsync(200);
    const response = await pending;
    expect(await response.text()).toBe("recovered");
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(signals[0]?.aborted).toBe(true);
    expect(signals[0]?.reason).toBeInstanceOf(TypeError);
    expect(signals[1]?.aborted).toBe(false);
    expect(caller.signal.aborted).toBe(false);
  });

  it("fetchHttpRetrying enforces the default 15s header timeout and retries cleanly", async () => {
    vi.useFakeTimers();
    let attempt = 0;
    const fetchMock = vi.fn(async (_req: string | URL | Request, init?: RequestInit) => {
      attempt++;
      if (attempt === 1) {
        return new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(init.signal?.reason), { once: true });
        });
      }
      return new Response("ok-after-timeout");
    });
    vi.stubGlobal("fetch", fetchMock);
    const pending = fetchHttpRetrying("/fos/x", undefined, [0]);
    await vi.advanceTimersByTimeAsync(14_999);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    await vi.advanceTimersByTimeAsync(250);
    const response = await pending;
    expect(await response.text()).toBe("ok-after-timeout");
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("caps header timeout retries at one retry even when multiple backoff slots are configured", async () => {
    vi.useFakeTimers();
    const fetchMock = vi.fn((_req: string | URL | Request, init?: RequestInit) => {
      return new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => reject(init.signal?.reason), { once: true });
      });
    });
    vi.stubGlobal("fetch", fetchMock);
    const pending = fetchRetrying("/fos/x", undefined, [0, 0], 150);
    const resultPromise = pending.catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(1_000);
    const error = await resultPromise;
    expect(error).toBeInstanceOf(TypeError);
    expect((error as TypeError).message).toBe("header timeout after 150ms");
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
});

describe("sleepWithAbort", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("rejects with the reason of an already-aborted signal without scheduling a timer", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const reason = new DOMException("gone", "AbortError");
    controller.abort(reason);
    await expect(sleepWithAbort(1_000, controller.signal)).rejects.toBe(reason);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("resolves after the delay and detaches its abort listener", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const remove = vi.spyOn(controller.signal, "removeEventListener");
    let done = false;
    const pending = sleepWithAbort(500, controller.signal).then(() => {
      done = true;
    });
    await vi.advanceTimersByTimeAsync(499);
    expect(done).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    await pending;
    expect(done).toBe(true);
    expect(remove).toHaveBeenCalledWith("abort", expect.any(Function));
  });

  it("rejects with the abort reason mid-delay and clears its timer", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const reason = new Error("stop");
    const settled = sleepWithAbort(60_000, controller.signal).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(10);
    controller.abort(reason);
    expect(await settled).toBe(reason);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("resolves without a signal", async () => {
    vi.useFakeTimers();
    const pending = sleepWithAbort(5);
    await vi.advanceTimersByTimeAsync(5);
    await expect(pending).resolves.toBeUndefined();
  });
});
