import { abortError } from "./abort";

export type SharedWork<T> = {
  controller: AbortController;
  waiters: number;
  settled: boolean;
  promise: Promise<T>;
};

export type JoinSharedWorkOptions = {
  /**
   * `"reject"` refuses an already-aborted signal before joining and falls back to
   * an AbortError when a signal has no reason; `"leave"` joins first, then leaves
   * with the signal's reason and rejects with that reason as is.
   */
  abortedSignal?: "reject" | "leave";
  /** Runs when this waiter leaves, before the work is aborted for having no waiters. */
  onLeave?: () => void;
  beforeResolve?: () => void;
  settleWithoutSignal?: boolean;
};

export function joinSharedWork<T>(
  active: SharedWork<T>,
  signal: AbortSignal | undefined,
  { abortedSignal = "reject", onLeave, beforeResolve, settleWithoutSignal = false }: JoinSharedWorkOptions = {},
): Promise<T> {
  const rejectBeforeJoin = abortedSignal === "reject";
  if (rejectBeforeJoin && signal?.aborted) {
    return Promise.reject(signal.reason ?? abortError());
  }
  active.waiters += 1;
  let left = false;
  const leave = (abortReason?: unknown) => {
    if (left) return;
    left = true;
    active.waiters -= 1;
    onLeave?.();
    if (active.waiters === 0 && !active.settled) {
      active.controller.abort(abortReason ?? abortError());
    }
  };
  if (!signal && settleWithoutSignal) {
    return active.promise.finally(() => leave());
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => {
      leave(signal?.reason);
      reject(rejectBeforeJoin ? (signal?.reason ?? abortError()) : signal?.reason);
    };
    if (!rejectBeforeJoin && signal?.aborted) {
      onAbort();
      return;
    }
    signal?.addEventListener("abort", onAbort, { once: true });
    active.promise.then(
      (value) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        if (!beforeResolve) {
          resolve(value);
          return;
        }
        try {
          beforeResolve();
          resolve(value);
        } catch (err) {
          reject(err);
        }
      },
      (error: unknown) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        reject(error);
      },
    );
  });
}
