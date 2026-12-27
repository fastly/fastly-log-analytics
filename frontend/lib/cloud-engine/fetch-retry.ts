/** Backoff before each retry of a fetch that failed before any response arrived. */
export const FETCH_RETRY_DELAYS_MS: readonly number[] = [250, 1000];
export const HTTP_RETRY_DELAYS_MS: readonly number[] = [200, 600];
export const TRANSIENT_HTTP_STATUSES: ReadonlySet<number> = new Set([429, 500, 502, 503, 504]);

/**
 * Fetch acquisition and response body reads reject with TypeError for
 * transient transport failures (DNS, reset connection, dropped socket).
 * Aborts and HTTP statuses are not retried.
 */
class HeaderTimeoutError extends TypeError {
  constructor(ms: number) {
    super(`header timeout after ${ms}ms`);
    this.name = "HeaderTimeoutError";
  }
}

export function isNetworkFailure(error: unknown): error is TypeError {
  return error instanceof TypeError;
}

export function sleepWithAbort(ms: number, signal?: AbortSignal | null): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason);
  return new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

export async function retryNetwork<T>(
  operation: () => Promise<T>,
  signal?: AbortSignal | null,
  delays: readonly number[] = FETCH_RETRY_DELAYS_MS,
): Promise<T> {
  let timeoutRetries = 0;
  for (let attempt = 0; ; attempt += 1) {
    try {
      return await operation();
    } catch (error) {
      if (!isNetworkFailure(error) || signal?.aborted || attempt >= delays.length) throw error;
      if (error instanceof HeaderTimeoutError) {
        if (timeoutRetries >= 1) throw error;
        timeoutRetries += 1;
      }
      await sleepWithAbort(delays[attempt], signal);
    }
  }
}

export async function fetchRetrying(
  input: string | URL | Request,
  init?: RequestInit,
  delays: readonly number[] = FETCH_RETRY_DELAYS_MS,
  headerTimeoutMs: number = 15_000,
): Promise<Response> {
  const callerSignal = init?.signal ?? (input instanceof Request ? input.signal : undefined);
  return retryNetwork(
    async () => {
      const attemptController = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;

      const fetchInit = { ...init };
      if (headerTimeoutMs > 0) {
        if (callerSignal && typeof AbortSignal !== "undefined" && "any" in AbortSignal) {
          fetchInit.signal = AbortSignal.any([callerSignal, attemptController.signal]);
        } else {
          fetchInit.signal = attemptController.signal;
          if (callerSignal) {
            const onCallerAbort = () => attemptController.abort(callerSignal.reason);
            if (callerSignal.aborted) onCallerAbort();
            else {
              callerSignal.addEventListener("abort", onCallerAbort);
              // In this polyfill branch, we intentionally leak the event listener
              // because there is no robust way to remove it ONLY when the fetch body is
              // fully consumed. We rely on the fact that `AbortSignal.any` is available
              // in standard environments.
            }
          }
        }
      } else {
        fetchInit.signal = callerSignal;
      }

      try {
        const fetchPromise = fetch(input instanceof Request ? input.clone() : input, fetchInit);

        if (headerTimeoutMs > 0 && !attemptController.signal.aborted) {
          const timeoutPromise = new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
              const timeoutError = new HeaderTimeoutError(headerTimeoutMs);
              void fetchPromise.catch(() => {});
              attemptController.abort(timeoutError);
              reject(timeoutError);
            }, headerTimeoutMs);
          });
          return await Promise.race([fetchPromise, timeoutPromise]);
        }

        return await fetchPromise;
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
    },
    callerSignal,
    delays,
  );
}

export async function fetchHttpRetrying(
  input: string | URL | Request,
  init?: RequestInit,
  delays: readonly number[] = HTTP_RETRY_DELAYS_MS,
  statuses: ReadonlySet<number> = TRANSIENT_HTTP_STATUSES,
  headerTimeoutMs?: number,
): Promise<Response> {
  const signal = init?.signal ?? (input instanceof Request ? input.signal : undefined);
  for (let attempt = 0; ; attempt += 1) {
    const response = await fetchRetrying(input, init, FETCH_RETRY_DELAYS_MS, headerTimeoutMs);
    if (
      !statuses.has(response.status) ||
      signal?.aborted ||
      attempt >= delays.length
    ) {
      return response;
    }
    await response.body?.cancel().catch(() => {});
    await sleepWithAbort(delays[attempt], signal);
  }
}
