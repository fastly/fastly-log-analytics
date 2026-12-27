import { isCdnHit } from "./dashboard/cdn-cache";

const FLUSH_DELAY_MS = 5_000;

/** `[hits, hit_bytes, misses, miss_bytes]` per `fos_usage` dataset. */
let pending: Record<string, number[]> = {};
let timer: ReturnType<typeof setTimeout> | undefined;
let endpoint = "/api/telemetry/query";

function datasetOf(key: string): string {
  if (key.includes("processed/ops/")) return "pq_ops";
  return key.includes("processed/rum/") ? "pq_rum" : "pq_request";
}

/**
 * The front VCL serves `/fos/` files straight from storage, so Compute never sees these reads and
 * only the browser can report them. A response carrying `x-fla-vcpu-ms` came through Compute,
 * which records it itself.
 */
export function noteDirectRead(baseUrl: string, key: string, response: Response): void {
  const cdn = response.headers.get("x-fla-cdn-cache");
  if (cdn === null || response.headers.get("x-fla-vcpu-ms") !== null) return;
  const counts = (pending[datasetOf(key)] ??= [0, 0, 0, 0]);
  const at = isCdnHit(cdn) ? 0 : 2;
  counts[at] += 1;
  counts[at + 1] += Number(response.headers.get("content-length")) || 0;
  endpoint = `${baseUrl}/api/telemetry/query`;
  timer ??= setTimeout(flushDirectReads, FLUSH_DELAY_MS);
}

export function flushDirectReads(): void {
  clearTimeout(timer);
  timer = undefined;
  if (Object.keys(pending).length === 0) return;
  const body = JSON.stringify({ direct_reads: pending });
  pending = {};
  void fetch(endpoint, {
    method: "POST",
    credentials: "same-origin",
    headers: { "content-type": "application/json" },
    body,
    keepalive: true,
  }).catch(() => {});
}

export function resetDirectReads(): void {
  clearTimeout(timer);
  timer = undefined;
  pending = {};
  endpoint = "/api/telemetry/query";
}

globalThis.addEventListener?.("pagehide", flushDirectReads);
