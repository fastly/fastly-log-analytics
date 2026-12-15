/**
 * Every Fastly cache hit state starts with `HIT` (`HIT`, `HIT-STALE`, `HIT-CLUSTER`,
 * `HIT-SYNTH`, etc.). Counting only exact `"HIT"` undercounts stale-while-revalidate
 * and cluster hits on `/fos/*` and `/api/file` responses.
 */
export function isCdnHit(cdn: string | null | undefined): boolean {
  if (!cdn) return false;
  return cdn
    .split(",")
    .some((part) => part.trim().toUpperCase().startsWith("HIT"));
}
