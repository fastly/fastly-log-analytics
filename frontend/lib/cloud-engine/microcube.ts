

export interface MicrocubeBucket {
  pop: string;
  status_class: string;
  cache_status: string;
  requests: number;
  bytes: number;
  sum_elapsed_us: number;
  count_elapsed: number;
  sum_ttfb_us: number;
  count_ttfb: number;
}

export interface MicrocubeResponse {
  microcube_version: number;
  buckets: MicrocubeBucket[];
  rows_scanned: number;
  files_scanned: number;
  partial: boolean;
  limit_reason: string | null;
}

export type MicrocubeFilterInput =
  | { column: string; operator: string; value: string | number }[]
  | Record<string, { mode?: string; values?: readonly unknown[] } | undefined>;

function normalizeFilters(
  filters: MicrocubeFilterInput | undefined,
): { column: string; operator: string; value: string | number }[] | null {
  if (!filters) return null;
  if (Array.isArray(filters)) {
    return filters.length > 0 ? filters : null;
  }
  const entries = Object.entries(filters).filter(([, spec]) => spec && Array.isArray(spec.values) && spec.values.length > 0);
  if (entries.length === 0) return null;
  const out: { column: string; operator: string; value: string | number }[] = [];
  for (const [col, spec] of entries) {
    if (!spec || spec.mode !== "include" || !spec.values || spec.values.length !== 1) {
      return null;
    }
    const v = spec.values[0];
    if (typeof v !== "string" && typeof v !== "number") return null;
    out.push({ column: col === "cache" ? "cache_status" : col, operator: "=", value: v });
  }
  return out;
}

export function isEligibleMicrocubeFilter(filters: MicrocubeFilterInput | undefined): boolean {
  const normalized = normalizeFilters(filters);
  if (!normalized || normalized.length === 0) return false;
  const allowed = new Set(["pop", "status", "cache_status"]);
  for (const f of normalized) {
    if (!allowed.has(f.column) || f.operator !== "=") {
      return false;
    }
  }
  return true;
}

export function mergeMicrocubeBuckets(dst: MicrocubeBucket[], src: MicrocubeBucket[]): MicrocubeBucket[] {
  const map = new Map<string, MicrocubeBucket>();
  for (const b of dst) {
    map.set(`${b.pop}|${b.status_class}|${b.cache_status}`, { ...b });
  }
  for (const b of src) {
    const key = `${b.pop}|${b.status_class}|${b.cache_status}`;
    const existing = map.get(key);
    if (existing) {
      existing.requests += b.requests;
      existing.bytes += b.bytes;
      existing.sum_elapsed_us += b.sum_elapsed_us;
      existing.count_elapsed += b.count_elapsed;
      existing.sum_ttfb_us += b.sum_ttfb_us;
      existing.count_ttfb += b.count_ttfb;
    } else {
      map.set(key, { ...b });
    }
  }
  return Array.from(map.values());
}

export async function queryEdgeMicrocube(
  startMs: number,
  endMs: number,
  keys: string[],
  filters: MicrocubeFilterInput | undefined,
  signal?: AbortSignal
): Promise<MicrocubeResponse> {
  const normalized = normalizeFilters(filters) ?? undefined;
  const req: Record<string, unknown> = {
    keys,
    from_ms: startMs,
    to_ms: endMs,
    pop: normalized?.find(f => f.column === "pop")?.value ?? null,
    status_class: normalized?.find(f => f.column === "status")?.value ?? null,
    cache_status: normalized?.find(f => f.column === "cache_status")?.value ?? null,
  };

  if (req.status_class) {
      const s = Number(req.status_class);
      if (s >= 200 && s < 300) req.status_class = "2xx";
      else if (s >= 300 && s < 400) req.status_class = "3xx";
      else if (s >= 400 && s < 500) req.status_class = "4xx";
      else if (s >= 500 && s < 600) req.status_class = "5xx";
      else req.status_class = "other";
  }

  const response = await fetch("/api/microcube", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(req),
    signal,
  });
  if (!response.ok) {
    throw new Error(`Microcube error: ${response.status}`);
  }
  return await response.json();
}

export function aggregateMicrocubeToNetworkQuality(buckets: MicrocubeBucket[]): Record<string, unknown> {
  let totalRequests = 0;
  let totalBytes = 0;
  let errorRequests = 0;
  let cacheHits = 0;
  let ttfbSum = 0;
  let ttfbCount = 0;
  let elapsedSum = 0;
  let elapsedCount = 0;

  for (const b of buckets) {
    totalRequests += b.requests;
    totalBytes += b.bytes;
    if (b.status_class === "5xx") {
      errorRequests += b.requests;
    }
    if (b.cache_status.startsWith("HIT")) {
      cacheHits += b.requests;
    }
    ttfbSum += b.sum_ttfb_us;
    ttfbCount += b.count_ttfb;
    elapsedSum += b.sum_elapsed_us;
    elapsedCount += b.count_elapsed;
  }

  return {
    summary: {
      total_requests: totalRequests,
      avg_throughput_mbps: elapsedCount ? (totalBytes * 8) / (elapsedSum) : 0, // mbps approximation
      avg_rtt_ms: ttfbCount ? (ttfbSum / ttfbCount / 1000) : 0,
      error_pct: totalRequests ? (errorRequests / totalRequests) * 100 : 0,
      cache_hit_rate: totalRequests ? (cacheHits / totalRequests) * 100 : 0,
    }
  };
}
