import { AdminApiError, adminRequest, getLoggedTraffic, type QuarantineItem } from "./telemetry/admin";

// High-Scale's sustained-loss rule (log_accounting.py): 2+ consecutive completed buckets at a 5%+ gap.
const LOSS_THRESHOLD = 0.05;
const MIN_RUN = 2;

type Bucket = { ts: string; gap: number; gap_pct: number };

function sustainedLoss(buckets: Bucket[]) {
  let longest: Bucket[] = [];
  let run: Bucket[] = [];
  for (const bucket of [...buckets, null]) {
    if (bucket && bucket.gap_pct >= LOSS_THRESHOLD) {
      run.push(bucket);
      continue;
    }
    if (run.length >= MIN_RUN && run.length > longest.length) longest = run;
    run = [];
  }
  if (!longest.length) return null;
  return {
    started_at: longest[0].ts,
    n_buckets: longest.length,
    max_gap_pct: Math.max(...longest.map((bucket) => bucket.gap_pct)),
    total_lost_lines: longest.reduce((total, bucket) => total + bucket.gap, 0),
  };
}

function emptyLogAccountingResponse(fromTs: string, toTs: string, reason: string) {
  return {
    available: false,
    reason,
    by: "day" as const,
    from_ts: fromTs,
    to_ts: toTs,
    buckets: [],
    totals: {
      fastly_requests: 0,
      our_rows: 0,
      gap: 0,
      gap_pct: 0,
      worst_bucket_ts: null,
      worst_bucket_gap_pct: null,
    },
    sustained_loss: null,
    catchup: null,
    measurement_basis: "native_sample_adjusted_daily",
  };
}

export async function cloudLogAccounting(request: Request): Promise<Response> {
  const hours = Math.min(720, Math.max(24, Number(new URL(request.url).searchParams.get("hours")) || 24));
  let traffic;
  try {
    traffic = await getLoggedTraffic(request.signal);
  } catch (error) {
    if (error instanceof AdminApiError && error.status !== 401 && error.status !== 403) {
      const nowS = Math.floor(Date.now() / 1000);
      return Response.json(
        emptyLogAccountingResponse(
          new Date((nowS - hours * 3600) * 1000).toISOString(),
          new Date(nowS * 1000).toISOString(),
          error.message || "Fastly logged traffic accounting is unavailable for this service.",
        ),
      );
    }
    throw error;
  }
  const from = Math.max(traffic.from, traffic.to - hours * 3600);
  const range = traffic.days.filter((day) => day.day >= from && day.day < traffic.to);
  // Compute keeps raw traffic for cost estimates, even before the deployed sampling policy.
  const first = range.findIndex((day) => day.expected_rows != null);
  const days = first < 0 ? [] : range.slice(first);
  if (!days.length || days.some((day) => day.expected_rows == null || day.ingested_rows == null)) {
    return Response.json(
      emptyLogAccountingResponse(
        new Date(from * 1000).toISOString(),
        new Date(traffic.to * 1000).toISOString(),
        "Daily sample-adjusted request and ingested-row counts are not both available for this period.",
      ),
    );
  }
  const buckets = days.map((day) => {
    const expected = Number(day.expected_rows);
    const rows = Number(day.ingested_rows);
    const gap = Math.max(0, expected - rows);
    const fileCount = Number((day as { file_count?: unknown }).file_count ?? 0);
    return {
      ts: new Date(day.day * 1000).toISOString(),
      fastly_requests: expected,
      our_rows: rows,
      file_count: Number.isFinite(fileCount) ? fileCount : 0,
      gap,
      gap_pct: expected ? gap / expected : 0,
    };
  });
  const expected = buckets.reduce((total, bucket) => total + bucket.fastly_requests, 0);
  const rows = buckets.reduce((total, bucket) => total + bucket.our_rows, 0);
  const gap = Math.max(0, expected - rows);
  const worst = [...buckets].sort((a, b) => b.gap_pct - a.gap_pct)[0];
  return Response.json({
    available: true,
    by: "day",
    from_ts: new Date(days[0].day * 1000).toISOString(),
    to_ts: new Date(traffic.to * 1000).toISOString(),
    buckets,
    totals: {
      fastly_requests: expected,
      our_rows: rows,
      gap,
      gap_pct: expected ? gap / expected : 0,
      worst_bucket_ts: worst?.ts ?? null,
      worst_bucket_gap_pct: worst?.gap_pct ?? null,
    },
    // Native days are complete UTC days, so every bucket counts.
    sustained_loss: sustainedLoss(buckets),
    catchup: null,
    measurement_basis: "native_sample_adjusted_daily",
  });
}

export async function cloudQuarantine(request: Request): Promise<Response> {
  const items: QuarantineItem[] = [];
  let cursor: string | null = null;
  for (let pageIndex = 0; ; pageIndex++) {
    if (pageIndex >= 32) throw new Error("Cloud quarantine listing exceeds the browser page budget");
    request.signal.throwIfAborted();
    const page: { items: QuarantineItem[]; next_cursor?: string | null; complete: boolean } = await adminRequest(
      `/api/admin/quarantine${cursor ? `?cursor=${encodeURIComponent(cursor)}` : ""}`, { signal: request.signal },
    );
    items.push(...page.items);
    if (page.complete) break;
    if (!page.next_cursor || page.next_cursor === cursor) throw new Error("Cloud quarantine listing is incomplete");
    cursor = page.next_cursor;
  }
  const mapped = items.map((item, index) => ({
    id: index + 1,
    source_type: item.key.includes("/rum/") ? "rum" : "request",
    original_key: item.key,
    byte_length: item.size ?? 0,
    line_ordinal: null,
    byte_offset: null,
    error_category: item.status,
    error_text: item.reason ?? "",
    sha256: "",
    quarantined_at: item.quarantined_at ?? item.first_seen,
    native_record: item.record,
    native_key: item.key,
    evidence_metadata_available: false,
  }));
  const url = new URL(request.url);
  if (url.pathname.endsWith("/summary")) {
    const times = mapped.map((item) => item.quarantined_at).filter((value): value is string => typeof value === "string").sort();
    return Response.json({
      total_items: mapped.length,
      total_bytes: mapped.reduce((total, item) => total + Number(item.byte_length), 0),
      request_items: mapped.filter((item) => item.source_type === "request").length,
      rum_items: mapped.filter((item) => item.source_type === "rum").length,
      oldest_at: times[0] ?? null, newest_at: times.at(-1) ?? null,
      category_counts: mapped.reduce<Record<string, number>>((counts, item) => {
        counts[String(item.error_category)] = (counts[String(item.error_category)] ?? 0) + 1;
        return counts;
      }, {}),
    });
  }
  const category = url.searchParams.get("error_category");
  const filtered = category ? mapped.filter((item) => item.error_category === category) : mapped;
  const offset = Math.max(0, Number(url.searchParams.get("offset")) || 0);
  const limit = Math.min(1000, Math.max(1, Number(url.searchParams.get("limit")) || 20));
  return Response.json({ items: filtered.slice(offset, offset + limit), total: filtered.length });
}
