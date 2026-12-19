// @vitest-environment node
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it, vi } from "vitest";
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["edge", "rid", "prid", "pop"]),
  cloudServiceFlags: async () => ({
    serviceId: "default",
    activeIds: new Set(["edge", "rid", "prid", "pop"]),
    edgeOnly: false,
    cmcdEnabled: false,
  }),
}));
import { parquetWriteBuffer } from "hyparquet-writer";
import { markCacheClassified } from "./dashboard/rollup-query";
import { fixtureSourceMarker, getDuckDBEngine } from "./dashboard/test-fixtures";
import { handleOriginRequest, type OriginAggregatesResponse } from "./origin";
import { ORIGIN_RESIDUAL } from "./origin-residual";
import { originAggregatesFromRollup, type OriginRollupBody } from "./origin-rollup";

type CorpusRow = {
  timestamp: string;
  ts_ms: number;
  url: string;
  cache: string;
  status: number | null;
  ost: number | null;
  ottfb: number | null;
  ottlb: number | null;
  elapsed: number | null;
  ttfb: number | null;
  oconnect_ms: number | null;
  obytes: number | null;
  oip: string | null;
  pop: string | null;
  edge: boolean | null;
  sample_prob: number | null;
  sample_rate: number | null;
};

type OriginParityCorpus = {
  service_id: string;
  start_time: string;
  end_time: string;
  bucket_minutes: number;
  slow_urls_min_requests: number;
  captured_fields: string[];
  rows: CorpusRow[];
  discrepancy_probes: {
    oip_dash_rows: CorpusRow[];
    negative_obytes_rows: CorpusRow[];
    null_edge_rows: CorpusRow[];
    ttlb_miss_count_rows: CorpusRow[];
  };
  expected_exact: {
    summary: {
      has_data: boolean;
      total_misses: number;
      total_passes: number;
      origin_error_rate_rounded_4: number;
    };
    timeseries_ttfb_5m: Array<{ bucket_ms: number; miss_count: number }>;
    slow_urls_counts_and_order: Array<[string, number]>;
    status_codes: Record<string, { count: number; pct_rounded_2: number }>;
    path_breakdown: {
      shielding_detected: boolean;
      requests_by_edge: Record<string, number>;
    };
    pop_latency: Record<string, { requests: number; elevated: boolean }>;
    ip_health: Record<string, { requests: number; error_pct: number }>;
  };
  expected_percentiles: {
    cloud_quantile_cont: {
      summary: Record<string, number>;
      timeseries_ttfb_5m_p95_ms: number[];
      slow_urls: Record<string, { p50_ms: number; p95_ms: number; p99_ms: number }>;
      path_breakdown: Record<string, { p50_ms: number; p95_ms: number }>;
      pop_latency: Record<string, { p50_ms: number; p95_ms: number }>;
      ip_health: Record<string, { p50_ms: number; p95_ms: number }>;
    };
  };
};

const corpus = JSON.parse(
  readFileSync(resolve(__dirname, "../../../tests/contract/fixtures/origin_parity_corpus.json"), "utf8"),
) as OriginParityCorpus;

const ALL_SECTIONS = [
  "summary",
  "timeseries",
  "slow_urls",
  "status_codes",
  "path_breakdown",
  "pop_latency",
  "ip_health",
] as const;

function toParquetBuffer(rows: readonly CorpusRow[], capturedFields: readonly string[]): ArrayBuffer {
  const marker = fixtureSourceMarker(capturedFields);
  const optBigInt = (v: number | null) => (v === null ? null : BigInt(v));
  const columnData = [
    { name: "_fla_source_fields_v1", type: "STRING" as const, data: rows.map(() => marker) },
    { name: "timestamp", type: "TIMESTAMP" as const, data: rows.map((r) => new Date(r.ts_ms)) },
    { name: "ts_ms", type: "INT64" as const, data: rows.map((r) => BigInt(r.ts_ms)) },
    { name: "url", type: "STRING" as const, data: rows.map((r) => r.url) },
    { name: "cache", type: "STRING" as const, data: rows.map((r) => r.cache) },
    { name: "status", type: "INT64" as const, data: rows.map((r) => optBigInt(r.status)) },
    { name: "ost", type: "INT64" as const, data: rows.map((r) => optBigInt(r.ost)) },
    { name: "ottfb", type: "DOUBLE" as const, data: rows.map((r) => r.ottfb) },
    { name: "ottlb", type: "DOUBLE" as const, data: rows.map((r) => r.ottlb) },
    { name: "elapsed", type: "INT64" as const, data: rows.map((r) => optBigInt(r.elapsed)) },
    { name: "ttfb", type: "DOUBLE" as const, data: rows.map((r) => r.ttfb) },
    { name: "oconnect_ms", type: "INT64" as const, data: rows.map((r) => optBigInt(r.oconnect_ms)) },
    { name: "obytes", type: "INT64" as const, data: rows.map((r) => optBigInt(r.obytes)) },
    { name: "oip", type: "STRING" as const, data: rows.map((r) => r.oip) },
    { name: "pop", type: "STRING" as const, data: rows.map((r) => r.pop) },
    { name: "edge", type: "BOOLEAN" as const, data: rows.map((r) => r.edge) },
    { name: "sample_prob", type: "DOUBLE" as const, data: rows.map((r) => r.sample_prob) },
    { name: "sample_rate", type: "DOUBLE" as const, data: rows.map((r) => r.sample_rate) },
  ].filter(
    (col) =>
      col.name === "timestamp" ||
      col.name === "ts_ms" ||
      col.name === "_fla_source_fields_v1" ||
      col.data.some((v) => v !== null),
  );
  return parquetWriteBuffer({ codec: "SNAPPY", columnData });
}

async function runRawOrigin(
  rows: readonly CorpusRow[],
  body: Record<string, unknown>,
): Promise<OriginAggregatesResponse> {
  const engine = getDuckDBEngine();
  const lease = engine.lease([{ id: "sample_rate", type: "number" }]);
  try {
    await lease.ingestFile("origin-parity", "origin-parity.parquet", toParquetBuffer(rows, corpus.captured_fields));
    const response = await handleOriginRequest(
      new Request("https://example.test/api/origin/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      }),
      undefined,
      undefined,
      lease.readContext(),
    );
    return (await response!.json()) as OriginAggregatesResponse;
  } finally {
    lease.release();
    await engine.reset();
  }
}

async function runRollupOrigin(rows: readonly CorpusRow[], body: OriginRollupBody) {
  const fromMs = Date.parse(corpus.start_time);
  const toMs = Date.parse(corpus.end_time);
  const acc = ORIGIN_RESIDUAL.accumulate(fromMs, toMs);
  await acc.add(toParquetBuffer(rows, corpus.captured_fields));
  const rollup = markCacheClassified(acc.finish());
  return originAggregatesFromRollup({ rollup, dataFromMs: fromMs, dataThroughMs: toMs }, body)!;
}

describe("origin golden-corpus parity (Cloud origin.ts and origin-rollup.ts)", () => {
  const baseBody = {
    start_time: corpus.start_time,
    end_time: corpus.end_time,
    bucket_minutes: corpus.bucket_minutes,
    slow_urls_min_requests: corpus.slow_urls_min_requests,
    slow_urls_limit: 20,
    timeseries_metric: "ttfb",
    timeseries_percentile: "p95",
    sections: [...ALL_SECTIONS],
  };

  it("matches exact counts, status breakdown, error rate, unweighted sample_rate, synthetic 204 filtering, and QUANTILE_CONT percentiles on raw DuckDB", async () => {
    const exp = corpus.expected_exact;
    const cloudQ = corpus.expected_percentiles.cloud_quantile_cont;
    const res = await runRawOrigin(corpus.rows, baseBody);

    expect(res.has_data).toBe(exp.summary.has_data);
    expect(res.summary).toMatchObject({
      has_data: exp.summary.has_data,
      total_misses: exp.summary.total_misses,
      total_passes: exp.summary.total_passes,
      origin_error_rate: exp.summary.origin_error_rate_rounded_4,
      ...cloudQ.summary,
    });

    expect(res.timeseries.series.map((p) => ({ bucket_ms: Date.parse(p.time), miss_count: p.miss_count }))).toEqual(
      exp.timeseries_ttfb_5m,
    );
    expect(res.timeseries.series.map((p) => p.value)).toEqual(cloudQ.timeseries_ttfb_5m_p95_ms);

    expect(res.slow_urls.rows.map((r) => [r.url, r.requests])).toEqual(exp.slow_urls_counts_and_order);
    for (const row of res.slow_urls.rows) {
      expect(row).toMatchObject(cloudQ.slow_urls[row.url]);
    }

    const statusMap = Object.fromEntries(
      res.status_codes.rows.map((r) => [String(r.status), { count: r.count, pct_rounded_2: r.pct }]),
    );
    expect(statusMap).toEqual(exp.status_codes);

    expect(res.path_breakdown.shielding_detected).toBe(exp.path_breakdown.shielding_detected);
    expect(Object.fromEntries(res.path_breakdown.rows.map((r) => [String(r.edge), r.requests]))).toEqual(
      exp.path_breakdown.requests_by_edge,
    );
    for (const row of res.path_breakdown.rows) {
      expect({ p50_ms: row.p50_ms, p95_ms: row.p95_ms }).toEqual(cloudQ.path_breakdown[String(row.edge)]);
    }

    expect(
      Object.fromEntries(res.pop_latency.rows.map((r) => [r.pop, { requests: r.requests, elevated: r.elevated }])),
    ).toEqual(exp.pop_latency);
    for (const row of res.pop_latency.rows) {
      expect({ p50_ms: row.p50_ms, p95_ms: row.p95_ms }).toEqual(cloudQ.pop_latency[row.pop]);
    }

    expect(
      Object.fromEntries(res.ip_health.rows.map((r) => [r.oip, { requests: r.requests, error_pct: r.error_pct }])),
    ).toEqual(exp.ip_health);
    for (const row of res.ip_health.rows) {
      expect({ p50_ms: row.p50_ms, p95_ms: row.p95_ms }).toEqual(cloudQ.ip_health[row.oip]);
    }
  });

  it("matches exact counts, error rate, status breakdown, and elevated POP flags via origin-rollup.ts (ORIGIN_RESIDUAL)", async () => {
    const exp = corpus.expected_exact;
    const rollupSections = ALL_SECTIONS.filter((s) => s !== "ip_health");
    const rollupRes = await runRollupOrigin(corpus.rows, { ...baseBody, sections: rollupSections });
    expect(rollupRes).not.toBeNull();
    // Mixed ottfb / null-ottfb fallback causes latencyHistogram() to defer ip_health to raw DuckDB.
    expect(await runRollupOrigin(corpus.rows, { ...baseBody, sections: ["ip_health"] })).toBeNull();

    expect(rollupRes.summary.total_misses).toBe(exp.summary.total_misses);
    expect(rollupRes.summary.total_passes).toBe(exp.summary.total_passes);
    expect(rollupRes.summary.origin_error_rate).toBe(exp.summary.origin_error_rate_rounded_4);
    expect(rollupRes.slow_urls.rows.map((r) => [r.url, r.requests])).toEqual(exp.slow_urls_counts_and_order);
    expect(
      Object.fromEntries(
        rollupRes.status_codes.rows.map((r) => [String(r.status), { count: r.count, pct_rounded_2: r.pct }]),
      ),
    ).toEqual(exp.status_codes);
    expect(rollupRes.path_breakdown.shielding_detected).toBe(exp.path_breakdown.shielding_detected);
    expect(Object.fromEntries(rollupRes.path_breakdown.rows.map((r) => [String(r.edge), r.requests]))).toEqual(
      exp.path_breakdown.requests_by_edge,
    );
    expect(
      Object.fromEntries(rollupRes.pop_latency.rows.map((r) => [r.pop, { requests: r.requests, elevated: r.elevated }])),
    ).toEqual(exp.pop_latency);
  });

  // origin-rollup.ts:226,245 writes agg.hists[key].count() (12 in 08:05 bucket: 7 MISS + 4 PASS + 1 HIT-REFRESH) into miss_count.
  it.fails("reports exact MISS-only timeseries.miss_count in origin-rollup.ts", async () => {
    const rollupRes = await runRollupOrigin(corpus.rows, { ...baseBody, sections: ["timeseries"] });
    expect(rollupRes).not.toBeNull();
    expect(rollupRes.timeseries.series.map((p) => ({ bucket_ms: Date.parse(p.time), miss_count: p.miss_count }))).toEqual(
      corpus.expected_exact.timeseries_ttfb_5m,
    );
  });

  it("documents current Cloud edge-case semantics that diverge from High-Scale origin.py", async () => {
    const dashRes = await runRawOrigin(corpus.discrepancy_probes.oip_dash_rows, {
      ...baseBody,
      sections: ["ip_health"],
    });
    expect(dashRes.ip_health.rows).toEqual([]);

    const negObytesRes = await runRawOrigin(corpus.discrepancy_probes.negative_obytes_rows, {
      ...baseBody,
      sections: ["summary"],
    });
    expect(negObytesRes.summary.obytes_p50).toBe(-1);

    const nullEdgeRes = await runRawOrigin(corpus.discrepancy_probes.null_edge_rows, {
      ...baseBody,
      sections: ["path_breakdown"],
    });
    expect(nullEdgeRes.path_breakdown.rows.map((r) => r.edge)).toEqual([null]);

    const ttlbRes = await runRawOrigin(corpus.discrepancy_probes.ttlb_miss_count_rows, {
      ...baseBody,
      timeseries_metric: "ttlb",
      sections: ["timeseries"],
    });
    expect(ttlbRes.timeseries.series[0]?.miss_count).toBe(1);

    const noSummaryRes = await runRawOrigin(corpus.rows, {
      ...baseBody,
      sections: ["status_codes"],
    });
    expect(noSummaryRes.status_codes.has_data).toBe(true);
    expect(noSummaryRes.has_data).toBe(true);

    const defaultMinRes = await runRawOrigin(corpus.rows, {
      start_time: corpus.start_time,
      end_time: corpus.end_time,
      sections: ["slow_urls"],
    });
    expect(defaultMinRes.slow_urls.rows).toEqual([]);
  });
});
