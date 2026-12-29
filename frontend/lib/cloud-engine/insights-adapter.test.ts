// @vitest-environment node
import { describe, expect, it, vi } from "vitest";

const queryCloudInsightsMock = vi.fn();

vi.mock("./insight-scans", async () => {
  const actual = await vi.importActual<typeof import("./insight-scans")>("./insight-scans");
  return {
    ...actual,
    queryCloudInsights: (...args: unknown[]) => queryCloudInsightsMock(...args),
  };
});

vi.mock("./metadata-cache", () => ({
  fetchCloudMetadata: vi.fn(async () => new Response(JSON.stringify({ earliest_log_at: null }), { status: 200 })),
}));

import { emptyAgg, type RollupResult } from "./dashboard/rollup-query";
import { CloudBudgetError } from "./range-loader";
import { POSITIVE_STATUS_COVERAGE, UNSAMPLED_INSIGHT_COVERAGE } from "./insights-residual";
import {
  dispatchInsightsRequest,
  handleInsightsWorkOom,
  prepareInsightsWorkScan,
  recordInsightBaseline,
  type InsightsAdapterDeps,
} from "./insights-adapter";

function makeDeps(overrides: Partial<InsightsAdapterDeps> = {}): InsightsAdapterDeps {
  return {
    assertAdapterEpoch: () => {},
    decodeUriStrict: (raw) => raw,
    decodeUriOrRaw: (raw) => raw,
    isAdapterAbortError: () => false,
    isInvalidUriEncodingError: () => false,
    jsonResponse: (body, _req, _debug, status = 200) =>
      new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } }),
    loadServiceRollupFlags: async () => ({ edge_only: false }),
    withLoading: async (_stage, work) => work(),
    rollupAnswer: async () => null,
    prepareCloudScan: async (req) => req,
    dispatchInsightsRead: async () => null,
    parseRequestParams: async (req) => (await req.json()) as Record<string, unknown>,
    resolveRequestMaskIpsAndRole: () => ({ maskIps: false }),
    chunkedScans: new WeakMap(),
    runChunkedPlan: async () => {},
    ...overrides,
  };
}

function makeRollupResult(extra: Partial<RollupResult["rollup"]>): RollupResult {
  return {
    rollup: {
      dims: new Map([["proto", new Map([["h2", { ...emptyAgg(), requests: 100 }]])]]),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map(),
      truncated: new Set(),
      present: new Set(),
      ...extra,
    },
    dataFromMs: Date.UTC(2026, 11, 21, 10, 0, 0),
    dataThroughMs: Date.UTC(2026, 11, 21, 11, 0, 0),
  };
}

describe("insights-adapter sampled baseline guard and windowScoped failure dominance", () => {
  it("propagates sampling metadata and marks baseline-dependent SAMPLED_UNEVALUATED and clean cards not_evaluated", async () => {
    queryCloudInsightsMock.mockResolvedValueOnce({
      window_start: "2026-12-21T11:00:00.000Z",
      window_end: "2026-12-21T12:00:00.000Z",
      baseline_start: "2026-12-21T10:00:00.000Z",
      baseline_end: "2026-12-21T11:00:00.000Z",
      window_hours: 1,
      baseline_hours: 1,
      window_total_requests: 100,
      insights: [
        { id: "latency_regression", title: "Latency", description: "", category: "edge", severity: "warning", summary: "slow", items: [] },
        { id: "error_spikes", title: "Errors", description: "", category: "edge", severity: "clean", summary: "ok", items: [] },
        { id: "ddos_detection_events", title: "DDoS", description: "", category: "security", severity: "clean", summary: "ok", items: [] },
      ],
    });
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ window_size_hrs: 1, baseline_hours: 1, earliest_log_at: "2026-12-21T10:00:00.000Z" }),
    });
    recordInsightBaseline(req, makeRollupResult({ weightsExact: true, minSampleProb: 0.25 }));
    const res = await dispatchInsightsRequest(
      {
        request: req,
        pathname: "/api/insights",
        searchParams: new URLSearchParams(),
        method: "POST",
        read: undefined,
        executeSql: async () => [],
        getPresentColumns: async () => new Set(),
      },
      makeDeps(),
    );
    const body = await res!.json() as {
      sampling?: { weighted: boolean; min_sample_prob: number };
      insights: Array<{ id: string; severity: string; not_evaluated?: { reason: string } }>;
      unevaluated_detectors?: Array<{ id: string; reason: string }>;
    };
    expect(body.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
    expect(body.insights.find((c) => c.id === "latency_regression")?.not_evaluated).toEqual({ reason: "sampling" });
    expect(body.insights.find((c) => c.id === "error_spikes")?.not_evaluated).toEqual({ reason: "sampling" });
    expect(body.insights.find((c) => c.id === "ddos_detection_events")?.not_evaluated).toBeUndefined();
    expect(body.insights.find((c) => c.id === "ddos_detection_events")?.severity).toBe("clean");
    expect(body.unevaluated_detectors).toEqual([
      { id: "latency_regression", reason: "sampling" },
      { id: "error_spikes", reason: "sampling" },
    ]);
  });

  it("does not add sampling when baseline is unsampled_v2 or window sampling is unknown", async () => {
    queryCloudInsightsMock.mockResolvedValueOnce({
      window_start: "2026-12-21T11:00:00.000Z",
      window_end: "2026-12-21T12:00:00.000Z",
      baseline_start: "2026-12-21T10:00:00.000Z",
      baseline_end: "2026-12-21T11:00:00.000Z",
      window_hours: 1,
      baseline_hours: 1,
      window_total_requests: 100,
      insights: [
        { id: "error_spikes", title: "Errors", description: "", category: "edge", severity: "clean", summary: "ok", items: [] },
      ],
    });
    const unsampledReq = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ window_size_hrs: 1, baseline_hours: 1, earliest_log_at: "2026-12-21T10:00:00.000Z" }),
    });
    recordInsightBaseline(
      unsampledReq,
      makeRollupResult({ present: new Set([UNSAMPLED_INSIGHT_COVERAGE]), weightsExact: true }),
    );
    const unsampledBody = await (await dispatchInsightsRequest(
      {
        request: unsampledReq,
        pathname: "/api/insights",
        searchParams: new URLSearchParams(),
        method: "POST",
        read: undefined,
        executeSql: async () => [],
        getPresentColumns: async () => new Set(),
      },
      makeDeps(),
    ))!.json() as { sampling?: unknown; insights: Array<{ not_evaluated?: unknown }> };
    expect(unsampledBody.sampling).toBeUndefined();
    expect(unsampledBody.insights[0].not_evaluated).toBeUndefined();

    queryCloudInsightsMock.mockResolvedValueOnce({
      window_start: "2026-12-21T11:00:00.000Z",
      window_end: "2026-12-21T12:00:00.000Z",
      baseline_start: "2026-12-21T10:00:00.000Z",
      baseline_end: "2026-12-21T11:00:00.000Z",
      window_hours: 1,
      baseline_hours: 1,
      window_total_requests: 100,
      _approx_note: "Request totals cover observed logs only; capture sampling is unknown.",
      insights: [
        { id: "error_spikes", title: "Errors", description: "", category: "edge", severity: "info", summary: "unknown", items: [], not_evaluated: { reason: "sampling" } },
      ],
    });
    const unknownReq = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ window_size_hrs: 1, baseline_hours: 1, earliest_log_at: "2026-12-21T10:00:00.000Z" }),
    });
    recordInsightBaseline(unknownReq, makeRollupResult({ weightsExact: true, minSampleProb: 0.25 }));
    const unknownBody = await (await dispatchInsightsRequest(
      {
        request: unknownReq,
        pathname: "/api/insights",
        searchParams: new URLSearchParams(),
        method: "POST",
        read: undefined,
        executeSql: async () => [],
        getPresentColumns: async () => new Set(),
      },
      makeDeps(),
    ))!.json() as { sampling?: unknown };
    expect(unknownBody.sampling).toBeUndefined();
  });

  it("lets a failed windowScoped summary chunk dominate a full-range raw superset without re-scanning", async () => {
    const baseline = makeRollupResult({
      present: new Set([
        UNSAMPLED_INSIGHT_COVERAGE,
        POSITIVE_STATUS_COVERAGE,
        "ins_url/url",
        "ins_source/url",
        "ins_source/status",
        "ins_source/timestamp",
      ]),
      groups: new Map([
        ["ins_url", new Map([["url", new Map()]])],
      ]),
      weightsExact: true,
    });
    const scannedDetectors: string[][] = [];
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 24,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-20T00:00:00.000Z",
        detectors: ["error_spikes", "credential_enumeration"],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => baseline,
      prepareCloudScan: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        scannedDetectors.push(body.detectors);
        throw new CloudBudgetError("over budget", {
          unit: "bytes",
          needed: 30 * 1024 * 1024,
          limit: 16 * 1024 * 1024,
        });
      },
    });
    const out = await prepareInsightsWorkScan(req, "/api/insights", undefined, 0, deps);
    expect("response" in out).toBe(true);
    const json = await (out as { response: Response }).response.json() as {
      unevaluated_detectors: Array<{ id: string; reason: string }>;
    };
    expect(json.unevaluated_detectors.map((d) => d.id).sort()).toEqual(["credential_enumeration", "error_spikes"]);
    // First call is the combined prepareInsightsScan; after splitting, error_spikes (windowScoped, cols: url, status)
    // fails and must dominate credential_enumeration (full-range raw, cols: ip, url, status) with no extra scan.
    expect(scannedDetectors).toEqual([["error_spikes", "credential_enumeration"], ["error_spikes"]]);
  });

  it("overlaps loadInsightsBaselineRollup with window-only follow-up chunk execution", async () => {
    const baseline = makeRollupResult({
      present: new Set([
        UNSAMPLED_INSIGHT_COVERAGE,
        POSITIVE_STATUS_COVERAGE,
        "ins_url/url",
        "ins_source/url",
        "ins_source/status",
        "ins_source/timestamp",
      ]),
      groups: new Map([["ins_url", new Map([["url", new Map()]])]]),
      weightsExact: true,
    });
    let releaseBaseline!: () => void;
    let baselineStarted = false;
    let windowRanBeforeBaselineResolved = false;
    const baselineGate = new Promise<void>((resolve) => {
      releaseBaseline = resolve;
    });
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 1,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-20T00:00:00.000Z",
        detectors: ["cache_ttl_mismatch", "error_spikes"],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => {
        baselineStarted = true;
        await Promise.race([
          baselineGate,
          new Promise<void>((resolve) => setTimeout(resolve, 100)),
        ]);
        return baseline;
      },
      prepareCloudScan: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        if (body.detectors.length === 2) {
          throw new CloudBudgetError("split", {
            unit: "bytes",
            needed: 20 * 1024 * 1024,
            limit: 16 * 1024 * 1024,
          });
        }
        if (body.detectors.length === 1 && body.detectors[0] === "cache_ttl_mismatch" && baselineStarted) {
          windowRanBeforeBaselineResolved = true;
          releaseBaseline();
        }
        return scanReq;
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-21T11:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-20T11:00:00.000Z",
            baseline_end: "2026-12-21T11:00:00.000Z",
            window_hours: 1,
            baseline_hours: 24,
            window_total_requests: 10,
            insights: body.detectors.map((id) => ({
              id,
              title: id,
              description: "",
              category: "edge",
              severity: "clean",
              summary: "ok",
              items: [],
            })),
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      },
    });
    const out = await handleInsightsWorkOom(
      req,
      new Error("Out of Memory Error"),
      undefined,
      0,
      undefined,
      deps,
    );
    expect(out).not.toBeNull();
    expect(baselineStarted).toBe(true);
    expect(windowRanBeforeBaselineResolved).toBe(true);
    const body = (await out!.json()) as {
      insights: Array<{ id: string }>;
    };
    expect(body.insights.map((c) => c.id).sort()).toEqual(["cache_ttl_mismatch", "error_spikes"]);
  });
});
