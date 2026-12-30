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

import type { DuckDBReadContext } from "./dashboard/duckdb";
import { emptyAgg, SHIELD_ROUTE_PROOF, type RollupResult } from "./dashboard/rollup-query";
import { CloudBudgetError } from "./range-loader";
import { POSITIVE_STATUS_COVERAGE, UNSAMPLED_INSIGHT_COVERAGE } from "./insights-residual";
import {
  dispatchInsightsRequest,
  dispatchInsightsWithFallback,
  FOLLOWUP_PROJECTION_BYTES,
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

  it("splits mixed follow-up chunks so one status-deferred detector does not discard the baseline for covered detectors", async () => {
    const baseline = makeRollupResult({
      present: new Set([
        UNSAMPLED_INSIGHT_COVERAGE,
        "dims/city",
        "ins_source/city",
        "ins_source/country",
        "ins_source/p_type",
        "ins_source/asn",
        "ins_source/url",
        "ins_source/status",
        "ins_url/url",
        "urls/url",
        "all_fields/p_type",
        "all_fields/asn",
      ]),
      fields: new Map([
        ["p_type", new Map([["residential", 100]])],
        ["asn", new Map([["13335", 100]])],
      ]),
      fieldTotals: new Map([["p_type", 100]]),
      groups: new Map([
        ["dims", new Map([["city", new Map()]])],
        ["ins_url", new Map([["url", new Map()]])],
        ["urls", new Map([["url", new Map()]])],
      ]),
      uncutGroups: new Set(["dims/city", "all_fields/p_type", "all_fields/asn"]),
      weightsExact: true,
    });
    const scanCalls: Array<{
      detectors: string[];
      hasBaseline: boolean;
      windowOnly: boolean;
    }> = [];
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 24,
        baseline_hours: 168,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: [
          "proxy_surge",
          "asn_concentration",
          "city_surges",
          "ddos_detection_events",
          "error_spikes",
        ],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => baseline,
      prepareCloudScan: async (scanReq, insightBaseline) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        const windowOnly = scanReq.headers.get("x-fla-insights-window-only") === "1";
        scanCalls.push({
          detectors: body.detectors,
          hasBaseline: insightBaseline !== undefined,
          windowOnly,
        });
        if (!insightBaseline && !windowOnly) {
          throw new CloudBudgetError("raw over budget", {
            unit: "bytes",
            needed: 24 * 1024 * 1024,
            limit: 16 * 1024 * 1024,
          });
        }
        return scanReq;
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-20T12:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-13T12:00:00.000Z",
            baseline_end: "2026-12-20T12:00:00.000Z",
            window_hours: 24,
            baseline_hours: 168,
            window_total_requests: 100,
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
    const out = await prepareInsightsWorkScan(req, "/api/insights", undefined, 0, deps);
    expect("response" in out).toBe(true);
    const body = (await (out as { response: Response }).response.json()) as {
      insights: Array<{ id: string; not_evaluated?: { reason: string } }>;
      unevaluated_detectors: Array<{ id: string; reason: string }>;
    };
    expect(scanCalls.some((c) => c.detectors.length === 5 && !c.hasBaseline && !c.windowOnly)).toBe(false);
    expect(scanCalls).toContainEqual({
      detectors: ["ddos_detection_events"],
      hasBaseline: false,
      windowOnly: true,
    });
    expect(scanCalls.some((c) =>
      c.hasBaseline &&
      ["proxy_surge", "asn_concentration", "city_surges"].every((id) => c.detectors.includes(id)) &&
      !c.detectors.includes("error_spikes"),
    )).toBe(true);
    expect(scanCalls).toContainEqual({
      detectors: ["error_spikes"],
      hasBaseline: false,
      windowOnly: false,
    });
    for (const id of ["proxy_surge", "asn_concentration", "city_surges", "ddos_detection_events"]) {
      expect(body.insights.find((c) => c.id === id)?.not_evaluated).toBeUndefined();
    }
    expect(body.unevaluated_detectors).toEqual([
      expect.objectContaining({ id: "error_spikes", reason: "scan_budget" }),
    ]);
  });

  it("isolates shield_path_degradation from baseline-eligible siblings even when shield_routes is present", async () => {
    const baseline = makeRollupResult({
      present: new Set([
        UNSAMPLED_INSIGHT_COVERAGE,
        "shield_routes/route",
        "series5/origin",
        "ins_source/rid",
        "ins_source/prid",
        "ins_source/edge",
        "ins_source/pop",
        "ins_source/ottfb",
        "ins_source/p_type",
        "ins_source/asn",
        "all_fields/p_type",
        "all_fields/asn",
      ]),
      fields: new Map([
        ["p_type", new Map([["residential", 100]])],
        ["asn", new Map([["13335", 100]])],
      ]),
      fieldTotals: new Map([["p_type", 100]]),
      groups: new Map([
        ["shield_routes", new Map([["route", new Map()]])],
      ]),
      uncutGroups: new Set([SHIELD_ROUTE_PROOF, "all_fields/p_type", "all_fields/asn"]),
      weightsExact: true,
    });
    const scanCalls: Array<{ detectors: string[]; hasBaseline: boolean }> = [];
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 24,
        baseline_hours: 168,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: ["proxy_surge", "asn_concentration", "shield_path_degradation"],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => baseline,
      prepareCloudScan: async (scanReq, insightBaseline) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        scanCalls.push({ detectors: body.detectors, hasBaseline: insightBaseline !== undefined });
        if (!insightBaseline) {
          throw new CloudBudgetError("raw over budget", {
            unit: "bytes",
            needed: 28 * 1024 * 1024,
            limit: 16 * 1024 * 1024,
          });
        }
        return scanReq;
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-20T12:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-13T12:00:00.000Z",
            baseline_end: "2026-12-20T12:00:00.000Z",
            window_hours: 24,
            baseline_hours: 168,
            window_total_requests: 100,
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
    const out = await prepareInsightsWorkScan(req, "/api/insights", undefined, 0, deps);
    expect("response" in out).toBe(true);
    const body = (await (out as { response: Response }).response.json()) as {
      insights: Array<{ id: string; not_evaluated?: { reason: string } }>;
      unevaluated_detectors: Array<{ id: string; reason: string }>;
    };
    expect(scanCalls.some((c) => c.detectors.length === 3 && !c.hasBaseline)).toBe(false);
    expect(scanCalls.some((c) => c.detectors.includes("proxy_surge") && c.hasBaseline)).toBe(true);
    expect(scanCalls.some((c) => c.detectors.includes("asn_concentration") && c.hasBaseline)).toBe(true);
    expect(scanCalls).toContainEqual({ detectors: ["shield_path_degradation"], hasBaseline: false });
    expect(body.insights.find((c) => c.id === "proxy_surge")?.not_evaluated).toBeUndefined();
    expect(body.insights.find((c) => c.id === "asn_concentration")?.not_evaluated).toBeUndefined();
    expect(body.unevaluated_detectors).toEqual([
      expect.objectContaining({ id: "shield_path_degradation", reason: "scan_budget" }),
    ]);
  });

  it("reports each starved card's own byte need and remaining budget without inflating by spent bytes", async () => {
    const mib = 1024 * 1024;
    const baseline = makeRollupResult({
      present: new Set([
        UNSAMPLED_INSIGHT_COVERAGE,
        "ins_source/cache",
        "ins_source/p_type",
        "ins_source/asn",
        "ins_source/ddos_detected",
        "ins_source/ip",
        "ins_source/url",
        "all_fields/cache",
        "all_fields/p_type",
        "all_fields/asn",
        "all_fields/ddos_detected",
      ]),
      fields: new Map([
        ["p_type", new Map([["residential", 100]])],
        ["asn", new Map([["13335", 100]])],
      ]),
      fieldTotals: new Map([["p_type", 100]]),
      uncutGroups: new Set(["all_fields/cache", "all_fields/p_type", "all_fields/asn", "all_fields/ddos_detected"]),
      weightsExact: true,
    });
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 6,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: ["cache_hit_cliff", "proxy_surge"],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => baseline,
      prepareCloudScan: async (scanReq, _insightBaseline, _epoch, followUpBudget) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        if (body.detectors.length === 2) {
          throw new CloudBudgetError("combined over budget", {
            unit: "bytes",
            needed: 19 * mib,
            limit: FOLLOWUP_PROJECTION_BYTES,
          });
        }
        if (body.detectors[0] === "proxy_surge") {
          if (followUpBudget) followUpBudget.measured = 15.75 * mib;
          return scanReq;
        }
        const remaining = followUpBudget?.remaining ?? FOLLOWUP_PROJECTION_BYTES;
        throw new CloudBudgetError("cache over remaining", {
          unit: "bytes",
          needed: 0.5 * mib,
          limit: remaining,
        });
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-21T06:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-20T06:00:00.000Z",
            baseline_end: "2026-12-21T06:00:00.000Z",
            window_hours: 6,
            baseline_hours: 24,
            window_total_requests: 100,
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
    const out = await prepareInsightsWorkScan(req, "/api/insights", undefined, 0, deps);
    expect("response" in out).toBe(true);
    const body = (await (out as { response: Response }).response.json()) as {
      insights: Array<{ id: string; summary: string; not_evaluated?: { reason: string; unit: string; needed: number; limit: number } }>;
      unevaluated_detectors: Array<{ id: string; reason: string; unit: string; needed: number; limit: number }>;
    };
    const cache = body.insights.find((c) => c.id === "cache_hit_cliff")!;
    expect(cache.not_evaluated).toEqual({
      reason: "scan_budget",
      unit: "bytes",
      needed: 0.5 * mib,
      limit: 0.25 * mib,
    });
    expect(cache.summary).toContain("0.5 MiB");
    expect(cache.summary).toContain("0.3 MiB");
    expect(cache.summary).not.toContain("16.3 MiB");
    expect(cache.summary).toContain("remaining browser scan budget");
  });

  it("reports exhausted budget accurately instead of reusing the combined batch's byte requirement", async () => {
    const mib = 1024 * 1024;
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 6,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: ["cache_hit_cliff", "proxy_surge"],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => null,
      prepareCloudScan: async (scanReq, _insightBaseline, _epoch, followUpBudget) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        if (body.detectors.length === 2) {
          throw new CloudBudgetError("combined over budget", {
            unit: "bytes",
            needed: 24 * mib,
            limit: FOLLOWUP_PROJECTION_BYTES,
          });
        }
        if (followUpBudget) followUpBudget.measured = FOLLOWUP_PROJECTION_BYTES;
        return scanReq;
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-21T06:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-20T06:00:00.000Z",
            baseline_end: "2026-12-21T06:00:00.000Z",
            window_hours: 6,
            baseline_hours: 24,
            window_total_requests: 100,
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
    const out = await prepareInsightsWorkScan(req, "/api/insights", undefined, 0, deps);
    expect("response" in out).toBe(true);
    const body = (await (out as { response: Response }).response.json()) as {
      insights: Array<{ id: string; summary: string; not_evaluated?: { reason: string; unit: string; needed: number; limit: number } }>;
    };
    const cache = body.insights.find((c) => c.id === "cache_hit_cliff")!;
    expect(cache.not_evaluated).toEqual({
      reason: "scan_budget",
      unit: "bytes",
      needed: 0,
      limit: 0,
    });
    expect(cache.summary).toContain("exhausted");
    expect(cache.summary).not.toContain("24.0 MiB");
  });

  it("does not inflate low_and_slow fallback byte requirements in dispatchInsightsWithFallback", async () => {
    const mib = 1024 * 1024;
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 6,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: ["low_and_slow"],
      }),
    });
    recordInsightBaseline(req, makeRollupResult({ present: new Set([UNSAMPLED_INSIGHT_COVERAGE]), weightsExact: true }));
    const budget = { remaining: FOLLOWUP_PROJECTION_BYTES, measured: 10 * mib };
    const read = {
      assertCurrent: () => {},
      release: () => {},
      getPresentColumns: async () => new Set<string>(),
      getCustomColumnTypes: () => new Map(),
      executeSql: async () => [],
      forEachRow: async () => {},
      querySql: async () => [],
      getFileMeta: () => new Map(),
    } as unknown as DuckDBReadContext;
    const res = await dispatchInsightsWithFallback(
      req,
      undefined,
      read,
      0,
      makeDeps({
        dispatchInsightsRead: async () =>
          new Response(
            JSON.stringify({
              window_start: "2026-12-21T06:00:00.000Z",
              window_end: "2026-12-21T12:00:00.000Z",
              baseline_start: "2026-12-20T06:00:00.000Z",
              baseline_end: "2026-12-21T06:00:00.000Z",
              window_hours: 6,
              baseline_hours: 24,
              window_total_requests: 100,
              insights: [{ id: "low_and_slow", title: "Low", description: "", category: "security", severity: "info", summary: "deferred", items: [], placeholder: true }],
              deferred_detectors: ["low_and_slow"],
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          ),
        prepareCloudScan: async (_scanReq, _baseline, _epoch, fb) => {
          throw new CloudBudgetError("low over remaining", {
            unit: "bytes",
            needed: 10 * mib,
            limit: fb?.remaining ?? FOLLOWUP_PROJECTION_BYTES,
          });
        },
      }),
      budget,
    );
    const body = (await res!.json()) as {
      insights: Array<{ id: string; not_evaluated?: { reason: string; unit: string; needed: number; limit: number } }>;
    };
    expect(body.insights[0].not_evaluated).toEqual({
      reason: "scan_budget",
      unit: "bytes",
      needed: 10 * mib,
      limit: 6 * mib,
    });
  });

  it("defers heavy window-only chunks during runWindowFirst so they cannot starve lightweight summary detectors", async () => {
    const mib = 1024 * 1024;
    const baseline = makeRollupResult({
      present: new Set([
        UNSAMPLED_INSIGHT_COVERAGE,
        "ins_source/cache",
        "ins_source/p_type",
        "ins_source/asn",
        "all_fields/cache",
        "all_fields/p_type",
        "all_fields/asn",
      ]),
      fields: new Map([
        ["p_type", new Map([["residential", 100]])],
        ["asn", new Map([["13335", 100]])],
      ]),
      fieldTotals: new Map([["p_type", 100]]),
      uncutGroups: new Set(["all_fields/cache", "all_fields/p_type", "all_fields/asn"]),
      weightsExact: true,
    });
    const scanOrder: string[][] = [];
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 6,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: [
          "origin_retries",
          "cache_ttl_mismatch",
          "image_optimization_opportunities",
          "impossible_distance",
          "ddos_detection_events",
          "cache_hit_cliff",
          "proxy_surge",
          "asn_concentration",
        ],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => baseline,
      prepareCloudScan: async (scanReq, _insightBaseline, _epoch, followUpBudget) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        scanOrder.push(body.detectors);
        const isHeavy = body.detectors.some((id) =>
          id === "impossible_distance" || id === "image_optimization_opportunities" || id === "origin_retries",
        );
        const needed = isHeavy ? 15.8 * mib : 0.1 * mib;
        const limit = followUpBudget?.remaining ?? FOLLOWUP_PROJECTION_BYTES;
        if (needed > limit) {
          throw new CloudBudgetError("over remaining", { unit: "bytes", needed, limit });
        }
        if (followUpBudget) followUpBudget.measured = needed;
        return scanReq;
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-21T06:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-20T06:00:00.000Z",
            baseline_end: "2026-12-21T06:00:00.000Z",
            window_hours: 6,
            baseline_hours: 24,
            window_total_requests: 100,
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
    const out = await handleInsightsWorkOom(req, new Error("Out of Memory Error"), undefined, 0, undefined, deps);
    expect(out).not.toBeNull();
    const body = (await out!.json()) as {
      insights: Array<{ id: string; not_evaluated?: { reason: string } }>;
    };
    expect(scanOrder[0]).toEqual(["ddos_detection_events"]);
    for (const id of ["ddos_detection_events", "cache_hit_cliff", "proxy_surge", "asn_concentration"]) {
      expect(body.insights.find((c) => c.id === id)?.not_evaluated, id).toBeUndefined();
    }
  });

  it("sub-splits a multi-detector summary chunk by column count so cache_hit_cliff survives an ottfb budget overflow", async () => {
    const mib = 1024 * 1024;
    const baseline = makeRollupResult({
      present: new Set([
        UNSAMPLED_INSIGHT_COVERAGE,
        "ins_source/cache",
        "ins_source/transport",
        "ins_source/ottfb",
        "ins_source/oconnect_ms",
        "all_fields/cache",
        "all_fields/transport",
        "ins_lat/ottfb",
        "ins_lat/timeout_split",
      ]),
      groups: new Map([
        ["ins_lat", new Map([["ottfb", new Map()], ["timeout_split", new Map()]])],
      ]),
      uncutGroups: new Set(["all_fields/cache", "all_fields/transport"]),
      weightsExact: true,
    });
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 6,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: ["cache_hit_cliff", "http3_fallback", "origin_latency_spike", "timeout_split"],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => baseline,
      prepareCloudScan: async (scanReq, _insightBaseline, _epoch, followUpBudget) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        if (body.detectors.includes("origin_latency_spike")) {
          throw new CloudBudgetError("ottfb over budget", {
            unit: "bytes",
            needed: 20 * mib,
            limit: followUpBudget?.remaining ?? FOLLOWUP_PROJECTION_BYTES,
          });
        }
        return scanReq;
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-21T06:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-20T06:00:00.000Z",
            baseline_end: "2026-12-21T06:00:00.000Z",
            window_hours: 6,
            baseline_hours: 24,
            window_total_requests: 100,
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
    const out = await prepareInsightsWorkScan(req, "/api/insights", undefined, 0, deps);
    expect("response" in out).toBe(true);
    const body = (await (out as { response: Response }).response.json()) as {
      insights: Array<{ id: string; not_evaluated?: { reason: string; needed: number; limit: number } }>;
    };
    expect(body.insights.find((c) => c.id === "cache_hit_cliff")?.not_evaluated).toBeUndefined();
    expect(body.insights.find((c) => c.id === "http3_fallback")?.not_evaluated).toBeUndefined();
    expect(body.insights.find((c) => c.id === "origin_latency_spike")?.not_evaluated).toMatchObject({
      reason: "scan_budget",
      needed: 20 * mib,
      limit: FOLLOWUP_PROJECTION_BYTES,
    });
  });

  it("orders lightweight rawChunks ahead of heavy ip/url rawChunks so small detectors are not starved", async () => {
    const mib = 1024 * 1024;
    const req = new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-fla-insights-followup": "1" },
      body: JSON.stringify({
        window_size_hrs: 6,
        baseline_hours: 24,
        end_time: "2026-12-21T12:00:00.000Z",
        earliest_log_at: "2026-12-10T00:00:00.000Z",
        detectors: ["low_and_slow", "waf_signal_spikes", "origin_error_rate"],
      }),
    });
    const deps = makeDeps({
      rollupAnswer: async () => null,
      prepareCloudScan: async (scanReq, _insightBaseline, _epoch, followUpBudget) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        if (body.detectors.length === 3) {
          throw new CloudBudgetError("combined over budget", {
            unit: "bytes",
            needed: 28 * mib,
            limit: FOLLOWUP_PROJECTION_BYTES,
          });
        }
        const needed = body.detectors.includes("low_and_slow") ? 15.75 * mib : 0.25 * mib;
        const limit = followUpBudget?.remaining ?? FOLLOWUP_PROJECTION_BYTES;
        if (needed > limit) {
          throw new CloudBudgetError("over remaining", { unit: "bytes", needed, limit });
        }
        if (followUpBudget) followUpBudget.measured = needed;
        return scanReq;
      },
      dispatchInsightsRead: async (scanReq) => {
        const body = (await scanReq.clone().json()) as { detectors: string[] };
        return new Response(
          JSON.stringify({
            window_start: "2026-12-21T06:00:00.000Z",
            window_end: "2026-12-21T12:00:00.000Z",
            baseline_start: "2026-12-20T06:00:00.000Z",
            baseline_end: "2026-12-21T06:00:00.000Z",
            window_hours: 6,
            baseline_hours: 24,
            window_total_requests: 100,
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
    const out = await prepareInsightsWorkScan(req, "/api/insights", undefined, 0, deps);
    expect("response" in out).toBe(true);
    const body = (await (out as { response: Response }).response.json()) as {
      insights: Array<{ id: string; not_evaluated?: { reason: string; needed: number; limit: number } }>;
    };
    expect(body.insights.find((c) => c.id === "waf_signal_spikes")?.not_evaluated).toBeUndefined();
    expect(body.insights.find((c) => c.id === "origin_error_rate")?.not_evaluated).toBeUndefined();
    expect(body.insights.find((c) => c.id === "low_and_slow")?.not_evaluated).toEqual({
      reason: "scan_budget",
      unit: "bytes",
      needed: 15.75 * mib,
      limit: 15.5 * mib,
    });
  });
});
