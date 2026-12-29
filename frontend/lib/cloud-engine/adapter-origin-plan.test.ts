import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { handleCloudAnalyticalRequest, resetCloudMetadataCache } from "./adapter";
import {
  ASSETS_SCAN_COLUMNS,
  assetsScanColumns,
  handleAssetsRequest,
  queryAssetsAggregatesChunked,
} from "./assets";
import { assetsFromRollup } from "./assets-rollup";
import { streamCloudRange } from "./chunk-runner";
import {
  CMCD_REQUIRED_ANY_COLUMNS,
  CMCD_SCAN_COLUMNS,
  handleCmcdRequest,
  queryCmcdAggregatesChunked,
} from "./cmcd";
import { cmcdFromRollup } from "./cmcd-rollup";
import { bumpStoreMetaEpoch } from "./dashboard/file-store";
import { getDuckDBEngine, type DuckDBReadContext } from "./dashboard/duckdb";
import {
  handleOriginRequest,
  handleOriginRequestChunked,
  originScanColumns,
} from "./origin";
import { originFromRollup } from "./origin-rollup";
import {
  handlePerformanceRequest,
  handlePerformanceRequestChunked,
  PERFORMANCE_SCAN_COLUMNS,
  performanceScanColumns,
} from "./performance";
import { performanceFromRollup } from "./performance-rollup";
import { CloudBudgetError, ensureCloudRange } from "./range-loader";
import { queryRumWireFromRollup } from "./rum-rollup";
import {
  handleSecurityRequest,
  handleSecurityRequestChunked,
  securityScanColumns,
  THREAT_INTEL_SCAN_COLUMNS,
  threatIntelScanColumns,
} from "./security";
import { securityFromRollup } from "./security-rollup";
import {
  handleValueRequest,
  queryValueSummaryChunked,
  valueScanColumns,
} from "./value";
import { valueFromRollup } from "./value-rollup";

vi.mock("./range-loader", async (importOriginal) => ({
  ...await importOriginal<typeof import("./range-loader")>(),
  ensureCloudRange: vi.fn(async () => createFakeRead()),
}));

vi.mock("./chunk-runner", async (importOriginal) => ({
  ...await importOriginal<typeof import("./chunk-runner")>(),
  streamCloudRange: vi.fn(async (from, to, _signal, _datasets, _options, onChunk) => {
    const fromStr = String(from);
    const toStr = String(to);
    await onChunk(createFakeRead(), {
      from: fromStr,
      to: toStr,
      fromMs: Date.parse(fromStr),
      toMs: Date.parse(toStr),
    });
    return { chunksProcessed: 1, wasChunked: false };
  }),
}));

vi.mock("./origin", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./origin")>();
  return {
    ...actual,
    handleOriginRequest: vi.fn(actual.handleOriginRequest),
    handleOriginRequestChunked: vi.fn(actual.handleOriginRequestChunked),
  };
});

vi.mock("./origin-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./origin-rollup")>(),
  originFromRollup: vi.fn(async () => null),
}));

vi.mock("./performance", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./performance")>();
  return {
    ...actual,
    handlePerformanceRequest: vi.fn(actual.handlePerformanceRequest),
    handlePerformanceRequestChunked: vi.fn(actual.handlePerformanceRequestChunked),
  };
});

vi.mock("./performance-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./performance-rollup")>(),
  performanceFromRollup: vi.fn(async () => null),
}));

vi.mock("./security", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./security")>();
  return {
    ...actual,
    handleSecurityRequest: vi.fn(actual.handleSecurityRequest),
    handleSecurityRequestChunked: vi.fn(actual.handleSecurityRequestChunked),
  };
});

vi.mock("./security-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./security-rollup")>(),
  securityFromRollup: vi.fn(async () => null),
}));

vi.mock("./assets", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./assets")>();
  return {
    ...actual,
    assetsScanColumns: vi.fn(actual.assetsScanColumns),
    handleAssetsRequest: vi.fn(actual.handleAssetsRequest),
    queryAssetsAggregatesChunked: vi.fn(actual.queryAssetsAggregatesChunked),
  };
});

vi.mock("./assets-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./assets-rollup")>(),
  assetsFromRollup: vi.fn(async () => null),
}));

vi.mock("./cmcd", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./cmcd")>();
  return {
    ...actual,
    handleCmcdRequest: vi.fn(actual.handleCmcdRequest),
    queryCmcdAggregatesChunked: vi.fn(actual.queryCmcdAggregatesChunked),
  };
});

vi.mock("./cmcd-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./cmcd-rollup")>(),
  cmcdFromRollup: vi.fn(async () => null),
}));

vi.mock("./rum-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./rum-rollup")>(),
  queryRumWireFromRollup: vi.fn(async () => null),
}));

vi.mock("./value", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./value")>();
  return {
    ...actual,
    handleValueRequest: vi.fn(actual.handleValueRequest),
    queryValueSummaryChunked: vi.fn(actual.queryValueSummaryChunked),
  };
});

vi.mock("./value-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./value-rollup")>(),
  valueFromRollup: vi.fn(async () => null),
}));

const RANGE = {
  start_time: "2026-11-05T00:00:00Z",
  end_time: "2026-11-06T00:00:00Z",
};

const DEFAULT_COLUMNS = ["timestamp", "ts_ms", "ottfb", "ttfb", "ost", "cache", "url", "pop", "oip", "edge"];

const createFakeRead = (columns: readonly string[] = DEFAULT_COLUMNS): DuckDBReadContext => {
  const describeOrEmpty = async <T = Record<string, unknown>>(sql: string): Promise<T[]> =>
    (sql.startsWith("DESCRIBE")
      ? columns.map((column_name) => ({ column_name }))
      : []) as T[];
  return {
    assertCurrent: () => {},
    release: vi.fn(),
    getPresentColumns: async () => new Set(columns),
    getCustomColumnTypes: () => new Map(),
    getFileMeta: () => undefined,
    querySql: describeOrEmpty,
    executeSql: describeOrEmpty,
    forEachRow: async () => {},
  };
};

const requestUrl = (input: RequestInfo | URL): string =>
  input instanceof Request ? input.url : String(input);

const post = (path: string, body: Record<string, unknown>, service?: string) =>
  handleCloudAnalyticalRequest(
    new Request(`http://localhost${path}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(service ? { "x-service-id": service } : {}),
      },
      body: JSON.stringify(body),
    }),
  );

describe("SECTION_ROLLUPS /origin proving slice and non-origin plan snapshot", () => {
  let fetchPaths: string[];
  let servicesPayload: {
    services: Array<{
      service_id: string;
      edge_only?: boolean;
      active_log_field_ids?: string[];
      cmcd?: { enabled?: boolean };
      ngwaf_configured?: boolean;
    }>;
  };
  let ngwafPayload: Record<string, unknown>;
  let onLogExtents: (() => void) | null;

  beforeEach(() => {
    fetchPaths = [];
    servicesPayload = {
      services: [
        {
          service_id: "svc-1",
          edge_only: true,
          active_log_field_ids: ["ottfb", "ost", "edge"],
          cmcd: { enabled: true },
        },
      ],
    };
    ngwafPayload = {
      ngwaf_configured: true,
      ngwaf_verified_bots: [{ name: "GoodBot", request_count: 7 }],
      ngwaf_verified_bots_ts: [],
      ngwaf_bots: [{ name: "NgwafBot", request_count: 3 }],
    };
    onLogExtents = null;
    resetCloudMetadataCache();
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const pathname = new URL(requestUrl(input), "http://localhost").pathname;
        fetchPaths.push(pathname);
        if (pathname === "/api/log-extents") {
          onLogExtents?.();
          return Response.json({ latest_log_at: RANGE.end_time });
        }
        if (pathname === "/api/security/ngwaf-bots") {
          return Response.json(ngwafPayload);
        }
        if (pathname === "/api/services") {
          return Response.json(servicesPayload);
        }
        if (pathname === "/api/log-fields/catalog") {
          return Response.json({
            fields: [{ id: "custom_tier", sql_type: "VARCHAR", is_custom: true }],
          });
        }
        if (pathname === "/api/files") {
          return Response.json({ files: [], next_cursor: null, complete: true });
        }
        if (pathname === "/api/admin/usage/service-stats") {
          return Response.json({
            service_id: "svc-1",
            from: 0,
            to: 0,
            sample_rate: 100,
            edge_only: false,
            hours: [],
          });
        }
        return Response.json({});
      }),
    );
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "executeSql").mockResolvedValue([]);
    vi.spyOn(engine, "getPresentColumns").mockResolvedValue(new Set(DEFAULT_COLUMNS));
    vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => createFakeRead());
    vi.mocked(streamCloudRange).mockClear();
    vi.mocked(assetsScanColumns).mockClear();
    vi.mocked(handleAssetsRequest).mockClear();
    vi.mocked(queryAssetsAggregatesChunked).mockClear();
    vi.mocked(handleCmcdRequest).mockClear();
    vi.mocked(queryCmcdAggregatesChunked).mockClear();
    vi.mocked(handleOriginRequest).mockClear();
    vi.mocked(handleOriginRequestChunked).mockClear();
    vi.mocked(handlePerformanceRequest).mockClear();
    vi.mocked(handlePerformanceRequestChunked).mockClear();
    vi.mocked(handleSecurityRequest).mockClear();
    vi.mocked(handleSecurityRequestChunked).mockClear();
    vi.mocked(handleValueRequest).mockClear();
    vi.mocked(queryValueSummaryChunked).mockClear();
    vi.mocked(originFromRollup).mockReset().mockResolvedValue(null);
    vi.mocked(performanceFromRollup).mockReset().mockResolvedValue(null);
    vi.mocked(securityFromRollup).mockReset().mockResolvedValue(null);
    vi.mocked(assetsFromRollup).mockReset().mockResolvedValue(null);
    vi.mocked(cmcdFromRollup).mockReset().mockResolvedValue(null);
    vi.mocked(queryRumWireFromRollup).mockReset().mockResolvedValue(null);
    vi.mocked(valueFromRollup).mockReset().mockResolvedValue(null);
  });

  afterEach(() => {
    resetCloudMetadataCache();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("loads service flags for /api/origin/aggregates rollup reads without touching raw scans", async () => {
    vi.mocked(originFromRollup).mockResolvedValueOnce({ served: "origin-rollup" } as never);
    const res = await post("/api/origin/aggregates", { ...RANGE, sections: ["summary"] }, "svc-1");
    expect(res?.status).toBe(200);
    expect(await res!.json()).toEqual({ served: "origin-rollup" });
    expect(fetchPaths).toEqual(["/api/services"]);
    expect(originFromRollup).toHaveBeenCalledTimes(1);
    expect(vi.mocked(originFromRollup).mock.calls[0][1]).toMatchObject({
      ...RANGE,
      service_id: "svc-1",
      sections: ["summary"],
      edge_only: true,
      active_log_field_ids: ["ottfb", "ost", "edge"],
    });
    expect(ensureCloudRange).not.toHaveBeenCalled();
    expect(handleOriginRequest).not.toHaveBeenCalled();
    expect(handleOriginRequestChunked).not.toHaveBeenCalled();
  });

  it("projects and enriches raw /api/origin/aggregates dispatches through SECTION_ROLLUPS", async () => {
    const body = { ...RANGE, sections: ["summary"] };
    const res = await post("/api/origin/aggregates", body, "svc-1");
    expect(res?.status).toBe(200);
    expect(originFromRollup).toHaveBeenCalledTimes(1);
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: originScanColumns("/api/origin/aggregates", body),
    });
    expect(handleOriginRequest).toHaveBeenCalledTimes(1);
    expect(handleOriginRequestChunked).not.toHaveBeenCalled();
    const [dispatchedReq, dispatchedPath, dispatchedUrl] = vi.mocked(handleOriginRequest).mock.calls[0];
    expect(dispatchedPath).toBe("/api/origin/aggregates");
    expect(dispatchedUrl?.searchParams.get("service_id")).toBe("svc-1");
    expect(await dispatchedReq.clone().json()).toMatchObject({
      ...RANGE,
      sections: ["summary"],
      service_id: "svc-1",
      edge_only: true,
    });
    expect(fetchPaths.slice().sort()).toEqual(["/api/log-fields/catalog", "/api/services"]);
  });

  it("preserves explicit edge_only and skips enrichment when service_id and edge_only are absent", async () => {
    const explicitRes = await post(
      "/api/origin/aggregates",
      { ...RANGE, sections: ["summary"], edge_only: false },
      "svc-1",
    );
    expect(explicitRes?.status).toBe(200);
    const [explicitReq] = vi.mocked(handleOriginRequest).mock.calls[0];
    expect(await explicitReq.clone().json()).toMatchObject({
      service_id: "svc-1",
      edge_only: false,
    });

    vi.mocked(handleOriginRequest).mockClear();
    resetCloudMetadataCache();
    servicesPayload = { services: [] };
    const unenrichedRes = await post("/api/origin/aggregates", { ...RANGE, sections: ["summary"] });
    expect(unenrichedRes?.status).toBe(200);
    const [rawReq, , rawUrl] = vi.mocked(handleOriginRequest).mock.calls[0];
    expect(rawUrl?.searchParams.has("service_id")).toBe(false);
    expect(await rawReq.clone().json()).not.toHaveProperty("edge_only");
  });

  it("keeps chunkedScans keyed on the original request when enriching chunked /api/origin/aggregates", async () => {
    const MiB = 1024 * 1024;
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(
      new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB }),
    );
    const body = { ...RANGE, sections: ["summary"] };
    const res = await post("/api/origin/aggregates", body, "svc-1");
    expect(res?.status).toBe(200);
    expect(handleOriginRequest).not.toHaveBeenCalled();
    expect(handleOriginRequestChunked).toHaveBeenCalledTimes(1);
    const [dispatchedReq, , dispatchedPath, dispatchedUrl] =
      vi.mocked(handleOriginRequestChunked).mock.calls[0];
    expect(dispatchedPath).toBe("/api/origin/aggregates");
    expect(dispatchedUrl?.searchParams.get("service_id")).toBe("svc-1");
    expect(await dispatchedReq.clone().json()).toMatchObject({
      ...RANGE,
      sections: ["summary"],
      service_id: "svc-1",
      edge_only: true,
    });
    expect(streamCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(streamCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: originScanColumns("/api/origin/aggregates", body),
    });
  });

  it("rejects unknown filter fields on /api/origin/aggregates and allows catalog custom fields", async () => {
    const badFilter = await post(
      "/api/origin/aggregates",
      { ...RANGE, sections: ["summary"], filters: { bogus_field: { mode: "include", values: ["x"] } } },
      "svc-1",
    );
    expect(badFilter?.status).toBe(400);
    expect(await badFilter!.json()).toMatchObject({
      detail: { error: "unknown_filter_field" },
    });
    expect(ensureCloudRange).not.toHaveBeenCalled();
    expect(handleOriginRequest).not.toHaveBeenCalled();

    const badCustom = await post(
      "/api/origin/aggregates",
      { ...RANGE, sections: ["summary"], custom_filters: { undeclared_custom: { mode: "include", values: ["x"] } } },
      "svc-1",
    );
    expect(badCustom?.status).toBe(400);
    expect(await badCustom!.json()).toMatchObject({
      detail: { error: "unknown_filter_field" },
    });

    const allowedCustom = await post(
      "/api/origin/aggregates",
      { ...RANGE, sections: ["summary"], custom_filters: { custom_tier: { mode: "include", values: ["gold"] } } },
      "svc-1",
    );
    expect(allowedCustom?.status).toBe(200);
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection?.columns).toContain("custom_tier");
  });

  it("leaves invalid /api/origin/aggregates filter shapes unprojected and non-aggregates origin routes unsupported", async () => {
    const arrayFilter = await post("/api/origin/aggregates", {
      ...RANGE,
      sections: ["summary"],
      filters: [{ host: { mode: "include", values: ["example.com"] } }],
    });
    expect(arrayFilter?.status).toBe(200);
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toBeUndefined();

    expect((await post("/api/origin/timeseries", RANGE))?.status).toBe(501);
    expect((await post("/api/origin/slow-urls", RANGE))?.status).toBe(501);
  });

  it("preserves request count, scanColumns, rollup eligibility, and section scheduling for every other SECTION_ROLLUPS route", async () => {
    const cases: Array<{
      name: string;
      run: () => Promise<Response | null>;
      rollupMock: { mockClear(): unknown; mock: { calls: unknown[][] } };
      expectedRollupCalled: boolean;
      expectedDatasets: string[];
      expectedProjection: Record<string, unknown> | undefined;
      expectedFetches: string[];
    }> = [
      {
        name: "/api/performance eligible",
        run: () => post("/api/performance", { ...RANGE, sections: ["waterfall"] }, "svc-1"),
        rollupMock: vi.mocked(performanceFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: { columns: [...PERFORMANCE_SCAN_COLUMNS] },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/performance filtered",
        run: () =>
          post(
            "/api/performance",
            { ...RANGE, sections: ["waterfall"], filters: { pop: { mode: "include", values: ["IAD"] } } },
            "svc-1",
          ),
        rollupMock: vi.mocked(performanceFromRollup),
        expectedRollupCalled: false,
        expectedDatasets: ["request"],
        expectedProjection: {
          columns: [...PERFORMANCE_SCAN_COLUMNS, "pop"],
          filters: [{ field: "pop", mode: "include", values: ["IAD"] }],
        },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/performance/aggregates eligible",
        run: () => post("/api/performance/aggregates", { ...RANGE, sections: ["waterfall"] }, "svc-1"),
        rollupMock: vi.mocked(performanceFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: { columns: [...PERFORMANCE_SCAN_COLUMNS] },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/security/aggregates eligible",
        run: () => post("/api/security/aggregates", { ...RANGE, sections: ["tls_fingerprints"] }, "svc-1"),
        rollupMock: vi.mocked(securityFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: { columns: securityScanColumns({}, ["tls_fingerprints"]) },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/security/aggregates filtered",
        run: () =>
          post(
            "/api/security/aggregates",
            { ...RANGE, sections: ["tls_fingerprints"], filters: { pop: { mode: "include", values: ["IAD"] } } },
            "svc-1",
          ),
        rollupMock: vi.mocked(securityFromRollup),
        expectedRollupCalled: false,
        expectedDatasets: ["request"],
        expectedProjection: {
          columns: securityScanColumns({ pop: { mode: "include", values: ["IAD"] } }, ["tls_fingerprints"]),
          filters: [{ field: "pop", mode: "include", values: ["IAD"] }],
        },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/security/bundle eligible",
        run: () => post("/api/security/bundle", { ...RANGE, sections: ["tls_fingerprints"] }, "svc-1"),
        rollupMock: vi.mocked(securityFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: { columns: securityScanColumns({}, ["tls_fingerprints"]) },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/security/threat-intel eligible",
        run: () =>
          handleCloudAnalyticalRequest(
            new Request(
              `http://localhost/api/security/threat-intel?start_time=${RANGE.start_time}&end_time=${RANGE.end_time}`,
              { headers: { "x-service-id": "svc-1" } },
            ),
          ),
        rollupMock: vi.mocked(securityFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: { columns: [...THREAT_INTEL_SCAN_COLUMNS] },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/assets/aggregates eligible",
        run: () => post("/api/assets/aggregates", { ...RANGE, sections: ["summary"] }, "svc-1"),
        rollupMock: vi.mocked(assetsFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: { columns: [...ASSETS_SCAN_COLUMNS] },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/assets/aggregates filtered",
        run: () =>
          post(
            "/api/assets/aggregates",
            { ...RANGE, sections: ["summary"], filters: { pop: { mode: "include", values: ["IAD"] } } },
            "svc-1",
          ),
        rollupMock: vi.mocked(assetsFromRollup),
        expectedRollupCalled: false,
        expectedDatasets: ["request"],
        expectedProjection: {
          columns: [...ASSETS_SCAN_COLUMNS, "pop"],
          filters: [{ field: "pop", mode: "include", values: ["IAD"] }],
        },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/cmcd/aggregates eligible",
        run: () => post("/api/cmcd/aggregates", { ...RANGE, sections: ["summary"] }, "svc-1"),
        rollupMock: vi.mocked(cmcdFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: {
          columns: [...CMCD_SCAN_COLUMNS],
          requireAnyColumns: [...CMCD_REQUIRED_ANY_COLUMNS],
        },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/cmcd/aggregates filtered",
        run: () =>
          post(
            "/api/cmcd/aggregates",
            { ...RANGE, sections: ["summary"], filters: { pop: { mode: "include", values: ["IAD"] } } },
            "svc-1",
          ),
        rollupMock: vi.mocked(cmcdFromRollup),
        expectedRollupCalled: false,
        expectedDatasets: ["request"],
        expectedProjection: {
          columns: [...CMCD_SCAN_COLUMNS, "pop"],
          requireAnyColumns: [...CMCD_REQUIRED_ANY_COLUMNS],
          filters: [{ field: "pop", mode: "include", values: ["IAD"] }],
        },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/rum/analytics eligible",
        run: () => post("/api/services/svc-1/rum/analytics", { ...RANGE }, "svc-1"),
        rollupMock: vi.mocked(queryRumWireFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["rum"],
        expectedProjection: undefined,
        expectedFetches: ["/api/files"],
      },
      {
        name: "/api/rum/analytics filtered",
        run: () => post("/api/services/svc-1/rum/analytics", { ...RANGE, country: "US" }, "svc-1"),
        rollupMock: vi.mocked(queryRumWireFromRollup),
        expectedRollupCalled: false,
        expectedDatasets: ["rum"],
        expectedProjection: undefined,
        expectedFetches: [],
      },
      {
        name: "/api/value/summary eligible",
        run: () => post("/api/value/summary", { ...RANGE, sections: ["network"] }, "svc-1"),
        rollupMock: vi.mocked(valueFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: { columns: valueScanColumns({ sections: ["network"] }) },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
      {
        name: "/api/value/summary filtered",
        run: () =>
          post(
            "/api/value/summary",
            { ...RANGE, sections: ["caching"], filters: { cache: { mode: "include", values: ["HIT"] } } },
            "svc-1",
          ),
        rollupMock: vi.mocked(valueFromRollup),
        expectedRollupCalled: true,
        expectedDatasets: ["request"],
        expectedProjection: {
          columns: valueScanColumns({ sections: ["caching"], filters: { cache: { mode: "include", values: ["HIT"] } } }),
          filters: [{ field: "cache", mode: "include", values: ["HIT"] }],
        },
        expectedFetches: ["/api/log-fields/catalog", "/api/services"],
      },
    ];

    const snapshot: Array<{
      name: string;
      status: number | undefined;
      ensureCalls: number;
      rollupCalled: boolean;
      datasets: string[] | undefined;
      projection: Record<string, unknown> | undefined;
      fetches: string[];
    }> = [];

    for (const c of cases) {
      resetCloudMetadataCache();
      fetchPaths.length = 0;
      vi.mocked(ensureCloudRange).mockClear();
      c.rollupMock.mockClear();

      const res = await c.run();
      const ensureCall = vi.mocked(ensureCloudRange).mock.calls[0];
      snapshot.push({
        name: c.name,
        status: res?.status,
        ensureCalls: vi.mocked(ensureCloudRange).mock.calls.length,
        rollupCalled: c.rollupMock.mock.calls.length > 0,
        datasets: ensureCall?.[3] ? [...ensureCall[3]] : undefined,
        projection: ensureCall?.[4]?.projection as Record<string, unknown> | undefined,
        fetches: fetchPaths.slice().sort(),
      });
    }

    expect(snapshot).toEqual(
      cases.map((c) => ({
        name: c.name,
        status: 200,
        ensureCalls: 1,
        rollupCalled: c.expectedRollupCalled,
        datasets: c.expectedDatasets,
        projection: c.expectedProjection,
        fetches: c.expectedFetches,
      })),
    );

    const badAsset = await post(
      "/api/assets/aggregates",
      { ...RANGE, sections: ["summary"], filters: { bogus_field: { mode: "include", values: ["x"] } } },
      "svc-1",
    );
    expect(badAsset?.status).toBe(400);
    expect(await badAsset!.json()).toMatchObject({
      detail: { error: "unknown_filter_field" },
    });
  });

  it("dispatches /api/value/summary unchunked and chunked through SECTION_ROLLUPS with x-service-id fallback", async () => {
    servicesPayload = {
      services: [
        ...servicesPayload.services,
        { service_id: "svc-hdr" },
        { service_id: "svc-body" },
      ],
    };
    const body = { ...RANGE, sections: ["network"] };
    const unchunked = await post("/api/value/summary", body, "svc-hdr");
    expect(unchunked?.status).toBe(200);
    expect(handleValueRequest).toHaveBeenCalledTimes(1);
    expect(queryValueSummaryChunked).not.toHaveBeenCalled();
    expect(vi.mocked(handleValueRequest).mock.calls[0][0]).toBe("/api/value/summary");
    expect(vi.mocked(handleValueRequest).mock.calls[0][1]).toMatchObject({
      ...body,
      service_id: "svc-hdr",
    });
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: valueScanColumns(body),
    });

    vi.mocked(handleValueRequest).mockClear();
    const withBodySid = await post("/api/value/summary", { ...body, service_id: "svc-body" }, "svc-hdr");
    expect(withBodySid?.status).toBe(200);
    expect(vi.mocked(handleValueRequest).mock.calls[0][1]).toMatchObject({
      service_id: "svc-body",
    });

    vi.mocked(handleValueRequest).mockClear();
    vi.mocked(queryValueSummaryChunked).mockClear();
    vi.mocked(streamCloudRange).mockClear();
    const MiB = 1024 * 1024;
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(
      new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB }),
    );
    const chunked = await post("/api/value/summary", body, "svc-hdr");
    expect(chunked?.status).toBe(200);
    expect(handleValueRequest).not.toHaveBeenCalled();
    expect(queryValueSummaryChunked).toHaveBeenCalledTimes(1);
    expect(vi.mocked(queryValueSummaryChunked).mock.calls[0][0]).toMatchObject({
      ...body,
      service_id: "svc-hdr",
    });
    expect(streamCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(streamCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: valueScanColumns(body),
    });
  });

  it.each(["/api/performance", "/api/performance/aggregates"])(
    "dispatches %s unchunked and chunked through SECTION_ROLLUPS",
    async (path) => {
      const body = { ...RANGE, sections: ["waterfall"] };
      const unchunked = await post(path, body, "svc-1");
      expect(unchunked?.status).toBe(200);
      expect(handlePerformanceRequest).toHaveBeenCalledTimes(1);
      expect(handlePerformanceRequestChunked).not.toHaveBeenCalled();
      expect(vi.mocked(handlePerformanceRequest).mock.calls[0][1]).toBe(path);
      expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
        columns: performanceScanColumns(undefined, undefined),
      });

      vi.mocked(handlePerformanceRequest).mockClear();
      vi.mocked(handlePerformanceRequestChunked).mockClear();
      vi.mocked(streamCloudRange).mockClear();
      const MiB = 1024 * 1024;
      vi.mocked(ensureCloudRange).mockRejectedValueOnce(
        new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB }),
      );
      const chunked = await post(path, body, "svc-1");
      expect(chunked?.status).toBe(200);
      expect(handlePerformanceRequest).not.toHaveBeenCalled();
      expect(handlePerformanceRequestChunked).toHaveBeenCalledTimes(1);
      expect(vi.mocked(handlePerformanceRequestChunked).mock.calls[0][2]).toBe(path);
      expect(streamCloudRange).toHaveBeenCalledTimes(1);
      expect(vi.mocked(streamCloudRange).mock.calls[0][4]?.projection).toEqual({
        columns: performanceScanColumns(undefined, undefined),
      });
    },
  );

  it.each(["/api/security/aggregates", "/api/security/bundle"])(
    "propagates x-mask-ips, applies NGWAF overlay, and dispatches %s chunked through SECTION_ROLLUPS",
    async (path) => {
      servicesPayload = {
        services: [{ ...servicesPayload.services[0], ngwaf_configured: true }],
      };
      const body = { ...RANGE, sections: ["ngwaf_verified_bots"] };
      const unchunkedReq = new Request(`http://localhost${path}`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-service-id": "svc-1",
          "x-session-role": "analyst-no-pii",
        },
        body: JSON.stringify(body),
      });
      const unchunked = await handleCloudAnalyticalRequest(unchunkedReq);
      expect(unchunked?.status).toBe(200);
      expect(await unchunked!.json()).toMatchObject({
        ngwaf_configured: true,
        ngwaf_verified_bots: [{ name: "GoodBot", request_count: 7 }],
      });
      expect(fetchPaths.filter((p) => p === "/api/security/ngwaf-bots")).toHaveLength(1);
      expect(vi.mocked(securityFromRollup).mock.calls[0][1]).toMatchObject({ mask_ips: true });
      expect(handleSecurityRequest).toHaveBeenCalledTimes(1);
      expect(handleSecurityRequestChunked).not.toHaveBeenCalled();
      expect(vi.mocked(handleSecurityRequest).mock.calls[0][0].headers.get("x-mask-ips")).toBe("1");
      expect(unchunkedReq.headers.has("x-mask-ips")).toBe(false);
      expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
        columns: securityScanColumns(undefined, ["ngwaf_verified_bots"], undefined),
      });

      fetchPaths.length = 0;
      vi.mocked(handleSecurityRequest).mockClear();
      vi.mocked(handleSecurityRequestChunked).mockClear();
      vi.mocked(streamCloudRange).mockClear();
      const MiB = 1024 * 1024;
      vi.mocked(ensureCloudRange).mockRejectedValueOnce(
        new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB }),
      );
      const chunked = await handleCloudAnalyticalRequest(
        new Request(`http://localhost${path}`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-service-id": "svc-1",
            "x-session-role": "analyst-no-pii",
          },
          body: JSON.stringify(body),
        }),
      );
      expect(chunked?.status).toBe(200);
      expect(await chunked!.json()).toMatchObject({
        ngwaf_configured: true,
        ngwaf_verified_bots: [{ name: "GoodBot", request_count: 7 }],
      });
      expect(fetchPaths.filter((p) => p === "/api/security/ngwaf-bots")).toHaveLength(1);
      expect(handleSecurityRequest).not.toHaveBeenCalled();
      expect(handleSecurityRequestChunked).toHaveBeenCalledTimes(1);
      expect(vi.mocked(handleSecurityRequestChunked).mock.calls[0][0].headers.get("x-mask-ips")).toBe("1");
      expect(streamCloudRange).toHaveBeenCalledTimes(1);
      expect(vi.mocked(streamCloudRange).mock.calls[0][4]?.projection).toEqual({
        columns: securityScanColumns(undefined, ["ngwaf_verified_bots"], undefined),
      });
    },
  );

  it("forwards request.signal to NGWAF overlay when rollup preflight is ineligible", async () => {
    servicesPayload = {
      services: [{ ...servicesPayload.services[0], ngwaf_configured: true }],
    };
    const seenSignals: Array<AbortSignal | null | undefined> = [];
    const origFetch = vi.mocked(fetch).getMockImplementation()!;
    vi.mocked(fetch).mockImplementation(async (input, init) => {
      const pathname = new URL(requestUrl(input), "http://localhost").pathname;
      if (pathname === "/api/security/ngwaf-bots") {
        seenSignals.push(init?.signal);
      }
      return origFetch(input, init);
    });
    const controller = new AbortController();
    const req = new Request("http://localhost/api/security/aggregates", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({
        ...RANGE,
        sections: ["ngwaf_verified_bots"],
        filters: { pop: { mode: "include", values: ["IAD"] } },
      }),
      signal: controller.signal,
    });
    const res = await handleCloudAnalyticalRequest(req);
    expect(res?.status).toBe(200);
    expect(securityFromRollup).not.toHaveBeenCalled();
    expect(seenSignals).toHaveLength(1);
    expect(seenSignals[0]?.aborted).toBe(false);
    controller.abort();
    expect(seenSignals[0]?.aborted).toBe(true);
  });

  it("skips NGWAF overlay and supports chunked dispatch on /api/security/threat-intel", async () => {
    servicesPayload = {
      services: [{ ...servicesPayload.services[0], ngwaf_configured: true }],
    };
    const makeReq = () =>
      new Request(
        `http://localhost/api/security/threat-intel?start_time=${RANGE.start_time}&end_time=${RANGE.end_time}`,
        {
          headers: {
            "x-service-id": "svc-1",
            "x-session-role": "analyst-no-pii",
          },
        },
      );
    const unchunked = await handleCloudAnalyticalRequest(makeReq());
    expect(unchunked?.status).toBe(200);
    expect(fetchPaths).not.toContain("/api/security/ngwaf-bots");
    expect(vi.mocked(securityFromRollup).mock.calls[0][1]).toMatchObject({ mask_ips: true });
    expect(handleSecurityRequest).toHaveBeenCalledTimes(1);
    expect(vi.mocked(handleSecurityRequest).mock.calls[0][0].headers.get("x-mask-ips")).toBe("1");
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: threatIntelScanColumns(undefined, undefined),
    });

    fetchPaths.length = 0;
    vi.mocked(handleSecurityRequest).mockClear();
    vi.mocked(handleSecurityRequestChunked).mockClear();
    vi.mocked(streamCloudRange).mockClear();
    const MiB = 1024 * 1024;
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(
      new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB }),
    );
    const chunked = await handleCloudAnalyticalRequest(makeReq());
    expect(chunked?.status).toBe(200);
    expect(fetchPaths).not.toContain("/api/security/ngwaf-bots");
    expect(handleSecurityRequest).not.toHaveBeenCalled();
    expect(handleSecurityRequestChunked).toHaveBeenCalledTimes(1);
    expect(vi.mocked(handleSecurityRequestChunked).mock.calls[0][0].headers.get("x-mask-ips")).toBe("1");
    expect(streamCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(streamCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: threatIntelScanColumns(undefined, undefined),
    });
  });

  it("aborts /api/security/aggregates dispatch when store epoch advances during /api/log-extents", async () => {
    let extentsCalls = 0;
    onLogExtents = () => {
      extentsCalls += 1;
      if (extentsCalls === 2) bumpStoreMetaEpoch();
    };
    vi.mocked(ensureCloudRange).mockImplementationOnce(async () => {
      resetCloudMetadataCache();
      return createFakeRead();
    });
    await expect(
      post(
        "/api/security/aggregates",
        { end_time: "", sections: ["tls_fingerprints"], filters: { pop: { mode: "include", values: ["IAD"] } } },
        "svc-1",
      ),
    ).rejects.toMatchObject({ name: "AbortError" });
    expect(extentsCalls).toBe(2);
    expect(handleSecurityRequest).not.toHaveBeenCalled();
    expect(handleSecurityRequestChunked).not.toHaveBeenCalled();
  });

  it("keeps /api/security/proxies/export on [proxies] projection and fallback dispatch without NGWAF overlay", async () => {
    servicesPayload = {
      services: [{ ...servicesPayload.services[0], ngwaf_configured: true }],
    };
    const res = await handleCloudAnalyticalRequest(
      new Request(
        `http://localhost/api/security/proxies/export?start_time=${RANGE.start_time}&end_time=${RANGE.end_time}`,
        { headers: { "x-service-id": "svc-1", "x-session-role": "analyst-no-pii" } },
      ),
    );
    expect(res?.status).toBe(200);
    expect(fetchPaths).not.toContain("/api/security/ngwaf-bots");
    expect(securityFromRollup).not.toHaveBeenCalled();
    expect(handleSecurityRequest).toHaveBeenCalledTimes(1);
    expect(vi.mocked(handleSecurityRequest).mock.calls[0][0].headers.get("x-mask-ips")).toBe("1");
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: securityScanColumns(undefined, ["proxies"], undefined),
    });
  });

  it("loads service flags for /api/assets/aggregates rollup hit without raw scans", async () => {
    vi.mocked(assetsFromRollup).mockResolvedValueOnce({ served: "assets-rollup" } as never);
    const res = await post("/api/assets/aggregates", { ...RANGE, sections: ["summary"] }, "svc-1");
    expect(res?.status).toBe(200);
    expect(await res!.json()).toEqual({ served: "assets-rollup" });
    expect(fetchPaths).toEqual(["/api/services"]);
    expect(assetsFromRollup).toHaveBeenCalledTimes(1);
    expect(vi.mocked(assetsFromRollup).mock.calls[0][1]).toMatchObject({
      ...RANGE,
      service_id: "svc-1",
      sections: ["summary"],
      edge_only: true,
      active_log_field_ids: ["ottfb", "ost", "edge"],
    });
    expect(ensureCloudRange).not.toHaveBeenCalled();
    expect(handleAssetsRequest).not.toHaveBeenCalled();
    expect(queryAssetsAggregatesChunked).not.toHaveBeenCalled();
  });

  it("validates array filters against catalog custom fields while passing engine custom fields to assetsScanColumns", async () => {
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "getCustomColumnTypes").mockReturnValue(
      new Map([["engine_only_col", "VARCHAR"]]),
    );

    const catalogRes = await post(
      "/api/assets/aggregates",
      {
        ...RANGE,
        sections: ["summary"],
        filters: [{ column: "custom_tier", operator: "=", value: "gold" }],
      },
      "svc-1",
    );
    expect(catalogRes?.status).toBe(200);
    expect(vi.mocked(assetsScanColumns)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(assetsScanColumns).mock.calls[0][3]).toEqual(
      new Set(["custom_tier", "engine_only_col"]),
    );
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection?.columns).toContain("custom_tier");

    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(handleAssetsRequest).mockClear();
    const engineOnlyRes = await post(
      "/api/assets/aggregates",
      {
        ...RANGE,
        sections: ["summary"],
        filters: [{ column: "engine_only_col", operator: "=", value: "x" }],
      },
      "svc-1",
    );
    expect(engineOnlyRes?.status).toBe(400);
    expect(await engineOnlyRes!.json()).toMatchObject({
      detail: { error: "unknown_filter_field" },
    });
    expect(ensureCloudRange).not.toHaveBeenCalled();
    expect(handleAssetsRequest).not.toHaveBeenCalled();
    expect(
      assetsScanColumns(
        [{ column: "engine_only_col", operator: "=", value: "x" }],
        ["summary"],
        undefined,
        new Set(["custom_tier", "engine_only_col"]),
      ),
    ).toContain("engine_only_col");
  });

  it("dispatches /api/assets/aggregates unchunked and chunked through SECTION_ROLLUPS", async () => {
    const body = { ...RANGE, sections: ["summary"] };
    const unchunked = await post("/api/assets/aggregates", body, "svc-1");
    expect(unchunked?.status).toBe(200);
    expect(handleAssetsRequest).toHaveBeenCalledTimes(1);
    expect(queryAssetsAggregatesChunked).not.toHaveBeenCalled();
    expect(vi.mocked(handleAssetsRequest).mock.calls[0][0]).toBe("/api/assets/aggregates");
    expect(vi.mocked(handleAssetsRequest).mock.calls[0][1]).toMatchObject({
      ...body,
      service_id: "svc-1",
    });
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: [...ASSETS_SCAN_COLUMNS],
    });

    vi.mocked(handleAssetsRequest).mockClear();
    vi.mocked(queryAssetsAggregatesChunked).mockClear();
    vi.mocked(streamCloudRange).mockClear();
    const MiB = 1024 * 1024;
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(
      new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB }),
    );
    const chunked = await post("/api/assets/aggregates", body, "svc-1");
    expect(chunked?.status).toBe(200);
    expect(handleAssetsRequest).not.toHaveBeenCalled();
    expect(queryAssetsAggregatesChunked).toHaveBeenCalledTimes(1);
    expect(vi.mocked(queryAssetsAggregatesChunked).mock.calls[0][0]).toMatchObject({
      ...body,
      service_id: "svc-1",
    });
    expect(streamCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(streamCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: [...ASSETS_SCAN_COLUMNS],
    });
  });

  it("enriches /api/cmcd/aggregates rollup hit with cmcd_available and skips manifest prefetch", async () => {
    vi.mocked(cmcdFromRollup).mockResolvedValueOnce({ served: "cmcd-rollup", available: false } as never);
    const res = await post("/api/cmcd/aggregates", { ...RANGE, sections: ["summary"] }, "svc-1");
    expect(res?.status).toBe(200);
    expect(await res!.json()).toEqual({ served: "cmcd-rollup", available: true });
    expect(fetchPaths).toEqual(["/api/services"]);
    expect(fetchPaths).not.toContain("/api/files");
    expect(cmcdFromRollup).toHaveBeenCalledTimes(1);
    expect(vi.mocked(cmcdFromRollup).mock.calls[0][0]).toMatchObject({
      ...RANGE,
      service_id: "svc-1",
      sections: ["summary"],
    });
    expect(ensureCloudRange).not.toHaveBeenCalled();
    expect(handleCmcdRequest).not.toHaveBeenCalled();
    expect(queryCmcdAggregatesChunked).not.toHaveBeenCalled();
  });

  it("respects explicit available overrides and dispatches /api/cmcd/aggregates unchunked and chunked through SECTION_ROLLUPS", async () => {
    const body = { ...RANGE, sections: ["summary"] };

    const defaultRes = await post("/api/cmcd/aggregates", body, "svc-1");
    expect(defaultRes?.status).toBe(200);
    expect(handleCmcdRequest).toHaveBeenCalledTimes(1);
    expect(queryCmcdAggregatesChunked).not.toHaveBeenCalled();
    expect(vi.mocked(handleCmcdRequest).mock.calls[0][0]).toBe("/api/cmcd/aggregates");
    expect(vi.mocked(handleCmcdRequest).mock.calls[0][1]).toMatchObject({
      ...body,
      service_id: "svc-1",
      available: true,
    });
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: [...CMCD_SCAN_COLUMNS],
      requireAnyColumns: [...CMCD_REQUIRED_ANY_COLUMNS],
    });

    vi.mocked(handleCmcdRequest).mockClear();
    const overrideFalse = await post("/api/cmcd/aggregates", { ...body, available: false }, "svc-1");
    expect(overrideFalse?.status).toBe(200);
    expect(vi.mocked(handleCmcdRequest).mock.calls[0][1]).toMatchObject({
      service_id: "svc-1",
      available: false,
    });

    resetCloudMetadataCache();
    servicesPayload = {
      services: [
        {
          service_id: "svc-1",
          edge_only: true,
          active_log_field_ids: ["ottfb", "ost", "edge"],
          cmcd: { enabled: false },
        },
      ],
    };
    vi.mocked(handleCmcdRequest).mockClear();
    const overrideTrue = await post("/api/cmcd/aggregates", { ...body, available: true }, "svc-1");
    expect(overrideTrue?.status).toBe(200);
    expect(vi.mocked(handleCmcdRequest).mock.calls[0][1]).toMatchObject({
      service_id: "svc-1",
      available: true,
    });

    vi.mocked(handleCmcdRequest).mockClear();
    vi.mocked(queryCmcdAggregatesChunked).mockClear();
    vi.mocked(streamCloudRange).mockClear();
    const MiB = 1024 * 1024;
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(
      new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB }),
    );
    const chunked = await post("/api/cmcd/aggregates", body, "svc-1");
    expect(chunked?.status).toBe(200);
    expect(handleCmcdRequest).not.toHaveBeenCalled();
    expect(queryCmcdAggregatesChunked).toHaveBeenCalledTimes(1);
    expect(vi.mocked(queryCmcdAggregatesChunked).mock.calls[0][0]).toMatchObject({
      ...body,
      service_id: "svc-1",
      available: false,
    });
    expect(streamCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(streamCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: [...CMCD_SCAN_COLUMNS],
      requireAnyColumns: [...CMCD_REQUIRED_ANY_COLUMNS],
    });
  });
});
