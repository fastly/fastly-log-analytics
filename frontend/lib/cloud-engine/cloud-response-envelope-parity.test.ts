// @vitest-environment node

import { describe, expect, it, vi } from "vitest";

vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set<string>(),
}));

import { executeCloudQuery, getQuerySchema } from "./query";
import { handleSessionsDetail, handleSessionsList } from "./sessions";

describe("Cloud successful response envelope parity", () => {
  it("matches the generated QuerySchemaResponse envelope", () => {
    const response = getQuerySchema("svc-1", false, [
      { column: "timestamp", type: "TIMESTAMPTZ" },
    ]) as unknown as Record<string, unknown>;

    expect({
      _is_cached: response._is_cached,
      _debug_queries: response._debug_queries,
      _debug_calls: response._debug_calls,
      _section_timings: response._section_timings,
      has_debug_queries: "debug_queries" in response,
      has_debug_calls: "debug_calls" in response,
    }).toEqual({
      _is_cached: false,
      _debug_queries: [],
      _debug_calls: [],
      _section_timings: [],
      has_debug_queries: false,
      has_debug_calls: false,
    });
  });

  it("sends POST /api/query telemetry under the envelope keys the debug panel reads", async () => {
    const result = await executeCloudQuery(
      { sql: "SELECT url FROM logs", max_rows: 10 },
      { runSql: async () => [{ url: "/a" }] },
    );
    const response = result.body as unknown as Record<string, unknown>;

    expect(result.status).toBe(200);
    expect(response._debug_queries).toEqual([
      expect.objectContaining({ engine: "DuckDB-Wasm", sql: expect.any(String) }),
    ]);
    expect(response._debug_calls).toEqual([]);
    expect(response._section_timings).toEqual([
      { name: "query", duration_ms: response.elapsed_ms },
    ]);
    for (const legacy of ["debug_queries", "debug_calls", "section_timings", "execution_time_ms"]) {
      expect(response, legacy).not.toHaveProperty(legacy);
    }
  });

  it("matches the generated SessionsResponse envelope", async () => {
    const result = await handleSessionsList(
      {
        start_time: "2026-11-01T00:00:00Z",
        end_time: "2026-11-01T01:00:00Z",
        sort_by: "req_count",
      },
      {
        availableColumns: new Set(["timestamp", "ip"]),
        runSql: async () => [],
      },
    );
    const response = result.body as unknown as Record<string, unknown>;

    expect({
      status: result.status,
      _is_cached: response._is_cached,
      exposes_section_timings: Array.isArray(response._section_timings),
      has_section_timings: "section_timings" in response,
    }).toEqual({
      status: 200,
      _is_cached: false,
      exposes_section_timings: true,
      has_section_timings: false,
    });
  });

  it("matches the generated SessionDetailResponse envelope", async () => {
    const result = await handleSessionsDetail(
      {
        ip: "198.51.100.10",
        start_time: "2026-11-01T00:00:00Z",
        end_time: "2026-11-01T00:05:00Z",
      },
      {
        runSql: async () => [
          {
            timestamp: "2026-11-01T00:01:00Z",
            url: "/asset.m4s",
          },
        ],
      },
    );
    const response = result.body as unknown as Record<string, unknown>;

    expect({
      status: result.status,
      _is_cached: response._is_cached,
      data: response.data,
      columns: response.columns,
    }).toEqual({
      status: 200,
      _is_cached: false,
      data: [
        {
          timestamp: "2026-11-01T00:01:00Z",
          url: "/asset.m4s",
        },
      ],
      columns: ["timestamp", "url"],
    });
  });
});
