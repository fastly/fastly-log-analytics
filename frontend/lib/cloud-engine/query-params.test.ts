import { describe, expect, it } from "vitest";
import {
  ALIGN_MIN_WINDOW_HOURS,
  alignCompletedHourWindow,
  analyticsFiltersToSql,
  filtersPayloadToPredicates,
  isEmptyRollupAnswer,
  queryRange,
  readRequestParams,
  rangeServiceSql,
  resolveRangeTokenWindow,
  serviceScopeSql,
} from "./query-params";

describe("Cloud query parameter helpers", () => {
  it("merges URL and JSON request parameters", async () => {
    const request = new Request("https://example.test/api/example?start=old&source=query", {
      method: "POST",
      body: JSON.stringify({ start: "new", filters: { status: { values: ["200"], mode: "include" } } }),
    });

    await expect(readRequestParams(request)).resolves.toEqual({
      start: "new",
      source: "query",
      filters: { status: { values: ["200"], mode: "include" } },
    });
  });

  it("builds deterministic filters, range and service predicates", () => {
    const filters = {
      status: [
        { values: ["200", "201"], mode: "include" as const },
        { values: ["500"], mode: "exclude" as const },
      ],
    };

    expect(filtersPayloadToPredicates(filters)).toEqual([
      { field: "status", value: "200", mode: "include" },
      { field: "status", value: "201", mode: "include" },
      { field: "status", value: "500", mode: "exclude" },
    ]);
    expect(rangeServiceSql({
      start_time: "2026-01-01T00:00:00.000Z",
      end_time: "2026-01-01T01:00:00.000Z",
      service_id: "svc'one",
    })).toEqual([
      "1=1",
      "ts_ms >= 1767225600000",
      "ts_ms < 1767229200000",
      "(service_id = 'svc''one' OR NOT EXISTS (SELECT 1 FROM requests WHERE service_id IS NOT NULL LIMIT 1))",
    ].join(" AND "));
    expect(serviceScopeSql("svc'one")).toBe(
      "(service_id = 'svc''one' OR NOT EXISTS (SELECT 1 FROM requests WHERE service_id IS NOT NULL LIMIT 1))",
    );
    expect(serviceScopeSql("svc'one", "client_vitals")).toBe(
      "(service_id = 'svc''one' OR NOT EXISTS (SELECT 1 FROM client_vitals WHERE service_id IS NOT NULL LIMIT 1))",
    );
    expect(serviceScopeSql(undefined)).toBe("1=1");
    expect(analyticsFiltersToSql(filters)).toContain("status");
  });

  it("preserves numeric-suffixed custom fields like response_1 without aliasing response", () => {
    const filters = {
      response_1: [
        { values: ["alpha", "beta"], mode: "include" as const },
        { values: ["gamma"], mode: "exclude" as const },
      ],
      response: { values: ["ok"], mode: "include" as const },
    };

    expect(filtersPayloadToPredicates(filters)).toEqual([
      { field: "response_1", value: "alpha", mode: "include" },
      { field: "response_1", value: "beta", mode: "include" },
      { field: "response_1", value: "gamma", mode: "exclude" },
      { field: "response", value: "ok", mode: "include" },
    ]);
    const sql = analyticsFiltersToSql(
      filters,
      new Map([
        ["response_1", "VARCHAR"],
        ["response", "VARCHAR"],
      ]),
    );
    expect(sql).toContain("response_1");
    expect(sql).toContain("response");
  });

  it("ignores FilterSpec objects like { mode: 'exclude' } without values instead of stringifying them", () => {
    expect(
      filtersPayloadToPredicates({
        status: [{ mode: "exclude" }, { values: ["200"], mode: "include" }],
        country: [{ mode: "exclude" }],
      }),
    ).toEqual([{ field: "status", value: "200", mode: "include" }]);
  });

  it("resolves the established range aliases and default lookback", () => {
    const range = queryRange(
      { start: "2026-01-01T00:00:00Z", end: "2026-01-01T02:00:00Z" },
      24,
    );
    expect(range).toEqual({
      start: "2026-01-01T00:00:00Z",
      end: "2026-01-01T02:00:00Z",
    });

    expect(queryRange({ end_time: "2026-01-02T00:00:00Z" }, 24)).toEqual({
      start: "2026-01-01T00:00:00.000Z",
      end: "2026-01-02T00:00:00Z",
    });
  });

  it("prioritizes quantized range_token+anchor over unquantized start_time/end_time", () => {
    expect(resolveRangeTokenWindow("24h", "2026-12-14T23:39:26.456Z")).toEqual({
      start: "2026-12-13T23:39:00Z",
      end: "2026-12-14T23:39:00Z",
    });
    expect(resolveRangeTokenWindow("auto", "2026-12-14T23:39:26Z")).toBeNull();
    expect(
      queryRange(
        {
          range_token: "24h",
          anchor: "2026-12-14T23:39:26Z",
          start_time: "2026-12-13T23:39:26.000Z",
          end_time: "2026-12-14T23:39:26.000Z",
        },
        24,
      ),
    ).toEqual({
      start: "2026-12-13T23:39:00Z",
      end: "2026-12-14T23:39:00Z",
    });
    expect(queryRange({ range_token: "3d", end: "2026-01-10T00:00:00Z" }, 24)).toEqual({
      start: "2026-01-07T00:00:00.000Z",
      end: "2026-01-10T00:00:00Z",
    });
    expect(
      queryRange(
        {
          range_token: null,
          anchor: "2026-12-14T23:39:26Z",
          start_time: "2026-12-13T23:39:26.000Z",
          end_time: "2026-12-14T23:39:26.000Z",
        },
        24,
      ),
    ).toEqual({
      start: "2026-12-13T23:39:26.000Z",
      end: "2026-12-14T23:39:26.000Z",
    });
  });

  it("aligns >= 4h relative windows to completed UTC hours while preserving 1h and explicit custom windows", () => {
    expect(ALIGN_MIN_WINDOW_HOURS).toBe(4);
    expect(
      alignCompletedHourWindow(
        {
          range_token: "6h",
          anchor: "2026-12-28T13:03:00Z",
          start_time: "2026-12-28T07:03:12.345Z",
          end_time: "2026-12-28T13:03:12.345Z",
        },
        "2026-12-28T07:03:00Z",
        "2026-12-28T13:03:00Z",
      ),
    ).toEqual({
      start: "2026-12-28T07:00:00Z",
      end: "2026-12-28T13:00:00Z",
    });
    expect(
      alignCompletedHourWindow(
        { range_token: "6h" },
        "2026-12-28T07:03:00Z",
        "2026-12-28T13:03:00Z",
      ),
    ).toEqual({
      start: "2026-12-28T07:00:00Z",
      end: "2026-12-28T13:00:00Z",
    });
    expect(
      alignCompletedHourWindow(
        { range_token: "24h", anchor: "2026-12-25T22:17:26Z" },
        "2026-12-24T22:17:00Z",
        "2026-12-25T22:17:00Z",
      ),
    ).toEqual({
      start: "2026-12-24T22:00:00Z",
      end: "2026-12-25T22:00:00Z",
    });
    expect(
      alignCompletedHourWindow(
        { range_token: "1h", anchor: "2026-12-28T13:03:00Z" },
        "2026-12-28T12:03:00Z",
        "2026-12-28T13:03:00Z",
      ),
    ).toBeNull();
    expect(
      alignCompletedHourWindow(
        { range_token: "3h", anchor: "2026-12-28T13:03:00Z" },
        "2026-12-28T10:03:00Z",
        "2026-12-28T13:03:00Z",
      ),
    ).toBeNull();
    expect(
      alignCompletedHourWindow(
        {
          start_time: "2026-12-28T07:03:00Z",
          end_time: "2026-12-28T13:03:00Z",
        },
        "2026-12-28T07:03:00Z",
        "2026-12-28T13:03:00Z",
      ),
    ).toBeNull();
    expect(
      alignCompletedHourWindow(
        {
          range_token: "6h",
          end_time: "2026-12-28T13:03:00Z",
        },
        "2026-12-28T07:03:00Z",
        "2026-12-28T13:03:00Z",
      ),
    ).toBeNull();
    expect(
      alignCompletedHourWindow(
        { range_token: "6h", anchor: "2026-12-28T13:00:00Z" },
        "2026-12-28T07:00:00Z",
        "2026-12-28T13:00:00Z",
      ),
    ).toBeNull();
  });

  it("detects empty rollup answers across route shapes without misclassifying non-empty or partial responses", () => {
    expect(isEmptyRollupAnswer(null)).toBe(false);
    expect(isEmptyRollupAnswer({ no_data: true })).toBe(true);
    expect(isEmptyRollupAnswer({ overview: { total_requests: 0 } })).toBe(true);
    expect(isEmptyRollupAnswer({ overview: { total_requests: 5 } })).toBe(false);
    expect(isEmptyRollupAnswer({ summary: { total_requests: 0 } })).toBe(true);
    expect(isEmptyRollupAnswer({ waterfall: { total_requests: 0 } })).toBe(true);
    expect(isEmptyRollupAnswer({ health: { total_requests: 0 } })).toBe(true);
    expect(isEmptyRollupAnswer({ quality: { total_requests: 0 } })).toBe(true);
    expect(isEmptyRollupAnswer({ req_size_dist: { total_requests: 0 } })).toBe(true);
    expect(isEmptyRollupAnswer({ ipv6_adoption: { total: 0 } })).toBe(true);
    expect(isEmptyRollupAnswer({ summary: { has_data: false }, status_codes: { rows: [] } })).toBe(true);
    expect(isEmptyRollupAnswer({ summary: { has_data: false }, status_codes: { rows: [{ status: 200, count: 4 }] } })).toBe(false);
    expect(isEmptyRollupAnswer({ overview: { total_requests: 0 }, residual: { start_time: "x" } })).toBe(false);
    expect(isEmptyRollupAnswer({ scatter: [] })).toBe(false);
  });
});
