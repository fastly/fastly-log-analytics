import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { resolveBubbleUpBounds } from "@/components/BubbleUpPanel";
import { queryAssetsAggregates } from "@/lib/cloud-engine/assets";
import { fixtureSourceMarker } from "@/lib/cloud-engine/dashboard/parquet-fixture";
import { queryCloudScoring } from "@/lib/cloud-engine/scoring-reads";
import type { components } from "@/types/api.generated";

const OPENAPI_PATH = resolve(__dirname, "..", "..", "openapi.json");
const OPENAPI = JSON.parse(readFileSync(OPENAPI_PATH, "utf-8")) as {
  components?: { schemas?: Record<string, { required?: string[]; properties?: Record<string, unknown> }> };
};

vi.mock("@/lib/cloud-engine/active-log-fields", () => ({
  cloudActiveLogFieldIds: vi.fn(
    async () => new Set(["timestamp", "url", "status", "cache", "ttl", "resp_bytes", "resp_header_content_encoding", "edge_score", "edge_sid"]),
  ),
}));

vi.mock("@/lib/cloud-engine/range-loader", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/cloud-engine/range-loader")>()),
  cloudReadContext: () => ({
    getPresentColumns: async () => new Set(["timestamp", "ts_ms", "edge", "edge_sid", "edge_score"]),
    executeSql: async (sql: string) => {
      if (sql.includes("ORDER BY edge_score DESC")) {
        return [{ timestamp: "2026-11-20T11:00:00Z", edge_sid: "sid-1", edge_score: 92, sql }];
      }
      return [];
    },
  }),
}));

describe("Phase 4 cross-edition parity contracts", () => {
  it("Assets URL tables: Cloud low_ttl_assets and large_uncompressed_assets satisfy High-Scale wire contract keys", async () => {
    const fakeEngine = {
      getPresentColumns: async () => new Set(["url", "cache", "ttl", "resp_bytes", "status", "content_encoding", "_fla_source_fields_v1"]),
      executeSql: async <T = Record<string, unknown>>(sql: string): Promise<T[]> => {
        const rows: Record<string, unknown>[] = [];
        if (sql.includes("'coverage' AS kind")) {
          rows.push({ kind: "coverage", marker: fixtureSourceMarker(["ttl", "resp_header_content_encoding"]) });
        }
        if (sql.includes("'dim'::VARCHAR AS kind")) {
          rows.push({
            kind: "dim",
            asset_type: "Images",
            cache_status: "MISS",
            content_encoding: "uncompressed",
            is_compressed: 0,
            is_compressible: 0,
            requests: 40,
            total_bytes: 4096,
            sum_ttfb: 400,
            sum_origin_ms: 200,
            origin_Count: 40,
          });
        }
        if (sql.includes("'large'::VARCHAR AS kind")) {
          rows.push({
            kind: "large",
            url: "/app.js",
            asset_type: "JavaScript/CSS",
            content_encoding: "uncompressed",
            requests: 12,
            avg_size_bytes: 20480.4,
            status: 200,
            total_bytes: 245765,
          });
        }
        if (sql.includes("'low_ttl'::VARCHAR AS kind")) {
          rows.push({
            kind: "low_ttl",
            url: "/hero.png",
            asset_type: "Images",
            cache_status: "MISS",
            requests: 40,
            avg_ttl_seconds: 60.5,
            hit_ratio_pct: 0.0,
          });
        }
        return rows as T[];
      },
    };

    const res = await queryAssetsAggregates({
      service_id: "svc-parity",
      start_time: "2026-11-25T10:00:00Z",
      end_time: "2026-11-25T11:00:00Z",
      engine: fakeEngine,
    });

    const lowTtl = (res.low_ttl_assets as Array<Record<string, unknown>>)[0];
    expect(lowTtl).toEqual({
      url: "/hero.png",
      asset_type: "Images",
      cache_status: "MISS",
      requests: 40,
      avg_ttl_seconds: 60.5,
      avg_ttl: 60.5,
      hit_ratio_pct: 0,
    });
    for (const reqKey of OPENAPI.components?.schemas?.LowTtlAssetRow?.required ?? []) {
      expect(lowTtl).toHaveProperty(reqKey);
    }

    const large = (res.large_uncompressed_assets as Array<Record<string, unknown>>)[0];
    expect(large).toEqual({
      url: "/app.js",
      asset_type: "JavaScript/CSS",
      content_encoding: "uncompressed",
      requests: 12,
      avg_size_bytes: 20480.4,
      avg_bytes: 20480.4,
      status: 200,
      total_bytes: 245765,
    });
    for (const reqKey of OPENAPI.components?.schemas?.LargeUncompressedAssetRow?.required ?? []) {
      expect(large).toHaveProperty(reqKey);
    }
  });

  it("Scoring time anchor: Cloud honors end_time before clamp_end identically to High-Scale", async () => {
    const endMs = Date.parse("2026-11-20T12:00:00Z");
    const clampMs = Date.parse("2026-11-20T18:00:00Z");
    const reqEnd = new Request(
      "http://localhost/api/services/svc-1/scoring/top-flagged?since_hours=6&end_time=2026-11-20T12:00:00Z&clamp_end=2026-11-20T18:00:00Z",
    );
    const outEnd = (await queryCloudScoring(reqEnd, "top-flagged")) as { rows: Array<Record<string, unknown>> };
    const sqlEnd = String(outEnd.rows[0].sql);
    expect(sqlEnd).toContain(`ts_ms >= ${endMs - 6 * 3_600_000} AND ts_ms <= ${endMs}`);

    const reqClamp = new Request(
      "http://localhost/api/services/svc-1/scoring/top-flagged?since_hours=12&clamp_end=2026-11-20T18:00:00Z",
    );
    const outClamp = (await queryCloudScoring(reqClamp, "top-flagged")) as { rows: Array<Record<string, unknown>> };
    const sqlClamp = String(outClamp.rows[0].sql);
    expect(sqlClamp).toContain(`ts_ms >= ${clampMs - 12 * 3_600_000} AND ts_ms <= ${clampMs}`);
  });

  it("BubbleUp default baseline: resolves preceding equal-span window when baseline bounds are omitted", () => {
    const startMs = Date.parse("2026-12-01T04:00:00Z");
    const endMs = Date.parse("2026-12-01T06:00:00Z");
    expect(resolveBubbleUpBounds(startMs, endMs)).toEqual({
      startTime: startMs,
      endTime: endMs,
      baselineStartTime: Date.parse("2026-12-01T02:00:00Z"),
      baselineEndTime: startMs,
    });
    expect(resolveBubbleUpBounds(startMs, endMs, Number.NaN, undefined)).toEqual({
      startTime: startMs,
      endTime: endMs,
      baselineStartTime: Date.parse("2026-12-01T02:00:00Z"),
      baselineEndTime: startMs,
    });
  });

  it("Dashboard bundle shape: BundleResponse accepts aggregates and top_bots as shared core fields", () => {
    const bundle: components["schemas"]["BundleResponse"] = {
      _is_cached: false,
      _section_timings: [],
      aggregates: {
        _is_cached: false,
        _section_timings: [],
        data: {},
        time_series: [],
        map_data: [],
        where_clause: "1=1",
        interval: "1 hour",
        metric: "requests",
        total_rows: 0,
        total_rows_total: 0,
      },
      top_bots: {
        _is_cached: false,
        _section_timings: [],
        bots: [],
        ngwaf_bots: [],
      },
    };
    expect(bundle.aggregates).toBeDefined();
    expect(bundle.top_bots).toBeDefined();
  });
});
