// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cloudControlRoomCorrelate, cloudControlRoomRecentErrors } from "./control-room";
import { resetCloudMetadataCache, seedCloudMetadata } from "./metadata-cache";
import { resetRealtimeCursors } from "./control-room-cursors";
import { resetCloudPlatformBundleCache } from "./adapter";
import { createNodeBackend, DuckDBAnalyticalEngine } from "./dashboard/duckdb";
import { ensureCloudRange } from "./range-loader";

vi.mock("./range-loader", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./range-loader")>()),
  ensureCloudRange: vi.fn(),
}));

let engines: DuckDBAnalyticalEngine[] = [];

beforeEach(() => {
  engines = [];
  resetRealtimeCursors();
  resetCloudMetadataCache();
  resetCloudPlatformBundleCache();
  vi.clearAllMocks();
});

afterEach(async () => {
  for (const engine of engines) {
    await engine.reset();
  }
  engines = [];
  vi.restoreAllMocks();
});

describe("Cloud Control Room with real ParquetBindingStore + DuckDB", () => {
  it("resolves present columns, filters ts_ms window, returns recent errors, and splits waf_sig tags", async () => {
    const latestIso = "2026-12-15T20:10:00.000Z";
    const latestMs = Date.parse(latestIso);
    const inWindowMs = latestMs - 120_000;
    const outOfWindowMs = latestMs - 2 * 3_600_000;
    seedCloudMetadata("/api/log-extents", JSON.stringify({ latest_log_at: latestIso }));

    const bytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(outOfWindowMs), new Date(inWindowMs - 5_000), new Date(inWindowMs)] },
        { name: "status", type: "INT32", data: [500, 403, 502] },
        { name: "url", type: "STRING", data: ["/old-500", "/blocked", "/origin-down"] },
        { name: "pop", type: "STRING", data: ["SJC", "IAD", "CHI"] },
        { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.2", "198.51.100.3"] },
        { name: "waf_sig", type: "STRING", data: ["OLD_TAG", "SQLI, XSS", "SQLI"] },
      ],
    });

    const engine = new DuckDBAnalyticalEngine({ backendFactory: createNodeBackend });
    engines.push(engine);
    const lease = engine.lease([]);
    try {
      await lease.ingestFile("req:file-1", "processed/request/file-1.parquet", bytes, undefined, new AbortController().signal, "request");
      await lease.publishView(new AbortController().signal);
      vi.mocked(ensureCloudRange).mockImplementation(async () => engine.readContext());

      const errRes = await cloudControlRoomRecentErrors(
        new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
        "svc-1",
        { maskIps: true, isNoPiiRole: false },
      );
      expect(errRes.status).toBe(200);
      const errJson = (await errRes.json()) as { errors: Array<{ status: number; url: string; pop: string; client_ip: string }> };
      expect(errJson.errors).toHaveLength(2);
      expect(errJson.errors[0]).toMatchObject({ status: 502, url: "/origin-down", pop: "CHI", client_ip: "198.51.100.xxx" });
      expect(errJson.errors[1]).toMatchObject({ status: 403, url: "/blocked", pop: "IAD", client_ip: "198.51.100.xxx" });

      const corrRes = await cloudControlRoomCorrelate(
        new Request("http://localhost/api/services/svc-1/control-room/correlate", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ dimension: "waf_sig", window_minutes: 60, limit: 5 }),
        }),
        "svc-1",
        { maskIps: false, isNoPiiRole: false },
      );
      expect(corrRes.status).toBe(200);
      const corrJson = (await corrRes.json()) as { top: Array<{ value: string; count: number }> };
      expect(corrJson.top).toEqual([
        { value: "SQLI", count: 2 },
        { value: "XSS", count: 1 },
      ]);
    } finally {
      lease.release();
    }
  });
});
