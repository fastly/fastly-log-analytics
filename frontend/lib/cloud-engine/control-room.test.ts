import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { handleCloudAnalyticalRequest, resetCloudMetadataCache, resetCloudPlatformBundleCache } from "./adapter";
import {
  CONTROL_ROOM_SCAN_BYTES,
  cloudControlRoomCorrelate,
  cloudControlRoomRecentErrors,
  cloudRealtimeSeed,
  getRealtimeCursor,
  resetRealtimeCursors,
  setRealtimeCursor,
} from "./control-room";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { notifyDashboardCatalogChange, subscribeCatalogCommit } from "./dashboard/client";
import { seedCloudMetadata } from "./metadata-cache";
import { CloudBudgetError, ensureCloudRange } from "./range-loader";

vi.mock("./range-loader", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./range-loader")>()),
  ensureCloudRange: vi.fn(),
}));

beforeEach(() => {
  localStorage.clear();
  resetRealtimeCursors();
  resetCloudMetadataCache();
  resetCloudPlatformBundleCache();
  vi.clearAllMocks();
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  resetRealtimeCursors();
  resetCloudMetadataCache();
  resetCloudPlatformBundleCache();
});

describe("Cloud Control Room handlers", () => {
  it("bridges realtime-seed through /api/realtime/seed and stores the service cursor", async () => {
    const fetcher = vi.fn(async () =>
      Response.json({
        ticks: [{ event: "metrics_tick", timestamp: "2026-12-01T00:00:00Z", status: "ok", data: { requests_per_second: 12 } }],
        cursor: 1700000123,
      }),
    );
    vi.stubGlobal("fetch", fetcher);

    const res = await cloudRealtimeSeed(new Request("http://localhost/api/services/svc-1/realtime-seed"), "svc-1");
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({
      ticks: [{ event: "metrics_tick", timestamp: "2026-12-01T00:00:00Z", status: "ok", data: { requests_per_second: 12 } }],
    });
    expect(getRealtimeCursor("svc-1")).toBe(1700000123);
    expect(fetcher).toHaveBeenCalledWith(
      "/api/realtime/seed?service_id=svc-1",
      expect.objectContaining({ method: "GET", credentials: "include", cache: "no-store" }),
    );
  });

  it("normalizes and clears realtime cursors", () => {
    setRealtimeCursor("svc-1", -5);
    expect(getRealtimeCursor("svc-1")).toBe(0);
    setRealtimeCursor("svc-1", 42.9);
    expect(getRealtimeCursor("svc-1")).toBe(42);
    resetRealtimeCursors();
    expect(getRealtimeCursor("svc-1")).toBe(0);
  });

  it("returns pii_restricted without fetching extents or files for analyst-no-pii", async () => {
    const fetcher = vi.fn();
    vi.stubGlobal("fetch", fetcher);

    const errRes = await cloudControlRoomRecentErrors(
      new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
      "svc-1",
      { maskIps: true, isNoPiiRole: true },
    );
    expect(errRes.status).toBe(200);
    expect(await errRes.json()).toEqual({
      errors: [],
      window_seconds: 0,
      latest_log_at: null,
      lag_seconds: null,
      pii_restricted: true,
    });

    const corrRes = await cloudControlRoomCorrelate(
      new Request("http://localhost/api/services/svc-1/control-room/correlate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ dimension: "waf_sig", window_minutes: 60, limit: 5 }),
      }),
      "svc-1",
      { maskIps: true, isNoPiiRole: true },
    );
    expect(corrRes.status).toBe(200);
    expect(await corrRes.json()).toEqual({
      dimension: "waf_sig",
      top: [],
      freshness: { latest_log_at: null, lag_seconds: 0 },
      pii_restricted: true,
    });
    expect(fetcher).not.toHaveBeenCalled();
    expect(ensureCloudRange).not.toHaveBeenCalled();
  });

  it("queries recent 4xx/5xx errors from DuckDB-WASM and masks client IPs when maskIps is true", async () => {
    seedCloudMetadata(
      "/api/log-extents",
      JSON.stringify({ latest_log_at: "2026-12-01T00:10:00.000Z" }),
    );
    const release = vi.fn();
    const executeSql = vi.fn(async (_sql: string, _params: unknown[], _signal: AbortSignal) => [
      { ts_ms: Date.parse("2026-12-01T00:09:58.000Z"), status: 503, url: "/api/boom", pop: "SJC", client_ip: "203.0.113.45" },
      { ts_ms: Date.parse("2026-12-01T00:09:40.000Z"), status: 404, url: "/missing", pop: "IAD", client_ip: "2001:db8:1234::1" },
    ]);
    vi.mocked(ensureCloudRange).mockResolvedValue({
      executeSql,
      getPresentColumns: async () => new Set(["timestamp", "status", "url", "pop", "ip"]),
      release,
      assertCurrent: () => {},
    } as never);

    const res = await cloudControlRoomRecentErrors(
      new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
      "svc-1",
      { maskIps: true, isNoPiiRole: false },
    );
    expect(res.status).toBe(200);
    const json = (await res.json()) as {
      errors: Array<{ status: number; url: string; pop: string; client_ip: string }>;
      window_seconds: number;
      latest_log_at: string;
    };
    expect(json.window_seconds).toBe(300);
    expect(json.latest_log_at).toBe("2026-12-01T00:10:00.000Z");
    expect(json.errors).toHaveLength(2);
    expect(json.errors[0]).toMatchObject({ status: 503, url: "/api/boom", pop: "SJC", client_ip: "203.0.113.xxx" });
    expect(json.errors[1].client_ip).toBe("2001:db8:1234::");
    expect(executeSql).toHaveBeenCalledWith(
      expect.stringContaining(
        `epoch_ms("timestamp") >= ${Date.parse("2026-12-01T00:05:00.000Z")}`,
      ),
      [],
      expect.any(AbortSignal),
    );
    expect(executeSql.mock.calls[0][0]).toContain(
      `epoch_ms("timestamp") < ${Date.parse("2026-12-01T00:10:01.000Z")}`,
    );
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: ["timestamp", "ts_ms", "status", "url", "pop", "ip"],
      maxBytes: CONTROL_ROOM_SCAN_BYTES,
      maxFiles: 256,
      preferRanges: true,
    });
    expect(release).toHaveBeenCalledTimes(1);
  });

  it("correlates waf_sig comma tokens, blocks client_ip under maskIps, and handles CloudBudgetError", async () => {
    seedCloudMetadata(
      "/api/log-extents",
      JSON.stringify({ latest_log_at: "2026-12-01T00:10:00.000Z" }),
    );
    const forbidden = await cloudControlRoomCorrelate(
      new Request("http://localhost/api/services/svc-1/control-room/correlate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ dimension: "client_ip", window_minutes: 60, limit: 5 }),
      }),
      "svc-1",
      { maskIps: true, isNoPiiRole: false },
    );
    expect(forbidden.status).toBe(403);
    expect((await forbidden.json()).detail.error).toBe("pii_policy_violation");

    const badDim = await cloudControlRoomCorrelate(
      new Request("http://localhost/api/services/svc-1/control-room/correlate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ dimension: "unknown_col", window_minutes: 60, limit: 5 }),
      }),
      "svc-1",
      { maskIps: false, isNoPiiRole: false },
    );
    expect(badDim.status).toBe(400);

    const release = vi.fn();
    vi.mocked(ensureCloudRange).mockResolvedValueOnce({
      executeSql: async () => [
        { value: "SQLI, XSS", count: 4 },
        { value: "SQLI", count: 3 },
      ],
      getPresentColumns: async () => new Set(["timestamp", "status", "ngwaf_signals"]),
      release,
      assertCurrent: () => {},
    } as never);

    const okRes = await cloudControlRoomCorrelate(
      new Request("http://localhost/api/services/svc-1/control-room/correlate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ dimension: "waf_sig", window_minutes: 60, limit: 5 }),
      }),
      "svc-1",
      { maskIps: false, isNoPiiRole: false },
    );
    expect(okRes.status).toBe(200);
    expect((await okRes.json()).top).toEqual([
      { value: "SQLI", count: 7 },
      { value: "XSS", count: 4 },
    ]);
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: ["timestamp", "ts_ms", "status", "waf_sig", "ngwaf_signals"],
      maxBytes: CONTROL_ROOM_SCAN_BYTES,
      maxFiles: 256,
      preferRanges: true,
    });
    expect(release).toHaveBeenCalledTimes(1);

    vi.mocked(ensureCloudRange).mockRejectedValueOnce(new CloudBudgetError("too big"));
    const overBudget = await cloudControlRoomCorrelate(
      new Request("http://localhost/api/services/svc-1/control-room/correlate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ dimension: "waf_sig", window_minutes: 60, limit: 5 }),
      }),
      "svc-1",
      { maskIps: false, isNoPiiRole: false },
    );
    expect(overBudget.status).toBe(200);
    expect(await overBudget.json()).toMatchObject({ top: [], budget_exceeded: true });
  });

  it("wires correlate through adapter as read-only without busting metadata cache", async () => {
    seedCloudMetadata("/api/log-extents", JSON.stringify({ latest_log_at: null }));
    const res = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/control-room/correlate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ dimension: "waf_sig", window_minutes: 60, limit: 5 }),
      }),
    );
    expect(res?.status).toBe(200);
    expect(await res?.json()).toMatchObject({ dimension: "waf_sig", top: [] });
  });

  it("enforces controlRoomPrivacy fallback on recent-errors and correlate through the adapter", async () => {
    const { useSessionRoleStore } = await import("@/stores/filterStore");
    const prevRole = useSessionRoleStore.getState().role;
    seedCloudMetadata("/api/log-extents", JSON.stringify({ latest_log_at: "2026-12-01T00:10:00.000Z" }));
    try {
      const errHeaderRes = await handleCloudAnalyticalRequest(
        new Request("http://localhost/api/services/svc-1/control-room/recent-errors", {
          headers: { "x-session-role": "analyst_masked" },
        }),
      );
      expect(errHeaderRes?.status).toBe(200);
      expect(await errHeaderRes?.json()).toEqual({
        errors: [],
        window_seconds: 0,
        latest_log_at: null,
        lag_seconds: null,
        pii_restricted: true,
      });

      const corrMaskHeaderRes = await handleCloudAnalyticalRequest(
        new Request("http://localhost/api/services/svc-1/control-room/correlate", {
          method: "POST",
          headers: { "content-type": "application/json", "x-mask-ips": "1" },
          body: JSON.stringify({ dimension: "client_ip", window_minutes: 60, limit: 5 }),
        }),
      );
      expect(corrMaskHeaderRes?.status).toBe(403);
      expect((await corrMaskHeaderRes?.json()).detail.error).toBe("pii_policy_violation");

      const corrNoPiiHeaderRes = await handleCloudAnalyticalRequest(
        new Request("http://localhost/api/services/svc-1/control-room/correlate", {
          method: "POST",
          headers: { "content-type": "application/json", "x-session-role": "analyst-no-pii" },
          body: JSON.stringify({ dimension: "waf_sig", window_minutes: 60, limit: 5 }),
        }),
      );
      expect(corrNoPiiHeaderRes?.status).toBe(200);
      expect(await corrNoPiiHeaderRes?.json()).toMatchObject({
        dimension: "waf_sig",
        top: [],
        pii_restricted: true,
      });

      useSessionRoleStore.setState({ role: "analyst_masked" });
      const corrStoreRes = await handleCloudAnalyticalRequest(
        new Request("http://localhost/api/services/svc-1/control-room/correlate", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ dimension: "client_ip", window_minutes: 60, limit: 5 }),
        }),
      );
      expect(corrStoreRes?.status).toBe(403);
      expect((await corrStoreRes?.json()).detail.error).toBe("pii_policy_violation");
      expect(ensureCloudRange).not.toHaveBeenCalled();
    } finally {
      useSessionRoleStore.setState({ role: prevRole });
    }
  });

  it("notifies subscribeCatalogCommit listeners on commit/resync but not ready", () => {
    const events: Array<string | undefined> = [];
    const unsubscribe = subscribeCatalogCommit((ev) => events.push(ev?.type));
    notifyDashboardCatalogChange({ type: "ready", generation: 1 }, "svc-1");
    notifyDashboardCatalogChange({ type: "commit", generation: 2 }, "svc-1");
    notifyDashboardCatalogChange({ type: "resync", generation: 3 }, "svc-1");
    unsubscribe();
    notifyDashboardCatalogChange({ type: "commit", generation: 4 }, "svc-1");
    expect(events).toEqual(["commit", "resync"]);
  });

  it("keeps realtime cursor monotonic across late seed responses and scrubs URL IPs when maskIps=true", async () => {
    setRealtimeCursor("svc-1", 420);
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json({ ticks: [], cursor: 100 })),
    );
    await cloudRealtimeSeed(new Request("http://localhost/api/services/svc-1/realtime-seed"), "svc-1");
    expect(getRealtimeCursor("svc-1")).toBe(420);

    seedCloudMetadata("/api/log-extents", JSON.stringify({ latest_log_at: "2026-11-30T12:00:00Z" }));
    const errRelease = vi.fn();
    vi.mocked(ensureCloudRange).mockResolvedValueOnce({
      executeSql: async () => [
        { ts_ms: 1_764_504_000_000, status: 502, url: "/proxy/203.0.113.5/status", pop: "SJC", client_ip: "198.51.100.7" },
      ],
      getPresentColumns: async () => new Set(["timestamp", "status", "url", "pop", "ip"]),
      release: errRelease,
      assertCurrent: () => {},
    } as never);
    const errRes = await cloudControlRoomRecentErrors(
      new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
      "svc-1",
      { maskIps: true, isNoPiiRole: false },
    );
    expect(errRes.status).toBe(200);
    expect((await errRes.json()).errors[0]).toMatchObject({
      url: "/proxy/0.0.0.0/status",
      client_ip: "198.51.100.xxx",
    });

    const corrRelease = vi.fn();
    vi.mocked(ensureCloudRange).mockResolvedValueOnce({
      executeSql: async () => [
        { value: "/proxy/203.0.113.5/status", count: 3 },
        { value: "/proxy/198.51.100.9/status", count: 2 },
      ],
      getPresentColumns: async () => new Set(["timestamp", "status", "url"]),
      release: corrRelease,
      assertCurrent: () => {},
    } as never);
    const corrRes = await cloudControlRoomCorrelate(
      new Request("http://localhost/api/services/svc-1/control-room/correlate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ dimension: "url", window_minutes: 60, limit: 5 }),
      }),
      "svc-1",
      { maskIps: true, isNoPiiRole: false },
    );
    expect(corrRes.status).toBe(200);
    expect((await corrRes.json()).top).toEqual([{ value: "/proxy/0.0.0.0/status", count: 5 }]);
  });

  it("streams overlapping compacted file chunks within the 8 MiB budget and merges top-20 recent errors", async () => {
    const latestIso = "2026-12-25T19:48:00.000Z";
    const latestMs = Date.parse(latestIso);
    const fromIso = new Date(latestMs - 300_000).toISOString();
    const toIso = new Date(latestMs + 1000).toISOString();
    seedCloudMetadata("/api/log-extents", JSON.stringify({ latest_log_at: latestIso }));

    const files = [
      { key: "processed/request/compact=1.parquet", bytes: 6.86 * 1024 * 1024 },
      { key: "processed/request/compact=2.parquet", bytes: 6.86 * 1024 * 1024 },
      { key: "processed/request/compact=3.parquet", bytes: 6.86 * 1024 * 1024 },
      { key: "processed/request/compact=4.parquet", bytes: 6.86 * 1024 * 1024 },
      { key: "processed/request/compact=5.parquet", bytes: 6.85 * 1024 * 1024 },
    ];
    const totalBytes = files.reduce((sum, f) => sum + f.bytes, 0);
    expect(totalBytes).toBeGreaterThan(34 * 1024 * 1024);

    const rowsByFile = new Map<string, Array<Record<string, unknown>>>(
      files.map((file, fileIdx) => [
        file.key,
        Array.from({ length: 5 }, (_, rowIdx) => ({
          ts_ms: latestMs - (rowIdx * files.length + fileIdx) * 1000,
          status: rowIdx === 0 && fileIdx === 2 ? 503 : 502,
          url: `/c${fileIdx + 1}/r${rowIdx}/203.0.113.${fileIdx + 1}`,
          pop: `POP${fileIdx + 1}`,
          client_ip: `198.51.100.${fileIdx + 1}`,
        })),
      ]),
    );

    const releases: Array<ReturnType<typeof vi.fn>> = [];
    const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned").mockResolvedValue(undefined);
    vi.mocked(ensureCloudRange).mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      expect(options?.projection?.maxBytes).toBe(CONTROL_ROOM_SCAN_BYTES);
      const fileKeys = options?.fileKeys;
      if (!fileKeys) {
        throw new CloudBudgetError(
          "Cloud query range needs 34.3 MiB but the browser scan budget is 8.0 MiB",
          { unit: "bytes", needed: Math.round(totalBytes), limit: CONTROL_ROOM_SCAN_BYTES },
          files.map((f) => ({ from: fromIso, to: toIso, fileKeys: new Set([f.key]) })),
        );
      }
      const key = [...fileKeys][0];
      const file = files.find((f) => f.key === key)!;
      expect(file.bytes).toBeLessThanOrEqual(CONTROL_ROOM_SCAN_BYTES);
      const release = vi.fn();
      releases.push(release);
      return {
        executeSql: async () => (key === files[0].key ? [] : rowsByFile.get(key) ?? []),
        getPresentColumns: async () =>
          key === files[0].key
            ? new Set(["timestamp", "url"])
            : new Set(["timestamp", "status", "url", "pop", "ip"]),
        release,
        assertCurrent: () => {},
      } as never;
    });

    const res = await cloudControlRoomRecentErrors(
      new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
      "svc-1",
      { maskIps: true, isNoPiiRole: false },
    );
    expect(res.status).toBe(200);
    const json = (await res.json()) as {
      errors: Array<{ event_id: string; timestamp: string; status: number; url: string; pop: string; client_ip: string }>;
      window_seconds: number;
      latest_log_at: string;
      budget_exceeded?: boolean;
      window_truncated?: boolean;
      truncated?: boolean;
    };
    expect(json.budget_exceeded).toBeUndefined();
    expect(json.window_truncated).toBeUndefined();
    expect(json.truncated).toBeUndefined();
    expect(json.window_seconds).toBe(300);
    expect(json.latest_log_at).toBe(latestIso);
    expect(json.errors).toHaveLength(20);
    expect(new Set(json.errors.map((e) => e.event_id)).size).toBe(20);
    // compact=1 lacks status and is skipped without failing compact=2..5.
    expect(json.errors[0]).toMatchObject({
      status: 502,
      url: "/c2/r0/0.0.0.0",
      pop: "POP2",
      client_ip: "198.51.100.xxx",
    });
    expect(json.errors[1]).toMatchObject({
      status: 503,
      url: "/c3/r0/0.0.0.0",
      pop: "POP3",
      client_ip: "198.51.100.xxx",
    });
    for (let i = 1; i < json.errors.length; i++) {
      expect(Date.parse(json.errors[i - 1].timestamp)).toBeGreaterThanOrEqual(Date.parse(json.errors[i].timestamp));
    }
    expect(ensureCloudRange).toHaveBeenCalledTimes(6);
    expect(releases).toHaveLength(5);
    for (const release of releases) expect(release).toHaveBeenCalledTimes(1);
    expect(evictSpy).toHaveBeenCalledTimes(5);
  });

  it("retries narrower windows ending at latest_log_at and marks window_truncated when 300s stays over budget", async () => {
    const latestIso = "2026-12-25T19:48:00.000Z";
    const latestMs = Date.parse(latestIso);
    seedCloudMetadata("/api/log-extents", JSON.stringify({ latest_log_at: latestIso }));

    const seenFroms: string[] = [];
    vi.mocked(ensureCloudRange).mockImplementation(async (from) => {
      seenFroms.push(from);
      const spanSeconds = Math.round((latestMs - Date.parse(from)) / 1000);
      if (spanSeconds > 60) {
        throw new CloudBudgetError(
          "single compact exceeds 8 MiB",
          { unit: "bytes", needed: 10 * 1024 * 1024, limit: CONTROL_ROOM_SCAN_BYTES },
        );
      }
      return {
        executeSql: async () => [
          { ts_ms: latestMs - 10_000, status: 504, url: "/slow", pop: "SJC", client_ip: "198.51.100.9" },
        ],
        getPresentColumns: async () => new Set(["timestamp", "status", "url", "pop", "ip"]),
        release: vi.fn(),
        assertCurrent: () => {},
      } as never;
    });

    const res = await cloudControlRoomRecentErrors(
      new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
      "svc-1",
      { maskIps: false, isNoPiiRole: false },
    );
    expect(res.status).toBe(200);
    const json = (await res.json()) as {
      errors: Array<{ status: number; url: string }>;
      window_seconds: number;
      window_truncated?: boolean;
      budget_exceeded?: boolean;
    };
    expect(seenFroms).toEqual([
      new Date(latestMs - 300_000).toISOString(),
      new Date(latestMs - 120_000).toISOString(),
      new Date(latestMs - 60_000).toISOString(),
    ]);
    expect(json.window_seconds).toBe(60);
    expect(json.window_truncated).toBe(true);
    expect(json.budget_exceeded).toBeUndefined();
    expect(json.errors).toMatchObject([{ status: 504, url: "/slow" }]);
  });

  it("caps chunk scans at 8 chunks and marks truncated without failing, and returns budget_exceeded when all windows fail", async () => {
    const latestIso = "2026-12-25T19:48:00.000Z";
    const latestMs = Date.parse(latestIso);
    const fromIso = new Date(latestMs - 300_000).toISOString();
    const toIso = new Date(latestMs + 1000).toISOString();
    seedCloudMetadata("/api/log-extents", JSON.stringify({ latest_log_at: latestIso }));

    const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned").mockResolvedValue(undefined);
    const tenChunks = Array.from({ length: 10 }, (_, idx) => ({
      from: fromIso,
      to: toIso,
      fileKeys: new Set([`processed/request/compact=${idx + 1}.parquet`]),
    }));
    vi.mocked(ensureCloudRange).mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      if (!options?.fileKeys) {
        throw new CloudBudgetError(
          "10 overlapping compacts exceed 8 MiB",
          { unit: "bytes", needed: 60 * 1024 * 1024, limit: CONTROL_ROOM_SCAN_BYTES },
          tenChunks,
        );
      }
      const key = [...options.fileKeys][0];
      return {
        executeSql: async () => [
          { ts_ms: latestMs - 1000, status: 500, url: `/${key}`, pop: "IAD", client_ip: "198.51.100.1" },
        ],
        getPresentColumns: async () => new Set(["timestamp", "status", "url", "pop", "ip"]),
        release: vi.fn(),
        assertCurrent: () => {},
      } as never;
    });

    const cappedRes = await cloudControlRoomRecentErrors(
      new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
      "svc-1",
      { maskIps: false, isNoPiiRole: false },
    );
    expect(cappedRes.status).toBe(200);
    const cappedJson = (await cappedRes.json()) as {
      errors: unknown[];
      window_seconds: number;
      truncated?: boolean;
      budget_exceeded?: boolean;
    };
    expect(cappedJson.window_seconds).toBe(300);
    expect(cappedJson.truncated).toBe(true);
    expect(cappedJson.budget_exceeded).toBeUndefined();
    expect(cappedJson.errors).toHaveLength(8);
    expect(ensureCloudRange).toHaveBeenCalledTimes(9);
    expect(evictSpy).toHaveBeenCalledTimes(8);

    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(ensureCloudRange).mockRejectedValue(new CloudBudgetError("always over budget"));
    const exhaustedRes = await cloudControlRoomRecentErrors(
      new Request("http://localhost/api/services/svc-1/control-room/recent-errors"),
      "svc-1",
      { maskIps: false, isNoPiiRole: false },
    );
    expect(exhaustedRes.status).toBe(200);
    expect(await exhaustedRes.json()).toEqual({
      errors: [],
      window_seconds: 0,
      latest_log_at: latestIso,
      lag_seconds: expect.any(Number),
      budget_exceeded: true,
    });
    expect(ensureCloudRange).toHaveBeenCalledTimes(4);
  });
});
