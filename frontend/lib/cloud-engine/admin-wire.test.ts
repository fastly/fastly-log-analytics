import { beforeEach, describe, expect, it, vi } from "vitest";
import { cloudAdminWire, resetCronWireCache } from "./admin-wire";
import { adminRequest, deleteLogHistory, purgeQuarantine } from "./telemetry/admin";
import { queryOpsLogs } from "./telemetry/client";

vi.mock("./telemetry/admin", () => ({
  adminRequest: vi.fn(), deleteLogHistory: vi.fn(), purgeQuarantine: vi.fn(),
}));
vi.mock("./telemetry/client", () => ({
  queryOpsLogs: vi.fn(),
  readLogs: vi.fn(),
  resetOpsReadCache: vi.fn(),
}));
const request = (path: string, method = "GET") => new Request(`http://localhost${path}`, {
  method, headers: { "x-service-id": "fixture-service" },
});
beforeEach(() => {
  vi.resetAllMocks();
  resetCronWireCache();
});

describe("Cloud administrative wire parity", () => {
  it("collects native tree pages, canonicalizes prefixes and preserves file metadata", async () => {
    vi.mocked(adminRequest).mockResolvedValueOnce({
      root: "processed/", nodes: [{ name: "one", type: "directory", prefix: "request/one/" }],
      complete: false, next_cursor: "fixture-next",
    }).mockResolvedValueOnce({
      nodes: [{ name: "one", type: "directory", prefix: "request/one/" },
        { name: "file.parquet", type: "file", key: "processed/request/file.parquet", size: 12 }],
      complete: true,
    });
    const response = await cloudAdminWire(request("/api/admin/storage-tree?prefix=request"));
    expect(await response!.json()).toMatchObject({ complete: true, nodes: [
      { prefix: "request/one/" }, { key: "processed/request/file.parquet", size: 12 },
    ] });
    const calls = vi.mocked(adminRequest).mock.calls;
    expect(calls[0][0]).toContain("prefix=request%2F");
    expect(calls[1][0]).toContain("cursor=fixture-next");
    expect(calls[0][0]).toContain("service_id=fixture-service");
  });

  it("refuses incomplete listings instead of returning false empty directories", async () => {
    vi.mocked(adminRequest).mockResolvedValue({ nodes: [], complete: false, next_cursor: "repeated" });
    await expect(cloudAdminWire(request("/api/admin/raw-tree"))).rejects.toThrow("incomplete");
    expect(vi.mocked(adminRequest)).toHaveBeenCalledTimes(2);
  });

  it("reads ops:ingest_files in the browser, folds latest state, and inherits rows and size without Compute WASM decoding", async () => {
    const baseMs = Date.parse("2026-11-22T03:00:00Z");
    vi.mocked(queryOpsLogs).mockResolvedValueOnce({
      kind: "ingest_files",
      from: "2026-11-21T04:00:00Z",
      to: "2026-11-22T04:00:00Z",
      rows: [
        {
          timestamp: baseMs,
          event_id: "e1",
          service_id: "fixture-service",
          dataset: "request",
          raw_key: "raw/fixture-service/2026-11-22T03:00:00.000-a.log.zst",
          raw_size: 1024,
          rows: 42,
          status: "converted",
          state_version: 1,
          raw_deleted: false,
        },
        {
          timestamp: baseMs + 60_000,
          event_id: "e2",
          service_id: "fixture-service",
          dataset: "request",
          raw_key: "raw/fixture-service/2026-11-22T03:00:00.000-a.log.zst",
          raw_size: null,
          rows: null,
          status: "deleted",
          state_version: 3,
          raw_deleted: true,
          raw_deleted_at: baseMs + 60_000,
        },
        {
          timestamp: baseMs,
          event_id: "e-other",
          service_id: "other-service",
          dataset: "request",
          raw_key: "raw/other-service/2026-11-22T03:00:00.000-b.log.zst",
          raw_size: 512,
          rows: 10,
          status: "converted",
          state_version: 1,
          raw_deleted: false,
        },
      ],
      oldestLiveMs: null,
      status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const res = await cloudAdminWire(request("/api/admin/ingested-files"));
    expect(adminRequest).not.toHaveBeenCalled();
    expect(queryOpsLogs).toHaveBeenCalledWith(
      "ingest_files",
      { from: expect.any(String), to: expect.any(String) },
      expect.objectContaining({
        signal: expect.any(AbortSignal),
        columns: [
          "timestamp",
          "event_id",
          "service_id",
          "raw_key",
          "raw_size",
          "rows",
          "status",
          "raw_deleted",
          "raw_deleted_at",
          "dataset",
          "state_version",
        ],
      }),
    );
    expect(await res!.json()).toMatchObject({
      complete: true,
      files: [
        {
          file_name: "raw/fixture-service/2026-11-22T03:00:00.000-a.log.zst",
          row_count: 42,
          file_size_bytes: 1024,
          status: "deleted",
          raw_deleted: true,
          ingested_at: new Date(baseMs + 60_000).toISOString(),
        },
      ],
    });
  });

  const timestamp = Date.parse("2026-01-01T00:00:00Z");
  function cronEvidence() {
    vi.mocked(adminRequest).mockResolvedValue({
      configured: true, service_id: "fixture-service",
      schedules: [
        { task: "request_ingest", next_run_time: "2026-01-01T00:00:10Z", interval_s: 10 },
        { task: "rum_ingest", next_run_time: null, disabled_reason: "RUM is disabled" },
        { task: "raw_delete", next_run_time: null, schedule_basis: "pending_work" },
        { task: "retention_sweep", next_run_time: null, schedule_basis: "maintenance_turn" },
        { task: "log_flush", next_run_time: null, interval_s: 60 },
        { task: "cloud_ingest_clock", next_run_time: "2026-01-01T00:00:01Z", interval_s: 1 },
      ],
      clock: { probe_interval_s: 15, log_period_s: 60, rum_log_period_s: null },
      runs: [{ id: "native-run", service_id: "fixture-service", started_at: "2026-01-01T00:00:00Z",
        finished_at: "2026-01-01T00:00:01Z", duration_ms: 1000, outcome: "idle" }],
    });
    vi.mocked(queryOpsLogs).mockResolvedValue({
      kind: "cron_runs", from: "2026-01-01T00:00:00Z", to: "2026-01-02T00:00:00Z",
      rows: [
        { timestamp, event_id: "ingest", run_id: "run-request_ingest", cron_kind: "request_ingest",
          service_id: "fixture-service", started_at: timestamp, duration_ms: 200, outcome: "done",
          converted_files: 2, rows_written: 4, bad_lines: 1 },
        { timestamp: timestamp + 1000, event_id: "delete", run_id: "run-raw_delete", cron_kind: "raw_delete",
          service_id: "fixture-service", started_at: timestamp + 1000, duration_ms: 100, outcome: "error", error: "delete failed" },
        { timestamp: timestamp + 2000, event_id: "flush", run_id: "run-log_flush", cron_kind: "log_flush",
          service_id: "fixture-service", started_at: timestamp + 2000, duration_ms: 50, outcome: "partial", more_pending: true },
        { timestamp, event_id: "other-service", cron_kind: "rum_ingest", service_id: "other-service", outcome: "done" },
      ],
      oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
  }
  const cronRange = "start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z";

  it("rejects invalid cron ranges before reading native or telemetry data", async () => {
    for (const range of ["end=invalid", "start=invalid", "start=2026-01-02T00:00:00Z&end=2026-01-01T00:00:00Z"]) {
      expect((await cloudAdminWire(request(`/api/cron-runs?${range}`)))!.status).toBe(422);
    }
    expect(adminRequest).not.toHaveBeenCalled();
    expect(queryOpsLogs).not.toHaveBeenCalled();
  });

  it("shows actual per-stage execution evidence and keeps idle coordinators distinct", async () => {
    cronEvidence();
    const runs = await (await cloudAdminWire(request(`/api/cron-runs?${cronRange}`)))!.json();
    expect(runs).toMatchObject({ total: 4, entries: [
      { task: "log_flush", status: "success", summary: "log_flush: more work queued, continues next turn",
        duration_s: 0.05, more_pending: true },
      { task: "raw_delete", status: "error", summary: "delete failed", error_message: "delete failed" },
      { task: "request_ingest", status: "partial_success", duration_s: 0.2,
        files_downloaded: 2, rows_ingested: 4, corrupt_rows: 1 },
      { task: "cloud_ingest_clock", status: "skipped" },
    ] });
    expect(runs.entries.every((row: { id: unknown }) => typeof row.id === "number")).toBe(true);
    expect(queryOpsLogs).toHaveBeenCalledWith("cron_runs", {
      from: "2026-01-01T00:00:00Z", to: "2026-01-02T00:00:00Z",
    }, expect.objectContaining({
      signal: expect.any(AbortSignal),
      slim: true,
      columns: [
        "timestamp",
        "event_id",
        "service_id",
        "cron_kind",
        "run_id",
        "trigger",
        "outcome",
        "started_at",
        "duration_ms",
        "vcpu_ms",
        "listed_files",
        "converted_files",
        "deleted_files",
        "rows_written",
        "bad_lines",
        "parquet_files_written",
        "backend_requests_used",
        "kv_ops",
        "more_pending",
        "details_json",
        "error",
      ],
    }));
    const [, , options] = vi.mocked(queryOpsLogs).mock.calls[0];
    expect(options?.sort).not.toBe(false);
  });

  it("uses native schedules without inventing runs for disabled or unseen tasks", async () => {
    cronEvidence();
    const data = await (await cloudAdminWire(request(`/api/cron-schedule?${cronRange}`)))!.json();
    expect(data.schedules).toHaveLength(6);
    expect(data.clock).toEqual({ probe_interval_s: 15, log_period_s: 60, rum_log_period_s: null });
    expect(data.schedules).toContainEqual(expect.objectContaining({
      task: "rum_ingest", next_run_time: null, disabled_reason: "RUM is disabled", last_run_time: null,
    }));
    expect(data.schedules).toContainEqual(expect.objectContaining({
      task: "log_flush", last_run_time: "2026-01-01T00:00:02.000Z",
    }));
    expect(data.schedules).toContainEqual(expect.objectContaining({
      task: "retention_sweep", last_run_time: null, next_run_time: null,
    }));
  });

  it("filters task, status and since_id before pagination", async () => {
    cronEvidence();
    const all = await (await cloudAdminWire(request(`/api/cron-runs?${cronRange}`)))!.json();
    const filtered = await (await cloudAdminWire(request(`/api/cron-runs?${cronRange}&task=raw_delete&status=error&per_page=1`)))!.json();
    expect(filtered).toMatchObject({ total: 1, entries: [{ task: "raw_delete", status: "error" }] });
    const partial = await (await cloudAdminWire(request(`/api/cron-runs?${cronRange}&status=partial_success`)))!.json();
    expect(partial).toMatchObject({ total: 1, entries: [{ task: "request_ingest", corrupt_rows: 1 }] });
    const newer = await (await cloudAdminWire(request(`/api/cron-runs?${cronRange}&since_id=${all.entries[0].id}`)))!.json();
    expect(newer.entries).toEqual([]);
    const second = await (await cloudAdminWire(request(`/api/cron-runs?${cronRange}&page=2&per_page=1`)))!.json();
    expect(second).toMatchObject({ total: 4, page: 2, entries: [{ task: "raw_delete" }] });
  });

  it("does not turn incomplete or failed telemetry reads into empty successful history", async () => {
    cronEvidence();
    vi.mocked(queryOpsLogs).mockRejectedValueOnce(new Error("telemetry unavailable"));
    await expect(cloudAdminWire(request(`/api/cron-runs?${cronRange}`))).rejects.toThrow("telemetry unavailable");
    const evidence = await queryOpsLogs("cron_runs", { from: "", to: "" });
    vi.mocked(queryOpsLogs).mockResolvedValueOnce({ ...evidence, liveTruncated: true });
    await expect(cloudAdminWire(request(`/api/cron-runs?${cronRange}`))).rejects.toThrow("incomplete");
  });

  it("honors cancellation and rejects service mismatches without querying another service's history", async () => {
    cronEvidence();
    const controller = new AbortController();
    controller.abort();
    await expect(cloudAdminWire(new Request(`http://localhost/api/cron-runs?${cronRange}`, {
      signal: controller.signal,
    }))).rejects.toThrow();
    expect(queryOpsLogs).not.toHaveBeenCalled();
    await expect(cloudAdminWire(request(`/api/cron-runs?${cronRange}&service_id=other-service`)))
      .rejects.toThrow("service");
    expect(queryOpsLogs).not.toHaveBeenCalled();
  });

  it("shares one native /api/cron-runs fetch and one cron_runs ops read across the /logs wave and TTL-caches sequential filter queries", async () => {
    cronEvidence();
    const now = Date.now();
    vi.mocked(queryOpsLogs).mockResolvedValue({
      kind: "cron_runs",
      from: new Date(now - 7 * 86400_000).toISOString(),
      to: new Date(now).toISOString(),
      rows: [
        { timestamp: now - 30_000, event_id: "ingest", run_id: "run-1", cron_kind: "request_ingest",
          service_id: "fixture-service", started_at: now - 30_000, duration_ms: 200, outcome: "done" },
        { timestamp: now - 20_000, event_id: "delete", run_id: "run-2", cron_kind: "raw_delete",
          service_id: "fixture-service", started_at: now - 20_000, duration_ms: 100, outcome: "error", error: "delete failed" },
      ],
      oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const abandoned = new AbortController();
    const reads = [
      cloudAdminWire(request("/api/cron-runs?page=1&per_page=500")),
      cloudAdminWire(request("/api/cron-runs?page=1&per_page=10")),
      cloudAdminWire(request("/api/cron-schedule")),
      cloudAdminWire(request("/api/cron-runs?task=log_discovery&per_page=1&page=1&skip_total=true")),
      cloudAdminWire(new Request("http://localhost/api/cron-runs?page=1&per_page=50", {
        headers: { "x-service-id": "fixture-service" }, signal: abandoned.signal,
      })),
    ];
    abandoned.abort();
    const results = await Promise.allSettled(reads);
    expect(results.slice(0, 4).map((result) => result.status)).toEqual(["fulfilled", "fulfilled", "fulfilled", "fulfilled"]);
    expect(results[4].status).toBe("rejected");
    expect(adminRequest).toHaveBeenCalledTimes(1);
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);

    // Sequential filtered query within TTL reuses both caches and still filters accurately.
    const filtered = await (await cloudAdminWire(request("/api/cron-runs?page=1&per_page=500&task=raw_delete&status=error")))!.json();
    expect(filtered).toMatchObject({ total: 1, entries: [{ task: "raw_delete", status: "error" }] });
    expect(adminRequest).toHaveBeenCalledTimes(1);
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);

    resetCronWireCache();
    const afterReset = await cloudAdminWire(request("/api/cron-runs?page=1&per_page=500"));
    expect(afterReset!.ok).toBe(true);
    expect(adminRequest).toHaveBeenCalledTimes(2);
    expect(queryOpsLogs).toHaveBeenCalledTimes(2);
  });

  it("shares one 24h cron_runs read across default /logs per_page=50, per_page=10, and cron-schedule requests", async () => {
    const now = Date.now();
    const recentAt = now - 15_000;
    const earlierAt = now - 2 * 3600_000;
    vi.mocked(adminRequest).mockResolvedValue({
      configured: true, service_id: "fixture-service",
      schedules: [
        { task: "request_ingest", next_run_time: "2026-01-01T00:00:10Z", interval_s: 10 },
        { task: "raw_delete", next_run_time: null, schedule_basis: "pending_work" },
        { task: "catalog_gc", next_run_time: null, schedule_basis: "maintenance_turn" },
        { task: "rum_ingest", next_run_time: null, disabled_reason: "RUM is disabled" },
      ],
      clock: { probe_interval_s: 15, log_period_s: 60, rum_log_period_s: null },
      runs: [],
    });
    const rows = Array.from({ length: 50 }, (_, idx) => ({
      timestamp: recentAt - idx * 1000,
      event_id: `r-${idx}`,
      run_id: `run-${idx}`,
      cron_kind: "request_ingest",
      service_id: "fixture-service",
      started_at: recentAt - idx * 1000,
      duration_ms: 50,
      outcome: "done",
    }));
    rows.push({
      timestamp: earlierAt,
      event_id: "r-del",
      run_id: "run-del",
      cron_kind: "raw_delete",
      service_id: "fixture-service",
      started_at: earlierAt,
      duration_ms: 80,
      outcome: "done",
    });
    vi.mocked(queryOpsLogs).mockImplementation(async (_kind, range) => {
      const fromMs = Date.parse(range.from);
      const toMs = Date.parse(range.to);
      return {
        kind: "cron_runs", from: range.from, to: range.to,
        rows: rows.filter((row) => row.started_at >= fromMs && row.started_at <= toMs),
        oldestLiveMs: null, status: null,
        stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
      };
    });
    const [tabRes, recentRes, schedRes] = await Promise.all([
      cloudAdminWire(request("/api/cron-runs?page=1&per_page=50")),
      cloudAdminWire(request("/api/cron-runs?page=1&per_page=10")),
      cloudAdminWire(request("/api/cron-schedule")),
    ]);
    expect((await tabRes!.json()).entries).toHaveLength(50);
    expect((await recentRes!.json()).entries).toHaveLength(10);
    const sched = await schedRes!.json();
    expect(sched.schedules).toContainEqual(expect.objectContaining({
      task: "raw_delete", last_run_time: new Date(earlierAt).toISOString(),
    }));
    expect(adminRequest).toHaveBeenCalledTimes(1);
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);
    const [, range] = vi.mocked(queryOpsLogs).mock.calls[0];
    expect(Date.parse(range.to) - Date.parse(range.from)).toBe(86400_000);
  });

  it("does not widen /api/cron-schedule lookback solely for disabled tasks", async () => {
    const now = Date.now();
    vi.mocked(adminRequest).mockResolvedValue({
      configured: true, service_id: "fixture-service",
      schedules: [
        { task: "request_ingest", next_run_time: "2026-01-01T00:00:10Z", interval_s: 10 },
        { task: "rum_ingest", next_run_time: null, disabled_reason: "RUM is disabled" },
      ],
      clock: { probe_interval_s: 15, log_period_s: 60, rum_log_period_s: null },
      runs: [],
    });
    vi.mocked(queryOpsLogs).mockResolvedValue({
      kind: "cron_runs", from: "", to: "",
      rows: [
        { timestamp: now - 15_000, event_id: "r1", run_id: "run-1", cron_kind: "request_ingest",
          service_id: "fixture-service", started_at: now - 15_000, duration_ms: 50, outcome: "done" },
      ],
      oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const res = await (await cloudAdminWire(request("/api/cron-schedule")))!.json();
    expect(res.schedules).toHaveLength(2);
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);
    const [, range] = vi.mocked(queryOpsLogs).mock.calls[0];
    expect(Date.parse(range.to) - Date.parse(range.from)).toBe(86400_000);
  });

  it("caps default /api/cron-schedule lookback at 24h when an enabled task has never run", async () => {
    const now = Date.now();
    const recentAt = now - 15_000;
    const earlierAt = now - 2 * 3600_000;
    vi.mocked(adminRequest).mockResolvedValue({
      configured: true, service_id: "fixture-service",
      schedules: [
        { task: "request_ingest", next_run_time: "2026-01-01T00:00:10Z", interval_s: 10 },
        { task: "raw_delete", next_run_time: null, schedule_basis: "pending_work" },
        { task: "catalog_gc", next_run_time: null, schedule_basis: "maintenance_turn" },
        { task: "rum_ingest", next_run_time: null, disabled_reason: "RUM is disabled" },
      ],
      clock: { probe_interval_s: 15, log_period_s: 60, rum_log_period_s: null },
      runs: [],
    });
    const allRows = [
      { timestamp: recentAt, event_id: "r1", run_id: "run-1", cron_kind: "request_ingest",
        service_id: "fixture-service", started_at: recentAt, duration_ms: 50, outcome: "done" },
      { timestamp: earlierAt, event_id: "r2", run_id: "run-2", cron_kind: "raw_delete",
        service_id: "fixture-service", started_at: earlierAt, duration_ms: 80, outcome: "done" },
    ];
    vi.mocked(queryOpsLogs).mockImplementation(async (_kind, range) => {
      const fromMs = Date.parse(range.from);
      const toMs = Date.parse(range.to);
      return {
        kind: "cron_runs", from: range.from, to: range.to,
        rows: allRows.filter((row) => row.started_at >= fromMs && row.started_at <= toMs),
        oldestLiveMs: null, status: null,
        stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
      };
    });
    const res = await (await cloudAdminWire(request("/api/cron-schedule")))!.json();
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);
    const spans = vi.mocked(queryOpsLogs).mock.calls.map(([, r]) => Date.parse(r.to) - Date.parse(r.from));
    expect(spans).toEqual([86400_000]);
    expect(Date.parse(res.history_to) - Date.parse(res.history_from)).toBe(86400_000);
    expect(res.schedules).toHaveLength(4);
    expect(res.schedules).toContainEqual(expect.objectContaining({
      task: "request_ingest", last_run_time: new Date(recentAt).toISOString(),
    }));
    expect(res.schedules).toContainEqual(expect.objectContaining({
      task: "raw_delete", last_run_time: new Date(earlierAt).toISOString(),
    }));
    expect(res.schedules).toContainEqual(expect.objectContaining({
      task: "catalog_gc", last_run_time: null,
    }));
    expect(res.schedules).toContainEqual(expect.objectContaining({
      task: "rum_ingest", disabled_reason: "RUM is disabled", last_run_time: null,
    }));
  });

  it("answers the header's last-sync probe from the last 24h and maps log_discovery to the Cloud ingest stage", async () => {
    cronEvidence();
    const now = Date.now();
    vi.mocked(queryOpsLogs).mockResolvedValue({
      kind: "cron_runs", from: "", to: "",
      rows: [
        { timestamp: now - 20_000, event_id: "recent", run_id: "r1", cron_kind: "request_ingest",
          service_id: "fixture-service", started_at: now - 20_000, duration_ms: 300, outcome: "done" },
        { timestamp: now - 10_000, event_id: "delete", run_id: "r2", cron_kind: "raw_delete",
          service_id: "fixture-service", started_at: now - 10_000, duration_ms: 10, outcome: "done" },
      ],
      oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const body = await (await cloudAdminWire(request(
      "/api/cron-runs?task=log_discovery&per_page=1&page=1&skip_total=true")))!.json();
    expect(body.entries).toHaveLength(1);
    expect(body.entries[0]).toMatchObject({ task: "request_ingest", status: "success", duration_s: 0.3 });
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);
    const [, range] = vi.mocked(queryOpsLogs).mock.calls[0];
    expect(Date.parse(range.to) - Date.parse(range.from)).toBe(86400_000);
    expect(body.history_from).toBe(range.from);
  });

  it("starts per_page=50 cron-runs reads with a 24h lookback and widens to 7d only when fewer than 50 rows exist", async () => {
    const now = Date.now();
    vi.mocked(adminRequest).mockResolvedValue({
      configured: true, service_id: "fixture-service",
      schedules: [],
      runs: [],
    });
    const makeRows = (count: number, offsetMs: number, prefix: string) =>
      Array.from({ length: count }, (_, idx) => ({
        timestamp: now - offsetMs - idx * 1000,
        event_id: `${prefix}-${idx}`,
        run_id: `${prefix}-r-${idx}`,
        cron_kind: "request_ingest",
        service_id: "fixture-service",
        started_at: now - offsetMs - idx * 1000,
        duration_ms: 50,
        outcome: "done",
      }));

    vi.mocked(queryOpsLogs).mockResolvedValueOnce({
      kind: "cron_runs", from: "", to: "",
      rows: makeRows(50, 20_000, "full"),
      oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const full = await (await cloudAdminWire(request("/api/cron-runs?page=1&per_page=50")))!.json();
    expect(full.entries).toHaveLength(50);
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);
    const [, firstRange] = vi.mocked(queryOpsLogs).mock.calls[0];
    expect(Date.parse(firstRange.to) - Date.parse(firstRange.from)).toBe(86400_000);

    resetCronWireCache();
    vi.mocked(queryOpsLogs).mockClear();
    vi.mocked(queryOpsLogs).mockImplementation(async (_kind, range) => {
      const span = Date.parse(range.to) - Date.parse(range.from);
      const rows = span <= 86400_000
        ? makeRows(49, 20_000, "short")
        : [...makeRows(49, 20_000, "short"), ...makeRows(2, 2 * 86400_000, "older")];
      return {
        kind: "cron_runs", from: range.from, to: range.to, rows,
        oldestLiveMs: null, status: null,
        stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
      };
    });
    const widened = await (await cloudAdminWire(request("/api/cron-runs?page=1&per_page=50")))!.json();
    expect(widened.entries).toHaveLength(50);
    expect(queryOpsLogs).toHaveBeenCalledTimes(2);
    const spans = vi.mocked(queryOpsLogs).mock.calls.map(([, r]) => Date.parse(r.to) - Date.parse(r.from));
    expect(spans).toEqual([86400_000, 7 * 86400_000]);
  });

  it("defaults per_page=200 cron-runs reads to a 24h lookback without widening to 7d", async () => {
    const now = Date.now();
    vi.mocked(adminRequest).mockResolvedValue({
      configured: true, service_id: "fixture-service",
      schedules: [],
      runs: [],
    });
    vi.mocked(queryOpsLogs).mockResolvedValue({
      kind: "cron_runs", from: "", to: "",
      rows: [
        { timestamp: now - 20_000, event_id: "recent", run_id: "r1", cron_kind: "request_ingest",
          service_id: "fixture-service", started_at: now - 20_000, duration_ms: 100, outcome: "done" },
      ],
      oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const res = await (await cloudAdminWire(request("/api/cron-runs?page=1&per_page=200")))!.json();
    expect(res.entries).toHaveLength(1);
    expect(queryOpsLogs).toHaveBeenCalledTimes(1);
    const [, range] = vi.mocked(queryOpsLogs).mock.calls[0];
    expect(Date.parse(range.to) - Date.parse(range.from)).toBe(86400_000);
  });

  it("widens the default lookback only until the requested page is full", async () => {
    cronEvidence();
    const now = Date.now();
    vi.mocked(queryOpsLogs).mockImplementation(async (_kind, range) => {
      const span = Date.parse(range.to) - Date.parse(range.from);
      const rows = span <= 86400_000 ? [] : [
        { timestamp: now - 2 * 86400_000, event_id: "old", run_id: "r0", cron_kind: "request_ingest",
          service_id: "fixture-service", started_at: now - 2 * 86400_000, duration_ms: 1, outcome: "done" },
      ];
      return { kind: "cron_runs", from: range.from, to: range.to, rows, oldestLiveMs: null, status: null,
        stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 } };
    });
    const body = await (await cloudAdminWire(request("/api/cron-runs?task=request_ingest&per_page=1")))!.json();
    expect(body.entries).toHaveLength(1);
    expect(queryOpsLogs).toHaveBeenCalledTimes(2);
    expect(Date.parse(body.history_to) - Date.parse(body.history_from)).toBe(7 * 86400_000);
  });

  it("maps native audit details and honors filtering before pagination", async () => {
    vi.mocked(adminRequest).mockResolvedValue({ entries: [
      { id: "a", time: "2026-01-01T00:00:00Z", category: "control_plane", target: "fixture-service", action: "service_updated", details: '{"changed":["groups"]}' },
      { id: "b", time: "2026-01-01T00:00:01Z", action: "login", details: "authenticated" },
    ] });
    expect(await (await cloudAdminWire(request("/api/audit-logs?event_type=service_updated&per_page=1")))!.json())
      .toMatchObject({ total: 1, entries: [{ event_type: "service_updated", details: { changed: ["groups"] } }] });
  });

  it("keeps job checkpoints and other services out of Service History before paging", async () => {
    const row = { time: "2026-01-01T00:00:00Z", category: "control_plane", target: "svc", actor: "operator" };
    vi.mocked(adminRequest).mockResolvedValue({ entries: [
      { ...row, id: "a", action: "job.completed", details: "Job 31" },
      { ...row, id: "b", target: "other", action: "provision", details: "{}" },
      { ...row, id: "d", action: "delete_data_completed", details: "{}" },
      { ...row, id: "e", action: "login", category: "auth", details: "{}" },
      { ...row, id: "f", action: "provision", target: "", details: "{}" },
      { ...row, id: "c", action: "log_format_change", details: '{"fields_added":["ottfb"]}' },
    ] });
    const response = await cloudAdminWire(request("/api/audit-logs?service_id=svc&per_page=1"));
    expect(await response!.json()).toMatchObject({
      total: 1, entries: [{ source: "svc", event_type: "log_format_change", details: { fields_added: ["ottfb"] } }],
    });
  });

  it("computes filtered usage totals before limiting rows and exports safe real CSV", async () => {
    const timestamp = Date.parse("2026-01-01T00:00:00Z");
    const rows = [
      { timestamp, op: "=formula", op_class: "A", op_count: 3, dataset: "request", caller: "ingest",
        bytes_in: 10, bytes_out: 20, est_cost_usd: 0.003 },
      { timestamp: timestamp + 1, op: "PUT", op_class: "A", op_count: 2, dataset: "request", caller: "ingest",
        bytes_in: 5, bytes_out: 5, est_cost_usd: 0.002 },
      { timestamp: timestamp + 2, op: "GET", op_class: "B", op_count: 9, dataset: "request", caller: "browser",
        bytes_in: 0, bytes_out: 100, est_cost_usd: 0.0001 },
    ];
    vi.mocked(queryOpsLogs).mockResolvedValue({
      kind: "fos_usage", from: "2026-01-01T00:00:00Z", to: "2026-01-02T00:00:00Z",
      rows: rows.map((row, index) => ({ ...row, event_id: `fixture-${index}` })),
      oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const params = "?start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z&usage_type=FOS-A&page_size=1";
    const data = await (await cloudAdminWire(request(`/api/admin/usage-log${params}`)))!.json();
    expect(data).toMatchObject({ total: 2, aggregate: {
      total_class_a: 5, total_class_b: 0, total_fos_bytes: 40, estimated_cost_total: 0.005,
      class_a_breakdown: { "=formula": 3, PUT: 2 },
    } });
    expect(data.entries).toHaveLength(1);
    expect(data.entries[0]).toMatchObject({ count: 2, operation_class: "A", timestamp: "2026-01-01T00:00:00.001Z" });
    const csv = await cloudAdminWire(request(`/api/admin/usage-log/export${params}`));
    expect(csv!.headers.get("content-type")).toContain("text/csv");
    expect(await csv!.text()).toContain(`"'=formula"`);
    expect(queryOpsLogs).toHaveBeenCalledWith("fos_usage", {
      from: "2026-01-01T00:00:00Z", to: "2026-01-02T00:00:00Z",
    }, expect.objectContaining({
      signal: expect.any(AbortSignal),
      columns: [
        "timestamp",
        "event_id",
        "op",
        "op_class",
        "op_count",
        "dataset",
        "caller",
        "cdn_cache",
        "bytes_in",
        "bytes_out",
        "bytes_deleted",
        "bytes_deleted_complete",
        "est_cost_usd",
        "sample_key",
      ],
      rangeProject: true,
      sort: false,
    }));
  });

  it("counts CDN misses in CDN egress without breaking FOS Class B counts or double-counting cost", async () => {
    const timestamp = Date.parse("2026-01-01T00:00:00Z");
    const rows = [
      { timestamp, event_id: "h1", op: "GET", op_class: "CDN_HIT", op_count: 4, dataset: "pq_request",
        caller: "browser", cdn_cache: "HIT", bytes_in: 0, bytes_out: 400, est_cost_usd: 0 },
      { timestamp: timestamp + 1, event_id: "m1", op: "GET", op_class: "B", op_count: 3, dataset: "pq_request",
        caller: "api:file", cdn_cache: "MISS", bytes_in: 0, bytes_out: 300, est_cost_usd: 0.0003 },
      { timestamp: timestamp + 2, event_id: "d1", op: "GET", op_class: "B", op_count: 2, dataset: "raw_request",
        caller: "cron:ingest", cdn_cache: "DIRECT", bytes_in: 0, bytes_out: 200, est_cost_usd: 0.0002 },
    ];
    vi.mocked(queryOpsLogs).mockResolvedValue({
      kind: "fos_usage", from: "2026-01-01T00:00:00Z", to: "2026-01-02T00:00:00Z",
      rows, oldestLiveMs: null, status: null,
      stats: { listed: 1, read: 1, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    });
    const params = "?start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z";
    const all = await (await cloudAdminWire(request(`/api/admin/usage-log${params}`)))!.json();
    expect(all.aggregate).toMatchObject({
      total_class_a: 0,
      total_class_b: 5,
      total_cdn_downloads: 7,
      total_cdn_bytes: 700,
      total_fos_bytes: 500,
      estimated_cost_class_b: 0.0005,
      estimated_cost_cdn: 0,
      estimated_cost_total: 0.0005,
      class_b_breakdown: { GET: 5 },
    });

    const cdnOnly = await (await cloudAdminWire(request(`/api/admin/usage-log${params}&usage_type=CDN`)))!.json();
    expect(cdnOnly.total).toBe(2);
    expect(cdnOnly.aggregate).toMatchObject({
      total_class_b: 3,
      total_cdn_downloads: 7,
      total_cdn_bytes: 700,
      estimated_cost_total: 0.0003,
    });
  });

  it("returns usage rows when cursor_unavailable is the only live truncation reason", async () => {
    const timestamp = Date.parse("2026-01-01T00:00:00Z");
    vi.mocked(queryOpsLogs).mockResolvedValueOnce({
      kind: "fos_usage", from: "2026-01-01T00:00:00Z", to: "2026-01-02T00:00:00Z",
      rows: [{
        timestamp, event_id: "u1", op: "PUT", op_class: "A", op_count: 2,
        dataset: "request", caller: "ingest", bytes_in: 5, bytes_out: 5, est_cost_usd: 0.002,
      }],
      oldestLiveMs: null, status: null,
      liveTruncated: true,
      liveTruncationReasons: ["cursor_unavailable"],
      stats: { listed: 0, read: 0, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 1 },
    });
    const params = "?start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z";
    const data = await (await cloudAdminWire(request(`/api/admin/usage-log${params}`)))!.json();
    expect(data).toMatchObject({
      total: 1,
      measurement_basis: "native_fos_usage",
      aggregate: { total_class_a: 2, total_fos_bytes: 10 },
    });
    expect(data.entries).toHaveLength(1);
    expect(data).not.toHaveProperty("liveTruncated");
    expect(data).not.toHaveProperty("liveTruncationReasons");
  });

  it("still rejects usage reads when live truncation includes other or missing reasons", async () => {
    const base = {
      kind: "fos_usage" as const, from: "2026-01-01T00:00:00Z", to: "2026-01-02T00:00:00Z",
      rows: [], oldestLiveMs: null, status: null,
      stats: { listed: 0, read: 0, cached: 0, cdnHits: 0, skippedCovered: 0, ignoredCompact: 0, evicted: 0, liveRows: 0 },
    };
    const params = "?start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z";
    for (const reasons of [undefined, [], ["bytes_limit"], ["cursor_unavailable", "bytes_limit"], ["bucket_limit"]]) {
      vi.mocked(queryOpsLogs).mockResolvedValueOnce({
        ...base,
        liveTruncated: true,
        ...(reasons !== undefined ? { liveTruncationReasons: reasons } : {}),
      });
      await expect(cloudAdminWire(request(`/api/admin/usage-log${params}`)))
        .rejects.toThrow("incomplete");
    }

    vi.mocked(queryOpsLogs)
      .mockResolvedValueOnce({ ...base, liveTruncated: false })
      .mockResolvedValueOnce({
        ...base,
        kind: "cron_runs",
        liveTruncated: true,
      });
    await expect(cloudAdminWire(request(`/api/admin/usage-log${params}`)))
      .rejects.toThrow("incomplete");
  });

  it("uses native purge actions and never treats numeric evidence IDs as native record keys", async () => {
    vi.mocked(deleteLogHistory).mockResolvedValue({ job: {
      kind: "fos_usage", older_than_days: null, cutoff_ts: 1767225600, status: "deleting",
      actor: "fixture-user", started_at: 1767225600, updated_at: 1767225600, deleted: 0, error: null,
    } });
    vi.mocked(purgeQuarantine).mockResolvedValue({ purged: 2, failed: 0, skipped: 0 });
    expect((await cloudAdminWire(request("/api/admin/usage-log", "DELETE")))!.ok).toBe(true);
    expect(deleteLogHistory).toHaveBeenCalledWith("fos_usage");
    expect(await (await cloudAdminWire(request("/api/admin/quarantine/purge", "POST")))!.json()).toEqual({ purged: 2, failed: 0, skipped: 0 });
    expect(purgeQuarantine).toHaveBeenCalledWith({ target: "all" });
    expect((await cloudAdminWire(request("/api/admin/quarantine/purge?item_id=1", "POST")))!.status).toBe(501);
  });
});
