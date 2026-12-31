import { QueryClientProvider } from "@tanstack/react-query";
import { createTestQueryClient } from "@/__tests__/helpers/page-smoke";
import { renderHook, waitFor } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cloudStreamFetch, handleCloudAnalyticalRequest, resetCloudMetadataCache } from "./adapter";
import { useBootstrap } from "@/hooks/useBootstrap";
import { queryKeys } from "@/lib/api";
import contract from "./cloud-openapi.json";
import { cloudLoadingStore } from "./loading-progress";
import { NATIVE_ROUTES, isNativeCloudRoute } from "./native-routes";
import { ensureCloudRange } from "./range-loader";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { sealSessionToken, sessionsDetailColumns } from "./sessions";
import { updateDashboardCacheIdentity } from "./dashboard/sources";
import { cloudServiceStatus } from "./service-bridges";

vi.mock("./range-loader", async (importOriginal) => ({
  ...await importOriginal<typeof import("./range-loader")>(),
  ensureCloudRange: vi.fn(async () => getDuckDBEngine().readContext()),
}));

const nativeBootstrap = {
  runtime_mode: "cloud",
  user: { id: "fixture-user", display_name: "Fixture User", role: "admin" },
  services: [{ service_id: "fixture-a", service_name: "Fixture A", active_log_field_ids: ["status"] }],
  active_service_id: "fixture-a",
  active_log_field_ids: ["status"],
  log_fields_catalog: { groups: [], fields: [{ id: "status", label: "Status" }] },
  views: [{ view_id: "view-1", name: "Errors", service_id: "fixture-a", state: {} }],
  build_sha: "abc123",
  ngwaf_configured: false,
  fastly_bots_available: true,
  settings: {
    needs_login: false,
    is_remote_analyst: false,
    mask_ips: false,
    initializing: false,
  },
  debug_state: {
    query_debug_visibility: "disabled",
    api_call_debug_visibility: "disabled",
  },
};

function request(path: string, method = "GET", body?: unknown, serviceId?: string) {
  return new Request(`http://localhost${path}`, {
    method,
    headers: { "content-type": "application/json", ...(serviceId ? { "x-service-id": serviceId } : {}) },
    ...(body ? { body: JSON.stringify(body) } : {}),
  });
}

beforeEach(() => {
  localStorage.clear();
  cloudLoadingStore.reset();
  vi.mocked(ensureCloudRange).mockImplementation(async () => getDuckDBEngine().readContext());
});
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals(); cloudLoadingStore.reset(); resetCloudMetadataCache(); });

describe("Cloud endpoint bridges", () => {
  it("forwards native bootstrap exactly once without synthesizing auth or services", async () => {
    const fetcher = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => Response.json(nativeBootstrap));
    vi.stubGlobal("fetch", fetcher);

    const response = await handleCloudAnalyticalRequest(
      request("/api/bootstrap?service_id=fixture-b", "GET", undefined, "fixture-b"),
    );

    expect(await response?.json()).toEqual(nativeBootstrap);
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(fetcher.mock.calls[0][0]).toBe("/api/bootstrap?service_id=fixture-b");
    expect(fetcher.mock.calls[0][1]).toMatchObject({
      credentials: "include",
      headers: expect.any(Headers),
      signal: expect.any(AbortSignal),
    });
    expect(new Headers(fetcher.mock.calls[0][1]?.headers).get("x-service-id")).toBe("fixture-b");
  });

  it("always refetches bootstrap so auth changes cannot reuse cached state", async () => {
    let bootstrapCalls = 0;
    const fetcher = vi.fn(async () => {
      bootstrapCalls += 1;
      return Response.json({
        ...nativeBootstrap,
        user: bootstrapCalls === 1
          ? nativeBootstrap.user
          : { id: "other-user", display_name: "Other", role: "admin" },
      });
    });
    vi.stubGlobal("fetch", fetcher);

    await handleCloudAnalyticalRequest(request("/api/bootstrap"));
    const second = await handleCloudAnalyticalRequest(request("/api/bootstrap"));

    expect(await second?.json()).toMatchObject({ user: { id: "other-user" } });
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("rejects a malformed successful native bootstrap instead of synthesizing a fallback", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      runtime_mode: "cloud",
      user: { id: "fixture-user", role: "admin" },
    })));

    await expect(
      handleCloudAnalyticalRequest(request("/api/bootstrap")),
    ).rejects.toThrow("Invalid Cloud bootstrap response");
  });

  it("invalidates bootstrap and services React Query metadata after a config mutation", async () => {
    const queryClient = createTestQueryClient();
    queryClient.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: "cloud",
      user: { id: "fixture-user", role: "admin" },
      services: [{ service_id: "fixture-a" }],
      active_service_id: "fixture-a",
    });
    queryClient.setQueryData(queryKeys.services(), {
      services: [{ service_id: "fixture-a" }],
    });
    const invalidateQueries = vi.spyOn(queryClient, "invalidateQueries");
    const wrapper = ({ children }: { children: ReactNode }) =>
      createElement(QueryClientProvider, { client: queryClient }, children);
    renderHook(() => useBootstrap(), { wrapper });
    invalidateQueries.mockClear();

    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input);
      if (path === "/api/admin/services/fixture-a" && init?.method === "PATCH") {
        return Response.json({ service: { log_fields: {} }, generation: "generation-2" });
      }
      if (path === "/api/admin/services/fixture-a") {
        return Response.json({ service: { log_fields: {} }, generation: "generation-1" });
      }
      return Response.json({
        user: { id: "fixture-user", role: "admin" },
        services: [{ service_id: "fixture-a" }],
      });
    }));

    const response = await handleCloudAnalyticalRequest(request("/api/services/fixture-a/custom-fields/import", "POST", {
      custom_fields: [],
    }));
    expect(response?.ok).toBe(true);

    await waitFor(() => {
      expect(invalidateQueries).toHaveBeenCalledWith(
        { queryKey: queryKeys.bootstrap() },
        { cancelRefetch: false },
      );
      expect(invalidateQueries).toHaveBeenCalledWith({ queryKey: queryKeys.services() });
    });
  });

  it("uses the native RUM default version without claiming an up-to-date SDK needs updating", async () => {
    const fetcher = vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/services"
        ? Response.json({ services: [{ service_id: "fixture-a", rum: { enabled: true, faro_version: "2.13.0" } }] })
        : Response.json({ versions: ["2.13.0", "2.10.0"], default: "2.13.0" }),
    );
    vi.stubGlobal("fetch", fetcher);
    expect(await (await cloudServiceStatus(request("/api/services/fixture-a/rum/versions")))!.json()).toEqual({
      available: ["2.13.0", "2.10.0"], current: "2.13.0", latest: "2.13.0", update_available: false,
    });
    resetCloudMetadataCache();
    fetcher.mockImplementation(async (input: RequestInfo | URL) =>
      String(input) === "/api/services"
        ? Response.json({ services: [{ service_id: "fixture-a", rum: { enabled: true, faro_version: "2.10.0" } }] })
        : Response.json({ versions: ["2.13.0", "2.10.0"], default: "2.13.0" }),
    );
    expect(await (await cloudServiceStatus(request("/api/services/fixture-a/rum/versions")))!.json())
      .toMatchObject({ current: "2.10.0", latest: "2.13.0", update_available: true });
    resetCloudMetadataCache();
    fetcher.mockImplementation(async () => Response.json({ error: "unauthorized" }, { status: 401 }));
    expect((await cloudServiceStatus(request("/api/services/fixture-a/rum/versions")))!.status).toBe(401);
  });

  it("preserves native auth and rejects unsupported stream requests without network leakage", async () => {
    const fetcher = vi.fn(async () => Response.json({ user: { id: "fixture-user" } }));
    vi.stubGlobal("fetch", fetcher);
    expect(await (await handleCloudAnalyticalRequest(request("/api/auth/session")))!.json())
      .toEqual({ user: { id: "fixture-user" } });
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect((await cloudStreamFetch("/api/auth/session")).status).toBe(200);
    expect(fetcher).toHaveBeenCalledTimes(2);
    expect((await cloudStreamFetch("/api/admin/unsupported", { method: "POST" })).status).toBe(501);
    expect((await cloudStreamFetch("/api/admin/unsupported")).status).toBe(501);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("bridges native quarantine pagination and refuses false healthy accounting", async () => {
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input);
      if (path.includes("logged-traffic")) return Response.json({ from: 0, to: 86400, days: [] });
      return Response.json({
        complete: path.includes("cursor="), next_cursor: "fixture-next",
        items: [{ key: path.includes("cursor=") ? "raw/rum/failure" : "raw/request/failure",
          size: 12, status: "unreadable", reason: "invalid gzip", first_seen: "2026-01-01T00:00:00Z" }],
      });
    });
    vi.stubGlobal("fetch", fetcher);
    expect(await (await handleCloudAnalyticalRequest(request("/api/admin/quarantine/summary")))!.json())
      .toMatchObject({ total_items: 2, total_bytes: 24, request_items: 1, rum_items: 1 });
    expect(await (await handleCloudAnalyticalRequest(request("/api/admin/quarantine?offset=1&limit=1")))!.json())
      .toMatchObject({ total: 2, items: [{ source_type: "rum", evidence_metadata_available: false }] });
    expect(await (await handleCloudAnalyticalRequest(request("/api/admin/log-accounting")))!.json())
      .toMatchObject({ available: false, measurement_basis: "native_sample_adjusted_daily" });
    fetcher.mockImplementation(async () => Response.json({
      from: 0, to: 86400, days: [{ day: 0, expected_rows: 100, ingested_rows: 80 }],
    }));
    expect(await (await handleCloudAnalyticalRequest(request("/api/admin/log-accounting")))!.json())
      .toMatchObject({ by: "day", totals: { gap: 20, gap_pct: 0.2 } });
    fetcher.mockImplementation(async () => new Response(JSON.stringify({ error: "fastly_stats_failed" }), { status: 502 }));
    expect(await (await handleCloudAnalyticalRequest(request("/api/admin/log-accounting")))!.json())
      .toMatchObject({ available: false, measurement_basis: "native_sample_adjusted_daily" });
  });

  it("shows an accepted invite's last sign-in and each user's latest sign-in on the share page", async () => {
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input);
      if (path === "/api/admin/invites") return Response.json({ invites: [
        { id: "i-used", display_name: "Guest", role: "analyst", expires_at: "2026-01-08T00:00:00Z", revoked: false, used: true,
          accepted_at: "2026-01-02T00:00:00Z", user_id: "u-guest", last_login_at: "2026-01-05T09:30:00Z" },
        { id: "i-legacy", display_name: "Old", role: "analyst", expires_at: "2026-01-08T00:00:00Z", revoked: false, used: true,
          accepted_at: "2026-01-03T00:00:00Z", user_id: null, last_login_at: null },
        { id: "i-open", display_name: "Pending", role: "analyst", expires_at: "2026-01-08T00:00:00Z", revoked: false, used: false,
          accepted_at: null, user_id: null, last_login_at: null },
      ] });
      if (path === "/api/admin/users") return Response.json({ users: [
        { id: "u-guest", display_name: "Guest", role: "analyst", revoked: false, passkeys: [],
          created_at: "2026-01-02T00:00:00Z", last_login_at: "2026-01-05T09:30:00Z" },
        { id: "u-new", display_name: "New", role: "analyst", revoked: false, passkeys: [],
          created_at: "2026-01-04T00:00:00Z", last_login_at: null },
      ] });
      return Response.json({ services: [] });
    });
    vi.stubGlobal("fetch", fetcher);
    const body = await (await handleCloudAnalyticalRequest(request("/api/admin/share/status")))!.json();
    expect(Object.fromEntries(body.invites.map((i: { id: string; last_login_at: string | null }) => [i.id, i.last_login_at])))
      .toEqual({ "i-used": "2026-01-05T09:30:00Z", "i-legacy": "2026-01-03T00:00:00Z", "i-open": null });
    expect(Object.fromEntries(body.sessions.map((s: { session_id: string; last_active_time: string }) => [s.session_id, s.last_active_time])))
      .toEqual({ "u-guest": "2026-01-05T09:30:00Z", "u-new": "2026-01-04T00:00:00Z" });
  });

  it("reuses bootstrap-seeded /api/services metadata in /api/admin/share/status", async () => {
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      if (url.startsWith("/api/bootstrap")) return Response.json(nativeBootstrap);
      if (url === "/api/admin/invites") return Response.json({ invites: [] });
      if (url === "/api/admin/users") return Response.json({ users: [] });
      throw new Error(`Unexpected fetch: ${url}`);
    });
    vi.stubGlobal("fetch", fetcher);

    const bootstrapRes = await handleCloudAnalyticalRequest(request("/api/bootstrap"));
    expect(bootstrapRes?.status).toBe(200);

    const statusRes = await handleCloudAnalyticalRequest(request("/api/admin/share/status"));
    expect(statusRes?.status).toBe(200);
    expect(fetcher.mock.calls.some(([input]) => String(input).includes("/api/services"))).toBe(false);
  });

  it("keeps complete days after a sampling change without comparing earlier unproven days", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      from: 0, to: 3 * 86400, days: [
        { day: 0, requests: 1000, ingested_rows: 100 },
        { day: 86400, requests: 1000, ingested_rows: 300 },
        { day: 2 * 86400, requests: 1000, expected_rows: 500, ingested_rows: 500 },
      ],
    })));
    const body = await (await handleCloudAnalyticalRequest(request("/api/admin/log-accounting?hours=72")))!.json();
    expect(body).toMatchObject({
      available: true, from_ts: new Date(2 * 86400 * 1000).toISOString(),
      totals: { fastly_requests: 500, our_rows: 500, gap: 0 }, sustained_loss: null,
    });
  });

  it("raises a sustained-loss alert for the longest run of 2+ days at a 5% gap like High-Scale", async () => {
    const day = (n: number, expected: number, ingested: number) =>
      ({ day: n * 86400, expected_rows: expected, ingested_rows: ingested });
    const fetcher = vi.fn(async () => Response.json({
      from: 0, to: 7 * 86400,
      days: [day(0, 100, 90), day(1, 100, 100), day(2, 100, 95), day(3, 100, 80), day(4, 100, 94), day(5, 100, 99), day(6, 100, 50)],
    }));
    vi.stubGlobal("fetch", fetcher);
    const body = await (await handleCloudAnalyticalRequest(request("/api/admin/log-accounting?hours=168")))!.json();
    expect(body.sustained_loss).toEqual({
      started_at: new Date(2 * 86400 * 1000).toISOString(), n_buckets: 3, max_gap_pct: 0.2, total_lost_lines: 31,
    });
    fetcher.mockImplementation(async () => Response.json({
      from: 0, to: 3 * 86400, days: [day(0, 100, 90), day(1, 100, 100), day(2, 100, 90)],
    }));
    expect((await (await handleCloudAnalyticalRequest(request("/api/admin/log-accounting?hours=72")))!.json()).sustained_loss)
      .toBeNull();
  });

  it("keeps the exact native passthrough allowlist in parity with the Compute contract", () => {
    const declared = Object.entries(contract.paths).flatMap(([path, operations]) =>
      Object.keys(operations).filter((key) => key !== "parameters").map((method) => `${method.toUpperCase()} ${path}`),
    ).sort();
    expect(NATIVE_ROUTES.flatMap(([methods, path]) => methods.split(",").map((method) => `${method} ${path}`)).sort()).toEqual(declared);
    expect(isNativeCloudRoute("POST", "/api/admin/invites/fixture/revoke")).toBe(true);
    expect(isNativeCloudRoute("POST", "/api/admin/provision/recover")).toBe(true);
    expect(isNativeCloudRoute("POST", "/api/provision/recover")).toBe(false);
    expect(isNativeCloudRoute("DELETE", "/api/admin/invites/fixture/revoke")).toBe(false);
    expect(isNativeCloudRoute("POST", "/api/admin/services/fixture/unknown")).toBe(false);
  });

  it("passes saved views through without importing or deleting browser data", async () => {
    localStorage.setItem("flp-saved-views-v2:fixture-a", JSON.stringify([
      { id: "v1", service_id: "fixture-a", name: "Errors", filters_json: '{"status":["500"]}', page: "/dashboard" },
    ]));
    const fetcher = vi.fn();
    vi.stubGlobal("fetch", fetcher);
    expect(await handleCloudAnalyticalRequest(request("/api/views/fixture-a"))).toBeNull();
    for (const [path, method] of [["/api/views/", "POST"], ["/api/views/v1", "DELETE"]] as const) {
      expect(await handleCloudAnalyticalRequest(request(path, method, method === "POST" ? { name: "x" } : undefined))).toBeNull();
    }
    expect(fetcher).not.toHaveBeenCalled();
    expect(localStorage.getItem("flp-saved-views-v2:fixture-a")).not.toBeNull();
  });

  it("normalizes catalog SQL types and includes active custom fields without physical metrics", async () => {
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      if (String(input).includes("/api/services")) return Response.json({ services: [{
        service_id: "fixture-a", log_fields: { custom_fields: [
          { name: "tenant", label: "Tenant", duckdb_type: "DOUBLE", enabled: true },
          { name: "disabled_field", label: "Disabled", enabled: false },
        ] },
      }] });
      return Response.json({ groups: [], fields: [
        { id: "status", label: "Status", description: "", group: null, duckdb_type: "BIGINT" },
        { id: "requests", label: "Requests", description: "", group: "METRICS", duckdb_type: "BIGINT" },
      ] });
    });
    vi.stubGlobal("fetch", fetcher);
    const catalog = await (await handleCloudAnalyticalRequest(request("/api/log-fields/catalog?service_id=fixture-a")))!.json();
    expect(catalog.fields.map((field: { id: string }) => field.id)).toEqual(["status", "requests", "tenant"]);
    expect(catalog.fields[0].sql_type).toBe("BIGINT");
    expect(catalog.fields.find((field: { id: string }) => field.id === "tenant"))
      .toMatchObject({ sql_type: "DOUBLE", duckdb_type: "DOUBLE" });
    const schema = await (await handleCloudAnalyticalRequest(request("/api/schema", "GET", undefined, "fixture-a")))!.json();
    expect(schema.table_name).toBe("logs");
    expect(schema.schema.map((column: { name: string }) => column.name)).toEqual(["status", "tenant"]);
    expect(schema.schema[0].type).toBe("BIGINT");
  });

  it.each([
    ["POST", "/api/admin/share/start"],
    ["PATCH", "/api/admin/share/settings"],
    ["POST", "/api/services/fixture/rum/not-supported"],
    ["PATCH", "/api/services/fixture/scoring/threshold"],
    ["GET", "/api/admin/queries/summary"],
    ["GET", "/api/not-a-compute-endpoint"],
    ["POST", "/api/log-extents"],
  ])("returns an explicit unsupported response without network leakage: %s %s", async (method, path) => {
    const fetcher = vi.fn();
    vi.stubGlobal("fetch", fetcher);
    const response = await handleCloudAnalyticalRequest(request(path, method));
    expect(response?.status).toBe(501);
    expect((await response!.json()).detail.error).toBe("cloud_endpoint_unsupported");
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("tracks session/range/listing discovery through settlement and failure", async () => {
    let resolve!: (response: Response) => void;
    vi.stubGlobal("fetch", vi.fn(() => new Promise<Response>((done) => { resolve = done; })));
    for (const [path, stage] of [["/api/auth/session", "session"], ["/api/log-extents", "range"], ["/api/files", "listing"]]) {
      const pending = handleCloudAnalyticalRequest(request(path));
      expect(cloudLoadingStore.getSnapshot()?.stage).toBe(stage);
      resolve(Response.json({}));
      await pending;
      expect(cloudLoadingStore.getSnapshot()).toBeNull();
    }
    resetCloudMetadataCache();
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new Error("offline")));
    await expect(handleCloudAnalyticalRequest(request("/api/log-extents"))).rejects.toThrow("offline");
    expect(cloudLoadingStore.getSnapshot()).toBeNull();
  });

  it("loads the requested range before executing SQL and does not conceal scan errors", async () => {
    const engine = getDuckDBEngine();
    vi.mocked(ensureCloudRange).mockResolvedValue({
      ...engine.readContext(), executeSql: vi.fn().mockResolvedValue([{ requests: 7 }]),
    });
    const response = await handleCloudAnalyticalRequest(request("/api/query", "POST", {
      sql: "SELECT count(*) AS requests FROM logs", start_time: "2026-11-01T00:00:00Z", end_time: "2026-11-02T00:00:00Z",
    }));
    expect(ensureCloudRange).toHaveBeenCalledWith("2026-11-01T00:00:00Z", "2026-11-02T00:00:00.001Z", expect.any(AbortSignal), ["request"], {
      customFields: [], serviceId: undefined, projection: { columns: ["timestamp"] },
    });
    expect((await response!.json()).data).toEqual([{ requests: 7 }]);
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(new Error("incomplete listing"));
    await expect(handleCloudAnalyticalRequest(request("/api/query", "POST", {
      sql: "SELECT * FROM logs", start_time: "2026-11-01T00:00:00Z", end_time: "2026-11-02T00:00:00Z",
    }))).rejects.toThrow("incomplete listing");
    expect(cloudLoadingStore.getSnapshot()).toBeNull();
  });

  it("keeps the loading panel up while a queued scan waits for the one ahead of it", async () => {
    const engine = getDuckDBEngine();
    const context = { ...engine.readContext(), executeSql: vi.fn().mockResolvedValue([{ requests: 7 }]) };
    let release!: () => void;
    vi.mocked(ensureCloudRange)
      .mockImplementationOnce(() => new Promise((done) => { release = () => done(context); }))
      .mockResolvedValueOnce(context);
    const body = { sql: "SELECT count(*) AS requests FROM logs", start_time: "2026-11-01T00:00:00Z", end_time: "2026-11-02T00:00:00Z" };
    const first = handleCloudAnalyticalRequest(request("/api/query", "POST", body));
    const second = handleCloudAnalyticalRequest(request("/api/query", "POST", body));
    await vi.waitFor(() => expect(release).toBeTypeOf("function"));
    const states: Array<number | null> = [];
    const unsubscribe = cloudLoadingStore.subscribe(() => states.push(cloudLoadingStore.getSnapshot() ? 1 : null));
    release();
    await Promise.all([first, second]);
    unsubscribe();
    expect(states.slice(0, -1)).not.toContain(null);
    expect(cloudLoadingStore.getSnapshot()).toBeNull();
  });

  it("loads singleton session tokens with an inclusive last-event scan bound", async () => {
    const at = "2026-11-01T00:00:00.000Z";
    const token = sealSessionToken({ ip: "192.0.2.1", ja4: null, s: at, e: at, svc: "fixture-service" });
    vi.spyOn(getDuckDBEngine(), "executeSql").mockResolvedValue([]);
    vi.stubGlobal("fetch", vi.fn(async (path: RequestInfo | URL) => Response.json(
      String(path).includes("/api/services") ? { services: [{ service_id: "fixture-service" }] } : { fields: [], groups: [] },
    )));
    const response = await handleCloudAnalyticalRequest(request("/api/sessions/detail", "POST", {
      service_id: "fixture-service", session_token: token,
    }));
    expect(response?.ok).toBe(true);
    expect(ensureCloudRange).toHaveBeenLastCalledWith(at, "2026-11-01T00:00:00.001Z",
      expect.any(AbortSignal), ["request"], {
        serviceId: "fixture-service",
        customFields: [],
        projection: { columns: sessionsDetailColumns() },
      });
  });
});

describe("Cloud RUM status and versions services lookup", () => {
  const services = { services: [{ service_id: "fixture-a", rum: { enabled: true, faro_version: "2.10.0" } }] };

  function heldServices() {
    const pending: Array<{ resolve: (response: Response) => void; signal?: AbortSignal | null }> = [];
    const fetcher = vi.fn((input: RequestInfo | URL, init?: RequestInit) => String(input) === "/api/services"
      ? new Promise<Response>((resolve, reject) => {
        init?.signal?.addEventListener("abort", () => reject(init.signal!.reason), { once: true });
        pending.push({ resolve, signal: init?.signal });
      })
      : Promise.resolve(Response.json({ versions: ["2.13.0", "2.10.0"], default: "2.13.0" })));
    vi.stubGlobal("fetch", fetcher);
    const servicesCalls = () => fetcher.mock.calls.filter(([input]) => String(input) === "/api/services").length;
    return { fetcher, pending, servicesCalls };
  }

  it("shares one in-flight services read between the page's concurrent status and versions requests", async () => {
    const { pending, servicesCalls } = heldServices();
    const status = cloudServiceStatus(request("/api/services/fixture-a/rum/status"), { role: "admin" });
    const versions = cloudServiceStatus(request("/api/services/fixture-a/rum/versions"), { role: "admin" });
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    pending[0].resolve(Response.json(services));
    expect(await (await status)!.json()).toMatchObject({ enabled: true, faro_version: "2.10.0" });
    expect(await (await versions)!.json()).toMatchObject({ current: "2.10.0", update_available: true });
    expect(servicesCalls()).toBe(1);
  });

  it("marks attached services as externally managed without advertising an update", async () => {
    const attached = {
      services: [{ service_id: "fixture-a", capture: "attached", rum: { enabled: true, faro_version: "2.18.0" } }],
    };
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/services"
        ? Response.json(attached)
        : Response.json({ versions: ["2.17.0", "2.13.0"], default: "2.17.0" })));
    const versions = await cloudServiceStatus(request("/api/services/fixture-a/rum/versions"), { role: "admin" });
    expect(await versions!.json()).toMatchObject({
      current: "2.18.0",
      update_available: false,
      managed_externally: true,
    });
  });

  it("shares one live /api/services read between concurrent attached RUM status and versions requests", async () => {
    const attached = {
      services: [{ service_id: "fixture-a", capture: "attached", rum_enabled: true, rum: { enabled: true, faro_version: "2.18.0" } }],
    };
    const pending: Array<{ resolve: (response: Response) => void; signal?: AbortSignal | null }> = [];
    const fetcher = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input);
      if (path === "/api/bootstrap") {
        return Promise.resolve(Response.json({ ...nativeBootstrap, services: attached.services }));
      }
      if (path === "/api/services") {
        return new Promise<Response>((resolve) => {
          pending.push({ resolve, signal: init?.signal });
        });
      }
      return Promise.resolve(Response.json({ versions: ["2.17.0", "2.13.0"], default: "2.17.0" }));
    });
    vi.stubGlobal("fetch", fetcher);
    const servicesCalls = () => fetcher.mock.calls.filter(([input]) => String(input) === "/api/services").length;

    expect((await handleCloudAnalyticalRequest(request("/api/bootstrap")))?.ok).toBe(true);
    const status = cloudServiceStatus(request("/api/services/fixture-a/rum/status"), { role: "admin" });
    const versions = cloudServiceStatus(request("/api/services/fixture-a/rum/versions"), { role: "admin" });
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    pending[0].resolve(Response.json(attached));

    expect(await (await status)!.json()).toMatchObject({ enabled: true, faro_version: "2.18.0" });
    expect(await (await versions)!.json()).toMatchObject({
      current: "2.18.0",
      update_available: false,
      managed_externally: true,
    });
    expect(servicesCalls()).toBe(1);
  });

  it("isolates abort and identity across concurrent live /api/services reads for attached RUM", async () => {
    const attached = {
      services: [{ service_id: "fixture-a", capture: "attached", rum_enabled: true, rum: { enabled: true, faro_version: "2.18.0" } }],
    };
    const pending: Array<{ resolve: (response: Response) => void; signal?: AbortSignal | null }> = [];
    let currentUser = { id: "user-a", display_name: "User A", role: "admin" };
    const fetcher = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input);
      if (path === "/api/bootstrap") {
        return Promise.resolve(Response.json({ ...nativeBootstrap, user: currentUser, services: attached.services }));
      }
      if (path === "/api/services") {
        return new Promise<Response>((resolve) => {
          pending.push({ resolve, signal: init?.signal });
        });
      }
      return Promise.resolve(Response.json({ versions: ["2.17.0", "2.13.0"], default: "2.17.0" }));
    });
    vi.stubGlobal("fetch", fetcher);
    const servicesCalls = () => fetcher.mock.calls.filter(([input]) => String(input) === "/api/services").length;

    updateDashboardCacheIdentity("user-a:admin");
    expect((await handleCloudAnalyticalRequest(request("/api/bootstrap")))?.ok).toBe(true);
    const owner = new AbortController();
    const aborted = cloudServiceStatus(
      new Request("http://localhost/api/services/fixture-a/rum/status", { signal: owner.signal }),
      { role: "admin" },
    );
    const sibling = cloudServiceStatus(request("/api/services/fixture-a/rum/versions"), { role: "admin" });
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    owner.abort();
    await expect(aborted).rejects.toMatchObject({ name: "AbortError" });
    expect(pending[0].signal?.aborted).not.toBe(true);

    currentUser = { id: "user-b", display_name: "User B", role: "admin" };
    updateDashboardCacheIdentity("user-b:admin");
    expect((await handleCloudAnalyticalRequest(request("/api/bootstrap")))?.ok).toBe(true);
    const otherIdentity = cloudServiceStatus(request("/api/services/fixture-a/rum/status"), { role: "admin" });
    await vi.waitFor(() => expect(pending).toHaveLength(2));
    pending.forEach(({ resolve }) => resolve(Response.json(attached)));
    expect(await (await sibling)!.json()).toMatchObject({ current: "2.18.0", managed_externally: true });
    expect(await (await otherIdentity)!.json()).toMatchObject({ enabled: true, faro_version: "2.18.0" });
    expect(servicesCalls()).toBe(2);
  });

  it("uses native bootstrap to satisfy /api/services without extra lookups across cold RUM reads", async () => {
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input);
      if (path === "/api/bootstrap") {
        return Response.json({ ...nativeBootstrap, services: services.services });
      }
      if (path === "/api/services") return Response.json(services);
      return Response.json({ versions: ["2.13.0", "2.10.0"], default: "2.13.0" });
    });
    vi.stubGlobal("fetch", fetcher);
    expect((await handleCloudAnalyticalRequest(request("/api/bootstrap")))?.ok).toBe(true);
    const status = await handleCloudAnalyticalRequest(request("/api/services/fixture-a/rum/status"));
    expect(await status!.json()).toMatchObject({ enabled: true });
    const versions = await handleCloudAnalyticalRequest(request("/api/services/fixture-a/rum/versions"));
    expect(await versions!.json()).toMatchObject({ current: "2.10.0" });
    expect(fetcher.mock.calls.filter(([input]) => String(input) === "/api/services")).toHaveLength(0);
  });

  it("preserves the native analyst header badge without follow-up requests", async () => {
    const badge = {
      configured: true,
      request: { latest_log_at: "2026-01-01T00:10:00Z", total_rows: 42, total_rows_partial: false, last_sync_at: "2026-01-01T00:11:00Z" },
      rum: { latest_log_at: "2026-01-01T00:09:00Z", total_rows: 7, last_sync_at: "2026-01-01T00:11:00Z" },
    };
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input);
      expect(path).toBe("/api/bootstrap");
      return Response.json({
        ...nativeBootstrap,
        user: { id: "fixture-user", role: "analyst" },
        header_badge: { request: badge.request, rum: badge.rum },
      });
    });
    vi.stubGlobal("fetch", fetcher);
    const analyst = await (await handleCloudAnalyticalRequest(request("/api/bootstrap")))!.json();
    expect(analyst.header_badge).toEqual({ request: badge.request, rum: badge.rum });
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("passes through a failed native bootstrap without synthesizing a fallback", async () => {
    const fetcher = vi.fn(async () => Response.json({ detail: "unavailable" }, { status: 503 }));
    vi.stubGlobal("fetch", fetcher);
    const response = await handleCloudAnalyticalRequest(request("/api/bootstrap"));
    expect(response?.status).toBe(503);
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("passes through the active service's native logged fields and capability flags", async () => {
    const listed = {
      services: [
        { service_id: "fixture-a", active_log_field_ids: ["status", "host"] },
        {
          service_id: "fixture-b",
          active_log_field_ids: ["status", "pop", "tenant"],
          cmcd: { enabled: true },
          rum: { enabled: true },
        },
      ],
    };
    let bootstrapBody: Record<string, unknown> = {
      ...nativeBootstrap,
      services: listed.services.map((service) => ({
        ...service,
        cmcd_enabled: service.cmcd?.enabled ?? false,
        rum_enabled: service.rum?.enabled ?? false,
      })),
      active_service_id: "fixture-b",
      active_log_field_ids: ["status", "pop", "tenant"],
    };
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input);
      expect(path).toBe("/api/bootstrap");
      return Response.json(bootstrapBody);
    }));
    const boot = async (serviceId?: string) =>
      (await handleCloudAnalyticalRequest(request("/api/bootstrap", "GET", undefined, serviceId)))!.json();

    const active = await boot("fixture-b");
    expect(active.active_log_field_ids).toEqual(["status", "pop", "tenant"]);
    expect(active.services.find((service: { service_id: string }) => service.service_id === "fixture-b")).toMatchObject({
      cmcd_enabled: true,
      rum_enabled: true,
    });
    expect(active.fastly_bots_available).toBe(true);
    expect(active.ngwaf_configured).toBe(false);

    resetCloudMetadataCache();
    bootstrapBody = {
      ...bootstrapBody,
      services: [{ service_id: "fixture-a", name: "fixture-a", active_log_field_ids: [] }],
      active_service_id: "fixture-a",
      active_log_field_ids: [],
    };
    expect((await boot()).active_log_field_ids).toEqual([]);
  });

  it("lets one caller abort without cancelling the shared read for the others", async () => {
    const { pending, servicesCalls } = heldServices();
    const owner = new AbortController();
    const first = cloudServiceStatus(new Request("http://localhost/api/services/fixture-a/rum/status", { signal: owner.signal }));
    const second = cloudServiceStatus(request("/api/services/fixture-a/rum/status"));
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    owner.abort();
    await expect(first).rejects.toMatchObject({ name: "AbortError" });
    expect(pending[0].signal?.aborted).not.toBe(true);
    pending[0].resolve(Response.json(services));
    expect(await (await second)!.json()).toMatchObject({ enabled: true });
    expect(servicesCalls()).toBe(1);
  });

  it("keeps the shared read for the page's next request after every caller has aborted", async () => {
    const { pending, servicesCalls } = heldServices();
    const owner = new AbortController();
    const aborted = cloudServiceStatus(new Request("http://localhost/api/services/fixture-a/rum/status", { signal: owner.signal }));
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    owner.abort();
    await expect(aborted).rejects.toMatchObject({ name: "AbortError" });
    const next = cloudServiceStatus(request("/api/services/fixture-a/rum/status"));
    pending[0].resolve(Response.json(services));
    expect((await next)!.status).toBe(200);
    expect(servicesCalls()).toBe(1);
  });

  it("does not keep a failed read, so the next request asks again", async () => {
    const { pending, servicesCalls } = heldServices();
    const first = cloudServiceStatus(request("/api/services/fixture-a/rum/status"));
    const second = cloudServiceStatus(request("/api/services/fixture-a/rum/versions"));
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    pending[0].resolve(Response.json({ error: "busy" }, { status: 503 }));
    expect((await first)!.status).toBe(503);
    expect((await second)!.status).toBe(503);
    const retry = cloudServiceStatus(request("/api/services/fixture-a/rum/status"));
    await vi.waitFor(() => expect(pending).toHaveLength(2));
    pending[1].resolve(Response.json(services));
    expect((await retry)!.status).toBe(200);
    expect(servicesCalls()).toBe(2);
  });

  it("does not share a read across a change of signed-in identity", async () => {
    const { pending, servicesCalls } = heldServices();
    const before = cloudServiceStatus(request("/api/services/fixture-a/rum/status"));
    await vi.waitFor(() => expect(pending).toHaveLength(1));
    updateDashboardCacheIdentity("other-user:admin");
    const after = cloudServiceStatus(request("/api/services/fixture-a/rum/status"));
    await vi.waitFor(() => expect(pending).toHaveLength(2));
    pending.forEach(({ resolve }) => resolve(Response.json(services)));
    await Promise.all([before, after]);
    expect(servicesCalls()).toBe(2);
  });

  it("rejects an invalid /api/sessions/detail session_token with HTTP 400 before fetching extents or Parquet files", async () => {
    const fetcher = vi.fn();
    vi.stubGlobal("fetch", fetcher);
    const response = await handleCloudAnalyticalRequest(
      request("/api/sessions/detail", "POST", { session_token: "not_a_valid_token" }, "fixture-a"),
    );
    expect(response?.status).toBe(400);
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("bridges custom-fields CRUD, validate-vcl, export and import via native service config", async () => {
    let customFields: Array<Record<string, unknown>> = [
      { name: "edge_score", label: "Edge Score", sql_type: "INTEGER", enabled: true },
    ];
    let generation = "gen-1";
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const u = new URL(input instanceof Request ? input.url : String(input), "http://localhost");
      const reqMethod = (init?.method ?? (input instanceof Request ? input.method : "GET")).toUpperCase();
      if (u.pathname === "/api/admin/services/svc-1" && reqMethod === "GET") {
        return Response.json({ service: { log_fields: { groups: ["A"], custom_fields: customFields } }, generation });
      }
      if (u.pathname === "/api/admin/services/svc-1" && reqMethod === "PATCH") {
        const raw = input instanceof Request ? await input.text() : String(init?.body ?? "{}");
        const body = JSON.parse(raw) as { log_fields?: { custom_fields?: Array<Record<string, unknown>> } };
        customFields = body.log_fields?.custom_fields ?? customFields;
        generation = "gen-2";
        return Response.json({ service: { log_fields: { groups: ["A"], custom_fields: customFields } }, generation });
      }
      if (u.pathname === "/api/admin/log-fields/custom/validate") {
        return Response.json({ valid: true, errors: [] });
      }
      if (u.pathname === "/api/admin/log-fields/preview") {
        return Response.json({ format_length: 512, max_length: 12288 });
      }
      throw new Error(`Unexpected: ${reqMethod} ${u.pathname}`);
    }));

    const created = await (await handleCloudAnalyticalRequest(
      request("/api/services/svc-1/custom-fields", "POST", {
        name: "x_tenant",
        label: "Tenant",
        vcl_log_expression: "req.http.X-Tenant",
        collection_stage: "deliver",
        sql_type: "VARCHAR",
        value_type: "string",
        bytes_estimate: 16,
        enabled: true,
      }),
    ))!.json();
    expect(created).toMatchObject({ ok: true, field: { name: "x_tenant" } });
    const listed = await (await handleCloudAnalyticalRequest(request("/api/services/svc-1/custom-fields")))!.json();
    expect(listed.fields.map((f: { name: string }) => f.name)).toEqual(["x_tenant"]);
    expect(customFields.some((f) => f.name === "edge_score")).toBe(true);

    const vclRes = await (await handleCloudAnalyticalRequest(
      request("/api/services/svc-1/custom-fields/validate-vcl", "POST", {
        vcl_log_expression: "req.http.X-Tenant",
        collection_stage: "deliver",
      }),
    ))!.json();
    expect(vclRes).toMatchObject({ valid: true, format_length: 512, format_length_limit: 12288 });

    const delRes = await (await handleCloudAnalyticalRequest(
      request("/api/services/svc-1/custom-fields/x_tenant", "DELETE"),
    ))!.json();
    expect(delRes.ok).toBe(true);
    expect(customFields.map((f) => f.name)).toEqual(["edge_score"]);
  });

  it("explicitly retires only the disabled committed field chosen for removal", async () => {
    const keep = { name: "keep", committed: true, enabled: false };
    let patch: unknown;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const req = input instanceof Request ? input : new Request(new URL(String(input), "http://localhost"), init);
      if (req.method === "GET") return Response.json({
        generation: "gen-1", service: { log_fields: { custom_fields: [
          keep, { name: "response_1", committed: true, enabled: false },
        ] } },
      });
      patch = await req.json();
      return Response.json({ generation: "gen-2", service: { log_fields: { custom_fields: [keep] } } });
    }));
    const response = await handleCloudAnalyticalRequest(request("/api/services/svc-1/custom-fields/response_1", "DELETE"));
    expect(response?.status).toBe(200);
    expect(patch).toMatchObject({
      generation: "gen-1", log_fields: { custom_fields: [keep] }, retire_custom_fields: ["response_1"],
    });
  });

  it("bridges scoring/matrix-versions and restore to native matrix/versions endpoints", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const u = new URL(input instanceof Request ? input.url : String(input), "http://localhost");
      const reqMethod = (init?.method ?? (input instanceof Request ? input.method : "GET")).toUpperCase();
      if (u.pathname === "/api/services/svc-1/scoring/matrix/versions") {
        return Response.json({ versions: ["2026-11-20-aa", { version: "2026-11-21-bb" }], active_version: "2026-11-21-bb" });
      }
      if (u.pathname === "/api/services/svc-1/scoring/matrix/versions/restore" && u.searchParams.get("confirm") === "true") {
        const raw = input instanceof Request ? await input.text() : String(init?.body ?? "{}");
        const body = JSON.parse(raw) as { version?: string };
        return Response.json({ ok: true, version: body.version, generation: "gen-9" });
      }
      throw new Error(`Unexpected: ${reqMethod} ${u.pathname}${u.search}`);
    }));

    const list = await (await handleCloudAnalyticalRequest(request("/api/services/svc-1/scoring/matrix-versions")))!.json();
    expect(list).toEqual({
      versions: [{ version: "2026-11-20-aa" }, { version: "2026-11-21-bb" }],
      current_version: "2026-11-21-bb",
    });

    const restored = await (await handleCloudAnalyticalRequest(
      request("/api/services/svc-1/scoring/matrix-versions/2026-11-20-aa/restore", "POST", {}),
    ))!.json();
    expect(restored).toMatchObject({
      ok: true,
      restored_version: "2026-11-20-aa",
      current_version: "2026-11-20-aa",
      generation: "gen-9",
    });
  });

  it("filters /api/schema physical columns by active_log_field_ids", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const u = new URL(input instanceof Request ? input.url : String(input), "http://localhost");
      if (u.pathname === "/api/services") {
        return Response.json({
          services: [{ service_id: "fixture-a", active_log_field_ids: ["status"], log_fields: {} }],
        });
      }
      return Response.json({
        groups: [],
        fields: [
          { id: "timestamp", label: "Timestamp", group: null, duckdb_type: "TIMESTAMP" },
          { id: "status", label: "Status", group: null, duckdb_type: "BIGINT" },
          { id: "ua", label: "User Agent", group: "C", duckdb_type: "VARCHAR" },
        ],
      });
    }));

    const schema = await (await handleCloudAnalyticalRequest(request("/api/schema", "GET", undefined, "fixture-a")))!.json();
    expect(schema.columns.map((c: { name: string }) => c.name)).toEqual(["timestamp", "status"]);
  });

  it("sets supports_storage_purge: false for admin /rum/status and redacts /rum/status for analysts", async () => {
    vi.stubGlobal("fetch", vi.fn(async () =>
      Response.json({
        services: [{
          service_id: "fixture-a",
          rum_enabled: true,
          rum: {
            enabled: true,
            enabled_at: "2026-01-01T00:00:00Z",
            sample_rate: 0.5,
            custom_condition: "req.http.X-Private",
          },
        }],
      }),
    ));

    const adminRes = await cloudServiceStatus(request("/api/services/fixture-a/rum/status"), { role: "admin" });
    expect(await adminRes!.json()).toMatchObject({
      enabled: true,
      enabled_at: "2026-01-01T00:00:00Z",
      sample_rate: 0.5,
      supports_storage_purge: false,
    });

    const analystRes = await cloudServiceStatus(request("/api/services/fixture-a/rum/status"), { role: "analyst" });
    expect(await analystRes!.json()).toEqual({
      enabled: true,
      enabled_at: "2026-01-01T00:00:00Z",
    });
  });

  it("exposes enabled_at, vcl_drift, rum_log_period, and rum_retention_days on /rum/status and forwards log_period/retention_days on settings", async () => {
    vi.stubGlobal("fetch", vi.fn(async () =>
      Response.json({
        services: [{
          service_id: "fixture-drift",
          rum_enabled: true,
          rum_log_period: 600,
          rum_retention_days: 90,
          rum_deployed_vcl_sha: "sha-old",
          rum_current_vcl_sha: "sha-new",
          rum: {
            enabled: true,
            enabled_at: "2026-02-01T12:00:00Z",
          },
        }],
      }),
    ));

    const adminDrift = await (await cloudServiceStatus(request("/api/services/fixture-drift/rum/status"), { role: "admin" }))!.json();
    expect(adminDrift).toMatchObject({
      enabled: true,
      enabled_at: "2026-02-01T12:00:00Z",
      deployed_vcl_sha: "sha-old",
      current_vcl_sha: "sha-new",
      vcl_drift: true,
      log_period: 600,
      retention_days: 90,
      supports_storage_purge: false,
    });

    const analystDrift = await (await cloudServiceStatus(request("/api/services/fixture-drift/rum/status"), { role: "analyst" }))!.json();
    expect(analystDrift).toEqual({
      enabled: true,
      enabled_at: "2026-02-01T12:00:00Z",
    });

    resetCloudMetadataCache();
    vi.stubGlobal("fetch", vi.fn(async () =>
      Response.json({
        services: [{
          service_id: "fixture-disabled",
          rum_enabled: false,
          rum_deployed_vcl_sha: "sha-old",
          rum_current_vcl_sha: "sha-new",
          rum: { enabled: false },
        }],
      }),
    ));
    const disabledRes = await (await cloudServiceStatus(request("/api/services/fixture-disabled/rum/status"), { role: "admin" }))!.json();
    expect(disabledRes.vcl_drift).toBe(false);

    let reconcileBody: Record<string, unknown> | null = null;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const req = input instanceof Request ? input : new Request(new URL(String(input), "http://localhost"), init);
      if (req.method === "GET" && req.url.endsWith("/api/admin/services/fixture-drift")) {
        return Response.json({ service: { rum: { enabled: true, log_period: 300 } }, generation: "gen-5" });
      }
      if (req.method === "POST" && req.url.endsWith("/reconcile")) {
        reconcileBody = (await req.json()) as Record<string, unknown>;
        return Response.json({ job: { id: "job-rum-1", status: "pending" } });
      }
      if (req.method === "POST" && req.url.endsWith("/api/admin/jobs/job-rum-1/step")) {
        return Response.json({ job: { id: "job-rum-1", status: "complete" } });
      }
      throw new Error(`Unexpected request: ${req.method} ${req.url}`);
    }));

    const settingsRes = await handleCloudAnalyticalRequest(
      request("/api/services/fixture-drift/rum/settings", "POST", { log_period: 600, retention_days: 90 }),
    );
    expect(settingsRes?.status).toBe(200);
    expect(reconcileBody).toMatchObject({
      generation: "gen-5",
      rum: { enabled: true, log_period: 600 },
      rum_retention_days: 90,
    });
  });

  it("lets native Cloud bot-sources routes and all NATIVE_ROUTES pass through without HTTP 501", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const target = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (target.startsWith("/api/bootstrap")) return Response.json(nativeBootstrap);
      return Response.json({
        runs: [],
        logs: [],
        files: [],
        items: [],
        nodes: [],
        rows: [],
        entries: [],
        records: [],
        events: [],
        services: nativeBootstrap.services,
        groups: [],
        fields: nativeBootstrap.log_fields_catalog.fields,
        labels: [],
        versions: [],
        complete: true,
      });
    }));

    expect(await handleCloudAnalyticalRequest(request("/api/admin/bot-sources", "GET"))).toBeNull();
    expect(await handleCloudAnalyticalRequest(request("/api/admin/bot-sources", "POST", { name: "custom" }))).toBeNull();

    for (const [methods, template] of NATIVE_ROUTES) {
      const concretePath = template.replace(/\{[^}]+\}/g, "fixture-1");
      for (const method of methods.split(",")) {
        const res = await handleCloudAnalyticalRequest(
          request(concretePath, method, method === "GET" || method === "HEAD" || method === "DELETE" ? undefined : {}),
        );
        expect(res?.status, `${method} ${concretePath}`).not.toBe(501);
      }
    }
  });
});
