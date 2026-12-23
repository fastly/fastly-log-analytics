import { QueryClientProvider } from "@tanstack/react-query";
import { createTestQueryClient } from "@/__tests__/helpers/page-smoke";
import { renderHook, waitFor } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { handleCloudAnalyticalRequest, resetCloudMetadataCache } from "./adapter";
import { setCloudBuildSha, versionedCloudStaticUrl } from "./metadata-cache";
import { useBootstrap } from "@/hooks/useBootstrap";
import { queryKeys } from "@/lib/api";
import { setCloudModeRuntime } from "./mode";
import { ensureCloudRange } from "./range-loader";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { setDashboardCacheIdentity } from "./dashboard/client";
import { dashboardCacheIdentity, dashboardCacheScope, updateDashboardCacheIdentity } from "./dashboard/sources";
import { cloudCacheIdentity } from "./cache-identity";

vi.mock("./range-loader", async (importOriginal) => ({
  ...await importOriginal<typeof import("./range-loader")>(),
  ensureCloudRange: vi.fn(async () => getDuckDBEngine().readContext()),
}));

function scan() {
  return new Request("http://localhost/api/query", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ sql: "SELECT 1 AS n FROM logs", service_id: "fixture-a" }),
  });
}

const nativeBootstrap = {
  runtime_mode: "cloud",
  user: { id: "u1", display_name: "User One", role: "admin" },
  services: [{ service_id: "fixture-a", name: "Fixture A", active_log_field_ids: ["status"] }],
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

function metadataFetcher() {
  return vi.fn(async (input: RequestInfo | URL) => {
    const path = input instanceof Request ? new URL(input.url).pathname : String(input);
    if (path === "/api/log-extents") return Response.json({ latest_log_at: "2026-11-02T00:00:00Z" });
    if (path === "/api/bootstrap") return Response.json(nativeBootstrap);
    if (path === "/api/services") return Response.json({ services: [{ service_id: "fixture-a" }] });
    if (path === "/api/auth/session") return Response.json({ user: { id: "u1", role: "admin" } });
    return Response.json({ groups: [], fields: [] });
  });
}

function calls(fetcher: ReturnType<typeof metadataFetcher>) {
  return fetcher.mock.calls.map(([input]) => input instanceof Request ? new URL(input.url).pathname : String(input)).sort();
}

beforeEach(() => {
  resetCloudMetadataCache();
  vi.spyOn(getDuckDBEngine(), "executeSql").mockResolvedValue([{ n: 1 }]);
  vi.mocked(ensureCloudRange).mockImplementation(async () => getDuckDBEngine().readContext());
});
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals(); resetCloudMetadataCache(); });

describe("Cloud scan metadata", () => {
  it("shares extents, catalog and services across the scans of one page load", async () => {
    const fetcher = metadataFetcher();
    vi.stubGlobal("fetch", fetcher);
    expect((await handleCloudAnalyticalRequest(scan()))?.ok).toBe(true);
    expect((await handleCloudAnalyticalRequest(scan()))?.ok).toBe(true);
    expect(calls(fetcher)).toEqual(["/api/log-extents", "/api/log-fields/catalog", "/api/services"]);
  });

  it("appends ?v=<build_sha> only to versioned Cloud static metadata URLs", () => {
    expect(versionedCloudStaticUrl("/api/log-fields/catalog")).toBe("/api/log-fields/catalog");
    setCloudBuildSha("uncommitted");
    expect(versionedCloudStaticUrl("/api/rum/versions")).toBe("/api/rum/versions");
    setCloudBuildSha("abc123def");
    expect(versionedCloudStaticUrl("/api/log-fields/catalog")).toBe("/api/log-fields/catalog?v=abc123def");
    expect(versionedCloudStaticUrl("/api/rum/versions")).toBe("/api/rum/versions?v=abc123def");
    expect(versionedCloudStaticUrl("/api/log-fields/catalog?v=custom")).toBe("/api/log-fields/catalog?v=custom");
    expect(versionedCloudStaticUrl("/api/services")).toBe("/api/services");
  });

  it("refetches after the short reuse window and after any write", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      const fetcher = metadataFetcher();
      vi.stubGlobal("fetch", fetcher);
      await handleCloudAnalyticalRequest(scan());
      vi.setSystemTime(Date.now() + 60_000);
      await handleCloudAnalyticalRequest(scan());
      expect(calls(fetcher)).toHaveLength(6);
      await handleCloudAnalyticalRequest(new Request("http://localhost/api/admin/share/start", { method: "POST" }));
      await handleCloudAnalyticalRequest(scan());
      expect(calls(fetcher)).toHaveLength(9);
    } finally {
      vi.useRealTimers();
    }
  });

  it("refreshes bootstrap service metadata after a successful config mutation without evicting unrelated metadata", async () => {
    const fetcher = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = input instanceof Request ? new URL(input.url).pathname : String(input);
      if (path === "/api/bootstrap") return Response.json(nativeBootstrap);
      if (path === "/api/services") {
        return Response.json({ services: [{ service_id: "fixture-a" }] });
      }
      if (path === "/api/log-extents") {
        return Response.json({ latest_log_at: "2026-11-02T00:00:00Z" });
      }
      if (path === "/api/admin/services/fixture-a" && init?.method === "PATCH") {
        return Response.json({
          service: { log_fields: { custom_fields: [] } },
          generation: "generation-2",
        });
      }
      if (path === "/api/admin/services/fixture-a") {
        return Response.json({
          service: { log_fields: { custom_fields: [] } },
          generation: "generation-1",
        });
      }
      return Response.json({});
    });
    vi.stubGlobal("fetch", fetcher);

    expect((await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap")))?.ok).toBe(true);
    expect((await handleCloudAnalyticalRequest(new Request("http://localhost/api/log-extents")))?.ok).toBe(true);

    const mutation = await handleCloudAnalyticalRequest(new Request(
      "http://localhost/api/services/fixture-a/custom-fields/import",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ custom_fields: [] }),
      },
    ));
    expect(mutation?.ok).toBe(true);

    expect((await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap")))?.ok).toBe(true);
    expect((await handleCloudAnalyticalRequest(new Request("http://localhost/api/log-extents")))?.ok).toBe(true);
    const paths = calls(fetcher);
    expect(paths.filter((path) => path === "/api/bootstrap")).toHaveLength(2);
    expect(paths.filter((path) => path === "/api/services")).toHaveLength(0);
    expect(paths.filter((path) => path === "/api/log-extents")).toHaveLength(1);
  });

  it("keeps sharing one lookup across a page load whose scans run past the reuse window, up to a hard cap", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      const fetcher = metadataFetcher();
      vi.stubGlobal("fetch", fetcher);
      for (let scanIndex = 0; scanIndex < 6; scanIndex++) {
        await handleCloudAnalyticalRequest(scan());
        vi.setSystemTime(Date.now() + 10_000);
      }
      expect(calls(fetcher)).toHaveLength(3);
      await handleCloudAnalyticalRequest(scan());
      expect(calls(fetcher)).toHaveLength(6);
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not keep a failed lookup", async () => {
    const fetcher = metadataFetcher();
    const serve = fetcher.getMockImplementation()!;
    let failExtents = true;
    fetcher.mockImplementation(async (input) => {
      const path = input instanceof Request ? new URL(input.url).pathname : String(input);
      if (path !== "/api/log-extents" || !failExtents) return serve(input);
      failExtents = false;
      return new Response("busy", { status: 503 });
    });
    vi.stubGlobal("fetch", fetcher);
    await expect(handleCloudAnalyticalRequest(scan())).rejects.toThrow("Cloud range discovery failed (503)");
    expect((await handleCloudAnalyticalRequest(scan()))?.ok).toBe(true);
    expect(calls(fetcher).filter((path) => path === "/api/log-extents")).toHaveLength(2);
  });

  it("fixes the cache identity before bootstrap answers, so the page's first scans are not superseded", async () => {
    vi.stubGlobal("fetch", metadataFetcher());
    updateDashboardCacheIdentity(null);
    const scopeBefore = dashboardCacheScope();
    expect((await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap")))?.ok).toBe(true);
    expect(dashboardCacheIdentity()).toBe("u1:admin");
    const scope = dashboardCacheScope();
    expect(scope).not.toBe(scopeBefore);
    // The page's own identity sync after bootstrap must not rotate the scope under in-flight discovery.
    await setDashboardCacheIdentity(cloudCacheIdentity({ user: { id: "u1", role: "admin" } }));
    expect(dashboardCacheScope()).toBe(scope);
  });

  it("shares services with bootstrap and the page's own extents read with the scans", async () => {
    const fetcher = metadataFetcher();
    vi.stubGlobal("fetch", fetcher);
    expect((await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap")))?.ok).toBe(true);
    const extents = await handleCloudAnalyticalRequest(new Request("http://localhost/api/log-extents"));
    expect(await extents?.json()).toEqual({ latest_log_at: "2026-11-02T00:00:00Z" });
    expect((await handleCloudAnalyticalRequest(scan()))?.ok).toBe(true);
    const counts = calls(fetcher).reduce<Record<string, number>>((acc, path) => ({ ...acc, [path]: (acc[path] ?? 0) + 1 }), {});
    expect(counts["/api/services"] ?? 0).toBe(0);
    expect(counts["/api/log-fields/catalog"] ?? 0).toBe(0);
    expect(counts["/api/log-extents"]).toBe(1);
  });

  it("seeds built-in /api/log-fields/catalog from /api/bootstrap without leaking active service custom fields", async () => {
    const bootstrapWithCustom = {
      ...nativeBootstrap,
      services: [
        {
          service_id: "fixture-a",
          name: "Fixture A",
          active_log_field_ids: ["status", "custom_a"],
          log_fields: { custom_fields: [{ name: "custom_a", enabled: true, sql_type: "VARCHAR" }] },
        },
        {
          service_id: "fixture-b",
          name: "Fixture B",
          active_log_field_ids: ["status"],
          log_fields: { custom_fields: [] },
        },
      ],
      log_fields_catalog: {
        groups: [{ id: "http", label: "HTTP" }],
        fields: [
          { id: "status", label: "Status" },
          { id: "custom_a", label: "Custom A", is_custom: true },
        ],
      },
    };
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      const path = input instanceof Request ? new URL(input.url).pathname : String(input);
      if (path === "/api/bootstrap") return Response.json(bootstrapWithCustom);
      if (path === "/api/log-extents") return Response.json({ latest_log_at: "2026-11-02T00:00:00Z" });
      if (path === "/api/log-fields/catalog") {
        throw new Error("unexpected network fetch to /api/log-fields/catalog");
      }
      if (path === "/api/services") {
        throw new Error("unexpected network fetch to /api/services");
      }
      return Response.json({});
    });
    vi.stubGlobal("fetch", fetcher);

    expect((await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap")))?.ok).toBe(true);
    expect((await handleCloudAnalyticalRequest(scan()))?.ok).toBe(true);

    const catBRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-fields/catalog?service_id=fixture-b"),
    );
    expect(catBRes?.ok).toBe(true);
    const catB = await catBRes!.json() as { fields: Array<{ id: string }>; groups: Array<{ id: string }> };
    expect(catB.groups).toEqual([{ id: "http", label: "HTTP" }]);
    expect(catB.fields.map((f) => f.id)).toEqual(["status"]);

    const catARes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-fields/catalog?service_id=fixture-a"),
    );
    expect(catARes?.ok).toBe(true);
    const catA = await catARes!.json() as { fields: Array<{ id: string }> };
    expect(catA.fields.map((f) => f.id)).toEqual(["status", "custom_a"]);
    expect(calls(fetcher)).toEqual(["/api/bootstrap", "/api/log-extents"]);
  });
});

describe("Cloud bootstrap", () => {
  it("seeds services, catalog, and views from one native bootstrap request", async () => {
    setCloudModeRuntime(true);
    const queryClient = createTestQueryClient();
    const wrapper = ({ children }: { children: ReactNode }) =>
      createElement(QueryClientProvider, { client: queryClient }, children);
    const fetcher = vi.fn(async (input: RequestInfo | URL) => {
      expect(String(input)).toBe("/api/bootstrap");
      return Response.json(nativeBootstrap);
    });
    vi.stubGlobal("fetch", fetcher);

    const { result } = renderHook(() => useBootstrap(), { wrapper });

    await waitFor(() => expect(result.current.data).toEqual(nativeBootstrap));
    expect(queryClient.getQueryData(queryKeys.services())).toEqual({
      services: nativeBootstrap.services,
      _section_timings: [],
    });
    expect(queryClient.getQueryData(queryKeys.logFieldsCatalog("fixture-a")))
      .toEqual(nativeBootstrap.log_fields_catalog);
    expect(queryClient.getQueryData(queryKeys.views("fixture-a"))).toEqual(nativeBootstrap.views);
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("reports NGWAF as not configured, so /security never draws the NGWAF row and then drops it", async () => {
    vi.stubGlobal("fetch", metadataFetcher());
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap"));
    expect(await response?.json()).toMatchObject({ ngwaf_configured: false });
  });

  it("seeds metadata cache when client.GET('/api/log-extents') runs so scans avoid a second request", async () => {
    setCloudModeRuntime(true);
    const extentsFetcher = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(typeof input === "string" ? input : input instanceof Request ? input.url : String(input), "http://localhost");
      if (url.pathname === "/api/log-extents") {
        return Response.json({ earliest_log_at: "2026-11-01T00:00:00Z", latest_log_at: "2026-11-02T00:00:00Z" });
      }
      return metadataFetcher()(input);
    });
    vi.stubGlobal("fetch", extentsFetcher);
    const { client } = await import("@/lib/api");
    await client.GET("/api/log-extents");
    await handleCloudAnalyticalRequest(scan());
    const extentsCalls = extentsFetcher.mock.calls.filter(([input]) =>
      String(input instanceof Request ? input.url : input).includes("/api/log-extents"),
    );
    expect(extentsCalls).toHaveLength(1);
  });

  it("returns HTTP status from ManifestRequestError in handleCloudAnalyticalRequest", async () => {
    const { ManifestRequestError } = await import("./manifest-error");
    vi.stubGlobal("fetch", metadataFetcher());
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(new ManifestRequestError(502, "bad_gateway"));
    const res = await handleCloudAnalyticalRequest(scan());
    expect(res?.status).toBe(502);
    expect(await res?.json()).toMatchObject({ detail: { error: "bad_gateway" } });
  });
});
