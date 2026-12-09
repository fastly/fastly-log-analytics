// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { handleCloudAnalyticalRequest } from "./adapter";
import { resetAsnNamesForTest } from "./asn-names";
import { resetBotSourceCacheForTests } from "./bots/classify";
import { resetCloudMetadataCache } from "./metadata-cache";
import { DashboardDuckDBClient } from "./dashboard/client";
import { searchFieldValues } from "./dashboard/engine";
import { fixtureSource, fixtureSourceMarker, manifestEntry, parquetFixture } from "./dashboard/test-fixtures";

afterEach(() => {
  resetAsnNamesForTest();
  resetBotSourceCacheForTests();
  resetCloudMetadataCache();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("Cloud field-search wire", () => {
  it("returns actual values in the requested service, time and other-filter context", async () => {
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:01:00Z";
    const key = "search-service/processed/request/search.parquet";
    const bytes = await parquetFixture([
      { timestamp: Date.parse(from), status: 200, cache: "HIT", resp_bytes: 10, host: "alpha.example", country: "US" },
      { timestamp: Date.parse(from), status: 200, cache: "HIT", resp_bytes: 10, host: "alpha.example", country: "DE" },
      { timestamp: Date.parse(to), status: 200, cache: "HIT", resp_bytes: 10, host: "alpha.example", country: "US" },
    ]);
    const source = fixtureSource([{
      files: [manifestEntry(key, from, "2026-10-29T10:05:00Z", 3)],
      next_cursor: null, complete: true,
    }], { [key]: bytes });
    const search = vi.spyOn(DashboardDuckDBClient.prototype, "search")
      .mockImplementation((options) => searchFieldValues(source, options));
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/field-values", {
      method: "POST",
      headers: { "x-service-id": "search-service" },
      body: JSON.stringify({
        field: "host", search: "ALPHA", start_time: from, end_time: to, limit: 1,
        filters: {
          country: { mode: "include", values: ["US"] },
          host: { mode: "exclude", values: ["alpha.example"] },
        },
      }),
    }));
    expect(await response!.json()).toMatchObject({
      field: "host", values: [{ value: "alpha.example", count: 1 }],
    });
    expect(search.mock.calls[0][0]).toMatchObject({
      from, to, limit: 1, serviceId: "search-service",
    });
  });

  it("searches custom fields with their catalog types and other custom filters", async () => {
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const key = "pq/custom-field-search.parquet";
    const bytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(from), new Date(from)] },
      { name: "tenant", type: "STRING", data: ["alpha", "other"] },
      { name: "plan", type: "DOUBLE", data: [2, 3] },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(2).fill(fixtureSourceMarker(["timestamp", "tenant", "plan"])) },
    ] });
    const source = fixtureSource([{
      files: [manifestEntry(key, from, to, 2)], next_cursor: null, complete: true,
    }], { [key]: bytes });
    vi.spyOn(DashboardDuckDBClient.prototype, "search")
      .mockImplementation((options) => searchFieldValues(source, options));
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/services"
        ? Response.json({ services: [{ service_id: "search-service", log_fields: {
          custom_fields: [
            { name: "tenant", sql_type: "VARCHAR" },
            { name: "plan", sql_type: "DOUBLE" },
          ],
        } }] })
        : Response.json({ fields: [], groups: [] })));
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/field-values", {
      method: "POST",
      headers: { "x-service-id": "search-service" },
      body: JSON.stringify({
        field: "tenant", search: "", start_time: from, end_time: to,
        filters: {}, custom_filters: { plan: { mode: "include", values: ["2.0"] } },
      }),
    }));
    expect(await response!.json()).toMatchObject({
      field: "tenant", values: [{ value: "alpha", count: 1 }],
    });
  });

  it("enriches ASN values with org labels and matches searches against ASN org names and AS numbers", async () => {
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const key = "asn-service/processed/request/asn.parquet";
    const bytes = parquetWriteBuffer({ columnData: [
      {
        name: "timestamp",
        type: "TIMESTAMP",
        data: [
          new Date(from),
          new Date(Date.parse(from) + 1000),
          new Date(Date.parse(from) + 2000),
          new Date(Date.parse(from) + 3000),
        ],
      },
      { name: "asn", type: "INT64", data: [BigInt(15169), BigInt(15169), BigInt(7922), BigInt(64500)] },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(4).fill(fixtureSourceMarker(["timestamp", "asn"])) },
    ] });
    const source = fixtureSource([{
      files: [manifestEntry(key, from, to, 4)],
      next_cursor: null,
      complete: true,
    }], { [key]: bytes });
    vi.spyOn(DashboardDuckDBClient.prototype, "search")
      .mockImplementation((options) => searchFieldValues(source, options));
    vi.stubGlobal("window", {});
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = input instanceof Request ? input.url : String(input);
      if (url.endsWith("/geo/asn-names.tsv")) {
        return new Response(
          "15169\tGOOGLE - Google LLC, US\n7922\tCOMCAST-7922 - Comcast Cable Communications, LLC, US\n",
          { status: 200 },
        );
      }
      return Response.json({ services: [], fields: [], groups: [] });
    }));

    const postAsnSearch = async (search: string) => {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/field-values", {
        method: "POST",
        headers: { "x-service-id": "asn-service" },
        body: JSON.stringify({ field: "asn", search, start_time: from, end_time: to, limit: 50 }),
      }));
      return (await response!.json()) as { field: string; values: Array<{ value: unknown; count: number; label?: string }> };
    };

    expect(await postAsnSearch("")).toMatchObject({
      field: "asn",
      values: [
        { value: 15169, count: 2, label: "Google LLC, US (15169)" },
        { value: 7922, count: 1, label: "Comcast Cable Communications, LLC, US (7922)" },
        { value: 64500, count: 1, label: "AS64500" },
      ],
    });
    expect(await postAsnSearch("google")).toMatchObject({
      field: "asn",
      values: [{ value: 15169, count: 2, label: "Google LLC, US (15169)" }],
    });
    expect(await postAsnSearch("AS7922")).toMatchObject({
      field: "asn",
      values: [{ value: 7922, count: 1, label: "Comcast Cable Communications, LLC, US (7922)" }],
    });
    expect(await postAsnSearch("15169")).toMatchObject({
      field: "asn",
      values: [{ value: 15169, count: 2, label: "Google LLC, US (15169)" }],
    });
  });

  it("matches country and Edge PoP searches against resolved display names", async () => {
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const key = "geo-service/processed/request/geo.parquet";
    const bytes = parquetWriteBuffer({ columnData: [
      {
        name: "timestamp",
        type: "TIMESTAMP",
        data: [
          new Date(from),
          new Date(Date.parse(from) + 1000),
          new Date(Date.parse(from) + 2000),
        ],
      },
      { name: "country", type: "STRING", data: ["DE", "US", "DE"] },
      { name: "pop", type: "STRING", data: ["DEN", "JFK", "DEN"] },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(3).fill(fixtureSourceMarker(["timestamp", "country", "pop"])) },
    ] });
    const source = fixtureSource([{
      files: [manifestEntry(key, from, to, 3)],
      next_cursor: null,
      complete: true,
    }], { [key]: bytes });
    vi.spyOn(DashboardDuckDBClient.prototype, "search")
      .mockImplementation((options) => searchFieldValues(source, options));

    const postGeo = async (field: string, search: string) => {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/field-values", {
        method: "POST",
        headers: { "x-service-id": "geo-service" },
        body: JSON.stringify({ field, search, start_time: from, end_time: to, limit: 50 }),
      }));
      return (await response!.json()) as { field: string; values: Array<{ value: unknown; count: number }> };
    };

    expect(await postGeo("country", "germany")).toMatchObject({
      field: "country",
      values: [{ value: "DE", count: 2 }],
    });
    expect(await postGeo("country", "united states")).toMatchObject({
      field: "country",
      values: [{ value: "US", count: 1 }],
    });
    expect(await postGeo("pop", "denver")).toMatchObject({
      field: "pop",
      values: [{ value: "DEN", count: 2 }],
    });
    expect(await postGeo("pop", "new york")).toMatchObject({
      field: "pop",
      values: [{ value: "JFK", count: 1 }],
    });
  });

  it("supports virtual bot, WAF signal, and Edge Score reason cards in /api/dashboard/field-values", async () => {
    resetBotSourceCacheForTests();
    const from = "2026-10-29T10:00:00Z";
    const to = "2026-10-29T10:05:00Z";
    const key = "sec-service/processed/request/virtual.parquet";
    const bytes = parquetWriteBuffer({ columnData: [
      {
        name: "timestamp",
        type: "TIMESTAMP",
        data: [
          new Date(from),
          new Date(Date.parse(from) + 1000),
          new Date(Date.parse(from) + 2000),
        ],
      },
      {
        name: "ua",
        type: "STRING",
        data: [
          "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
          "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
          "Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)",
        ],
      },
      { name: "waf_sig", type: "STRING", data: ["SQLI, XSS", "SQLI", ""] },
      { name: "edge_score_reason", type: "STRING", data: ["cookie-missing, rare-transition", "cookie-missing", ""] },
      { name: "_fla_source_fields_v1", type: "STRING", data: Array(3).fill(fixtureSourceMarker(["timestamp", "ua", "waf_sig", "edge_score_reason"])) },
    ] });
    const source = fixtureSource([{
      files: [manifestEntry(key, from, to, 3)],
      next_cursor: null,
      complete: true,
    }], { [key]: bytes });
    vi.spyOn(DashboardDuckDBClient.prototype, "search")
      .mockImplementation((options) => searchFieldValues(source, options));
    vi.stubGlobal("window", {});
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = input instanceof Request ? input.url : String(input);
      if (url.includes("/api/services")) {
        return Response.json({
          services: [{ service_id: "sec-service", ngwaf_workspace_id: "ws-1", ngwaf_configured: true }],
        });
      }
      if (url.includes("/api/security/ngwaf-bots")) {
        return Response.json({
          ngwaf_configured: true,
          ngwaf_bots: [{ name: "BadBot", category: "scraper", request_count: 15 }],
        });
      }
      if (url.includes("/api/bot-sources/classifier")) {
        return Response.json({
          enabled_ua_source_ids: ["well-known-bots"],
          generation: null,
        });
      }
      return Response.json({ fields: [], groups: [] });
    }));

    const postVirtual = async (field: string, search: string) => {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/field-values", {
        method: "POST",
        headers: { "x-service-id": "sec-service" },
        body: JSON.stringify({ field, search, start_time: from, end_time: to, limit: 50 }),
      }));
      expect(response!.status).toBe(200);
      return (await response!.json()) as { field: string; values: Array<{ value: unknown; count: number; label?: string }> };
    };

    expect(await postVirtual("_bot_name", "google")).toMatchObject({
      field: "_bot_name",
      values: [{ value: "google-crawler", count: 2, label: "Google Crawler" }],
    });
    expect(await postVirtual("_ngwaf_bot_name", "bad")).toMatchObject({
      field: "_ngwaf_bot_name",
      values: [{ value: "BadBot", count: 15, label: "BadBot" }],
    });
    expect(await postVirtual("waf_sig_ind", "")).toMatchObject({
      field: "waf_sig_ind",
      values: [
        { value: "SQLI", count: 2 },
        { value: "XSS", count: 1 },
      ],
    });
    expect(await postVirtual("waf_sig_ind", "xss")).toMatchObject({
      field: "waf_sig_ind",
      values: [{ value: "XSS", count: 1 }],
    });
    expect(await postVirtual("edge_score_reason_ind", "rare")).toMatchObject({
      field: "edge_score_reason_ind",
      values: [{ value: "rare-transition", count: 1 }],
    });
  });
});
