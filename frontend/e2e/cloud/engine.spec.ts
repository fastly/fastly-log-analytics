import { expect, test, type Route } from "@playwright/test";
import { get as httpsGet } from "node:https";
import { PACKAGE_VERSION } from "@duckdb/duckdb-wasm";
import { parquetWriteBuffer } from "hyparquet-writer";
import { fixtureSourceMarker, parquetFixture } from "../../lib/cloud-engine/dashboard/parquet-fixture";

test("native Cloud runtime recovers after an abandoned Wasm download", async ({
  baseURL,
  request,
}) => {
  if (!baseURL) throw new Error("Native Cloud base URL is required");
  await new Promise<void>((resolve, reject) => {
    const download = httpsGet(
      new URL(`/duckdb/${PACKAGE_VERSION}/duckdb-eh.wasm`, baseURL),
      {
        rejectUnauthorized: false,
        headers: { "accept-encoding": "gzip" },
      },
      (response) => {
        if (response.statusCode !== 200) {
          response.resume();
          reject(new Error(`Wasm download returned ${response.statusCode}`));
          return;
        }
        response.once("data", () => {
          download.destroy();
          resolve();
        });
        response.on("error", reject);
      },
    );
    download.on("error", reject);
  });
  expect((await request.get("/healthz", { timeout: 5000 })).status()).toBe(200);
});

test("Cloud origin buckets use UTC without timezone extensions", async ({
  page,
}) => {
  const errors: string[] = [];
  const unexpected: string[] = [];
  const extensions: number[] = [];
  const from = "2026-01-01T00:00:00Z";
  const to = "2026-01-01T01:00:00Z";
  const fixtureRows = 50;
  const fromMs = Date.parse(from);
  const capturedFields = ["timestamp", "cache", "url", "ttfb", "ottfb", "status"];
  const bytes = Buffer.from(
    parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: fixtureRows }, (_, i) => new Date(fromMs + i * 1_000)),
        },
        { name: "cache", type: "STRING", data: Array(fixtureRows).fill("MISS") },
        { name: "url", type: "STRING", data: Array(fixtureRows).fill("/fixture-origin.css") },
        { name: "ttfb", type: "DOUBLE", data: Array(fixtureRows).fill(0.02) },
        { name: "ottfb", type: "DOUBLE", data: Array(fixtureRows).fill(20_000) },
        { name: "status", type: "INT32", data: Array(fixtureRows).fill(200) },
        { name: "_fla_source_fields_v1", type: "STRING", data: Array(fixtureRows).fill(fixtureSourceMarker(capturedFields)) },
      ],
    }),
  );
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(message.text());
  });
  page.on("response", (response) => {
    if (new URL(response.url()).pathname.endsWith("/icu.duckdb_extension.wasm")) {
      extensions.push(response.status());
    }
  });
  await page.context().route("**/api/**", (route) => {
    const path = new URL(route.request().url()).pathname;
    switch (path) {
      case "/api/bootstrap":
        return route.fulfill({
          json: {
            runtime_mode: "cloud",
            user: { id: "fixture-user", role: "admin" },
            services: [{
              service_id: "fixtureService",
              name: "Fixture Service",
              rum_enabled: false,
              cmcd_enabled: false,
              active_log_field_ids: capturedFields,
            }],
            active_service_id: "fixtureService",
            active_log_field_ids: capturedFields,
            log_fields_catalog: { fields: [], groups: [] },
            views: [],
            build_sha: "fixture-build",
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
          },
        });
      case "/api/ingest/events":
        return route.fulfill({
          status: 200,
          contentType: "text/event-stream",
          body: "retry: 60000\n\n: current\n\n",
        });
      case "/api/auth/session":
        return route.fulfill({
          json: { user: { id: "fixture-user", role: "admin" } },
        });
      case "/api/services":
        return route.fulfill({
          json: {
            services: [{ service_id: "fixtureService", name: "Fixture Service" }],
          },
        });
      case "/api/log-fields/catalog":
        return route.fulfill({ json: { fields: [], groups: [] } });
      case "/api/log-extents":
        return route.fulfill({
          json: {
            earliest_log_at: from,
            latest_log_at: to,
          },
        });
      case "/api/files":
        return route.fulfill({
          json: {
            files: [
              {
                key: "pq/origin-buckets.parquet",
                start: from,
                end: to,
                rows: fixtureRows,
                size: bytes.length,
              },
            ],
            summary_files: [],
            complete: true,
            next_cursor: null,
          },
        });
      case "/api/file":
        return serveParquetRange(route, bytes);
      case "/api/telemetry/query":
        return route.fulfill({ json: { ok: true } });
      case "/api/admin/usage-logging":
        return route.fulfill({ json: { enabled: false } });
      case "/api/cron-runs":
        return route.fulfill({ json: { configured: true, runs: [] } });
      case "/api/sync-status":
        return route.fulfill({
          json: {
            configured: true,
            busy: false,
            earliest_log_at: from,
            latest_log_at: to,
            local_rows: fixtureRows,
            request: {
              latest_log_at: to,
              total_rows: fixtureRows,
              total_rows_partial: false,
              last_sync_at: to,
            },
            rum: null,
            last_tick_at: to,
            next_tick_at: null,
            cron_runs: [],
            audit_logs: [],
          },
        });
      default:
        unexpected.push(`${route.request().method()} ${path}`);
        return route.fulfill({
          status: 404,
          json: { detail: "No timezone test fixture" },
        });
    }
  });
  const params = new URLSearchParams({
    service: "fixtureService",
    start_time: from,
    end_time: to,
  });
  await page.goto(`/origin?${params}`, { waitUntil: "domcontentloaded" });
  const row = page.getByRole("row").filter({ hasText: "/fixture-origin.css" });
  await expect(row).toContainText("20", {
    timeout: 30_000,
  });
  expect(extensions).toEqual([]);
  expect(errors).toEqual([]);
  expect(unexpected).toEqual([]);
});

const NOW = "2026-11-03T11:00:00Z";
const ADVANCED = "2026-11-03T11:02:00Z";
const BASE = Date.parse("2026-11-03T10:30:00Z");
const ENTERING = Date.parse("2026-11-03T11:01:10Z");

function buildParquetBuffer(start: number, copies = 1): Buffer {
  const rows = Array.from({ length: 40 * copies }, (_, index) => {
    const i = index % 40;
    return {
      timestamp: start + i * 100,
      status: 200,
      cache: "HIT",
      resp_bytes: 1,
      host: i % 3 === 0 ? "b.example" : "a.example",
    };
  });
  return Buffer.from(parquetFixture(rows));
}

function serveParquetRange(
  route: Route,
  bytes: Buffer,
  etag = '"fixture-etag-v1"',
) {
  const ifNoneMatch = route.request().headers()["if-none-match"];
  if (ifNoneMatch && ifNoneMatch === etag) {
    return route.fulfill({
      status: 304,
      headers: { etag },
    });
  }
  const range = route.request().headers().range;
  const match = /^bytes=(\d*)-(\d*)$/.exec(range ?? "");
  const start = match?.[1]
    ? Number(match[1])
    : match?.[2]
      ? bytes.length - Number(match[2])
      : 0;
  const end = Math.min(
    bytes.length - 1,
    match?.[1] && match[2] ? Number(match[2]) : bytes.length - 1,
  );
  const head = route.request().method() === "HEAD";
  return route.fulfill({
    status: range ? 206 : 200,
    headers: {
      "content-type": "application/octet-stream",
      "accept-ranges": "bytes",
      etag,
      "content-length": String(head ? bytes.length : end - start + 1),
      ...(range
        ? { "content-range": `bytes ${start}-${end}/${bytes.length}` }
        : {}),
    },
    ...(head ? {} : { body: bytes.subarray(start, end + 1) }),
  });
}

for (const mode of ["rolling", "custom"] as const) {
  test(`cloud browser engine preserves exact ${mode} catalog across late arrival, compaction and HTTP 206 range reads`, async ({
    page,
    request,
  }) => {
    test.setTimeout(60_000);
    expect((await request.post("/__test/reset")).ok()).toBe(true);
    await page.clock.setFixedTime(new Date(NOW));
    let generation = 1;
    const base = mode === "rolling" ? BASE : Date.parse("2026-10-20T10:30:00Z");
    const enteringTime = base + ENTERING - BASE;
    const frozenFrom = "2026-10-20T10:00:00.000Z";
    const frozenTo = "2026-10-20T12:00:00.000Z";
    const body = buildParquetBuffer(base);
    const replacement = buildParquetBuffer(base, 2);
    const entering = buildParquetBuffer(enteringTime);
    const entry = (key: string, start = base, bytes = body, rows = 40) => ({
      key,
      start: new Date(start).toISOString(),
      end: new Date(start + 60_000).toISOString(),
      size: bytes.length,
      rows,
    });
    // Unknown size requires an HTTP range probe instead of a whole-file prefetch.
    const initial = { ...entry("pq/initial.parquet"), size: 0 };
    const late = entry("pq/late.parquet");
    const compact = entry("pq/replacement.parquet", base, replacement, 80);
    const tail = entry("pq/entering.parquet", enteringTime, entering);
    const service = {
      service_id: "fixtureService",
      name: "Fixture Service",
      active_log_field_ids: ["timestamp", "status", "cache", "resp_bytes", "host"],
    };
    const catalog = {
      fields: [{ id: "host", label: "Host", group: "request" }],
      groups: [],
    };
    const metadata: URLSearchParams[] = [];
    const objects = new Set<string>();
    const ranges: string[] = [];
    page.context().on("response", (response) => {
      const url = new URL(response.url());
      if (url.pathname === "/api/file" && response.request().method() === "GET" && response.ok()) {
        const key = url.searchParams.get("key")!;
        objects.add(key);
        if (key === initial.key && response.status() === 206) {
          ranges.push(response.headers()["content-range"]);
        }
      }
    });
    await page.context().route("**/api/**", (route) => {
      const url = new URL(route.request().url());
      switch (url.pathname) {
        case "/api/bootstrap":
          return route.fulfill({
            json: {
              runtime_mode: "cloud",
              user: {
                id: "catalog-user",
                display_name: "Analyst",
                role: "analyst",
              },
              services: [service],
              active_service_id: service.service_id,
              active_log_field_ids: service.active_log_field_ids,
              log_fields_catalog: catalog,
              views: [],
              build_sha: "fixture-build",
              ngwaf_configured: false,
              fastly_bots_available: true,
              settings: {
                needs_login: false,
                is_remote_analyst: true,
                mask_ips: false,
                initializing: false,
              },
              debug_state: {
                query_debug_visibility: "disabled",
                api_call_debug_visibility: "disabled",
              },
            },
          });
        case "/api/ingest/events":
          return route.fulfill({
            status: 200,
            contentType: "text/event-stream",
            body: "retry: 60000\n\n: current\n\n",
          });
        case "/api/auth/session":
          return route.fulfill({
            json: {
              user: {
                id: "catalog-user",
                display_name: "Analyst",
                role: "analyst",
              },
            },
          });
        case "/api/services":
          return route.fulfill({ json: { services: [service] } });
        case "/api/log-fields/catalog":
          return route.fulfill({ json: catalog });
        case "/api/telemetry/query":
          return route.fulfill({ json: { ok: true } });
        case "/api/log-extents":
          return route.fulfill({
            json: {
              earliest_log_at: new Date(base).toISOString(),
              latest_log_at: new Date(generation < 3 ? base + 4_000 : enteringTime + 4_000).toISOString(),
            },
          });
        case "/api/files": {
          const params = url.searchParams;
          const target = generation;
          metadata.push(params);
          const since = params.get("since_generation");
          if (since === null) {
            return route.fulfill({
              json: {
                files:
                  generation === 1
                    ? [initial]
                    : generation === 2
                      ? [initial, late]
                      : [compact, tail],
                summary_files: [],
                catalog_generation: generation,
                complete: true,
                next_cursor: null,
              },
            });
          }
          return route.fulfill({
            json: {
              base_generation: Number(since),
              catalog_generation: target,
              files: target === 3 ? [tail] : [],
              changes: [
                ...(Number(since) < 2 && target >= 2
                  ? [{ generation: 2, files: [late], replaces: [] }]
                  : []),
                ...(Number(since) < 3 && target >= 3
                  ? [
                      {
                        generation: 3,
                        files: [compact],
                        replaces: [initial.key, late.key],
                      },
                    ]
                  : []),
              ],
              summary_partitions: [
                {
                  from: new Date(
                    Math.floor(base / 86_400_000) * 86_400_000,
                  ).toISOString(),
                  to: new Date(
                    (Math.floor(base / 86_400_000) + 1) * 86_400_000,
                  ).toISOString(),
                },
              ],
              summary_files: [],
              next_cursor: null,
              complete: true,
            },
          });
        }
        case "/api/file": {
          const key = url.searchParams.get("key")!;
          if (![initial.key, late.key, compact.key, tail.key].includes(key)) {
            return route.fulfill({ status: 404, json: { detail: "Unknown object" } });
          }
          return serveParquetRange(
            route,
            key === compact.key
              ? replacement
              : key === tail.key
                ? entering
                : body,
            `"etag-${key}"`,
          );
        }
        default:
          return route.fulfill({ status: 404, json: { detail: "No fixture" } });
      }
    });
    const params = new URLSearchParams({ service: service.service_id });
    if (mode === "rolling") {
      params.set("range", "1h");
    } else {
      params.set("start_time", frozenFrom);
      params.set("end_time", frozenTo);
    }
    const assertCatalog = async (aCount: number, bCount: number, keys: string[]) => {
      for (const [host, count] of [["a.example", aCount], ["b.example", bCount]] as const) {
        const row = page.getByRole("button", { name: `Filter to ${host}`, exact: true });
        await expect(row.getByText(String(count), { exact: true })).toBeVisible({ timeout: 30_000 });
      }
      const to = mode === "custom" ? Date.parse(frozenTo) : Date.parse(generation === 3 ? ADVANCED : NOW);
      const from = mode === "custom" ? Date.parse(frozenFrom) : to - 3_600_000;
      const listing = metadata.find((query) =>
        Date.parse(query.get("from")!) === from &&
        Date.parse(query.get("to")!) === to &&
        query.get("since_generation") === (generation === 1 ? null : String(generation - 1)),
      );
      expect(listing, `Expected generation ${generation} listing for ${mode} window`).toBeDefined();
      for (const key of keys) expect(objects).toContain(key);
      metadata.length = 0;
      objects.clear();
    };
    await page.goto(`/dashboard?${params}`);
    await assertCatalog(26, 14, [initial.key]);
    expect(ranges).toContain(`bytes 0-0/${body.length}`);
    generation = 2;
    await page.reload();
    await assertCatalog(52, 28, [late.key]);
    generation = 3;
    await page.clock.setFixedTime(new Date(ADVANCED));
    await page.reload();
    await assertCatalog(78, 42, [compact.key, tail.key]);
  });
}
