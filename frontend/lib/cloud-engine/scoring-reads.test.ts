// @vitest-environment node
import { parquetWriteBuffer } from "hyparquet-writer";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { getDuckDBEngine } from "./dashboard/duckdb";
import { parquetFixture } from "./dashboard/test-fixtures";
import {
  cloudScoringPreflight,
  cloudScoringRead,
  invalidateScoringLabelsCache,
  queryCloudScoring,
  queryCloudScoringChunked,
  SCORING_CORE_COLUMNS,
  SCORING_EVENTS_COLUMNS,
  scoringRequiredAnyColumns,
  scoringScanColumns,
} from "./scoring-reads";
import { resetCloudMetadataCache } from "./metadata-cache";
import { CloudBudgetError, bindCloudReadContext, cloudReadContext } from "./range-loader";
import { useSessionRoleStore } from "@/stores/filterStore";

const settings = vi.hoisted(() => ({ ids: new Set(["edge_score"]), asked: [] as (string | undefined)[] }));
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: vi.fn(async (serviceId: string | undefined) => {
    settings.asked.push(serviceId);
    return settings.ids;
  }),
}));

const engine = getDuckDBEngine();
const end = "2026-11-02T00:00:00Z";
const at = Date.parse(end) - 1000;
const request = (route: string) => new Request(
  `http://localhost/api/services/fixture-service/scoring/${route}${route.includes("?") ? "&" : "?"}end_time=${end}`,
);

beforeEach(async () => {
  useSessionRoleStore.setState({ role: "admin" });
  await engine.reset();
  invalidateScoringLabelsCache();
  resetCloudMetadataCache();
  settings.ids = new Set(["edge_score"]);
  settings.asked = [];
});
afterEach(() => { vi.unstubAllGlobals(); invalidateScoringLabelsCache(); });

function scoringFixture(optional = false) {
  return parquetWriteBuffer({ columnData: [
    { name: "timestamp", type: "TIMESTAMP", data: [new Date(at), new Date(at - 1000), new Date(at - 2 * 86400000)] },
    { name: "edge", type: "BOOLEAN", data: [true, true, true] },
    { name: "edge_score", type: "INT32", data: [85, 15, 99] },
    { name: "edge_sid", type: "STRING", data: ["sid-a", "sid-b", "outside-range"] },
    { name: "ip", type: "STRING", data: ["192.0.2.1", "192.0.2.2", "192.0.2.3"] },
    { name: "edge_score_reason", type: "STRING", data: ["compute-unavailable,burst", "clean", "old"] },
    ...(optional ? [
      { name: "edge_score_rtt_us", type: "INT32" as const, data: [1000, 3000, 9000] },
      { name: "edge_score_exec_us", type: "INT32" as const, data: [100, 300, 900] },
      { name: "edge_score_l2", type: "INT32" as const, data: [80, 10, 95] },
      { name: "edge_cookie_compliance", type: "STRING" as const, data: ["ok", "missing", "old"] },
    ] : []),
  ] });
}

describe("Cloud scoring reads", () => {
  it("passes native scoring control-plane routes through to Compute while scanning Parquet locally", async () => {
    expect(await cloudScoringRead(request("config"))).toBeNull();
    expect(await cloudScoringRead(request("status"))).toBeNull();
    expect(await cloudScoringRead(request("labels"))).toBeNull();
    await engine.syncWindow([{ key: "scored", bytes: scoringFixture() }]);
    const preview = await queryCloudScoring(request("threshold-preview?threshold=50"), "threshold-preview");
    expect(preview).toMatchObject({
      threshold: 50,
      since_hours: 24,
      total_scored_sessions: 2,
      flagged: { total: 1, good: 0, bad: 0, unlabeled: 1 },
      passed: { good: 0, bad: 0, unlabeled: 1 },
      precision: null,
      recall: null,
    });
    const zeroThresh = await queryCloudScoring(request("threshold-preview?threshold=0"), "threshold-preview");
    expect(zeroThresh).toMatchObject({ threshold: 0, total_scored_sessions: 2, flagged: { total: 2 } });
    const defaultThresh = await queryCloudScoring(request("threshold-preview"), "threshold-preview");
    expect(defaultThresh).toMatchObject({ threshold: 75 });
  });

  it("reports scoring off with valid empty OpenAPI shapes when edge_score is off", async () => {
    settings.ids = new Set(["status"]);
    await engine.syncWindow([{ key: "scored", bytes: scoringFixture() }]);
    expect(await queryCloudScoring(request("analytics"), "analytics")).toMatchObject({
      supported: false,
      available: false,
      reason: "scoring_fields_not_present",
      top_flagged: { rows: [] },
      score_distribution: { rows: [] },
      compliance_breakdown: { rows: [] },
      latency_timeseries: { rows: [], has_latency: false },
      evaluation: { min_per_class: 3, has_min_samples: false },
      evaluation_per_reason: { buckets: [], min_per_class: 3, has_min_samples_overall: false },
    });
    expect(await queryCloudScoring(request("curves"), "curves")).toMatchObject({
      supported: false,
      available: false,
      reason: "scoring_fields_not_present",
      roc: [],
      pr: [],
      min_per_class: 3,
      has_min_samples: false,
    });
    expect(settings.asked).toEqual(["fixture-service", "fixture-service"]);
  });

  it("returns valid empty OpenAPI shapes when scoring is enabled with no scored rows yet", async () => {
    await engine.syncWindow([{ key: "unscored", bytes: parquetFixture([
      { timestamp: at, status: 200, cache: "HIT", resp_bytes: 100 },
    ]) }]);
    expect(await queryCloudScoring(request("analytics"), "analytics")).toMatchObject({
      supported: true,
      available: false,
      reason: "no_scored_rows",
      top_flagged: { rows: [] },
      score_distribution: { rows: [] },
      evaluation_per_reason: { buckets: [], min_per_class: 3 },
    });
  });

  it("reports missing reason fields and an empty window without inventing score measurements", async () => {
    await engine.syncWindow([{ key: "scored", bytes: parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(at)] },
      { name: "edge", type: "BOOLEAN", data: [true] },
      { name: "edge_score", type: "INT32", data: [0] },
    ] }) }]);
    expect(await queryCloudScoring(request("health"), "health")).toMatchObject({
      scored_rows: 1, avg_score: 0, scorer_errors: null, fail_open_breakdown: null,
    });
    const later = new Request("http://localhost/api/services/fixture-service/scoring/health?end_time=2026-11-05T00:00:00Z");
    expect(await queryCloudScoring(later, "health")).toMatchObject({
      scored_rows: 0, avg_score: null, p50_score: null, p95_score: null, max_score: null,
      fire_rate_pct: null, scorer_errors: null, fail_open_breakdown: null,
    });
  });

  it("computes score buckets, health, ranked requests and bounded session events from actual Parquet", async () => {
    await engine.syncWindow([{ key: "scored", bytes: scoringFixture() }]);
    const result = await queryCloudScoring(request("analytics"), "analytics");
    expect(result).toMatchObject({
      available: true,
      top_flagged: { rows: [{ edge_sid: "sid-a", edge_score: 85 }, { edge_sid: "sid-b", edge_score: 15 }] },
      score_distribution: { rows: [{ bucket: "0-25", count: 1 }, { bucket: "75-100", count: 1 }] },
      health: { total_edge_rows: 2, scored_rows: 2, distinct_sids: 2, avg_score: 50,
        scorer_errors: 1, fail_open_rate_pct: 50, matrix_staleness: null },
      compliance_breakdown: { available: false, reason: "cookie_compliance_not_recorded" },
      latency_timeseries: { available: false, reason: "scorer_latency_not_recorded" },
    });
    const events = await queryCloudScoring(request("sessions/sid-a/events?since_days=1"), "sessions/sid-a/events");
    expect(events).toMatchObject({ sid: "sid-a", event_count: 1, events: [{ edge_score: 85 }] });
    const escaped = await queryCloudScoring(request("sessions/sid-a%27%20OR%201%3D1--/events?since_days=1"), "sessions/sid-a%27%20OR%201%3D1--/events");
    expect(escaped).toMatchObject({ event_count: 0 });
    const maskedRequest = new Request(request("top-flagged"), { headers: { "x-mask-ips": "1" } });
    expect(await queryCloudScoring(maskedRequest, "top-flagged")).toMatchObject({
      rows: [{ ip: "192.0.2.xxx" }, { ip: "192.0.2.xxx" }],
    });
    const blockedEvents = await cloudScoringRead(
      new Request(request("sessions/sid-a/events?since_days=1"), { headers: { "x-mask-ips": "1" } }),
    );
    expect(blockedEvents?.status).toBe(403);
    expect(await blockedEvents?.json()).toMatchObject({
      detail: { error: "pii_policy_violation", field: "sid" },
    });
  });

  it("uses recorded optional compliance, L2 and latency columns instead of placeholders", async () => {
    const lease = engine.lease([
      { id: "edge_score_rtt_us", type: "number" },
      { id: "edge_score_exec_us", type: "number" },
      { id: "edge_score_l2", type: "number" },
      { id: "edge_cookie_compliance", type: "string" },
    ]);
    try {
      await lease.ingestFile("optional", "optional", scoringFixture(true));
    } finally { lease.release(); }
    expect(await queryCloudScoring(request("analytics"), "analytics")).toMatchObject({
      compliance_breakdown: { rows: [{ compliance: "missing", count: 1 }, { compliance: "ok", count: 1 }] },
      latency_timeseries: { rows: [{ rtt_p50_us: 2000, rtt_p95_us: 2900, exec_p50_us: 200 }] },
      health: { latency: { available: true, rtt_p50_us: 2000 },
        matrix_staleness: { l2_evaluated: 2, l2_high_count: 1, l2_high_pct: 50, is_stale: false } },
    });
  });

  it("projects unified 11-column scoring core columns and requiredAnyColumns across overview routes", () => {
    for (const route of [
      "analytics", "top-flagged", "health", "score-distribution",
      "compliance-breakdown", "latency-timeseries", "threshold-preview",
      "evaluation", "evaluation/per-reason", "curves",
    ]) {
      const cols = scoringScanColumns(route);
      for (const heavy of ["url", "ua", "ip", "status", "country"]) {
        expect(cols, `${route} should not project ${heavy}`).not.toContain(heavy);
      }
      expect(cols, `${route} should project edge_score`).toContain("edge_score");
      expect(cols).toEqual([...SCORING_CORE_COLUMNS]);
      expect(cols).toHaveLength(11);
      expect(scoringRequiredAnyColumns(route)).toEqual(["edge_score"]);
    }

    const eventCols = scoringScanColumns("sessions/sid-a/events");
    expect(eventCols).toEqual([...SCORING_EVENTS_COLUMNS]);
    expect(eventCols).toHaveLength(10);
    expect(eventCols).toContain("url");
    expect(eventCols).toContain("status");
    for (const unused of ["ua", "ip", "country", "edge_score_rtt_us", "edge_score_exec_us"]) {
      expect(eventCols, `events should not project ${unused}`).not.toContain(unused);
    }
    expect(scoringRequiredAnyColumns("sessions/sid-a/events")).toEqual(["edge_score", "edge_sid"]);
    expect(scoringRequiredAnyColumns("config")).toEqual([]);
    expect(scoringRequiredAnyColumns()).toEqual([]);
  });

  it("enriches top-flagged rows via a bounded pass-2 range load and skips pass-2 when no scored rows match", async () => {
    const narrowBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(at), new Date(at - 1000)] },
      { name: "edge", type: "BOOLEAN", data: [true, true] },
      { name: "edge_score", type: "INT32", data: [85, 15] },
      { name: "edge_sid", type: "STRING", data: ["sid-a", "sid-b"] },
      { name: "edge_score_reason", type: "STRING", data: ["burst", "clean"] },
    ] });
    const fullBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(at), new Date(at - 1000)] },
      { name: "edge_score", type: "INT32", data: [85, 15] },
      { name: "edge_sid", type: "STRING", data: ["sid-a", "sid-b"] },
      { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.2"] },
      { name: "ua", type: "STRING", data: ["BotUA/1.0", "Mozilla/5.0"] },
      { name: "url", type: "STRING", data: ["/login", "/home"] },
      { name: "status", type: "INT32", data: [403, 200] },
      { name: "country", type: "STRING", data: ["US", "GB"] },
    ] });

    await engine.syncWindow([{ key: "narrow", bytes: narrowBytes }]);
    const loads: { fromMs: number; toMs: number; columns: readonly string[] | null; filters?: unknown }[] = [];
    const loadRange = vi.fn(async (fromMs: number, toMs: number, columns: readonly string[] | null, filters?: unknown) => {
      loads.push({ fromMs, toMs, columns, filters });
      await engine.syncWindow([{ key: "enrich", bytes: fullBytes }]);
      await engine.retainFiles({ request: ["enrich"], vitals: [], errors: [] });
      return {
        runSql: (sql: string) => engine.executeSql<Record<string, unknown>>(sql),
        presentColumns: () => engine.getPresentColumns(),
      };
    });

    const result = await queryCloudScoring(request("analytics"), "analytics", { loadRange });
    expect(loadRange).toHaveBeenCalledTimes(1);
    expect(loads[0].fromMs).toBe(at - 1000);
    expect(loads[0].toMs).toBe(at + 2);
    expect(loads[0].columns).toEqual(expect.arrayContaining(["ip", "ua", "url", "status", "country"]));
    expect(loads[0].filters).toEqual([
      { field: "ts_ms", mode: "include", values: [String(at - 1000), String(at)] },
    ]);
    expect(result).toMatchObject({
      available: true,
      top_flagged: {
        rows: [
          { edge_sid: "sid-a", edge_score: 85, ip: "198.51.100.1", ua: "BotUA/1.0", url: "/login", status: 403, country: "US" },
          { edge_sid: "sid-b", edge_score: 15, ip: "198.51.100.2", ua: "Mozilla/5.0", url: "/home", status: 200, country: "GB" },
        ],
      },
    });

    await engine.reset();
    await engine.syncWindow([{ key: "narrow", bytes: narrowBytes }]);
    loads.length = 0;
    loadRange.mockClear();
    const masked = await queryCloudScoring(
      new Request(request("top-flagged"), { headers: { "x-mask-ips": "1" } }),
      "top-flagged",
      { loadRange },
    );
    expect(loads[0].columns).not.toContain("ip");
    expect(masked).toMatchObject({
      rows: [
        { edge_sid: "[redacted]", ip: "[redacted]", url: "/login" },
        { edge_sid: "[redacted]", ip: "[redacted]", url: "/home" },
      ],
    });

    const emptyScored = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(at)] },
      { name: "edge", type: "BOOLEAN", data: [true] },
      { name: "edge_score", type: "INT32", data: [null] },
    ] });
    await engine.reset();
    await engine.syncWindow([{ key: "empty-scored", bytes: emptyScored }]);
    loadRange.mockClear();
    const emptyRes = await queryCloudScoring(request("analytics"), "analytics", { loadRange });
    expect(loadRange).not.toHaveBeenCalled();
    expect(emptyRes).toMatchObject({ available: true, top_flagged: { rows: [] } });

    await engine.reset();
    await engine.syncWindow([{ key: "narrow", bytes: narrowBytes }]);
    const budgetFail = vi.fn(async () => {
      throw new CloudBudgetError("over", { unit: "bytes", needed: 80 * 1024 * 1024, limit: 64 * 1024 * 1024 });
    });
    const degraded = await queryCloudScoring(request("analytics"), "analytics", { loadRange: budgetFail });
    expect(degraded).toMatchObject({
      available: true,
      top_flagged: {
        rows: [
          { edge_sid: "sid-a", edge_score: 85, ip: null, ua: null, url: null, status: null, country: null },
          { edge_sid: "sid-b", edge_score: 15, ip: null, ua: null, url: null, status: null, country: null },
        ],
      },
    });
  });

  it("clusters pass-2 enrichment loads by 15-minute gaps so sparse top-flagged hits do not scan intervening hours", async () => {
    const tOld1 = at - 6 * 3_600_000;
    const tOld2 = tOld1 + 5 * 60_000;
    const tNew = at;
    const narrowBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(tOld1), new Date(tOld2), new Date(tNew)] },
      { name: "edge", type: "BOOLEAN", data: [true, true, true] },
      { name: "edge_score", type: "INT32", data: [90, 80, 95] },
      { name: "edge_sid", type: "STRING", data: ["sid-old-1", "sid-old-2", "sid-new"] },
      { name: "edge_score_reason", type: "STRING", data: ["r1", "r2", "r3"] },
    ] });
    const fullBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(tOld1), new Date(tOld2), new Date(tNew)] },
      { name: "edge_score", type: "INT32", data: [90, 80, 95] },
      { name: "edge_sid", type: "STRING", data: ["sid-old-1", "sid-old-2", "sid-new"] },
      { name: "ip", type: "STRING", data: ["198.51.100.10", "198.51.100.11", "198.51.100.12"] },
      { name: "ua", type: "STRING", data: ["UA1", "UA2", "UA3"] },
      { name: "url", type: "STRING", data: ["/1", "/2", "/3"] },
      { name: "status", type: "INT32", data: [403, 403, 429] },
      { name: "country", type: "STRING", data: ["US", "CA", "DE"] },
    ] });

    await engine.syncWindow([{ key: "narrow-clusters", bytes: narrowBytes }]);
    const loads: { fromMs: number; toMs: number }[] = [];
    const loadRange = vi.fn(async (fromMs: number, toMs: number) => {
      loads.push({ fromMs, toMs });
      await engine.syncWindow([{ key: `enrich-${loads.length}`, bytes: fullBytes }]);
      await engine.retainFiles({ request: [`enrich-${loads.length}`], vitals: [], errors: [] });
      return {
        runSql: (sql: string) => engine.executeSql<Record<string, unknown>>(sql),
        presentColumns: () => engine.getPresentColumns(),
      };
    });

    const result = await queryCloudScoring(request("top-flagged"), "top-flagged", { loadRange });
    expect(loads).toEqual([
      { fromMs: tOld1, toMs: tOld2 + 2 },
      { fromMs: tNew, toMs: tNew + 2 },
    ]);
    expect(result).toMatchObject({
      rows: [
        { edge_sid: "sid-new", edge_score: 95, ip: "198.51.100.12", url: "/3", status: 429, country: "DE" },
        { edge_sid: "sid-old-1", edge_score: 90, ip: "198.51.100.10", url: "/1", status: 403, country: "US" },
        { edge_sid: "sid-old-2", edge_score: 80, ip: "198.51.100.11", url: "/2", status: 403, country: "CA" },
      ],
    });
  });

  it("keeps pass-2 clusters within 15-minute spans so hits 45 minutes apart do not coalesce, while tight hits batch and split on budget errors", async () => {
    const hourBase = Date.parse("2026-11-01T10:00:00Z");
    const t1 = hourBase + 1 * 60_000;
    const t1b = hourBase + 10 * 60_000;
    const t2 = hourBase + 19 * 60_000;
    const tMidUnselected = hourBase + 30 * 60_000;
    const t3 = hourBase + 46 * 60_000;
    const tOther = hourBase + 4 * 3_600_000 + 5 * 60_000;
    const narrowBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(t1), new Date(t1b), new Date(t2), new Date(t2), new Date(t3), new Date(tOther)] },
      { name: "edge", type: "BOOLEAN", data: [true, true, true, true, true, true] },
      { name: "edge_score", type: "INT32", data: [91, 90, 88, 88, 84, 96] },
      { name: "edge_sid", type: "STRING", data: ["s1", "s1b", "s2", "s2", "s3", "s4"] },
      { name: "edge_score_reason", type: "STRING", data: ["r1", "r1b", "r2a", "r2b", "r3", "r4"] },
    ] });
    const fullBytes = parquetWriteBuffer({ columnData: [
      { name: "timestamp", type: "TIMESTAMP", data: [new Date(t1), new Date(t1b), new Date(t2), new Date(t2), new Date(tMidUnselected), new Date(t3), new Date(tOther)] },
      { name: "edge_score", type: "INT32", data: [91, 90, 88, 88, 77, 84, 96] },
      { name: "edge_sid", type: "STRING", data: ["s1", "s1b", "s2", "s2", "s-mid", "s3", "s4"] },
      { name: "ip", type: "STRING", data: ["198.51.100.1", "198.51.100.5", "198.51.100.2", "198.51.100.2", "198.51.100.99", "198.51.100.3", "198.51.100.4"] },
      { name: "ua", type: "STRING", data: ["UA1", "UA1b", "UA2a", "UA2b", "UA-mid", "UA3", "UA4"] },
      { name: "url", type: "STRING", data: ["/a", "/a2", "/b1", "/b2", "/mid", "/c", "/d"] },
      { name: "status", type: "INT32", data: [403, 403, 403, 429, 200, 500, 401] },
      { name: "country", type: "STRING", data: ["US", "FR", "CA", "CA", "ZZ", "DE", "GB"] },
    ] });

    await engine.syncWindow([{ key: "narrow-same-hour", bytes: narrowBytes }]);
    const loads: { fromMs: number; toMs: number }[] = [];
    const loadRange = vi.fn(async (fromMs: number, toMs: number) => {
      loads.push({ fromMs, toMs });
      await engine.syncWindow([{ key: `enrich-h-${loads.length}`, bytes: fullBytes }]);
      await engine.retainFiles({ request: [`enrich-h-${loads.length}`], vitals: [], errors: [] });
      return {
        runSql: (sql: string) => engine.executeSql<Record<string, unknown>>(sql),
        presentColumns: () => engine.getPresentColumns(),
      };
    });

    const result = await queryCloudScoring(request("top-flagged"), "top-flagged", { loadRange }) as {
      rows: Record<string, unknown>[];
      enrichment_partial?: boolean;
    };
    expect(loads).toEqual([
      { fromMs: t1, toMs: t1b + 2 },
      { fromMs: t2, toMs: t2 + 2 },
      { fromMs: t3, toMs: t3 + 2 },
      { fromMs: tOther, toMs: tOther + 2 },
    ]);
    expect(result.rows.map((r) => [r.edge_sid, r.edge_score])).toEqual([
      ["s4", 96], ["s1", 91], ["s1b", 90], ["s2", 88], ["s2", 88], ["s3", 84],
    ]);
    expect(result.rows[0]).toMatchObject({ ip: "198.51.100.4", ua: "UA4", url: "/d", status: 401, country: "GB" });
    expect(result.rows[1]).toMatchObject({ ip: "198.51.100.1", ua: "UA1", url: "/a", status: 403, country: "US" });
    expect(result.rows[2]).toMatchObject({ ip: "198.51.100.5", ua: "UA1b", url: "/a2", status: 403, country: "FR" });
    expect(
      result.rows.slice(3, 5).map((r) => ({ ip: r.ip, ua: r.ua, url: r.url, status: r.status, country: r.country }))
        .sort((a, b) => String(a.url).localeCompare(String(b.url))),
    ).toEqual([
      { ip: "198.51.100.2", ua: "UA2a", url: "/b1", status: 403, country: "CA" },
      { ip: "198.51.100.2", ua: "UA2b", url: "/b2", status: 429, country: "CA" },
    ]);
    expect(result.rows[5]).toMatchObject({ ip: "198.51.100.3", ua: "UA3", url: "/c", status: 500, country: "DE" });
    expect(result).not.toHaveProperty("enrichment_partial");

    // When a tight cluster exceeds budget, binary split retries both halves cleanly.
    await engine.reset();
    await engine.syncWindow([{ key: "narrow-same-hour", bytes: narrowBytes }]);
    const splitLoads: { fromMs: number; toMs: number; filters?: unknown }[] = [];
    const splitLoadRange = vi.fn(async (fromMs: number, toMs: number, _cols: readonly string[] | null, filters?: unknown) => {
      splitLoads.push({ fromMs, toMs, filters });
      if (fromMs === t1 && toMs === t1b + 2) {
        throw new CloudBudgetError("over", { unit: "bytes", needed: 80 * 1024 * 1024, limit: 64 * 1024 * 1024 });
      }
      await engine.syncWindow([{ key: `enrich-s-${splitLoads.length}`, bytes: fullBytes }]);
      await engine.retainFiles({ request: [`enrich-s-${splitLoads.length}`], vitals: [], errors: [] });
      return {
        runSql: (sql: string) => engine.executeSql<Record<string, unknown>>(sql),
        presentColumns: () => engine.getPresentColumns(),
      };
    });
    const splitResult = await queryCloudScoring(request("top-flagged"), "top-flagged", { loadRange: splitLoadRange }) as {
      rows: Record<string, unknown>[];
      enrichment_partial?: boolean;
    };
    expect(splitLoads).toEqual([
      { fromMs: t1, toMs: t1b + 2, filters: [{ field: "ts_ms", mode: "include", values: [String(t1), String(t1b)] }] },
      { fromMs: t1, toMs: t1 + 2, filters: [{ field: "ts_ms", mode: "include", values: [String(t1)] }] },
      { fromMs: t1b, toMs: t1b + 2, filters: [{ field: "ts_ms", mode: "include", values: [String(t1b)] }] },
      { fromMs: t2, toMs: t2 + 2, filters: [{ field: "ts_ms", mode: "include", values: [String(t2)] }] },
      { fromMs: t3, toMs: t3 + 2, filters: [{ field: "ts_ms", mode: "include", values: [String(t3)] }] },
      { fromMs: tOther, toMs: tOther + 2, filters: [{ field: "ts_ms", mode: "include", values: [String(tOther)] }] },
    ]);
    expect(splitResult).not.toHaveProperty("enrichment_partial");
    expect(splitResult.rows.map((r) => [r.edge_sid, r.edge_score])).toEqual([
      ["s4", 96], ["s1", 91], ["s1b", 90], ["s2", 88], ["s2", 88], ["s3", 84],
    ]);
    expect(splitResult.rows.map((r) => r.url).sort()).toEqual(["/a", "/a2", "/b1", "/b2", "/c", "/d"]);
  });

  it("includes evaluation, evaluation_per_reason buckets, curves, and labeled threshold-preview", async () => {
    const labeledBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 6 }, (_, i) => new Date(at - i * 1000)) },
        { name: "edge", type: "BOOLEAN", data: [true, true, true, true, true, true] },
        { name: "edge_score", type: "INT32", data: [10, 20, 30, 80, 90, 95] },
        { name: "edge_sid", type: "STRING", data: ["g1", "g2", "g3", "b1", "b2", "b3"] },
        {
          name: "edge_score_reason",
          type: "STRING",
          data: [
            "cookie-missing",
            "cookie-missing",
            "cookie-missing",
            "cookie-missing,impossibly-fast",
            "cookie-missing",
            "cookie-missing",
          ],
        },
      ],
    });
    await engine.syncWindow([{ key: "labeled", bytes: labeledBytes }]);
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json({
          labels: [
            { sid: "g1", label: "good" },
            { sid: "g2", label: "good" },
            { sid: "g3", label: "good" },
            { sid: "b1", label: "bad" },
            { sid: "b2", label: "bad" },
            { sid: "b3", label: "bad" },
          ],
        }),
      ),
    );
    const result = await queryCloudScoring(request("analytics"), "analytics");
    expect(result).toMatchObject({
      available: true,
      evaluation: { n_good: 3, n_bad: 3, min_per_class: 3, has_min_samples: true, auc: 1, passed: true },
      evaluation_per_reason: {
        n_good: 3,
        n_bad: 3,
        min_per_class: 3,
        has_min_samples_overall: true,
      },
    });
    const perReason = await queryCloudScoring(request("evaluation/per-reason"), "evaluation/per-reason") as {
      buckets: Array<{ reason: string; n_good: number; n_bad: number; has_min_samples: boolean; auc?: number }>;
      has_min_samples_overall: boolean;
    };
    expect(perReason.has_min_samples_overall).toBe(true);
    const cookieMissing = perReason.buckets.find((b) => b.reason === "cookie-missing");
    expect(cookieMissing).toMatchObject({ n_good: 3, n_bad: 3, has_min_samples: true, auc: 1 });

    const curves = await queryCloudScoring(request("curves"), "curves") as {
      has_min_samples: boolean;
      min_per_class: number;
      auc: number;
      average_precision: number;
      roc: unknown[];
      pr: unknown[];
    };
    expect(curves).toMatchObject({ has_min_samples: true, min_per_class: 3, auc: 1, average_precision: 1 });
    expect(curves.roc).toHaveLength(101);
    expect(curves.pr).toHaveLength(101);

    const preview = await queryCloudScoring(request("threshold-preview?threshold=75"), "threshold-preview");
    expect(preview).toMatchObject({
      threshold: 75,
      total_scored_sessions: 6,
      flagged: { total: 3, good: 0, bad: 3, unlabeled: 0 },
      passed: { good: 3, bad: 0, unlabeled: 0 },
      precision: 1,
      recall: 1,
    });
  });

  it("handles over 200k unique edge_sid rows without exceeding the browser aggregate budget", async () => {
    const count = 205_000;
    const timestamps = Array.from({ length: count }, () => new Date(at));
    const edges = Array.from({ length: count }, () => true);
    const scores = Array.from({ length: count }, (_, i) => i % 100);
    const sids = Array.from({ length: count }, (_, i) => `sid-${i}`);
    const reasons = Array.from({ length: count }, () => "clean");
    const largeBytes = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: timestamps },
        { name: "edge", type: "BOOLEAN", data: edges },
        { name: "edge_score", type: "INT32", data: scores },
        { name: "edge_sid", type: "STRING", data: sids },
        { name: "edge_score_reason", type: "STRING", data: reasons },
      ],
    });
    await engine.syncWindow([{ key: "large-scored", bytes: largeBytes }]);

    // Browser DuckDB-WASM aborts any query returning >200k rows (duckdb.ts:667).
    const boundedContext = (req: Request) => {
      const inner = cloudReadContext(req);
      return {
        ...inner,
        executeSql: async <T = Record<string, unknown>>(
          sql: string,
          params?: readonly unknown[],
          signal?: AbortSignal,
        ): Promise<T[]> => {
          const rows = await inner.executeSql<T>(sql, params, signal);
          if (rows.length > 200_000) {
            throw new Error(
              "The selective query exceeds the browser aggregate budget; choose a shorter range or add a filter.",
            );
          }
          return rows;
        },
      };
    };

    const reqAnalytics = request("analytics");
    bindCloudReadContext(reqAnalytics, boundedContext(reqAnalytics));
    const analytics = await queryCloudScoringChunked(
      reqAnalytics,
      "analytics",
      async (onChunk) => {
        await onChunk(cloudReadContext(reqAnalytics));
      },
    ) as {
      available: boolean;
      _approx?: boolean;
      _approx_note?: string;
      health: {
        total_edge_rows: number;
        scored_rows: number;
        distinct_sids: number;
        _approx?: boolean;
        _approx_note?: string;
        distinct_sids_estimated?: boolean;
      };
    };
    expect(analytics.available).toBe(true);
    expect(analytics._approx).toBe(true);
    expect(analytics._approx_note).toMatch(/HyperLogLog.*TDigest/);
    expect(analytics.health._approx).toBe(true);
    expect(analytics.health.distinct_sids_estimated).toBe(true);
    expect(analytics.health.total_edge_rows).toBe(count);
    expect(analytics.health.scored_rows).toBe(count);
    expect(Math.abs(analytics.health.distinct_sids - count)).toBeLessThanOrEqual(count * 0.03);

    const reqUnchunkedPreview = request("threshold-preview?threshold=50");
    bindCloudReadContext(reqUnchunkedPreview, boundedContext(reqUnchunkedPreview));
    const preview = await queryCloudScoring(
      reqUnchunkedPreview,
      "threshold-preview",
    ) as { total_scored_sessions: number; flagged: { total: number }; _approx?: boolean };
    expect(preview._approx).toBeUndefined();
    expect(preview.total_scored_sessions).toBe(count);
    expect(preview.flagged.total).toBe(102_500);

    const reqPreview = request("threshold-preview?threshold=50");
    bindCloudReadContext(reqPreview, boundedContext(reqPreview));
    const previewChunked = await queryCloudScoringChunked(
      reqPreview,
      "threshold-preview",
      async (onChunk) => {
        await onChunk(cloudReadContext(reqPreview));
      },
    ) as {
      total_scored_sessions: number;
      flagged: { total: number };
      _approx?: boolean;
      _approx_note?: string;
      total_scored_sessions_estimated?: boolean;
    };
    expect(previewChunked._approx).toBe(true);
    expect(previewChunked._approx_note).toMatch(/HyperLogLog/);
    expect(previewChunked.total_scored_sessions_estimated).toBe(true);
    expect(Math.abs(previewChunked.total_scored_sessions - count)).toBeLessThanOrEqual(count * 0.03);
    expect(Math.abs(previewChunked.flagged.total - 102_500)).toBeLessThanOrEqual(102_500 * 0.03);

    const reqLat = request("latency-timeseries");
    const latChunked = await queryCloudScoringChunked(
      reqLat,
      "latency-timeseries",
      async (onChunk) => {
        await onChunk({
          getPresentColumns: async () => new Set(["timestamp", "edge", "edge_score", "edge_score_rtt_us"]),
          executeSql: async (sql: string) =>
            sql.includes("QUANTILE_CONT")
              ? [{ hour: "2026-11-01T23:00:00Z", scored_count: 2, fail_open_count: 0, total_count: 2, rtt_n: 2, rtt_min_v: 1000, rtt_qs: [1000, 1200, 1500, 1800, 1900, 2000, 2000], rtt_max_v: 2000, exec_n: 0 }]
              : [],
        } as never);
      },
    ) as { _approx?: boolean; _approx_note?: string };
    expect(latChunked._approx).toBe(true);
    expect(latChunked._approx_note).toMatch(/TDigest/);
  });

  it("deduplicates concurrent and repeated /scoring/labels fetches and isolates caller aborts", async () => {
    let labelCalls = 0;
    let releaseFetch!: (resp: Response) => void;
    const deferred = new Promise<Response>((resolve) => {
      releaseFetch = resolve;
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        if (url.includes("/scoring/labels")) {
          labelCalls += 1;
          return deferred;
        }
        return Response.json({}, { status: 404 });
      }),
    );

    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = cloudScoringPreflight(new Request(request("curves"), { signal: ac1.signal }));
    const p2 = cloudScoringPreflight(new Request(request("evaluation"), { signal: ac2.signal }));
    await Promise.resolve();
    ac1.abort(new DOMException("cancelled", "AbortError"));
    await expect(p1).rejects.toMatchObject({ name: "AbortError" });

    releaseFetch(
      Response.json({
        labels: [
          { sid: "s1", label: "good" },
          { sid: "s2", label: "bad" },
        ],
      }),
    );
    const res2 = await p2;
    expect(res2?.status).toBe(200);
    expect(await res2?.json()).toMatchObject({ n_good: 1, n_bad: 1, has_min_samples: false });

    const res3 = await cloudScoringPreflight(request("evaluation/per-reason"));
    expect(res3?.status).toBe(200);
    expect(await res3?.json()).toMatchObject({ n_good: 1, n_bad: 1, has_min_samples_overall: false });
    expect(labelCalls).toBe(1);

    invalidateScoringLabelsCache("fixture-service");
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        if (url.includes("/scoring/labels")) {
          labelCalls += 1;
          return Response.json({ labels: [{ sid: "s1", label: "good" }] });
        }
        return Response.json({}, { status: 404 });
      }),
    );
    const res4 = await cloudScoringPreflight(request("evaluation"));
    expect(await res4?.json()).toMatchObject({ n_good: 1, n_bad: 0 });
    expect(labelCalls).toBe(2);

    resetCloudMetadataCache();
    const res5 = await cloudScoringPreflight(request("evaluation"));
    expect(await res5?.json()).toMatchObject({ n_good: 1, n_bad: 0 });
    expect(labelCalls).toBe(3);

    invalidateScoringLabelsCache("fixture-service");
    let failedOnce = false;
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        labelCalls += 1;
        if (!failedOnce) {
          failedOnce = true;
          return Response.json({}, { status: 500 });
        }
        return Response.json({ labels: [{ sid: "s9", label: "bad" }] });
      }),
    );
    const failedRes = await cloudScoringPreflight(request("evaluation"));
    expect(await failedRes?.json()).toMatchObject({ n_good: 0, n_bad: 0 });
    const recoveredRes = await cloudScoringPreflight(request("evaluation"));
    expect(await recoveredRes?.json()).toMatchObject({ n_good: 0, n_bad: 1 });
    expect(labelCalls).toBe(5);
  });

  it("does not repopulate labels cache with an in-flight read invalidated before completion", async () => {
    let labelCalls = 0;
    let releaseFirst!: (resp: Response) => void;
    const first = new Promise<Response>((resolve) => {
      releaseFirst = resolve;
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        labelCalls += 1;
        if (labelCalls === 1) return first;
        return Response.json({ labels: [{ sid: "fresh", label: "bad" }] });
      }),
    );

    const inflight = cloudScoringPreflight(request("evaluation"));
    await Promise.resolve();
    invalidateScoringLabelsCache("fixture-service");
    releaseFirst(Response.json({ labels: [{ sid: "stale", label: "good" }] }));
    await inflight;

    const after = await cloudScoringPreflight(request("evaluation"));
    expect(await after?.json()).toMatchObject({ n_good: 0, n_bad: 1 });
    expect(labelCalls).toBe(2);
  });
});
