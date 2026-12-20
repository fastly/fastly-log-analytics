// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ManifestFile } from "./dashboard/manifest";
import { clearRollupQueryCache, decodeRollup, mergeRollups, type PrefetchedRollupManifest, type RollupResult } from "./dashboard/rollup-query";
import { browserSource } from "./dashboard/sources";
import {
  FIXTURE_START,
  SUMMARY_FIXTURE_BUFFERS,
  fixtureFiles,
  fixturePage,
  loadSummaryFixtures,
  type SummaryFixture,
} from "./dashboard/summary-fixtures";
import { fixtureSource } from "./dashboard/test-fixtures";
import { INSIGHTS_RESIDUAL } from "./insights-residual";
import { insightsBaselineRollup, rollupInsightsBaseline } from "./insights-rollup";
import { networkFromRollup } from "./network-rollup";
import { originFromRollup } from "./origin-rollup";
import { performanceFromRollup } from "./performance-rollup";
import { answerFromRollup } from "./rollup-answer";
import { SECURITY_ROLLUP_SECTIONS } from "./rollup-sections";
import { securityFromRollup } from "./security-rollup";
import { INSIGHT_DEFINITIONS } from "./insights";

vi.mock("./dashboard/sources", async (importOriginal) => ({
  ...await importOriginal<typeof import("./dashboard/sources")>(),
  browserSource: vi.fn(),
}));

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const ORIGIN = loadSummaryFixtures("origin-summaries");
const range = { start_time: new Date(T0).toISOString(), end_time: new Date(T1).toISOString() };
const health = { ...range, sections: ["summary", "leaderboard", "metro_leaderboard", "heatmap", "buckets"],
  bucket_seconds: 900, top_n: 30 };
const origin = { ...range, bucket_minutes: 60, timeseries_metric: "ttfb", timeseries_percentile: "p95",
  ip_health_limit: 30, sections: ["ip_health", "timeseries"] };
const performance = { ...range, sections: ["ttl_dist", "waterfall"] };
const security = { ...range, bucket_seconds: 3600, sections: [...SECURITY_ROLLUP_SECTIONS] };
const insights = {
  service_id: "example", window_size_hrs: 1, baseline_hours: 1, clamp_end: range.end_time,
  enabled_log_fields: [...new Set(INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields))],
};

const source = (
  buffers: Record<string, ArrayBuffer> = SUMMARY_FIXTURE_BUFFERS,
  files: (kind: SummaryFixture["kind"]) => ManifestFile[] = (kind) => fixtureFiles(kind),
) => fixtureSource([fixturePage(files("raw"))], buffers, { json: [], files: [] }, [fixturePage(files("window"))]);
const originSource = () => source(ORIGIN.buffers, (kind) => ORIGIN.files(kind));

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("answerFromRollup", () => {
  it.each([
    ["/api/network-health", health, source, networkFromRollup],
    ["/api/network-health", { ...range, sections: ["buckets", "cities", "map_buckets"], map_asn: "all", bucket_seconds: 3600 },
      source, networkFromRollup],
    ["/api/network-quality", { ...range, region_country: "US" }, source, networkFromRollup],
    ["/api/network/bundle", { ...health, sections: ["summary", "pop_health"] }, source, networkFromRollup],
    ["/api/origin/aggregates", origin, originSource, originFromRollup],
    ["/api/performance/aggregates", performance, source, performanceFromRollup],
    ["/api/security/aggregates", security, source, securityFromRollup],
    ["/api/security/threat-intel", range, source, securityFromRollup],
  ] as const)("answers %s as the section reader does, unchanged by structured cloning", async (path, params, make, direct) => {
    const answer = await answerFromRollup(path, params, make());
    expect(answer).not.toBeNull();
    expect(answer).toStrictEqual(await direct(path, params as never, make()));
    expect(structuredClone(answer)).toStrictEqual(answer);
  });

  it("answers an Insights baseline with only what the detectors read, unchanged by structured cloning", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    const answer = await answerFromRollup("/api/insights", insights, source()) as RollupResult;
    expect(structuredClone(answer)).toStrictEqual(answer);

    const windows = fixtureFiles("window", (e) => e.end <= FIXTURE_START + 3600);
    const parts = await Promise.all(windows.map((f) => decodeRollup(SUMMARY_FIXTURE_BUFFERS[f.key], 300_000)));
    const full = { rollup: mergeRollups(parts.map((p) => p!)), dataFromMs: T0, dataThroughMs: T0 + HOUR, missingRanges: new Map() };
    const kept = { ...full, rollup: mergeRollups(parts.map((p) => p!), new Set([...INSIGHTS_RESIDUAL.keys, "crawler_ua/ua"])) };
    expect(answer).toStrictEqual(insightsBaselineRollup(kept));
    expect([...answer.rollup.fields.keys()].sort()).toEqual(
      [...full.rollup.fields.keys()].filter((f) => INSIGHTS_RESIDUAL.keys.has(`all_fields/${f}`)).sort(),
    );
    const [city] = full.rollup.dims.get("city")!.keys();
    const [country, name] = JSON.parse(city) as [string, string];
    const [pop] = full.rollup.groups?.get("ins_lat")?.get("pop")?.keys() ?? [];
    const [urlKey] = full.rollup.groups?.get("urls")?.get("url")?.keys() ?? [];
    const rows = {
      ...(urlKey ? { url: [{ url: urlKey, w_total: 3, w_5xx: 0, w_hits: 1, w_miss: 1, w_pass: 1, w_lat_total: 3 }] } : {}),
      city: [{ country, city: name, region: null, w_cnt: 3 }],
      dimension: [{ dimension: "ua", ua: "curl", w_cnt: 2 }, { dimension: "ua", ua: null, w_cnt: 1 }],
      asn: [{ asn: "13335", w_cnt: 1 }],
      ...(pop ? { geo: [{ pop, w_lat_total: 3 }] } : {}),
      scalar: [{ w_cnt: 3 }],
    };
    expect(rollupInsightsBaseline(answer, rows)).toStrictEqual(rollupInsightsBaseline(full, rows));
    expect(rollupInsightsBaseline(structuredClone(answer), rows)).toStrictEqual(rollupInsightsBaseline(full, rows));
  });

  it("answers full /api/insights/rollup with window and baseline from summaries, unchanged by structured cloning", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    const answer = await answerFromRollup("/api/insights/rollup", insights, source());
    expect(answer).not.toBeNull();
    expect(structuredClone(answer)).toStrictEqual(answer);
    expect(answer).toMatchObject({
      deferred_detectors: expect.arrayContaining([
        "botnet_grouping",
        "credential_enumeration",
        "content_discovery",
        "low_and_slow",
        "repeated_patterns",
        "repeated_patterns_fp",
      ]),
      insights: expect.arrayContaining([
        expect.objectContaining({ id: "botnet_grouping", placeholder: true, items: [] }),
      ]),
      rollup: { data_from: new Date(T0).toISOString(), data_through: new Date(T1).toISOString() },
    });
    expect(answer).toHaveProperty("unevaluated_detectors", [
      { id: "shield_path_degradation", reason: "summary_schema" },
    ]);
  });

  it("leaves paths summaries don't answer to the raw scan", async () => {
    expect(await answerFromRollup("/api/network-health", { ...health, filter_country: "US" }, source())).toBeNull();
    expect(await answerFromRollup("/api/network/bundle", { ...health, sections: ["shielding_analysis"] }, source())).toBeNull();
    expect(await answerFromRollup("/api/network/bundle", { ...health, sections: ["quality"] }, source())).not.toBeNull();
  });

  it.each([
    ["/api/origin/aggregates", origin, originSource, (k: SummaryFixture["kind"]) => ORIGIN.files(k)],
    ["/api/performance/aggregates", performance, source, (k: SummaryFixture["kind"]) => fixtureFiles(k)],
    ["/api/security/aggregates", security, source, (k: SummaryFixture["kind"]) => fixtureFiles(k)],
    ["/api/assets/aggregates", { ...range, sections: ["summary"] }, source, (k: SummaryFixture["kind"]) => fixtureFiles(k)],
    ["/api/value/summary", { ...range, sections: ["overview"], chart_interval: "1 day" }, source, (k: SummaryFixture["kind"]) => fixtureFiles(k)],
    ["/api/insights", insights, source, (k: SummaryFixture["kind"]) => fixtureFiles(k)],
  ] as const)("reuses options.rollupManifest without re-listing manifests for %s", async (path, params, make, filesOf) => {
    clearRollupQueryCache();
    vi.useFakeTimers({ toFake: ["Date"], now: T1 });
    const rollupManifest: PrefetchedRollupManifest = {
      raw: { files: filesOf("raw"), complete: true },
      summaries: { files: filesOf("window"), complete: true },
    };
    const wrapped = make();
    const fetchJsonSpy = vi.fn(async (url: string) => {
      throw new Error(`unexpected manifest fetch: ${url}`);
    });
    const noManifestSource = { ...wrapped, fetchJson: fetchJsonSpy };
    const baseline = await answerFromRollup(path, params, make());
    clearRollupQueryCache();
    const fromPrefetch = await answerFromRollup(path, params, noManifestSource, undefined, { rollupManifest });
    expect(fetchJsonSpy).not.toHaveBeenCalled();
    expect(fromPrefetch).toStrictEqual(baseline);
  });
});

describe("dashboard engine worker rollup message", () => {
  it("posts the same answer the page computes in-thread, read under the page's cache scope and service", async () => {
    const fixture = source();
    const scoped = vi.fn(() => fixture);
    vi.mocked(browserSource).mockReturnValue({ ...fixture, withOptions: scoped, clearMemoryCache: vi.fn() } as never);
    const host = { onmessage: null as ((event: { data: unknown }) => void) | null, postMessage: vi.fn() };
    vi.stubGlobal("self", Object.assign(host, { location: { origin: "https://fla.example" } }));
    await import("./dashboard/engine.worker");

    host.onmessage!({ data: {
      id: 7, type: "rollup", path: "/api/network-health", params: health, serviceId: "svc-1", cacheScope: "page",
    } });
    await vi.waitFor(() => expect(host.postMessage).toHaveBeenCalled());
    const [reply] = host.postMessage.mock.calls[0] as [{ id: number; type: string; result: unknown }];
    expect(reply).toMatchObject({ id: 7, type: "rollupResult" });
    expect(structuredClone(reply.result)).toStrictEqual(await answerFromRollup("/api/network-health", health, source()));
    expect(fixture.log.files.length).toBeGreaterThan(0);
    expect(vi.mocked(browserSource).mock.calls.at(-1)?.[2]).toEqual({ cacheScope: "page" });
    expect(scoped).toHaveBeenCalledWith({ serviceId: "svc-1" });
  });
});
