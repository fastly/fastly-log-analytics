import { getDuckDBEngine } from "./dashboard/test-fixtures";
import { weightInsightAggregateSql } from "./insight-scans";
import { cacheOutcomeInSql } from "./cache-state";
import { NEW_PROBE_PATTERN } from "./insights";

import { describe, expect, it } from "vitest";
import {
  COALESCED_SCAN_NAMES,
  CLOUD_INSIGHT_DETECTORS,
  INSIGHTS_ROLLUP_MIN_COVERAGE,
  INSIGHT_CARDS,
  INSIGHT_DEFINITIONS,
  _coalesced_asn_aggregates,
  _coalesced_asn_metro_aggregates,
  _coalesced_cadence_aggregates,
  _coalesced_city_aggregates,
  _coalesced_crawler_disparity_aggregates,
  _coalesced_dim_aggregates,
  _coalesced_fp_aggregates,
  _coalesced_geo_latency_aggregates,
  _coalesced_ip_security_aggregates,
  _coalesced_scalar_aggregates,
  _coalesced_stale_browser_aggregates,
  _coalesced_url_aggregates,
  build_insights_envelope,
  handleCacheCollapseDetail,
  handleInsightAvailability,
  handleInsights,
  threshold_checks,
  zscore,
} from "./insights";

describe("cloud-engine insights module", () => {
  it("exports all 54 insight detector definitions and 8 coalesced scans", () => {
    expect(INSIGHT_DEFINITIONS).toHaveLength(54);
    expect(INSIGHT_CARDS).toHaveLength(54);
    expect(COALESCED_SCAN_NAMES).toHaveLength(8);
    expect(INSIGHTS_ROLLUP_MIN_COVERAGE).toBe(0.8);

    expect(_coalesced_city_aggregates()).toContain("GROUP BY");
    expect(_coalesced_url_aggregates()).toContain("w_hits");
    expect(_coalesced_ip_security_aggregates()).toContain("ce_w_denied");
    expect(_coalesced_fp_aggregates()).toContain("GROUPING SETS");
    expect(_coalesced_dim_aggregates()).toContain("GROUPING SETS");
    expect(_coalesced_geo_latency_aggregates()).toContain("GROUPING SETS");
    expect(_coalesced_asn_aggregates()).toContain("w_hosting");
    expect(_coalesced_scalar_aggregates()).toContain("w_quic");
  });

  it("computes insight availability based on active service columns", () => {
    const partial = handleInsightAvailability("svc-1", ["status", "url"]);
    expect(partial.insights.every((insight) => !("cloud_rollup" in insight))).toBe(true);
    const errorSpikes = partial.insights.find((i) => i.id === "error_spikes");
    const botnet = partial.insights.find((i) => i.id === "botnet_grouping");
    expect(errorSpikes?.available).toBe(true);
    expect(errorSpikes?.missing_fields).toBeNull();
    expect(botnet?.available).toBe(false);
    expect(botnet?.missing_fields).toEqual(["ip", "ja3", "ja4"]);
    expect(botnet?.reason).toBe("missing_fields");
    const allFields = INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields);
    const complete = handleInsightAvailability("svc-1", allFields);
    expect(complete.insights.filter((d) => d.available).map((d) => d.id).sort())
      .toEqual([...CLOUD_INSIGHT_DETECTORS].sort());
    expect(CLOUD_INSIGHT_DETECTORS.size).toBe(54);
    expect(complete.unavailable).toHaveLength(0);
    expect(handleInsightAvailability("svc-1").available).toBe(false);
    const edgeSidAvail = handleInsightAvailability("svc-1", ["ip", "edge_sid"]);
    expect(edgeSidAvail.insights.find((d) => d.id === "session_harvesting")).toMatchObject({
      available: true,
      missing_fields: null,
    });
    const noSidAvail = handleInsightAvailability("svc-1", ["ip"]);
    expect(noSidAvail.insights.find((d) => d.id === "session_harvesting")).toMatchObject({
      available: false,
      missing_fields: ["edge_sid"],
      reason: "missing_fields",
    });
    const edgeOnlyAvail = handleInsightAvailability("svc-1", allFields, { edgeOnly: true });
    expect(edgeOnlyAvail.insights.find((d) => d.id === "shield_path_degradation")).toMatchObject({
      available: false,
      missing_fields: null,
      reason: "edge_only",
    });
  });

  it.each([
    [["ip", "ja3"], true, null],
    [["ip", "ja4"], true, null],
    [["ip", "ja3", "ja4"], true, null],
    [["ip"], false, ["ja3", "ja4"]],
    [["ja3"], false, ["ip"]],
    [[], false, ["ip", "ja3", "ja4"]],
  ])("requires IP and either fingerprint for botnet availability", (fields, available, missing) => {
    const botnet = handleInsightAvailability("svc-1", fields).insights.find((item) => item.id === "botnet_grouping");
    expect(botnet).toMatchObject({ available, missing_fields: missing, required_any_fields: ["ja3", "ja4"] });
  });

  it.each([
    ["cipher_spread", ["ip", "tls_ciphers_sha"], "ip"],
    ["request_size_anomaly", ["ip", "req_header_bytes"], "ip"],
    ["connection_abuse", ["ip", "conn_requests"], "ip"],
    ["image_optimization_opportunities", ["url", "ua", "resp_bytes", "status"], "status"],
    ["cache_ttl_mismatch", ["ttl", "age", "hits", "url"], "ttl"],
    ["cache_ttl_mismatch", ["ttl", "age", "hits", "url"], "url"],
    ["origin_retries", ["oretries", "url"], "url"],
    ["repeated_patterns", ["ip", "ua", "timestamp"], "ua"],
    ["repeated_patterns_fp", ["ip", "ja3", "ua", "timestamp"], "ua"],
    ["repeated_patterns_fp", ["ip", "ja4", "ua", "timestamp"], "timestamp"],
    ["waf_signal_spikes", ["waf_sig"], "waf_sig"],
    ["region_latency", ["server_region", "elapsed"], "server_region"],
  ] as const)("requires the measured inputs for %s", (id, fields, missing) => {
    const lookup = (cols: readonly string[]) =>
      handleInsightAvailability("svc-1", cols).insights.find((item) => item.id === id);
    expect(lookup(fields)?.available).toBe(true);
    expect(lookup(fields.filter((field) => field !== missing))).toMatchObject({
      available: false, missing_fields: [missing],
    });
  });

  it("reports image optimization findings without inventing a baseline", async () => {
    const result = await handleInsights(
      { service_id: "svc-1", detectors: ["image_optimization_opportunities"] },
      {
        availableColumns: new Set(["url", "ua", "resp_bytes", "status"]),
        windowTotalRequests: 6,
        urlAggregateRows: [
          { url: "/hero.png", is_img: true, img_w_cnt: 4, img_w_bytes: 6 * 1024 * 1024,
            img_w_avg_bytes: 1.5 * 1024 * 1024, img_w_mobile: 3 },
          { url: "/small.png", is_img: true, img_w_cnt: 2, img_w_bytes: 200 * 1024,
            img_w_avg_bytes: 100 * 1024, img_w_mobile: 0 },
        ],
      },
    );
    expect(result.insights[0].items).toMatchObject([{
      label: "/hero.png",
      current_val: 1536,
      baseline_val: null,
      unit: "KB avg",
      severity: "critical",
      meta: { requests: 4, total_mb: 6, mobile_ratio: 0.75 },
    }]);
  });

  it.each([[200, "info"], [201, "warning"]] as const)(
    "uses the unrounded mobile fraction when grading %i mobile requests",
    async (mobileRequests, severity) => {
      const result = await handleInsights(
        { service_id: "svc-1", detectors: ["image_optimization_opportunities"] },
        {
          availableColumns: new Set(["url", "ua", "resp_bytes", "status"]),
          windowTotalRequests: 400,
          urlAggregateRows: [{
            url: "/hero.png", is_img: true, img_w_cnt: 400, img_w_bytes: 600 * 1024,
            img_w_avg_bytes: 1536, img_w_mobile: mobileRequests,
          }],
        },
      );
      expect(result.insights[0].items).toMatchObject([{
        label: "/hero.png", severity, meta: { mobile_ratio: 0.5 },
      }]);
    },
  );

  it("returns image opportunities with the largest byte totals first", async () => {
    const result = await handleInsights(
      { service_id: "svc-1", detectors: ["image_optimization_opportunities"] },
      {
        availableColumns: new Set(["url", "ua", "resp_bytes", "status"]),
        windowTotalRequests: 17,
        urlAggregateRows: Array.from({ length: 17 }, (_, i) => ({
          url: `/image-${i}.png`, is_img: true, img_w_cnt: 1, img_w_bytes: 600 * 1024 + i,
          img_w_avg_bytes: 600 * 1024 + i, img_w_mobile: 0,
        })),
      },
    );
    expect(result.insights[0].items.map((item) => item.label)).toEqual(
      Array.from({ length: 15 }, (_, i) => `/image-${16 - i}.png`),
    );
  });

  it("detects cache_collapse and masks IPs in credential_enumeration when maskIps is true", async () => {
    const env = await handleInsights(
      { service_id: "svc-1", window_size_hrs: 24, baseline_hours: 168 },
      {
        role: "analyst_masked",
        availableColumns: new Set(["url", "cache", "ip", "status"]),
        availableHistoryHours: 168,
        urlAggregateRows: [
          {
            url: "/assets/app.js",
            w_hits: 10,
            w_miss: 90,
            b_hits: 95,
            b_miss: 5,
          },
        ],
        ipSecurityRows: [
          {
            ip: "198.51.100.77",
            ce_w_denied: 120,
            ce_b_denied: 2,
            ce_w_attempts: 120,
            ce_w_paths: 1,
          },
        ],
        scalarAggregateRows: [{ w_hits: 10, w_miss: 90, b_hits: 95, b_miss: 5 }],
        repeatedPatternsRows: [],
        repeatedPatternsFpRows: [],
        windowTotalRequests: 5000,
      },
    );

    expect(env.window_hours).toBe(24);
    expect(env.baseline_hours).toBe(168);
    expect(env.window_total_requests).toBe(5000);

    const ccCard = env.insights.find((c) => c.id === "cache_collapse");
    expect(ccCard?.severity).toBe("critical");
    expect(ccCard?.items[0].label).toBe("/assets/app.js");

    const ceCard = env.insights.find((c) => c.id === "credential_enumeration");
    expect(ceCard?.severity).toBe("critical");
    expect(ceCard?.items[0].label).toBe("198.51.100.xxx");
    expect(JSON.stringify(env)).not.toContain("198.51.100.77");
  });

  it("does not claim clean results when history or detector inputs are missing", async () => {
    const body = { window_size_hrs: 1, baseline_hours: 48 };
    const context = { availableColumns: new Set(["url", "cache"]) };
    const result = await handleInsights(body, context);
    expect(result.insights.map((card) => card.severity)).toEqual(["info", "info", "info"]);
    expect(result.insights.every((card) => card.summary.includes("Not evaluated"))).toBe(true);
    await expect(handleInsights(body, { ...context, availableHistoryHours: 48 }))
      .rejects.toThrow("Missing local aggregate input");
  });

  it("defers unverified summary counts before interpreting an empty window or baseline", async () => {
    const id = "cache_collapse";
    const result = await handleInsights(
      { window_size_hrs: 1, baseline_hours: 48 },
      {
        availableColumns: new Set(["url", "cache"]),
        availableHistoryHours: 0,
        windowTotalRequests: 0,
        baselineSource: {
          approximate: new Set(), lowerBound: new Set(),
          deferred: new Set([id]), samplingDeferred: new Set([id]),
        },
      },
    );
    expect(result.insights.find((card) => card.id === id)).toMatchObject({ placeholder: true, items: [] });
  });

  it("shapes /api/insights/cache-collapse-detail and masks recent_misses IPs", async () => {
    const detail = await handleCacheCollapseDetail(
      { url: "/assets/app.js" },
      {
        maskIps: true,
        rates: {
          w_hits: 20,
          w_miss: 80,
          w_pass: 10,
          w_total: 110,
          b_hits: 90,
          b_miss: 10,
          b_pass: 5,
          b_total: 105,
        },
        timelineRows: [
          {
            bucket: "2026-11-05T00:00:00Z",
            total_requests: 55,
            real_hits: 10,
            misses: 40,
          },
        ],
        missRows: [
          {
            timestamp: "2026-11-05T00:10:00Z",
            cache: "MISS",
            pop: "IAD",
            ip: "203.0.113.88",
            status: 200,
          },
        ],
      },
    );

    expect(detail.window_hit_rate).toBeCloseTo(20);
    expect(detail.baseline_hit_rate).toBeCloseTo(90);
    expect(detail.breakdown).toEqual({
      hits: 20,
      misses: 80,
      passes: 10,
      other: 0,
    });
    expect(detail.timeline[0].expected_hits).toBe(45);
    expect(detail.timeline[0].hit_rate).toBeCloseTo(0.2);
    expect(detail.clusters).toEqual([]);
    expect(detail.recent_misses[0].ip).toBe("203.0.113.xxx");
  });

  it("computes zscore, threshold_checks, and build_insights_envelope", () => {
    expect(zscore(30, 10, 5)).toBe(4);
    expect(zscore(10, 10, 0)).toBe(0);
    expect(
      threshold_checks({ windowValue: 0.5, baselineValue: 0.1, windowCount: 25 }),
    ).toBe(true);
    const env = build_insights_envelope(
      [],
      "2026-11-04T00:00:00Z",
      "2026-11-05T00:00:00Z",
      "2026-10-28T00:00:00Z",
      "2026-11-04T00:00:00Z",
      24,
      168,
    );
    expect(env).toMatchObject({
      insights: [],
      pending: false,
      refreshing: false,
    });

    const estimated = build_insights_envelope(
      [],
      "2026-11-04T00:00:00Z",
      "2026-11-05T00:00:00Z",
      "2026-10-28T00:00:00Z",
      "2026-11-04T00:00:00Z",
      24,
      168,
      100,
      {
        sampling: { weighted: true, min_sample_prob: 0.25 },
        estimates: {
          approximate: ["latency_regression"],
          lower_bound: ["new_url_spike"],
          deferred: ["botnet_grouping"],
        },
      },
    );
    expect(estimated).toMatchObject({
      _approx: true,
      _approx_note: "Request counts are inverse-probability estimates from sample_prob. Distinct counts cover observed samples only and may use approximate sketches.",
      sampling: { weighted: true, min_sample_prob: 0.25 },
      estimates: {
        approximate: ["latency_regression"],
        lower_bound: ["new_url_spike"],
        deferred: ["botnet_grouping"],
      },
      pending: false,
    });
  });

  it("excludes empty-string URLs from coalesced url and ip_security aggregates", () => {
    const urlSql = _coalesced_url_aggregates();
    expect(urlSql).toMatch(/NULLIF\("url", ''\) IS NOT NULL|"url" IS NOT NULL AND "url" != ''/);

    const ipSql = _coalesced_ip_security_aggregates();
    expect(ipSql).toContain(`COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND is_auth) AS ce_w_paths`);
    expect(ipSql).toContain(`COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND status = 404) AS cd_distinct_404`);
  });

  it("matches High-Scale severity thresholds and unrounded tail_latency ratio and honors end_time", async () => {
    const env = await handleInsights(
      {
        service_id: "svc-1",
        window_size_hrs: 6,
        baseline_hours: 24,
        end_time: "2026-11-24T18:00:00Z",
      },
      {
        now: new Date("2026-11-24T20:00:00Z"),
        availableColumns: new Set(["url", "elapsed", "city", "country", "status", "ua", "asn", "p_type", "method", "referer"]),
        availableHistoryHours: 48,
        windowTotalRequests: 10000,
        baselineTotalRequests: 40000,
        urlAggregateRows: [
          {
            url: "/wp-content/precious.gif",
            w_total: 35,
            b_total: 75,
            w_lat_total: 35,
            b_lat_total: 75,
            w_p99: 242,
            w_p50: 3,
            w_p99_raw: 242.1,
            w_p50_raw: 2.63,
          },
        ],
        ipSecurityRows: [],
        cityAggregateRows: [
          { city: "davis", region: "CA", country: "US", w_cnt: 1888, b_cnt: 3119, w_errors_4xx: 1088, b_errors_4xx: 168 },
          { city: "council bluffs", region: "IA", country: "US", w_cnt: 17180, b_cnt: 0, w_errors_4xx: 0, b_errors_4xx: 0 },
          { city: "smallville", region: "KS", country: "US", w_cnt: 12, b_cnt: 0, w_errors_4xx: 0, b_errors_4xx: 0 },
          { city: "wrexham", region: "WRX", country: "GB", w_cnt: 100, b_cnt: 80, w_errors_4xx: 0, b_errors_4xx: 0 },
        ],
        dimensionAggregateRows: [
          { dimension: "ua", ua: "Bot/1", w_cnt: 6000, b_cnt: 10 },
          { dimension: "ua", ua: "Human/1", w_cnt: 4000, b_cnt: 39990 },
          { dimension: "country", country: "NZ", w_cnt: 25, b_cnt: 0 },
          { dimension: "method", method: "POST", w_cnt: 3000, b_cnt: 100 },
          { dimension: "method", method: "GET", w_cnt: 7000, b_cnt: 39900 },
        ],
        asnAggregateRows: [
          { asn: 64512, w_cnt: 150, b_cnt: 0, w_proxy_total: 0, b_proxy_total: 0, w_hosting: 0, b_hosting: 0 },
          { asn: 64513, w_cnt: 6000, b_cnt: 100, w_proxy_total: 100, b_proxy_total: 100, w_hosting: 80, b_hosting: 5 },
        ],
        geoLatencyRows: [],
        scalarAggregateRows: [],
        repeatedPatternsRows: [],
        repeatedPatternsFpRows: [],
      },
    );

    expect(env.window_end).toBe("2026-11-24T18:00:00.000Z");

    const cityErr = env.insights.find((c) => c.id === "city_error_spikes");
    expect(cityErr?.severity).toBe("critical");
    expect(cityErr?.items[0].severity).toBe("critical");

    const newCity = env.insights.find((c) => c.id === "new_city_traffic");
    expect(newCity?.severity).toBe("warning");
    expect(newCity?.items.find((i) => i.label.includes("council bluffs"))?.severity).toBe("warning");
    expect(newCity?.items.find((i) => i.label.includes("smallville"))?.severity).toBe("info");

    const tail = env.insights.find((c) => c.id === "tail_latency");
    expect(tail?.severity).toBe("critical");
    expect(tail?.items[0].severity).toBe("critical");
    expect(tail?.items[0].meta.ratio).toBeCloseTo(92.1, 1);

    const citySurges = env.insights.find((c) => c.id === "city_surges");
    expect(citySurges?.items.find((i) => i.label.includes("wrexham"))?.severity).toBe("info");
    expect(citySurges?.items.find((i) => i.label.includes("council bluffs"))?.severity).toBe("warning");

    expect(env.insights.find((c) => c.id === "new_country_traffic")?.severity).toBe("warning");
    expect(env.insights.find((c) => c.id === "new_asn_traffic")?.severity).toBe("warning");
    expect(env.insights.find((c) => c.id === "ua_monoculture")?.severity).toBe("critical");
    expect(env.insights.find((c) => c.id === "method_drift")?.severity).toBe("critical");
    expect(env.insights.find((c) => c.id === "asn_concentration")?.severity).toBe("critical");
    expect(env.insights.find((c) => c.id === "asn_hosting_shift")?.severity).toBe("critical");
  });

  it("matches High-Scale meta keys, 15-item cap, and envelope pending/refreshing fields", async () => {
    const urls = Array.from({ length: 20 }, (_, i) => ({
      url: `/err/${i}`,
      w_total: 20 + i,
      b_total: 100,
      w_5xx: 10 + i,
      b_5xx: 0,
      w_lat_total: 20,
      b_lat_total: 50,
      w_p95: 1000,
      b_p95: 100,
      w_p99: 2000,
      w_p50: 100,
    }));
    const env = await handleInsights(
      { service_id: "svc-meta", window_size_hrs: 1, baseline_hours: 24 },
      {
        availableColumns: new Set(["url", "status", "elapsed", "ip", "city", "country", "ua", "referer", "method", "p_type", "asn", "pop", "cache", "transport"]),
        availableHistoryHours: 24,
        windowTotalRequests: 5000,
        baselineTotalRequests: 50000,
        urlAggregateRows: urls,
        ipSecurityRows: [{ ip: "198.51.100.5", cd_w_404: 50, w_total: 60, cd_distinct_404: 20, cd_b_404: 0 }],
        cityAggregateRows: [{ city: "austin", region: "TX", country: "US", w_cnt: 50, b_cnt: 100, w_errors_4xx: 30, b_errors_4xx: 1, w_lat_total: 20, b_lat_total: 60, w_p95: 2000, b_p95: 100 }],
        dimensionAggregateRows: [
          { dimension: "ua", ua: "Bot/1", w_cnt: 3000, b_cnt: 10 },
          { dimension: "ua", ua: "Human/1", w_cnt: 2000, b_cnt: 49990 },
          { dimension: "method", method: "POST", w_cnt: 1500, b_cnt: 50 },
          { dimension: "method", method: "GET", w_cnt: 3500, b_cnt: 49950 },
          { dimension: "p_type", p_type: "hosting", w_cnt: 1000, b_cnt: 10 },
          { dimension: "p_type", p_type: "", w_cnt: 4000, b_cnt: 49990 },
        ],
        asnAggregateRows: [{ asn: 64513, w_cnt: 3000, b_cnt: 100, w_proxy_total: 100, b_proxy_total: 100, w_hosting: 80, b_hosting: 5 }],
        geoLatencyRows: [{ pop: "IAD", w_lat_total: 50, b_lat_total: 100, w_p95: 500, b_p95: 100 }],
        scalarAggregateRows: [{ w_hits: 10, w_miss: 190, b_hits: 300, b_miss: 0, w_quic: 10, w_tr_total: 200, b_quic: 150, b_tr_total: 200 }],
        repeatedPatternsRows: [],
        repeatedPatternsFpRows: [],
      },
    );

    expect(env.pending).toBe(false);
    expect(env.refreshing).toBe(false);
    expect(env.insights.find((c) => c.id === "error_spikes")?.items).toHaveLength(15);
    expect(env.insights.find((c) => c.id === "error_spikes")?.items[0].meta).toMatchObject({
      requests: expect.any(Number),
      errors: expect.any(Number),
    });
    expect(env.insights.find((c) => c.id === "error_spikes")?.items[0].meta).not.toHaveProperty("window_errors");
    expect(env.insights.find((c) => c.id === "latency_regression")?.items[0].meta).toMatchObject({
      regression_ratio: 10,
      window_requests: 20,
    });
    expect(env.insights.find((c) => c.id === "tail_latency")?.items[0].meta).toMatchObject({
      p99_ms: 2000,
      p50_ms: 100,
      ratio: 20,
      requests: 20,
    });
    expect(env.insights.find((c) => c.id === "content_discovery")?.items[0].meta).toMatchObject({
      requests: 60,
      not_found: 50,
      distinct_404_urls: 20,
    });
    expect(env.insights.find((c) => c.id === "city_surges")?.items[0].meta).toHaveProperty("spike_ratio");
    expect(env.insights.find((c) => c.id === "city_error_spikes")?.items[0].meta).toMatchObject({ requests: 50, errors: 30 });
    expect(env.insights.find((c) => c.id === "city_latency_regressions")?.items[0].meta).toMatchObject({ regression_ratio: 20, requests: 20 });
    expect(env.insights.find((c) => c.id === "method_drift")?.items[0].meta).toMatchObject({ requests: 1500, method: "POST" });
    expect(env.insights.find((c) => c.id === "proxy_surge")?.items[0].meta).toMatchObject({ requests: 1000 });
    expect(env.insights.find((c) => c.id === "asn_hosting_shift")?.items[0].meta).toMatchObject({ window_hosting: 80, window_total: 100, asn: 64513 });
    expect(env.insights.find((c) => c.id === "pop_latency_regression")?.items[0].meta).toMatchObject({ regression_ratio: 5, window_requests: 50 });
    expect(env.insights.find((c) => c.id === "cache_hit_cliff")?.items[0].meta).toMatchObject({ window_cacheable: 200, baseline_cacheable: 300 });
    expect(env.insights.find((c) => c.id === "http3_fallback")?.items[0].meta).toMatchObject({ window_quic: 10, window_total: 200, filters: { transport: "tcp" } });
  });

  it("evaluates botnet_grouping, cipher_spread, origin_error_rate, origin_ip_failure, waf_signal_spikes, and shield_path_degradation", async () => {
    const env = await handleInsights(
      { service_id: "svc-6", window_size_hrs: 1, baseline_hours: 24,
        detectors: ["botnet_grouping", "cipher_spread", "origin_error_rate", "origin_ip_failure", "waf_signal_spikes", "shield_path_degradation"] },
      {
        availableColumns: new Set(["ip", "ja3", "ja4", "tls_ciphers_sha", "ost", "oip", "waf", "waf_sig", "waf_resp", "status", "rid", "prid", "edge", "pop", "ottfb"]),
        availableHistoryHours: 48,
        windowTotalRequests: 2000,
        baselineTotalRequests: 48000,
        fpAggregateRows: [
          { fp: "t13d_bot_1", cipher: null, w_ips: 60, w_reqs: 300, b_ips: 24 },
          { fp: null, cipher: "abcdef0123456789", w_ips: 25, w_reqs: 100, b_ips: 24 },
        ],
        wafSignalRows: [
          { signal: "SQLI", w_cnt: 30, b_cnt: 24 },
          { signal: "BOT-ANALYSIS", w_cnt: 500, b_cnt: 0 },
        ],
        originStatusRows: [
          { status: 502, w_cnt: 120, b_cnt: 100 },
          { status: 200, w_cnt: 880, b_cnt: 9900 },
        ],
        originIpRows: [
          { oip: "10.0.0.1", requests: 100, ost_5xx: 1 },
          { oip: "10.0.0.2", requests: 100, ost_5xx: 2 },
          { oip: "10.0.0.3", requests: 50, ost_5xx: 15 },
        ],
        shieldRouteRows: [
          { edge_pop: "IAD", shield_pop: "DCA", w_cnt: 40, w_p50: 90, b_p50: 25 },
        ],
        scalarAggregateRows: [],
      } as never,
    );

    const botnet = env.insights.find((c) => c.id === "botnet_grouping")!;
    expect(botnet.severity).toBe("critical");
    expect(botnet.items[0]).toMatchObject({ label: "t13d_bot_1", current_val: 60, baseline_val: 24, unit: "distinct IPs", meta: { requests: 300, filters: { ja4: "t13d_bot_1" } } });

    const cipher = env.insights.find((c) => c.id === "cipher_spread")!;
    expect(cipher.severity).toBe("warning");
    expect(cipher.items[0]).toMatchObject({ label: "abcdef012345…", current_val: 25, unit: "distinct IPs", meta: { sha: "abcdef0123456789", filters: { tls_ciphers_sha: "abcdef0123456789" } } });

    const waf = env.insights.find((c) => c.id === "waf_signal_spikes")!;
    expect(waf.severity).toBe("critical");
    expect(waf.items).toHaveLength(1);
    expect(waf.items[0]).toMatchObject({ label: "SQLI", current_val: 30, unit: "hits", meta: { filters: { waf_sig_ind: "SQLI" } } });

    const oer = env.insights.find((c) => c.id === "origin_error_rate")!;
    expect(oer.severity).toBe("critical");
    expect(oer.items[0]).toMatchObject({ label: "HTTP 502", current_val: 12, unit: "%", meta: { filters: { ost: 502 } } });

    const oip = env.insights.find((c) => c.id === "origin_ip_failure")!;
    expect(oip.severity).toBe("critical");
    expect(oip.items[0]).toMatchObject({ label: "10.0.0.3", current_val: 30, baseline_val: 2, unit: "% errors", meta: { requests: 50, filters: { oip: "10.0.0.3" } } });

    const shield = env.insights.find((c) => c.id === "shield_path_degradation")!;
    expect(shield.severity).toBe("critical");
    expect(shield.items[0]).toMatchObject({ label: "IAD → DCA", current_val: 90, baseline_val: 25, unit: "ms P50", meta: { requests: 40 } });
  });

  it("evaluates all 15 newly enabled detectors with High-Scale modal meta shapes and IP PII masking", async () => {
    const allFields = new Set([...INSIGHT_DEFINITIONS.flatMap((d) => d.required_fields), "edge_sid", "ja3"]);
    const env = await handleInsights(
      { service_id: "svc-51", window_size_hrs: 24, baseline_hours: 168 },
      {
        maskIps: true,
        availableColumns: allFields,
        availableHistoryHours: 168,
        windowTotalRequests: 10000,
        baselineTotalRequests: 50000,
        urlAggregateRows: [
          {
            url: "/.env",
            is_probe: true,
            w_total: 12,
            b_total: 0,
            w_4xx: 12,
          },
          {
            url: "/hero.png",
            is_img: true,
            w_total: 4,
            b_total: 0,
            img_w_cnt: 4,
            img_w_bytes: 6 * 1024 * 1024,
            img_w_avg_bytes: 1.5 * 1024 * 1024,
            img_w_mobile: 3,
          },
          {
            url: "/ok.png",
            is_img: true,
            w_total: 2,
            b_total: 0,
            img_w_cnt: 2,
            img_w_bytes: 200 * 1024,
            img_w_avg_bytes: 100 * 1024,
            img_w_mobile: 0,
          },
        ],
        ipSecurityRows: [
          {
            ip: "198.51.100.88",
            w_total: 80,
            ls_hits: 12,
            ls_distinct: 10,
            ls_min_sec: 1000,
            ls_max_sec: 2200,
            odc_w_reqs: 60,
            odc_w_urls: 12,
            odc_b_reqs: 2,
            sh_w_sessions: 35,
            sh_w_reqs: 40,
            sh_b_sessions: 2,
            ca_w_cnt: 10,
            ca_w_max: 600,
            ca_w_avg: 120,
            ca_b_p95: 40,
          },
        ],
        fpAggregateRows: [
          {
            fp: "t13d_res_proxy",
            cipher: null,
            w_ips: 0,
            w_reqs: 0,
            b_ips: 0,
            rfd_w_ips: 45,
            rfd_w_asns: 12,
            rfd_w_reqs: 90,
            rfd_b_ips: 4,
            rfd_b_asns: 2,
          },
        ],
        wafSignalRows: [],
        originStatusRows: [],
        originIpRows: [],
        shieldRouteRows: [],
        cityAggregateRows: [],
        dimensionAggregateRows: [
          { dimension: "connection_type", c_type: "cellular", c_speed: "4g", w_cnt: 200, b_cnt: 10 },
          { dimension: "connection_type", c_type: "broadband", c_speed: "100m", w_cnt: 300, b_cnt: 990 },
        ],
        asnAggregateRows: [],
        geoLatencyRows: [
          { pop: null, server_region: null, metro: 35620, w_dr_total: 30, b_dr_total: 80, w_med_dr: 500_000, b_med_dr: 2_500_000 },
        ],
        scalarAggregateRows: [],
        asnMetroRows: [
          { asn: 7922, metro: 35620, w_med: 180, b_med: 40, w_total: 30, b_total: 80 },
        ],
        staleBrowserRows: [
          { label: "Chrome 114", w_reqs: 800, w_ips: 40, b_reqs: 50 },
        ],
        crawlerDisparityRows: [
          {
            label: "gptbot",
            sample_ua: "Mozilla/5.0 AppleWebKit/537.36 (compatible; GPTBot/1.0; +https://openai.com/gptbot)",
            w_crawls: 400,
            w_referrals: 2,
            w_bytes: 20_000_000,
            crawls_per_referral: 200,
            baseline_crawls_per_referral: 50,
            bytes_per_referral: 10_000_000,
            baseline_bytes_per_referral: 1_000_000,
            bandwidth_share_pct: 12.5,
          },
        ],
        impossibleDistanceRows: [
          {
            fp: "t13d_spoof",
            hits: 5,
            worst_excess_km: 6200,
            max_dist_km: 7000,
            min_allowed_km: 800,
            pop: "IAD",
            sample_ip: "203.0.113.55",
            client_lat: 48.85,
            client_lon: 2.35,
            pop_lat: 39.04,
            pop_lon: -77.49,
            tcp_rtt: 4000,
            country: "FR",
            city: "Paris",
          },
        ],
        repeatedPatternsRows: [
          {
            entity: "198.51.100.88",
            n_gaps: 20,
            n_events: 21,
            avg_interval: 30,
            stddev_interval: 0.2,
            cv_corr: 0.01,
            modal_frac: 0.95,
            distinct_ua: 1,
            span_s: 600,
            mode_gap: 30,
          },
        ],
        repeatedPatternsFpRows: [
          {
            entity: "t13d_cron",
            n_gaps: 30,
            n_events: 31,
            avg_interval: 10,
            stddev_interval: 0.1,
            cv_corr: 0.01,
            modal_frac: 1.0,
            distinct_ip: 4,
            span_s: 300,
            mode_gap: 10,
          },
        ],
        varyFragmentationRows: [],
        ddosDetectionEventsRows: [],
        fastlyErrorRows: [],
      },
    );

    const serialized = JSON.stringify(env);
    expect(serialized).not.toContain("198.51.100.88");
    expect(serialized).not.toContain("203.0.113.55");
    expect(env.insights.find((c) => c.id === "new_probe_urls")?.items[0]).toMatchObject({ label: "/.env", severity: "critical" });
    expect(env.insights.find((c) => c.id === "image_optimization_opportunities")?.items).toHaveLength(1);
    expect(env.insights.find((c) => c.id === "low_and_slow")?.items[0]).toMatchObject({ label: "198.51.100.xxx", severity: "critical", meta: { distinct_paths: 10 } });
    expect(env.insights.find((c) => c.id === "orphaned_deep_crawl")?.items[0]).toMatchObject({ label: "198.51.100.xxx", meta: { distinct_urls: 12, requests_per_url: 5, surge_ratio: expect.any(Number) } });
    expect(env.insights.find((c) => c.id === "session_harvesting")?.items[0]).toMatchObject({ label: "198.51.100.xxx", baseline_label: "baseline sessions", meta: { distinct_sessions: 35, baseline_distinct_sessions: 2 } });
    expect(env.insights.find((c) => c.id === "connection_abuse")?.items[0]).toMatchObject({ label: "198.51.100.xxx", severity: "critical", meta: { max_conn_reqs: 600 } });
    expect(env.insights.find((c) => c.id === "residential_fingerprint_dispersion")?.items[0]).toMatchObject({ label: "t13d_res_proxy", severity: "critical", meta: { ja4: "t13d_res_proxy", asns: 12, ips: 45, asn_expansion_ratio: 6 } });
    expect(env.insights.find((c) => c.id === "connection_type_mix")?.items[0]).toMatchObject({ label: "cellular / 4g", meta: { c_type: "cellular", c_speed: "4g", requests: 200 } });
    expect(env.insights.find((c) => c.id === "metro_delivery_degradation")?.items[0]).toMatchObject({ label: "CBSA 35620", severity: "critical", meta: { window_mbps: 4, baseline_mbps: 20 } });
    expect(env.insights.find((c) => c.id === "asn_metro_performance")?.items[0]).toMatchObject({ label: "AS7922 in CBSA 35620", severity: "critical", meta: { regression_ratio: 4.5, filters: { asn: 7922, country: "US" } } });
    expect(env.insights.find((c) => c.id === "stale_browser_version")?.items[0]).toMatchObject({ label: "Chrome 114", severity: "critical", baseline_label: "distinct IPs", meta: { requests: 800, ips: 40, surge_ratio: expect.any(Number) } });
    expect(env.insights.find((c) => c.id === "crawler_disparity")?.items[0]).toMatchObject({ label: "Openai Crawler", meta: { crawls: 400, referrals: 2, w_bytes: 20_000_000, crawls_per_referral: 200, bandwidth_share_pct: 12.5 } });
    expect(env.insights.find((c) => c.id === "impossible_distance")?.items[0]).toMatchObject({ label: "t13d_spoof", baseline_label: "max allowed", unit: "km", severity: "critical", meta: { hits: 5, excess_km: 6200, pop: "IAD", sample_ip: "203.0.113.xxx", client_lat: 48.85, pop_lat: 39.04, tcp_rtt: 4000, country: "FR", city: "Paris" } });
    expect(env.insights.find((c) => c.id === "repeated_patterns")?.items[0]).toMatchObject({ label: "198.51.100.xxx", baseline_label: "jitter (σ)", unit: "s interval", meta: { score: expect.any(Number), cv: 0.01, modal_frac: 0.95, mean_interval_s: 30, stddev_s: 0.2, mode_gap_s: 30, n_gaps: 20, n_events: 21, span_s: 600, distinct_ua: 1 } });
    expect(env.insights.find((c) => c.id === "repeated_patterns_fp")?.items[0]).toMatchObject({ label: "t13d_cron", baseline_label: "jitter (σ)", unit: "s interval", severity: "critical", meta: { distinct_ip: 4, filters: { ja4: "t13d_cron" } } });
  });

  it("sorts botnet_grouping by ip_ratio DESC and residential_fingerprint_dispersion by asn_expansion_ratio DESC, both limited to 10", async () => {
    const botnetRows = [
      { fp: "fp_low_ratio_big_diff", cipher: null, w_ips: 50, w_reqs: 500, b_ips: 240 }, // ip_ratio = 5, |diff| = 190
      { fp: "fp_mid_ratio", cipher: null, w_ips: 15, w_reqs: 150, b_ips: 0 }, // ip_ratio = 15, |diff| = 15
      { fp: "fp_top_ratio", cipher: null, w_ips: 100, w_reqs: 1000, b_ips: 24 }, // ip_ratio = 100, |diff| = 76
      ...Array.from({ length: 9 }, (_, i) => ({
        fp: `fp_extra_${i}`,
        cipher: null,
        w_ips: 20 + i,
        w_reqs: 200,
        b_ips: 24,
      })),
    ];
    const rfdRows = [
      { fp: "rfd_low", cipher: null, rfd_w_ips: 40, rfd_w_asns: 5, rfd_w_reqs: 100, rfd_b_ips: 2, rfd_b_asns: 5 }, // ratio = 1.0
      { fp: "rfd_top", cipher: null, rfd_w_ips: 40, rfd_w_asns: 20, rfd_w_reqs: 100, rfd_b_ips: 2, rfd_b_asns: 2 }, // ratio = 10.0
      { fp: "rfd_second", cipher: null, rfd_w_ips: 40, rfd_w_asns: 15, rfd_w_reqs: 100, rfd_b_ips: 2, rfd_b_asns: 3 }, // ratio = 5.0
      ...Array.from({ length: 9 }, (_, i) => ({
        fp: `rfd_extra_${i}`,
        cipher: null,
        rfd_w_ips: 40,
        rfd_w_asns: 7 + i,
        rfd_w_reqs: 100,
        rfd_b_ips: 2,
        rfd_b_asns: 4, // ratio = 1.75 .. 3.75
      })),
    ];

    const env = await handleInsights(
      {
        service_id: "svc-sort-limit",
        window_size_hrs: 1,
        baseline_hours: 24,
        detectors: ["botnet_grouping", "residential_fingerprint_dispersion"],
      },
      {
        availableColumns: new Set(["ip", "ja4", "asn", "p_type", "timestamp"]),
        availableHistoryHours: 48,
        windowTotalRequests: 5000,
        baselineTotalRequests: 120000,
        fpAggregateRowsByDetector: {
          botnet_grouping: botnetRows,
          residential_fingerprint_dispersion: rfdRows,
        },
        fpAggregateRows: rfdRows,
      } as never,
    );

    const botnet = env.insights.find((c) => c.id === "botnet_grouping")!;
    expect(botnet.items).toHaveLength(10);
    expect(botnet.summary).toContain("12 anomalies detected; showing 10");
    expect(botnet.items.slice(0, 3).map((item) => item.label)).toEqual([
      "fp_top_ratio",
      "fp_extra_8",
      "fp_extra_7",
    ]);
    expect(botnet.items.map((item) => item.label)).not.toContain("fp_low_ratio_big_diff");

    const rfd = env.insights.find((c) => c.id === "residential_fingerprint_dispersion")!;
    expect(rfd.items).toHaveLength(10);
    expect(rfd.summary).toContain("12 anomalies detected; showing 10");
    expect(rfd.items.slice(0, 3).map((item) => item.label)).toEqual([
      "rfd_top",
      "rfd_second",
      "rfd_extra_8",
    ]);
    expect(rfd.items.map((item) => item.label)).not.toContain("rfd_low");
  });

  it("uses ja3 in residential_fingerprint_dispersion metadata and filters when ja3 is selected", async () => {
    const env = await handleInsights(
      {
        service_id: "svc-rfd-ja3",
        window_size_hrs: 1,
        baseline_hours: 24,
        detectors: ["residential_fingerprint_dispersion"],
      },
      {
        availableColumns: new Set(["ip", "ja4", "ja3", "asn", "p_type", "timestamp"]),
        availableHistoryHours: 48,
        windowTotalRequests: 500,
        baselineTotalRequests: 5000,
        selectedInputByDetector: { residential_fingerprint_dispersion: "ja3" },
        fpAggregateRowsByDetector: {
          residential_fingerprint_dispersion: [
            { fp: "ja3_res_fp", cipher: null, rfd_w_ips: 40, rfd_w_asns: 8, rfd_w_reqs: 120, rfd_b_ips: 2, rfd_b_asns: 2 },
          ],
        },
        fpAggregateRows: [],
      } as never,
    );
    const card = env.insights.find((c) => c.id === "residential_fingerprint_dispersion")!;
    expect(card.items).toHaveLength(1);
    expect(card.items[0].meta).toMatchObject({ ja3: "ja3_res_fp", filters: { ja3: "ja3_res_fp" } });
    expect(card.items[0].meta).not.toHaveProperty("ja4");
    expect((card.items[0].meta as { filters?: Record<string, unknown> }).filters).not.toHaveProperty("ja4");
  });
});

const AUTH_PATH_PATTERN = "login|signin|sign-in|log-in|auth|oauth|openid|token|sso|saml|session|account|password|passwd|passwrd|credential|xmlrpc|mfa|otp|2fa|verify"
  .replace(/[a-z]/g, (c) => `[${c}${c.toUpperCase()}]`);

function optNumCol(columns: ReadonlySet<string> | undefined, col: string): string {
  return !columns || columns.has(col) ? `"${col}"` : `CAST(NULL AS DOUBLE) AS "${col}"`;
}

function optStrCol(columns: ReadonlySet<string> | undefined, col: string): string {
  return !columns || columns.has(col) ? `"${col}"` : `'' AS "${col}"`;
}

function _old_url_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  const tbl = tableName;
  const wEsc = String(windowStartIso);
  const compUrlsQuery = !columns || (columns.has("url") && columns.has("resp_header_content_encoding"))
    ? `SELECT "url"
      FROM (SELECT DISTINCT "url" FROM ${tbl} WHERE "url" IS NOT NULL)
      WHERE regexp_matches("url", '\\.js|\\.css|\\.html|\\.json|\\.svg|\\.xml|\\.txt', 'i')`
    : `SELECT NULL::VARCHAR AS "url" WHERE FALSE`;
  const urlWhere = !columns || columns.has("url") ? `"url" IS NOT NULL AND "url" != ''` : "TRUE";
  return `
    WITH comp_urls AS (
      ${compUrlsQuery}
    ),
    base AS (
      SELECT ${optStrCol(columns, "url")}, ${optNumCol(columns, "status")}, ${optStrCol(columns, "cache")},
        ${optNumCol(columns, "elapsed")}, ${optNumCol(columns, "resp_bytes")}, ${optStrCol(columns, "ua")},
        ${optNumCol(columns, "ttl")}, ${optNumCol(columns, "hits")}, ${optNumCol(columns, "age")}, ${optNumCol(columns, "oretries")},
        (NOT regexp_matches(lower(COALESCE(${!columns || columns.has("resp_header_content_encoding") ? `"resp_header_content_encoding"` : "NULL::VARCHAR"}, '')), 'gzip|br|zstd|deflate') AND ${!columns || columns.has("resp_header_content_encoding") ? "TRUE" : "FALSE"}) AS uncompressed,
        CASE WHEN regexp_matches(lower(COALESCE(${!columns || columns.has("ua") ? `"ua"` : "''"}, '')), 'mobile|android|iphone|ipad') THEN 1.0 ELSE 0.0 END AS is_mobile,
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE ${urlWhere}
    )
    SELECT base."url",
      COUNT(*) FILTER (WHERE is_w) AS w_total,
      COUNT(*) FILTER (WHERE is_b) AS b_total,
      COUNT(elapsed) FILTER (WHERE is_w) AS w_lat_total,
      COUNT(elapsed) FILTER (WHERE is_b) AS b_lat_total,
      SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) FILTER (WHERE is_w) AS w_5xx,
      SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) FILTER (WHERE is_b) AS b_5xx,
      SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END) FILTER (WHERE is_w) AS w_4xx,
      regexp_matches(base."url", '${NEW_PROBE_PATTERN}') AS is_probe,
      ((lower(base."url") LIKE '%.jpg%' OR lower(base."url") LIKE '%.jpeg%' OR lower(base."url") LIKE '%.png%' OR lower(base."url") LIKE '%.gif%')
        AND lower(base."url") NOT LIKE '%auto=webp%' AND lower(base."url") NOT LIKE '%format=auto%'
        AND lower(base."url") NOT LIKE '%format=webp%' AND lower(base."url") NOT LIKE '%format=avif%') AS is_img,
      COUNT(*) FILTER (WHERE is_w AND status = 200) AS img_w_cnt,
      SUM(resp_bytes) FILTER (WHERE is_w AND status = 200) AS img_w_bytes,
      AVG(resp_bytes) FILTER (WHERE is_w AND status = 200) AS img_w_avg_bytes,
      SUM(is_mobile) FILTER (WHERE is_w AND status = 200) AS img_w_mobile,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql("cache", ["hit"])}) AS w_hits,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql("cache", ["hit"])}) AS b_hits,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql("cache", ["miss"])}) AS w_miss,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql("cache", ["miss"])}) AS b_miss,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql("cache", ["pass"])}) AS w_pass,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql("cache", ["pass"])}) AS b_pass,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0 AS w_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_b AND elapsed IS NOT NULL) / 1000.0 AS b_p95,
      ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0, 0) AS w_p99,
      ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0, 0) AS w_p50,
      ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / NULLIF(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL), 0), 1) AS w_tail_ratio,
      COUNT(*) FILTER (WHERE is_w AND status = 200 AND resp_bytes >= 1024 AND uncompressed AND base."url" IN (SELECT "url" FROM comp_urls)) AS pcr_w_uncomp,
      COUNT(*) FILTER (WHERE is_w AND status = 200 AND resp_bytes >= 1024 AND base."url" IN (SELECT "url" FROM comp_urls)) AS pcr_w_total,
      COUNT(*) FILTER (WHERE is_b AND status = 200 AND resp_bytes >= 1024 AND uncompressed AND base."url" IN (SELECT "url" FROM comp_urls)) AS pcr_b_uncomp,
      COUNT(*) FILTER (WHERE is_b AND status = 200 AND resp_bytes >= 1024 AND base."url" IN (SELECT "url" FROM comp_urls)) AS pcr_b_total,
      COUNT(*) FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_cnt,
      AVG("ttl") FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_avg_ttl,
      AVG("hits") FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_avg_hits,
      AVG("age") FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_avg_age,
      COUNT(*) FILTER (WHERE is_w AND "oretries" > 0) AS oret_w_cnt,
      AVG("oretries") FILTER (WHERE is_w AND "oretries" > 0) AS oret_w_avg,
      MAX("oretries") FILTER (WHERE is_w AND "oretries" > 0) AS oret_w_max
    FROM base
    GROUP BY base."url"
    HAVING COUNT(*) FILTER (WHERE is_w) >= 3
      OR (regexp_matches(base."url", '${NEW_PROBE_PATTERN}') AND COUNT(*) FILTER (WHERE is_w) > 0 AND COUNT(*) FILTER (WHERE is_b) = 0)
      OR (
        (lower(base."url") LIKE '%.jpg%' OR lower(base."url") LIKE '%.jpeg%' OR lower(base."url") LIKE '%.png%' OR lower(base."url") LIKE '%.gif%')
        AND lower(base."url") NOT LIKE '%auto=webp%' AND lower(base."url") NOT LIKE '%format=auto%'
        AND lower(base."url") NOT LIKE '%format=webp%' AND lower(base."url") NOT LIKE '%format=avif%'
        AND COALESCE(SUM(resp_bytes) FILTER (WHERE is_w AND status = 200), 0) > 524288
      )
  `;
}

function _old_ip_security_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
  windowOnly = false,
): string {
  const tbl = tableName;
  const wEsc = String(windowStartIso);
  const hasEdgeSid = !columns || columns.has("edge_sid");
  const csExpr = hasEdgeSid ? `NULLIF("edge_sid", '') AS cs` : `CAST(NULL AS VARCHAR) AS cs`;
  const ipWhere = !columns || columns.has("ip") ? `"ip" IS NOT NULL AND "ip" != ''` : "TRUE";
  const urlExpr = !columns || columns.has("url") ? '"url"' : "''";
  return `
    WITH base AS (
      SELECT ${optStrCol(columns, "ip")}, ${optStrCol(columns, "url")}, ${optNumCol(columns, "status")},
        ${optStrCol(columns, "referer")},
        ${optNumCol(columns, "req_header_bytes")},
        ${optNumCol(columns, "conn_requests")},
        ${csExpr},
        (epoch_ms("timestamp") // 1000)::BIGINT AS sec,
        (${urlExpr} IS NOT NULL AND ${urlExpr} != '' AND regexp_matches(${urlExpr}, '${NEW_PROBE_PATTERN}')) AS is_sensitive,
        (${urlExpr} IS NOT NULL AND ${urlExpr} != '' AND regexp_matches(${urlExpr}, '${AUTH_PATH_PATTERN}')) AS is_auth,
        (${urlExpr} IS NOT NULL AND ${urlExpr} LIKE '/%/%/%' AND ${urlExpr} NOT LIKE '%.%') AS is_deep,
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE ${ipWhere}
    )
    SELECT "ip",
      COUNT(*) FILTER (WHERE is_sensitive) AS ls_hits,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_sensitive) AS ls_distinct,
      MIN(sec) FILTER (WHERE is_sensitive) AS ls_min_sec,
      MAX(sec) FILTER (WHERE is_sensitive) AS ls_max_sec,
      COUNT(*) FILTER (WHERE is_w AND is_auth AND status IN (401, 403)) AS ce_w_denied,
      COUNT(*) FILTER (WHERE is_b AND is_auth AND status IN (401, 403)) AS ce_b_denied,
      COUNT(*) FILTER (WHERE is_w AND is_auth) AS ce_w_attempts,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND is_auth) AS ce_w_paths,
      COUNT(*) FILTER (WHERE is_w) AS w_total,
      COUNT(*) FILTER (WHERE is_b) AS b_total,
      COUNT(*) FILTER (WHERE is_w AND status = 404) AS cd_w_404,
      COUNT(*) FILTER (WHERE is_b AND status = 404) AS cd_b_404,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND status = 404) AS cd_distinct_404,
      AVG("req_header_bytes") FILTER (WHERE is_w) AS rsa_w_avg,
      AVG("req_header_bytes") FILTER (WHERE is_b) AS rsa_b_avg,
      COUNT(*) FILTER (WHERE is_w AND is_deep AND ("referer" IS NULL OR "referer" = '' OR "referer" = '-')) AS odc_w_reqs,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND is_deep AND ("referer" IS NULL OR "referer" = '' OR "referer" = '-')) AS odc_w_urls,
      COUNT(*) FILTER (WHERE is_b AND is_deep AND ("referer" IS NULL OR "referer" = '' OR "referer" = '-')) AS odc_b_reqs,
      COUNT(DISTINCT cs) FILTER (WHERE is_w AND cs IS NOT NULL AND cs != '') AS sh_w_sessions,
      COUNT(*) FILTER (WHERE is_w AND cs IS NOT NULL AND cs != '') AS sh_w_reqs,
      COUNT(DISTINCT cs) FILTER (WHERE is_b AND cs IS NOT NULL AND cs != '') AS sh_b_sessions,
      COUNT(*) FILTER (WHERE is_w AND "conn_requests" > 0) AS ca_w_cnt,
      MAX("conn_requests") FILTER (WHERE is_w AND "conn_requests" > 0) AS ca_w_max,
      AVG("conn_requests") FILTER (WHERE is_w AND "conn_requests" > 0) AS ca_w_avg,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY "conn_requests") FILTER (WHERE is_b AND "conn_requests" > 0) AS ca_b_p95
    FROM base
    GROUP BY "ip"
    HAVING COUNT(*) FILTER (WHERE is_w) >= 5 OR COUNT(*) FILTER (WHERE is_sensitive) >= ${windowOnly ? 1 : 5}
  `;
}

function normalizeRows(rows: Record<string, unknown>[], sortKey: string) {
  return rows
    .map((r) => {
      const copy: Record<string, unknown> = { ...r };
      for (const k of Object.keys(copy)) {
        if (k.startsWith("pcr_")) copy[k] = Number(copy[k]);
      }
      return copy;
    })
    .sort((a, b) => String(a[sortKey] ?? "").localeCompare(String(b[sortKey] ?? "")));
}

describe("Insights SQL Optimization Exact Parity", () => {
  const engine = getDuckDBEngine();

  it("maintains strict SQL parity on optimized URL and IP aggregations with unicode edge cases and partial columns", async () => {
    await engine.reset();
    await engine.executeSql(`
      DROP VIEW IF EXISTS requests;
      CREATE TABLE requests AS
      SELECT
        CASE
          WHEN range % 6 = 0 THEN '/auth/login'
          WHEN range % 6 = 1 THEN '/api/xmlrpc'
          WHEN range % 6 = 2 THEN '/app/bundle.JS'
          WHEN range % 6 = 3 THEN '/toKen/Key'
          WHEN range % 6 = 4 THEN '/paſswd/ſso'
          ELSE '/images/test.jpg'
        END AS "url",
        '192.0.2.' || (range % 10) AS ip,
        CASE WHEN range % 10 = 0 THEN 401 WHEN range % 10 = 1 THEN 403 ELSE 200 END AS status,
        CASE WHEN range % 3 = 0 THEN 'gzip' ELSE 'identity' END AS resp_header_content_encoding,
        'Mozilla/5.0' AS ua,
        '' AS referer,
        0 AS req_header_bytes,
        0 AS conn_requests,
        10 AS elapsed,
        1024 AS resp_bytes,
        'MISS' AS cache,
        0 AS ttl, 0 AS hits, 0 AS age, 0 AS oretries,
        '' AS edge_sid,
        CASE WHEN range % 2 = 0 THEN 1 ELSE 0.5 END AS _sample_weight,
        epoch_ms(1704067200000 + range) AS "timestamp"
      FROM range(200)
    `);

    const colsNoCe = new Set(["url", "ip", "status", "elapsed", "resp_bytes", "cache"]);
    const colsNoUrl = new Set(["ip", "status", "req_header_bytes"]);
    const colsNoIp = new Set(["url", "status"]);
    const colsFull = undefined;

    for (const cols of [colsFull, colsNoCe, colsNoUrl, colsNoIp]) {
      for (const sampled of [false, true]) {
        for (const [oldFn, newFn, sortKey] of [
          [_old_url_aggregates, _coalesced_url_aggregates, "url"] as const,
          [_old_ip_security_aggregates, _coalesced_ip_security_aggregates, "ip"] as const,
        ]) {
          const sqlOld = oldFn("requests", "2024-01-01T00:00:00Z", cols);
          const sqlNew = newFn("requests", "2024-01-01T00:00:00Z", cols);
          const qOld = sampled ? weightInsightAggregateSql(sqlOld) : sqlOld;
          const qNew = sampled ? weightInsightAggregateSql(sqlNew) : sqlNew;
          const resOld = normalizeRows(await engine.executeSql(qOld), sortKey);
          const resNew = normalizeRows(await engine.executeSql(qNew), sortKey);
          expect(resNew).toEqual(resOld);
        }
      }
    }
  });

  it("maintains strict SQL parity on stale_browser aggregates including Unicode, Chrome/ variants, and sampled weighting", async () => {
    await engine.executeSql("DROP TABLE IF EXISTS requests");
    await engine.reset();
    await engine.executeSql(`
      DROP VIEW IF EXISTS requests;
      CREATE TABLE requests AS
      -- 520 window + 40 baseline rows for Chrome 120 (stale), with mixed case/non-Chrome prefix and NULL/empty UAs
      SELECT
        'Mozilla/5.0 Chrome/foo Chrome/120.1 Safari/537.36' AS ua,
        CASE WHEN range % 50 = 0 THEN NULL ELSE '198.51.100.' || (range % 25) END AS ip,
        CASE WHEN range % 4 = 0 THEN 1.0 ELSE 0.5 END AS _sample_weight,
        epoch_ms(1704067200000 + (range - 40) * 1000) AS "timestamp"
      FROM range(560)
      UNION ALL
      -- 250 window rows * weight 2.5 = 625 weighted for Chrome 118 (only crosses 500 threshold when weighted)
      SELECT
        'Mozilla/5.0 Chrome/118.0.0.0' AS ua,
        '203.0.113.' || (range % 10) AS ip,
        2.5 AS _sample_weight,
        epoch_ms(1704067200000 + range * 1000) AS "timestamp"
      FROM range(250)
      UNION ALL
      -- 600 window rows for Chrome 099 (leading zero string preserved)
      SELECT
        'Mozilla/5.0 Chrome/099.4' AS ua,
        '192.0.2.' || (range % 7) AS ip,
        1.0 AS _sample_weight,
        epoch_ms(1704067200000 + range * 1000) AS "timestamp"
      FROM range(600)
      UNION ALL
      -- 600 window rows for Chrome 130 with Unicode chars not matching bot/crawler/spider
      SELECT
        'Mozilla/5.0 Chrome/130.9 Kſİ' AS ua,
        '192.0.2.' || (range % 12) AS ip,
        1.0 AS _sample_weight,
        epoch_ms(1704067200000 + range * 1000) AS "timestamp"
      FROM range(600)
      UNION ALL
      -- Excluded: bot, crawler, spider, Chrome 131+, lowercase chrome/, no dot, NULL, empty, NULL timestamp
      SELECT ua, '192.0.2.200' AS ip, 1.0 AS _sample_weight, ts
      FROM (
        VALUES
          ('Chrome/120.0 bot', epoch_ms(1704067200000)),
          ('Chrome/120.0 BoT', epoch_ms(1704067200000)),
          ('Chrome/120.0 CRAWLER', epoch_ms(1704067200000)),
          ('Chrome/120.0 Spider/1.0', epoch_ms(1704067200000)),
          ('Chrome/120.0 BÖT', epoch_ms(1704067200000)),
          ('Chrome/131.0', epoch_ms(1704067200000)),
          ('chrome/120.0', epoch_ms(1704067200000)),
          ('Chrome/120', epoch_ms(1704067200000)),
          (NULL, epoch_ms(1704067200000)),
          ('', epoch_ms(1704067200000)),
          ('Chrome/121.0', NULL)
      ) AS v(ua, ts), range(510)
    `);

    for (const cols of [undefined, new Set(["ua", "ip"]), new Set(["ua"]), new Set(["ip"])]) {
      for (const sampled of [false, true]) {
        const sqlOld = _old_stale_browser_aggregates("requests", "2024-01-01T00:00:00Z", cols);
        const sqlNew = _coalesced_stale_browser_aggregates("requests", "2024-01-01T00:00:00Z", cols);
        const qOld = sampled ? weightInsightAggregateSql(sqlOld) : sqlOld;
        const qNew = sampled ? weightInsightAggregateSql(sqlNew) : sqlNew;
        const resOld = await engine.executeSql(qOld);
        const resNew = await engine.executeSql(qNew);
        expect(resNew).toEqual(resOld);
        if (!cols || (cols.has("ua") && cols.has("ip"))) {
          const labels = resNew.map((r) => r.label);
          expect(labels).toContain("Chrome 120");
          expect(labels).toContain("Chrome 099");
          expect(labels).toContain("Chrome 130");
          expect(labels).not.toContain("Chrome 131");
          expect(labels).not.toContain("Chrome 121");
          if (sampled) {
            expect(labels).toContain("Chrome 118");
          } else {
            expect(labels).not.toContain("Chrome 118");
          }
        }
      }
    }
  });

  it("maintains strict SQL parity on cadence aggregates across ip/ja4/ja3 modes and edge cases", async () => {
    await engine.executeSql("DROP TABLE IF EXISTS requests");
    await engine.reset();
    const w0 = 1704067200000;
    await engine.executeSql(`
      DROP VIEW IF EXISTS requests;
      CREATE TABLE requests AS
      -- Slow ja4/ip beacon: 15 events every 10s, mixed human UAs (NULL, '', 'App/1', 'App/2'), plus bot noise and pre-window rows
      SELECT
        '198.51.100.1' AS ip,
        'ja4_slow' AS ja4,
        'ja3_slow' AS ja3,
        CASE WHEN range % 4 = 0 THEN NULL WHEN range % 4 = 1 THEN '' WHEN range % 4 = 2 THEN 'App/1' ELSE 'App/2' END AS ua,
        epoch_ms(${w0} + range * 10000) AS "timestamp"
      FROM range(15)
      UNION ALL
      -- Bot UA rows on same entity with tight burst (must be ignored before span_s, n_events, secs, distinct_ua, distinct_ip)
      SELECT '198.51.100.1', 'ja4_slow', 'ja3_slow', 'Googlebot/2.1', epoch_ms(${w0} + range * 100) FROM range(30)
      UNION ALL
      -- Pre-window row (must be ignored)
      SELECT '198.51.100.1', 'ja4_slow', 'ja3_slow', 'App/1', epoch_ms(${w0} - 10000)
      UNION ALL
      -- NULL timestamp row (must be ignored)
      SELECT '198.51.100.1', 'ja4_slow', 'ja3_slow', 'App/1', NULL
      UNION ALL
      -- Fast ja4 beacon across multiple IPs (including NULL and '' ip) + bot-only IP that must not count in distinct_ip
      SELECT
        CASE WHEN range % 5 = 0 THEN NULL WHEN range % 5 = 1 THEN '' ELSE '203.0.113.' || (range % 4) END,
        'ja4_fast',
        'ja3_fast',
        'CustomClient/1',
        epoch_ms(${w0} + range * 2000)
      FROM range(20)
      UNION ALL
      SELECT '203.0.113.250', 'ja4_fast', 'ja3_fast', 'StatusCake Monitor', epoch_ms(${w0} + range * 1000) FROM range(5)
      UNION ALL
      -- IP beacon with 18 events every 3s (mean_gap in [1, 5), modal_frac = 1.0)
      SELECT '198.51.100.2', 'ja4_ip_fast', 'ja3_ip_fast', 'Client/2', epoch_ms(${w0} + range * 3000) FROM range(18)
      UNION ALL
      -- span_s = 0 (14 events in same second) -> must be excluded cleanly
      SELECT '198.51.100.3', 'ja4_zero_span', 'ja3_zero_span', 'Client/3', epoch_ms(${w0} + 5000 + range) FROM range(14)
      UNION ALL
      -- Rate >= 2.0 req/s (20 events in 8s) -> must be excluded
      SELECT '198.51.100.4', 'ja4_burst', 'ja3_burst', 'Client/4', epoch_ms(${w0} + range * 400) FROM range(20)
      UNION ALL
      -- NULL and empty entity keys -> must be excluded
      SELECT NULL, NULL, NULL, 'Client/5', epoch_ms(${w0} + range * 10000) FROM range(15)
      UNION ALL
      SELECT '', '', '', 'Client/6', epoch_ms(${w0} + range * 10000) FROM range(15)
      UNION ALL
      -- Distinct-second count too low (< 12 gaps) because events share seconds -> must be excluded
      SELECT '198.51.100.5', 'ja4_few_secs', 'ja3_few_secs', 'Client/7', epoch_ms(${w0} + (range // 2) * 10000) FROM range(14)
    `);

    const colCases: Record<"ip" | "ja4" | "ja3", (ReadonlySet<string> | undefined)[]> = {
      ip: [undefined, new Set(["ip", "ua"]), new Set(["ip"]), new Set(["ua"])],
      ja4: [undefined, new Set(["ja4", "ip", "ua"]), new Set(["ja4", "ip"]), new Set(["ja4"])],
      ja3: [undefined, new Set(["ja3", "ip", "ua"]), new Set(["ja3", "ip"]), new Set(["ja3"])],
    };

    for (const mode of ["ip", "ja4", "ja3"] as const) {
      for (const cols of colCases[mode]) {
        const resOld = await engine.executeSql(_old_cadence_aggregates("requests", "2024-01-01T00:00:00Z", mode, cols));
        const resNew = await engine.executeSql(_coalesced_cadence_aggregates("requests", "2024-01-01T00:00:00Z", mode, cols));
        expect(resNew).toEqual(resOld);
        if (!cols || (mode === "ip" ? cols.has("ip") : (cols.has(mode) && cols.has("ip")))) {
          const hasUa = !cols || cols.has("ua");
          if (mode === "ip") {
            if (hasUa) {
              expect(resNew.map((r) => r.entity).sort()).toEqual(["198.51.100.1", "198.51.100.2"]);
              const slow = resNew.find((r) => r.entity === "198.51.100.1");
              expect(Number(slow?.distinct_ua)).toBe(3);
              expect(Number(slow?.n_events)).toBe(15);
            } else {
              // Without ua, Googlebot burst rows on 198.51.100.1 are kept and break cadence.
              expect(resNew.map((r) => r.entity)).toEqual(["198.51.100.2"]);
              expect(Number(resNew[0]?.distinct_ua)).toBe(1);
            }
          } else if (hasUa) {
            expect(resNew.map((r) => r.entity).sort()).toEqual([`${mode}_fast`, `${mode}_ip_fast`, `${mode}_slow`]);
            const fast = resNew.find((r) => r.entity === `${mode}_fast`);
            // '' (from NULL and '') plus 203.0.113.0..3 = 5 distinct values.
            expect(Number(fast?.distinct_ip)).toBe(5);
            expect(Number(fast?.n_events)).toBe(20);
          } else {
            expect(resNew.map((r) => r.entity).sort()).toEqual([`${mode}_fast`, `${mode}_ip_fast`]);
            const fast = resNew.find((r) => r.entity === `${mode}_fast`);
            // Without ua, bot-only IP 203.0.113.250 is kept alongside the 5 human/null/empty IPs.
            expect(Number(fast?.distinct_ip)).toBe(6);
            expect(Number(fast?.n_events)).toBe(25);
          }
          expect(resNew.find((r) => String(r.entity).includes("zero_span"))).toBeUndefined();
          expect(resNew.find((r) => String(r.entity).includes("burst"))).toBeUndefined();
          expect(resNew.find((r) => String(r.entity).includes("few_secs"))).toBeUndefined();
        }
      }
    }

    // Empty meta short-circuit: no surviving entities
    await engine.executeSql(`
      DELETE FROM requests WHERE "timestamp" >= epoch_ms(${w0});
      INSERT INTO requests VALUES ('198.51.100.9', 'ja4_only_one', 'ja3_only_one', 'Client/1', epoch_ms(${w0}));
    `);
    for (const mode of ["ip", "ja4", "ja3"] as const) {
      const resOld = await engine.executeSql(_old_cadence_aggregates("requests", "2024-01-01T00:00:00Z", mode));
      const resNew = await engine.executeSql(_coalesced_cadence_aggregates("requests", "2024-01-01T00:00:00Z", mode));
      expect(resNew).toEqual([]);
      expect(resNew).toEqual(resOld);
    }
    await engine.executeSql("DROP TABLE IF EXISTS requests");
    await engine.reset();
  });
});

const OLD_REPEATED_BOT_UA_PATTERN = [
  "googlebot", "bingbot", "slurp", "duckduckbot", "baiduspider", "yandexbot", "applebot",
  "uptimerobot", "pingdom", "statuscake", "datadoghq", "newrelic", "ahrefsbot", "semrushbot",
  "gptbot", "claudebot", "ccbot", "facebookexternalhit", "bot", "crawler", "spider", "monitor",
].join("|").replace(/[a-z]/g, (c) => `[${c}${c.toUpperCase()}]`);

function _old_stale_browser_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  if (columns && (!columns.has("ua") || !columns.has("ip"))) {
    return "SELECT NULL::VARCHAR AS label WHERE FALSE";
  }
  const tbl = tableName;
  const wEsc = String(windowStartIso);
  return `
    WITH distinct_uas AS (
      SELECT "ua", lower("ua") AS l_ua
      FROM (SELECT DISTINCT "ua" FROM ${tbl} WHERE "ua" IS NOT NULL AND contains(lower("ua"), 'chrome'))
    ),
    stale_uas AS (
      SELECT "ua", chrome_version
      FROM (
        SELECT "ua", regexp_extract("ua", 'Chrome/([0-9]+)\\.', 1) AS chrome_version
        FROM distinct_uas
        WHERE contains(l_ua, 'chrome')
          AND NOT contains(l_ua, 'bot')
          AND NOT contains(l_ua, 'crawler')
          AND NOT contains(l_ua, 'spider')
      )
      WHERE chrome_version IS NOT NULL AND chrome_version != '' AND CAST(chrome_version AS INTEGER) < 131
    ),
    ua_parsed AS (
      SELECT t."ip", s.chrome_version,
        (t.timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (t.timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl} t
      JOIN stale_uas s ON t."ua" = s."ua"
    )
    SELECT 'Chrome ' || chrome_version AS label,
      COUNT(*) FILTER (WHERE is_w) AS w_reqs,
      COUNT(DISTINCT "ip") FILTER (WHERE is_w) AS w_ips,
      COALESCE(COUNT(*) FILTER (WHERE is_b), 0) AS b_reqs
    FROM ua_parsed
    GROUP BY chrome_version
    HAVING COUNT(*) FILTER (WHERE is_w) >= 500
    ORDER BY w_reqs DESC
  `;
}

function _old_cadence_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  mode: "ip" | "ja4" | "ja3" = "ip",
  columns?: ReadonlySet<string>,
): string {
  const isIp = mode === "ip";
  if (columns && (isIp ? !columns.has("ip") : (!columns.has(mode) || !columns.has("ip")))) {
    return "SELECT NULL::VARCHAR AS entity WHERE FALSE";
  }
  const tbl = tableName;
  const wEsc = String(windowStartIso);
  const fpIdent = mode === "ja3" ? '"ja3"' : '"ja4"';
  const keySelect = isIp ? '"ip"' : `COALESCE(${fpIdent}, '')`;
  const keyWhere = isIp
    ? `"ip" IS NOT NULL AND "ip" != ''`
    : `${fpIdent} IS NOT NULL AND ${fpIdent} != ''`;
  const hasUa = !columns || columns.has("ua");
  const uaVal = hasUa ? 'COALESCE("ua", \'\')' : "''";
  const divSelect = isIp ? uaVal : 'COALESCE("ip", \'\')';
  const divAlias = isIp ? "distinct_ua" : "distinct_ip";
  return `
    WITH win_rows AS (
      SELECT ${keySelect} AS entity,
        (epoch_ms("timestamp") // 1000)::BIGINT AS sec,
        ${divSelect} AS div_val,
        ${uaVal} AS ua_val
      FROM ${tbl}
      WHERE "timestamp" >= CAST('${wEsc}' AS TIMESTAMPTZ)
        AND ${keyWhere}
    ),
    bot_uas AS (
      SELECT ua_str
      FROM (SELECT DISTINCT CAST(ua_val AS VARCHAR) AS ua_str FROM win_rows WHERE ua_val IS NOT NULL)
      WHERE regexp_matches(ua_str, '${OLD_REPEATED_BOT_UA_PATTERN}')
    ),
    kept AS (
      SELECT w.entity, w.sec, w.div_val
      FROM win_rows w
      LEFT JOIN bot_uas b ON CAST(w.ua_val AS VARCHAR) = b.ua_str
      WHERE b.ua_str IS NULL
    ),
    meta AS (
      SELECT entity,
        COUNT(DISTINCT div_val) AS ${divAlias},
        COUNT(*) AS n_events,
        (MAX(sec) - MIN(sec)) AS span_s
      FROM kept
      GROUP BY entity
      HAVING COUNT(*) >= 13
        AND (COUNT(*) * 1.0 / NULLIF(MAX(sec) - MIN(sec), 0)) < 2.0
    ),
    secs AS (
      SELECT k.entity, k.sec
      FROM kept k
      JOIN meta d USING(entity)
      GROUP BY k.entity, k.sec
    ),
    gaps AS (
      SELECT entity, sec - LAG(sec) OVER (PARTITION BY entity ORDER BY sec) AS gap
      FROM secs
    ),
    g AS (
      SELECT entity, gap FROM gaps WHERE gap IS NOT NULL
    ),
    agg AS (
      SELECT entity,
        COUNT(*) AS n_gaps,
        AVG(gap) AS mean_gap,
        VAR_SAMP(gap) AS var_gap,
        STDDEV_SAMP(gap) AS sd_gap,
        MODE(gap) AS mode_gap
      FROM g
      GROUP BY entity
      HAVING COUNT(*) >= 12
    ),
    modal AS (
      SELECT g.entity, AVG(CASE WHEN abs(g.gap - a.mode_gap) <= 1 THEN 1.0 ELSE 0.0 END) AS modal_frac
      FROM g
      JOIN agg a USING(entity)
      GROUP BY g.entity
    )
    SELECT a.entity,
      a.n_gaps,
      d.n_events,
      ROUND(a.mean_gap, 2) AS avg_interval,
      ROUND(a.sd_gap, 2) AS stddev_interval,
      ROUND(sqrt(GREATEST(a.var_gap - 1.0/12.0, 0)) / NULLIF(a.mean_gap, 0), 3) AS cv_corr,
      ROUND(m.modal_frac, 3) AS modal_frac,
      d.${divAlias},
      d.span_s,
      a.mode_gap
    FROM agg a
    JOIN modal m USING(entity)
    JOIN meta d USING(entity)
    WHERE a.n_gaps >= 12
      AND (d.n_events * 1.0 / NULLIF(d.span_s, 0)) < 2.0
      AND (
        (a.mean_gap >= 5 AND sqrt(GREATEST(a.var_gap - 1.0/12.0, 0)) / NULLIF(a.mean_gap, 0) < 0.3 AND m.modal_frac >= 0.6)
        OR (a.mean_gap >= 1 AND a.mean_gap < 5 AND m.modal_frac >= 0.85)
      )
    ORDER BY m.modal_frac DESC, a.n_gaps DESC
    LIMIT 15
  `;
}

describe("R76 exact SQL parity in DuckDB-WASM", () => {
  it("_coalesced_asn_metro_aggregates matches legacy HAVING semantics", async () => {
    const engine = getDuckDBEngine();
    await engine.reset();
    const wIso = "2027-01-15T12:00:00Z";
    const wMs = Date.parse(wIso);
    await engine.executeSql(`
      DROP VIEW IF EXISTS requests;
      DROP TABLE IF EXISTS requests;
      CREATE TABLE requests AS
      SELECT epoch_ms(${wMs} + range * 1000) AS "timestamp", ${wMs} + range * 1000 AS ts_ms, 1001::BIGINT AS "asn", 501::BIGINT AS "metro", 100000::DOUBLE AS "tcp_rtt", 'US' AS "country" FROM range(25)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 1001::BIGINT, 501::BIGINT, 40000::DOUBLE, 'US' FROM range(60)
      UNION ALL SELECT epoch_ms(${wMs} + range * 1000), ${wMs} + range * 1000, 1002::BIGINT, 502::BIGINT, 50000::DOUBLE, 'US' FROM range(25)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 1002::BIGINT, 502::BIGINT, 35000::DOUBLE, 'US' FROM range(60)
      UNION ALL SELECT epoch_ms(${wMs} + range * 1000), ${wMs} + range * 1000, 1003::BIGINT, 503::BIGINT, 120000::DOUBLE, 'US' FROM range(25)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 1003::BIGINT, 503::BIGINT, 105000::DOUBLE, 'US' FROM range(60)
      UNION ALL SELECT epoch_ms(${wMs} + range * 1000), ${wMs} + range * 1000, 1004::BIGINT, 504::BIGINT, 40000::DOUBLE, 'US' FROM range(25)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 1004::BIGINT, 504::BIGINT, 22000::DOUBLE, 'US' FROM range(60)
      UNION ALL SELECT epoch_ms(${wMs} + range * 1000), ${wMs} + range * 1000, 1005::BIGINT, 505::BIGINT, 200000::DOUBLE, 'US' FROM range(19)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 1005::BIGINT, 505::BIGINT, 20000::DOUBLE, 'US' FROM range(60)
      UNION ALL SELECT epoch_ms(${wMs} + range * 1000), ${wMs} + range * 1000, 1006::BIGINT, 506::BIGINT, 200000::DOUBLE, 'US' FROM range(25)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 1006::BIGINT, 506::BIGINT, 20000::DOUBLE, 'US' FROM range(49)
      UNION ALL SELECT epoch_ms(${wMs} + range * 1000), ${wMs} + range * 1000, 1007::BIGINT, 507::BIGINT, 200000::DOUBLE, 'US' FROM range(25)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 1007::BIGINT, 507::BIGINT, 100000::DOUBLE, 'US' FROM range(60)
    `);

    const legacySql = `
      WITH base AS (
        SELECT "asn", "metro", "tcp_rtt",
          (timestamp < CAST('${wIso}' AS TIMESTAMPTZ)) AS is_b,
          (timestamp >= CAST('${wIso}' AS TIMESTAMPTZ)) AS is_w
        FROM requests
        WHERE "asn" IS NOT NULL AND "metro" IS NOT NULL AND "tcp_rtt" > 0 AND "country" = 'US'
      )
      SELECT "asn", "metro",
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_w) / 1000.0 AS w_med,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_b) / 1000.0 AS b_med,
        COUNT(*) FILTER (WHERE is_w) AS w_total,
        COUNT(*) FILTER (WHERE is_b) AS b_total
      FROM base
      GROUP BY "asn", "metro"
      HAVING COUNT(*) FILTER (WHERE is_w) >= 20
        AND COUNT(*) FILTER (WHERE is_b) >= 50
        AND PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_w) / 1000.0 >=
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_b) / 1000.0 * 1.5
        AND PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_w) / 1000.0 -
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_b) / 1000.0 >= 20
      ORDER BY (w_med - b_med) DESC
      LIMIT 15
    `;
    try {
      const actual = await engine.executeSql(_coalesced_asn_metro_aggregates("requests", wIso));
      const expected = await engine.executeSql(legacySql);
      expect(actual).toEqual(expected);
      expect(actual.map((r) => Number(r.asn))).toEqual([1007, 1001]);

      const winOnly = await engine.executeSql(_coalesced_asn_metro_aggregates("requests", wIso, undefined, true));
      expect(winOnly.map((r) => Number(r.asn))).toEqual([1006, 1007, 1003, 1001, 1002, 1004]);
    } finally {
      await engine.executeSql("DROP TABLE IF EXISTS requests");
    }
  });

  it("_coalesced_crawler_disparity_aggregates matches legacy join semantics and avoids row multiplication", async () => {
    const engine = getDuckDBEngine();
    await engine.reset();
    const wIso = "2027-01-15T12:00:00Z";
    const wMs = Date.parse(wIso);
    await engine.executeSql(`
      DROP VIEW IF EXISTS requests;
      DROP TABLE IF EXISTS requests;
      CREATE TABLE requests AS
      SELECT epoch_ms(${wMs} + range * 1000) AS "timestamp", ${wMs} + range * 1000 AS ts_ms, 'AlphaBot/1.0 (+https://alphacorp.example/bot)' AS "ua", '-' AS "referer", '10.0.0.1' AS "ip", 50000::BIGINT AS "resp_bytes" FROM range(250)
      UNION ALL SELECT epoch_ms(${wMs} - 3600000 + range * 1000), ${wMs} - 3600000 + range * 1000, 'AlphaBot/1.0 (+https://alphacorp.example/bot)', '-', '10.0.0.1', 20000::BIGINT FROM range(100)
      UNION ALL SELECT epoch_ms(${wMs} + range * 1000), ${wMs} + range * 1000, 'ZetaCrawler/2.0', '-', '10.0.0.2', 10000::BIGINT FROM range(80)
      UNION ALL SELECT * FROM (VALUES
        (epoch_ms(${wMs} + 1000), ${wMs} + 1000, 'Mozilla/5.0', 'https://alpha.example/a', '20.0.0.1', 1000::BIGINT),
        (epoch_ms(${wMs} + 2000), ${wMs} + 2000, 'Mozilla/5.0', 'https://alpho.example/b', '20.0.0.1', 1000::BIGINT),
        (epoch_ms(${wMs} + 3000), ${wMs} + 3000, 'Mozilla/5.0', 'https://alphacorp.example/c', '20.0.0.1', 1000::BIGINT),
        (epoch_ms(${wMs} + 4000), ${wMs} + 4000, 'Alpha-User/1.0', NULL, '20.0.0.1', 1000::BIGINT),
        (epoch_ms(${wMs} + 5000), ${wMs} + 5000, 'Mozilla/5.0', NULL, '20.0.0.9', 1000::BIGINT),
        (epoch_ms(${wMs} - 1000), ${wMs} - 1000, 'Mozilla/5.0', 'https://alpha.example/old', '20.0.0.1', 1000::BIGINT),
        (epoch_ms(${wMs} - 2000), ${wMs} - 2000, 'Mozilla/5.0', 'https://alphaz.example/old', '20.0.0.2', 1000::BIGINT)
      )
    `);

    const legacySql = `
      WITH ua_agg AS (
        SELECT "ua",
          COUNT(*) FILTER (WHERE is_w) AS w_cnt,
          COUNT(*) FILTER (WHERE is_b) AS b_cnt,
          CAST(COALESCE(SUM(COALESCE("resp_bytes", 0)) FILTER (WHERE is_w), 0) AS BIGINT) AS w_bytes,
          CAST(COALESCE(SUM(COALESCE("resp_bytes", 0)) FILTER (WHERE is_b), 0) AS BIGINT) AS b_bytes
        FROM (
          SELECT "ua", "resp_bytes",
            (timestamp >= CAST('${wIso}' AS TIMESTAMPTZ)) AS is_w,
            (timestamp < CAST('${wIso}' AS TIMESTAMPTZ)) AS is_b
          FROM requests
        )
        GROUP BY "ua"
      ),
      site_win AS (
        SELECT GREATEST(CAST(COALESCE(SUM(w_bytes), 0) AS BIGINT), 1) AS total_site_bytes FROM ua_agg
      ),
      ua_extracted AS (
        SELECT "ua", l_ua, w_cnt, b_cnt, w_bytes, b_bytes,
          regexp_extract(
            l_ua,
            '([a-z0-9_.-]*(bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|other|preview)[a-z0-9_.-]*|headless[a-z0-9_.-]*|python-[a-z0-9_.-]+|go-http-client|curl|wget|scrapy|aiohttp|httpx|okhttp|axios)',
            1
          ) AS raw_tok,
          regexp_extract(l_ua, 'http[s]*://(www\\.)*([^/.:;\\s)]+)', 2) AS ua_dom,
          regexp_extract(l_ua, '([a-z0-9]+)-(user|externalfetcher)', 1) AS user_fetcher_stem
        FROM (SELECT "ua", lower("ua") AS l_ua, w_cnt, b_cnt, w_bytes, b_bytes FROM ua_agg WHERE "ua" IS NOT NULL)
      ),
      ua_info AS (
        SELECT "ua", w_cnt, b_cnt, w_bytes, b_bytes, raw_tok, ua_dom, user_fetcher_stem,
          (raw_tok != '') AS is_crawler,
          (raw_tok = '') AS is_human,
          NULLIF(
            regexp_replace(
              raw_tok,
              '(-searchbot|-assistbot|-externalagent|-extended|-user|searchbot|assistbot|externalagent|extended|crawler|spider|slurp|archiver|scraper|preview|other|bot).*$',
              ''
            ),
            ''
          ) AS stem
        FROM ua_extracted
      ),
      crawler_traffic AS (
        SELECT COALESCE(stem, raw_tok) AS bot_stem,
          MIN(raw_tok) FILTER (WHERE w_cnt > 0) AS raw_tok,
          ANY_VALUE("ua") FILTER (WHERE w_cnt > 0) AS sample_ua,
          MAX(ua_dom) FILTER (WHERE w_cnt > 0) AS ua_dom,
          CAST(COALESCE(SUM(w_cnt), 0) AS BIGINT) AS w_crawls,
          CAST(COALESCE(SUM(w_bytes), 0) AS BIGINT) AS w_bytes,
          CAST(COALESCE(SUM(b_cnt), 0) AS BIGINT) AS b_crawls,
          CAST(COALESCE(SUM(b_bytes), 0) AS BIGINT) AS b_bytes
        FROM ua_info WHERE is_crawler
        GROUP BY COALESCE(stem, raw_tok) HAVING SUM(w_cnt) >= 50
      ),
      ref_info AS (
        SELECT "referer", NULLIF(regexp_extract(l_ref, 'http[s]*://(www\\.)*([^/.:;\\s]+)', 2), '') AS ref_dom
        FROM (SELECT "referer", lower("referer") AS l_ref FROM (SELECT DISTINCT "referer" FROM requests WHERE "referer" IS NOT NULL AND EXISTS (SELECT 1 FROM crawler_traffic)))
      ),
      all_ref_stems AS (
        SELECT DISTINCT ref_stem FROM (
          SELECT user_fetcher_stem AS ref_stem FROM ua_info WHERE is_human AND user_fetcher_stem != ''
          UNION
          SELECT ref_dom AS ref_stem FROM ref_info WHERE ref_dom IS NOT NULL AND ref_dom != ''
        ) WHERE ref_stem IS NOT NULL AND ref_stem != ''
      ),
      stem_matches AS (
        SELECT c.bot_stem, rs.ref_stem
        FROM crawler_traffic c
        JOIN all_ref_stems rs
          ON c.bot_stem = rs.ref_stem
          OR (length(regexp_replace(c.bot_stem, '[aeiou]', '', 'g')) >= 3 AND regexp_replace(c.bot_stem, '[aeiou]', '', 'g') = regexp_replace(rs.ref_stem, '[aeiou]', '', 'g'))
          OR (length(c.bot_stem) >= 3 AND length(rs.ref_stem) >= 3 AND (contains(rs.ref_stem, c.bot_stem) OR contains(c.bot_stem, rs.ref_stem)))
          OR (c.ua_dom != '' AND c.ua_dom = rs.ref_stem)
      ),
      referred_raw AS (
        SELECT t."ip",
          (t.timestamp >= CAST('${wIso}' AS TIMESTAMPTZ)) AS is_w,
          (t.timestamp < CAST('${wIso}' AS TIMESTAMPTZ)) AS is_b,
          COALESCE(NULLIF(u.user_fetcher_stem, ''), r.ref_dom) AS ref_stem
        FROM requests t
        JOIN ua_info u ON t."ua" = u."ua"
        LEFT JOIN ref_info r ON t."referer" = r."referer"
        WHERE u.is_human AND t."ip" IS NOT NULL AND t.timestamp IS NOT NULL AND EXISTS (SELECT 1 FROM crawler_traffic)
      ),
      referred_traffic AS (
        SELECT sm.bot_stem,
          COUNT(DISTINCT rr."ip") FILTER (WHERE rr.is_w) AS w_referrals,
          COUNT(DISTINCT rr."ip") FILTER (WHERE rr.is_b) AS b_referrals
        FROM referred_raw rr JOIN stem_matches sm ON rr.ref_stem = sm.ref_stem
        GROUP BY sm.bot_stem
      )
      SELECT c.raw_tok AS label, c.sample_ua, c.w_crawls, COALESCE(r.w_referrals, 0) AS w_referrals, c.w_bytes,
        c.w_crawls * 1.0 / GREATEST(COALESCE(r.w_referrals, 0), 1) AS crawls_per_referral,
        c.b_crawls * 1.0 / GREATEST(COALESCE(r.b_referrals, 0), 1) AS baseline_crawls_per_referral,
        c.w_bytes * 1.0 / GREATEST(COALESCE(r.w_referrals, 0), 1) AS bytes_per_referral,
        c.b_bytes * 1.0 / GREATEST(COALESCE(r.b_referrals, 0), 1) AS baseline_bytes_per_referral,
        ROUND(c.w_bytes * 100.0 / s.total_site_bytes, 2) AS bandwidth_share_pct
      FROM crawler_traffic c CROSS JOIN site_win s LEFT JOIN referred_traffic r ON c.bot_stem = r.bot_stem
      WHERE c.w_crawls >= 50 AND (r.w_referrals IS NULL OR r.w_referrals = 0 OR c.w_crawls * 1.0 / GREATEST(r.w_referrals, 1) >= 100.0 OR c.w_bytes * 1.0 / GREATEST(r.w_referrals, 1) >= 1048576.0)
      ORDER BY crawls_per_referral DESC, c.w_bytes DESC
      LIMIT 10
    `;
    const optimizedSql = _coalesced_crawler_disparity_aggregates("requests", wIso);
    try {
      const actual = await engine.executeSql(optimizedSql);
      const expected = await engine.executeSql(legacySql);
      expect(actual).toEqual(expected);
      const alpha = actual.find((r) => r.label === "alphabot");
      expect(alpha).toMatchObject({ w_crawls: 250, w_referrals: 1 });
      expect(Number(alpha?.baseline_crawls_per_referral)).toBe(50);

      const weighted = await engine.executeSql(
        `WITH reqs AS (SELECT *, 1.0 AS _sample_weight FROM requests) SELECT * FROM (${weightInsightAggregateSql(optimizedSql.replaceAll("FROM requests", "FROM reqs"))})`,
      );
      expect(weighted).toEqual(expected);
    } finally {
      await engine.executeSql("DROP TABLE IF EXISTS requests");
    }
  });
});
