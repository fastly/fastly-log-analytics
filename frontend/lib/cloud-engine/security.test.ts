// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { useTimeseriesToTraces } from "@/lib/chartUtils";
import { resetBotSourceCacheForTests } from "./bots/classify";
import { budgetedRead, DuckDBAnalyticalEngine, getDuckDBEngine } from "./dashboard/test-fixtures";
import {
  ACTIVE_CLIENTS_LIMIT,
  buildConnReuseBucketCaseSql,
  buildReqHeaderBucketCaseSql,
  buildSecurityConnReuseDistSql,
  buildSecurityFingerprintCoverageSql,
  buildSecurityIpv6AdoptionSql,
  buildSecurityProxiesSql,
  buildSecurityProxyDistSql,
  buildSecurityReqSizeDistSql,
  buildSecurityThreatIntelSql,
  buildSecurityTlsFingerprintsSql,
  buildSecurityTopIpsHeaderSql,
  buildSecurityVerifiedBotsTsSql,
  escapeCsvCell,
  evaluateImpossibleDistance,
  executeSecurityThreatIntel,
  executeSecurityThreatIntelChunked,
  expandSecuritySections,
  formatProxiesExportPayload,
  handleSecurityRequest,
  maskIpValue,
  SECURITY_SCAN_COLUMNS,
  securityScanColumns,
  setSecurityEngineClient,
  shapeSecurityProxiesFromRawRows,
  shapeSecurityThreatIntelRows,
  type SecurityAggregatesResponse,
} from "./security";

describe("security cloud-engine module (F20)", () => {
  it("does not recapture a fresh empty backend after awaited request parsing", async () => {
    setSecurityEngineClient(null);
    const engine = getDuckDBEngine();
    await engine.reset();
    const request = new Request("http://localhost/api/security/aggregates", { method: "POST", body: "{}" });
    const clone = request.clone();
    let enter!: () => void, resume!: (body: object) => void;
    const entered = new Promise<void>((resolve) => { enter = resolve; });
    const body = new Promise<object>((resolve) => { resume = resolve; });
    vi.spyOn(clone, "json").mockImplementation(() => { enter(); return body; });
    vi.spyOn(request, "clone").mockReturnValue(clone);
    const pending = handleSecurityRequest(request);
    const rejected = expect(pending).rejects.toThrow(/generation|expired/i);
    await entered;
    await engine.reset();
    resume({});
    await rejected;
    vi.restoreAllMocks();
  });

  beforeEach(() => {
    setSecurityEngineClient(null);
    resetBotSourceCacheForTests();
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      (input instanceof Request ? input.url : String(input)).endsWith("/api/bot-sources/classifier")
        ? Response.json({ enabled_ua_source_ids: ["well-known-bots"], generation: null })
        : new Response(null, { status: 204 })));
  });

  it("executes mandatory page sections against populated short fields without alias collisions", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (
          scoped_key, ts_ms, "timestamp", ip, ua, req_header_bytes, tls_ciphers_sha,
          tcpi_min_rtt, tcpi_rtt, lat, lon, pop, asn, country, city
        ) VALUES (
          'security-test', 1700000000000, epoch_ms(1700000000000),
          '192.0.2.1', 'Googlebot/2.1', 512, 'fingerprint',
          5000, 20000, -33.8688, 151.2093, 'SJC', 15169, 'AU', 'Sydney'
        )
      `);
      await engine.executeSql(`
        INSERT INTO requests (
          scoped_key, ts_ms, "timestamp", client_ip, ua, req_header_bytes, tls_ciphers_sha
        ) VALUES (
          'security-test', 1700000000000, epoch_ms(1700000000000),
          '192.0.2.2', 'Googlebot/2.1', 256, 'fingerprint'
        )
      `);
      const response = await handleSecurityRequest(
        new Request("https://example.test/api/security/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["top_ips_header", "tls_fingerprints", "wellknown_bots", "proxies"],
          }),
        }),
      );
      const data = await response!.json();
      expect(data.top_ips_header).toEqual([
        { ip: "192.0.2.1", max_header: 512 }, { ip: "192.0.2.2", max_header: 256 },
      ]);
      expect(data.tls_fingerprints[0]).toMatchObject({ ip_count: 2, request_count: 2 });
      expect(data.wellknown_bots[0]).toMatchObject({ id: "google-crawler", request_count: 2, pending_count: 2 });
      expect(data.active_clients[0]).toMatchObject({ ip: "192.0.2.1", risk_level: "High" });
    } finally {
      await engine.reset();
    }
  });

  it("classifies top bots from the filtered range's user agents like High-Scale", async () => {
    const engine = getDuckDBEngine();
    const rows: [string, string, number][] = [
      ["Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", "US", 3],
      ["Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)", "US", 2],
      ["Mozilla/5.0 (compatible; adidxbot/2.0; +http://www.bing.com/bingbot.htm)", "US", 1],
      ["curl/8.4.0", "CA", 4],
      ["Mozilla/5.0 (Macintosh) Chrome/130.0.0.0 Safari/537.36", "US", 5],
      ["", "US", 2],
    ];
    try {
      for (const [ua, country, n] of rows) {
        for (let i = 0; i < n; i++) {
          await engine.executeSql(`
            INSERT INTO requests (scoped_key, ts_ms, "timestamp", ua, country)
            VALUES ('security-bots', 1700000000000, epoch_ms(1700000000000), '${ua}', '${country}')
          `);
        }
      }
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ua, country)
        VALUES ('security-bots', 1690000000000, epoch_ms(1690000000000), 'curl/8.4.0', 'US')
      `);
      const topBots = async (filters?: object) => {
        const response = await handleSecurityRequest(
          new Request("https://example.test/api/security/aggregates", {
            method: "POST",
            body: JSON.stringify({
              start_time: "2023-11-14T22:00:00Z",
              end_time: "2023-11-14T23:00:00Z",
              sections: ["top_bots"],
              filters,
            }),
          }),
        );
        return response!.json();
      };
      expect(await topBots()).toMatchObject({
        bots: [
          { id: "curl", name: "Curl", category: "tool", request_count: 4 },
          { id: "bing-crawler", name: "Bing Crawler", category: "microsoft", request_count: 3 },
          { id: "google-crawler", name: "Google Crawler", category: "google", request_count: 3 },
          { id: "bing-ads", name: "Bing Ads", category: "microsoft", request_count: 1 },
        ],
      });
      expect((await topBots({ country: { mode: "include", values: ["CA"] } })).bots).toEqual([
        { id: "curl", name: "Curl", category: "tool", request_count: 4 },
      ]);
    } finally {
      await engine.reset();
    }
  });

  const securitySections = async (sections: string[]) => {
    const response = await handleSecurityRequest(
      new Request("https://example.test/api/security/aggregates", {
        method: "POST",
        body: JSON.stringify({ start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", sections }),
      }),
    );
    return (await response!.json()) as SecurityAggregatesResponse;
  };

  it("summarizes well-known bots and bot efficiency like High-Scale", async () => {
    const engine = getDuckDBEngine();
    const googlebot = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)";
    const chrome = "Mozilla/5.0 (Macintosh) Chrome/130.0.0.0 Safari/537.36";
    const rows: [string | null, string, string | null, number, number][] = [
      [googlebot, "66.249.66.1", null, 1000, 3],
      [googlebot, "66.249.66.2", null, 1000, 1],
      ["CCBot/2.0 (https://commoncrawl.org/faq/)", "192.0.2.10", null, 500, 2],
      ["curl/8.4.0", "192.0.2.20", null, 100, 4],
      ["Mozilla/5.0 (compatible; ExampleSpider/1.0)", "192.0.2.30", null, 2000, 1],
      [chrome, "198.51.100.1", "https://www.google.com/search?q=x", 300, 2],
      [chrome, "198.51.100.2", "https://www.google.com/", 300, 1],
      [chrome, "198.51.100.3", "https://example.org/page", 300, 1],
      ["Mozilla/5.0 (compatible; ChatGPT-User/1.0)", "203.0.113.5", null, 50, 1],
      [null, "198.51.100.9", null, 700, 1],
    ];
    const lit = (v: string | null) => (v === null ? "NULL" : `'${v}'`);
    try {
      for (const [ua, ip, referer, bytes, n] of rows) {
        await engine.executeSql(`
          INSERT INTO requests (scoped_key, ts_ms, "timestamp", ua, ip, referer, resp_bytes)
          SELECT 'security-wellknown', 1700000000000, epoch_ms(1700000000000), ${lit(ua)}, '${ip}', ${lit(referer)}, ${bytes}
          FROM range(${n})
        `);
      }
      const data = await securitySections(["wellknown_bots", "bot_efficiency"]);
      const pending = (id: string, name: string, category: string, n: number) => ({
        id, name, category, request_count: n, verified_count: 0, impersonator_count: 0,
        unverified_count: 0, pending_count: n, verification_coverage: 0,
      });
      const unverified = (id: string, name: string, category: string, n: number) => ({
        ...pending(id, name, category, n), unverified_count: n, pending_count: 0,
      });
      expect(data.wellknown_bots).toEqual([
        unverified("curl", "Curl", "tool", 4),
        pending("google-crawler", "Google Crawler", "google", 4),
        pending("commoncrawl-crawler", "Commoncrawl Crawler", "academic", 2),
        pending("ccbot-crawler", "Ccbot Crawler", "archive", 2),
        unverified("openai-crawler-user", "Openai Crawler User", "ai", 1),
      ]);
      const efficiency = (bot_name: string, category: string, request_count: number, resp_bytes: number,
        bandwidth_pct: number, referrals: number) => ({
        bot_name, category, request_count, resp_bytes, bandwidth_pct, referrals,
        requests_per_referral: request_count / Math.max(referrals, 1),
        bytes_per_referral: resp_bytes / Math.max(referrals, 1),
      });
      expect(data.bot_efficiency).toEqual([
        efficiency("Google Crawler", "Google", 4, 4000, 42.78, 2),
        efficiency("Examplespider", "General Bot", 1, 2000, 21.39, 1),
        efficiency("Commoncrawl Crawler", "Academic", 2, 1000, 10.7, 0),
        efficiency("Curl", "Tool", 4, 400, 4.28, 0),
        efficiency("Openai Crawler User", "Ai", 1, 50, 0.53, 1),
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("counts matching referrals beyond 200k distinct stems in standalone and chunked bot efficiency", async () => {
    const engine = getDuckDBEngine();
    try {
      const { executeSecurityAggregates, executeSecurityAggregatesChunked } = await import("./security");
      const humans = `
        SELECT 'Mozilla/5.0' AS ua, '192.0.2.1' AS ip, 'https://a' || i || '.example/' AS referer, 0 AS resp_bytes
        FROM range(200000) t(i)
        UNION ALL VALUES
          ('Mozilla/5.0', '192.0.2.1', 'https://zzzexample.org/', 100),
          ('Mozilla/5.0', '192.0.2.1', 'https://zzzexample.org/', 100)
      `;
      const bot = `SELECT 'ExampleSpider/1.0' AS ua, '192.0.2.2' AS ip, 200 AS resp_bytes`;
      const req = { sections: ["bot_efficiency" as const] };
      const expected = [{ bot_name: "Examplespider", request_count: 1, bandwidth_pct: 50, referrals: 1 }];
      const read = budgetedRead(engine, `${humans} UNION ALL BY NAME ${bot}`);
      expect((await executeSecurityAggregates(req, read)).bot_efficiency).toMatchObject(expected);
      const chunked = await executeSecurityAggregatesChunked(req, async (onChunk) => {
        await onChunk(budgetedRead(engine, humans));
        await onChunk(budgetedRead(engine, bot));
      });
      expect(chunked.bot_efficiency).toMatchObject(expected);
    } finally {
      await engine.reset();
    }
  });

  it("keeps the busiest 10,000 known-bot user agent and IP pairs", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ua, ip)
        SELECT 'security-wellknown', 1700000000000, epoch_ms(1700000000000), 'curl/8.4.0', '10.0.' || (i // 256) || '.' || (i % 256)
        FROM range(10001) t(i)
      `);
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ua, ip)
        SELECT 'security-wellknown', 1700000000000, epoch_ms(1700000000000), 'Googlebot/2.1 (+http://www.google.com/bot.html)', '66.249.66.1'
        FROM range(5)
      `);
      const data = await securitySections(["wellknown_bots"]);
      expect(data.wellknown_bots?.map((b) => [b.id, b.request_count])).toEqual([
        ["curl", 9999],
        ["google-crawler", 5],
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("returns empty bot sections when the user agent is not logged", async () => {
    const query = vi.fn().mockResolvedValue([]);
    setSecurityEngineClient({ getAvailableColumns: vi.fn().mockResolvedValue(new Set(["ts_ms", "timestamp", "ip"])), query });
    const response = await handleSecurityRequest(
      new Request("https://example.test/api/security/aggregates", {
        method: "POST",
        body: JSON.stringify({ sections: ["wellknown_bots", "bot_efficiency"] }),
      }),
    );
    expect(await response!.json()).toEqual({
      wellknown_bots: [],
      bot_efficiency: [],
      rdns_verification_available: false,
    });
    expect(query).not.toHaveBeenCalled();
  });

  it("returns no top bots when the user agent is not logged", async () => {
    const query = vi.fn().mockResolvedValue([]);
    setSecurityEngineClient({ getAvailableColumns: vi.fn().mockResolvedValue(new Set(["ts_ms", "timestamp"])), query });
    const response = await handleSecurityRequest(
      new Request("https://example.test/api/security/aggregates", {
        method: "POST",
        body: JSON.stringify({
          start_time: "2023-11-14T22:00:00Z",
          end_time: "2023-11-14T23:00:00Z",
          sections: ["top_bots"],
        }),
      }),
    );
    expect(await response!.json()).toMatchObject({ bots: [] });
    expect(query).not.toHaveBeenCalled();
  });

  it("expands security sections including tls_fingerprints->fingerprint_coverage and ngwaf union", () => {
    const s1 = expandSecuritySections(["tls_fingerprints"]);
    expect(s1.has("tls_fingerprints")).toBe(true);
    expect(s1.has("fingerprint_coverage")).toBe(true);

    const s2 = expandSecuritySections(["ngwaf_verified_bots"]);
    expect(s2.has("ngwaf_verified_bots")).toBe(true);
    expect(s2.has("ngwaf_verified_bots_ts")).toBe(true);

    expect(expandSecuritySections().size).toBe(15);
  });

  it("uses core UTC TIMESTAMP for hourly IPv6 and interval bot buckets", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", is_ipv6, waf_sig)
        VALUES ('security-utc', 1700000000000, epoch_ms(1700000000000), TRUE, 'VERIFIED-BOT.search')
      `);
      const req = {
        start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", bucket_seconds: 120,
      };
      const cols = new Set(["ts_ms", "timestamp", "is_ipv6", "waf_sig"]);
      for (const [built, expectedTime, metric, expectedValue] of [
        [buildSecurityIpv6AdoptionSql(req, cols), "2023-11-14T22:00:00Z", "pct", 100],
        [buildSecurityVerifiedBotsTsSql(req, cols), "2023-11-14T22:12:00Z", "count", 1],
      ] as const) {
        const rows = await engine.executeSql(`
          WITH logs AS (SELECT * FROM requests)
          SELECT typeof(bucket_ts) AS bucket_type, epoch_ms(bucket_ts) AS bucket_ms,
            ${metric} AS value FROM (${built.sql})
        `, built.params);
        expect(rows).toEqual([{
          bucket_type: "TIMESTAMP", bucket_ms: Date.parse(expectedTime), value: expectedValue,
        }]);
      }
    } finally {
      await engine.reset();
    }
  });

  it("counts only observed IP versions in standalone, combined and chunked hours", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", is_ipv6)
        VALUES
          ('mixed', 1700000000000, epoch_ms(1700000000000), TRUE),
          ('mixed', 1700000001000, epoch_ms(1700000001000), FALSE),
          ('mixed', 1700000002000, epoch_ms(1700000002000), NULL),
          ('missing', 1700003600000, epoch_ms(1700003600000), NULL)
      `);
      const req = { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-15T00:00:00Z" };
      const expected = [{ time: "2023-11-14T22:00:00.000Z", pct: 50 }];
      const { executeSecurityAggregates, executeSecurityAggregatesChunked } = await import("./security");
      for (const sections of [["ipv6_adoption"], ["ipv6_adoption", "fingerprint_coverage"]] as const) {
        const data = await executeSecurityAggregates({ ...req, sections: [...sections] });
        expect(data.ipv6_adoption).toEqual(expected);
      }
      const data = await executeSecurityAggregatesChunked(
        { ...req, sections: ["ipv6_adoption"] },
        async (onChunk) => onChunk(engine.readContext()),
      );
      expect(data.ipv6_adoption).toEqual(expected);
    } finally {
      await engine.reset();
    }
  });

  it("distinguishes absent WAF observations, observed empty rules and matches per fingerprint", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ja3, waf_logged_rules, waf_blocked_rules)
        VALUES
          ('rules', 1700000000000, epoch_ms(1700000000000), 'unknown', NULL, NULL),
          ('rules', 1700000001000, epoch_ms(1700000001000), 'empty', '', ''),
          ('rules', 1700000001100, epoch_ms(1700000001100), 'partial', '', NULL),
          ('rules', 1700000001200, epoch_ms(1700000001200), 'mixed', '', ''),
          ('rules', 1700000001300, epoch_ms(1700000001300), 'mixed', NULL, NULL),
          ('rules', 1700000002000, epoch_ms(1700000002000), 'matched', 'log', 'block'),
          ('rules', 1700000003000, epoch_ms(1700000003000), 'matched', NULL, 'block')
      `);
      const req = { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z" };
      const raw = await executeSecurityThreatIntel(req);
      const chunked = await executeSecurityThreatIntelChunked(req, async (onChunk) => {
        await onChunk(engine.readContext());
      });
      for (const { data } of [raw, chunked]) {
        expect(Object.fromEntries(data.map((r) => [r.tls_fingerprint, r.matched_waf_rules_count])))
          .toEqual({ unknown: null, empty: 0, matched: 2, partial: null, mixed: null });
      }
    } finally {
      await engine.reset();
    }
  });

  it("requires complete observations for fingerprint rates and negative proxy verdicts", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ja3, is_bot, p_type)
        VALUES
          ('signals', 1700000000000, epoch_ms(1700000000000), 'unknown', NULL, NULL),
          ('signals', 1700000000000, epoch_ms(1700000000000), 'negative', FALSE, ''),
          ('signals', 1700000000000, epoch_ms(1700000000000), 'mixed', FALSE, ''),
          ('signals', 1700000000000, epoch_ms(1700000000000), 'mixed', NULL, NULL),
          ('signals', 1700000000000, epoch_ms(1700000000000), 'detected', TRUE, 'vpn'),
          ('signals', 1700000000000, epoch_ms(1700000000000), 'detected', FALSE, NULL)
      `);
      const req = { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z" };
      const raw = await executeSecurityThreatIntel(req);
      const chunked = await executeSecurityThreatIntelChunked(req, async (onChunk) => onChunk(engine.readContext()));
      for (const { data } of [raw, chunked]) {
        expect(Object.fromEntries(data.map((r) => [r.tls_fingerprint, [r.bot_percentage, r.is_anonymized_proxy]])))
          .toEqual({ unknown: [null, null], negative: [0, false], mixed: [null, null], detected: [50, true] });
      }
    } finally {
      await engine.reset();
    }
  });

  it("does not turn a missing fingerprint chunk into a proven zero", async () => {
    const empty = new DuckDBAnalyticalEngine();
    const missing = new DuckDBAnalyticalEngine();
    try {
      await empty.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ja3, waf_logged_rules, waf_blocked_rules, is_bot, p_type)
        VALUES ('empty', 1700000000000, epoch_ms(1700000000000), 'mixed', '', '', FALSE, ''),
               ('empty', 1700000000000, epoch_ms(1700000000000), 'positive', '', '', TRUE, 'vpn')
      `);
      await missing.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ja3)
        VALUES ('missing', 1700000001000, epoch_ms(1700000001000), 'mixed'),
               ('missing', 1700000001000, epoch_ms(1700000001000), 'positive')
      `);
      const req = { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z" };
      for (const chunks of [[empty, missing], [missing, empty]]) {
        const { data } = await executeSecurityThreatIntelChunked(req, async (onChunk) => {
          for (const chunk of chunks) await onChunk(chunk.readContext());
        });
        expect(data.find((r) => r.tls_fingerprint === "mixed")).toMatchObject({
          requests: 2, matched_waf_rules_count: null, bot_percentage: null, is_anonymized_proxy: null,
        });
        expect(data.find((r) => r.tls_fingerprint === "positive")).toMatchObject({
          requests: 2, bot_percentage: null, is_anonymized_proxy: true,
        });
      }
    } finally {
      await empty.reset();
      await missing.reset();
    }
  });

  it("parses every comma-delimited VERIFIED-BOT tag case-insensitively", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", waf_sig)
        VALUES
          ('security-tags', 1700000000000, epoch_ms(1700000000000),
            'SQLI, VERIFIED-BOT.Googlebot , verified-bot.Bingbot, XSS'),
          ('empty-bot-tag', 1700000000100, epoch_ms(1700000000100),
            'VERIFIED-BOT., verified-bot.   ')
      `);
      const data = await securitySections(["verified_bots_ts"]);
      expect(data.verified_bots_ts).toEqual([
        { time: "2023-11-14T22:10:00.000Z", bot_type: "Bingbot", count: 1 },
        { time: "2023-11-14T22:10:00.000Z", bot_type: "Googlebot", count: 1 },
      ]);
    } finally {
      await engine.reset();
    }
  });

  it("renders real IPv4-only DuckDB buckets through the Security chart consumer with valid UTC time and zero percent", async () => {
    const engine = getDuckDBEngine();
    try {
      const timestamp = Date.parse("2026-01-01T00:00:00Z");
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", is_ipv6, waf_sig)
        SELECT 'security-wire', ${timestamp}, epoch_ms(${timestamp}), FALSE, 'VERIFIED-BOT.search'
        FROM range(12)
      `);
      const response = await handleSecurityRequest(
        new Request("https://example.test/api/security/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2026-01-01T00:00:00Z", end_time: "2026-01-02T00:00:00Z",
            sections: ["ipv6_adoption", "verified_bots_ts"],
          }),
        }),
      );
      const data = await response!.json() as SecurityAggregatesResponse;
      function Ipv6ChartConsumer() {
        const [trace] = useTimeseriesToTraces(
          data.ipv6_adoption,
          [{ key: "pct", name: "IPv6 %", color: "#8b5cf6", fill: "tozeroy" }],
          "UTC",
        );
        return createElement("output", null, `${trace.x?.[0]} ${trace.y?.[0]}`);
      }
      expect(renderToStaticMarkup(createElement(Ipv6ChartConsumer))).toBe(
        "<output>2026-01-01 00:00:00 0</output>",
      );
      expect(data.ipv6_adoption).toEqual([{ time: "2026-01-01T00:00:00.000Z", pct: 0 }]);
      expect(data.verified_bots_ts).toEqual([{
        time: "2026-01-01T00:00:00.000Z", bot_type: "search", count: 12,
      }]);
    } finally {
      await engine.reset();
    }
  });

  it("builds SQL for fingerprints, header size buckets (0-256B..>32KB), connection reuse, ipv6, proxies, and threat-intel", () => {
    const req = {
      start_time: "2026-06-15T00:00:00Z",
      end_time: "2026-06-15T01:00:00Z",
      bucket_seconds: 300,
    };
    const cols = new Set([
      "timestamp",
      "ip",
      "tls_ciphers_sha",
      "req_header_bytes",
      "conn_requests",
      "is_ipv6",
      "p_type",
      "waf_sig",
      "rtt_min",
      "tcp_rtt",
      "lat",
      "lon",
      "pop",
      "asn",
      "country",
      "city",
      "ja3",
      "ja4",
      "is_bot",
      "waf_logged_rules",
      "waf_blocked_rules",
    ]);

    expect(buildReqHeaderBucketCaseSql("h")).toContain("0-256B");
    expect(buildReqHeaderBucketCaseSql("h")).toContain(">32KB");
    expect(buildConnReuseBucketCaseSql("c")).toContain("1 (New)");
    expect(buildConnReuseBucketCaseSql("c")).toContain(">100");

    expect(buildSecurityTlsFingerprintsSql(req, cols).sql).toContain("tls_ciphers_sha");
    expect(buildSecurityFingerprintCoverageSql(req, cols).sql).toContain("populated");
    expect(buildSecurityReqSizeDistSql(req, cols).sql).toContain("0-256B");
    expect(buildSecurityTopIpsHeaderSql(req, cols).sql).toContain("max_header");
    expect(buildSecurityConnReuseDistSql(req, cols).sql).toContain("conn_requests");
    expect(buildSecurityIpv6AdoptionSql(req, cols).sql).toContain("is_ipv6");
    expect(buildSecurityProxyDistSql(req, cols).sql).toContain("p_type");
    expect(buildSecurityVerifiedBotsTsSql(req, cols).sql).toContain("VERIFIED-BOT.");
    expect(buildSecurityProxiesSql(req, cols).sql).toContain("rtt_min");
    expect(buildSecurityThreatIntelSql(req, cols).sql).toContain("tls_fingerprint");
  });

  it("evaluates impossible distance and shapes Watchdog proxies up to 100 active_clients", () => {
    // SJC to SYD is ~11,950 km; with rttMinUs = 5,000 us (5 ms), max physical distance is 5 * 100 + 150 = 650 km => impossible!
    const imp = evaluateImpossibleDistance({
      rttMinUs: 5000,
      tcpRttUs: 20000,
      clientLat: -33.8688,
      clientLon: 151.2093,
      pop: "SJC-CA",
    });
    expect(imp.impossibleDist).toBe(true);
    expect(imp.riskLevel).toBe("High");

    const shaped = shapeSecurityProxiesFromRawRows(
      [
        {
          ip: "198.51.100.42",
          asn: 13335,
          rtt_min: 4000,
          tcp_rtt: 60000,
          lat: -33.8688,
          lon: 151.2093,
          pop: "SJC",
          country: "AU",
          city: "Sydney",
        },
        {
          ip: "203.0.113.9",
          asn: 15169,
          rtt_min: 15000,
          tcp_rtt: 20000,
          lat: 37.33,
          lon: -121.89,
          pop: "SJC",
          country: "US",
          city: "San Jose",
        },
      ],
      false,
    );
    expect(shaped.active_proxies_count).toBe(1);
    expect(shaped.distance_mismatches_count).toBe(1);
    expect(shaped.active_clients[0]?.ip).toBe("198.51.100.42");
    expect(shaped.active_clients[0]?.impossible_distance).toBe(true);
    expect(shaped.active_clients[0]?.risk_level).toBe("High");
    expect(shaped.suspicious_isps[0]?.asn).toBe(13335);
    expect(ACTIVE_CLIENTS_LIMIT).toBe(100);
  });

  it("reports quality only for valid RTT pairs and never exports a missing minimum as a tunnel", async () => {
    const rows = [
      { ip: "192.0.2.1", rtt_min: 3000, tcp_rtt: 60000 },
      { ip: "192.0.2.2", rtt_min: null, tcp_rtt: 60000 },
      { ip: "192.0.2.3", rtt_min: 3000, tcp_rtt: null },
      { ip: "192.0.2.4", rtt_min: 0, tcp_rtt: 60000 },
    ];
    const expected = [{ label: "Active Tunnel / Proxy", value: 100 }];
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`INSERT INTO requests (scoped_key, ts_ms, "timestamp", ip, rtt_min, tcp_rtt) VALUES
        ${rows.map(r => `('watch', 1700000000000, epoch_ms(1700000000000), '${r.ip}', ${r.rtt_min}, ${r.tcp_rtt})`).join(",")}`);
      const out = await securitySections(["proxies"]);
      expect.soft(out.traffic_quality).toEqual(expected);
      expect.soft(shapeSecurityProxiesFromRawRows(rows).traffic_quality).toEqual(expected);
      const response = await handleSecurityRequest(new Request(
        "https://example.test/api/security/proxies/export?start_time=2023-11-14T22:00:00Z&end_time=2023-11-14T23:00:00Z&format=plain",
      ));
      expect((await response!.text()).trim()).toBe("192.0.2.1");
    } finally {
      await engine.reset();
    }
  });

  it("shapes Watchdog proxies to the High-Scale wire contract (label/value %, tunnel_requests_count, asn_name)", () => {
    const direct = (ip: string) => ({ ip, asn: 15169, rtt_min: 20000, tcp_rtt: 20000, lat: 37.33, lon: -121.89, pop: "SJC" });
    const shaped = shapeSecurityProxiesFromRawRows(
      [
        { ip: "198.51.100.42", asn: 13335, rtt_min: 4000, tcp_rtt: 60000, lat: -33.8688, lon: 151.2093, pop: "SJC" },
        { ip: "198.51.100.43", rtt_min: 3000, tcp_rtt: 20000, lat: 37.33, lon: -121.89, pop: "SJC" },
        { ip: "198.51.100.44", asn: 15169, rtt_min: 10000, tcp_rtt: 20000, lat: 37.33, lon: -121.89, pop: "SJC" },
        direct("198.51.100.45"),
        direct("198.51.100.46"),
        direct("198.51.100.47"),
      ],
      false,
    );

    expect(shaped.traffic_quality).toEqual([
      { label: "Direct Connection", value: 50 },
      { label: "WiFi / Mobile", value: 33.3 },
      { label: "Active Tunnel / Proxy", value: 16.7 },
    ]);
    expect(shaped.traffic_quality.reduce((sum, row) => sum + row.value, 0)).toBeCloseTo(100, 1);
    expect(shaped).toMatchObject({ tunnel_requests_count: 1 });
    expect(shaped).not.toHaveProperty("total_requests_count");

    expect(shaped.active_clients.map((c) => [c.ip, c.asn_name])).toEqual([
      ["198.51.100.42", "Cloudflare, Inc. (13335)"],
      ["198.51.100.43", "Unknown ISP"],
    ]);
    for (const client of shaped.active_clients) {
      expect(client).not.toHaveProperty("isp");
      expect(client).not.toHaveProperty("asn");
    }
    expect(shaped.suspicious_isps).toEqual([{ asn: 13335, isp: "Cloudflare, Inc. (13335)", count: 1 }]);
  });

  it("formats fastly-acl CSV (ip,comment) and plain exports and masks IPs when requested", () => {
    expect(maskIpValue("198.51.100.42", true)).toBe("198.51.100.xxx");
    expect(maskIpValue("2001:db8:85a3::8a2e:370:7334", true)).toBe("2001:db8:85a3::");
    expect(maskIpValue("", true)).toBe("[redacted]");
    expect(maskIpValue("invalid-ip", true)).toBe("[redacted]");

    const clients = [
      { ip: "198.51.100.1", risk_level: "High" as const, impossible_distance: true },
      { ip: "198.51.100.2", risk_level: "Medium" as const, impossible_distance: false },
      { ip: "198.51.100.3", risk_level: "Low" as const, impossible_distance: false },
    ];

    const aclHigh = formatProxiesExportPayload(clients, { threshold: "High", format: "fastly-acl" });
    expect(aclHigh.mediaType).toBe("text/csv");
    expect(aclHigh.body).toContain("ip,comment\n");
    expect(aclHigh.body).toContain("198.51.100.1,Watchdog block: Impossible distance mismatch");
    expect(aclHigh.body).not.toContain("198.51.100.2");

    const csvLow = formatProxiesExportPayload(clients, { threshold: "Low", format: "csv" });
    expect(csvLow.mediaType).toBe("text/csv");
    expect(csvLow.body).toContain("198.51.100.3,Low:");

    const plainMed = formatProxiesExportPayload(clients, { threshold: "Medium", format: "plain" });
    expect(plainMed.mediaType).toBe("text/plain");
    expect(plainMed.body).toBe("198.51.100.1\n198.51.100.2\n");
  });

  it("dispatches /api/security/aggregates, /bundle, /threat-intel, and /proxies/export", async () => {
    setSecurityEngineClient({
      getAvailableColumns: vi.fn().mockResolvedValue(
        new Set(["timestamp", "ip", "tls_ciphers_sha", "req_header_bytes", "conn_requests", "is_ipv6", "p_type", "waf_sig", "ua", "rtt_min", "tcp_rtt", "lat", "lon", "pop", "asn", "country", "city", "ja3", "ja4"]),
      ),
      query: vi.fn().mockResolvedValue([
        {
          fingerprint: "sha-1",
          ip_count: 4,
          request_count: 20,
          total_rows: 100,
          populated: 80,
          bucket: "0-256B",
          count: 25,
          ip: "198.51.100.77",
          max_header: 4096,
          bucket_ts: "2026-06-15T00:00:00Z",
          pct: 62.5,
          type: "vpn",
          bot_type: "GOOGLEBOT",
          ua: "Googlebot/2.1",
          cnt: 10,
          rtt_min: 4000,
          tcp_rtt: 80000,
          lat: -33.86,
          lon: 151.2,
          pop: "SJC",
          asn: 13335,
          country: "AU",
          city: "Sydney",
          tls_fingerprint: "ja4_abc",
          requests: 30,
          top_country: "US",
          matched_waf_rules_count: 3,
          bot_percentage: 50,
          is_anonymized_proxy: 1,
        },
      ]),
    });

    const bundleRes = await handleSecurityRequest(
      new Request("https://example.test/api/security/bundle?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z"),
    );
    expect(bundleRes?.status).toBe(200);
    const bundleJson = await bundleRes!.json();
    expect(bundleJson.tls_fingerprints?.[0]?.fingerprint).toBe("sha-1");
    expect(bundleJson.active_proxies_count).toBe(1);
    expect(bundleJson.active_clients?.[0]?.ip).toBe("198.51.100.77");

    const maskedBundleRes = await handleSecurityRequest(
      new Request("https://example.test/api/security/bundle?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z", {
        headers: { "x-mask-ips": "1" },
      }),
    );
    const maskedBundleJson = await maskedBundleRes!.json();
    expect(maskedBundleJson.active_clients?.[0]?.ip).toBe("198.51.100.xxx");

    const tiRes = await handleSecurityRequest(
      new Request("https://example.test/api/security/threat-intel?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z"),
    );
    const tiJson = await tiRes!.json();
    expect(tiJson.data[0]?.tls_fingerprint).toBe("ja4_abc");
    expect(shapeSecurityThreatIntelRows([]).data).toEqual([]);

    const exportRes = await handleSecurityRequest(
      new Request("https://example.test/api/security/proxies/export?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z&threshold=High&format=fastly-acl"),
    );
    const csvText = await exportRes!.text();
    expect(csvText).toContain("ip,comment");
    expect(csvText).toContain("198.51.100.77");
  });

  it("narrows securityScanColumns to only columns needed by requested sections and filters", () => {
    expect(securityScanColumns(undefined, ["top_bots"])).toEqual(["timestamp", "ts_ms", "ua"]);
    expect(securityScanColumns({ country: "US" }, ["proxy_dist"])).toEqual([
      "timestamp", "ts_ms", "p_type", "country",
    ]);
    expect(securityScanColumns(undefined)).toEqual([...SECURITY_SCAN_COLUMNS]);
  });

  it("decodes PROXY_TYPE_ENCODE codes, validates /proxies/export case-insensitively with 400 ErrorEnvelope, and sets rdns_verification_available=false", async () => {
    setSecurityEngineClient({
      getAvailableColumns: vi.fn().mockResolvedValue(new Set(["timestamp", "p_type", "ip"])),
      query: vi.fn().mockResolvedValue([
        { type: "H", count: 12 },
        { type: "hosting", count: 3 },
        { type: "A", count: 5 },
      ]),
    });

    const aggRes = await handleSecurityRequest(
      new Request("https://example.test/api/security/aggregates?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sections: ["proxy_dist", "wellknown_bots"] }),
      }),
    );
    expect(aggRes?.status).toBe(200);
    const aggJson = await aggRes!.json();
    expect(aggJson.rdns_verification_available).toBe(false);
    expect(aggJson.proxy_dist).toEqual([
      { type: "hosting", count: 15 },
      { type: "anonymous", count: 5 },
    ]);

    const lowerExport = await handleSecurityRequest(
      new Request("https://example.test/api/security/proxies/export?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z&threshold=high&format=TXT"),
    );
    expect(lowerExport?.status).toBe(200);

    const badThreshold = await handleSecurityRequest(
      new Request("https://example.test/api/security/proxies/export?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z&threshold=extreme"),
    );
    expect(badThreshold?.status).toBe(400);
    expect(await badThreshold!.json()).toMatchObject({ detail: { error: "bad_request" } });

    const badFormat = await handleSecurityRequest(
      new Request("https://example.test/api/security/proxies/export?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z&format=xml"),
    );
    expect(badFormat?.status).toBe(400);
    expect(await badFormat!.json()).toMatchObject({ detail: { error: "bad_request" } });

    const querySpy = vi.fn().mockResolvedValue([]);
    setSecurityEngineClient({
      getAvailableColumns: vi.fn().mockResolvedValue(new Set(["timestamp", "ja3", "country", "p_type", "rtt_min", "ip"])),
      query: querySpy,
    });
    const filtersQs = encodeURIComponent(JSON.stringify({ country: { mode: "include", values: ["US"] } }));
    const filteredTi = await handleSecurityRequest(
      new Request(`https://example.test/api/security/threat-intel?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z&filters=${filtersQs}`),
    );
    expect(filteredTi?.status).toBe(200);
    expect(querySpy).toHaveBeenCalled();
    expect(querySpy.mock.calls[0][0]).toContain("'US'");

    querySpy.mockClear();
    const filteredExp = await handleSecurityRequest(
      new Request(`https://example.test/api/security/proxies/export?start_time=2026-06-15T00:00:00Z&end_time=2026-06-15T01:00:00Z&filters=${filtersQs}`),
    );
    expect(filteredExp?.status).toBe(200);
    expect(querySpy).toHaveBeenCalled();
    expect(querySpy.mock.calls[0][0]).toContain("'US'");
  });

  it("coalesces distribution scans into a single GROUPING SETS pass with exact single-section parity", async () => {
    const engine = getDuckDBEngine();
    const sqlQueries: string[] = [];
    const origReadContext = engine.readContext.bind(engine);
    const readContextSpy = vi.spyOn(engine, "readContext").mockImplementation(() => {
      const ctx = origReadContext();
      const origQuery = ctx.querySql.bind(ctx);
      return {
        ...ctx,
        querySql: async (sql, params, signal) => {
          sqlQueries.push(sql);
          return origQuery(sql, params, signal);
        },
        executeSql: async (sql, params, signal) => {
          sqlQueries.push(sql);
          return ctx.executeSql(sql, params, signal);
        },
      };
    });
    try {
      await engine.executeSql(`
        INSERT INTO requests (
          scoped_key, ts_ms, "timestamp", ip, tls_ciphers_sha, req_header_bytes,
          conn_requests, is_ipv6, p_type, waf_sig
        ) VALUES
          ('coalesce', 1700000000000, epoch_ms(1700000000000), '198.51.100.1', 'fp-a', 128, 1, TRUE, 'H', 'VERIFIED-BOT.googlebot'),
          ('coalesce', 1700000100000, epoch_ms(1700000100000), '198.51.100.2', 'fp-b', 2048, 3, FALSE, 'hosting', NULL),
          ('coalesce', 1700003700000, epoch_ms(1700003700000), '198.51.100.3', '', 50000, 15, TRUE, 'A', 'SQLI'),
          ('coalesce', 1700003800000, epoch_ms(1700003800000), '198.51.100.4', NULL, NULL, 0, NULL, NULL, NULL),
          ('coalesce', 1700003900000, epoch_ms(1700003900000), '198.51.100.5', 'fp-a', 600, 250, TRUE, '', NULL)
      `);
      const bodyBase = { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-15T00:00:00Z" };
      const distSections = ["fingerprint_coverage", "req_size_dist", "conn_reuse_dist", "ipv6_adoption", "proxy_dist"] as const;
      const singles: Record<string, unknown> = {};
      for (const sec of distSections) {
        const res = await handleSecurityRequest(
          new Request("https://example.test/api/security/aggregates", {
            method: "POST",
            body: JSON.stringify({ ...bodyBase, sections: [sec] }),
          }),
        );
        singles[sec] = (await res!.json())[sec];
      }

      sqlQueries.length = 0;
      const combinedRes = await handleSecurityRequest(
        new Request("https://example.test/api/security/aggregates", {
          method: "POST",
          body: JSON.stringify({
            ...bodyBase,
            sections: ["tls_fingerprints", ...distSections, "verified_bots_ts", "top_ips_header"],
          }),
        }),
      );
      const combined = await combinedRes!.json() as SecurityAggregatesResponse;
      expect(sqlQueries.length).toBeLessThanOrEqual(4);
      for (const sec of distSections) {
        expect(combined[sec], sec).toEqual(singles[sec]);
      }
    } finally {
      readContextSpy.mockRestore();
      await engine.reset();
    }
  });

  it("neutralizes spreadsheet formulas and applies RFC-4180 quoting in CSV proxy exports without altering plain text exports", () => {
    const formulaPayloads = [
      { ip: "=cmd|' /C calc'!A0", risk_level: "High" as const, impossible_distance: true },
      { ip: "+198.51.100.1", risk_level: "High" as const, impossible_distance: false },
      { ip: "-198.51.100.2", risk_level: "High" as const, impossible_distance: false },
      { ip: "@SUM(1+1)", risk_level: "High" as const, impossible_distance: false },
      { ip: '198.51.100,"quoted"\nline', risk_level: "High" as const, impossible_distance: false },
    ];

    for (const format of ["csv", "fastly-acl"] as const) {
      const { body, mediaType } = formatProxiesExportPayload(formulaPayloads, { threshold: "high", format });
      expect(mediaType).toBe("text/csv");
      const lines = body.trimEnd().split("\n");
      expect(lines[0]).toBe("ip,comment");
      expect(lines[1]).toMatch(/^'=cmd\|' \/C calc'!A0,/);
      expect(lines[2]).toMatch(/^'\+198\.51\.100\.1,/);
      expect(lines[3]).toMatch(/^'-198\.51\.100\.2,/);
      expect(lines[4]).toMatch(/^'@SUM\(1\+1\),/);
      expect(body).toContain('"198.51.100,""quoted""\nline"');
    }

    expect(escapeCsvCell('\t=HYPERLINK("http://evil")')).toBe('"\'\t=HYPERLINK(""http://evil"")"');
    expect(escapeCsvCell(" =1+1")).toBe("' =1+1");
    expect(escapeCsvCell("\r=evil")).toBe('"\'\r=evil"');
    expect(escapeCsvCell('a,"b"\nc')).toBe('"a,""b""\nc"');

    const plainExport = formatProxiesExportPayload(
      [{ ip: "198.51.100.10", risk_level: "High", impossible_distance: false }],
      { threshold: "high", format: "plain" },
    );
    expect(plainExport.mediaType).toBe("text/plain");
    expect(plainExport.body).toBe("198.51.100.10\n");
  });

  it("fetches /api/bot-sources/classifier at most once across wellknown_bots, bot_efficiency, and top_bots", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ua, ip, referer, resp_bytes)
        VALUES (
          'security-dedup', 1700000000000, epoch_ms(1700000000000),
          'Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)',
          '66.249.66.1', 'https://www.google.com/', 1200
        )
      `);
      const fetchMock = globalThis.fetch as unknown as ReturnType<typeof vi.fn>;
      fetchMock.mockClear();
      const data = await securitySections(["wellknown_bots", "bot_efficiency", "top_bots"]);
      expect(data.wellknown_bots?.length).toBeGreaterThan(0);
      expect(data.bot_efficiency?.length).toBeGreaterThan(0);
      expect(data.bots?.length).toBeGreaterThan(0);
      const classifierCalls = fetchMock.mock.calls.filter(([input]) =>
        (input instanceof Request ? input.url : String(input)).endsWith("/api/bot-sources/classifier"),
      );
      expect(classifierCalls).toHaveLength(1);
    } finally {
      await engine.reset();
    }
  });

  it("aggregates Proxy Watchdog across >5,000 rows without sampling truncation", async () => {
    const chunk1 = new DuckDBAnalyticalEngine();
    const chunk2 = new DuckDBAnalyticalEngine();
    try {
      const insertChunk = async (engine: DuckDBAnalyticalEngine, prefix: string, count: number) => {
        const vals = Array.from({ length: count }, (_, i) =>
          `('${prefix}', ${1700000000000 + i * 10}, epoch_ms(${1700000000000 + i * 10}), '198.51.100.${i % 10}', 13335, 3000, 60000, 37.33, -121.89, 'SJC', 'US', 'San Jose')`,
        ).join(", ");
        await engine.executeSql(
          `INSERT INTO requests (scoped_key, ts_ms, "timestamp", ip, asn, rtt_min, tcp_rtt, lat, lon, pop, country, city) VALUES ${vals}`,
        );
      };
      await insertChunk(chunk1, "p1", 3000);
      await insertChunk(chunk2, "p2", 3000);

      const { executeSecurityAggregatesChunked } = await import("./security");
      const res = await executeSecurityAggregatesChunked(
        {
          start_time: "2023-11-14T22:00:00Z",
          end_time: "2023-11-14T23:00:00Z",
          sections: ["proxies"],
        },
        async (onChunk) => {
          await onChunk(chunk1.readContext());
          await onChunk(chunk2.readContext());
        },
      );
      expect(res.tunnel_requests_count).toBe(6000);
      expect(res.active_proxies_count).toBe(10);
      expect(res.truncated).toBeUndefined();
      expect(res.suspicious_isps?.[0]?.count).toBe(6000);
    } finally {
      await chunk1.reset();
      await chunk2.reset();
    }
  });

  it("merges over 200k filtered cipher and IP pairs without clipping counts or shares", async () => {
    const engine = getDuckDBEngine();
    try {
      const { executeSecurityAggregatesChunked } = await import("./security");
      const result = await executeSecurityAggregatesChunked(
        { sections: ["tls_ciphers"], filters: { country: { mode: "include", values: ["US"] } } },
        async (onChunk) => {
          await onChunk(budgetedRead(engine, `
            SELECT 'US' AS country, 'AES' AS tls_cipher, '192.0.2.1' AS ip,
                   '10.' || (i // 65536) || '.' || (i // 256 % 256) || '.' || (i % 256) AS client_ip
            FROM range(200001) t(i)
            UNION ALL VALUES ('CA', 'ignored', '192.0.2.1', NULL), ('US', 'ECDHE', '192.0.2.2', '')
          `));
          await onChunk(budgetedRead(engine, `
            SELECT 'US' AS country, 'ECDHE' AS tls_cipher, '192.0.2.2' AS ip FROM range(49999)
          `));
        },
      );
      expect(result.tls_ciphers).toEqual([
        { cipher: "AES", request_count: 200001, ip_count: expect.any(Number), share_pct: 80 },
        { cipher: "ECDHE", request_count: 50000, ip_count: 1, share_pct: 20 },
      ]);
      expect(result.tls_ciphers![0].ip_count).toBeGreaterThan(190_000);
      expect(result.tls_ciphers![0].ip_count).toBeLessThan(210_000);
    } finally {
      await engine.reset();
    }
  });

  it("aggregates tls_ciphers across unchunked and chunked DuckDB and returns [] when column absent", async () => {
    const engine = getDuckDBEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ip, tls_cipher)
        VALUES
          ('sec-cipher', 1700000000000, epoch_ms(1700000000000), '192.0.2.1', 'TLS_AES_128_GCM_SHA256'),
          ('sec-cipher', 1700000001000, epoch_ms(1700000001000), '192.0.2.2', 'TLS_AES_128_GCM_SHA256'),
          ('sec-cipher', 1700000002000, epoch_ms(1700000002000), '192.0.2.1', 'TLS_AES_128_GCM_SHA256'),
          ('sec-cipher', 1700000003000, epoch_ms(1700000003000), '192.0.2.3', 'ECDHE-RSA-AES128-GCM-SHA256'),
          ('sec-cipher', 1700000004000, epoch_ms(1700000004000), '192.0.2.4', '')
      `);
      const response = await handleSecurityRequest(
        new Request("https://example.test/api/security/aggregates", {
          method: "POST",
          body: JSON.stringify({
            start_time: "2023-11-14T22:00:00Z",
            end_time: "2023-11-14T23:00:00Z",
            sections: ["tls_ciphers"],
          }),
        }),
      );
      const data = await response!.json();
      expect(data.tls_ciphers).toEqual([
        { cipher: "TLS_AES_128_GCM_SHA256", ip_count: 2, request_count: 3, share_pct: 75 },
        { cipher: "ECDHE-RSA-AES128-GCM-SHA256", ip_count: 1, request_count: 1, share_pct: 25 },
      ]);

      const { executeSecurityAggregatesChunked } = await import("./security");
      const chunked = await executeSecurityAggregatesChunked(
        { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z", sections: ["tls_ciphers"] },
        async (onChunk) => {
          await onChunk(engine.readContext());
        },
      );
      expect(chunked.tls_ciphers).toEqual([
        { cipher: "TLS_AES_128_GCM_SHA256", ip_count: 2, request_count: 3, share_pct: 75 },
        { cipher: "ECDHE-RSA-AES128-GCM-SHA256", ip_count: 1, request_count: 1, share_pct: 25 },
      ]);
    } finally {
      await engine.reset();
    }

    const fakeNoColClient = {
      getAvailableColumns: async () => new Set(["timestamp", "ip"]),
      query: async () => [],
    };
    const { executeSecurityAggregates, setSecurityEngineClient } = await import("./security");
    setSecurityEngineClient(fakeNoColClient);
    try {
      const noCol = await executeSecurityAggregates({
        start_time: "2023-11-14T22:00:00Z",
        end_time: "2023-11-14T23:00:00Z",
        sections: ["tls_ciphers"],
      });
      expect(noCol.tls_ciphers).toEqual([]);
    } finally {
      setSecurityEngineClient(null);
    }
  });

  it("avoids materializing raw rows in security CTEs and pre-filters verified-bot tags before UNNEST", async () => {
    const queries: string[] = [];
    const { executeSecurityAggregates, setSecurityEngineClient } = await import("./security");
    setSecurityEngineClient({
      getAvailableColumns: async () => new Set([
        "ts_ms", "timestamp", "ip", "ua", "referer", "resp_bytes", "waf_sig",
        "asn", "rtt_min", "tcp_rtt", "lat", "lon", "pop", "country", "city",
      ]),
      query: async (sql) => {
        queries.push(sql);
        return [];
      },
    });
    try {
      await executeSecurityAggregates({
        start_time: "2023-11-14T22:00:00Z",
        end_time: "2023-11-14T23:00:00Z",
        sections: ["bot_efficiency", "verified_bots_ts", "proxies"],
      });
    } finally {
      setSecurityEngineClient(null);
    }
    const botEffSql = queries.find((sql) => sql.includes("ref_extracted"));
    const proxiesSql = queries.find((sql) => sql.includes("dist_calc"));
    const verifiedBotsSql = queries.find((sql) => sql.includes("STRING_SPLIT"));
    expect(botEffSql).toContain("WITH scoped AS NOT MATERIALIZED (");
    expect(botEffSql).not.toContain("WITH scoped AS MATERIALIZED (");
    expect(proxiesSql).toContain("scoped AS NOT MATERIALIZED (");
    expect(proxiesSql).toContain("dist_calc AS NOT MATERIALIZED (");
    expect(proxiesSql).toContain("evaluated AS NOT MATERIALIZED (");
    expect(proxiesSql).not.toContain("evaluated AS MATERIALIZED (");
    expect(verifiedBotsSql).toContain("CONTAINS(LOWER(CAST(waf_sig AS VARCHAR)), 'verified-bot.')");
  });

  it("coalesces chunked security scans to <= 6 SQL scans per chunk with exact single-section parity across empty, partial, null, and multi-chunk inputs", async () => {
    const { executeSecurityAggregatesChunked } = await import("./security");
    const countChunk = (ctx: ReturnType<DuckDBAnalyticalEngine["readContext"]>, log: string[]) => ({
      ...ctx,
      querySql: async <T = Record<string, unknown>>(sql: string, params?: unknown[], signal?: AbortSignal) => {
        log.push(sql);
        return ctx.querySql<T>(sql, params, signal);
      },
      executeSql: async <T = Record<string, unknown>>(sql: string, params?: unknown[], signal?: AbortSignal) => {
        log.push(sql);
        return ctx.executeSql<T>(sql, params, signal);
      },
      forEachRow: (sql: string, visit: (row: Record<string, unknown>) => void, signal?: AbortSignal) => {
        log.push(sql);
        return ctx.forEachRow(sql, visit, signal);
      },
    });

    const chunk1 = new DuckDBAnalyticalEngine();
    const chunk2 = new DuckDBAnalyticalEngine();
    const emptyChunk = new DuckDBAnalyticalEngine();
    const partialNoBots = new DuckDBAnalyticalEngine();
    try {
      const googlebot = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)";
      const chrome = "Mozilla/5.0 (Macintosh) Chrome/130.0.0.0 Safari/537.36";
      await chunk1.executeSql(`
        INSERT INTO requests (
          scoped_key, ts_ms, "timestamp", ip, tls_ciphers_sha, tls_cipher,
          req_header_bytes, conn_requests, is_ipv6, p_type, waf_sig, ua, referer, resp_bytes,
          tcpi_min_rtt, tcpi_rtt, lat, lon, pop, asn, country, city
        ) VALUES
          ('c1', 1700000000000, epoch_ms(1700000000000), '198.51.100.1', 'fp-1', 'TLS_AES_128_GCM_SHA256', 128, 1, TRUE, 'H', 'VERIFIED-BOT.googlebot', '${googlebot}', NULL, 1000, 5000, 60000, -33.8688, 151.2093, 'SJC', 13335, 'AU', 'Sydney'),
          ('c1', 1700000100000, epoch_ms(1700000100000), '198.51.100.2', 'fp-2', 'ECDHE-RSA-AES128-GCM-SHA256', 2048, 3, FALSE, 'hosting', NULL, 'curl/8.4.0', NULL, 200, 15000, 20000, 37.33, -121.89, 'SJC', 15169, 'US', 'San Jose'),
          ('c1', 1700000200000, epoch_ms(1700000200000), '198.51.100.3', '', '', NULL, 0, NULL, NULL, 'SQLI', '${chrome}', 'https://www.google.com/search?q=a', 300, NULL, NULL, NULL, NULL, NULL, NULL, 'US', NULL),
          ('c1', 1700000300000, epoch_ms(1700000300000), '', NULL, 'TLS_AES_128_GCM_SHA256', 5000, 12, TRUE, '', NULL, NULL, NULL, 50, NULL, NULL, NULL, NULL, NULL, NULL, 'US', NULL)
      `);
      await chunk2.executeSql(`
        INSERT INTO requests (
          scoped_key, ts_ms, "timestamp", ip, tls_ciphers_sha, tls_cipher,
          req_header_bytes, conn_requests, is_ipv6, p_type, waf_sig, ua, referer, resp_bytes,
          tcpi_min_rtt, tcpi_rtt, lat, lon, pop, asn, country, city
        ) VALUES
          ('c2', 1700000400000, epoch_ms(1700000400000), '198.51.100.1', 'fp-1', 'TLS_AES_256_GCM_SHA384', 40000, 150, TRUE, 'A', 'VERIFIED-BOT.bingbot', '${googlebot}', NULL, 800, 4000, 80000, -33.8688, 151.2093, 'SJC', 13335, 'AU', 'Sydney'),
          ('c2', 1700003700000, epoch_ms(1700003700000), '198.51.100.4', 'fp-3', NULL, 600, 25, FALSE, 'H', 'VERIFIED-BOT.googlebot', '${chrome}', 'https://www.google.com/', 400, 3000, 60000, 37.33, -121.89, 'SJC', 13335, 'US', 'San Jose'),
          ('c2', 1700003800000, epoch_ms(1700003800000), '198.51.100.2', 'fp-2', 'ECDHE-RSA-AES128-GCM-SHA256', 9000, NULL, NULL, 'vpn', NULL, 'ExampleSpider/1.0', NULL, 1500, NULL, NULL, NULL, NULL, NULL, NULL, 'US', NULL)
      `);
      await partialNoBots.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ip, tls_ciphers_sha, req_header_bytes, ua, is_ipv6)
        VALUES
          ('p1', 1700000000000, epoch_ms(1700000000000), '203.0.113.1', 'fp-only', 512, '${chrome}', TRUE),
          ('p1', 1700000100000, epoch_ms(1700000100000), '203.0.113.2', NULL, 1024, '${chrome}', FALSE)
      `);

      const allSections = [
        "tls_fingerprints",
        "tls_ciphers",
        "fingerprint_coverage",
        "req_size_dist",
        "top_ips_header",
        "conn_reuse_dist",
        "ipv6_adoption",
        "proxy_dist",
        "verified_bots_ts",
        "wellknown_bots",
        "bot_efficiency",
        "top_bots",
        "proxies",
      ] as const;
      const baseReq = {
        start_time: "2023-11-14T22:00:00Z",
        end_time: "2023-11-15T00:00:00Z",
        bucket_seconds: 300,
      };
      const chunks = [chunk1, chunk2, emptyChunk];

      const singleMerged: Record<string, unknown> = {};
      for (const sec of allSections) {
        const res = await executeSecurityAggregatesChunked(
          { ...baseReq, sections: [sec] },
          async (onChunk) => {
            for (const c of chunks) await onChunk(c.readContext());
          },
        );
        Object.assign(singleMerged, res);
      }

      const sqlsPerChunk: string[][] = [];
      const combined = await executeSecurityAggregatesChunked(
        { ...baseReq, sections: [...allSections] },
        async (onChunk) => {
          for (const c of chunks) {
            const log: string[] = [];
            sqlsPerChunk.push(log);
            await onChunk(countChunk(c.readContext(), log));
          }
        },
      );
      expect(combined).toEqual(singleMerged);
      expect(sqlsPerChunk).toHaveLength(3);
      expect(sqlsPerChunk[0].length).toBeLessThanOrEqual(6);
      expect(sqlsPerChunk[1].length).toBeLessThanOrEqual(6);
      expect(sqlsPerChunk[2].length).toBeLessThanOrEqual(6);

      // Partial chunk with no matching known-bot UAs and missing tls_cipher:
      const partialSingle: Record<string, unknown> = {};
      for (const sec of allSections) {
        Object.assign(
          partialSingle,
          await executeSecurityAggregatesChunked(
            { ...baseReq, sections: [sec] },
            async (onChunk) => onChunk(partialNoBots.readContext()),
          ),
        );
      }
      const partialSqls: string[] = [];
      const partialCombined = await executeSecurityAggregatesChunked(
        { ...baseReq, sections: [...allSections] },
        async (onChunk) => onChunk(countChunk(partialNoBots.readContext(), partialSqls)),
      );
      expect(partialCombined).toEqual(partialSingle);
      expect(partialSqls.length).toBeLessThanOrEqual(5);

      // wellknown_bots + top_bots without bot_efficiency shares the top-UA scan:
      const botPairSqls: string[] = [];
      const botPair = await executeSecurityAggregatesChunked(
        { ...baseReq, sections: ["wellknown_bots", "top_bots"] },
        async (onChunk) => onChunk(countChunk(chunk1.readContext(), botPairSqls)),
      );
      expect(botPair.wellknown_bots).toEqual(singleMerged.wellknown_bots ? (await executeSecurityAggregatesChunked(
        { ...baseReq, sections: ["wellknown_bots"] },
        async (onChunk) => onChunk(chunk1.readContext()),
      )).wellknown_bots : []);
      expect(botPair.bots).toEqual((await executeSecurityAggregatesChunked(
        { ...baseReq, sections: ["top_bots"] },
        async (onChunk) => onChunk(chunk1.readContext()),
      )).bots);
      expect(botPairSqls).toHaveLength(2);

      // Empty-only chunk run produces identical empty/zero sections:
      const emptyCombined = await executeSecurityAggregatesChunked(
        { ...baseReq, sections: [...allSections] },
        async (onChunk) => onChunk(emptyChunk.readContext()),
      );
      const emptySingle: Record<string, unknown> = {};
      for (const sec of allSections) {
        Object.assign(
          emptySingle,
          await executeSecurityAggregatesChunked(
            { ...baseReq, sections: [sec] },
            async (onChunk) => onChunk(emptyChunk.readContext()),
          ),
        );
      }
      expect(emptyCombined).toEqual(emptySingle);
    } finally {
      await chunk1.reset();
      await chunk2.reset();
      await emptyChunk.reset();
      await partialNoBots.reset();
    }
  });

  it("coalesces top_ips_header with fingerprint_coverage while matching standalone tie/null handling", async () => {
    const { executeSecurityAggregatesChunked } = await import("./security");
    const engine = new DuckDBAnalyticalEngine();
    try {
      await engine.executeSql(`
        INSERT INTO requests (scoped_key, ts_ms, "timestamp", ip, tls_ciphers_sha, req_header_bytes)
        VALUES
          ('hdr', 1700000000000, epoch_ms(1700000000000), '192.0.2.1', 'fp-1', 100),
          ('hdr', 1700000001000, epoch_ms(1700000001000), '192.0.2.1', 'fp-1', 900),
          ('hdr', 1700000002000, epoch_ms(1700000002000), '', 'fp-2', 5000),
          ('hdr', 1700000003000, epoch_ms(1700000003000), NULL, NULL, 9999),
          ('hdr', 1700000004000, epoch_ms(1700000004000), '192.0.2.2', 'fp-3', NULL),
          ${Array.from({ length: 12 }, (_, i) => `('hdr', ${1700000010000 + i}, epoch_ms(${1700000010000 + i}), '198.51.100.${i + 1}', 'fp', ${(i + 1) * 1000})`).join(",")}
      `);
      const baseReq = { start_time: "2023-11-14T22:00:00Z", end_time: "2023-11-14T23:00:00Z" };
      const log: string[] = [];
      const ctx = engine.readContext();
      const counted = {
        ...ctx,
        querySql: async <T = Record<string, unknown>>(sql: string, params?: unknown[], signal?: AbortSignal) => {
          log.push(sql);
          return ctx.querySql<T>(sql, params, signal);
        },
        executeSql: async <T = Record<string, unknown>>(sql: string, params?: unknown[], signal?: AbortSignal) => {
          log.push(sql);
          return ctx.executeSql<T>(sql, params, signal);
        },
      };
      const combined = await executeSecurityAggregatesChunked(
        { ...baseReq, sections: ["fingerprint_coverage", "top_ips_header"] },
        async (onChunk) => onChunk(counted),
      );
      const fpOnly = await executeSecurityAggregatesChunked(
        { ...baseReq, sections: ["fingerprint_coverage"] },
        async (onChunk) => onChunk(ctx),
      );
      const hdrOnly = await executeSecurityAggregatesChunked(
        { ...baseReq, sections: ["top_ips_header"] },
        async (onChunk) => onChunk(ctx),
      );
      expect(log).toHaveLength(1);
      expect(combined.fingerprint_coverage).toEqual(fpOnly.fingerprint_coverage);
      expect(combined.top_ips_header).toEqual(hdrOnly.top_ips_header);
      expect(combined.top_ips_header).toHaveLength(10);
    } finally {
      await engine.reset();
    }
  });
});
