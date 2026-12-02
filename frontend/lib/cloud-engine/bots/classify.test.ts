// @vitest-environment node
import { readFileSync } from "node:fs";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
const api = vi.hoisted(() => ({ responses: [] as Response[] }));
import {
  applyBotSourceConfiguration,
  classifyUserAgentCounts,
  classifyUserAgentCountsSync,
  loadWellKnownBots,
  resetBotSourceCacheForTests,
  type WellKnownBot,
} from "./classify";
import { summarizeBotEfficiencyRows } from "./summarize";
import { WELL_KNOWN_BOTS } from "./well-known-bots.generated";

const GOOGLEBOT = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)";
const BINGBOT = "Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)";
const CHROME =
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36";
const ADIDXBOT = "Mozilla/5.0 (compatible; adidxbot/2.0; +http://www.bing.com/bingbot.htm)";

const ROWS: [string, number][] = [
  [GOOGLEBOT, 50],
  [BINGBOT, 40],
  ["curl/8.4.0", 30],
  [CHROME, 1000],
  [ADIDXBOT, 7],
  ["facebookexternalhit/1.1", 5],
  ["", 99],
];

// Expected values come from backend classify_ua_counts over the bundled seed.
describe("classifyUserAgentCounts", () => {
  beforeEach(() => {
    api.responses = [];
    resetBotSourceCacheForTests();
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => api.responses.shift() ?? new Response(
        JSON.stringify({ enabled_ua_source_ids: ["well-known-bots"], generation: null }),
        { status: 200 },
      )),
    );
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("fetches classifier config from self.location.origin in Web Workers without NEXT_PUBLIC_API_URL", async () => {
    const prevBase = process.env.NEXT_PUBLIC_API_URL;
    delete process.env.NEXT_PUBLIC_API_URL;
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify({ enabled_ua_source_ids: ["well-known-bots"], generation: "w1" }), { status: 200 }),
    );
    vi.stubGlobal("fetch", fetchMock);
    vi.stubGlobal("location", { origin: "https://cloud.example.test", protocol: "https:" });
    try {
      expect(globalThis.window).toBeUndefined();
      const loaded = await loadWellKnownBots();
      expect(loaded.length).toBeGreaterThan(0);
      expect(fetchMock).toHaveBeenCalledWith(
        "https://cloud.example.test/api/bot-sources/classifier",
        { credentials: "same-origin" },
      );
    } finally {
      if (prevBase !== undefined) process.env.NEXT_PUBLIC_API_URL = prevBase;
    }
  });

  it("honors the persisted enabled UA source configuration", async () => {
    const all = await loadWellKnownBots();
    expect(all.length).toBeGreaterThan(0);
    expect(applyBotSourceConfiguration(all, [])).toEqual([]);
    expect(applyBotSourceConfiguration(all, ["well-known-bots"])).toBe(all);
  });

  it("fails closed and reloads the catalog when the source generation changes", async () => {
    api.responses = [
      new Response(JSON.stringify({ enabled_ua_source_ids: ["well-known-bots"], generation: "1" }), { status: 200 }),
      new Response(JSON.stringify({ enabled_ua_source_ids: [], generation: "2" }), { status: 200 }),
      new Response("unavailable", { status: 503 }),
    ];
    expect((await loadWellKnownBots()).length).toBeGreaterThan(0);
    expect(await loadWellKnownBots()).toEqual([]);
    resetBotSourceCacheForTests();
    expect(await loadWellKnownBots()).toEqual([]);
  });

  it("matches the High-Scale classifier on real user agents", async () => {
    expect(await classifyUserAgentCounts(ROWS, 10)).toEqual([
      { id: "google-crawler", name: "Google Crawler", category: "google", request_count: 50 },
      { id: "bing-crawler", name: "Bing Crawler", category: "microsoft", request_count: 47 },
      { id: "curl", name: "Curl", category: "tool", request_count: 30 },
      { id: "bing-ads", name: "Bing Ads", category: "microsoft", request_count: 7 },
      { id: "facebook-share-crawler", name: "Facebook Share Crawler", category: "ai", request_count: 5 },
      { id: "imessage-preview", name: "Imessage Preview", category: "apple", request_count: 5 },
    ]);
  });

  it("keeps the top n by request count", async () => {
    expect((await classifyUserAgentCounts(ROWS, 2)).map((b) => [b.id, b.request_count])).toEqual([
      ["google-crawler", 50],
      ["bing-crawler", 47],
    ]);
  });

  it("names bots the way Python title-cases ids, including after digits", async () => {
    expect(
      await classifyUserAgentCounts(
        [
          ["Mozilla/5.0 (compatible; 007ac9 Crawler; http://crawler.007ac9.net/)", 4],
          ["crawler4j (http://code.google.com/p/crawler4j/)", 2],
          ["CCBot/2.0 (http://commoncrawl.org/faq/)", 3],
        ],
        10,
      ),
    ).toEqual([
      { id: "sistrix-007ac9-crawler", name: "Sistrix 007Ac9 Crawler", category: "unknown", request_count: 4 },
      { id: "ccbot-crawler", name: "Ccbot Crawler", category: "archive", request_count: 3 },
      { id: "commoncrawl-crawler", name: "Commoncrawl Crawler", category: "academic", request_count: 3 },
      { id: "java-crawler4j", name: "Java Crawler4J", category: "programmatic", request_count: 2 },
    ]);
  });

  it("returns nothing when no user agent is logged", async () => {
    expect(await classifyUserAgentCounts([], 10)).toEqual([]);
    expect(await classifyUserAgentCounts([["", 5]], 10)).toEqual([]);
  });

  it("coalesces concurrent classifier fetches while preserving sequential generation checks", async () => {
    const fetchMock = globalThis.fetch as unknown as ReturnType<typeof vi.fn>;
    fetchMock.mockClear();
    const [a, b, c] = await Promise.all([
      loadWellKnownBots(),
      loadWellKnownBots(),
      loadWellKnownBots(),
    ]);
    expect(a.length).toBeGreaterThan(0);
    expect(b.length).toBe(a.length);
    expect(c.length).toBe(a.length);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    await loadWellKnownBots();
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it("breaks equal bot counts by id regardless of catalog order", () => {
    const bot = (id: string, pattern: RegExp): WellKnownBot => ({
      id,
      name: id,
      category: "test",
      patterns: [pattern],
      patternTexts: [pattern.source],
      referralStems: [],
      verificationDomains: [],
      aliases: [],
    });
    const rows = [["both", 7] as const];
    const alpha = bot("alpha", /both/);
    const zulu = bot("zulu", /both/);
    expect(classifyUserAgentCountsSync(rows, 2, [zulu, alpha]).top.map((row) => row.id))
      .toEqual(["alpha", "zulu"]);
  });
});

describe("well-known bots browser copy", () => {
  it("matches backend/utils/well_known_bots_seed.json (rerun scripts/generate-well-known-bots.mjs)", () => {
    const seed = JSON.parse(
      readFileSync(path.join(__dirname, "../../../../backend/utils/well_known_bots_seed.json"), "utf8"),
    ) as {
      id?: string;
      categories?: string[];
      pattern?: { accepted?: string[] };
      verification?: { domains?: string[] };
      aliases?: string[];
    }[];
    const derived = seed.map((e) => [
      e.id ?? "unknown",
      e.categories?.[0] ?? "unknown",
      e.pattern?.accepted ?? [],
      e.verification?.domains ?? [],
      e.aliases ?? [],
    ]);
    // Referral stems are checked against the backend by tests/utils/test_well_known_bots_browser_copy.py.
    expect(WELL_KNOWN_BOTS.map(([id, category, patterns, , domains, aliases]) => [id, category, patterns, domains, aliases]))
      .toEqual(derived);
  });

  it("compiles every pattern as a JavaScript regular expression", () => {
    const bad = WELL_KNOWN_BOTS.flatMap(([id, , patterns]) =>
      patterns.flatMap((p) => {
        try {
          new RegExp(p, "i");
          return [];
        } catch {
          return [`${id}: ${p}`];
        }
      }),
    );
    expect(bad).toEqual([]);
  });
});

describe("summarizeBotEfficiencyRows deduplication and naming", () => {
  it("does not misname generic AdsBot as duplicate Google Adsbot Mobile or generic 'bot' as Google Crawler", async () => {
    const rows: [string, string, number, number][] = [
      ["site", "", 10000, 10_000_000],
      ["ua", "Mozilla/5.0 (Linux; Android 5.0) AdsBot-Google-Mobile (+http://www.google.com/mobile/adsbot.html)", 3677, 4_000_000],
      ["ua", "Mozilla/5.0 (compatible; AdsBot/1.0)", 3445, 3_500_000],
      ["ua", "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", 548, 600_000],
      ["ua", "Mozilla/5.0 (compatible; Googlebot; +http://www.google.com/bot.html)", 100, 100_000],
      ["ua", "Mozilla/5.0 (compatible; bot)", 3594, 3_600_000],
    ];
    const result = await summarizeBotEfficiencyRows(rows);
    const names = result.map((r) => r.bot_name);

    // No duplicate bot names
    expect(new Set(names).size).toBe(names.length);

    // Google Adsbot Mobile appears once, under Google, with only mobile requests
    const adsbotMobile = result.filter((r) => r.bot_name === "Google Adsbot Mobile");
    expect(adsbotMobile).toHaveLength(1);
    expect(adsbotMobile[0]).toMatchObject({ category: "Google", request_count: 3677 });

    // Generic AdsBot token is not misnamed as Google Adsbot Mobile
    expect(result.find((r) => r.bot_name === "Adsbot")).toMatchObject({
      category: "General Bot",
      request_count: 3445,
    });

    // Googlebot/2.1 and slashless Googlebot merge into ONE Google Crawler row under Google
    const googleCrawler = result.filter((r) => r.bot_name === "Google Crawler");
    expect(googleCrawler).toHaveLength(1);
    expect(googleCrawler[0]).toMatchObject({ category: "Google", request_count: 648 });

    // Generic "bot" token is NOT misclassified as Google Crawler
    expect(result.find((r) => r.bot_name === "Bot")).toMatchObject({
      category: "General Bot",
      request_count: 3594,
    });
  });
});
