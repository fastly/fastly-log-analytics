import { describe, expect, it } from "vitest";
import { refStem } from "./ref-stem";

const unicodeLower = (s: string) => s.toLowerCase();
const asciiLower = (s: string) => s.replace(/[A-Z]+/g, (c) => c.toLowerCase());

const securityRefStem = (ip: string, ua: string, referer: string) => refStem(ip, ua, referer, unicodeLower);
const insightsRefStem = (ip: string, ua: string, referer: string) => refStem(ip, ua, referer, asciiLower);

type Row = [ip: string, ua: string, referer: string, security: string | null, insights: string | null];

const rows: Row[] = [
  ["", "Mozilla/5.0", "https://www.google.com/", null, null],
  ["1.2.3.4", "Mozilla/5.0", "", null, null],
  ["1.2.3.4", "Mozilla/5.0", "-", null, null],
  ["1.2.3.4", "Mozilla/5.0", "https://www.Google.com/search", "google", "google"],
  ["1.2.3.4", "Mozilla/5.0", "http://news.ycombinator.com:443/x", "news", "news"],
  ["1.2.3.4", "Mozilla/5.0", "not a url", null, null],
  ["1.2.3.4", "Googlebot/2.1", "https://www.google.com/", null, null],
  ["1.2.3.4", "Mozilla HeadlessChrome", "https://example.com/", null, null],
  ["1.2.3.4", "Claude-User/1.0", "", "claude", "claude"],
  ["1.2.3.4", "Meta-ExternalFetcher/1.1", "-", "meta", "meta"],
  ["1.2.3.4", "Meta-ExternalAgent/1.1", "https://example.com/", null, null],
  ["1.2.3.4", "Perplexity-User/1.0", "https://www.bing.com/", "perplexity", "perplexity"],
  ["1.2.3.4", "-User", "https://duck.com/", "duck", "duck"],
  ["1.2.3.4", "Kelvin-User", "", "kelvin", "elvin"],
  ["1.2.3.4", "Mozilla/5.0", "https://İstanbul.example/", "i̇stanbul", "İstanbul"],
  ["1.2.3.4", "ÄBOT", "https://example.com/", null, null],
];

describe("refStem", () => {
  it.each(rows)("ip=%j ua=%j referer=%j", (ip, ua, referer, security, insights) => {
    expect(securityRefStem(ip, ua, referer)).toBe(security);
    expect(insightsRefStem(ip, ua, referer)).toBe(insights);
  });
});
