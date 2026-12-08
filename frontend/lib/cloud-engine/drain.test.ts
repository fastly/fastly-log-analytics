import { describe, it, expect } from "vitest";
import { clusterUrlsWithDrain, matchesTemplate } from "./drain";

describe("Drain pattern clustering", () => {
  it("clusters URLs correctly", () => {
    const urls = [
      { url: "/api/v1/items/1/a", w_count: 10, b_count: 5 },
      { url: "/api/v1/items/2/a", w_count: 15, b_count: 5 },
      { url: "/api/v1/items/3/a", w_count: 20, b_count: 5 },
      { url: "/api/v1/checkout/fail", w_count: 2, b_count: 0 },
    ];

    const clusters = clusterUrlsWithDrain(urls, false, Date.now() - 3600000, 3600000 / 24);

    expect(clusters.length).toBe(2);

    const templates = clusters.map(c => c.template);
    expect(templates).toContain("/api/v1/items/<NUM>/a");
    expect(templates).toContain("/api/v1/checkout/fail");
  });

  it("CRITICAL denoise semantic rule - most specific template", () => {
    const templates = [
      ["api", "v1", "<*>", "<*>"],
      ["api", "v1", "checkout", "fail"]
    ];

    templates.sort((a, b) => {
      const wA = a.filter(x => x === "<*>").length;
      const wB = b.filter(x => x === "<*>").length;
      if (wA !== wB) return wA - wB;
      return b.length - a.length;
    });

    expect(templates[0]).toEqual(["api", "v1", "checkout", "fail"]);
    expect(templates[1]).toEqual(["api", "v1", "<*>", "<*>"]);

    const tokens = ["api", "v1", "checkout", "fail"];
    const matchIdx = templates.findIndex(t => matchesTemplate(tokens, t));
    expect(matchIdx).toBe(0);
  });

  it("scrubs compressed IPv6 in both template and sampleUrls when maskIps is true", () => {
    const clusters = clusterUrlsWithDrain(
      [{ url: "/allowlist/2001:db8::42/check?peer=2001%3Adb8%3A%3A1", w_count: 5, b_count: 1 }],
      true,
      Date.now() - 3600000,
      3600000 / 24,
    );
    expect(clusters.length).toBe(1);
    expect(clusters[0].template).not.toContain("2001:db8::42");
    expect(JSON.stringify(clusters[0].sampleUrls)).not.toContain("2001:db8");
    expect(JSON.stringify(clusters[0].sampleUrls)).not.toContain("2001%3Adb8");
  });
});
