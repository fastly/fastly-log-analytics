import { describe, it, expect } from "vitest";
import { Drain, clusterUrlsWithDrain, matchesTemplate } from "./drain";

describe("Drain pattern clustering", () => {
  it("clusters URLs correctly", () => {
    const urls = [
      { url: "/api/v1/items/1/a", w_count: 10, b_count: 5 },
      { url: "/api/v1/items/2/a", w_count: 15, b_count: 5 },
      { url: "/api/v1/items/3/a", w_count: 20, b_count: 5 },
      { url: "/api/v1/checkout/fail", w_count: 2, b_count: 0 },
    ];

    const clusters = clusterUrlsWithDrain(urls, false, Date.now() - 3600000, 3600000 / 24);

    // We expect two clusters: /api/v1/items/<NUM> and /api/v1/checkout/fail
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
});
