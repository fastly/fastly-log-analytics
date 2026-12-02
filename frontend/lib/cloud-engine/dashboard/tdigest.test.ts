import { describe, expect, it } from "vitest";
import { TDigest } from "./tdigest";

describe("TDigest", () => {
  it("computes exact quantiles for small sample sets and preserves accuracy after merging", () => {
    const d1 = new TDigest();
    const d2 = new TDigest();
    for (let i = 1; i <= 100; i++) d1.add(i);
    for (let i = 101; i <= 200; i++) d2.add(i);

    const merged = new TDigest();
    merged.merge(d1);
    merged.merge(d2);

    expect(merged.count()).toBe(200);
    expect(merged.min()).toBe(1);
    expect(merged.max()).toBe(200);
    expect(merged.quantile(0.5)).toBeCloseTo(100.5, 1);
    expect(merged.quantile(0.95)).toBeCloseTo(190.05, 1);
    expect(merged.quantile(0.99)).toBeCloseTo(198.01, 1);
  });

  it("compresses large streams beyond EXACT_LIMIT and merges accurately", () => {
    const a = new TDigest();
    const b = new TDigest();
    for (let i = 1; i <= 1000; i++) a.add(i);
    for (let i = 1001; i <= 2000; i++) b.add(i);
    a.merge(b);

    expect(a.count()).toBe(2000);
    expect(a.min()).toBe(1);
    expect(a.max()).toBe(2000);
    expect(Math.abs((a.quantile(0.5) ?? 0) - 1000)).toBeLessThan(20);
    expect(Math.abs((a.quantile(0.95) ?? 0) - 1900)).toBeLessThan(25);
    expect(Math.abs((a.quantile(0.99) ?? 0) - 1980)).toBeLessThan(15);
  });

  it("merges per-chunk quantile summaries across disjoint chunks", () => {
    const merged = new TDigest();
    merged.addQuantileSummary({ count: 100, min: 10, p10: 20, p50: 50, p95: 95, p99: 99, max: 100 });
    merged.addQuantileSummary({ count: 100, min: 110, p10: 120, p50: 150, p95: 195, p99: 199, max: 200 });
    expect(merged.count()).toBe(200);
    expect(merged.min()).toBe(10);
    expect(merged.max()).toBe(200);
    expect(merged.quantile(0.5)!).toBeGreaterThanOrEqual(80);
    expect(merged.quantile(0.5)!).toBeLessThanOrEqual(120);
    expect(merged.quantile(0.95)!).toBeGreaterThanOrEqual(180);
  });
});
