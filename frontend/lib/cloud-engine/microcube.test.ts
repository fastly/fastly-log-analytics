import { describe, it, expect } from "vitest";
import { isEligibleMicrocubeFilter, mergeMicrocubeBuckets, aggregateMicrocubeToNetworkQuality } from "./microcube";

describe("microcube", () => {
  it("isEligibleMicrocubeFilter", () => {
    expect(isEligibleMicrocubeFilter(undefined)).toBe(false);
    expect(isEligibleMicrocubeFilter([{ column: "pop", operator: "=", value: "JFK" }])).toBe(true);
    expect(isEligibleMicrocubeFilter([{ column: "pop", operator: "!=", value: "JFK" }])).toBe(false);
    expect(isEligibleMicrocubeFilter({ pop: { mode: "include", values: ["JFK"] }, cache: { mode: "include", values: ["HIT"] } })).toBe(true);
    expect(isEligibleMicrocubeFilter({ pop: { mode: "exclude", values: ["JFK"] } })).toBe(false);
    expect(isEligibleMicrocubeFilter({ url: { mode: "include", values: ["/a"] } })).toBe(false);
  });

  it("mergeMicrocubeBuckets", () => {
    const a = [{ pop: "JFK", status_class: "2xx", cache_status: "HIT", requests: 10, bytes: 1000, sum_elapsed_us: 100, count_elapsed: 10, sum_ttfb_us: 50, count_ttfb: 10 }];
    const b = [{ pop: "JFK", status_class: "2xx", cache_status: "HIT", requests: 5, bytes: 500, sum_elapsed_us: 50, count_elapsed: 5, sum_ttfb_us: 25, count_ttfb: 5 }];
    const merged = mergeMicrocubeBuckets(a, b);
    expect(merged[0].requests).toBe(15);
  });

  it("aggregateMicrocubeToNetworkQuality", () => {
    const b = [{ pop: "JFK", status_class: "2xx", cache_status: "HIT", requests: 10, bytes: 1000, sum_elapsed_us: 100, count_elapsed: 10, sum_ttfb_us: 50, count_ttfb: 10 }];
    const agg = aggregateMicrocubeToNetworkQuality(b);
    expect((agg.summary as { total_requests: number }).total_requests).toBe(10);
  });
});
