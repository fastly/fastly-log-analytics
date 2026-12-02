import { describe, it, expect } from 'vitest';
import { canonicalSampleProb, htTotal, htEstimatorWithCi, samplingApproximation } from './sampling.js';
import { Aggregator } from "./engine";

describe('sampling estimators', () => {
  it('computes htTotal correctly', () => {
    const values = [10.0, 20.0];
    const probs = [0.5, 0.2];
    expect(htTotal(values, probs)).toBeCloseTo(120.0);
  });

  it('computes htEstimatorWithCi correctly', () => {
    const values = [10.0, 20.0];
    const probs = [0.5, 0.2];
    const { estimate, lower, upper } = htEstimatorWithCi(values, probs);
    expect(estimate).toBeCloseTo(120.0);
    expect(lower).toBeGreaterThanOrEqual(0.0);
    expect(upper).toBeGreaterThan(estimate);
  });

  it('handles empty arrays', () => {
    const { estimate, lower, upper } = htEstimatorWithCi([], []);
    expect(estimate).toBe(0.0);
    expect(lower).toBe(0.0);
    expect(upper).toBe(0.0);
  });

  it("treats missing or invalid sample probabilities as unsampled rows", () => {
    expect([
      canonicalSampleProb(undefined),
      canonicalSampleProb(null),
      canonicalSampleProb(0),
      canonicalSampleProb(-1),
      canonicalSampleProb(Number.NaN),
      canonicalSampleProb(2),
    ]).toEqual([1, 1, 1, 1, 1, 1]);
    expect(canonicalSampleProb(0.25)).toBe(0.25);
    expect(htTotal([1, 1, 1], [1, 0, 0.25])).toBe(6);
  });

  it("rejects mismatched estimator inputs identically to High-Scale", () => {
    expect(() => htTotal([1, 2], [1])).toThrow(/same length/);
    expect(() => htEstimatorWithCi([1], [])).toThrow(/same length/);
  });

  it("emits approximation metadata only when a valid sampled row contributes", () => {
    expect(samplingApproximation([1, undefined, 0])).toEqual({});
    expect(samplingApproximation([1, 0.25])).toEqual({
      _approx: true,
      _approx_note: "Request counts are inverse-probability estimates from sample_prob.",
      sampling: { weighted: true, min_sample_prob: 0.25 },
    });
  });

  it("weights dashboard request, status, byte, and card counts from sample_prob", () => {
    const aggregator = new Aggregator(0, 60_000, ["url"]);
    aggregator.add(2, new Map([
      ["timestamp", [1_000, 2_000]],
      ["status", [200, 503]],
      ["cache", ["HIT", "MISS"]],
      ["resp_bytes", [100, 200]],
      ["sample_prob", [1, 0.25]],
      ["url", ["/exact", "/sampled"]],
    ]));
    const result = aggregator.result();
    expect(result.totalRequests).toBe(5);
    expect(result.buckets[0]).toMatchObject({
      requests: 5,
      bytes: 900,
      s5xx: 4,
      hits: 1,
      cacheRows: 5,
    });
    expect(result.cards.url.top).toEqual([
      { value: "/sampled", count: 4 },
      { value: "/exact", count: 1 },
    ]);
    expect(result.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });
  });
});
