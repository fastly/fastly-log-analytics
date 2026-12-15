// @vitest-environment node
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import type { RollupSample } from "./dashboard/rollup-query";
import { SCATTER_SAMPLE_SIZE } from "./performance";
import { sampleKey, trimSamples } from "./residual-primitives";

const networkTrim = (samples: RollupSample[]) => trimSamples(samples, 300);
const performanceTrim = (samples: RollupSample[]) => trimSamples(samples, SCATTER_SAMPLE_SIZE);

const INPUTS: Array<[number, string | null, number]> = [
  [0, null, 0],
  [0, "", 0],
  [1_700_000_000_000, "/a", 5],
  [1_700_000_000_123, "/ü€?q=1", 42],
  [-1, "x", 999_999],
];

function sample(key: bigint, tsMs: number): RollupSample {
  return { key, tsMs, cache: null, ttfbS: 0, elapsedUs: null, rttUs: null };
}

function overfull(limit: number): RollupSample[] {
  const out: RollupSample[] = [];
  for (let i = 0; i < limit + 5; i++) out.push(sample(BigInt((i * 7919) % (limit + 3)), 1_000 - i));
  return out;
}

describe("residual sample keys", () => {
  it("hashes every residual onto the summaries' 2^63 scale", () => {
    expect(INPUTS.map(([t, u, r]) => sampleKey(t, u, r).toString())).toMatchInlineSnapshot(`
      [
        "4854771535751487718",
        "4854771535751487718",
        "7168070755806230105",
        "76884917707200129",
        "8756944024878187627",
      ]
    `);
    for (const [t, u, r] of INPUTS) {
      expect(sampleKey(t, u, r)).toBeLessThan(BigInt(1) << BigInt(63));
    }
  });

  it("matches the Rust summary vectors", () => {
    const vectors = JSON.parse(
      readFileSync(resolve(__dirname, "../../../compute/cloud/tests/fixtures/sample_keys.json"), "utf8"),
    ) as Array<{ ts_ms: number; url: string | null; row: number; key: string }>;
    expect(vectors.length).toBeGreaterThan(0);
    for (const v of vectors) expect(sampleKey(v.ts_ms, v.url, v.row).toString()).toBe(v.key);
  });

  it.each([
    ["network", networkTrim, 300],
    ["performance", performanceTrim, SCATTER_SAMPLE_SIZE],
  ] as const)("%s trim keeps the lowest keys, ties by time, in place", (_name, trim, limit) => {
    const under = [sample(BigInt(5), 1), sample(BigInt(1), 2)];
    expect(trim(under)).toBe(under);
    expect(under.map((s) => s.key)).toEqual([BigInt(5), BigInt(1)]);

    const full = overfull(limit);
    const expected = [...full]
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : a.tsMs - b.tsMs))
      .slice(0, limit);
    const trimmed = trim(full);
    expect(trimmed).toBe(full);
    expect(trimmed).toHaveLength(limit);
    expect(trimmed.map((s) => [s.key, s.tsMs])).toEqual(expected.map((s) => [s.key, s.tsMs]));
  });
});
