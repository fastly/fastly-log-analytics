// @vitest-environment node
import { describe, expect, it } from "vitest";
import { toFiniteNumber } from "./residual-primitives";
import { toNum } from "./security-residual";

const INVALID_DATE = new Date(Number.NaN);

describe("security-residual toNum", () => {
  it.each<[string, unknown, number | null, number | null]>([
    ["bigint", BigInt(42), 42, 42],
    ["number", 1.5, 1.5, 1.5],
    ["NaN", Number.NaN, null, null],
    ["Infinity", Number.POSITIVE_INFINITY, null, null],
    ["valid Date", new Date(1_700_000_000_000), 1_700_000_000_000, 1_700_000_000_000],
    ["invalid Date", INVALID_DATE, Number.NaN, null],
    ["empty string", "", null, null],
    ["blank string", "  ", 0, null],
    ["padded number string", " 12 ", 12, 12],
    ["exponent string", "1e3", 1000, 1000],
    ["hex string", "0x10", 16, 16],
    ["non-numeric string", "abc", null, null],
    ["null", null, null, null],
    ["undefined", undefined, null, null],
    ["boolean", true, null, null],
    ["object", { valueOf: () => 3 }, null, null],
  ])("%s", (_label, value, own, shared) => {
    expect(toNum(value)).toBe(own);
    expect(toFiniteNumber(value)).toBe(shared);
  });
});
