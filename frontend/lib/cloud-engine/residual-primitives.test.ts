// @vitest-environment node
import type { SchemaElement } from "hyparquet";
import { describe, expect, it } from "vitest";
import {
  getOrCreateAgg,
  getOrCreateSeriesBucket,
  incrementFieldCount,
  parquetKind,
  toBoolean,
  toFiniteNumber,
  toStringValue,
  type ParquetKindPolicy,
} from "./residual-primitives";

const standardPolicy: ParquetKindPolicy = {
  boolean: false,
  int32: true,
  float32: true,
};
const booleanPolicy: ParquetKindPolicy = {
  boolean: true,
  int32: true,
  float32: true,
};
const narrowPolicy: ParquetKindPolicy = {
  boolean: true,
  int32: false,
  float32: false,
};

const schema = (
  type: SchemaElement["type"],
  extra: Partial<SchemaElement> = {},
): SchemaElement => ({ type, ...extra }) as SchemaElement;

describe("parquetKind", () => {
  it.each([
    ["logical string", schema("BYTE_ARRAY", { logical_type: { type: "STRING" } }), "s"],
    ["converted UTF-8", schema("BYTE_ARRAY", { converted_type: "UTF8" }), "s"],
    ["signed int64", schema("INT64", { logical_type: { type: "INTEGER", bitWidth: 64, isSigned: true } }), "i"],
    ["plain int64", schema("INT64"), "i"],
    ["int32", schema("INT32"), "i"],
    ["double", schema("DOUBLE"), "f"],
    ["float", schema("FLOAT"), "f"],
    ["logical millisecond timestamp", schema("INT64", {
      logical_type: { type: "TIMESTAMP", isAdjustedToUTC: true, unit: "MILLIS" },
    }), "ts"],
    ["converted millisecond timestamp", schema("INT64", { converted_type: "TIMESTAMP_MILLIS" }), "ts"],
  ] as const)("accepts %s under the standard policy", (_name, element, expected) => {
    expect(parquetKind(element, standardPolicy)).toBe(expected);
  });

  it.each([
    ["boolean", schema("BOOLEAN")],
    ["unannotated bytes", schema("BYTE_ARRAY")],
    ["unsigned int64", schema("INT64", {
      logical_type: { type: "INTEGER", bitWidth: 64, isSigned: false },
    })],
    ["logical microsecond timestamp", schema("INT64", {
      logical_type: { type: "TIMESTAMP", isAdjustedToUTC: true, unit: "MICROS" },
    })],
    ["converted microsecond timestamp", schema("INT64", { converted_type: "TIMESTAMP_MICROS" })],
    ["fixed bytes", schema("FIXED_LEN_BYTE_ARRAY")],
  ] as const)("rejects %s under the standard policy", (_name, element) => {
    expect(parquetKind(element, standardPolicy)).toBeNull();
  });

  it.each([
    ["boolean", schema("BOOLEAN"), booleanPolicy, "b"],
    ["int32", schema("INT32"), narrowPolicy, null],
    ["float", schema("FLOAT"), narrowPolicy, null],
    ["double", schema("DOUBLE"), narrowPolicy, "f"],
    ["boolean", schema("BOOLEAN"), narrowPolicy, "b"],
  ] as const)("applies explicit policy to %s", (_name, element, policy, expected) => {
    expect(parquetKind(element, policy)).toBe(expected);
  });
});

describe("residual coercions", () => {
  it.each([
    [42, 42],
    [BigInt(42), 42],
    [new Date(42), 42],
    [" 42.5 ", 42.5],
  ])("coerces finite numbers from %p", (value, expected) => {
    expect(toFiniteNumber(value)).toBe(expected);
  });

  it.each([NaN, Infinity, new Date(NaN), "", "   ", "nope", true, null])(
    "rejects non-finite numeric input %p",
    (value) => {
      expect(toFiniteNumber(value)).toBeNull();
    },
  );

  it.each([
    [true, true],
    [false, false],
    [1, true],
    [0, false],
    [BigInt(-1), true],
    [" TRUE ", true],
    ["0", false],
  ])("coerces booleans from %p", (value, expected) => {
    expect(toBoolean(value)).toBe(expected);
  });

  it.each(["", "yes", {}, null])("rejects unsupported boolean input %p", (value) => {
    expect(toBoolean(value)).toBeNull();
  });

  it("keeps empty-string acceptance explicit", () => {
    expect(toStringValue("", { empty: "allow" })).toBe("");
    expect(toStringValue("", { empty: "reject" })).toBeNull();
    expect(toStringValue(" ", { empty: "reject" })).toBe(" ");
    expect(toStringValue(1, { empty: "allow" })).toBeNull();
  });
});

describe("residual map buckets", () => {
  it("reuses aggregate entries", () => {
    const values = new Map();
    expect(getOrCreateAgg(values, "x")).toBe(getOrCreateAgg(values, "x"));
    expect(values.size).toBe(1);
  });

  it("reuses nested series buckets without merging dimensions", () => {
    const series = new Map();
    const first = getOrCreateSeriesBucket(series, "country", "US", 300_000);
    expect(getOrCreateSeriesBucket(series, "country", "US", 300_000)).toBe(first);
    expect(getOrCreateSeriesBucket(series, "country", "CA", 300_000)).not.toBe(first);
    expect(getOrCreateSeriesBucket(series, "country", "US", 600_000)).not.toBe(first);
  });

  it("increments field counts independently", () => {
    const fields = new Map<string, Map<string, number>>();
    incrementFieldCount(fields, "cache", "HIT");
    incrementFieldCount(fields, "cache", "HIT");
    incrementFieldCount(fields, "cache", "MISS");
    expect(Object.fromEntries(fields.get("cache") ?? [])).toEqual({ HIT: 2, MISS: 1 });
  });
});
