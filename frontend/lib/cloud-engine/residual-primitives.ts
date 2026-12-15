import type { SchemaElement } from "hyparquet";
import { Histogram } from "./dashboard/histogram";
import { emptyAgg, type RollupAgg, type RollupSample } from "./dashboard/rollup-query";

export function addElapsed(agg: RollupAgg, elapsed: number | null, weight = 1): void {
  if (elapsed === null) return;
  (agg.hists.elapsed ??= new Histogram()).add(elapsed, weight);
  agg.elapsedCount += weight;
  agg.elapsedSum += elapsed * weight;
}

export type ParquetKind = "s" | "i" | "f" | "b" | "ts" | null;

export type ParquetKindPolicy = Readonly<{
  boolean: boolean;
  int32: boolean;
  float32: boolean;
}>;

export function parquetKind(
  element: SchemaElement,
  policy: ParquetKindPolicy,
): ParquetKind {
  const logical = element.logical_type;
  switch (element.type) {
    case "BOOLEAN":
      return policy.boolean ? "b" : null;
    case "BYTE_ARRAY":
      return logical?.type === "STRING" || element.converted_type === "UTF8" ? "s" : null;
    case "INT64":
      if (logical?.type === "TIMESTAMP") return logical.unit === "MILLIS" ? "ts" : null;
      if (element.converted_type === "TIMESTAMP_MILLIS") return "ts";
      if (element.converted_type === "TIMESTAMP_MICROS") return null;
      if (logical?.type === "INTEGER" && !logical.isSigned) return null;
      return "i";
    case "INT32":
      return policy.int32 ? "i" : null;
    case "DOUBLE":
      return "f";
    case "FLOAT":
      return policy.float32 ? "f" : null;
    default:
      return null;
  }
}

export function toFiniteNumber(value: unknown): number | null {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "bigint") return Number(value);
  if (value instanceof Date) return Number.isFinite(value.getTime()) ? value.getTime() : null;
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) return null;
    const number = Number(trimmed);
    return Number.isFinite(number) ? number : null;
  }
  return null;
}

export function toBoolean(value: unknown): boolean | null {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return value !== 0;
  if (typeof value === "bigint") return value !== BigInt(0);
  if (typeof value === "string") {
    const normalized = value.trim().toLowerCase();
    if (normalized === "true" || normalized === "1") return true;
    if (normalized === "false" || normalized === "0") return false;
  }
  return null;
}

export function toStringValue(
  value: unknown,
  policy: Readonly<{ empty: "allow" | "reject" }>,
): string | null {
  if (typeof value !== "string") return null;
  if (policy.empty === "reject" && value.length === 0) return null;
  return value;
}

export function getOrCreateAgg(
  values: Map<string, RollupAgg>,
  key: string,
): RollupAgg {
  let agg = values.get(key);
  if (!agg) {
    agg = emptyAgg();
    values.set(key, agg);
  }
  return agg;
}

export function getOrCreateSeriesBucket(
  series: Map<string, Map<string, Map<number, RollupAgg>>>,
  field: string,
  value: string,
  bucket: number,
): RollupAgg {
  let byValue = series.get(field);
  if (!byValue) {
    byValue = new Map();
    series.set(field, byValue);
  }
  let byBucket = byValue.get(value);
  if (!byBucket) {
    byBucket = new Map();
    byValue.set(value, byBucket);
  }
  let agg = byBucket.get(bucket);
  if (!agg) {
    agg = emptyAgg();
    byBucket.set(bucket, agg);
  }
  return agg;
}

export function incrementFieldCount(
  fields: Map<string, Map<string, number>>,
  field: string,
  value: string,
): void {
  let counts = fields.get(field);
  if (!counts) {
    counts = new Map<string, number>();
    fields.set(field, counts);
  }
  counts.set(value, (counts.get(value) ?? 0) + 1);
}

const FNV_OFFSET = BigInt("0xcbf29ce484222325");
const FNV_PRIME = BigInt("0x100000001b3");
const MASK_64 = BigInt("0xffffffffffffffff");

export function sampleKey(tsMs: number, url: string | null, row: number): bigint {
  const input = `${tsMs}|${url ?? ""}|${row}`;
  let h = FNV_OFFSET;
  for (let i = 0; i < input.length; i++) {
    h ^= BigInt(input.charCodeAt(i));
    h = (h * FNV_PRIME) & MASK_64;
  }
  return h >> BigInt(1);
}

export function trimSamples(samples: RollupSample[], limit: number): RollupSample[] {
  if (samples.length <= limit) return samples;
  samples.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : a.tsMs - b.tsMs));
  samples.length = limit;
  return samples;
}
