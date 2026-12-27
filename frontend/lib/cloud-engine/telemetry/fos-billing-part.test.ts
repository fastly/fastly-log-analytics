// @vitest-environment node
import { describe, expect, it } from "vitest";
import type { DecodedColumns } from "../dashboard/parquet";
import {
  decodeFosBillingPart,
  FOS_BILLING_PART_COLUMNS,
} from "./fos-billing-part";

const DAY_MS = 86_400_000;
const DAY_1 = Math.floor(Date.parse("2026-10-31T00:00:00Z") / DAY_MS);
const DAY_2 = DAY_1 + 1;

function makeDecoded(
  rows: Array<Partial<Record<(typeof FOS_BILLING_PART_COLUMNS)[number], unknown>>>,
  omitColumns: readonly string[] = [],
): DecodedColumns {
  const columns = new Map<string, ArrayLike<unknown>>();
  for (const name of FOS_BILLING_PART_COLUMNS) {
    if (omitColumns.includes(name)) continue;
    columns.set(
      name,
      rows.map((row) => (name in row ? row[name] : null)),
    );
  }
  return { rows: rows.length, columns };
}

describe("decodeFosBillingPart", () => {
  it("decodes multi-day source and agg rows with bigint ints, tri-state del_complete, created_at_ms, and d_ms", () => {
    const retentionCreatedMs = Date.parse("2026-10-01T05:00:00Z");
    const directDeleteMaxMs = DAY_1 * DAY_MS + 19 * 3_600_000;
    const part = decodeFosBillingPart(
      makeDecoded([
        {
          rec: "source",
          day: BigInt(DAY_1),
          name: "processed/ops/fos_usage/year=2026/month=10/day=31/hour=00/window=1-2-a-n3.parquet",
          n: BigInt(3),
          c_ms: BigInt(DAY_1 * DAY_MS + 1000),
          d_ms: BigInt(DAY_1 * DAY_MS + 5000),
        },
        {
          rec: "source",
          day: BigInt(DAY_2),
          name: "processed/ops/fos_usage/year=2026/month=11/day=01/hour=00/window=3-4-b-n0.parquet",
          n: BigInt(0),
          c_ms: null,
          d_ms: null,
        },
        {
          rec: "agg",
          day: BigInt(DAY_1),
          op: "PUT",
          op_class: "A",
          dataset: "pq_request",
          caller: "worker:ingest",
          cdn_cache: "DIRECT",
          c_ms: BigInt(DAY_1 * DAY_MS + 1000),
          d_ms: BigInt(DAY_1 * DAY_MS + 5000),
          created_at_ms: null,
          n: BigInt(7),
          bytes_in: BigInt(4096),
          bytes_out: BigInt(0),
          bytes_deleted: BigInt(0),
          del_complete: null,
          est_cost_usd: 0.0007,
        },
        {
          rec: "agg",
          day: BigInt(DAY_1),
          op: "DELETE_OBJECTS",
          op_class: "A",
          dataset: "raw_request",
          caller: "cron:raw_delete",
          cdn_cache: "DIRECT",
          c_ms: BigInt(DAY_1 * DAY_MS + 2000),
          d_ms: BigInt(directDeleteMaxMs),
          created_at_ms: null,
          n: BigInt(2),
          bytes_in: BigInt(0),
          bytes_out: BigInt(0),
          bytes_deleted: BigInt(900),
          del_complete: false,
          est_cost_usd: 0.0002,
        },
        {
          rec: "agg",
          day: BigInt(DAY_1),
          op: "DELETE",
          op_class: "A",
          dataset: "pq_ops",
          caller: "cron:retention",
          cdn_cache: "DIRECT",
          c_ms: BigInt(DAY_1 * DAY_MS + 3000),
          d_ms: BigInt(DAY_1 * DAY_MS + 4000),
          created_at_ms: BigInt(retentionCreatedMs),
          n: BigInt(1),
          bytes_in: BigInt(0),
          bytes_out: BigInt(0),
          bytes_deleted: BigInt(500),
          del_complete: true,
          est_cost_usd: 0.0001,
        },
      ]),
    );

    expect(part).not.toBeNull();
    expect([...part!.byDay.keys()].sort()).toEqual([DAY_1, DAY_2]);

    const day1 = part!.byDay.get(DAY_1)!;
    expect(day1.sources).toEqual([
      {
        key: "processed/ops/fos_usage/year=2026/month=10/day=31/hour=00/window=1-2-a-n3.parquet",
        rows: 3,
        minTs: DAY_1 * DAY_MS + 1000,
        maxTs: DAY_1 * DAY_MS + 5000,
      },
    ]);
    expect(day1.rows).toEqual([
      {
        timestamp: DAY_1 * DAY_MS,
        op: "PUT",
        op_class: "A",
        op_count: 7,
        dataset: "pq_request",
        caller: "worker:ingest",
        cdn_cache: "DIRECT",
        bytes_in: 4096,
        bytes_out: 0,
        bytes_deleted: 0,
        est_cost_usd: 0.0007,
      },
      {
        timestamp: directDeleteMaxMs,
        op: "DELETE_OBJECTS",
        op_class: "A",
        op_count: 2,
        dataset: "raw_request",
        caller: "cron:raw_delete",
        cdn_cache: "DIRECT",
        bytes_in: 0,
        bytes_out: 0,
        bytes_deleted: 900,
        bytes_deleted_complete: false,
        est_cost_usd: 0.0002,
      },
      {
        timestamp: DAY_1 * DAY_MS,
        op: "DELETE",
        op_class: "A",
        op_count: 1,
        dataset: "pq_ops",
        caller: "cron:retention",
        cdn_cache: "DIRECT",
        bytes_in: 0,
        bytes_out: 0,
        bytes_deleted: 500,
        bytes_deleted_complete: true,
        created_at: retentionCreatedMs,
        est_cost_usd: 0.0001,
      },
    ]);
    expect("bytes_deleted_complete" in day1.rows[0]).toBe(false);
    expect("created_at" in day1.rows[0]).toBe(false);
    expect("created_at" in day1.rows[1]).toBe(false);

    const day2 = part!.byDay.get(DAY_2)!;
    expect(day2.sources).toHaveLength(1);
    expect(day2.sources[0].rows).toBe(0);
    expect(day2.rows).toEqual([]);
  });

  it("returns null for empty, missing-column, or malformed parts", () => {
    const validSource = {
      rec: "source",
      day: DAY_1,
      name: "processed/ops/fos_usage/a.parquet",
      n: 1,
      c_ms: DAY_1 * DAY_MS,
      d_ms: DAY_1 * DAY_MS,
    };
    const validAgg = {
      rec: "agg",
      day: DAY_1,
      op: "GET",
      op_class: "B",
      dataset: "pq_request",
      caller: "api:file",
      cdn_cache: "MISS",
      c_ms: DAY_1 * DAY_MS,
      d_ms: DAY_1 * DAY_MS,
      created_at_ms: null,
      n: 1,
      bytes_in: 0,
      bytes_out: 100,
      bytes_deleted: 0,
      del_complete: null,
      est_cost_usd: 0.0001,
    };

    expect(decodeFosBillingPart(makeDecoded([]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([validSource], ["del_complete"]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([{ ...validSource, rec: "other" }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([{ ...validSource, day: null }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([{ ...validSource, day: 1.5 }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([{ ...validSource, name: "" }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([{ ...validSource, n: -1 }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([{ ...validSource, n: 1.2 }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([validSource, validSource]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([validAgg]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([validSource, { ...validAgg, op_class: "Z" }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([validSource, { ...validAgg, cdn_cache: "BAD" }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([validSource, { ...validAgg, del_complete: "yes" }]))).toBeNull();
    expect(decodeFosBillingPart(makeDecoded([validSource, { ...validAgg, bytes_in: -1 }]))).toBeNull();
    expect(
      decodeFosBillingPart(
        makeDecoded([
          validSource,
          { ...validAgg, op: "DELETE", created_at_ms: null, d_ms: null },
        ]),
      ),
    ).toBeNull();
  });
});
