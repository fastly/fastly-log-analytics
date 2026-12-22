import { describe, expect, it } from "vitest";
import type { StorageBillingInterval } from "./storageBilling";
import { liveSinceSnapshot, storageImpactBreakdown } from "./storageImpact";
import type { FosUsageRow } from "./summary";

const DAY = 86_400_000;
const now = 100 * DAY;
const window = { from: now - 30 * DAY, to: now };

const live = (dataset: string, bytes: number): StorageBillingInterval => ({
  id: `${dataset}:${bytes}`,
  dataset,
  kind: "live",
  bytes,
  billedFrom: now - DAY,
  billedUntil: now,
  complete: true,
  provenance: "cloud:inventory",
});

const deletion = (dataset: string, caller: string, bytes: number, at = now - DAY): FosUsageRow => ({
  timestamp: at,
  op: "DELETE_OBJECTS",
  op_class: "A",
  op_count: 1,
  dataset,
  caller,
  cdn_cache: "DIRECT",
  bytes_in: 0,
  bytes_out: 0,
  bytes_deleted: bytes,
  bytes_deleted_complete: true,
  est_cost_usd: 0,
});

describe("storageImpactBreakdown", () => {
  it("splits Cloud storage into the same rows High-Scale shows", () => {
    const out = storageImpactBreakdown({
      live: [live("pq_request", 700), live("pq_rum", 100), live("pq_ops", 50)],
      ingestDeleted: [{ ...live("raw_request", 400), kind: "minimum_billed", deletedAt: now - DAY }],
      fosRows: [
        deletion("raw_rum", "cron:raw_delete", 30),
        deletion("pq_request", "worker:request_compact", 200),
        deletion("pq_rum", "cron:rum_compact", 20),
        deletion("pq_request", "cron:retention", 90),
        deletion("pq_request", "cron:delete_data", 5),
        deletion("pq_request", "cron:retention", 999, now - 40 * DAY),
        deletion("raw_request", "cron:raw_delete", 77),
      ],
      window,
    });
    expect(out).toEqual({
      requestLogBytes: 400,
      rumLogBytes: 30,
      processedRequestBytes: 700,
      processedRumBytes: 100,
      processedObjects: 2,
      processedRequestObjects: 1,
      compactionDeletedBytes: 220,
      retentionDeletedBytes: 95,
      rawLogsDeleted: true,
    });
  });

  it("stops counting a deleted file as still billed once it is older than the minimum billing term", () => {
    const aged = (caller: string, bytes: number, createdAt: number) => ({
      ...deletion("pq_request", caller, bytes),
      created_at: createdAt,
    });
    const out = storageImpactBreakdown({
      live: [],
      ingestDeleted: [],
      fosRows: [
        aged("cron:retention", 500, now - 45 * DAY),
        aged("cron:retention", 60, now - 7 * DAY),
        aged("worker:request_compact", 800, now - 31 * DAY),
        aged("worker:request_compact", 9, now - DAY),
      ],
      window,
    });
    expect(out.retentionDeletedBytes).toBe(60);
    expect(out.compactionDeletedBytes).toBe(9);
  });

  it("does not renew the minimum term for an old object deleted yesterday, even with matching FOS usage", () => {
    const out = storageImpactBreakdown({
      live: [],
      ingestDeleted: [{
        ...live("raw_request", 400), kind: "deleted", createdAt: now - 35 * DAY, deletedAt: now - DAY,
        billedFrom: now - 35 * DAY, billedUntil: now - DAY, provenance: "cloud:ingest_files",
      }],
      fosRows: [deletion("raw_request", "cron:raw_delete", 400)],
      window,
    });
    expect(out.requestLogBytes).toBe(0);
  });

  it("counts raw request deletions from usage rows when exact ingest records are missing", () => {
    const out = storageImpactBreakdown({
      live: [],
      ingestDeleted: [],
      fosRows: [deletion("raw_request", "cron:raw_delete", 77)],
      window,
    });
    expect(out.requestLogBytes).toBe(77);
  });

  it("does not double-count matching FOS rows when only billed totals are available", () => {
    const out = storageImpactBreakdown({
      live: [],
      ingestDeleted: [],
      deletedBytesByDataset: { raw_request: 400 },
      fosRows: [deletion("raw_request", "cron:raw_delete", 500)],
      window,
    });
    expect(out.requestLogBytes).toBe(500);
  });

  it("reports raw logs as kept when the service keeps them in the bucket", () => {
    const out = storageImpactBreakdown({
      live: [live("raw_request", 500), live("raw_rum", 40), live("pq_request", 10)],
      ingestDeleted: [],
      fosRows: [],
      window,
    });
    expect(out).toMatchObject({ rawLogsDeleted: false, requestLogBytes: 500, rumLogBytes: 40 });
  });

  it("keeps kept raw logs live when Delete Data removes some, and counts them with Delete Data", () => {
    const out = storageImpactBreakdown({
      live: [live("raw_request", 500)],
      ingestDeleted: [],
      fosRows: [deletion("raw_request", "cron:delete_data", 70), deletion("pq_request", "cron:delete_data", 5)],
      window,
    });
    expect(out).toMatchObject({ rawLogsDeleted: false, requestLogBytes: 500, retentionDeletedBytes: 75 });
  });

  it("counts the raw logs Delete Data removes once when ingest deletes raw logs", () => {
    const out = storageImpactBreakdown({
      live: [],
      ingestDeleted: [],
      fosRows: [deletion("raw_request", "cron:delete_data", 70), deletion("pq_request", "cron:delete_data", 5)],
      window,
    });
    expect(out).toMatchObject({ rawLogsDeleted: true, requestLogBytes: 70, retentionDeletedBytes: 5 });
  });
});

describe("liveSinceSnapshot", () => {
  it("adds Parquet files ingest wrote after the snapshot that it doesn't already hold", () => {
    const snapshot = [live("pq_request", 5)].map((i) => ({ ...i, id: "pq_request:processed/request/old.parquet" }));
    const out = liveSinceSnapshot(
      [
        { key: "processed/request/old.parquet", bytes: 5, createdAt: now - 2 * DAY },
        { key: "processed/request/before.parquet", bytes: 7, createdAt: now - 3 * 3_600_000 },
        { key: "processed/request/new.parquet", bytes: 9, createdAt: now - 3_600_000 },
        { key: "processed/rum/new.parquet", bytes: 2, createdAt: now - 60_000 },
      ],
      snapshot,
      now - 2 * 3_600_000,
      now,
    );
    expect(out.map((i) => [i.id, i.bytes, i.billedFrom, i.billedUntil])).toEqual([
      ["pq_request:processed/request/new.parquet", 9, now - 3_600_000, now],
      ["pq_rum:processed/rum/new.parquet", 2, now - 60_000, now],
    ]);
    expect(out.every((i) => i.kind === "live" && i.provenance === "cloud:ingest_outputs")).toBe(true);
  });

  it("excludes outputs that were deleted after creation (e.g. compacted before the next snapshot)", () => {
    const out = liveSinceSnapshot(
      [
        { key: "processed/request/window=1.parquet", bytes: 5, createdAt: now - 3_600_000 },
        { key: "processed/request/compact=1.parquet", bytes: 9, createdAt: now - 1_800_000 },
      ],
      [],
      now - 2 * 3_600_000,
      now,
      new Set(["processed/request/window=1.parquet"]),
    );
    expect(out.map((i) => [i.id, i.bytes])).toEqual([
      ["pq_request:processed/request/compact=1.parquet", 9],
    ]);
  });
});
