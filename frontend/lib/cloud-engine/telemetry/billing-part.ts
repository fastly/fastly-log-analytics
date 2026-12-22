import type { DecodedColumns } from "../dashboard/parquet";
import { createIngestLifecycleFold, type IngestLifecycleFold } from "./ingest-lifecycle";

/** Columns of a `processed/ops/ingest_billing/` part, written by Compute's `billing_rollup`. */
export const BILLING_PART_COLUMNS = [
  "rec",
  "name",
  "rum",
  "c_ms",
  "d_ms",
  "n",
  "bytes",
  "raw_bytes",
  "rows",
  "sec_lo",
  "sec_hi",
  "deleted",
  "seen",
  "row_at",
  "version",
] as const;

export interface BillingPartSource {
  key: string;
  rows: number;
  minTs: number | null;
  maxTs: number | null;
}

/** The ledger files a part summarizes, and what folding them yields. */
export interface BillingPart {
  fold: IngestLifecycleFold;
  sources: BillingPartSource[];
}

/** `null` when the part is not in the expected shape; its ledger files are then read instead. */
export function decodeBillingPart(partKey: string, decoded: DecodedColumns): BillingPart | null {
  const columns = decoded.columns;
  if (BILLING_PART_COLUMNS.some((name) => !columns.has(name))) return null;
  const value = (name: (typeof BILLING_PART_COLUMNS)[number], i: number) => columns.get(name)![i];
  const optional = (name: (typeof BILLING_PART_COLUMNS)[number], i: number): number | null => {
    const raw = value(name, i);
    return raw === null || raw === undefined ? null : Number(raw);
  };
  const number = (name: (typeof BILLING_PART_COLUMNS)[number], i: number) => optional(name, i) ?? 0;

  const fold = createIngestLifecycleFold();
  const sources: BillingPartSource[] = [];
  for (let i = 0; i < decoded.rows; i++) {
    const rec = value("rec", i);
    const name = value("name", i);
    const dataset = value("rum", i) === true ? "raw_rum" : "raw_request";
    if (rec === "source") {
      if (typeof name !== "string") return null;
      const source = {
        key: name,
        rows: number("n", i),
        minTs: optional("c_ms", i),
        maxTs: optional("d_ms", i),
      };
      sources.push(source);
      fold.rowCount += source.rows;
      if (source.minTs !== null) fold.minTs = Math.min(fold.minTs, source.minTs);
      if (source.maxTs !== null) fold.maxTs = Math.max(fold.maxTs, source.maxTs);
    } else if (rec === "pair") {
      const deletedAt = number("d_ms", i);
      fold.lifecycles.set(`\0billing:${partKey}:${i}`, {
        dataset,
        earliestTs: number("c_ms", i),
        sawNonDeleted: true,
        knownSize: number("bytes", i),
        count: number("n", i),
        latest: { deleted: true, deletedAt, rowAt: deletedAt, version: 0 },
      });
    } else if (rec === "open") {
      if (typeof name !== "string") return null;
      fold.lifecycles.set(name, {
        dataset,
        earliestTs: optional("c_ms", i),
        sawNonDeleted: value("seen", i) === true,
        knownSize: optional("bytes", i) ?? undefined,
        latest: {
          deleted: value("deleted", i) === true,
          deletedAt: optional("d_ms", i),
          rowAt: number("row_at", i),
          version: number("version", i),
        },
      });
    } else if (rec === "conv") {
      const rawBytes = number("raw_bytes", i);
      fold.convertedFiles.push({
        timestamp: number("c_ms", i),
        status: "converted",
        raw_size: number("bytes", i),
        ...(rawBytes > 0 ? { raw_bytes: rawBytes } : {}),
        rows: number("rows", i),
        count: number("n", i),
        seconds: [number("sec_lo", i), number("sec_hi", i)],
      });
    } else {
      return null;
    }
  }
  return sources.length > 0 ? { fold, sources } : null;
}
