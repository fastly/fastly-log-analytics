import type { DecodedColumns } from "../dashboard/parquet";
import type { FosUsageRow, OpClass } from "../usage/summary";
import type { BillingPartSource } from "./billing-part";

const DAY_MS = 86_400_000;

/** Columns of a `processed/ops/fos_billing/` part, written by Compute's `fos_billing_rollup`. */
export const FOS_BILLING_PART_COLUMNS = [
  "rec",
  "day",
  "name",
  "op",
  "op_class",
  "dataset",
  "caller",
  "cdn_cache",
  "c_ms",
  "d_ms",
  "created_at_ms",
  "n",
  "bytes_in",
  "bytes_out",
  "bytes_deleted",
  "del_complete",
  "est_cost_usd",
] as const;

type FosBillingColumn = (typeof FOS_BILLING_PART_COLUMNS)[number];

export interface FosBillingDay {
  sources: BillingPartSource[];
  rows: FosUsageRow[];
}

export interface FosBillingPart {
  byDay: Map<number, FosBillingDay>;
}

const VALID_OP_CLASSES = new Set<string>(["A", "B", "CDN_HIT"]);
const VALID_CDN_CACHE = new Set<string>(["HIT", "MISS", "DIRECT"]);

/** `null` when the part is missing columns or contains malformed rows; callers fall back to raw `fos_usage`. */
export function decodeFosBillingPart(decoded: DecodedColumns): FosBillingPart | null {
  if (decoded.rows === 0) return null;
  const columns = decoded.columns;
  if (FOS_BILLING_PART_COLUMNS.some((name) => !columns.has(name))) return null;

  const value = (name: FosBillingColumn, i: number) => columns.get(name)![i];
  const optionalNum = (name: FosBillingColumn, i: number): number | null | "invalid" => {
    const raw = value(name, i);
    if (raw === null || raw === undefined) return null;
    if (typeof raw !== "number" && typeof raw !== "bigint") return "invalid";
    const parsed = Number(raw);
    return Number.isFinite(parsed) ? parsed : "invalid";
  };

  const byDay = new Map<number, FosBillingDay>();
  const seenSourcesByDay = new Map<number, Set<string>>();
  const ensureDay = (day: number): FosBillingDay => {
    let entry = byDay.get(day);
    if (!entry) {
      entry = { sources: [], rows: [] };
      byDay.set(day, entry);
      seenSourcesByDay.set(day, new Set());
    }
    return entry;
  };

  for (let i = 0; i < decoded.rows; i++) {
    const rec = value("rec", i);
    const day = optionalNum("day", i);
    if (day === null || day === "invalid" || !Number.isInteger(day)) return null;

    if (rec === "source") {
      const name = value("name", i);
      if (typeof name !== "string" || name.length === 0) return null;
      const n = optionalNum("n", i);
      if (n === null || n === "invalid" || !Number.isInteger(n) || n < 0) return null;
      const cMs = optionalNum("c_ms", i);
      const dMs = optionalNum("d_ms", i);
      if (cMs === "invalid" || dMs === "invalid") return null;

      const entry = ensureDay(day);
      const seen = seenSourcesByDay.get(day)!;
      if (seen.has(name)) return null;
      seen.add(name);
      entry.sources.push({ key: name, rows: n, minTs: cMs, maxTs: dMs });
    } else if (rec === "agg") {
      const op = value("op", i);
      const opClass = value("op_class", i);
      const dataset = value("dataset", i);
      const caller = value("caller", i);
      const cdnCache = value("cdn_cache", i);
      if (
        typeof op !== "string" ||
        op.length === 0 ||
        typeof opClass !== "string" ||
        !VALID_OP_CLASSES.has(opClass) ||
        typeof dataset !== "string" ||
        typeof caller !== "string" ||
        typeof cdnCache !== "string" ||
        !VALID_CDN_CACHE.has(cdnCache)
      ) {
        return null;
      }

      const cMs = optionalNum("c_ms", i);
      const dMs = optionalNum("d_ms", i);
      const createdAtMs = optionalNum("created_at_ms", i);
      const n = optionalNum("n", i);
      const bytesIn = optionalNum("bytes_in", i);
      const bytesOut = optionalNum("bytes_out", i);
      const bytesDeleted = optionalNum("bytes_deleted", i);
      const estCostUsd = optionalNum("est_cost_usd", i);
      if (
        cMs === "invalid" ||
        dMs === "invalid" ||
        createdAtMs === "invalid" ||
        n === null ||
        n === "invalid" ||
        n < 0 ||
        bytesIn === "invalid" ||
        bytesOut === "invalid" ||
        bytesDeleted === "invalid" ||
        estCostUsd === "invalid"
      ) {
        return null;
      }
      if (
        (bytesIn !== null && bytesIn < 0) ||
        (bytesOut !== null && bytesOut < 0) ||
        (bytesDeleted !== null && bytesDeleted < 0)
      ) {
        return null;
      }

      const delComplete = value("del_complete", i);
      if (delComplete !== null && delComplete !== undefined && typeof delComplete !== "boolean") {
        return null;
      }

      const isDelete = op === "DELETE" || op === "DELETE_OBJECTS";
      if (isDelete && createdAtMs === null && dMs === null) return null;
      const timestamp = isDelete && createdAtMs === null ? dMs! : day * DAY_MS;

      const entry = ensureDay(day);
      entry.rows.push({
        timestamp,
        op,
        op_class: opClass as OpClass,
        op_count: n,
        dataset,
        caller,
        cdn_cache: cdnCache as "HIT" | "MISS" | "DIRECT",
        bytes_in: bytesIn ?? 0,
        bytes_out: bytesOut ?? 0,
        bytes_deleted: bytesDeleted ?? 0,
        ...(typeof delComplete === "boolean" ? { bytes_deleted_complete: delComplete } : {}),
        ...(createdAtMs !== null ? { created_at: createdAtMs } : {}),
        est_cost_usd: estCostUsd ?? 0,
      });
    } else {
      return null;
    }
  }

  if (byDay.size === 0) return null;
  for (const entry of byDay.values()) {
    if (entry.sources.length === 0) return null;
  }
  return { byDay };
}
