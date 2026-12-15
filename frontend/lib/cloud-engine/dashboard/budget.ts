/** What a refused range needed against its limit, in bytes or files. */
export type CloudBudgetDetail = { unit: "bytes" | "files"; needed: number; limit: number };

/** One bounded file/time chunk emitted when a range exceeds the browser budget. */
export type CloudRangeChunk = {
  from: string;
  to: string;
  fileKeys?: ReadonlySet<string>;
};

/** A range the browser won't scan: retrying the same request fails the same way. */
export class CloudBudgetError extends Error {
  readonly detail?: CloudBudgetDetail;
  readonly chunks?: readonly CloudRangeChunk[];

  constructor(
    message: string,
    detail?: CloudBudgetDetail,
    chunks?: readonly CloudRangeChunk[],
  ) {
    super(message);
    this.detail = detail;
    this.chunks = chunks;
  }
}

/** Compressed Parquet bytes DuckDB may hold registered at once. */
export const MAX_REGISTERED_BYTES = 64 * 1024 * 1024;
