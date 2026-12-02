import { tableToIPC, Table, RecordBatch, Schema } from "apache-arrow";
import type { ArrowTableLike } from "./duckdb";

export function toTransferableIpc(ipc: Uint8Array): Uint8Array {
  if (ipc.byteOffset !== 0 || ipc.byteLength !== ipc.buffer.byteLength) {
    return ipc.slice();
  }
  return ipc;
}

export function batchesToIpc(batches: unknown[], schema?: unknown): Uint8Array {
  const table =
    batches.length === 0 && schema
      ? new Table(schema as Schema)
      : new Table(batches as RecordBatch[]);
  return tableToIPC(table);
}

export function tableLikeToIpc(table: ArrowTableLike): Uint8Array {
  return tableToIPC(table as unknown as Table);
}
