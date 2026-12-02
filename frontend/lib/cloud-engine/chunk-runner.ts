import { getDuckDBEngine, type DuckDBReadContext } from "./dashboard/duckdb";
import { CloudBudgetError, ensureCloudRange, type CloudRangeChunk } from "./range-loader";

export type EnsureCloudRangeOptions = Parameters<typeof ensureCloudRange>[4];

export type RangeChunkInfo = {
  from: string;
  to: string;
  fromMs: number;
  toMs: number;
  fileKeys?: ReadonlySet<string>;
};

const DEFAULT_MIN_CHUNK_MS = 60_000;
const DEFAULT_MAX_DEPTH = 10;

/**
 * Streams a time range through `ensureCloudRange` in bounded chunks when a
 * single load exceeds `MAX_REGISTERED_BYTES` or `MAX_RANGE_FILES`.
 *
 * When `ensureCloudRange` succeeds on the first call, `onChunk` runs once with
 * that read context (`wasChunked: false`). When `CloudBudgetError` is thrown,
 * it iterates over `error.chunks` (from manifest/projection packing) or
 * recursively bisects `[fromMs, toMs)` down to `minChunkMs` / `maxDepth`,
 * calling `lease.release()` (`read.release()`) and `evictUnpinned()` between chunks.
 */
export async function streamCloudRange(
  from: string,
  to: string,
  signal: AbortSignal,
  datasets: readonly string[] = ["request"],
  options: EnsureCloudRangeOptions = {},
  onChunk: (read: DuckDBReadContext, chunk: RangeChunkInfo) => Promise<void>,
  chunkOptions: {
    minChunkMs?: number;
    maxDepth?: number;
    newestFirst?: boolean;
    shouldStop?: () => boolean;
  } = {},
): Promise<{ chunksProcessed: number; wasChunked: boolean }> {
  const minChunkMs = chunkOptions.minChunkMs ?? DEFAULT_MIN_CHUNK_MS;
  const maxDepth = chunkOptions.maxDepth ?? DEFAULT_MAX_DEPTH;
  let chunksProcessed = 0;
  let wasChunked = false;

  const visit = async (
    chunkFrom: string,
    chunkTo: string,
    fileKeys: ReadonlySet<string> | undefined,
    depth: number,
  ): Promise<void> => {
    signal.throwIfAborted();
    if (chunkOptions.shouldStop?.()) return;

    let read: DuckDBReadContext | undefined;
    try {
      read = await ensureCloudRange(chunkFrom, chunkTo, signal, datasets, {
        ...options,
        ...(fileKeys ? { fileKeys } : {}),
      });
    } catch (error) {
      if (!(error instanceof CloudBudgetError)) throw error;

      // If manifest packing produced >1 disjoint sub-chunks, iterate them.
      if (error.chunks && error.chunks.length > 1) {
        wasChunked = true;
        const ordered = chunkOptions.newestFirst ? [...error.chunks].reverse() : error.chunks;
        for (const sub of ordered) {
          if (chunkOptions.shouldStop?.()) break;
          // Guard against non-progress if a single fileKeys set wasn't narrowed.
          const sameKeys = Boolean(
            fileKeys && sub.fileKeys && sub.fileKeys.size === fileKeys.size &&
            [...sub.fileKeys].every((k) => fileKeys.has(k)),
          );
          if (sameKeys && sub.from === chunkFrom && sub.to === chunkTo) {
            throw error;
          }
          await visit(sub.from, sub.to, sub.fileKeys, depth + 1);
        }
        return;
      }

      // Otherwise bisect the time window when we have no fileKeys or >1 file, down to minChunkMs.
      const fromMs = Date.parse(chunkFrom);
      const toMs = Date.parse(chunkTo);
      if (
        depth >= maxDepth ||
        !Number.isFinite(fromMs) ||
        !Number.isFinite(toMs) ||
        toMs - fromMs <= minChunkMs ||
        (fileKeys && fileKeys.size <= 1)
      ) {
        throw error;
      }
      const midMs = Math.floor((fromMs + toMs) / 2);
      if (midMs <= fromMs || midMs >= toMs) throw error;
      const midIso = new Date(midMs).toISOString();
      wasChunked = true;
      const halves: CloudRangeChunk[] = chunkOptions.newestFirst
        ? [
            { from: midIso, to: chunkTo, ...(fileKeys ? { fileKeys } : {}) },
            { from: chunkFrom, to: midIso, ...(fileKeys ? { fileKeys } : {}) },
          ]
        : [
            { from: chunkFrom, to: midIso, ...(fileKeys ? { fileKeys } : {}) },
            { from: midIso, to: chunkTo, ...(fileKeys ? { fileKeys } : {}) },
          ];
      for (const half of halves) {
        if (chunkOptions.shouldStop?.()) break;
        await visit(half.from, half.to, half.fileKeys, depth + 1);
      }
      return;
    }

    try {
      chunksProcessed += 1;
      await onChunk(read, {
        from: chunkFrom,
        to: chunkTo,
        fromMs: Date.parse(chunkFrom),
        toMs: Date.parse(chunkTo),
        fileKeys,
      });
    } finally {
      read.release?.();
      if (wasChunked) {
        await getDuckDBEngine().evictUnpinned(signal).catch((evictErr) => {
          if (signal.aborted) throw evictErr;
        });
      }
    }
  };

  await visit(from, to, options.fileKeys, 0);
  return { chunksProcessed, wasChunked };
}
