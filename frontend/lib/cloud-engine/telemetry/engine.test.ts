// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import {
  clearOpsDecodedCache,
  fnv1a32,
  OPS_PROJECTED_MIN_BYTES,
  OpsRangeUnsupportedError,
  prefetchLive,
  readFosDeletions,
  readIngestLifecycle,
  readLogs,
  clearOpsDecodedCache as clearOpsDecodedCacheBase,
  type OpsSource,
} from "./engine";
import { MissingCloudFileError } from "../dashboard/file-errors";
import { resetSharedFooterCache } from "../dashboard/projected-read";
import { clearOpsManifestCache, deleteDecodedParquet } from "./decoded-cache";
import { compactTag } from "../parquet-key";
import { DEFAULT_SETTINGS, summarizeUsage, type FosUsageRow } from "../usage/summary";
import { bucketUsage } from "../usage/series";
import type { ManifestFile } from "../dashboard/manifest";
import type { RunProgress } from "../dashboard/engine";

const DAY_MS = Date.parse("2026-10-29T00:00:00Z");
const minute = (hour: number, extra = 0) => DAY_MS / 60_000 + hour * 60 + extra;
const DIR = "processed/ops/fos_usage/year=2026/month=10/day=29/";
const windowKey = (hour: number, start: number, n: number, txn = "ab12") =>
  `${DIR}hour=${String(hour).padStart(2, "0")}/window=${start}-${start + 4}-${txn}-n${n}.parquet`;
const compactKey = (a: number, b: number, c: number, n: number) =>
  `${DIR}compact=${a}-${b}-c${c}-n${n}.parquet`;

type Row = {
  timestamp: number;
  event_id: string;
  op?: string;
  snapshot_id?: string;
  complete?: boolean;
};
const row = (offsetMin: number, id: string): Row => ({
  timestamp: DAY_MS + 10 * 3_600_000 + offsetMin * 60_000,
  event_id: id,
  op: "GET",
});

function parquet(rows: Row[]) {
  return parquetWriteBuffer({
    columnData: [
      {
        name: "timestamp",
        type: "TIMESTAMP",
        data: rows.map((r) => new Date(r.timestamp)),
      },
      { name: "event_id", type: "STRING", data: rows.map((r) => r.event_id) },
      { name: "op", type: "STRING", data: rows.map((r) => r.op ?? null) },
    ],
    codec: "SNAPPY",
  });
}

const entry = (key: string, rows: number): ManifestFile => ({
  key,
  start: "2026-10-29T10:00:00Z",
  end: "2026-10-29T11:00:00Z",
  size: 1,
  rows,
});

function source(opts: {
  live?: { rows: Row[]; next_cursor: string | null }[];
  manifest?: { files: ManifestFile[]; next_cursor: string | null }[];
  files: Record<string, ArrayBuffer>;
  cached?: string[];
}) {
  const log = {
    json: [] as string[],
    files: [] as string[],
    evicted: [] as string[],
  };
  const src: OpsSource = {
    async fetchJson(url) {
      log.json.push(url);
      const params = new URL(url, "http://x").searchParams;
      const cursor = params.get("cursor");
      const parsedCursor = cursor !== null ? Number(cursor) : 0;
      const index = Number.isFinite(parsedCursor) ? parsedCursor : 0;
      if (url.startsWith("/api/logs/")) return opts.live![index];
      if (params.get("dataset") === "ops:fos_billing") {
        return { files: [], next_cursor: null, complete: true };
      }
      return { ...opts.manifest![index], complete: true };
    },
    async fetchFile(key) {
      log.files.push(key);
      return { bytes: opts.files[key], cached: false, cdn: "MISS" };
    },
    async cachedKeys() {
      return opts.cached ?? [];
    },
    async evict(key) {
      log.evicted.push(key);
    },
  };
  return { src, log };
}

const range = {
  from: "2026-10-29T00:00:00Z",
  to: "2026-10-30T00:00:00Z",
};
const noLive = [{ rows: [], next_cursor: null }];

describe("readLogs", () => {
  it.each([
    ["fos_usage", 60, 500],
    ["fos_usage", 62, 0],
    ["cron_runs", 62, 60_000],
    ["api_telemetry", 63, 0],
  ] as const)("bounds %s manifests for %i days plus %i ms", async (kind, days, extraMs) => {
    const day = 86_400_000;
    const from = DAY_MS;
    const to = from + days * day + extraMs;
    const key = `processed/ops/${kind}/spanning.parquet`;
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(key, 2)], next_cursor: null }],
      files: { [key]: parquet([{ timestamp: from, event_id: "first" }, { timestamp: to - 1, event_id: "last" }]) },
    });
    const result = await readLogs(src, kind, { from: new Date(from).toISOString(), to: new Date(to).toISOString() });
    const manifests = log.json.filter((url) => url.startsWith("/api/files"));
    expect(manifests).toHaveLength(2);
    let cursor = from;
    for (const url of manifests) {
      const params = new URL(url, "http://x").searchParams;
      expect(params.get("dataset")).toBe(`ops:${kind}`);
      expect(Date.parse(params.get("from")!)).toBe(cursor);
      const end = Date.parse(params.get("to")!);
      expect(Math.floor(end / 1000)).toBeGreaterThan(Math.floor(cursor / 1000));
      expect(end - cursor).toBeGreaterThanOrEqual(1000);
      expect(end - cursor).toBeLessThanOrEqual(60 * day);
      cursor = end;
    }
    expect(cursor).toBe(to);
    expect(log.files).toEqual([key]);
    expect(result.rows.map((r) => r.event_id)).toEqual(["last", "first"]);
  });

  it("reports actual downloaded and cached file work before aggregation", async () => {
    const fetched = "processed/ops/fos_usage/download.parquet";
    const cached = "processed/ops/fos_usage/cached.parquet";
    const downloadedBytes = await parquet([row(1, "download")]);
    const cachedBytes = await parquet([row(2, "cached")]);
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(fetched, 1), entry(cached, 1)], next_cursor: null }],
      files: {}, cached: [cached],
    });
    src.fetchFile = async (key) => ({
      bytes: key === cached ? cachedBytes : downloadedBytes,
      cached: key === cached,
    });
    const updates: RunProgress[] = [];
    await readLogs(src, { kind: "fos_usage", ...range, onProgress: (progress) => updates.push(progress) });
    expect(updates.some((p) => p.phase === "files" && p.done === 1)).toBe(true);
    expect(updates.at(-1)).toMatchObject({
      phase: "aggregate", toFetch: 1, toDecode: 1, done: 2, cached: 1,
      downloadedBytes: downloadedBytes.byteLength, cachedBytes: cachedBytes.byteLength,
    });
  });

  it("merges paginated live rows and manifest files, dedups on event_id, newest first", async () => {
    const k1 = windowKey(10, minute(10), 2);
    const { src, log } = source({
      live: [
        { rows: [row(9, "e9"), row(5, "e5")], next_cursor: "1" },
        { rows: [row(1, "e1")], next_cursor: null },
      ],
      manifest: [
        { files: [entry(k1, 2)], next_cursor: "1" },
        { files: [], next_cursor: null },
      ],
      files: { [k1]: await parquet([row(5, "e5"), row(2, "e2")]) },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect(result.rows.map((r) => r.event_id)).toEqual([
      "e9",
      "e5",
      "e2",
      "e1",
    ]);
    expect(result.rows[0]).toMatchObject({ op: "GET" });
    expect(typeof result.rows[0].timestamp).toBe("number");
    const liveUrls = log.json.filter((u) =>
      u.startsWith("/api/logs/fos_usage/live"),
    );
    expect(liveUrls).toHaveLength(2);
    expect(liveUrls[1]).toContain("cursor=1");
    const manifestUrls = log.json.filter((u) => u.startsWith("/api/files"));
    expect(manifestUrls).toHaveLength(2);
    expect(manifestUrls[0]).toContain("dataset=ops%3Afos_usage");
    expect(result.stats).toMatchObject({ listed: 1, read: 1, liveRows: 3 });
    expect(result.liveTruncated).toBe(false);
  });

  it("propagates liveTruncated when the live endpoint reports truncation", async () => {
    const { src, log } = source({
      live: [{ rows: [row(9, "e9")], next_cursor: null } as unknown as {
        rows: Row[];
        next_cursor: string | null;
      }],
      manifest: [{ files: [], next_cursor: null }],
      files: {},
    });
    const origFetchJson = src.fetchJson.bind(src);
    src.fetchJson = async <T>(url: string): Promise<T> => {
      const res = (await origFetchJson(url)) as Record<string, unknown>;
      if (url.startsWith("/api/logs/")) {
        return { ...res, truncated: true } as unknown as T;
      }
      return res as unknown as T;
    };
    const result = await readLogs(src, "fos_usage", range);
    expect(result.liveTruncated).toBe(true);
    expect(result.liveTruncationReasons).toBeUndefined();
  });

  it("preserves cursor_unavailable in liveTruncationReasons while keeping liveTruncated true", async () => {
    const { src, log } = source({
      manifest: [{ files: [], next_cursor: null }],
      files: {},
    });
    const manifest = src.fetchJson.bind(src);
    src.fetchJson = async <T,>(url: string): Promise<T> => {
      if (!url.startsWith("/api/logs/")) return (await manifest(url)) as T;
      return {
        rows: [row(9, "e9")],
        next_cursor: null,
        truncated: true,
        truncation_reason: "cursor_unavailable",
      } as T;
    };
    const result = await readLogs(src, "fos_usage", range);
    expect(result.liveTruncated).toBe(true);
    expect(result.liveTruncationReasons).toEqual(["cursor_unavailable"]);
    expect(result.rows.map((r) => r.event_id)).toEqual(["e9"]);
  });

  it("accumulates unique non-empty truncation reasons across live pages", async () => {
    const { src, log } = source({
      manifest: [{ files: [], next_cursor: null }],
      files: {},
    });
    const manifest = src.fetchJson.bind(src);
    src.fetchJson = async <T,>(url: string): Promise<T> => {
      if (!url.startsWith("/api/logs/")) return (await manifest(url)) as T;
      const cursor = new URL(url, "http://x").searchParams.get("cursor");
      if (cursor === "cache-v1") {
        return {
          rows: [row(9, "e9")],
          next_cursor: "cache-v1:01",
          truncated: true,
          truncation_reason: "cursor_unavailable",
        } as T;
      }
      if (cursor === "cache-v1:01") {
        return {
          rows: [row(8, "e8")],
          next_cursor: "cache-v1:02",
          truncated: true,
          truncation_reason: "cursor_unavailable",
        } as T;
      }
      if (cursor === "cache-v1:02") {
        return {
          rows: [row(7, "e7")],
          next_cursor: "cache-v1:03",
          truncated: false,
          truncation_reason: "",
        } as T;
      }
      return {
        rows: [row(6, "e6")],
        next_cursor: null,
        truncated: true,
        truncation_reason: "bytes_limit",
      } as T;
    };
    const result = await readLogs(src, "fos_usage", range);
    expect(result.liveTruncated).toBe(true);
    expect(result.liveTruncationReasons).toEqual(["cursor_unavailable", "bytes_limit"]);
  });

  it("pages cache kinds through cache-v1 to avoid CACHE_OP_BUDGET truncation", async () => {
    const newer = [row(8, "f8"), row(9, "f9")];
    const older = [row(1, "f1"), row(2, "f2")];
    const urls: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    src.fetchJson = async <T,>(url: string): Promise<T> => {
      if (!url.startsWith("/api/logs/")) return (await manifest(url)) as T;
      urls.push(url);
      const cursor = new URL(url, "http://x").searchParams.get("cursor");
      const page =
        cursor === "cache-v1"
          ? { rows: newer, next_cursor: "cache-v1:00aa", truncated: false }
          : cursor === "cache-v1:00aa"
            ? { rows: older, next_cursor: null, truncated: false }
            : { rows: newer, next_cursor: null, truncated: true };
      return page as T;
    };
    const result = await readLogs(src, "fos_usage", range);
    expect(urls.map((u) => new URL(u, "http://x").searchParams.get("cursor"))).toEqual([
      "cache-v1",
      "cache-v1:00aa",
    ]);
    expect(result.liveTruncated).toBe(false);
    expect(result.rows.map((r) => r.event_id)).toEqual(["f9", "f8", "f2", "f1"]);
  });

  it("pages outbox kinds through the source cursor instead of the budget-truncated newest-first read", async () => {
    // The live server: the default read drops older outbox sources at its backend-call
    // budget (truncated), whatever the range; `source-v1` pages every source to a terminal page.
    const older = [row(1, "c1"), row(2, "c2")];
    const newer = [row(8, "c8"), row(9, "c9")];
    const urls: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    src.fetchJson = async <T,>(url: string): Promise<T> => {
      if (!url.startsWith("/api/logs/")) return (await manifest(url)) as T;
      urls.push(url);
      const cursor = new URL(url, "http://x").searchParams.get("cursor");
      const page = cursor === "source-v1"
        ? { rows: older, next_cursor: "source-v1:00ff", truncated: false }
        : cursor === "source-v1:00ff"
          ? { rows: newer, next_cursor: null, truncated: false }
          : { rows: newer, next_cursor: null, truncated: true };
      return page as T;
    };
    const result = await readLogs(src, "cron_runs", range);
    expect(result.liveTruncated).toBe(false);
    expect(result.rows.map((r) => r.event_id)).toEqual(["c9", "c8", "c2", "c1"]);
    expect(urls).toHaveLength(2);
    expect(urls[0]).toContain("cursor=source-v1");
  });

  it("restarts the source walk from the first page when a source changed under it", async () => {
    const urls: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    let attempt = 0;
    src.fetchJson = async <T,>(url: string): Promise<T> => {
      if (!url.startsWith("/api/logs/")) return (await manifest(url)) as T;
      urls.push(url);
      const cursor = new URL(url, "http://x").searchParams.get("cursor");
      if (cursor === "source-v1") {
        attempt += 1;
        return { rows: [row(1, `c1-${attempt}`)], next_cursor: "source-v1:00ff", truncated: false } as T;
      }
      if (attempt === 1) throw new Error("Live log source changed. (409)");
      return { rows: [row(9, "c9")], next_cursor: null, truncated: false } as T;
    };
    const result = await readLogs(src, "cron_runs", range);
    expect(result.rows.map((r) => r.event_id)).toEqual(["c9", "c1-2"]);
    expect(urls).toHaveLength(4);
  });

  it("skips only windows covered by a valid compact file and reads late windows", async () => {
    const a = minute(10);
    const b = minute(10, 14);
    const covered1 = windowKey(10, a, 1);
    const covered2 = windowKey(10, a + 5, 1);
    const late = windowKey(10, b + 1, 1);
    const compact = compactKey(a, b, 2, 2);
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            entry(covered1, 1),
            entry(covered2, 1),
            entry(late, 1),
            entry(compact, 2),
          ],
          next_cursor: null,
        },
      ],
      files: {
        [compact]: await parquet([row(1, "a"), row(6, "b")]),
        [late]: await parquet([row(20, "late")]),
      },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect([...log.files].sort()).toEqual([compact, late].sort());
    expect(result.rows.map((r) => r.event_id)).toEqual(["late", "b", "a"]);
    expect(result.stats.skippedCovered).toBe(2);
  });

  it("ignores a compact file whose decoded rows differ from n{rows}", async () => {
    const a = minute(10);
    const b = minute(10, 9);
    const w1 = windowKey(10, a, 1);
    const w2 = windowKey(10, a + 5, 1);
    const compact = compactKey(a, b, 2, 5);
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [entry(w1, 1), entry(w2, 1), entry(compact, 5)],
          next_cursor: null,
        },
      ],
      files: {
        [compact]: await parquet([row(1, "a")]),
        [w1]: await parquet([row(1, "a")]),
        [w2]: await parquet([row(6, "b")]),
      },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect(log.files).toContain(w1);
    expect(log.files).toContain(w2);
    expect(result.rows.map((r) => r.event_id)).toEqual(["b", "a"]);
    expect(result.stats.ignoredCompact).toBe(1);
  });

  it("ignores a compact file whose listed window count differs from c{nsrc}", async () => {
    const a = minute(10);
    const b = minute(10, 9);
    const w1 = windowKey(10, a, 1);
    const compact = compactKey(a, b, 2, 1);
    const { src, log } = source({
      live: noLive,
      manifest: [
        { files: [entry(w1, 1), entry(compact, 1)], next_cursor: null },
      ],
      files: {
        [w1]: await parquet([row(1, "a")]),
        [compact]: await parquet([row(1, "a")]),
      },
    });
    await readLogs(src, "fos_usage", range);
    expect(log.files).toEqual([w1]);
  });

  it("evicts cached files in range that are missing from the manifest", async () => {
    const live = windowKey(10, minute(10), 1);
    const gone = windowKey(10, minute(10, 30), 1);
    const otherDay = gone.replace("day=29", "day=01");
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(live, 1)], next_cursor: null }],
      files: { [live]: await parquet([row(1, "a")]) },
      cached: [live, gone, otherDay],
    });
    const result = await readLogs(src, "fos_usage", range);
    expect(log.evicted).toEqual([gone]);
    expect(result.stats.evicted).toBe(1);
  });

  it("never evicts cached files that belong to another ops kind", async () => {
    const live = windowKey(10, minute(10), 1);
    const mine = windowKey(10, minute(10, 30), 1);
    const other = mine.replace("ops/fos_usage/", "ops/api_telemetry/");
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(live, 1)], next_cursor: null }],
      files: { [live]: await parquet([row(1, "a")]) },
      cached: [live, mine, other],
    });
    await readLogs(src, "fos_usage", range);
    expect(log.evicted).toEqual([mine]);
  });

  it("reuses decoded Parquet rows across reads when cacheScope is set and clears on clearOpsDecodedCache", async () => {
    clearOpsDecodedCache();
    const key = windowKey(10, minute(10), 2);
    const buf = await parquet([row(1, "a"), row(5, "b")]);
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(key, 2)], next_cursor: null }],
      files: { [key]: buf },
    });
    src.cacheScope = "epoch-1:svc:admin";

    const r1 = await readLogs(src, "fos_usage", range);
    const r2 = await readLogs(src, "fos_usage", range);
    expect(r1.rows.map((r) => r.event_id)).toEqual(["b", "a"]);
    expect(r2.rows.map((r) => r.event_id)).toEqual(["b", "a"]);
    expect(log.files).toEqual([key]);

    clearOpsDecodedCache();
    await readLogs(src, "fos_usage", range);
    expect(log.files).toEqual([key, key]);
  });
});

describe("tagged compact files (Rust parity)", () => {
  const a = minute(10);
  const t1 = "c0f408fa";
  const t2 = "ce64ab10";
  const tagged = (b: number, n: number, tags: string, c = 2) =>
    `${DIR}compact=${a}-${b}-c${c}-n${n}-${tags}.parquet`;

  it("hashes file names with FNV-1a 32", () => {
    expect(fnv1a32("a")).toBe(0xe40c292c);
    expect(fnv1a32("foobar")).toBe(0xbf9cf968);
    expect(fnv1a32(`window=${a}-${a + 4}-ab12-n1.parquet`)).toBe(0xc0f408fa);
  });

  it("covers exactly the tagged windows even when the range spans others", async () => {
    const w1 = windowKey(10, a, 1);
    const w2 = windowKey(10, a + 5, 1);
    const late = windowKey(10, a + 15, 1);
    const compact = tagged(a + 30, 2, t1 + t2);
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [entry(w1, 1), entry(w2, 1), entry(late, 1), entry(compact, 2)],
          next_cursor: null,
        },
      ],
      files: {
        [compact]: await parquet([row(1, "a"), row(6, "b")]),
        [late]: await parquet([row(20, "late")]),
      },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect([...log.files].sort()).toEqual([compact, late].sort());
    expect(result.stats.skippedCovered).toBe(2);
  });

  it("covers the windows a 16-hex tagged compact names, not a 32-bit collision", async () => {
    // These two names share an FNV-1a 32 hash; only the first is a source.
    const named = `${DIR}hour=10/window=837360-837420-x-n1.parquet`;
    const collides = `${DIR}hour=10/window=3398340-3398400-x-n1.parquet`;
    expect(fnv1a32("window=837360-837420-x-n1.parquet")).toBe(
      fnv1a32("window=3398340-3398400-x-n1.parquet"),
    );
    const compact = `${DIR}compact=${a}-${a + 9}-c1-n1-175fe1f887879923.parquet`;
    const { src, log } = source({
      live: noLive,
      manifest: [
        { files: [entry(named, 1), entry(collides, 1), entry(compact, 1)], next_cursor: null },
      ],
      files: {
        [compact]: await parquet([row(1, "a")]),
        [collides]: await parquet([row(2, "b")]),
      },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect([...log.files].sort()).toEqual([compact, collides].sort());
    expect(result.stats.ignoredCompact).toBe(0);
    expect(result.stats.skippedCovered).toBe(1);
  });

  it("stays valid when a tagged source window is no longer listed", async () => {
    const w1 = windowKey(10, a, 1);
    const compact = tagged(a + 9, 2, t1 + t2);
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(w1, 1), entry(compact, 2)], next_cursor: null }],
      files: { [compact]: await parquet([row(1, "a"), row(6, "b")]) },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect(log.files).toEqual([compact]);
    expect(result.stats.ignoredCompact).toBe(0);
  });

  it("ignores a compact whose tags are malformed and reads the windows", async () => {
    const w1 = windowKey(10, a, 1);
    const bad = tagged(a + 9, 1, t1, 2);
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(w1, 1), entry(bad, 1)], next_cursor: null }],
      files: { [w1]: await parquet([row(1, "a")]) },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect(log.files).toEqual([w1]);
    expect(result.stats.ignoredCompact).toBe(1);
  });

  it("skips a superseded parent day-folder compact and its windows in readLogs without double-counting", async () => {
    const w1 = windowKey(10, a, 1);
    const w2 = windowKey(10, a + 5, 1);
    const w3 = windowKey(10, a + 10, 1);
    const parentName = `compact=${a}-${a + 9}-c2-n2-${[
      compactTag(w1.slice(w1.lastIndexOf("/") + 1), true),
      compactTag(w2.slice(w2.lastIndexOf("/") + 1), true),
    ].sort().join("")}.parquet`;
    const parent = `${DIR}${parentName}`;
    const childTags = [
      compactTag(parentName, true),
      compactTag(w3.slice(w3.lastIndexOf("/") + 1), true),
    ].sort().join("");
    const child = `${DIR}compact=${a}-${a + 14}-c2-n3-${childTags}.parquet`;
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [entry(w1, 1), entry(w2, 1), entry(w3, 1), entry(parent, 2), entry(child, 3)],
          next_cursor: null,
        },
      ],
      files: {
        [child]: await parquet([row(1, "a"), row(6, "b"), row(11, "c")]),
      },
    });
    const result = await readLogs(src, { kind: "fos_usage", ...range, dedupe: false });
    expect(log.files).toEqual([child]);
    expect(result.rows).toHaveLength(3);
    expect(result.stats.ignoredCompact).toBe(0);
    expect(result.stats.skippedCovered).toBe(4);
  });

  it("falls back to reading the superseded parent day-folder compact when the child fails row-count validation", async () => {
    const w1 = windowKey(10, a, 1);
    const parentName = `compact=${a}-${a + 4}-c1-n1-${compactTag(w1.slice(w1.lastIndexOf("/") + 1), true)}.parquet`;
    const parent = `${DIR}${parentName}`;
    const child = `${DIR}compact=${a}-${a + 9}-c1-n2-${compactTag(parentName, true)}.parquet`;
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(parent, 1), entry(child, 2)], next_cursor: null }],
      files: {
        [child]: await parquet([row(1, "corrupt")]),
        [parent]: await parquet([row(1, "parent")]),
      },
    });
    const result = await readLogs(src, { kind: "fos_usage", ...range, dedupe: false });
    expect(log.files).toEqual([child, parent]);
    expect(result.rows).toHaveLength(1);
    expect(result.rows[0].event_id).toBe("parent");
    expect(result.stats.ignoredCompact).toBe(1);
    expect(result.stats.skippedCovered).toBe(0);
  });

  it("skips a superseded parent day-folder compact and its windows in readCompactedOpsFold (readFosDeletions)", async () => {
    clearOpsDecodedCache();
    const baseTs = DAY_MS + 10 * 3_600_000;
    const w1 = windowKey(10, a, 1);
    const parentName = `compact=${a}-${a + 4}-c1-n1-${compactTag(w1.slice(w1.lastIndexOf("/") + 1), true)}.parquet`;
    const parent = `${DIR}${parentName}`;
    const child = `${DIR}compact=${a}-${a + 9}-c1-n2-${compactTag(parentName, true)}.parquet`;
    const mkFosBuf = (count: number) => parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: count }, (_, i) => new Date(baseTs + (i + 1) * 1000)),
        },
        { name: "op", type: "STRING", data: Array.from({ length: count }, () => "DELETE") },
        { name: "dataset", type: "STRING", data: Array.from({ length: count }, () => "pq_request") },
        { name: "bytes_deleted", type: "INT64", data: Array.from({ length: count }, () => BigInt(1024)) },
        { name: "bytes_deleted_complete", type: "BOOLEAN", data: Array.from({ length: count }, () => true) },
      ],
      codec: "SNAPPY",
    });
    const childBuf = mkFosBuf(2);
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            { ...entry(w1, 1), start: "2026-10-29T10:00:00Z", end: "2026-10-29T10:05:00Z" },
            { ...entry(parent, 1), start: "2026-10-29T10:00:00Z", end: "2026-10-29T10:10:00Z" },
            { ...entry(child, 2), start: "2026-10-29T10:00:00Z", end: "2026-10-29T10:15:00Z", size: childBuf.byteLength },
          ],
          next_cursor: null,
        },
      ],
      files: { [child]: childBuf },
    });
    const res = await readFosDeletions(src, range);
    expect(log.files).toEqual([child]);
    expect(res.rows).toHaveLength(2);
    expect(res.stats?.ignoredCompact).toBe(0);
    expect(res.stats?.skippedCovered).toBe(2);
  });

  it("evicts a cached tagged compact that is missing from the manifest", async () => {
    const live = windowKey(10, a, 1);
    const gone = tagged(a + 9, 1, t1, 1);
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [entry(live, 1)], next_cursor: null }],
      files: { [live]: await parquet([row(1, "a")]) },
      cached: [gone],
    });
    await readLogs(src, "fos_usage", range);
    expect(log.evicted).toEqual([gone]);
  });

  it("stops downloading older storage_inventory snapshots once the latest complete snapshot is covered", async () => {
    const baseMs = Date.parse("2026-10-30T00:00:00.000Z");
    const snap1StartSec = Math.floor((baseMs + 2 * 3_600_000) / 1000);
    const snap2StartSec = Math.floor((baseMs + 8 * 3_600_000) / 1000);
    const snap3StartSec = Math.floor((baseMs + 14 * 3_600_000) / 1000);
    const invKey = (hour: number, min: number) =>
      `processed/ops/storage_inventory/year=2026/month=10/day=30/hour=${String(hour).padStart(2, "0")}/window=${Math.floor((baseMs + hour * 3_600_000 + min * 60_000) / 60_000)}-${Math.floor((baseMs + hour * 3_600_000 + (min + 4) * 60_000) / 60_000)}-ab12-n2.parquet`;
    const k1 = invKey(2, 0);
    const k2 = invKey(8, 0);
    const k3a = invKey(14, 0);
    const k3b = invKey(14, 5);
    const invEntry = (key: string, startMs: number, endMs: number) => ({
      key,
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: 100,
      rows: 2,
    });
    const invRange = {
      from: "2026-10-30T00:00:00.000Z",
      to: "2026-10-30T23:59:59.000Z",
    };
    const inventoryParquet = (
      rows: {
        timestamp: number;
        event_id: string;
        snapshot_id: string;
        complete: boolean;
      }[],
    ) =>
      parquetWriteBuffer({
        columnData: [
          {
            name: "timestamp",
            type: "TIMESTAMP",
            data: rows.map((r) => new Date(r.timestamp)),
          },
          { name: "event_id", type: "STRING", data: rows.map((r) => r.event_id) },
          { name: "snapshot_id", type: "STRING", data: rows.map((r) => r.snapshot_id) },
          { name: "complete", type: "BOOLEAN", data: rows.map((r) => r.complete) },
        ],
        codec: "SNAPPY",
      });
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            invEntry(k1, baseMs + 2 * 3_600_000, baseMs + 2 * 3_600_000 + 240_000),
            invEntry(k2, baseMs + 8 * 3_600_000, baseMs + 8 * 3_600_000 + 240_000),
            invEntry(k3a, baseMs + 14 * 3_600_000, baseMs + 14 * 3_600_000 + 240_000),
            invEntry(k3b, baseMs + 14 * 3_600_000 + 300_000, baseMs + 14 * 3_600_000 + 540_000),
          ],
          next_cursor: null,
        },
      ],
      files: {
        [k1]: inventoryParquet([
          { event_id: "s1-obj", timestamp: snap1StartSec * 1000, snapshot_id: `snap-${snap1StartSec}-aaaa`, complete: false },
          { event_id: "s1-done", timestamp: snap1StartSec * 1000 + 1000, snapshot_id: `snap-${snap1StartSec}-aaaa`, complete: true },
        ]),
        [k2]: inventoryParquet([
          { event_id: "s2-obj", timestamp: snap2StartSec * 1000, snapshot_id: `snap-${snap2StartSec}-bbbb`, complete: false },
          { event_id: "s2-done", timestamp: snap2StartSec * 1000 + 1000, snapshot_id: `snap-${snap2StartSec}-bbbb`, complete: true },
        ]),
        [k3a]: inventoryParquet([
          { event_id: "s3-obj1", timestamp: snap3StartSec * 1000, snapshot_id: `snap-${snap3StartSec}-cccc`, complete: false },
        ]),
        [k3b]: inventoryParquet([
          { event_id: "s3-obj2", timestamp: snap3StartSec * 1000 + 300_000, snapshot_id: `snap-${snap3StartSec}-cccc`, complete: false },
          { event_id: "s3-done", timestamp: snap3StartSec * 1000 + 301_000, snapshot_id: `snap-${snap3StartSec}-cccc`, complete: true },
        ]),
      },
    });

    const result = await readLogs(src, {
      kind: "storage_inventory",
      ...invRange,
      latestCompleteSnapshotOnly: true,
    });
    expect([...log.files].sort()).toEqual([k3a, k3b].sort());
    expect(result.rows.map((r) => r.event_id).sort()).toEqual(["s3-done", "s3-obj1", "s3-obj2"]);
  });

  it.each(["live", "parquet"])("reads earlier inventory when a %s marker completed after the query end", async (location) => {
    const marker = (hour: number, completedAt: number) => {
      const timestamp = DAY_MS + hour * 3_600_000;
      return {
        event_id: `done-${hour}`,
        snapshot_id: `snap-${timestamp / 1000}-abcd`,
        timestamp,
        completed_at: DAY_MS + completedAt * 3_600_000,
        complete: true,
      };
    };
    const file = (row: ReturnType<typeof marker>) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(row.timestamp)] },
        { name: "completed_at", type: "TIMESTAMP", data: [new Date(row.completed_at)] },
        { name: "snapshot_id", type: "STRING", data: [row.snapshot_id] },
        { name: "event_id", type: "STRING", data: [row.event_id] },
        { name: "complete", type: "BOOLEAN", data: [row.complete] },
      ],
    });
    const earlier = marker(8, 9);
    const future = marker(10, 12);
    const files = [{
      ...entry("earlier.parquet", 1),
      start: "2026-10-29T08:00:00Z", end: "2026-10-29T09:00:00Z",
    }];
    if (location === "parquet") files.push(entry("future.parquet", 1));
    const { src, log } = source({
      live: location === "live" ? [{ rows: [future], next_cursor: null }] : noLive,
      manifest: [{ files, next_cursor: null }],
      files: { "earlier.parquet": file(earlier), "future.parquet": file(future) },
    });
    const result = await readLogs(src, {
      kind: "storage_inventory",
      from: range.from, to: "2026-10-29T11:00:00Z",
      latestCompleteSnapshotOnly: true,
    });
    expect(result.rows).toContainEqual(earlier);
  });

  it("skips all storage_inventory parquet files when live already contains the latest complete snapshot", async () => {
    const baseMs = Date.parse("2026-10-30T00:00:00.000Z");
    const snap1StartSec = Math.floor((baseMs + 2 * 3_600_000) / 1000);
    const snapLiveStartSec = Math.floor((baseMs + 14 * 3_600_000) / 1000);
    const k1 = `processed/ops/storage_inventory/year=2026/month=10/day=30/hour=02/window=${Math.floor(snap1StartSec / 60)}-${Math.floor(snap1StartSec / 60) + 4}-ab12-n2.parquet`;
    const { src, log } = source({
      live: [
        {
          rows: [
            { event_id: "live-obj", timestamp: snapLiveStartSec * 1000, snapshot_id: `snap-${snapLiveStartSec}-live`, complete: false },
            { event_id: "live-done", timestamp: snapLiveStartSec * 1000 + 1000, snapshot_id: `snap-${snapLiveStartSec}-live`, complete: true },
          ],
          next_cursor: null,
        },
      ],
      manifest: [
        {
          files: [
            {
              key: k1,
              start: new Date(baseMs + 2 * 3_600_000).toISOString(),
              end: new Date(baseMs + 2 * 3_600_000 + 240_000).toISOString(),
              size: 100,
              rows: 2,
            },
          ],
          next_cursor: null,
        },
      ],
      files: {},
    });

    const result = await readLogs(src, {
      kind: "storage_inventory",
      from: "2026-10-30T00:00:00.000Z",
      to: "2026-10-30T23:59:59.000Z",
      latestCompleteSnapshotOnly: true,
    });
    expect(log.files).toEqual([]);
    expect(result.rows.map((r) => r.event_id).sort()).toEqual(["live-done", "live-obj"]);
  });

  it("fetches uncovered window and plain files concurrently with valid compacts in one wave", async () => {
    const w1 = windowKey(10, a, 1);
    const w2 = windowKey(10, a + 5, 1);
    const late = windowKey(10, a + 15, 1);
    const plain = "processed/ops/fos_usage/plain.parquet";
    const compact = tagged(a + 30, 2, t1 + t2);

    const compactBytes = await parquet([row(1, "a"), row(6, "b")]);
    const lateBytes = await parquet([row(20, "late")]);
    const plainBytes = await parquet([row(25, "plain")]);

    let releaseCompact!: () => void;
    const compactGate = new Promise<void>((resolve) => {
      releaseCompact = resolve;
    });
    const started = new Set<string>();
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            entry(w1, 1),
            entry(w2, 1),
            entry(late, 1),
            entry(plain, 1),
            entry(compact, 2),
          ],
          next_cursor: null,
        },
      ],
      files: {},
    });
    src.fetchFile = async (key) => {
      started.add(key);
      if (key === compact) {
        await compactGate;
        return { bytes: compactBytes, cached: false, cdn: "MISS" };
      }
      if (key === late) return { bytes: lateBytes, cached: false, cdn: "MISS" };
      if (key === plain) return { bytes: plainBytes, cached: false, cdn: "MISS" };
      throw new Error(`Unexpected fetch of covered window: ${key}`);
    };

    const pending = readLogs(src, "fos_usage", range);
    for (let i = 0; i < 10 && !started.has(late); i++) {
      await new Promise((r) => setTimeout(r, 5));
    }
    const startedBeforeCompactResolved = new Set(started);
    releaseCompact();
    const result = await pending;

    expect(startedBeforeCompactResolved.has(compact)).toBe(true);
    expect(startedBeforeCompactResolved.has(late)).toBe(true);
    expect(startedBeforeCompactResolved.has(plain)).toBe(true);
    expect(started.has(w1)).toBe(false);
    expect(started.has(w2)).toBe(false);
    expect(result.stats.skippedCovered).toBe(2);
    expect(result.rows.map((r) => r.event_id).sort()).toEqual(["a", "b", "late", "plain"]);
  });

  it("falls back to reading covered windows when a compact fails its row-count check", async () => {
    const w1 = windowKey(10, a, 1);
    const w2 = windowKey(10, a + 5, 1);
    const late = windowKey(10, a + 15, 1);
    const badCompact = tagged(a + 30, 2, t1 + t2);
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [entry(w1, 1), entry(w2, 1), entry(late, 1), entry(badCompact, 2)],
          next_cursor: null,
        },
      ],
      files: {
        [badCompact]: await parquet([row(1, "truncated")]),
        [w1]: await parquet([row(1, "w1")]),
        [w2]: await parquet([row(6, "w2")]),
        [late]: await parquet([row(20, "late")]),
      },
    });
    const result = await readLogs(src, "fos_usage", range);
    expect(result.stats.ignoredCompact).toBe(1);
    expect(result.stats.skippedCovered).toBe(0);
    expect([...log.files].sort()).toEqual([badCompact, late, w1, w2].sort());
    expect(result.rows.map((r) => r.event_id).sort()).toEqual(["late", "w1", "w2"]);
  });

  it("uses projected Range reads for large uncached ops Parquet files and skips full fetchFile", async () => {
    clearOpsDecodedCache();
    const rowCount = 16_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const bigParquet = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `evt-${String(i).padStart(6, "0")}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}`,
          ),
        },
        {
          name: "run_id",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `run-${String(i).padStart(6, "0")}-${(i * 1597334677).toString(16)}-${(i * 2246822519).toString(16)}`,
          ),
        },
        {
          name: "raw_key",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `raw/f-${i % 20}.log.gz`),
        },
        {
          name: "raw_size",
          type: "INT64",
          data: Array.from({ length: rowCount }, (_, i) => BigInt(1024 + (i % 10))),
        },
      ],
      codec: "SNAPPY",
    });
    expect(bigParquet.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const key = "processed/ops/ingest_files/year=2026/month=10/day=29/compact=100-200-c2-n16000.parquet";
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            {
              key,
              start: "2026-10-29T10:00:00Z",
              end: "2026-10-29T11:00:00Z",
              size: bigParquet.byteLength,
              rows: rowCount,
            },
          ],
          next_cursor: null,
        },
      ],
      files: { [key]: bigParquet },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: bigParquet.slice(start, end), cached: false, cdn: "HIT" };
    };

    const result = await readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "raw_key", "raw_size"],
      dedupe: false,
      sort: false,
    });

    expect(log.files).toEqual([]);
    expect(rangeCalls.length).toBeGreaterThan(0);
    const rangeBytes = rangeCalls.reduce((sum, r) => sum + (r.end - r.start), 0);
    expect(rangeBytes).toBeLessThan(bigParquet.byteLength * 0.65);
    expect(result.rows).toHaveLength(rowCount);
    expect(result.rows[0]).toMatchObject({
      timestamp: baseTs,
      raw_key: "raw/f-0.log.gz",
      raw_size: 1024,
    });
    expect(result.rows[0].event_id).toBeUndefined();
    expect(result.rows[0].run_id).toBeUndefined();
    expect(result.stats.read).toBe(1);
    expect(result.stats.cdnHits).toBe(1);
  });

  it("falls back to fetchFile when fetchRange throws OpsRangeUnsupportedError", async () => {
    clearOpsDecodedCache();
    const rowCount = 16_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const bigParquet = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 9973).toString(16)}-${(i * 2654435761).toString(16)}`),
        },
        {
          name: "raw_key",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `raw/f-${i}.log.gz`),
        },
      ],
      codec: "SNAPPY",
    });
    expect(bigParquet.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const key = "processed/ops/ingest_files/fallback.parquet";
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            {
              key,
              start: "2026-10-29T10:00:00Z",
              end: "2026-10-29T11:00:00Z",
              size: bigParquet.byteLength,
              rows: rowCount,
            },
          ],
          next_cursor: null,
        },
      ],
      files: { [key]: bigParquet },
    });
    src.fetchRange = async () => {
      throw new OpsRangeUnsupportedError("server returned 200");
    };

    const result = await readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "raw_key"],
      dedupe: false,
      sort: false,
    });

    expect(log.files).toEqual([key]);
    expect(result.rows).toHaveLength(rowCount);
    expect(result.rows[0].raw_key).toBe("raw/f-0.log.gz");
  });

  it("stitches [0, tail.start) with probed footer tail on whole-file fallback instead of re-fetching full file", async () => {
    clearOpsDecodedCache();
    const rowCount = 16_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const bigParquet = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 9973).toString(16)}-${(i * 2654435761).toString(16)}`),
        },
        {
          name: "raw_key",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `raw/f-${i}.log.gz`),
        },
      ],
      codec: "SNAPPY",
    });
    expect(bigParquet.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const key = "processed/ops/ingest_files/tail-stitch.parquet";
    const rangeCalls: Array<{ start: number; end: number }> = [];
    let lastProgress: RunProgress | undefined;
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            {
              key,
              start: "2026-10-29T10:00:00Z",
              end: "2026-10-29T11:00:00Z",
              size: bigParquet.byteLength,
              rows: rowCount,
            },
          ],
          next_cursor: null,
        },
      ],
      files: { [key]: bigParquet },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: bigParquet.slice(start, end), cached: false, cdn: "HIT" };
    };

    const result = await readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "event_id", "raw_key"],
      dedupe: false,
      sort: false,
      onProgress: (p) => {
        lastProgress = p;
      },
    });

    expect(log.files).toEqual([]);
    expect(rangeCalls).toHaveLength(2);
    expect(rangeCalls[0].start).toBeGreaterThan(0);
    expect(rangeCalls[0].end).toBe(bigParquet.byteLength);
    expect(rangeCalls[1]).toEqual({ start: 0, end: rangeCalls[0].start });
    expect(rangeCalls.reduce((sum, r) => sum + (r.end - r.start), 0)).toBe(bigParquet.byteLength);
    expect(lastProgress?.downloadedBytes).toBe(bigParquet.byteLength);
    expect(result.rows).toHaveLength(rowCount);
    expect(result.rows[0].raw_key).toBe("raw/f-0.log.gz");
    expect(result.rows[rowCount - 1].raw_key).toBe(`raw/f-${rowCount - 1}.log.gz`);
    expect(result.stats.read).toBe(1);
    expect(result.stats.cdnHits).toBe(1);
  });

  it("falls back to fetchFile when stitching [0, tail.start) returns wrong byte length or OpsRangeUnsupportedError", async () => {
    clearOpsDecodedCache();
    const rowCount = 16_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const bigParquet = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 9973).toString(16)}-${(i * 2654435761).toString(16)}`),
        },
        {
          name: "raw_key",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `raw/f-${i}.log.gz`),
        },
      ],
      codec: "SNAPPY",
    });
    expect(bigParquet.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    for (const mode of ["short-head", "range-unsupported"] as const) {
      clearOpsDecodedCache();
      const key = `processed/ops/ingest_files/tail-stitch-${mode}.parquet`;
      const rangeCalls: Array<{ start: number; end: number }> = [];
      const { src, log } = source({
        live: noLive,
        manifest: [
          {
            files: [
              {
                key,
                start: "2026-10-29T10:00:00Z",
                end: "2026-10-29T11:00:00Z",
                size: bigParquet.byteLength,
                rows: rowCount,
              },
            ],
            next_cursor: null,
          },
        ],
        files: { [key]: bigParquet },
      });
      src.fetchRange = async (_file, start, end) => {
        rangeCalls.push({ start, end });
        if (start === 0) {
          if (mode === "short-head") {
            return { bytes: bigParquet.slice(0, end - 1), cached: false, cdn: "HIT" };
          }
          throw new OpsRangeUnsupportedError("server returned 200");
        }
        return { bytes: bigParquet.slice(start, end), cached: false, cdn: "HIT" };
      };

      const result = await readLogs(src, {
        kind: "ingest_files",
        ...range,
        columns: ["timestamp", "event_id", "raw_key"],
        dedupe: false,
        sort: false,
      });

      expect(rangeCalls).toHaveLength(2);
      expect(log.files).toEqual([key]);
      expect(result.rows).toHaveLength(rowCount);
      expect(result.rows[0].raw_key).toBe("raw/f-0.log.gz");
      expect(result.stats.read).toBe(1);
    }
  });

  it("isolates projected decoded cache entries from full reads while letting full reads serve projected reads", async () => {
    clearOpsDecodedCache();
    const key = "processed/ops/fos_usage/proj-cache.parquet";
    const bytes = parquet([row(1, "e1"), row(2, "e2")]);
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [{ ...entry(key, 2), size: bytes.byteLength }],
          next_cursor: null,
        },
      ],
      files: { [key]: bytes },
    });
    src.cacheScope = "scope-proj-test";

    const proj1 = await readLogs(src, {
      kind: "fos_usage",
      ...range,
      columns: ["timestamp"],
      dedupe: false,
      sort: false,
    });
    expect(log.files).toEqual([key]);
    expect(proj1.rows[0].op).toBeUndefined();

    // 2. Subsequent full read must NOT reuse the projected entry (must fetch & decode all columns).
    const full = await readLogs(src, {
      kind: "fos_usage",
      ...range,
    });
    expect(log.files).toEqual([key, key]);
    expect(full.rows[0].op).toBe("GET");
    expect(full.rows[0].event_id).toBe("e2");

    const proj2 = await readLogs(src, {
      kind: "fos_usage",
      ...range,
      columns: ["timestamp", "op"],
      dedupe: false,
      sort: false,
    });
    expect(log.files).toEqual([key, key]);
    expect(proj2.rows[0].op).toBe("GET");
  });

  it("ignores missing projected columns on older Parquet schemas for both ranged and full-file reads", async () => {
    clearOpsDecodedCache();
    const rowCount = 16_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const oldSchemaBig = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        { name: "event_id", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 9973).toString(16)}-${(i * 2654435761).toString(16)}`) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `raw/old-${i % 20}.log.gz`) },
        { name: "output_keys_json", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `["processed/requests/year=2026/month=10/day=29/hour=10/part-${i}-${(i * 7919).toString(16)}.parquet"]`) },
      ],
      codec: "SNAPPY",
    });
    const oldSchemaSmall = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(baseTs)] },
        { name: "raw_key", type: "STRING", data: ["raw/tiny-old.log.gz"] },
      ],
      codec: "SNAPPY",
    });
    expect(oldSchemaBig.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);
    const bigKey = "processed/ops/ingest_files/old-big.parquet";
    const smallKey = "processed/ops/ingest_files/old-small.parquet";
    const fileMap: Record<string, ArrayBuffer> = { [bigKey]: oldSchemaBig, [smallKey]: oldSchemaSmall };
    const rangeCalls: Array<{ key: string; start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            { key: bigKey, start: "2026-10-29T10:00:00Z", end: "2026-10-29T11:00:00Z", size: oldSchemaBig.byteLength, rows: rowCount },
            { key: smallKey, start: "2026-10-29T11:00:00Z", end: "2026-10-29T12:00:00Z", size: oldSchemaSmall.byteLength, rows: 1 },
          ],
          next_cursor: null,
        },
      ],
      files: fileMap,
    });
    src.fetchRange = async (file, start, end) => {
      rangeCalls.push({ key: file.key, start, end });
      return { bytes: fileMap[file.key].slice(start, end), cached: false, cdn: "HIT" };
    };

    const res = await readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "raw_key", "raw_bytes", "nonexistent_future_col"],
      dedupe: false,
      sort: false,
    });
    expect(log.files).toEqual([smallKey]);
    expect(rangeCalls.some((c) => c.key === bigKey)).toBe(true);
    expect(res.rows).toHaveLength(rowCount + 1);
    expect(res.rows.some((r) => r.raw_key === "raw/old-0.log.gz")).toBe(true);
    expect(res.rows.some((r) => r.raw_key === "raw/tiny-old.log.gz")).toBe(true);
  });

  it("fetches medium ops Parquet files (<= 512 KiB) whole in one request instead of multi-round-trip Range reads", async () => {
    clearOpsDecodedCache();
    const rowCount = 2_500;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const mediumParquet = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `evt-${String(i).padStart(6, "0")}-${(i * 2654435761).toString(16)}`,
          ),
        },
        {
          name: "raw_key",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `raw/f-${i % 20}.log.gz`),
        },
        {
          name: "raw_size",
          type: "INT64",
          data: Array.from({ length: rowCount }, (_, i) => BigInt(1024 + (i % 10))),
        },
      ],
      codec: "SNAPPY",
    });
    expect(mediumParquet.byteLength).toBeGreaterThan(48 * 1024);
    expect(mediumParquet.byteLength).toBeLessThanOrEqual(512 * 1024);

    const key = "processed/ops/storage_inventory/year=2026/month=10/day=29/hour=10/window=100-105-ab12-n2500.parquet";
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            {
              key,
              start: "2026-10-29T10:00:00Z",
              end: "2026-10-29T11:00:00Z",
              size: mediumParquet.byteLength,
              rows: rowCount,
            },
          ],
          next_cursor: null,
        },
      ],
      files: { [key]: mediumParquet },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: mediumParquet.slice(start, end), cached: false, cdn: "HIT" };
    };

    const result = await readLogs(src, {
      kind: "storage_inventory",
      ...range,
      columns: ["timestamp", "raw_key", "raw_size"],
      dedupe: false,
      sort: false,
    });

    expect(rangeCalls).toEqual([]);
    expect(log.files).toEqual([key]);
    expect(result.rows).toHaveLength(rowCount);
    expect(result.rows[0].event_id).toBeUndefined();
    expect(result.rows[0].raw_key).toBe("raw/f-0.log.gz");
  });

  it("falls back to whole-file fetchFile when projected bytes exceed 50% of a >512 KiB ops Parquet file", async () => {
    clearOpsDecodedCache();
    const rowCount = 16_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const largeParquet = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `evt-${String(i).padStart(6, "0")}-${(i * 2654435761).toString(16)}`,
          ),
        },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `["processed/requests/year=2026/month=10/day=29/hour=10/part-${i}-${(i * 7919).toString(16)}.parquet"]`,
          ),
        },
      ],
      codec: "SNAPPY",
    });
    expect(largeParquet.byteLength).toBeGreaterThan(512 * 1024);

    const key = "processed/ops/ingest_files/year=2026/month=10/day=29/compact=100-200-c2-n16000.parquet";
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            {
              key,
              start: "2026-10-29T10:00:00Z",
              end: "2026-10-29T11:00:00Z",
              size: largeParquet.byteLength,
              rows: rowCount,
            },
          ],
          next_cursor: null,
        },
      ],
      files: { [key]: largeParquet },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: largeParquet.slice(start, end), cached: false, cdn: "HIT" };
    };

    // Requesting timestamp + output_keys_json reads > 50% of the file; should stitch [0, tail.start)
    // onto the probed footer tail instead of issuing data range requests or re-fetching the whole file.
    const result = await readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "output_keys_json"],
      dedupe: false,
      sort: false,
    });

    expect(rangeCalls).toHaveLength(2);
    expect(rangeCalls[1]).toEqual({ start: 0, end: rangeCalls[0].start });
    expect(log.files).toEqual([]);
    expect(result.rows).toHaveLength(rowCount);
    expect(result.rows[0].event_id).toBeUndefined();
  });

  it("coalesces concurrent in-flight Parquet loads for the same cacheScope, key, and columns with abort isolation", async () => {
    clearOpsDecodedCache();
    const key = "processed/ops/ingest_files/shared-inflight.parquet";
    const bytes = parquet([row(1, "e1"), row(2, "e2")]);
    let fetchCount = 0;
    let releaseFetch!: () => void;
    const fetchGate = new Promise<void>((resolve) => {
      releaseFetch = resolve;
    });

    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [{ ...entry(key, 2), size: bytes.byteLength }],
          next_cursor: null,
        },
      ],
      files: { [key]: bytes },
    });
    src.cacheScope = "scope-inflight-test";
    src.fetchFile = async (_k, signal) => {
      fetchCount += 1;
      await fetchGate;
      signal?.throwIfAborted();
      return { bytes: bytes.slice(0), cached: false, cdn: "HIT" };
    };

    const abortFirst = new AbortController();
    const p1 = readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "op"],
      dedupe: false,
      sort: false,
      signal: abortFirst.signal,
    });
    const p2 = readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "op"],
      dedupe: false,
      sort: false,
    });
    const p3 = readLogs(src, {
      kind: "ingest_files",
      ...range,
      columns: ["timestamp", "op"],
      dedupe: false,
      sort: false,
    });

    await new Promise((r) => setTimeout(r, 10));
    expect(fetchCount).toBe(1);

    // Aborting caller 1 must not abort callers 2 and 3.
    abortFirst.abort();
    await expect(p1).rejects.toThrow();

    releaseFetch();
    const [r2, r3] = await Promise.all([p2, p3]);
    expect(fetchCount).toBe(1);
    expect(r2.rows).toHaveLength(2);
    expect(r3.rows).toHaveLength(2);
    expect(r2.stats.cached).toBe(1);
    expect(r3.stats.cached).toBe(1);
  });

  it("skips HTTP Range footer probes when readLogs sets rangeProject: false", async () => {
    clearOpsDecodedCache();
    const rowCount = 26_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const bigParquet = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `evt-${String(i).padStart(6, "0")}-${(i * 9973).toString(16)}-${(i * 2654435761).toString(16)}`,
          ),
        },
        {
          name: "op",
          type: "STRING",
          data: Array.from({ length: rowCount }, () => "GET"),
        },
      ],
      codec: "SNAPPY",
    });
    expect(bigParquet.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const key = `processed/ops/fos_usage/year=2026/month=10/day=29/compact=100-200-c2-n${rowCount}.parquet`;
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            {
              key,
              start: "2026-10-29T10:00:00Z",
              end: "2026-10-29T11:00:00Z",
              size: bigParquet.byteLength,
              rows: rowCount,
            },
          ],
          next_cursor: null,
        },
      ],
      files: { [key]: bigParquet },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: bigParquet.slice(start, end), cached: false, cdn: "HIT" };
    };

    const result = await readLogs(src, {
      kind: "fos_usage",
      ...range,
      columns: ["timestamp", "op"],
      rangeProject: false,
      dedupe: false,
      sort: false,
    });

    expect(rangeCalls).toHaveLength(0);
    expect(log.files).toEqual([key]);
    expect(result.rows).toHaveLength(rowCount);
    expect(result.rows[0].event_id).toBeUndefined();
  });

  it("readIngestLifecycle fetches large files directly without Range footer probes", async () => {
    clearOpsDecodedCache();
    const rowCount = 18_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const bigIngest = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)),
        },
        {
          name: "raw_key",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `raw/logs/year=2026/month=10/day=29/raw-${i}-${(i * 9973).toString(16)}-${(i * 2654435761).toString(16)}.log.gz`,
          ),
        },
        {
          name: "raw_size",
          type: "INT64",
          data: Array.from({ length: rowCount }, () => BigInt(1024)),
        },
        {
          name: "status",
          type: "STRING",
          data: Array.from({ length: rowCount }, () => "converted"),
        },
        {
          name: "state_version",
          type: "INT64",
          data: Array.from({ length: rowCount }, () => BigInt(2)),
        },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from(
            { length: rowCount },
            (_, i) => `["processed/requests/year=2026/month=10/day=29/part-${i}.parquet"]`,
          ),
        },
        {
          name: "raw_deleted",
          type: "BOOLEAN",
          data: Array.from({ length: rowCount }, () => true),
        },
        {
          name: "raw_deleted_at",
          type: "TIMESTAMP",
          data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000 + 60_000)),
        },
      ],
      codec: "SNAPPY",
    });
    expect(bigIngest.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const key = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=100-200-c2-n${rowCount}.parquet`;
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [
        {
          files: [
            {
              key,
              start: "2026-10-29T10:00:00Z",
              end: "2026-10-29T11:00:00Z",
              size: bigIngest.byteLength,
              rows: rowCount,
            },
          ],
          next_cursor: null,
        },
      ],
      files: { [key]: bigIngest },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: bigIngest.slice(start, end), cached: false, cdn: "HIT" };
    };

    const result = await readIngestLifecycle(src, {
      ...range,
      minimumBilledDays: 30,
    });

    expect(rangeCalls).toHaveLength(0);
    expect(log.files).toEqual([key]);
    expect(result.intervals).toHaveLength(rowCount);
    expect(result.complete).toBe(true);
  });

  it("readFosDeletions filters DELETE/DELETE_OBJECTS rows and persists interior file folds across cache clears", async () => {
    clearOpsDecodedCache();
    const baseTs = DAY_MS + 10 * 3_600_000;
    const key = `${DIR}compact=100-200-c2-n3.parquet`;
    const fosBuf = parquetWriteBuffer({
      columnData: [
        {
          name: "timestamp",
          type: "TIMESTAMP",
          data: [new Date(baseTs + 1000), new Date(baseTs + 2000), new Date(baseTs + 3000)],
        },
        { name: "op", type: "STRING", data: ["GET", "DELETE_OBJECTS", "DELETE"] },
        { name: "dataset", type: "STRING", data: ["pq_request", "pq_request", "raw_request"] },
        { name: "bytes_deleted", type: "INT64", data: [BigInt(0), BigInt(4096), BigInt(1024)] },
        { name: "bytes_deleted_complete", type: "BOOLEAN", data: [false, true, true] },
      ],
      codec: "SNAPPY",
    });
    const folds = new Map<string, Awaited<ReturnType<NonNullable<OpsSource["readFosDeletionsFold"]>>>>();
    const manifestEntry: ManifestFile = {
      key,
      start: "2026-10-29T10:00:00Z",
      end: "2026-10-29T11:00:00Z",
      size: fosBuf.byteLength,
      rows: 3,
    };
    const { src, log } = source({
      live: noLive,
      manifest: [{ files: [manifestEntry], next_cursor: null }],
      files: { [key]: fosBuf },
    });
    src.cacheScope = "scope-fos-fold-test";
    src.readFosDeletionsFold = async (k) => folds.get(k) ?? null;
    src.writeFosDeletionsFold = async (k, fold) => {
      folds.set(k, fold);
    };

    const fosRange = range;
    const cold = await readFosDeletions(src, fosRange);
    expect(log.files).toEqual([key]);
    expect(cold.complete).toBe(true);
    expect(cold.rows.map((r) => [r.op, r.dataset, r.bytes_deleted])).toEqual([
      ["DELETE_OBJECTS", "pq_request", 4096],
      ["DELETE", "raw_request", 1024],
    ]);
    expect(folds.has(key)).toBe(true);

    clearOpsDecodedCache();
    log.files.length = 0;
    const warm = await readFosDeletions(src, fosRange);
    expect(log.files).toEqual([]);
    expect(warm.rows.map((r) => [r.op, r.dataset, r.bytes_deleted])).toEqual([
      ["DELETE_OBJECTS", "pq_request", 4096],
      ["DELETE", "raw_request", 1024],
    ]);
  });

  it("readFosDeletions fetches files < OPS_PROJECTED_MIN_BYTES whole once without Range probes", async () => {
    clearOpsDecodedCache();
    expect(OPS_PROJECTED_MIN_BYTES).toBe(512 * 1024);
    const rowCount = 4_500;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const midFos = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}`),
        },
        {
          name: "caller",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `caller-long-string-${(i * 7919).toString(16)}-${(i * 3571).toString(16)}`),
        },
        { name: "op", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => (i === 10 ? "DELETE_OBJECTS" : "GET")) },
        { name: "dataset", type: "STRING", data: Array.from({ length: rowCount }, () => "pq_request") },
        { name: "bytes_deleted", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt(i === 10 ? 8192 : 0)) },
        { name: "bytes_deleted_complete", type: "BOOLEAN", data: Array.from({ length: rowCount }, () => true) },
      ],
      codec: "SNAPPY",
    });
    expect(midFos.byteLength).toBeGreaterThan(128 * 1024);
    expect(midFos.byteLength).toBeLessThan(OPS_PROJECTED_MIN_BYTES);

    const key = `${DIR}compact=100-200-c2-n${rowCount}.parquet`;
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: "2026-10-29T10:00:00Z",
          end: "2026-10-29T11:00:00Z",
          size: midFos.byteLength,
          rows: rowCount,
        }],
        next_cursor: null,
      }],
      files: { [key]: midFos },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: midFos.slice(start, end), cached: false, cdn: "HIT" };
    };

    const res = await readFosDeletions(src, range);
    expect(log.files).toEqual([key]);
    expect(rangeCalls).toEqual([]);
    expect(res.rows).toHaveLength(1);
    expect(res.rows[0].bytes_deleted).toBe(8192);
  });

  it("readIngestLifecycle projects 7 raw columns for historical files < outputsFromMs, keeps <= 64 KiB whole, and falls back to output_keys_json only when parquet_deleted is present", async () => {
    clearOpsDecodedCache();
    const rowCount = 12_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const makeIngest = (includeParquetDeleted: boolean) => parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 500)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `raw/k-${i % 10}.gz`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(2048)) },
        {
          name: "status",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) =>
            includeParquetDeleted && i === rowCount - 1 ? "parquet_deleted" : i % 2 === 0 ? "converted" : "raw_deleted"),
        },
        { name: "state_version", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt((i % 2) + 1)) },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) =>
            includeParquetDeleted && i === rowCount - 1
              ? JSON.stringify([{ key: "processed/request/deleted-part.parquet" }])
              : JSON.stringify(Array.from({ length: 4 }, (_, p) => ({
                  key: `processed/request/year=2026/month=10/day=29/hour=10/part-${i}-${p}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}.parquet`,
                  bytes: 4096,
                })))),
        },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: rowCount }, (_, i) => i % 2 === 1) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000 + 60_000)) },
      ],
      codec: "SNAPPY",
    });

    const historicalBuf = makeIngest(false);
    const deletedBuf = makeIngest(true);
    const recentBuf = makeIngest(false);
    const tinyBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(baseTs + 1000)] },
        { name: "raw_key", type: "STRING", data: ["raw/tiny.gz"] },
        { name: "raw_size", type: "INT64", data: [BigInt(512)] },
        { name: "status", type: "STRING", data: ["converted"] },
        { name: "state_version", type: "INT64", data: [BigInt(1)] },
        { name: "output_keys_json", type: "STRING", data: [JSON.stringify([{ key: "processed/request/tiny-out.parquet", bytes: 128 }])] },
        { name: "raw_deleted", type: "BOOLEAN", data: [false] },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: [null] },
      ],
      codec: "SNAPPY",
    });
    expect(historicalBuf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);
    expect(tinyBuf.byteLength).toBeLessThanOrEqual(64 * 1024);

    const histKey = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=100-150-c2-n${rowCount}.parquet`;
    const tinyKey = "processed/ops/ingest_files/year=2026/month=10/day=29/window=50-51-ab-n1.parquet";
    const delKey = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=150-200-c2-n${rowCount}.parquet`;
    const recentKey = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=200-250-c2-n${rowCount}.parquet`;
    const files: Record<string, ArrayBuffer> = {
      [histKey]: historicalBuf,
      [tinyKey]: tinyBuf,
      [delKey]: deletedBuf,
      [recentKey]: recentBuf,
    };
    const rangeCallsByKey = new Map<string, number>();
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [
          { key: histKey, start: "2026-10-29T10:00:00Z", end: "2026-10-29T11:00:00Z", size: historicalBuf.byteLength, rows: rowCount },
          { key: tinyKey, start: "2026-10-29T10:40:00Z", end: "2026-10-29T10:41:00Z", size: tinyBuf.byteLength, rows: 1 },
          { key: delKey, start: "2026-10-29T11:00:00Z", end: "2026-10-29T12:00:00Z", size: deletedBuf.byteLength, rows: rowCount },
          { key: recentKey, start: "2026-10-29T12:00:00Z", end: "2026-10-29T13:00:00Z", size: recentBuf.byteLength, rows: rowCount },
        ],
        next_cursor: null,
      }],
      files,
    });
    const stitchedKeys = new Set<string>();
    src.fetchRange = async (file, start, end) => {
      rangeCallsByKey.set(file.key, (rangeCallsByKey.get(file.key) ?? 0) + 1);
      if (start === 0) stitchedKeys.add(file.key);
      return { bytes: files[file.key].slice(start, end), cached: false, cdn: "HIT" };
    };

    const outputsFromMs = Date.parse("2026-10-29T12:30:00Z");
    const result = await readIngestLifecycle(src, {
      ...range,
      minimumBilledDays: 30,
      outputsFromMs,
    });

    expect(rangeCallsByKey.get(histKey)).toBeGreaterThan(0);
    expect(log.files).not.toContain(histKey);
    expect(rangeCallsByKey.get(tinyKey)).toBeUndefined();
    expect(log.files).toContain(tinyKey);
    expect(stitchedKeys.has(delKey)).toBe(true);
    expect(log.files).not.toContain(delKey);
    expect(result.deletedParquetKeys).toEqual(["processed/request/deleted-part.parquet"]);
    expect(rangeCallsByKey.get(recentKey)).toBeUndefined();
    expect(log.files).toContain(recentKey);
    expect(result.intervals.length).toBeGreaterThan(0);
    expect(result.outputs.length).toBeGreaterThan(0);
  });

  it("readIngestLifecycle never persists output-stripped folds when file.end precedes parsed.end", async () => {
    clearOpsDecodedCache();
    const rowCount = 12_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const buf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 200)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `raw/r${i}-${(i * 2654435761).toString(16)}.zst`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(4096)) },
        { name: "status", type: "STRING", data: Array.from({ length: rowCount }, () => "compacted") },
        { name: "state_version", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(2)) },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) =>
            JSON.stringify(Array.from({ length: 4 }, (_, p) => ({
              key: `processed/request/year=2026/month=10/day=29/hour=10/part-${i}-${p}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}.parquet`,
              bytes: 4096,
            })))),
        },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: rowCount }, () => false) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: rowCount }, () => null) },
      ],
      codec: "SNAPPY",
    });
    expect(buf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    // compact=600-660 => parsed.end = 11:00Z (parsedEnd + 60s = 11:01Z), while file.end = 10:40Z.
    // outputsFromMs = 10:50Z falls strictly between file.end (10:40Z) and parsed.end+60s (11:01Z).
    const key = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=600-660-c2-n${rowCount}.parquet`;
    const persistedWrites: string[] = [];
    const rangeCalls: number[] = [];
    const { src } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: "2026-10-29T10:00:00Z",
          end: "2026-10-29T10:40:00Z",
          size: buf.byteLength,
          rows: rowCount,
        }],
        next_cursor: null,
      }],
      files: { [key]: buf },
    });
    src.cacheScope = "svc-persisted-boundary";
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push(end - start);
      return { bytes: buf.slice(start, end), cached: false, cdn: "HIT" };
    };
    src.readIngestFold = async () => null;
    src.writeIngestFold = async (k) => {
      persistedWrites.push(k);
    };

    await readIngestLifecycle(src, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T12:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs: Date.parse("2026-10-29T10:50:00Z"),
    });
    expect(rangeCalls.length).toBeGreaterThan(0);
    expect(persistedWrites).toEqual([]);
  });

  it("readIngestLifecycle shares historical fold cache across shifting outputsFromMs and persists raw-only folds", async () => {
    clearOpsDecodedCache();
    const rowCount = 12_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const buf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 200)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `raw/s-${i % 10}.zst`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(4096)) },
        { name: "status", type: "STRING", data: Array.from({ length: rowCount }, () => "converted") },
        { name: "state_version", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(1)) },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) =>
            JSON.stringify(Array.from({ length: 4 }, (_, p) => ({
              key: `processed/request/year=2026/month=10/day=29/hour=10/part-${i}-${p}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}.parquet`,
              bytes: 4096,
            })))),
        },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: rowCount }, () => false) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: rowCount }, () => null) },
      ],
      codec: "SNAPPY",
    });
    const key = `processed/ops/ingest_files/year=2026/month=10/day=29/hour=10/compact=600-660-c2-n${rowCount}.parquet`;
    const persisted = new Map<string, unknown>();
    let rangeOps = 0;
    const { src } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: "2026-10-29T10:00:00Z",
          end: "2026-10-29T10:40:00Z",
          size: buf.byteLength,
          rows: rowCount,
        }],
        next_cursor: null,
      }],
      files: { [key]: buf },
    });
    src.cacheScope = "svc-step5-raw-only-persist";
    src.fetchRange = async (_file, start, end) => {
      rangeOps++;
      return { bytes: buf.slice(start, end), cached: false, cdn: "HIT" };
    };
    src.readIngestFold = async (k) => (persisted.get(k) as never) ?? null;
    src.writeIngestFold = async (k, f) => {
      persisted.set(k, f);
    };

    await readIngestLifecycle(src, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T12:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs: Date.parse("2026-10-29T10:50:00Z"),
    });
    const firstOps = rangeOps;
    expect(firstOps).toBeGreaterThan(0);
    expect([...persisted.keys()]).toEqual([`${key}\0raw-only`]);

    // Shifting outputsFromMs must reuse the cached in-memory fold without more Range fetches.
    await readIngestLifecycle(src, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T12:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs: Date.parse("2026-10-29T11:10:00Z"),
    });
    expect(rangeOps).toBe(firstOps);

    // Clearing in-memory cache simulates a page reload: must hit persisted `${key}\0raw-only` with 0 network reads.
    clearOpsDecodedCache();
    await readIngestLifecycle(src, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T12:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs: Date.parse("2026-10-29T11:10:00Z"),
    });
    expect(rangeOps).toBe(firstOps);
  });

  it("readIngestLifecycle skips output_keys_json whole-file fallback for files ending before deletedParquetSinceMs", async () => {
    clearOpsDecodedCache();
    const rowCount = 12_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const deletedBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 500)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `raw/k-${i % 10}.gz`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(2048)) },
        {
          name: "status",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) =>
            i === rowCount - 1 ? "parquet_deleted" : i % 2 === 0 ? "converted" : "raw_deleted"),
        },
        { name: "state_version", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt((i % 2) + 1)) },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) =>
            i === rowCount - 1
              ? JSON.stringify([{ key: "processed/request/ancient-deleted.parquet" }])
              : JSON.stringify(Array.from({ length: 4 }, (_, p) => ({
                  key: `processed/request/year=2026/month=10/day=29/hour=10/part-${i}-${p}-${(i * 2654435761).toString(16)}.parquet`,
                  bytes: 4096,
                })))),
        },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: rowCount }, (_, i) => i % 2 === 1) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000 + 60_000)) },
      ],
      codec: "SNAPPY",
    });
    expect(deletedBuf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);
    const oldDeletedKey = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=100-150-c2-n${rowCount}.parquet`;
    const recentDeletedKey = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=150-200-c2-n${rowCount}.parquet`;
    const files: Record<string, ArrayBuffer> = {
      [oldDeletedKey]: deletedBuf,
      [recentDeletedKey]: deletedBuf,
    };
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [
          { key: oldDeletedKey, start: "2026-10-29T10:00:00Z", end: "2026-10-29T10:30:00Z", size: deletedBuf.byteLength, rows: rowCount },
          { key: recentDeletedKey, start: "2026-10-29T11:30:00Z", end: "2026-10-29T12:15:00Z", size: deletedBuf.byteLength, rows: rowCount },
        ],
        next_cursor: null,
      }],
      files,
    });
    const stitchedKeys = new Set<string>();
    src.fetchRange = async (file, start, end) => {
      if (start === 0) stitchedKeys.add(file.key);
      return { bytes: files[file.key].slice(start, end), cached: false, cdn: "HIT" };
    };

    const outputsFromMs = Date.parse("2026-10-29T12:30:00Z");
    const result = await readIngestLifecycle(src, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T13:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs,
      deletedParquetSinceMs: outputsFromMs - 3_600_000,
    });

    expect(log.files).not.toContain(oldDeletedKey);
    expect(stitchedKeys.has(recentDeletedKey)).toBe(true);
    expect(log.files).not.toContain(recentDeletedKey);
    expect(result.deletedParquetKeys).toEqual(["processed/request/ancient-deleted.parquet"]);
    expect(result.intervals.length).toBeGreaterThan(0);

    // Isolate `deletedParquetSinceMs`-filtered folds (`\0raw-no-del`) from callers needing `deletedParquetKeys`,
    // both in memory and across persisted storage, and ensure `deleteDecodedParquet` evicts `\0raw*` entries.
    clearOpsDecodedCache();
    const persisted = new Map<string, unknown>();
    let singleReads = 0;
    const isolatedKey =
      `processed/ops/ingest_files/year=2026/month=10/day=29/hour=10/compact=600-700-c2-n${rowCount}.parquet`;
    const singleFile = {
      key: isolatedKey,
      start: "2026-10-29T10:00:00Z",
      end: "2026-10-29T11:40:00Z",
      size: deletedBuf.byteLength,
      rows: rowCount,
    };
    const { src: singleSrc, log: singleLog } = source({
      live: noLive,
      manifest: [{ files: [singleFile], next_cursor: null }],
      files: { [isolatedKey]: deletedBuf },
    });
    singleSrc.cacheScope = "svc-deleted-isolation";
    singleSrc.fetchRange = async (file, start, end) => {
      singleReads++;
      if (start === 0) stitchedKeys.add(`${isolatedKey}:head`);
      return { bytes: deletedBuf.slice(start, end), cached: false, cdn: "HIT" };
    };
    singleSrc.readIngestFold = async (k) => (persisted.get(k) as never) ?? null;
    singleSrc.writeIngestFold = async (k, f) => {
      persisted.set(k, f);
    };

    const filteredRes = await readIngestLifecycle(singleSrc, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T13:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs,
      deletedParquetSinceMs: Date.parse("2026-10-29T12:00:00Z"),
    });
    expect(filteredRes.deletedParquetKeys).toEqual([]);
    await vi.waitFor(() => expect([...persisted.keys()]).toEqual([`${isolatedKey}\0raw-no-del`]));
    const afterFilteredReads = singleReads;

    // Without `deletedParquetSinceMs` on the same cacheScope, must NOT reuse `\0raw-no-del` in memory.
    const fullInMem = await readIngestLifecycle(singleSrc, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T13:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs,
    });
    expect(fullInMem.deletedParquetKeys).toEqual(["processed/request/ancient-deleted.parquet"]);
    expect(stitchedKeys.has(`${isolatedKey}:head`)).toBe(true);
    expect(singleReads).toBeGreaterThan(afterFilteredReads);
    expect(singleLog.files).not.toContain(isolatedKey);

    // Without `deletedParquetSinceMs` after clearing memory cache, must NOT load persisted `\0raw-no-del`.
    clearOpsDecodedCache();
    singleLog.files.length = 0;
    stitchedKeys.delete(`${isolatedKey}:head`);
    persisted.delete(isolatedKey);
    persisted.delete(`${isolatedKey}\0raw-only`);
    const fullPersisted = await readIngestLifecycle(singleSrc, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T13:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs,
    });
    expect(fullPersisted.deletedParquetKeys).toEqual(["processed/request/ancient-deleted.parquet"]);
    expect(stitchedKeys.has(`${isolatedKey}:head`)).toBe(true);
    expect(singleLog.files).not.toContain(isolatedKey);
    expect(singleReads).toBeGreaterThan(afterFilteredReads);

    // `deleteDecodedParquet` must evict `\0raw-no-del` from in-memory fold cache.
    singleSrc.readIngestFold = async () => null;
    await readIngestLifecycle(singleSrc, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T13:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs,
      deletedParquetSinceMs: Date.parse("2026-10-29T12:00:00Z"),
    });
    const afterWarmFiltered = singleReads;
    await readIngestLifecycle(singleSrc, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T13:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs,
      deletedParquetSinceMs: Date.parse("2026-10-29T12:00:00Z"),
    });
    expect(singleReads).toBe(afterWarmFiltered);
    deleteDecodedParquet("svc-deleted-isolation", isolatedKey);
    await readIngestLifecycle(singleSrc, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T13:00:00Z",
      minimumBilledDays: 30,
      outputsFromMs,
      deletedParquetSinceMs: Date.parse("2026-10-29T12:00:00Z"),
    });
    expect(singleReads).toBeGreaterThan(afterWarmFiltered);
  });

  it("readFosDeletions projects multi-row-group files > OPS_PROJECTED_MIN_BYTES via Range reads without falling back to whole-file fetch", async () => {
    clearOpsDecodedCache();
    const rowCount = 20_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const multiRgFos = parquetWriteBuffer({
      rowGroupSize: 4_000,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}`),
        },
        {
          name: "caller",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `caller-long-string-${(i * 7919).toString(16)}-${(i * 3571).toString(16)}`),
        },
        { name: "op", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => (i === 10 ? "DELETE_OBJECTS" : "GET")) },
        { name: "dataset", type: "STRING", data: Array.from({ length: rowCount }, () => "pq_request") },
        { name: "bytes_deleted", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt(i === 10 ? 8192 : 0)) },
        { name: "bytes_deleted_complete", type: "BOOLEAN", data: Array.from({ length: rowCount }, () => true) },
      ],
      codec: "SNAPPY",
    });
    expect(multiRgFos.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);
    const key = `${DIR}compact=100-200-c2-multirg-n${rowCount}.parquet`;
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: "2026-10-29T10:00:00Z",
          end: "2026-10-29T11:00:00Z",
          size: multiRgFos.byteLength,
          rows: rowCount,
        }],
        next_cursor: null,
      }],
      files: { [key]: multiRgFos },
    });
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: multiRgFos.slice(start, end), cached: false, cdn: "HIT" };
    };

    const res = await readFosDeletions(src, range);
    expect(log.files).toEqual([]);
    expect(rangeCalls.length).toBeGreaterThan(0);
    expect(res.rows).toHaveLength(1);
    expect(res.rows[0].bytes_deleted).toBe(8192);
  });

  it("readFosDeletions prunes GET/PUT-only compacts from footer statistics with a single range probe and zero full downloads", async () => {
    clearOpsDecodedCache();
    const rowCount = 20_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const getOnlyBuf = parquetWriteBuffer({
      rowGroupSize: 4_000,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}`),
        },
        {
          name: "caller",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `caller-long-string-${(i * 7919).toString(16)}-${(i * 3571).toString(16)}`),
        },
        { name: "op", type: "STRING", data: Array.from({ length: rowCount }, () => "GET") },
        { name: "dataset", type: "STRING", data: Array.from({ length: rowCount }, () => "pq_request") },
        { name: "bytes_deleted", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(0)) },
        { name: "bytes_deleted_complete", type: "BOOLEAN", data: Array.from({ length: rowCount }, () => true) },
      ],
      codec: "SNAPPY",
    });
    expect(getOnlyBuf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const key = `${DIR}compact=100-200-c2-n${rowCount}.parquet`;
    const rangeCalls: Array<{ start: number; end: number }> = [];
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: "2026-10-29T10:00:00Z",
          end: "2026-10-29T11:00:00Z",
          size: getOnlyBuf.byteLength,
          rows: rowCount,
        }],
        next_cursor: null,
      }],
      files: { [key]: getOnlyBuf },
    });
    src.cacheScope = "scope-fos-prune-get-only";
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      return { bytes: getOnlyBuf.slice(start, end), cached: false, cdn: "HIT" };
    };

    const res = await readFosDeletions(src, range);
    expect(log.files).toEqual([]);
    expect(rangeCalls).toHaveLength(1);
    expect(res.rows).toEqual([]);
    expect(res.stats?.ignoredCompact).toBe(0);
  });

  it("readFosDeletions skips GET-only row groups inside a multi-row-group compact containing deletions", async () => {
    clearOpsDecodedCache();
    const rowCount = 20_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const multiRgFos = parquetWriteBuffer({
      rowGroupSize: 4_000,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        {
          name: "event_id",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}`),
        },
        {
          name: "caller",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) => `caller-long-string-${(i * 7919).toString(16)}-${(i * 3571).toString(16)}`),
        },
        { name: "op", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => (i === 10 ? "DELETE_OBJECTS" : "GET")) },
        { name: "dataset", type: "STRING", data: Array.from({ length: rowCount }, () => "pq_request") },
        { name: "bytes_deleted", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt(i === 10 ? 8192 : 0)) },
        { name: "bytes_deleted_complete", type: "BOOLEAN", data: Array.from({ length: rowCount }, () => true) },
      ],
      codec: "SNAPPY",
    });
    expect(multiRgFos.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);
    const key = `${DIR}compact=100-200-c2-multirgpruned-n${rowCount}.parquet`;
    const rangeCalls: Array<{ start: number; end: number }> = [];
    let rangeBytes = 0;
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: "2026-10-29T10:00:00Z",
          end: "2026-10-29T11:00:00Z",
          size: multiRgFos.byteLength,
          rows: rowCount,
        }],
        next_cursor: null,
      }],
      files: { [key]: multiRgFos },
    });
    src.cacheScope = "scope-fos-prune-multirg";
    src.fetchRange = async (_file, start, end) => {
      rangeCalls.push({ start, end });
      rangeBytes += end - start;
      return { bytes: multiRgFos.slice(start, end), cached: false, cdn: "HIT" };
    };

    const res = await readFosDeletions(src, range);
    expect(log.files).toEqual([]);
    expect(res.rows).toHaveLength(1);
    expect(res.rows[0].bytes_deleted).toBe(8192);
    expect(res.rows[0].caller).toMatch(/^caller-long-string-/);
    expect(res.stats?.ignoredCompact).toBe(0);
    // Pruned 4 GET-only row groups: only footer probe + row group 0's columns are fetched.
    const probeBytes = rangeCalls[0].end - rangeCalls[0].start;
    expect(rangeCalls.length).toBeLessThanOrEqual(3);
    expect(rangeBytes - probeBytes).toBeLessThan(multiRgFos.byteLength * 0.25);
    expect(rangeBytes).toBeLessThan(multiRgFos.byteLength * 0.35);
  });

  it("readIngestLifecycle keeps <= OPS_PROJECTED_MIN_BYTES (512 KiB) historical compacts whole and projects larger ones via Range reads", async () => {
    clearOpsDecodedCache();
    const rowCount = 9_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const mediumBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `raw/k-${i % 200}.gz`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(2048)) },
        { name: "status", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => (i % 2 === 0 ? "converted" : "raw_deleted")) },
        { name: "state_version", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt((i % 2) + 1)) },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from({ length: rowCount }, (_, i) =>
            JSON.stringify(Array.from({ length: 2 }, (_, p) => ({
              key: `processed/request/year=2026/month=10/day=29/hour=10/part-${i}-${p}-${(i * 2654435761).toString(16)}.parquet`,
              bytes: 4096,
            })))),
        },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: rowCount }, (_, i) => i % 2 === 1) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000 + 60_000)) },
      ],
      codec: "SNAPPY",
    });
    expect(mediumBuf.byteLength).toBeGreaterThan(256 * 1024);
    expect(mediumBuf.byteLength).toBeLessThanOrEqual(OPS_PROJECTED_MIN_BYTES);

    // High-ratio (>50%, <85%) historical file above OPS_PROJECTED_MIN_BYTES where rawColumns + footer is a majority of file bytes
    // because raw_key + rawColumns dominate output_keys_json.
    const ratioRows = 12_000;
    const highRatioBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: ratioRows }, (_, i) => new Date(baseTs + i * 1000)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: ratioRows }, (_, i) => `raw/unique-long-path-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}.gz`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: ratioRows }, () => BigInt(2048)) },
        { name: "status", type: "STRING", data: Array.from({ length: ratioRows }, (_, i) => (i % 2 === 0 ? "converted" : "raw_deleted")) },
        { name: "state_version", type: "INT64", data: Array.from({ length: ratioRows }, (_, i) => BigInt((i % 2) + 1)) },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from({ length: ratioRows }, (_, i) =>
            JSON.stringify([{
              key: `processed/request/year=2026/month=10/day=29/hour=10/out-${i}-${(i * 7919).toString(16)}.parquet`,
              bytes: 4096,
            }])),
        },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: ratioRows }, (_, i) => i % 2 === 1) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: ratioRows }, (_, i) => new Date(baseTs + i * 1000 + 60_000)) },
      ],
      codec: "SNAPPY",
    });
    expect(highRatioBuf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const medKey = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=100-140-c2-n${rowCount}.parquet`;
    const ratioKey = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=140-180-c2-n${ratioRows}.parquet`;
    const files: Record<string, ArrayBuffer> = { [medKey]: mediumBuf, [ratioKey]: highRatioBuf };
    const rangeCallsByKey = new Map<string, number>();
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [
          { key: medKey, start: "2026-10-29T10:00:00Z", end: "2026-10-29T11:00:00Z", size: mediumBuf.byteLength, rows: rowCount },
          { key: ratioKey, start: "2026-10-29T11:00:00Z", end: "2026-10-29T12:00:00Z", size: highRatioBuf.byteLength, rows: ratioRows },
        ],
        next_cursor: null,
      }],
      files,
    });
    src.fetchRange = async (file, start, end) => {
      rangeCallsByKey.set(file.key, (rangeCallsByKey.get(file.key) ?? 0) + 1);
      return { bytes: files[file.key].slice(start, end), cached: false, cdn: "HIT" };
    };

    const res = await readIngestLifecycle(src, {
      ...range,
      minimumBilledDays: 30,
      outputsFromMs: Date.parse("2026-10-29T12:30:00Z"),
    });
    expect(log.files).toEqual([medKey]);
    expect(rangeCallsByKey.get(medKey)).toBeUndefined();
    expect(rangeCallsByKey.get(ratioKey)).toBeGreaterThan(0);
    expect(res.intervals.length).toBeGreaterThan(0);
  });

  it("readIngestLifecycle preserves raw rows if output_keys_json is absent and avoids double-counting 2-pass reads", async () => {
    clearOpsDecodedCache();
    const baseTs = DAY_MS + 10 * 3_600_000;

    // File 1 (> OPS_PROJECTED_MIN_BYTES): has status="parquet_deleted" and another large column, but lacks output_keys_json -> 2nd pass returns empty.
    const noOutRows = 14_000;
    const noOutBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: noOutRows }, (_, i) => new Date(baseTs + i * 1000)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: noOutRows }, (_, i) => `raw/no-out-${i}.gz`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: noOutRows }, () => BigInt(2048)) },
        { name: "status", type: "STRING", data: Array.from({ length: noOutRows }, (_, i) => (i === 0 ? "parquet_deleted" : "converted")) },
        { name: "state_version", type: "INT64", data: Array.from({ length: noOutRows }, () => BigInt(1)) },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: noOutRows }, (_, i) => i % 2 === 1) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: noOutRows }, (_, i) => new Date(baseTs + i * 1000 + 60_000)) },
        {
          name: "extra_metadata",
          type: "STRING",
          data: Array.from({ length: noOutRows }, (_, i) => `meta-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}-${(i * 7919).toString(16)}`),
        },
      ],
      codec: "SNAPPY",
    });
    expect(noOutBuf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    // File 2 (> OPS_PROJECTED_MIN_BYTES): has status="parquet_deleted" and output_keys_json (<50% of file thanks to extra_metadata) -> 2-pass Range read.
    const twoPassRows = 16_000;
    const twoPassBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: twoPassRows }, (_, i) => new Date(baseTs + i * 1000)) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: twoPassRows }, (_, i) => `raw/two-pass-${i % 10}.gz`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: twoPassRows }, () => BigInt(4096)) },
        { name: "status", type: "STRING", data: Array.from({ length: twoPassRows }, (_, i) => (i === 0 ? "parquet_deleted" : "converted")) },
        { name: "state_version", type: "INT64", data: Array.from({ length: twoPassRows }, () => BigInt(1)) },
        {
          name: "output_keys_json",
          type: "STRING",
          data: Array.from({ length: twoPassRows }, (_, i) =>
            i === 0
              ? JSON.stringify(["processed/request/deleted-out.parquet"])
              : JSON.stringify([{ key: `processed/request/kept-${i % 20}.parquet`, bytes: 1024 }])),
        },
        { name: "raw_deleted", type: "BOOLEAN", data: Array.from({ length: twoPassRows }, () => false) },
        { name: "raw_deleted_at", type: "TIMESTAMP", data: Array.from({ length: twoPassRows }, (_, i) => new Date(baseTs + i * 1000)) },
        {
          name: "extra_metadata",
          type: "STRING",
          data: Array.from({ length: twoPassRows }, (_, i) => `meta-pad-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}-${(i * 7919).toString(16)}`),
        },
      ],
      codec: "SNAPPY",
    });
    expect(twoPassBuf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const kNoOut = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=200-240-c2-n${noOutRows}.parquet`;
    const kTwoPass = `processed/ops/ingest_files/year=2026/month=10/day=29/compact=240-280-c2-n${twoPassRows}.parquet`;
    const files: Record<string, ArrayBuffer> = { [kNoOut]: noOutBuf, [kTwoPass]: twoPassBuf };
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [
          { key: kNoOut, start: "2026-10-29T10:00:00Z", end: "2026-10-29T11:00:00Z", size: noOutBuf.byteLength, rows: noOutRows },
          { key: kTwoPass, start: "2026-10-29T11:00:00Z", end: "2026-10-29T12:00:00Z", size: twoPassBuf.byteLength, rows: twoPassRows },
        ],
        next_cursor: null,
      }],
      files,
    });
    src.fetchRange = async (file, start, end) => ({
      bytes: files[file.key].slice(start, end),
      cached: false,
      cdn: "HIT",
    });

    const updates: RunProgress[] = [];
    const res = await readIngestLifecycle(src, {
      ...range,
      minimumBilledDays: 30,
      outputsFromMs: Date.parse("2026-10-29T12:30:00Z"),
      onProgress: (p) => updates.push(p),
    });
    expect(log.files).toEqual([]);
    expect(res.deletedParquetKeys).toContain("processed/request/deleted-out.parquet");
    // Raw rows from kNoOut were preserved instead of being dropped on empty output_keys_json projection.
    expect(res.intervals.some((iv) => iv.id === "raw_request:raw/no-out-1.gz")).toBe(true);
    expect(res.stats?.read).toBe(2);
    expect(updates.at(-1)?.done).toBe(2);
  });

  it("coalesces concurrent readLive requests sharing cacheScope, kind, and since", async () => {
    clearOpsDecodedCache();
    let liveCalls = 0;
    const { src, log } = source({
      live: [{ rows: [{ timestamp: DAY_MS + 1000, event_id: "l1", op: "GET" }], next_cursor: null }],
      manifest: [{ files: [], next_cursor: null }],
      files: {},
    });
    const origJson = src.fetchJson;
    src.fetchJson = async (url, sig) => {
      if (url.includes("/live")) {
        liveCalls += 1;
        await new Promise((r) => setTimeout(r, 15));
      }
      return origJson(url, sig);
    };
    src.cacheScope = "live-coalesce-scope";
    const range = { from: new Date(DAY_MS).toISOString(), to: new Date(DAY_MS + DAY_MS).toISOString() };
    const [a, b] = await Promise.all([
      readLogs(src, { kind: "fos_usage", ...range }),
      readLogs(src, { kind: "fos_usage", ...range }),
    ]);
    expect(a.rows).toHaveLength(1);
    expect(b.rows).toHaveLength(1);
    expect(liveCalls).toBe(1);
  });

  it("coalesces concurrent narrower readLive onto an in-flight wider complete read and filters rows", async () => {
    clearOpsDecodedCache();
    const seenSince: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const origJson = src.fetchJson;
    const t0 = DAY_MS;
    const t1 = DAY_MS + 6 * 3_600_000;
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.includes("/live")) {
        const parsed = new URL(url, "http://x");
        const since = parsed.searchParams.get("since") ?? "";
        seenSince.push(since);
        await new Promise((r) => setTimeout(r, 15));
        return {
          rows: [
            { timestamp: t0 + 1000, event_id: "old", op: "GET" },
            { timestamp: t1 + 1000, event_id: "new", op: "GET" },
          ],
          next_cursor: null,
          truncated: false,
        } as T;
      }
      return (await origJson(url, sig)) as T;
    };
    src.cacheScope = "live-superset-complete-scope";
    const [wide, narrow] = await Promise.all([
      readLogs(src, { kind: "fos_usage", from: new Date(t0).toISOString(), to: new Date(t1 + 3_600_000).toISOString() }),
      readLogs(src, { kind: "fos_usage", from: new Date(t1).toISOString(), to: new Date(t1 + 3_600_000).toISOString() }),
    ]);
    expect(seenSince).toEqual([String(t0)]);
    expect(wide.rows.map((r) => r.event_id)).toEqual(["new", "old"]);
    expect(narrow.rows.map((r) => r.event_id)).toEqual(["new"]);
    expect(narrow.liveTruncated).toBe(false);
  });

  it("falls back when an in-flight wider readLive truncates, and never reuses a narrower read for widening", async () => {
    clearOpsDecodedCache();
    const seenSince: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const origJson = src.fetchJson;
    const t0 = DAY_MS;
    const t1 = DAY_MS + 6 * 3_600_000;
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.includes("/live")) {
        const since = new URL(url, "http://x").searchParams.get("since") ?? "";
        seenSince.push(since);
        await new Promise((r) => setTimeout(r, 15));
        if (Number(since) === t0) {
          return {
            rows: [{ timestamp: t1 + 2000, event_id: "w-only", op: "GET" }],
            next_cursor: null,
            truncated: true,
          } as T;
        }
        return {
          rows: [{ timestamp: t1 + 1000, event_id: "n-exact", op: "GET" }],
          next_cursor: null,
          truncated: false,
        } as T;
      }
      return (await origJson(url, sig)) as T;
    };
    src.cacheScope = "live-superset-truncated-scope";
    const [wide, narrow] = await Promise.all([
      readLogs(src, { kind: "fos_usage", from: new Date(t0).toISOString(), to: new Date(t1 + 3_600_000).toISOString() }),
      readLogs(src, { kind: "fos_usage", from: new Date(t1).toISOString(), to: new Date(t1 + 3_600_000).toISOString() }),
    ]);
    expect(seenSince).toEqual([String(t0), String(t1)]);
    expect(wide.liveTruncated).toBe(true);
    expect(narrow.rows.map((r) => r.event_id)).toEqual(["n-exact"]);
    expect(narrow.liveTruncated).toBe(false);

    // Reverse order (narrow starts first, then wide): wide must NOT reuse narrow.
    clearOpsDecodedCache();
    seenSince.length = 0;
    const [narrowFirst, wideSecond] = await Promise.all([
      readLogs(src, { kind: "fos_usage", from: new Date(t1).toISOString(), to: new Date(t1 + 3_600_000).toISOString() }),
      readLogs(src, { kind: "fos_usage", from: new Date(t0).toISOString(), to: new Date(t1 + 3_600_000).toISOString() }),
    ]);
    expect(seenSince).toEqual([String(t1), String(t0)]);
    expect(narrowFirst.rows.map((r) => r.event_id)).toEqual(["n-exact"]);
    expect(wideSecond.rows.map((r) => r.event_id)).toEqual(["w-only"]);
  });

  it("keeps an in-flight wider readLive alive when a narrower waiter aborts", async () => {
    clearOpsDecodedCache();
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const origJson = src.fetchJson;
    const t0 = DAY_MS;
    const t1 = DAY_MS + 6 * 3_600_000;
    let wideAborted = false;
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.includes("/live")) {
        sig?.addEventListener("abort", () => { wideAborted = true; }, { once: true });
        await new Promise((r) => setTimeout(r, 25));
        return {
          rows: [{ timestamp: t0 + 1000, event_id: "kept", op: "GET" }],
          next_cursor: null,
          truncated: false,
        } as T;
      }
      return (await origJson(url, sig)) as T;
    };
    src.cacheScope = "live-superset-abort-scope";
    const narrowAbort = new AbortController();
    const widePromise = readLogs(src, { kind: "fos_usage", from: new Date(t0).toISOString(), to: new Date(t1 + 3_600_000).toISOString() });
    const narrowPromise = readLogs(src, { kind: "fos_usage", from: new Date(t1).toISOString(), to: new Date(t1 + 3_600_000).toISOString(), signal: narrowAbort.signal });
    narrowAbort.abort();
    await expect(narrowPromise).rejects.toThrow();
    const wide = await widePromise;
    expect(wideAborted).toBe(false);
    expect(wide.rows.map((r) => r.event_id)).toEqual(["kept"]);
  });

  it("caches and persists non-output-stripped today day-compacts when file span fits within [fromMs, toMs)", async () => {
    clearOpsDecodedCache();
    const baseTs = DAY_MS + 2 * 3_600_000;
    const rows = Array.from({ length: 10 }, (_, i) => ({
      timestamp: baseTs + i * 1000,
      event_id: `today-${i}`,
      op: "DELETE",
    }));
    const buf = parquet(rows);
    const key = compactKey(Math.floor(DAY_MS / 60_000), Math.floor(DAY_MS / 60_000) + 200, 2, rows.length);
    const persisted = new Map<string, unknown>();
    let fetchCount = 0;
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: new Date(baseTs).toISOString(),
          end: new Date(baseTs + 30 * 60_000).toISOString(),
          size: buf.byteLength,
          rows: rows.length,
        }],
        next_cursor: null,
      }],
      files: { [key]: buf },
    });
    const origFetch = src.fetchFile;
    src.fetchFile = async (k, sig) => {
      fetchCount += 1;
      return origFetch(k, sig);
    };
    src.cacheScope = "today-compact-span-scope";
    src.readFosDeletionsFold = async (k) => (persisted.get(k) as never) ?? null;
    src.writeFosDeletionsFold = async (k, f) => { persisted.set(k, f); };

    const range = {
      from: new Date(DAY_MS).toISOString(),
      to: new Date(baseTs + 3_600_000).toISOString(),
    };
    await readFosDeletions(src, range);
    expect(fetchCount).toBe(1);
    expect([...persisted.keys()]).toEqual([key]);
    clearOpsDecodedCache();
    await readFosDeletions(src, range);
    expect(fetchCount).toBe(1);
  });

  it("readFosDeletions uses >= 20 KiB initial footer probe on files > OPS_PROJECTED_MIN_BYTES", async () => {
    clearOpsDecodedCache();
    const rowCount = 20_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const buf = parquetWriteBuffer({
      rowGroupSize: 4_000,
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        { name: "event_id", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 2654435761).toString(16)}-${(i * 1597334677).toString(16)}`) },
        { name: "caller", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `caller-long-string-${(i * 7919).toString(16)}-${(i * 3571).toString(16)}`) },
        { name: "op", type: "STRING", data: Array.from({ length: rowCount }, () => "GET") },
        { name: "dataset", type: "STRING", data: Array.from({ length: rowCount }, () => "pq_request") },
        { name: "bytes_deleted", type: "INT64", data: Array.from({ length: rowCount }, () => BigInt(0)) },
        { name: "bytes_deleted_complete", type: "BOOLEAN", data: Array.from({ length: rowCount }, () => true) },
      ],
      codec: "SNAPPY",
    });
    expect(buf.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);
    const key = `${DIR}compact=300-400-c2-n${rowCount}.parquet`;
    const firstProbeSizes: number[] = [];
    const { src, log } = source({
      live: noLive,
      manifest: [{
        files: [{
          key,
          start: "2026-10-29T10:00:00Z",
          end: "2026-10-29T11:00:00Z",
          size: buf.byteLength,
          rows: rowCount,
        }],
        next_cursor: null,
      }],
      files: { [key]: buf },
    });
    src.fetchRange = async (_file, start, end) => {
      firstProbeSizes.push(end - start);
      return { bytes: buf.slice(start, end), cached: false, cdn: "HIT" };
    };

    const res = await readFosDeletions(src, {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T12:00:00Z",
    });
    expect(res.rows).toEqual([]);
    expect(firstProbeSizes[0]).toBeGreaterThanOrEqual(20 * 1024);
    expect(firstProbeSizes[0]).toBeLessThanOrEqual(32 * 1024);
  });

  it("readIngestLifecycle serves matching days from 1 day-fold read and invalidates on revision or mode change", async () => {
    clearOpsDecodedCache();
    const dayDir = "processed/ops/ingest_files/year=2026/month=10/day=29/";
    const makeBuf = (rawKey: string, tsOffset: number, status: string, deleted: boolean, version: number, outKey?: string) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(DAY_MS + tsOffset)] },
          { name: "dataset", type: "STRING", data: ["request"] },
          { name: "raw_key", type: "STRING", data: [rawKey] },
          { name: "raw_size", type: "INT64", data: [BigInt(4096)] },
          { name: "raw_bytes", type: "INT64", data: [BigInt(8192)] },
          { name: "rows", type: "INT64", data: [BigInt(10)] },
          { name: "status", type: "STRING", data: [status] },
          { name: "state_version", type: "INT64", data: [BigInt(version)] },
          { name: "output_keys_json", type: "STRING", data: [outKey ? JSON.stringify([{ key: outKey, bytes: 1024 }]) : null] },
          { name: "raw_deleted", type: "BOOLEAN", data: [deleted] },
          { name: "raw_deleted_at", type: "TIMESTAMP", data: [deleted ? new Date(DAY_MS + tsOffset) : null] },
        ],
        codec: "SNAPPY",
      });
    const k1 = `${dayDir}hour=01/window=${minute(1, 0)}-${minute(1, 4)}-aa11-n1.parquet`;
    const k2 = `${dayDir}hour=02/window=${minute(2, 0)}-${minute(2, 4)}-bb22-n1.parquet`;
    const b1 = makeBuf("raw/a.gz", 3_600_000, "converted", false, 1, "processed/request/a.parquet");
    const b2 = makeBuf("raw/a.gz", 7_200_000, "raw_deleted", true, 2);
    const files: Record<string, ArrayBuffer> = { [k1]: b1, [k2]: b2 };
    const manifestFiles: ManifestFile[] = [
      { key: k1, start: "2026-10-29T01:00:00Z", end: "2026-10-29T01:05:00Z", size: b1.byteLength, rows: 1, etag: "e1" },
      { key: k2, start: "2026-10-29T02:00:00Z", end: "2026-10-29T02:05:00Z", size: b2.byteLength, rows: 1, etag: "e2" },
    ];
    let fileFetches = 0;
    let fileFoldReads = 0;
    let dayFoldReads = 0;
    let dayFoldWrites = 0;
    const perFile = new Map<string, unknown>();
    const dayStore = new Map<string, { sig: string; fold: unknown }>();
    const makeSrc = (list: ManifestFile[]) => {
      const { src, log } = source({
        live: noLive,
        manifest: [{ files: list, next_cursor: null }],
        files,
      });
      src.cacheScope = "day-fold-unit-scope";
      const origFetch = src.fetchFile;
      src.fetchFile = async (k, sig) => {
        fileFetches++;
        return origFetch(k, sig);
      };
      src.readIngestFold = async (k) => {
        fileFoldReads++;
        return (perFile.get(k) as never) ?? null;
      };
      src.writeIngestFold = async (k, f) => {
        perFile.set(k, f);
      };
      src.readIngestDayFold = async (dir, mode, expectedSig) => {
        dayFoldReads++;
        const entry = dayStore.get(`${dir}\0${mode}`);
        return entry && entry.sig === expectedSig ? (entry.fold as never) : null;
      };
      src.writeIngestDayFold = async (dir, mode, expectedSig, f) => {
        dayFoldWrites++;
        dayStore.set(`${dir}\0${mode}`, { sig: expectedSig, fold: f });
      };
      return src;
    };

    const opts = {
      from: "2026-10-29T00:00:00Z",
      to: "2026-10-29T12:00:00Z",
      minimumBilledDays: 30,
    };
    const cold = await readIngestLifecycle(makeSrc(manifestFiles), opts);
    expect(fileFetches).toBe(2);
    expect(dayFoldWrites).toBe(1);
    expect(cold.intervals).toHaveLength(1);
    expect(cold.outputs).toEqual([{ key: "processed/request/a.parquet", bytes: 1024, createdAt: DAY_MS + 3_600_000 }]);

    // Warm reload (cleared in-memory cache): must hit 1 day-fold read, 0 per-file fold reads, 0 Parquet fetches.
    clearOpsDecodedCache();
    fileFetches = 0;
    fileFoldReads = 0;
    dayFoldReads = 0;
    const warm = await readIngestLifecycle(makeSrc(manifestFiles), opts);
    expect(dayFoldReads).toBe(1);
    expect(fileFoldReads).toBe(0);
    expect(fileFetches).toBe(0);
    expect(warm.intervals).toEqual(cold.intervals);
    expect(warm.outputs).toEqual(cold.outputs);
    expect(warm.convertedFiles).toEqual(cold.convertedFiles);

    // Changing one file's etag must miss the day fold and re-read.
    clearOpsDecodedCache();
    dayFoldReads = 0;
    fileFoldReads = 0;
    const revised = [manifestFiles[0], { ...manifestFiles[1], etag: "e2-new" }];
    await readIngestLifecycle(makeSrc(revised), opts);
    expect(dayFoldReads).toBe(1);
    expect(fileFoldReads).toBeGreaterThan(0);

    // Invalid compact (rowCount mismatch) must never persist a day fold.
    clearOpsDecodedCache();
    dayStore.clear();
    dayFoldWrites = 0;
    const badCompact = `${dayDir}compact=${minute(1, 0)}-${minute(2, 4)}-c2-n99.parquet`;
    files[badCompact] = b1;
    await readIngestLifecycle(
      makeSrc([{ key: badCompact, start: "2026-10-29T01:00:00Z", end: "2026-10-29T02:05:00Z", size: b1.byteLength, rows: 99 }]),
      opts,
    );
    expect(dayFoldWrites).toBe(0);
  });

  it("readFosDeletions awaits writeFosDeletionsFold and invalidates fold cache when file etag changes", async () => {
    clearOpsDecodedCache();
    const baseTs = DAY_MS + 10 * 3_600_000;
    const key = `${DIR}compact=100-200-c2-n2.parquet`;
    const makeBuf = (bytesDeleted: number) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(baseTs + 1000), new Date(baseTs + 2000)] },
          { name: "op", type: "STRING", data: ["DELETE_OBJECTS", "GET"] },
          { name: "dataset", type: "STRING", data: ["pq_request", "pq_request"] },
          { name: "bytes_deleted", type: "INT64", data: [BigInt(bytesDeleted), BigInt(0)] },
          { name: "bytes_deleted_complete", type: "BOOLEAN", data: [true, true] },
        ],
        codec: "SNAPPY",
      });
    const v1Buf = makeBuf(1024);
    const v2Buf = makeBuf(8192);
    const persisted = new Map<string, Awaited<ReturnType<NonNullable<OpsSource["readFosDeletionsFold"]>>>>();
    let writeFinished = false;
    let activeBuf = v1Buf;
    let fetches = 0;

    const makeSrc = (etag: string): OpsSource => {
      const { src, log } = source({
        live: noLive,
        manifest: [{
          files: [{
            key,
            start: "2026-10-29T10:00:00Z",
            end: "2026-10-29T11:00:00Z",
            size: activeBuf.byteLength,
            rows: 2,
            etag,
          }],
          next_cursor: null,
        }],
        files: { [key]: activeBuf },
      });
      const origFetch = src.fetchFile;
      src.fetchFile = async (k, sig) => {
        fetches += 1;
        return origFetch(k, sig);
      };
      src.cacheScope = "scope-fos-etag-test";
      src.readFosDeletionsFold = async (k, _sig, e) => persisted.get(`${k}|${e ?? ""}`) ?? null;
      src.writeFosDeletionsFold = async (k, fold, _sig, e) => {
        await new Promise((r) => setTimeout(r, 10));
        persisted.set(`${k}|${e ?? ""}`, fold);
        writeFinished = true;
      };
      return src;
    };

    const r1 = await readFosDeletions(makeSrc("e1"), range);
    expect(writeFinished).toBe(true);
    expect(r1.rows[0]?.bytes_deleted).toBe(1024);
    expect(fetches).toBe(1);

    const r1Warm = await readFosDeletions(makeSrc("e1"), range);
    expect(r1Warm.rows[0]?.bytes_deleted).toBe(1024);
    expect(fetches).toBe(1);

    activeBuf = v2Buf;
    writeFinished = false;
    // Drop the cached ops manifest so makeSrc("e2") re-lists with etag "e2" while fosDeletionsFoldCache stays warm.
    clearOpsManifestCache();
    const r2 = await readFosDeletions(makeSrc("e2"), range);
    expect(writeFinished).toBe(true);
    expect(r2.rows[0]?.bytes_deleted).toBe(8192);
    expect(fetches).toBe(2);
  });

  it("reuses, slices, and unions adjacent complete ops manifests per cacheScope and never caches incomplete listings", async () => {
    clearOpsDecodedCache();
    const t0 = DAY_MS;
    const t1 = DAY_MS + 12 * 3_600_000;
    const t2 = DAY_MS + 24 * 3_600_000;
    const k1 = `${DIR}hour=01/window=100-104-a-n1.parquet`;
    const k2 = `${DIR}hour=13/window=200-204-b-n1.parquet`;
    const makeBuf = (ts: number, id: string) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(ts)] },
          { name: "event_id", type: "STRING", data: [id] },
        ],
        codec: "SNAPPY",
      });
    const b1 = makeBuf(t0 + 3_600_000, "e1");
    const b2 = makeBuf(t1 + 3_600_000, "e2");
    const f1: ManifestFile = {
      key: k1,
      start: new Date(t0 + 3_600_000).toISOString(),
      end: new Date(t0 + 2 * 3_600_000).toISOString(),
      size: b1.byteLength,
      rows: 1,
    };
    const f2: ManifestFile = {
      key: k2,
      start: new Date(t1 + 3_600_000).toISOString(),
      end: new Date(t1 + 2 * 3_600_000).toISOString(),
      size: b2.byteLength,
      rows: 1,
    };
    let listCalls = 0;
    let completeResponses = true;
    const makeSrc = (scopeName: string): OpsSource => ({
      cacheScope: scopeName,
      async fetchJson(url) {
        if (url.startsWith("/api/logs/")) return { rows: [], next_cursor: null };
        listCalls += 1;
        const params = new URLSearchParams(url.split("?")[1]);
        const fromMs = Date.parse(params.get("from")!);
        const toMs = Date.parse(params.get("to")!);
        const files = [f1, f2].filter((f) => Date.parse(f.end) > fromMs && Date.parse(f.start) < toMs);
        return { files, next_cursor: null, complete: completeResponses };
      },
      async fetchFile(k) {
        return { bytes: (k === k1 ? b1 : b2).slice(0), cached: false };
      },
      async cachedKeys() {
        return [];
      },
      async evict() {},
    });

    await readLogs(makeSrc("ops-manifest-scope"), "fos_usage", {
      from: new Date(t0).toISOString(),
      to: new Date(t1).toISOString(),
    });
    await readLogs(makeSrc("ops-manifest-scope"), "fos_usage", {
      from: new Date(t1).toISOString(),
      to: new Date(t2).toISOString(),
    });
    expect(listCalls).toBe(2);

    // Sub-range spanning both adjacent cached listings unions without issuing a new /api/files LIST call.
    const spanned = await readLogs(makeSrc("ops-manifest-scope"), "fos_usage", {
      from: new Date(t0 + 1_800_000).toISOString(),
      to: new Date(t2 - 1_800_000).toISOString(),
    });
    expect(listCalls).toBe(2);
    expect(spanned.rows.map((r) => r.event_id).sort()).toEqual(["e1", "e2"]);

    // Incomplete listing is never cached.
    completeResponses = false;
    await expect(
      readLogs(makeSrc("ops-incomplete-scope"), "fos_usage", {
        from: new Date(t0).toISOString(),
        to: new Date(t2).toISOString(),
      }),
    ).rejects.toThrow("incomplete");
    expect(listCalls).toBe(3);

    completeResponses = true;
    await readLogs(makeSrc("ops-incomplete-scope"), "fos_usage", {
      from: new Date(t0).toISOString(),
      to: new Date(t2).toISOString(),
    });
    expect(listCalls).toBe(4);

    // clearOpsDecodedCache drops settled ops manifests.
    clearOpsDecodedCache();
    await readLogs(makeSrc("ops-manifest-scope"), "fos_usage", {
      from: new Date(t0).toISOString(),
      to: new Date(t1).toISOString(),
    });
    expect(listCalls).toBe(5);
  });

  it("readFosDeletions manifestTo widens only the manifest LIST and slices back to [from, to] before fetching or evicting", async () => {
    clearOpsDecodedCache();
    const t0 = DAY_MS;
    const t1 = DAY_MS + 12 * 3_600_000;
    const t2 = DAY_MS + 24 * 3_600_000;
    const k1 = windowKey(1, minute(1), 1, "aa11");
    const k2 = windowKey(13, minute(13), 1, "bb22");
    const staleInRange = windowKey(2, minute(2), 1, "cc33");
    const staleAfterTo = windowKey(14, minute(14), 1, "dd44");
    const makeBuf = (ts: number, id: string, bytesDeleted: number) =>
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(ts)] },
          { name: "event_id", type: "STRING", data: [id] },
          { name: "op", type: "STRING", data: ["DELETE"] },
          { name: "dataset", type: "STRING", data: ["pq_request"] },
          { name: "bytes_deleted", type: "INT64", data: [BigInt(bytesDeleted)] },
          { name: "bytes_deleted_complete", type: "BOOLEAN", data: [true] },
        ],
        codec: "SNAPPY",
      });
    const b1 = makeBuf(t0 + 3_600_000, "del-1", 512);
    const b2 = makeBuf(t1 + 3_600_000, "del-2", 2048);
    const f1: ManifestFile = {
      key: k1,
      start: new Date(t0 + 3_600_000).toISOString(),
      end: new Date(t0 + 2 * 3_600_000).toISOString(),
      size: b1.byteLength,
      rows: 1,
    };
    const f2: ManifestFile = {
      key: k2,
      start: new Date(t1 + 3_600_000).toISOString(),
      end: new Date(t1 + 2 * 3_600_000).toISOString(),
      size: b2.byteLength,
      rows: 1,
    };
    const listQueries: Array<{ from: string; to: string }> = [];
    let completeResponses = true;
    const makeSrc = (
      scopeName: string,
      fetchedFiles: string[],
      evictedKeys: string[],
    ): OpsSource => ({
      cacheScope: scopeName,
      async fetchJson(url) {
        if (url.startsWith("/api/logs/")) return { rows: [], next_cursor: null };
        const params = new URLSearchParams(url.split("?")[1]);
        if (params.get("dataset") === "ops:fos_billing") {
          return { files: [], next_cursor: null, complete: completeResponses };
        }
        const fromParam = params.get("from")!;
        const toParam = params.get("to")!;
        listQueries.push({ from: fromParam, to: toParam });
        const fromMs = Date.parse(fromParam);
        const toMs = Date.parse(toParam);
        const files = [f1, f2].filter((f) => Date.parse(f.end) > fromMs && Date.parse(f.start) < toMs);
        return { files, next_cursor: null, complete: completeResponses };
      },
      async fetchFile(k) {
        fetchedFiles.push(k);
        return { bytes: (k === k1 ? b1 : b2).slice(0), cached: false };
      },
      async cachedKeys() {
        return [staleInRange, staleAfterTo];
      },
      async evict(k) {
        evictedKeys.push(k);
      },
    });

    const delFetched: string[] = [];
    const delEvicted: string[] = [];
    const logsFetched: string[] = [];
    const logsEvicted: string[] = [];
    const [deletions, summaryLogs] = await Promise.all([
      readFosDeletions(makeSrc("fos-manifest-to-scope", delFetched, delEvicted), {
        from: new Date(t0).toISOString(),
        to: new Date(t1).toISOString(),
        manifestTo: new Date(t2).toISOString(),
      }),
      readLogs(makeSrc("fos-manifest-to-scope", logsFetched, logsEvicted), "fos_usage", {
        from: new Date(t1).toISOString(),
        to: new Date(t2).toISOString(),
      }),
    ]);

    expect(listQueries).toEqual([{ from: new Date(t0).toISOString(), to: new Date(t2).toISOString() }]);
    expect(deletions.stats?.listed).toBe(1);
    expect(deletions.stats?.evicted).toBe(1);
    expect(deletions.rows.map((r) => r.bytes_deleted)).toEqual([512]);
    expect(delEvicted).toEqual([staleInRange]);
    expect(delFetched).toEqual([k1]);
    expect(logsFetched).toEqual([k2]);
    expect(logsEvicted).toEqual([staleAfterTo]);
    expect(summaryLogs.rows.map((r) => r.event_id)).toEqual(["del-2"]);

    // manifestTo earlier than to is clamped to to.
    clearOpsDecodedCache();
    listQueries.length = 0;
    await readFosDeletions(makeSrc("fos-manifest-clamp-scope", [], []), {
      from: new Date(t0).toISOString(),
      to: new Date(t1).toISOString(),
      manifestTo: new Date(t0 + 3_600_000).toISOString(),
    });
    expect(listQueries).toEqual([{ from: new Date(t0).toISOString(), to: new Date(t1).toISOString() }]);

    // Incomplete widened manifest propagates instead of slicing or succeeding.
    clearOpsDecodedCache();
    listQueries.length = 0;
    completeResponses = false;
    await expect(
      readFosDeletions(makeSrc("fos-manifest-incomplete-scope", [], []), {
        from: new Date(t0).toISOString(),
        to: new Date(t1).toISOString(),
        manifestTo: new Date(t2).toISOString(),
      }),
    ).rejects.toThrow("incomplete");

    // Ranges > 60 days chunk via fetchManifest without re-entering loadOpsManifestCached.
    clearOpsDecodedCache();
    listQueries.length = 0;
    completeResponses = true;
    const wideFetched: string[] = [];
    const wideEvicted: string[] = [];
    const wideFrom = Date.parse("2026-08-29T00:00:00Z");
    const wideSrc = makeSrc("fos-manifest-wide-scope", wideFetched, wideEvicted);
    const wideDeletions = await readFosDeletions(wideSrc, {
      from: new Date(wideFrom).toISOString(),
      to: new Date(t1).toISOString(),
      manifestTo: new Date(t2).toISOString(),
    });
    expect(listQueries).toHaveLength(2);
    expect(listQueries[0].from).toBe(new Date(wideFrom).toISOString());
    expect(listQueries[1].to).toBe(new Date(t2).toISOString());
    expect(wideDeletions.stats?.listed).toBe(1);
    expect(wideDeletions.rows.map((r) => r.bytes_deleted)).toEqual([512]);
    expect(wideFetched).toEqual([k1]);
    expect(wideEvicted).toEqual([staleInRange]);

    const wideLogs = await readLogs(wideSrc, "fos_usage", {
      from: new Date(t1).toISOString(),
      to: new Date(t2).toISOString(),
    });
    expect(listQueries).toHaveLength(2);
    expect(wideLogs.rows.map((r) => r.event_id)).toEqual(["del-2"]);
  });

  it("reuses complete settled live reads within TTL for equal or narrower windows, skips truncated reads, and clears on clearOpsDecodedCache", async () => {
    clearOpsDecodedCache();
    let nowMs = DAY_MS + 12 * 3_600_000;
    const nowSpy = vi.spyOn(Date, "now").mockImplementation(() => nowMs);
    const seenSince: string[] = [];
    let truncateNext = false;
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const origJson = src.fetchJson;
    const t0 = DAY_MS;
    const t1 = DAY_MS + 6 * 3_600_000;
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.includes("/live")) {
        const since = new URL(url, "http://x").searchParams.get("since") ?? "";
        seenSince.push(since);
        return {
          rows: [
            { timestamp: t0 + 1000, event_id: "old", op: "GET" },
            { timestamp: t1 + 1000, event_id: "new", op: "GET" },
          ],
          next_cursor: null,
          truncated: truncateNext,
        } as T;
      }
      return (await origJson(url, sig)) as T;
    };
    src.cacheScope = "live-settled-cache-scope";

    try {
      const wide = await readLogs(src, {
        kind: "fos_usage",
        from: new Date(t0).toISOString(),
        to: new Date(t1 + 3_600_000).toISOString(),
      });
      const narrow = await readLogs(src, {
        kind: "fos_usage",
        from: new Date(t1).toISOString(),
        to: new Date(t1 + 3_600_000).toISOString(),
      });
      expect(seenSince).toEqual([String(t0)]);
      expect(wide.rows.map((r) => r.event_id)).toEqual(["new", "old"]);
      expect(narrow.rows.map((r) => r.event_id)).toEqual(["new"]);

      // Expired entry refetches.
      nowMs += 15_001;
      await readLogs(src, {
        kind: "fos_usage",
        from: new Date(t1).toISOString(),
        to: new Date(t1 + 3_600_000).toISOString(),
      });
      expect(seenSince).toEqual([String(t0), String(t1)]);

      // Wider request never reuses a narrower settled entry.
      await readLogs(src, {
        kind: "fos_usage",
        from: new Date(t0).toISOString(),
        to: new Date(t1 + 3_600_000).toISOString(),
      });
      expect(seenSince).toEqual([String(t0), String(t1), String(t0)]);

      // clearOpsDecodedCache clears settled live reads.
      clearOpsDecodedCache();
      truncateNext = true;
      await readLogs(src, {
        kind: "fos_usage",
        from: new Date(t0).toISOString(),
        to: new Date(t1 + 3_600_000).toISOString(),
      });
      expect(seenSince).toHaveLength(4);

      // Truncated reads are never cached.
      truncateNext = false;
      await readLogs(src, {
        kind: "fos_usage",
        from: new Date(t1).toISOString(),
        to: new Date(t1 + 3_600_000).toISOString(),
      });
      expect(seenSince).toHaveLength(5);
    } finally {
      nowSpy.mockRestore();
      clearOpsDecodedCache();
    }
  });

  it("prevents an in-flight live read started before clearOpsDecodedCache from repopulating settled cache", async () => {
    clearOpsDecodedCache();
    let liveCalls = 0;
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const origJson = src.fetchJson;
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.includes("/live")) {
        liveCalls += 1;
        if (liveCalls === 1) await firstGate;
        return {
          rows: [{ timestamp: DAY_MS + 1000, event_id: `e-${liveCalls}`, op: "GET" }],
          next_cursor: null,
          truncated: false,
        } as T;
      }
      return (await origJson(url, sig)) as T;
    };
    src.cacheScope = "live-settled-gen-scope";
    const reqRange = { from: new Date(DAY_MS).toISOString(), to: new Date(DAY_MS + DAY_MS).toISOString() };
    const first = readLogs(src, { kind: "fos_usage", ...reqRange });
    await new Promise((r) => setTimeout(r, 5));
    clearOpsDecodedCache();
    releaseFirst();
    await first;
    const second = await readLogs(src, { kind: "fos_usage", ...reqRange });
    expect(liveCalls).toBe(2);
    expect(second.rows.map((r) => r.event_id)).toEqual(["e-2"]);
    clearOpsDecodedCache();
  });

  it("prefetchLive warms settledLiveReads, coalesces in-flight reads with readIngestLifecycle, survives prefetch abort while joined, skips uncached/non-finite calls, and does not poison cache on error", async () => {
    clearOpsDecodedCache();
    let liveCalls = 0;
    let releaseLive!: () => void;
    let liveGate = new Promise<void>((resolve) => {
      releaseLive = resolve;
    });
    let failNext = false;
    let abortedSignals = 0;
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const origJson = src.fetchJson;
    const t0 = DAY_MS;
    const t1 = DAY_MS + DAY_MS;
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.includes("/live")) {
        liveCalls += 1;
        sig?.addEventListener("abort", () => {
          abortedSignals += 1;
        }, { once: true });
        await liveGate;
        if (sig?.aborted) throw new DOMException("Aborted", "AbortError");
        if (failNext) throw new Error("live boom");
        return {
          rows: [
            {
              timestamp: t0 + 1000,
              event_id: `ev-${liveCalls}`,
              raw_key: "raw/a.zst",
              raw_size: 512,
              status: "raw_deleted",
              raw_deleted: true,
              raw_deleted_at: t0 + 2000,
              state_version: 2,
            },
          ],
          next_cursor: null,
          truncated: false,
        } as T;
      }
      return (await origJson(url, sig)) as T;
    };
    const isoRange = { from: new Date(t0).toISOString(), to: new Date(t1).toISOString() };

    // Missing cacheScope or non-finite fromMs skips HTTP completely.
    await prefetchLive(src, "ingest_files", t0);
    src.cacheScope = "prefetch-live-scope";
    await prefetchLive(src, "ingest_files", Number.NaN);
    expect(liveCalls).toBe(0);

    // 1. In-flight coalescing: readIngestLifecycle joins running prefetchLive (1 HTTP call),
    // and aborting prefetchLive's signal does not abort the shared request.
    const prefetchCtrl = new AbortController();
    const prefetchPromise = prefetchLive(src, "ingest_files", t0, prefetchCtrl.signal);
    const lifecyclePromise = readIngestLifecycle(src, isoRange);
    await new Promise((r) => setTimeout(r, 5));
    expect(liveCalls).toBe(1);
    prefetchCtrl.abort();
    await expect(prefetchPromise).rejects.toMatchObject({ name: "AbortError" });
    expect(abortedSignals).toBe(0);
    releaseLive();
    const joinedResult = await lifecyclePromise;
    expect(liveCalls).toBe(1);
    expect(joinedResult.bytes).toBe(512);

    // 2. Settled warmup: a fresh prefetchLive warms settledLiveReads so subsequent readIngestLifecycle makes 0 extra HTTP calls.
    clearOpsDecodedCache();
    liveGate = Promise.resolve();
    await prefetchLive(src, "ingest_files", t0);
    expect(liveCalls).toBe(2);
    const warmResult = await readIngestLifecycle(src, isoRange);
    expect(liveCalls).toBe(2);
    expect(warmResult.bytes).toBe(512);

    // 3. Failed prefetchLive rejects without poisoning settledLiveReads; real read retries and succeeds.
    clearOpsDecodedCache();
    failNext = true;
    await expect(prefetchLive(src, "ingest_files", t0)).rejects.toThrow("live boom");
    expect(liveCalls).toBe(3);
    failNext = false;
    const recovered = await readIngestLifecycle(src, isoRange);
    expect(liveCalls).toBe(4);
    expect(recovered.bytes).toBe(512);
    clearOpsDecodedCache();
  });

  it("coalesces concurrent OUTBOX_KINDS readLive calls on the same (cacheScope, since) into one /api/logs/live request and warms settledLiveReads", async () => {
    clearOpsDecodedCache();
    const liveUrls: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    const t0 = DAY_MS;
    const t1 = DAY_MS + DAY_MS;
    src.cacheScope = "multi-live-coalesce-scope";
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.startsWith("/api/logs/")) {
        liveUrls.push(url);
        const parsed = new URL(url, "http://x");
        if (parsed.pathname === "/api/logs/live") {
          const cursor = parsed.searchParams.get("cursor");
          if (cursor === "source-v1") {
            return {
              rows_by_kind: {
                cron_runs: [{ timestamp: t0 + 1000, event_id: "c1" }],
                ingest_files: [
                  {
                    timestamp: t0 + 1000,
                    event_id: "i1",
                    raw_key: "raw/a.zst",
                    raw_size: 256,
                    status: "raw_deleted",
                    raw_deleted: true,
                    raw_deleted_at: t0 + 2000,
                    state_version: 2,
                  },
                ],
                storage_inventory: [],
              },
              next_cursor: "source-multi-v1:p2",
              truncated: false,
            } as T;
          }
          return {
            rows_by_kind: {
              cron_runs: [{ timestamp: t0 + 2000, event_id: "c2" }],
              ingest_files: [],
              storage_inventory: [],
            },
            next_cursor: null,
            truncated: false,
          } as T;
        }
      }
      return (await manifest(url, sig)) as T;
    };
    const isoRange = { from: new Date(t0).toISOString(), to: new Date(t1).toISOString() };
    const [cron, ingest, inv] = await Promise.all([
      readLogs(src, { kind: "cron_runs", ...isoRange }),
      readIngestLifecycle(src, isoRange),
      readLogs(src, { kind: "storage_inventory", ...isoRange }),
    ]);
    expect(liveUrls).toHaveLength(2);
    const first = new URL(liveUrls[0], "http://x");
    expect(first.pathname).toBe("/api/logs/live");
    expect(first.searchParams.get("kinds")).toBe("cron_runs,ingest_files,storage_inventory");
    expect(first.searchParams.get("cursor")).toBe("source-v1");
    expect(new URL(liveUrls[1], "http://x").searchParams.get("cursor")).toBe("source-multi-v1:p2");
    expect(cron.rows.map((r) => r.event_id)).toEqual(["c2", "c1"]);
    expect(ingest.bytes).toBe(256);
    expect(inv.rows).toEqual([]);

    // All fetched kinds are now warm in settledLiveReads.
    const [cronWarm, ingestWarm, invWarm] = await Promise.all([
      readLogs(src, { kind: "cron_runs", ...isoRange }),
      readIngestLifecycle(src, isoRange),
      readLogs(src, { kind: "storage_inventory", ...isoRange }),
    ]);
    expect(liveUrls).toHaveLength(2);
    expect(cronWarm.rows.map((r) => r.event_id)).toEqual(["c2", "c1"]);
    expect(ingestWarm.bytes).toBe(256);
    expect(invWarm.rows).toEqual([]);
    clearOpsDecodedCache();
  });

  it("falls back to single-kind /api/logs/<kind>/live on 404 and isolates per-kind failures", async () => {
    clearOpsDecodedCache();
    const liveUrls: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    const t0 = DAY_MS;
    const t1 = DAY_MS + DAY_MS;
    src.cacheScope = "multi-live-404-scope";
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.startsWith("/api/logs/")) {
        liveUrls.push(url);
        const parsed = new URL(url, "http://x");
        if (parsed.pathname === "/api/logs/live") {
          throw new Error("Not found. (404)");
        }
        if (parsed.pathname === "/api/logs/cron_runs/live") {
          return {
            rows: [{ timestamp: t0 + 1000, event_id: "c-fallback" }],
            next_cursor: null,
            truncated: false,
          } as T;
        }
        if (parsed.pathname === "/api/logs/ingest_files/live") {
          throw new Error("boom (500)");
        }
      }
      return (await manifest(url, sig)) as T;
    };
    const isoRange = { from: new Date(t0).toISOString(), to: new Date(t1).toISOString() };
    const [cronRes, ingestRes] = await Promise.allSettled([
      readLogs(src, { kind: "cron_runs", ...isoRange }),
      readIngestLifecycle(src, isoRange),
    ]);
    expect(liveUrls.map((u) => new URL(u, "http://x").pathname).sort()).toEqual([
      "/api/logs/cron_runs/live",
      "/api/logs/ingest_files/live",
      "/api/logs/live",
    ]);
    expect(cronRes.status).toBe("fulfilled");
    if (cronRes.status === "fulfilled") {
      expect(cronRes.value.rows.map((r) => r.event_id)).toEqual(["c-fallback"]);
    }
    expect(ingestRes.status).toBe("rejected");

    // cron_runs warmed settledLiveReads despite ingest_files failing.
    const cronWarm = await readLogs(src, { kind: "cron_runs", ...isoRange });
    expect(cronWarm.rows.map((r) => r.event_id)).toEqual(["c-fallback"]);
    expect(liveUrls).toHaveLength(3);
    clearOpsDecodedCache();
  });

  it("restarts /api/logs/live from source-v1 on 409 and does not cache truncated results", async () => {
    clearOpsDecodedCache();
    const cursors: (string | null)[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    const t0 = DAY_MS;
    const t1 = DAY_MS + DAY_MS;
    let attempt = 0;
    src.cacheScope = "multi-live-409-scope";
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.startsWith("/api/logs/live")) {
        const cursor = new URL(url, "http://x").searchParams.get("cursor");
        cursors.push(cursor);
        if (cursor === "source-v1") {
          attempt += 1;
          return {
            rows_by_kind: {
              cron_runs: [{ timestamp: t0 + 1000, event_id: `c-${attempt}` }],
              ingest_files: [],
            },
            next_cursor: "source-multi-v1:p2",
            truncated: false,
          } as T;
        }
        if (attempt === 1) throw new Error("Live log source changed. (409)");
        return {
          rows_by_kind: {
            cron_runs: [{ timestamp: t0 + 2000, event_id: "c-end" }],
            ingest_files: [],
          },
          next_cursor: null,
          truncated: true,
        } as T;
      }
      return (await manifest(url, sig)) as T;
    };
    const isoRange = { from: new Date(t0).toISOString(), to: new Date(t1).toISOString() };
    const [cron] = await Promise.all([
      readLogs(src, { kind: "cron_runs", ...isoRange }),
      readIngestLifecycle(src, isoRange),
    ]);
    expect(cursors).toEqual([
      "source-v1",
      "source-multi-v1:p2",
      "source-v1",
      "source-multi-v1:p2",
    ]);
    expect(cron.liveTruncated).toBe(true);
    expect(cron.rows.map((r) => r.event_id)).toEqual(["c-end", "c-2"]);

    // Truncated multi-kind read must not populate settledLiveReads.
    await Promise.all([
      readLogs(src, { kind: "cron_runs", ...isoRange }),
      readIngestLifecycle(src, isoRange),
    ]);
    expect(cursors).toHaveLength(6);
    clearOpsDecodedCache();
  });

  it("handles aborts cleanly before and after multi-kind dispatch and isolates non-outbox/different-since calls", async () => {
    clearOpsDecodedCache();
    const liveUrls: string[] = [];
    let release!: () => void;
    let gate = new Promise<void>((r) => { release = r; });
    let batchAborted = false;
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    const t0 = DAY_MS;
    const t1 = DAY_MS + 3_600_000;
    const t2 = DAY_MS + 2 * 3_600_000;
    src.cacheScope = "multi-live-abort-scope";
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.startsWith("/api/logs/")) {
        liveUrls.push(url);
        sig?.addEventListener("abort", () => { batchAborted = true; }, { once: true });
        await gate;
        if (sig?.aborted) throw new DOMException("Aborted", "AbortError");
        if (url.startsWith("/api/logs/live")) {
          return {
            rows_by_kind: {
              cron_runs: [{ timestamp: t0 + 1000, event_id: "c-alive" }],
              ingest_files: [],
            },
            next_cursor: null,
            truncated: false,
          } as T;
        }
        return { rows: [], next_cursor: null, truncated: false } as T;
      }
      return (await manifest(url, sig)) as T;
    };

    // Abort one kind before microtask dispatch: remaining kind drops to single-kind.
    gate = Promise.resolve();
    const preAbort = new AbortController();
    const pDrop = prefetchLive(src, "cron_runs", t0, preAbort.signal);
    const pKeep = prefetchLive(src, "ingest_files", t0);
    preAbort.abort();
    await expect(pDrop).rejects.toMatchObject({ name: "AbortError" });
    await pKeep;
    expect(liveUrls.map((u) => new URL(u, "http://x").pathname)).toEqual([
      "/api/logs/ingest_files/live",
    ]);

    // Abort one kind after dispatch: shared multi-kind request stays alive for the other kind.
    clearOpsDecodedCache();
    liveUrls.length = 0;
    gate = new Promise<void>((r) => { release = r; });
    const postAbort = new AbortController();
    const pPostDrop = prefetchLive(src, "ingest_files", t0, postAbort.signal);
    const pPostKeep = readLogs(src, {
      kind: "cron_runs",
      from: new Date(t0).toISOString(),
      to: new Date(t2).toISOString(),
    });
    await Promise.resolve();
    await Promise.resolve();
    expect(liveUrls.map((u) => new URL(u, "http://x").pathname)).toEqual(["/api/logs/live"]);
    postAbort.abort();
    await expect(pPostDrop).rejects.toMatchObject({ name: "AbortError" });
    expect(batchAborted).toBe(false);
    release();
    const kept = await pPostKeep;
    expect(kept.rows.map((r) => r.event_id)).toEqual(["c-alive"]);

    // Outbox kinds with different `since` windows coalesce at minFromMs while non-outbox kinds stay separate.
    clearOpsDecodedCache();
    liveUrls.length = 0;
    gate = Promise.resolve();
    await Promise.all([
      prefetchLive(src, "cron_runs", t0),
      prefetchLive(src, "ingest_files", t1),
      prefetchLive(src, "fos_usage", t0),
    ]);
    expect(liveUrls.map((u) => new URL(u, "http://x").pathname).sort()).toEqual([
      "/api/logs/fos_usage/live",
      "/api/logs/live",
    ]);
    const coalescedUrl = new URL(
      liveUrls.find((u) => u.startsWith("/api/logs/live"))!,
      "http://x",
    );
    expect(coalescedUrl.searchParams.get("kinds")).toBe("cron_runs,ingest_files");
    expect(coalescedUrl.searchParams.get("since")).toBe(String(t0));
    clearOpsDecodedCache();
  });

  it("coalesces concurrent OUTBOX_KINDS with different fromMs at minFromMs, filters per entry, warms settledLiveReads, and preserves truncation", async () => {
    clearOpsDecodedCache();
    const liveUrls: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    const t0 = DAY_MS;
    const t1 = DAY_MS + 6 * 3_600_000;
    const t2 = DAY_MS + 12 * 3_600_000;
    let truncateNext = false;
    src.cacheScope = "multi-live-mixed-since-scope";
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.startsWith("/api/logs/")) {
        liveUrls.push(url);
        const parsed = new URL(url, "http://x");
        if (parsed.pathname === "/api/logs/live") {
          return {
            rows_by_kind: {
              cron_runs: [
                { timestamp: t0 + 1000, event_id: "c-old" },
                { timestamp: t1 + 1000, event_id: "c-new" },
              ],
              ingest_files: [
                {
                  timestamp: t0 + 1000,
                  event_id: "i-old",
                  raw_key: "raw/old.zst",
                  raw_size: 128,
                  status: "raw_deleted",
                  raw_deleted: true,
                  raw_deleted_at: t0 + 2000,
                  state_version: 2,
                },
              ],
            },
            next_cursor: null,
            truncated: truncateNext,
            ...(truncateNext ? { truncation_reason: "page_limit" } : {}),
          } as T;
        }
        return { rows: [], next_cursor: null, truncated: false } as T;
      }
      return (await manifest(url, sig)) as T;
    };

    const [cron, ingest] = await Promise.all([
      readLogs(src, {
        kind: "cron_runs",
        from: new Date(t1).toISOString(),
        to: new Date(t2).toISOString(),
        slim: true,
      }),
      readIngestLifecycle(src, {
        from: new Date(t0).toISOString(),
        to: new Date(t2).toISOString(),
      }),
    ]);
    expect(liveUrls).toHaveLength(1);
    const url = new URL(liveUrls[0], "http://x");
    expect(url.pathname).toBe("/api/logs/live");
    expect(url.searchParams.get("kinds")).toBe("cron_runs,ingest_files");
    expect(url.searchParams.get("since")).toBe(String(t0));
    // Non-cron ingest_files does not block slim=1 when cron_runs opts into slim.
    expect(url.searchParams.get("slim")).toBe("1");
    expect(cron.rows.map((r) => r.event_id)).toEqual(["c-new"]);
    expect(ingest.bytes).toBe(128);

    // Settled cache was warmed at minFromMs with slim=1 for cron_runs, so slim callers reuse it
    // while non-slim callers must fetch full details.
    const cronWideSlim = await readLogs(src, {
      kind: "cron_runs",
      from: new Date(t0).toISOString(),
      to: new Date(t2).toISOString(),
      slim: true,
    });
    expect(liveUrls).toHaveLength(1);
    expect(cronWideSlim.rows.map((r) => r.event_id)).toEqual(["c-new", "c-old"]);

    const cronWideFull = await readLogs(src, {
      kind: "cron_runs",
      from: new Date(t0).toISOString(),
      to: new Date(t2).toISOString(),
    });
    expect(liveUrls).toHaveLength(2);
    const fullUrl = new URL(liveUrls[1], "http://x");
    expect(fullUrl.pathname).toBe("/api/logs/cron_runs/live");
    expect(fullUrl.searchParams.get("slim")).toBeNull();
    expect(cronWideFull.rows).toEqual([]);

    // Truncation must be preserved when slicing an entry whose fromMs > minFromMs.
    clearOpsDecodedCache();
    liveUrls.length = 0;
    truncateNext = true;
    const [truncCron, truncIngest] = await Promise.all([
      readLogs(src, {
        kind: "cron_runs",
        from: new Date(t1).toISOString(),
        to: new Date(t2).toISOString(),
      }),
      readIngestLifecycle(src, {
        from: new Date(t0).toISOString(),
        to: new Date(t2).toISOString(),
      }),
    ]);
    expect(truncCron.liveTruncated).toBe(true);
    expect(truncCron.liveTruncationReasons).toContain("page_limit");
    expect(truncCron.rows.map((r) => r.event_id)).toEqual(["c-new"]);
    expect(truncIngest.complete).toBe(false);
    clearOpsDecodedCache();
  });

  it("sends slim=1 only when every batched entry requests slim, upgrades same-kind pre-dispatch calls, and isolates slim cache entries", async () => {
    clearOpsDecodedCache();
    const liveUrls: string[] = [];
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    const t0 = DAY_MS;
    const t1 = DAY_MS + 3_600_000;
    const t2 = DAY_MS + 2 * 3_600_000;
    src.cacheScope = "multi-live-slim-scope";
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.startsWith("/api/logs/")) {
        liveUrls.push(url);
        const parsed = new URL(url, "http://x");
        const isSlim = parsed.searchParams.get("slim") === "1";
        const details = isSlim ? "{}" : JSON.stringify({ worker_executions_metrics: [{ id: "w1" }] });
        if (parsed.pathname === "/api/logs/live") {
          return {
            rows_by_kind: {
              cron_runs: [{ timestamp: t0 + 1000, event_id: "c1", details_json: details }],
              ingest_files: [],
            },
            next_cursor: null,
            truncated: false,
          } as T;
        }
        return {
          rows: [{ timestamp: t0 + 1000, event_id: "c1", details_json: details }],
          next_cursor: null,
          truncated: false,
        } as T;
      }
      return (await manifest(url, sig)) as T;
    };

    // 1. Single-kind slim=true sends slim=1 and warms only slim callers.
    const slimSingle = await readLogs(src, {
      kind: "cron_runs",
      from: new Date(t0).toISOString(),
      to: new Date(t2).toISOString(),
      slim: true,
    });
    expect(new URL(liveUrls[0], "http://x").searchParams.get("slim")).toBe("1");
    expect(slimSingle.rows[0].details_json).toBe("{}");

    const slimSingleHit = await readLogs(src, {
      kind: "cron_runs",
      from: new Date(t0).toISOString(),
      to: new Date(t2).toISOString(),
      slim: true,
    });
    expect(liveUrls).toHaveLength(1);
    expect(slimSingleHit.rows[0].details_json).toBe("{}");

    // Non-slim caller MUST bypass the slim settled entry and fetch full details.
    const fullSingle = await readLogs(src, {
      kind: "cron_runs",
      from: new Date(t0).toISOString(),
      to: new Date(t2).toISOString(),
    });
    expect(liveUrls).toHaveLength(2);
    expect(new URL(liveUrls[1], "http://x").searchParams.get("slim")).toBeNull();
    expect(JSON.parse(String(fullSingle.rows[0].details_json))).toEqual({
      worker_executions_metrics: [{ id: "w1" }],
    });

    // 2. Multi-kind where ALL entries request slim sends slim=1.
    clearOpsDecodedCache();
    liveUrls.length = 0;
    await Promise.all([
      readLogs(src, {
        kind: "cron_runs",
        from: new Date(t1).toISOString(),
        to: new Date(t2).toISOString(),
        slim: true,
      }),
      readLogs(src, {
        kind: "ingest_files",
        from: new Date(t0).toISOString(),
        to: new Date(t2).toISOString(),
        slim: true,
      }),
    ]);
    expect(liveUrls).toHaveLength(1);
    const allSlimUrl = new URL(liveUrls[0], "http://x");
    expect(allSlimUrl.pathname).toBe("/api/logs/live");
    expect(allSlimUrl.searchParams.get("since")).toBe(String(t0));
    expect(allSlimUrl.searchParams.get("slim")).toBe("1");

    // 3. Same-kind concurrent calls (narrow slim + wide full) merge pre-dispatch into one full read at minFromMs.
    clearOpsDecodedCache();
    liveUrls.length = 0;
    const [narrowSlim, wideFull] = await Promise.all([
      readLogs(src, {
        kind: "cron_runs",
        from: new Date(t1).toISOString(),
        to: new Date(t2).toISOString(),
        slim: true,
      }),
      readLogs(src, {
        kind: "cron_runs",
        from: new Date(t0).toISOString(),
        to: new Date(t2).toISOString(),
      }),
    ]);
    expect(liveUrls).toHaveLength(1);
    const upgradedUrl = new URL(liveUrls[0], "http://x");
    expect(upgradedUrl.pathname).toBe("/api/logs/cron_runs/live");
    expect(upgradedUrl.searchParams.get("since")).toBe(String(t0));
    expect(upgradedUrl.searchParams.get("slim")).toBeNull();
    expect(narrowSlim.rows).toEqual([]);
    expect(JSON.parse(String(wideFull.rows[0].details_json))).toEqual({
      worker_executions_metrics: [{ id: "w1" }],
    });
    clearOpsDecodedCache();
  });

  it("uses each entry's own fromMs on /api/logs/live 404 fallback", async () => {
    clearOpsDecodedCache();
    const seen = new Map<string, string | null>();
    const { src, log } = source({ manifest: [{ files: [], next_cursor: null }], files: {} });
    const manifest = src.fetchJson.bind(src);
    const t0 = DAY_MS;
    const t1 = DAY_MS + 3_600_000;
    const t2 = DAY_MS + 2 * 3_600_000;
    src.cacheScope = "multi-live-404-since-scope";
    src.fetchJson = async <T,>(url: string, sig?: AbortSignal): Promise<T> => {
      if (url.startsWith("/api/logs/")) {
        const parsed = new URL(url, "http://x");
        if (parsed.pathname === "/api/logs/live") {
          throw new Error("Not found. (404)");
        }
        seen.set(parsed.pathname, parsed.searchParams.get("since"));
        return { rows: [], next_cursor: null, truncated: false } as T;
      }
      return (await manifest(url, sig)) as T;
    };
    await Promise.all([
      readLogs(src, {
        kind: "cron_runs",
        from: new Date(t1).toISOString(),
        to: new Date(t2).toISOString(),
      }),
      readIngestLifecycle(src, {
        from: new Date(t0).toISOString(),
        to: new Date(t2).toISOString(),
      }),
    ]);
    expect(seen.get("/api/logs/cron_runs/live")).toBe(String(t1));
    expect(seen.get("/api/logs/ingest_files/live")).toBe(String(t0));
    clearOpsDecodedCache();
  });

  it("marks live reads truncated with page_limit instead of throwing when exceeding 50 pages", async () => {
    clearOpsDecodedCache();
    let singleCalls = 0;
    const singleSrc: OpsSource = {
      cacheScope: "page-limit-single",
      cachedKeys: async () => [],
      evict: async () => {},
      fetchFile: async () => new Uint8Array(),
      fetchJson: async (url: string) => {
        if (url.startsWith("/api/files")) {
          return { files: [], next_cursor: null, complete: true };
        }
        singleCalls += 1;
        return {
          rows: [{ event_id: `s-${singleCalls}`, timestamp: 1_700_000_000_000 }],
          next_cursor: `source-v1:p${singleCalls}`,
          truncated: false,
        };
      },
    } as unknown as OpsSource;
    const singleRes = await readLogs(singleSrc, "ingest_files", {
      from: "2023-11-14T22:13:20.000Z",
      to: "2023-11-14T23:13:20.000Z",
    });
    expect(singleCalls).toBe(50);
    expect(singleRes.liveTruncated).toBe(true);
    expect(singleRes.liveTruncationReasons).toContain("page_limit");
    expect(singleRes.rows).toHaveLength(50);

    clearOpsDecodedCache();
    let multiCalls = 0;
    const multiSrc: OpsSource = {
      cacheScope: "page-limit-multi",
      cachedKeys: async () => [],
      evict: async () => {},
      fetchFile: async () => new Uint8Array(),
      fetchJson: async (url: string) => {
        if (url.startsWith("/api/files")) {
          return { files: [], next_cursor: null, complete: true };
        }
        multiCalls += 1;
        return {
          rows_by_kind: {
            ingest_files: [{ event_id: `m-${multiCalls}`, timestamp: 1_700_000_000_000 }],
            cron_runs: [],
          },
          next_cursor: `source-multi-v1:p${multiCalls}`,
          truncated: false,
        };
      },
    } as unknown as OpsSource;
    const [r1, r2] = await Promise.all([
      readLogs(multiSrc, "ingest_files", {
        from: "2023-11-14T22:13:20.000Z",
        to: "2023-11-14T23:13:20.000Z",
      }),
      readLogs(multiSrc, "cron_runs", {
        from: "2023-11-14T22:13:20.000Z",
        to: "2023-11-14T23:13:20.000Z",
      }),
    ]);
    expect(multiCalls).toBe(50);
    expect(r1.liveTruncated).toBe(true);
    expect(r1.liveTruncationReasons).toContain("page_limit");
    expect(r2.liveTruncated).toBe(true);
    expect(r2.liveTruncationReasons).toContain("page_limit");
    clearOpsDecodedCache();
  });
});

describe("MissingCloudFileError handling", () => {
  const fromStr = "2023-11-14T22:00:00Z";
  const toStr = "2023-11-14T23:00:00Z";
  const fromMs = Date.parse(fromStr);
  const toMs = Date.parse(toStr);

  it("re-lists and succeeds when a file returns MissingCloudFileError", async () => {
    let manifestCalls = 0;
    let fileCalls = 0;
    const oldKey = "processed/ops/api_telemetry/old.parquet";
    const newKey = "processed/ops/api_telemetry/new.parquet";
    const src: OpsSource = {
      cacheScope: "test-scope-1",
      async fetchJson(url) {
        if (url.startsWith("/api/logs/")) return { rows: [], next_cursor: null, complete: true };
        manifestCalls++;
        return {
          files: [{ key: manifestCalls === 1 ? oldKey : newKey, start: fromStr, end: toStr, size: 100, rows: 2 }],
          complete: true
        };
      },
      async fetchFile(key) {
        fileCalls++;
        if (key === oldKey) throw new MissingCloudFileError(key);
        return { bytes: parquet([{ timestamp: fromMs + 1000, event_id: "a" }, { timestamp: fromMs + 2000, event_id: "b" }]), cached: false, cdn: "MISS" };
      },
      async cachedKeys() { return []; },
      async evict() {},
    };

    const result = await readLogs(src, "api_telemetry", { from: fromStr, to: toStr });
    expect(manifestCalls).toBe(2);
    expect(fileCalls).toBe(2);
    expect(result.rows).toHaveLength(2);
    expect(result.rows[0].event_id).toBe("b");
  });

  it("re-throws boundedly if MissingCloudFileError repeats", async () => {
    let fileCalls = 0;
    const oldKey = "processed/ops/api_telemetry/old.parquet";
    const src: OpsSource = {
      cacheScope: "test-scope-2",
      async fetchJson(url) {
        if (url.startsWith("/api/logs/")) return { rows: [], next_cursor: null, complete: true };
        return {
          files: [{ key: oldKey, start: fromStr, end: toStr, size: 100, rows: 2 }],
          complete: true
        };
      },
      async fetchFile(key) {
        fileCalls++;
        throw new MissingCloudFileError(key);
      },
      async cachedKeys() { return []; },
      async evict() {},
    };

    await expect(readLogs(src, "api_telemetry", { from: fromStr, to: toStr })).rejects.toThrow(MissingCloudFileError);
    expect(fileCalls).toBe(2);
  });

  it("propagates non-MissingCloudFileError errors immediately", async () => {
    let fileCalls = 0;
    const oldKey = "processed/ops/api_telemetry/old.parquet";
    const customError = new Error("custom network error");
    const src: OpsSource = {
      cacheScope: "test-scope-3",
      async fetchJson(url) {
        if (url.startsWith("/api/logs/")) return { rows: [], next_cursor: null, complete: true };
        return {
          files: [{ key: oldKey, start: fromStr, end: toStr, size: 100, rows: 2 }],
          complete: true
        };
      },
      async fetchFile(key) {
        fileCalls++;
        throw customError;
      },
      async cachedKeys() { return []; },
      async evict() {},
    };

    await expect(readLogs(src, "api_telemetry", { from: fromStr, to: toStr })).rejects.toThrowError(customError);
    expect(fileCalls).toBe(1);
  });
});

describe("fos_billing rollup reader", () => {
  type FullFosRow = FosUsageRow & { event_id: string; sample_key?: string };

  const fosParquet = (rows: FullFosRow[]) =>
    parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: rows.map((r) => new Date(r.timestamp)) },
        { name: "event_id", type: "STRING", data: rows.map((r) => r.event_id) },
        { name: "op", type: "STRING", data: rows.map((r) => r.op) },
        { name: "op_class", type: "STRING", data: rows.map((r) => r.op_class) },
        { name: "op_count", type: "DOUBLE", data: rows.map((r) => r.op_count) },
        { name: "dataset", type: "STRING", data: rows.map((r) => r.dataset) },
        { name: "caller", type: "STRING", data: rows.map((r) => r.caller) },
        { name: "cdn_cache", type: "STRING", data: rows.map((r) => r.cdn_cache) },
        { name: "bytes_in", type: "DOUBLE", data: rows.map((r) => r.bytes_in) },
        { name: "bytes_out", type: "DOUBLE", data: rows.map((r) => r.bytes_out) },
        { name: "bytes_deleted", type: "DOUBLE", data: rows.map((r) => r.bytes_deleted) },
        {
          name: "bytes_deleted_complete",
          type: "BOOLEAN",
          data: rows.map((r) =>
            r.bytes_deleted_complete === undefined ? null : r.bytes_deleted_complete,
          ),
        },
        { name: "est_cost_usd", type: "DOUBLE", data: rows.map((r) => r.est_cost_usd) },
        { name: "sample_key", type: "STRING", data: rows.map((r) => r.sample_key ?? null) },
      ],
      codec: "SNAPPY",
    });

  type BillingRowInput = {
    rec: "source" | "agg";
    day: number;
    name?: string | null;
    op?: string | null;
    op_class?: string | null;
    dataset?: string | null;
    caller?: string | null;
    cdn_cache?: string | null;
    c_ms?: number | null;
    d_ms?: number | null;
    created_at_ms?: number | null;
    n: number;
    bytes_in?: number | null;
    bytes_out?: number | null;
    bytes_deleted?: number | null;
    del_complete?: boolean | null;
    est_cost_usd?: number | null;
  };

  const billingParquet = (rows: BillingRowInput[]) =>
    parquetWriteBuffer({
      columnData: [
        { name: "rec", type: "STRING", data: rows.map((r) => r.rec) },
        { name: "day", type: "DOUBLE", data: rows.map((r) => r.day) },
        { name: "name", type: "STRING", data: rows.map((r) => r.name ?? null) },
        { name: "op", type: "STRING", data: rows.map((r) => r.op ?? null) },
        { name: "op_class", type: "STRING", data: rows.map((r) => r.op_class ?? null) },
        { name: "dataset", type: "STRING", data: rows.map((r) => r.dataset ?? null) },
        { name: "caller", type: "STRING", data: rows.map((r) => r.caller ?? null) },
        { name: "cdn_cache", type: "STRING", data: rows.map((r) => r.cdn_cache ?? null) },
        { name: "c_ms", type: "DOUBLE", data: rows.map((r) => r.c_ms ?? null) },
        { name: "d_ms", type: "DOUBLE", data: rows.map((r) => r.d_ms ?? null) },
        { name: "created_at_ms", type: "DOUBLE", data: rows.map((r) => r.created_at_ms ?? null) },
        { name: "n", type: "DOUBLE", data: rows.map((r) => r.n) },
        { name: "bytes_in", type: "DOUBLE", data: rows.map((r) => r.bytes_in ?? null) },
        { name: "bytes_out", type: "DOUBLE", data: rows.map((r) => r.bytes_out ?? null) },
        { name: "bytes_deleted", type: "DOUBLE", data: rows.map((r) => r.bytes_deleted ?? null) },
        { name: "del_complete", type: "BOOLEAN", data: rows.map((r) => r.del_complete ?? null) },
        { name: "est_cost_usd", type: "DOUBLE", data: rows.map((r) => r.est_cost_usd ?? null) },
      ],
      codec: "SNAPPY",
    });

  const dayPath = (ms: number) => {
    const iso = new Date(ms).toISOString();
    return `year=${iso.slice(0, 4)}/month=${iso.slice(5, 7)}/day=${iso.slice(8, 10)}/`;
  };
  const winFile = (ms: number, hour: number, tag: string, n: number) => {
    const min = Math.floor(ms / 60_000) + hour * 60;
    return `processed/ops/fos_usage/${dayPath(ms)}hour=${String(hour).padStart(2, "0")}/window=${min}-${min + 4}-${tag}-n${n}.parquet`;
  };
  const cmpFile = (ms: number, c: number, n: number, tagText?: string) => {
    const min = Math.floor(ms / 60_000);
    const suffix = tagText ? `-${tagText}` : "";
    return `processed/ops/fos_usage/${dayPath(ms)}compact=${min}-${min + 1439}-c${c}-n${n}${suffix}.parquet`;
  };
  const billingFile = (firstDayMs: number, lastDayMs: number, hash: string, n: number) => {
    const firstMin = Math.floor(firstDayMs / 60_000);
    const lastEndMin = Math.floor(lastDayMs / 60_000) + 1439;
    return `processed/ops/fos_billing/${dayPath(lastDayMs)}hour=23/window=${firstMin}-${lastEndMin}-billing${hash}-n${n}.parquet`;
  };
  const manifestItem = (key: string, startMs: number, endMs: number, size: number, rows: number): ManifestFile => ({
    key,
    start: new Date(startMs).toISOString(),
    end: new Date(endMs).toISOString(),
    size,
    rows,
  });

  function makeBillingSource(opts: {
    files: Record<string, ArrayBuffer>;
    usageManifest: ManifestFile[];
    billingManifest?: ManifestFile[];
    billingError?: Error;
    liveRows?: Record<string, unknown>[];
  }) {
    const log = {
      datasets: [] as string[],
      files: [] as string[],
    };
    const src: OpsSource = {
      async fetchJson(url) {
        if (url.startsWith("/api/logs/")) {
          return { rows: opts.liveRows ?? [], next_cursor: null, truncated: false } as never;
        }
        const params = new URL(url, "http://x").searchParams;
        const dataset = params.get("dataset") ?? "";
        log.datasets.push(dataset);
        if (dataset === "ops:fos_billing") {
          if (opts.billingError) throw opts.billingError;
          return { files: opts.billingManifest ?? [], complete: true } as never;
        }
        return { files: opts.usageManifest, complete: true } as never;
      },
      async fetchFile(key) {
        log.files.push(key);
        const bytes = opts.files[key];
        if (!bytes) throw new MissingCloudFileError(key);
        return { bytes, cached: false, cdn: "MISS" };
      },
      async cachedKeys() {
        return [];
      },
      async evict() {},
    };
    return { src, log };
  }

  it("reads 30d useFosBilling across cross-month parts and matches raw summarizeUsage and bucketUsage(day)", async () => {
    const dBoundaryStart = Date.parse("2026-10-25T00:00:00Z");
    const dOct30 = Date.parse("2026-10-30T00:00:00Z");
    const dOct31 = Date.parse("2026-10-31T00:00:00Z");
    const dNov01 = Date.parse("2026-11-01T00:00:00Z");
    const dNov20 = Date.parse("2026-11-20T00:00:00Z");
    const dOpen = Date.parse("2026-11-24T00:00:00Z");
    const fromMs = dBoundaryStart + 12 * 3_600_000;
    const toMs = dOpen + 6 * 3_600_000;
    const fromIso = new Date(fromMs).toISOString();
    const toIso = new Date(toMs).toISOString();

    const startBoundaryKey = winFile(dBoundaryStart, 13, "bs01", 1);
    const oct30Win = winFile(dOct30, 2, "o30a", 2);
    const oct31WinA = winFile(dOct31, 1, "o31a", 1);
    const oct31Compact = cmpFile(
      dOct31,
      1,
      1,
      compactTag(oct31WinA.slice(oct31WinA.lastIndexOf("/") + 1), false),
    );
    const nov01Win = winFile(dNov01, 4, "n01a", 2);
    const nov20Win = winFile(dNov20, 9, "n20a", 1);
    const openWin = winFile(dOpen, 1, "op01", 1);
    const octPart = billingFile(Date.parse("2026-10-01T00:00:00Z"), dOct31, "00000000000000aa", 6);
    const novPart = billingFile(dNov01, Date.parse("2026-11-25T00:00:00Z"), "00000000000000bb", 5);

    const startRow: FullFosRow = {
      timestamp: dBoundaryStart + 13 * 3_600_000, event_id: "start-1", op: "GET", op_class: "B",
      op_count: 4, dataset: "pq_request", caller: "api:file", cdn_cache: "MISS",
      bytes_in: 0, bytes_out: 400, bytes_deleted: 0, est_cost_usd: 0.004,
    };
    const oct30Rows: FullFosRow[] = [
      {
        timestamp: dOct30 + 2 * 3_600_000, event_id: "o30-1", op: "PUT", op_class: "A",
        op_count: 2, dataset: "pq_request", caller: "worker:ingest", cdn_cache: "DIRECT",
        bytes_in: 1000, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.01,
      },
      {
        timestamp: dOct30 + 3 * 3_600_000, event_id: "o30-2", op: "DELETE_OBJECTS", op_class: "A",
        op_count: 1, dataset: "raw_request", caller: "cron:raw_delete", cdn_cache: "DIRECT",
        bytes_in: 0, bytes_out: 0, bytes_deleted: 250, bytes_deleted_complete: false, est_cost_usd: 0.005,
      },
    ];
    const oct31Row: FullFosRow = {
      timestamp: dOct31 + 1 * 3_600_000, event_id: "o31-1", op: "DELETE", op_class: "A",
      op_count: 3, dataset: "pq_ops", caller: "cron:retention", cdn_cache: "DIRECT",
      bytes_in: 0, bytes_out: 0, bytes_deleted: 600, bytes_deleted_complete: true,
      sample_key: "processed/ops/year=2026/month=10/day=01/hour=05/x.parquet",
      est_cost_usd: 0.015,
    };
    const nov01Rows: FullFosRow[] = [
      {
        timestamp: dNov01 + 4 * 3_600_000, event_id: "n01-1", op: "GET", op_class: "CDN_HIT",
        op_count: 5, dataset: "pq_request", caller: "api:file", cdn_cache: "HIT",
        bytes_in: 0, bytes_out: 5000, bytes_deleted: 0, est_cost_usd: 0,
      },
      {
        timestamp: dNov01 + 5 * 3_600_000, event_id: "n01-2", op: "PUT", op_class: "A",
        op_count: 1, dataset: "pq_request", caller: "worker:ingest", cdn_cache: "DIRECT",
        bytes_in: 700, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.002,
      },
    ];
    const nov20Row: FullFosRow = {
      timestamp: dNov20 + 9 * 3_600_000, event_id: "n20-1", op: "GET", op_class: "B",
      op_count: 8, dataset: "pq_request", caller: "api:file", cdn_cache: "MISS",
      bytes_in: 0, bytes_out: 800, bytes_deleted: 0, est_cost_usd: 0.008,
    };
    const openRow: FullFosRow = {
      timestamp: dOpen + 1 * 3_600_000, event_id: "op-1", op: "PUT", op_class: "A",
      op_count: 1, dataset: "pq_ops", caller: "cron:log_flush", cdn_cache: "DIRECT",
      bytes_in: 120, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.001,
    };

    const files: Record<string, ArrayBuffer> = {
      [startBoundaryKey]: fosParquet([startRow]),
      [oct30Win]: fosParquet(oct30Rows),
      [oct31WinA]: fosParquet([oct31Row]),
      [oct31Compact]: fosParquet([oct31Row]),
      [nov01Win]: fosParquet(nov01Rows),
      [nov20Win]: fosParquet([nov20Row]),
      [openWin]: fosParquet([openRow]),
      [octPart]: billingParquet([
        { rec: "source", day: dOct30 / 86_400_000, name: oct30Win, n: 2, c_ms: oct30Rows[0].timestamp, d_ms: oct30Rows[1].timestamp },
        { rec: "agg", day: dOct30 / 86_400_000, op: "PUT", op_class: "A", dataset: "pq_request", caller: "worker:ingest", cdn_cache: "DIRECT", c_ms: oct30Rows[0].timestamp, d_ms: oct30Rows[0].timestamp, n: 2, bytes_in: 1000, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.01 },
        { rec: "agg", day: dOct30 / 86_400_000, op: "DELETE_OBJECTS", op_class: "A", dataset: "raw_request", caller: "cron:raw_delete", cdn_cache: "DIRECT", c_ms: oct30Rows[1].timestamp, d_ms: oct30Rows[1].timestamp, n: 1, bytes_in: 0, bytes_out: 0, bytes_deleted: 250, del_complete: false, est_cost_usd: 0.005 },
        { rec: "source", day: dOct31 / 86_400_000, name: oct31Compact, n: 1, c_ms: oct31Row.timestamp, d_ms: oct31Row.timestamp },
        { rec: "agg", day: dOct31 / 86_400_000, op: "DELETE", op_class: "A", dataset: "pq_ops", caller: "cron:retention", cdn_cache: "DIRECT", c_ms: oct31Row.timestamp, d_ms: oct31Row.timestamp, created_at_ms: Date.parse("2026-10-01T05:00:00Z"), n: 3, bytes_in: 0, bytes_out: 0, bytes_deleted: 600, del_complete: true, est_cost_usd: 0.015 },
      ]),
      [novPart]: billingParquet([
        { rec: "source", day: dNov01 / 86_400_000, name: nov01Win, n: 2, c_ms: nov01Rows[0].timestamp, d_ms: nov01Rows[1].timestamp },
        { rec: "agg", day: dNov01 / 86_400_000, op: "GET", op_class: "CDN_HIT", dataset: "pq_request", caller: "api:file", cdn_cache: "HIT", c_ms: nov01Rows[0].timestamp, d_ms: nov01Rows[0].timestamp, n: 5, bytes_in: 0, bytes_out: 5000, bytes_deleted: 0, est_cost_usd: 0 },
        { rec: "agg", day: dNov01 / 86_400_000, op: "PUT", op_class: "A", dataset: "pq_request", caller: "worker:ingest", cdn_cache: "DIRECT", c_ms: nov01Rows[1].timestamp, d_ms: nov01Rows[1].timestamp, n: 1, bytes_in: 700, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.002 },
        { rec: "source", day: dNov20 / 86_400_000, name: nov20Win, n: 1, c_ms: nov20Row.timestamp, d_ms: nov20Row.timestamp },
        { rec: "agg", day: dNov20 / 86_400_000, op: "GET", op_class: "B", dataset: "pq_request", caller: "api:file", cdn_cache: "MISS", c_ms: nov20Row.timestamp, d_ms: nov20Row.timestamp, n: 8, bytes_in: 0, bytes_out: 800, bytes_deleted: 0, est_cost_usd: 0.008 },
      ]),
    };

    const usageManifest = [
      manifestItem(startBoundaryKey, dBoundaryStart, dBoundaryStart + 86_400_000, files[startBoundaryKey].byteLength, 1),
      manifestItem(oct30Win, dOct30, dOct30 + 86_400_000, files[oct30Win].byteLength, 2),
      manifestItem(oct31WinA, dOct31, dOct31 + 86_400_000, files[oct31WinA].byteLength, 1),
      manifestItem(oct31Compact, dOct31, dOct31 + 86_400_000, files[oct31Compact].byteLength, 1),
      manifestItem(nov01Win, dNov01, dNov01 + 86_400_000, files[nov01Win].byteLength, 2),
      manifestItem(nov20Win, dNov20, dNov20 + 86_400_000, files[nov20Win].byteLength, 1),
      manifestItem(openWin, dOpen, dOpen + 86_400_000, files[openWin].byteLength, 1),
    ];
    const billingManifest = [
      manifestItem(octPart, Date.parse("2026-10-01T00:00:00Z"), dNov01, files[octPart].byteLength, 5),
      manifestItem(novPart, dNov01, Date.parse("2026-11-26T00:00:00Z"), files[novPart].byteLength, 4),
    ];

    const rawRun = makeBillingSource({ files, usageManifest, billingManifest });
    const rawRes = await readLogs(rawRun.src, "fos_usage", { from: fromIso, to: toIso });
    expect(rawRun.log.datasets).not.toContain("ops:fos_billing");
    expect(rawRun.log.files).not.toContain(octPart);
    expect(rawRun.log.files).not.toContain(novPart);

    const rolledRun = makeBillingSource({ files, usageManifest, billingManifest });
    const rolledRes = await readLogs(rolledRun.src, "fos_usage", { from: fromIso, to: toIso }, { useFosBilling: true });
    expect(rolledRun.log.datasets).toContain("ops:fos_billing");
    expect(rolledRun.log.files.sort()).toEqual([octPart, novPart, startBoundaryKey, openWin].sort());
    expect(rolledRun.log.files).not.toContain(oct31WinA);
    expect(rolledRun.log.files).not.toContain(oct31Compact);

    const toUsageInput = (rows: Record<string, unknown>[]) => ({
      now: toMs,
      days: 30,
      settings: DEFAULT_SETTINGS,
      rows: {
        fos_usage: rows as unknown as FosUsageRow[],
        api_telemetry: [],
        cron_runs: [],
        cron_ticks: [],
      },
      counters: { kv_ops: null, cache_replaces: null, purges: null },
    });
    const rawSummary = summarizeUsage(toUsageInput(rawRes.rows));
    const rolledSummary = summarizeUsage(toUsageInput(rolledRes.rows));
    expect(rolledSummary.totals).toEqual(rawSummary.totals);
    expect(rolledSummary.byDay).toEqual(rawSummary.byDay);
    expect(rolledSummary.byCaller).toEqual(rawSummary.byCaller);
    expect(rolledSummary.bytesWritten).toBe(rawSummary.bytesWritten);
    expect(rolledSummary.bytesRead).toBe(rawSummary.bytesRead);
    expect(rolledSummary.cdnBytes).toBe(rawSummary.cdnBytes);
    expect(rolledSummary.cdnRequests).toBe(rawSummary.cdnRequests);
    expect(rolledSummary.storage.datasets).toEqual(rawSummary.storage.datasets);

    const rawBuckets = bucketUsage(toUsageInput(rawRes.rows).rows, { from: fromMs, to: toMs, by: "day" });
    const rolledBuckets = bucketUsage(toUsageInput(rolledRes.rows).rows, { from: fromMs, to: toMs, by: "day" });
    expect(rolledBuckets).toEqual(rawBuckets);
  });

  it("falls back only for a mismatched day and sums extra late files without double-counting", async () => {
    const d1 = Date.parse("2026-11-01T00:00:00Z");
    const d2 = Date.parse("2026-11-02T00:00:00Z");
    const d3 = Date.parse("2026-11-03T00:00:00Z");
    const fromMs = d1 - 86_400_000;
    const toMs = d3 + 86_400_000;

    const d1Win = winFile(d1, 1, "d1a", 1);
    const d1Late = winFile(d1, 2, "d1b", 1);
    const d2Win = winFile(d2, 1, "d2a", 1);
    const d2Missing = winFile(d2, 2, "d2miss", 1);
    const d3Compact = cmpFile(d3, 1, 2);
    const part = billingFile(d1, d3, "00000000000000cc", 8);

    const d1Row: FullFosRow = {
      timestamp: d1 + 3_600_000, event_id: "", op: "PUT", op_class: "A",
      op_count: 1, dataset: "pq_request", caller: "worker:ingest", cdn_cache: "DIRECT",
      bytes_in: 100, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.001,
    };
    const d1LateRow: FullFosRow = {
      timestamp: d1 + 2 * 3_600_000, event_id: "", op: "PUT", op_class: "A",
      op_count: 3, dataset: "pq_request", caller: "worker:ingest", cdn_cache: "DIRECT",
      bytes_in: 300, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.003,
    };
    const d2Row: FullFosRow = {
      timestamp: d2 + 3_600_000, event_id: "d2-1", op: "GET", op_class: "B",
      op_count: 2, dataset: "pq_request", caller: "api:file", cdn_cache: "MISS",
      bytes_in: 0, bytes_out: 200, bytes_deleted: 0, est_cost_usd: 0.002,
    };
    const d3Rows: FullFosRow[] = [
      {
        timestamp: d3 + 1000, event_id: "d3-1", op: "GET", op_class: "B",
        op_count: 1, dataset: "pq_request", caller: "api:file", cdn_cache: "MISS",
        bytes_in: 0, bytes_out: 50, bytes_deleted: 0, est_cost_usd: 0.001,
      },
      {
        timestamp: d3 + 2000, event_id: "d3-2", op: "GET", op_class: "B",
        op_count: 4, dataset: "pq_request", caller: "api:file", cdn_cache: "MISS",
        bytes_in: 0, bytes_out: 150, bytes_deleted: 0, est_cost_usd: 0.004,
      },
    ];

    const files: Record<string, ArrayBuffer> = {
      [d1Win]: fosParquet([d1Row]),
      [d1Late]: fosParquet([d1LateRow]),
      [d2Win]: fosParquet([d2Row]),
      [d3Compact]: fosParquet(d3Rows),
      [part]: billingParquet([
        // d1: matches d1Win, does not include d1Late -> d1Late stays raw and sums cleanly
        { rec: "source", day: d1 / 86_400_000, name: d1Win, n: 1, c_ms: d1Row.timestamp, d_ms: d1Row.timestamp },
        { rec: "agg", day: d1 / 86_400_000, op: "PUT", op_class: "A", dataset: "pq_request", caller: "worker:ingest", cdn_cache: "DIRECT", c_ms: d1Row.timestamp, d_ms: d1Row.timestamp, n: 1, bytes_in: 100, bytes_out: 0, bytes_deleted: 0, est_cost_usd: 0.001 },
        // d2: names a missing source -> falls back ONLY d2 to raw
        { rec: "source", day: d2 / 86_400_000, name: d2Win, n: 1, c_ms: d2Row.timestamp, d_ms: d2Row.timestamp },
        { rec: "source", day: d2 / 86_400_000, name: d2Missing, n: 1, c_ms: d2Row.timestamp, d_ms: d2Row.timestamp },
        { rec: "agg", day: d2 / 86_400_000, op: "GET", op_class: "B", dataset: "pq_request", caller: "api:file", cdn_cache: "MISS", c_ms: d2Row.timestamp, d_ms: d2Row.timestamp, n: 99, bytes_in: 0, bytes_out: 9999, bytes_deleted: 0, est_cost_usd: 9.99 },
        // d3: compact row count mismatch (part says 5, compact key says 2) -> falls back ONLY d3
        { rec: "source", day: d3 / 86_400_000, name: d3Compact, n: 5, c_ms: d3Rows[0].timestamp, d_ms: d3Rows[1].timestamp },
        { rec: "agg", day: d3 / 86_400_000, op: "GET", op_class: "B", dataset: "pq_request", caller: "api:file", cdn_cache: "MISS", c_ms: d3Rows[0].timestamp, d_ms: d3Rows[1].timestamp, n: 88, bytes_in: 0, bytes_out: 8888, bytes_deleted: 0, est_cost_usd: 8.88 },
      ]),
    };

    const { src, log } = makeBillingSource({
      files,
      usageManifest: [
        manifestItem(d1Win, d1, d1 + 86_400_000, files[d1Win].byteLength, 1),
        manifestItem(d1Late, d1, d1 + 86_400_000, files[d1Late].byteLength, 1),
        manifestItem(d2Win, d2, d2 + 86_400_000, files[d2Win].byteLength, 1),
        manifestItem(d3Compact, d3, d3 + 86_400_000, files[d3Compact].byteLength, 2),
      ],
      billingManifest: [
        manifestItem(part, d1, d3 + 86_400_000, files[part].byteLength, 7),
      ],
    });

    const result = await readLogs(
      src,
      "fos_usage",
      { from: new Date(fromMs).toISOString(), to: new Date(toMs).toISOString() },
      { useFosBilling: true },
    );

    expect(log.files.sort()).toEqual([part, d1Late, d2Win, d3Compact].sort());
    expect(log.files).not.toContain(d1Win);
    const totalOps = result.rows.reduce((sum, r) => sum + Number(r.op_count), 0);
    const totalBytesIn = result.rows.reduce((sum, r) => sum + Number(r.bytes_in), 0);
    const totalBytesOut = result.rows.reduce((sum, r) => sum + Number(r.bytes_out), 0);
    // Synthetic agg (d1Win, op_count=1) bypasses event_id dedupe with d1Late (event_id="", op_count=3)
    expect(totalOps).toBe(1 + 3 + 2 + 1 + 4);
    expect(totalBytesIn).toBe(400);
    expect(totalBytesOut).toBe(400);
  });

  it("ignores ops:fos_billing for <= 2d ranges and gracefully falls back on empty, 404, or missing part", async () => {
    const d1 = Date.parse("2026-11-01T00:00:00Z");
    const win = winFile(d1, 1, "s001", 1);
    const part = billingFile(d1, d1, "00000000000000dd", 2);
    const sampleRow: FullFosRow = {
      timestamp: d1 + 3_600_000, event_id: "e1", op: "GET", op_class: "B",
      op_count: 1, dataset: "pq_request", caller: "api:file", cdn_cache: "MISS",
      bytes_in: 0, bytes_out: 10, bytes_deleted: 0, est_cost_usd: 0.001,
    };
    const files: Record<string, ArrayBuffer> = { [win]: fosParquet([sampleRow]) };
    const usageManifest = [manifestItem(win, d1, d1 + 86_400_000, files[win].byteLength, 1)];

    // <= 2d never requests ops:fos_billing
    const shortRun = makeBillingSource({ files, usageManifest, billingManifest: [] });
    await readLogs(
      shortRun.src,
      "fos_usage",
      { from: new Date(d1).toISOString(), to: new Date(d1 + 2 * 86_400_000).toISOString() },
      { useFosBilling: true },
    );
    expect(shortRun.log.datasets).not.toContain("ops:fos_billing");

    // 404 manifest error falls back to raw
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const errRun = makeBillingSource({
        files,
        usageManifest,
        billingError: new Error("Not found (404)"),
      });
      const errRes = await readLogs(
        errRun.src,
        "fos_usage",
        { from: new Date(d1 - 86_400_000).toISOString(), to: new Date(d1 + 2 * 86_400_000).toISOString() },
        { useFosBilling: true },
      );
      expect(errRun.log.files).toEqual([win]);
      expect(errRes.rows).toHaveLength(1);

      // Missing fos_billing part file falls back to raw without failing
      const missingPartRun = makeBillingSource({
        files,
        usageManifest,
        billingManifest: [manifestItem(part, d1, d1 + 86_400_000, 128, 2)],
      });
      const missingPartRes = await readLogs(
        missingPartRun.src,
        "fos_usage",
        { from: new Date(d1 - 86_400_000).toISOString(), to: new Date(d1 + 2 * 86_400_000).toISOString() },
        { useFosBilling: true },
      );
      expect(missingPartRun.log.files).toEqual([part, win]);
      expect(missingPartRes.rows).toHaveLength(1);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("uses ops:fos_billing in readFosDeletions preserving tri-state bytes_deleted_complete and created_at", async () => {
    const d1 = Date.parse("2026-11-01T00:00:00Z");
    const d2 = Date.parse("2026-11-02T00:00:00Z");
    const d1Win = winFile(d1, 2, "del1", 2);
    const d2Win = winFile(d2, 2, "del2", 1);
    const part = billingFile(d1, d2, "00000000000000ee", 5);
    const retentionCreatedMs = Date.parse("2026-10-01T04:00:00Z");
    const directTs = d1 + 2 * 3_600_000 + 5000;

    const files: Record<string, ArrayBuffer> = {
      [d2Win]: fosParquet([
        {
          timestamp: d2 + 2 * 3_600_000, event_id: "d2-del", op: "DELETE_OBJECTS", op_class: "A",
          op_count: 1, dataset: "raw_request", caller: "cron:raw_delete", cdn_cache: "DIRECT",
          bytes_in: 0, bytes_out: 0, bytes_deleted: 300, bytes_deleted_complete: true, est_cost_usd: 0.001,
        },
      ]),
      [part]: billingParquet([
        { rec: "source", day: d1 / 86_400_000, name: d1Win, n: 2, c_ms: d1 + 1000, d_ms: directTs },
        { rec: "agg", day: d1 / 86_400_000, op: "DELETE_OBJECTS", op_class: "A", dataset: "raw_request", caller: "cron:raw_delete", cdn_cache: "DIRECT", c_ms: directTs, d_ms: directTs, n: 1, bytes_in: 0, bytes_out: 0, bytes_deleted: 400, del_complete: false, est_cost_usd: 0.001 },
        { rec: "agg", day: d1 / 86_400_000, op: "DELETE", op_class: "A", dataset: "pq_ops", caller: "cron:retention", cdn_cache: "DIRECT", c_ms: d1 + 1000, d_ms: d1 + 2000, created_at_ms: retentionCreatedMs, n: 1, bytes_in: 0, bytes_out: 0, bytes_deleted: 800, del_complete: true, est_cost_usd: 0.002 },
        // Mismatched source for d2 -> falls back only d2
        { rec: "source", day: d2 / 86_400_000, name: `${d2Win}.stale`, n: 1, c_ms: d2, d_ms: d2 },
        { rec: "agg", day: d2 / 86_400_000, op: "DELETE", op_class: "A", dataset: "raw_request", caller: "cron:raw_delete", cdn_cache: "DIRECT", c_ms: d2, d_ms: d2, n: 1, bytes_in: 0, bytes_out: 0, bytes_deleted: 99999, del_complete: false, est_cost_usd: 1 },
      ]),
    };

    const { src, log } = makeBillingSource({
      files,
      usageManifest: [
        manifestItem(d1Win, d1, d1 + 86_400_000, 100, 2),
        manifestItem(d2Win, d2, d2 + 86_400_000, files[d2Win].byteLength, 1),
      ],
      billingManifest: [
        manifestItem(part, d1, d2 + 86_400_000, files[part].byteLength, 5),
      ],
    });

    const result = await readFosDeletions(src, {
      from: new Date(d1).toISOString(),
      to: new Date(d2 + 86_400_000).toISOString(),
    });
    expect(log.files.sort()).toEqual([part, d2Win].sort());
    expect(log.files).not.toContain(d1Win);
    expect(result.rows).toEqual([
      {
        timestamp: directTs,
        op: "DELETE_OBJECTS",
        dataset: "raw_request",
        caller: "cron:raw_delete",
        bytes_deleted: 400,
        bytes_deleted_complete: false,
      },
      {
        timestamp: d1,
        op: "DELETE",
        dataset: "pq_ops",
        caller: "cron:retention",
        bytes_deleted: 800,
        bytes_deleted_complete: true,
        created_at: retentionCreatedMs,
      },
      {
        timestamp: d2 + 2 * 3_600_000,
        op: "DELETE_OBJECTS",
        dataset: "raw_request",
        caller: "cron:raw_delete",
        bytes_deleted: 300,
        bytes_deleted_complete: true,
      },
    ]);
  });

  it("isolates useFosBilling cache entries from default readLogs in client.ts", async () => {
    const jobs: Array<{ id: number; options?: { kind: string; from: string; to: string; useFosBilling?: boolean } }> = [];
    class FakeWorker {
      onmessage: ((event: MessageEvent) => void) | null = null;
      onerror: ((event: { message: string }) => void) | null = null;
      postMessage(msg: { id: number; type?: string; options?: { kind: string; from: string; to: string; useFosBilling?: boolean } }) {
        if (msg.type === "cancel") return;
        jobs.push(msg);
        queueMicrotask(() => {
          this.onmessage?.({
            data: { id: msg.id, type: "result", result: { kind: "fos_usage", rows: [], liveTruncated: false } },
          } as MessageEvent);
        });
      }
      terminate() {}
    }
    vi.stubGlobal("Worker", FakeWorker);
    try {
      const client = await import("./client");
      client.resetOpsLogsClient();
      const range30d = { from: "2026-10-25T00:00:00.000Z", to: "2026-11-24T00:00:00.000Z" };
      const range1d = { from: "2026-11-23T00:00:00.000Z", to: "2026-11-24T00:00:00.000Z" };
      const identity = { user: "u1", role: "admin" };

      await client.readLogs("fos_usage", range30d, { ...identity, useFosBilling: true });
      await client.readLogs("fos_usage", range1d, { ...identity, useFosBilling: true });
      await client.readLogs("fos_usage", range30d, identity);

      expect(jobs).toHaveLength(3);
      expect(jobs[0].options?.useFosBilling).toBe(true);
      expect(jobs[1].options?.useFosBilling).toBeUndefined();
      expect(jobs[2].options?.useFosBilling).toBeUndefined();
      client.resetOpsLogsClient();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("caches Parquet footers in readSharedParquetFooter per cacheScope and etag and invalidates on etag change", async () => {
    clearOpsDecodedCache();
    resetSharedFooterCache();
    const rowCount = 24_000;
    const baseTs = DAY_MS + 10 * 3_600_000;
    const bigParquet = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: rowCount }, (_, i) => new Date(baseTs + i * 1000)) },
        { name: "event_id", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `evt-${i}-${(i * 9973).toString(16)}-${(i * 2654435761).toString(16)}`) },
        { name: "raw_key", type: "STRING", data: Array.from({ length: rowCount }, (_, i) => `raw/f-${i % 20}.log.gz`) },
        { name: "raw_size", type: "INT64", data: Array.from({ length: rowCount }, (_, i) => BigInt(1024 + (i % 10))) },
      ],
      codec: "SNAPPY",
    });
    expect(bigParquet.byteLength).toBeGreaterThan(OPS_PROJECTED_MIN_BYTES);

    const key = "processed/ops/ingest_files/year=2026/month=10/day=29/compact=200-300-c2-n24000.parquet";
    const makeSrc = (etag: string, rangeCalls: Array<{ start: number; end: number }>) => {
      const { src } = source({
        live: noLive,
        manifest: [
          {
            files: [
              {
                key,
                start: "2026-10-29T10:00:00Z",
                end: "2026-10-29T11:00:00Z",
                size: bigParquet.byteLength,
                rows: rowCount,
                etag,
              },
            ],
            next_cursor: null,
          },
        ],
        files: { [key]: bigParquet },
      });
      src.cacheScope = "ops-shared-footer-scope";
      src.fetchRange = async (_file, start, end) => {
        rangeCalls.push({ start, end });
        return { bytes: bigParquet.slice(start, end), cached: false, cdn: "HIT" };
      };
      return src;
    };

    try {
      const calls1: Array<{ start: number; end: number }> = [];
      const r1 = await readLogs(makeSrc('"etag-v1"', calls1), {
        kind: "ingest_files",
        ...range,
        columns: ["timestamp", "event_id", "raw_key"],
        dedupe: false,
        sort: false,
      });
      expect(r1.rows).toHaveLength(rowCount);
      expect(calls1.length).toBeGreaterThan(0);
      const tailProbe = calls1[0];
      expect(tailProbe.end).toBe(bigParquet.byteLength);

      // Clear decoded row cache only: shared footer LRU must satisfy the tail without re-probing.
      clearOpsDecodedCache();
      clearOpsManifestCache();
      const calls2: Array<{ start: number; end: number }> = [];
      const r2 = await readLogs(makeSrc('"etag-v1"', calls2), {
        kind: "ingest_files",
        ...range,
        columns: ["timestamp", "event_id", "raw_key"],
        dedupe: false,
        sort: false,
      });
      expect(r2.rows).toHaveLength(rowCount);
      expect(calls2.some((c) => c.start === tailProbe.start && c.end === tailProbe.end)).toBe(false);

      // Mutating etag must miss the shared footer LRU and re-probe the tail.
      clearOpsDecodedCache();
      clearOpsManifestCache();
      const calls3: Array<{ start: number; end: number }> = [];
      const r3 = await readLogs(makeSrc('"etag-v2"', calls3), {
        kind: "ingest_files",
        ...range,
        columns: ["timestamp", "event_id", "raw_key"],
        dedupe: false,
        sort: false,
      });
      expect(r3.rows).toHaveLength(rowCount);
      expect(calls3.some((c) => c.start === tailProbe.start && c.end === tailProbe.end)).toBe(true);
    } finally {
      resetSharedFooterCache();
      clearOpsDecodedCache();
      clearOpsManifestCache();
    }
  });
});
