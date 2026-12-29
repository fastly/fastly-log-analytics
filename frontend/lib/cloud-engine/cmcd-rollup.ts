import { parquetMetadata } from "hyparquet";
import type { CmcdQueryParams } from "./cmcd";
import { classifySessionDurationBucket, CMCD_SESSION_DURATION_BUCKETS, emptyCmcdAggregates, padCmcdTimeseries } from "./cmcd";
import type { FileSource } from "./dashboard/engine";
import { Histogram } from "./dashboard/histogram";
import { MissingCloudFileError } from "./dashboard/file-errors";
import { Hll } from "./dashboard/hll";
import { mergeHistogramBytes, mergeHllBytes } from "./rollup-merge";
import { filesOverlapping, fetchManifest, type ManifestFile } from "./dashboard/manifest";
import {
  mergeTimeIntervals,
  recordInterval,
  type RollupBundleKind,
  type RollupRejectedReason,
  type RollupTelemetry,
  type TimeInterval,
} from "./dashboard/rollup-query";
import { catalogReadIdentity, hasLegacyUncatalogedFiles } from "./dashboard/catalog-manifest";
import { readColumns } from "./dashboard/parquet";
import { projectedReader, wholeFileIdentity } from "./dashboard/projected-read";
import { canonicalSampleProb } from "./dashboard/sampling";
import type { SummaryProjectionSource } from "./dashboard/summary-projection";
import { mapLimit } from "./dashboard/sources";
import { parseEpochMs, roundTo } from "./engine-utils";
import { fetchLanes, rawLaneForBytes } from "./fetch-lanes";
import { hasFilterValues, singleLowCardFilter, type CmcdAggregateSection } from "./rollup-sections";
export { getCmcdResidualSections, isCmcdPartial, type CmcdAggregateSection } from "./rollup-sections";
import { formatAsnDisplayLabel, loadAsnNames } from "./asn-names";
import { sourceFieldsFromMarker } from "./source-coverage";

const CMCD_FETCH_CONCURRENCY = 16;
const CMCD_RESIDUAL_READ_CONCURRENCY = 4;
const CMCD_ROLLUP_BUCKET_MS = 300_000;
const DAY_MS = 86_400_000;
const MAX_CMCD_LIST_PAGES = 64;
const MAX_DECODED_CMCD_FILES = 256;
/**
 * Cap per-window cmcd_summary files and total unbundled window bytes before falling back to raw
 * Parquet. Hour and day bundles do not count: each stands for a whole hour or day of windows, so
 * 24h of bundles plus open/boundary windows stays on summaries instead of ~160 MB of raw compacts.
 */
export const MAX_CMCD_ROLLUP_FILES = 2048;
export const MAX_CMCD_WINDOW_BYTES = 32 * 1024 * 1024;

export type CmcdRollupSource = Pick<FileSource, "fetchJson" | "fetchFile"> &
  Partial<Pick<SummaryProjectionSource, "cacheScope" | "hasFile" | "fetchRange" | "readDerivedFile" | "writeDerivedFile">> & {
    onRollupTelemetry?: (telemetry: RollupTelemetry) => void;
  };

const cmcdPerfNow = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
const roundCmcdMs = (ms: number) => Math.max(0, Math.round(ms * 10) / 10);

function cmcdBundleKind(file: ManifestFile): RollupBundleKind {
  if (file.kind === "day" || file.key.includes("/day_bundle=")) return "day";
  if (file.key.includes("/open_bundle=")) return "open";
  if (file.kind === "hour" || file.key.includes("/hour_bundle=")) return "hour";
  return "summary";
}

const sumCmcdIntervalsMs = (intervals: readonly TimeInterval[]) => {
  if (!intervals.length) return 0;
  let total = 0;
  for (const iv of mergeTimeIntervals(intervals)) total += iv.endMs - iv.startMs;
  return total;
};

type CmcdTelemetryState = {
  planMs: number;
  cacheIntervals: TimeInterval[];
  fetchIntervals: TimeInterval[];
  decodeMs: number;
  mergeMs: number;
  replanCount: number;
  rejectedCount: number;
  rejectedReason: RollupRejectedReason | null;
  rejectedCounts: Partial<Record<RollupRejectedReason, number>>;
  rejectedKinds: Partial<Record<RollupBundleKind, number>>;
};

function createCmcdTelemetry(): CmcdTelemetryState {
  return {
    planMs: 0,
    cacheIntervals: [],
    fetchIntervals: [],
    decodeMs: 0,
    mergeMs: 0,
    replanCount: 0,
    rejectedCount: 0,
    rejectedReason: null,
    rejectedCounts: {},
    rejectedKinds: {},
  };
}

function noteCmcdRejection(
  telemetry: CmcdTelemetryState | undefined,
  reason: RollupRejectedReason,
  kind: RollupBundleKind,
): void {
  if (!telemetry) return;
  telemetry.rejectedCount += 1;
  telemetry.rejectedReason ??= reason;
  telemetry.rejectedCounts[reason] = (telemetry.rejectedCounts[reason] ?? 0) + 1;
  telemetry.rejectedKinds[kind] = (telemetry.rejectedKinds[kind] ?? 0) + 1;
}

function emitCmcdTelemetry(source: CmcdRollupSource, telemetry: CmcdTelemetryState): void {
  if (!source.onRollupTelemetry) return;
  const hasCounts = Object.keys(telemetry.rejectedCounts).length > 0;
  const hasKinds = Object.keys(telemetry.rejectedKinds).length > 0;
  source.onRollupTelemetry({
    planMs: roundCmcdMs(telemetry.planMs),
    cacheLookupMs: roundCmcdMs(sumCmcdIntervalsMs(telemetry.cacheIntervals)),
    fetchWaitMs: roundCmcdMs(sumCmcdIntervalsMs(telemetry.fetchIntervals)),
    decodeMs: roundCmcdMs(telemetry.decodeMs),
    mergeMs: roundCmcdMs(telemetry.mergeMs),
    replanCount: telemetry.replanCount,
    rejectedCount: telemetry.rejectedCount,
    rejectedReason: telemetry.rejectedReason,
    ...(hasCounts ? { rejectedCounts: { ...telemetry.rejectedCounts } } : {}),
    ...(hasKinds ? { rejectedKinds: { ...telemetry.rejectedKinds } } : {}),
  });
}

type DecodedCmcdFile = {
  rows: number;
  columns: Map<string, ArrayLike<unknown>>;
  minSampleProb: number;
};

type SharedCmcdListing = {
  controller: AbortController;
  waiters: number;
  settled: boolean;
  promise: Promise<ManifestFile[] | null>;
};

const decodedCmcdFileCache = new Map<string, DecodedCmcdFile>();
const inFlightCmcdListings = new Map<string, SharedCmcdListing>();
const cmcdSourceIds = new WeakMap<object, number>();
let nextCmcdSourceId = 1;

export function clearCmcdRollupCache(): void {
  decodedCmcdFileCache.clear();
  for (const entry of inFlightCmcdListings.values()) {
    entry.controller.abort();
  }
  inFlightCmcdListings.clear();
}

function cmcdFileCacheKey(source: CmcdRollupSource, file: ManifestFile): string {
  const scopeFn = (source.fetchJson as { manifestCacheScope?: () => string }).manifestCacheScope;
  let scope: string;
  if (scopeFn) {
    scope = scopeFn();
  } else {
    let id = cmcdSourceIds.get(source.fetchFile);
    if (id === undefined) {
      id = nextCmcdSourceId++;
      cmcdSourceIds.set(source.fetchFile, id);
    }
    scope = `src:${id}`;
  }
  return `${scope}\0${file.key}\0${file.etag ?? file.size}\0${file.rows}`;
}

function getCachedCmcdFile(key: string): DecodedCmcdFile | undefined {
  const hit = decodedCmcdFileCache.get(key);
  if (!hit) return undefined;
  decodedCmcdFileCache.delete(key);
  decodedCmcdFileCache.set(key, hit);
  return hit;
}

function setCachedCmcdFile(key: string, value: DecodedCmcdFile): void {
  if (decodedCmcdFileCache.has(key)) {
    decodedCmcdFileCache.delete(key);
  } else if (decodedCmcdFileCache.size >= MAX_DECODED_CMCD_FILES) {
    const oldest = decodedCmcdFileCache.keys().next().value;
    if (oldest !== undefined) decodedCmcdFileCache.delete(oldest);
  }
  decodedCmcdFileCache.set(key, value);
}

const TEXT_AND_NUM_COLS = [
  "kind", "bucket", "key", "label", "truncated", "reqs",
  "rebuffer_events", "has_bs", "has_su", "has_ot", "has_bl", "has_br", "has_mtp", "has_cid",
  "br_sum", "br_n", "tb_sum", "tb_n", "bl_sum", "bl_n", "mtp_sum", "mtp_n",
  "v_br_sum", "v_br_n", "v_tb_sum", "v_tb_n", "v_bl_sum", "v_bl_n",
  "util_sum", "util_n", "util_all_sum", "util_all_n",
  "startup_requests", "su_bl_sum", "su_bl_n", "su_ttfb_sum", "su_ttfb_n",
  "min_ts", "max_ts", "first_ts", "last_ts",
] as const;

const BINARY_COLS = [
  "sid_hll", "rebuffer_sid_hll", "v_bl_hist", "bl_hist", "v_mtp_hist", "mtp_hist",
] as const;

const BINARY_COL_SET = new Set<string>(BINARY_COLS);
const ALL_COLS = [...TEXT_AND_NUM_COLS, ...BINARY_COLS] as const;

type BucketAgg = {
  reqs: number;
  sidHll: Hll;
  rebufferEvents: number;
  rebufferSidHll: Hll;
  hasBs: number;
  hasSu: number;
  hasOt: number;
  hasBl: number;
  hasBr: number;
  hasMtp: number;
  hasCid: number;
  brSum: number;
  brN: number;
  tbSum: number;
  tbN: number;
  blSum: number;
  blN: number;
  mtpSum: number;
  mtpN: number;
  vBrSum: number;
  vBrN: number;
  vTbSum: number;
  vTbN: number;
  vBlSum: number;
  vBlN: number;
  utilSum: number;
  utilN: number;
  utilAllSum: number;
  utilAllN: number;
  startupRequests: number;
  suBlSum: number;
  suBlN: number;
  suTtfbSum: number;
  suTtfbN: number;
  vBlHist: Histogram;
  blHist: Histogram;
  vMtpHist: Histogram;
  mtpHist: Histogram;
  minTs: number;
  maxTs: number;
};

type ContentAgg = {
  reqs: number;
  sidHll: Hll;
  rebufferSidHll: Hll;
  hasBs: number;
  vBrSum: number;
  vBrN: number;
  brSum: number;
  brN: number;
  vBlSum: number;
  vBlN: number;
  blSum: number;
  blN: number;
};

type CountryAgg = {
  reqs: number;
  sidHll: Hll;
  rebufferEvents: number;
  rebufferSidHll: Hll;
  hasBs: number;
  vMtpHist: Histogram;
  mtpHist: Histogram;
};

type AsnAgg = {
  reqs: number;
  label: string | null;
  sidHll: Hll;
  rebufferEvents: number;
  rebufferSidHll: Hll;
  hasBs: number;
  vBrSum: number;
  vBrN: number;
  brSum: number;
  brN: number;
  vBlSum: number;
  vBlN: number;
  blSum: number;
  blN: number;
  mtpSum: number;
  mtpN: number;
};

function newBucketAgg(): BucketAgg {
  return {
    reqs: 0,
    sidHll: new Hll(),
    rebufferEvents: 0,
    rebufferSidHll: new Hll(),
    hasBs: 0,
    hasSu: 0,
    hasOt: 0,
    hasBl: 0,
    hasBr: 0,
    hasMtp: 0,
    hasCid: 0,
    brSum: 0,
    brN: 0,
    tbSum: 0,
    tbN: 0,
    blSum: 0,
    blN: 0,
    mtpSum: 0,
    mtpN: 0,
    vBrSum: 0,
    vBrN: 0,
    vTbSum: 0,
    vTbN: 0,
    vBlSum: 0,
    vBlN: 0,
    utilSum: 0,
    utilN: 0,
    utilAllSum: 0,
    utilAllN: 0,
    startupRequests: 0,
    suBlSum: 0,
    suBlN: 0,
    suTtfbSum: 0,
    suTtfbN: 0,
    vBlHist: new Histogram(),
    blHist: new Histogram(),
    vMtpHist: new Histogram(),
    mtpHist: new Histogram(),
    minTs: Infinity,
    maxTs: -Infinity,
  };
}

function mergeHll(target: Hll, blob: unknown) {
  mergeHllBytes(target, blob);
}

function mergeHist(target: Histogram, blob: unknown) {
  mergeHistogramBytes(target, blob);
}

function num(col: ArrayLike<unknown> | undefined, i: number): number {
  const v = col?.[i];
  return v == null ? 0 : Number(v);
}

function str(col: ArrayLike<unknown> | undefined, i: number): string | null {
  const v = col?.[i];
  return v == null ? null : String(v);
}

function histQuantile(hist: Histogram, q: number): number | null {
  const v = hist.quantile(q);
  return v == null ? null : roundTo(v / 1000, 2);
}

function round2(value: number | null): number | null {
  return value == null || !Number.isFinite(value) ? null : roundTo(value, 2);
}

const STATUS_CODE_RE = /^(?:0|[1-9]\d*)$/;

const STATUS_PIVOT_KINDS = new Set([
  "s_bucket", "s_session", "s_content", "s_country", "s_asn", "s_ot", "s_sf",
]);

const CMCD_RESIDUAL_COLUMNS = [
  "timestamp", "ts_ms", "status", "sample_prob", "_fla_source_fields_v1",
  "cmcd_sid", "cmcd_cid", "cmcd_br", "cmcd_bl", "cmcd_bs", "cmcd_mtp",
  "cmcd_ot", "cmcd_sf", "cmcd_st", "cmcd_tb", "cmcd_su",
  "geo_country", "country", "client_asn", "asn", "as_name",
  "ttfb_ms", "ttfb", "time_elapsed_usec", "elapsed",
] as const;

const CMCD_RESIDUAL_ANY_KEYS = ["cmcd_sid", "cmcd_br", "cmcd_bl", "cmcd_ot"] as const;
const CMCD_SID_FIELD_SET = new Set(["cmcd_sid"]);

const isoFloor = (ms: number) => new Date(Math.floor(ms / 1000) * 1000).toISOString();
const isoCeil = (ms: number) => new Date(Math.ceil(ms / 1000) * 1000).toISOString();

function matchesStatus(rawStatus: unknown, statusFilter: string): boolean {
  if (rawStatus == null) return false;
  if (typeof rawStatus === "bigint") return rawStatus.toString() === statusFilter;
  if (typeof rawStatus === "number") {
    return Number.isFinite(rawStatus) && Number.isInteger(rawStatus) && String(rawStatus) === statusFilter;
  }
  return String(rawStatus) === statusFilter;
}

function toFiniteNum(v: unknown): number | null {
  if (typeof v === "bigint") {
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  return null;
}

function toFiniteMs(v: unknown): number | null {
  if (v instanceof Date) {
    const ms = v.getTime();
    return Number.isFinite(ms) ? ms : null;
  }
  return toFiniteNum(v);
}

function toNonEmptyStr(v: unknown): string | null {
  if (v == null) return null;
  const s = String(v);
  return s === "" ? null : s;
}

function toBool(v: unknown): boolean | null {
  return v === true ? true : v === false ? false : null;
}

function isRawRequestFile(file: ManifestFile): boolean {
  return (
    !file.key.includes("/cmcd_summary/") &&
    !file.key.includes("/summary_bundle/") &&
    !file.key.includes("/summary=") &&
    file.kind !== "hour" &&
    file.kind !== "day"
  );
}

function splitIntervalsByDay(intervals: readonly TimeInterval[]): TimeInterval[] {
  const out: TimeInterval[] = [];
  for (const iv of mergeTimeIntervals(intervals)) {
    let cursor = iv.startMs;
    while (cursor < iv.endMs) {
      const nextDay = (Math.floor(cursor / DAY_MS) + 1) * DAY_MS;
      const endMs = Math.min(iv.endMs, nextDay);
      out.push({ startMs: cursor, endMs });
      cursor = endMs;
    }
  }
  return out;
}

function clippedFileInterval(file: ManifestFile, fromMs: number, toMs: number): TimeInterval | null {
  const s = Date.parse(file.start);
  const e = Date.parse(file.end);
  if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) return null;
  const startMs = Math.max(fromMs, s);
  const endMs = Math.min(toMs, e);
  return endMs > startMs ? { startMs, endMs } : null;
}

async function fetchCmcdRawFilesForIntervals(
  fetchJson: CmcdRollupSource["fetchJson"],
  intervals: readonly TimeInterval[],
  signal?: AbortSignal,
): Promise<ManifestFile[] | null> {
  const chunks = splitIntervalsByDay(intervals);
  if (chunks.length === 0) return [];
  const results = await Promise.all(
    chunks.map(async (chunk) => {
      signal?.throwIfAborted();
      try {
        const raw = await fetchManifest(
          fetchJson,
          isoFloor(chunk.startMs),
          isoCeil(chunk.endMs),
          signal,
          "request",
          "raw",
        );
        if (!raw.complete) return null;
        if (raw.files.some((file) => !isRawRequestFile(file))) return null;
        return raw.files;
      } catch (error) {
        if (signal?.aborted) throw error;
        return null;
      }
    }),
  );
  if (results.some((files) => files === null)) return null;
  const byKey = new Map<string, ManifestFile>();
  for (const files of results) {
    for (const file of files!) byKey.set(file.key, file);
  }
  const all = [...byKey.values()];
  for (const iv of intervals) {
    if (filesOverlapping(all, iv.startMs, iv.endMs).length === 0) return null;
  }
  return all;
}

async function fetchRawCmcdFile(
  source: CmcdRollupSource,
  file: ManifestFile,
  signal?: AbortSignal,
): Promise<{ bytes: ArrayBuffer; cached: boolean }> {
  const identity = wholeFileIdentity(source.cacheScope, file);
  const lane = rawLaneForBytes(file.size);
  const fetchMode = {
    identity,
    expectedEtag: file.etag,
    ...(lane === "large" ? { priority: "low" as const } : {}),
  };
  const hasWhole = source.hasFile
    ? await source.hasFile(file.key, { identity, expectedEtag: file.etag })
    : false;
  signal?.throwIfAborted();
  return hasWhole
    ? await source.fetchFile(file.key, signal, fetchMode)
    : await fetchLanes.run(
        lane,
        () => {
          signal?.throwIfAborted();
          return source.fetchFile(file.key, signal, fetchMode);
        },
        signal,
      );
}

type PivotMaps = {
  buckets: Map<number, BucketAgg>;
  sessions: Map<string, { firstTs: number; lastTs: number; reqs: number }>;
  contents: Map<string, ContentAgg>;
  countries: Map<string, CountryAgg>;
  asns: Map<number, AsnAgg>;
  ots: Map<string, number>;
  sfs: Map<string, { reqs: number; sidHll: Hll }>;
};

function newPivotMaps(): PivotMaps {
  return {
    buckets: new Map(),
    sessions: new Map(),
    contents: new Map(),
    countries: new Map(),
    asns: new Map(),
    ots: new Map(),
    sfs: new Map(),
  };
}

function mergeBucketAgg(dst: BucketAgg, src: BucketAgg): void {
  dst.reqs += src.reqs;
  dst.sidHll.merge(src.sidHll);
  dst.rebufferEvents += src.rebufferEvents;
  dst.rebufferSidHll.merge(src.rebufferSidHll);
  dst.hasBs += src.hasBs;
  dst.hasSu += src.hasSu;
  dst.hasOt += src.hasOt;
  dst.hasBl += src.hasBl;
  dst.hasBr += src.hasBr;
  dst.hasMtp += src.hasMtp;
  dst.hasCid += src.hasCid;
  dst.brSum += src.brSum;
  dst.brN += src.brN;
  dst.tbSum += src.tbSum;
  dst.tbN += src.tbN;
  dst.blSum += src.blSum;
  dst.blN += src.blN;
  dst.mtpSum += src.mtpSum;
  dst.mtpN += src.mtpN;
  dst.vBrSum += src.vBrSum;
  dst.vBrN += src.vBrN;
  dst.vTbSum += src.vTbSum;
  dst.vTbN += src.vTbN;
  dst.vBlSum += src.vBlSum;
  dst.vBlN += src.vBlN;
  dst.utilSum += src.utilSum;
  dst.utilN += src.utilN;
  dst.utilAllSum += src.utilAllSum;
  dst.utilAllN += src.utilAllN;
  dst.startupRequests += src.startupRequests;
  dst.suBlSum += src.suBlSum;
  dst.suBlN += src.suBlN;
  dst.suTtfbSum += src.suTtfbSum;
  dst.suTtfbN += src.suTtfbN;
  dst.vBlHist.merge(src.vBlHist);
  dst.blHist.merge(src.blHist);
  dst.vMtpHist.merge(src.vMtpHist);
  dst.mtpHist.merge(src.mtpHist);
  dst.minTs = Math.min(dst.minTs, src.minTs);
  dst.maxTs = Math.max(dst.maxTs, src.maxTs);
}

function mergePivotMaps(dst: PivotMaps, src: PivotMaps): void {
  for (const [bMs, agg] of src.buckets) {
    let into = dst.buckets.get(bMs);
    if (!into) {
      into = newBucketAgg();
      dst.buckets.set(bMs, into);
    }
    mergeBucketAgg(into, agg);
  }
  for (const [sid, s] of src.sessions) {
    const cur = dst.sessions.get(sid);
    if (cur) {
      cur.firstTs = Math.min(cur.firstTs, s.firstTs);
      cur.lastTs = Math.max(cur.lastTs, s.lastTs);
      cur.reqs += s.reqs;
    } else {
      dst.sessions.set(sid, { ...s });
    }
  }
  for (const [cid, c] of src.contents) {
    let into = dst.contents.get(cid);
    if (!into) {
      into = {
        reqs: 0, sidHll: new Hll(), rebufferSidHll: new Hll(), hasBs: 0,
        vBrSum: 0, vBrN: 0, brSum: 0, brN: 0, vBlSum: 0, vBlN: 0, blSum: 0, blN: 0,
      };
      dst.contents.set(cid, into);
    }
    into.reqs += c.reqs;
    into.sidHll.merge(c.sidHll);
    into.rebufferSidHll.merge(c.rebufferSidHll);
    into.hasBs += c.hasBs;
    into.vBrSum += c.vBrSum;
    into.vBrN += c.vBrN;
    into.brSum += c.brSum;
    into.brN += c.brN;
    into.vBlSum += c.vBlSum;
    into.vBlN += c.vBlN;
    into.blSum += c.blSum;
    into.blN += c.blN;
  }
  for (const [country, c] of src.countries) {
    let into = dst.countries.get(country);
    if (!into) {
      into = {
        reqs: 0, sidHll: new Hll(), rebufferEvents: 0, rebufferSidHll: new Hll(),
        hasBs: 0, vMtpHist: new Histogram(), mtpHist: new Histogram(),
      };
      dst.countries.set(country, into);
    }
    into.reqs += c.reqs;
    into.sidHll.merge(c.sidHll);
    into.rebufferEvents += c.rebufferEvents;
    into.rebufferSidHll.merge(c.rebufferSidHll);
    into.hasBs += c.hasBs;
    into.vMtpHist.merge(c.vMtpHist);
    into.mtpHist.merge(c.mtpHist);
  }
  for (const [asn, a] of src.asns) {
    let into = dst.asns.get(asn);
    if (!into) {
      into = {
        reqs: 0, label: null, sidHll: new Hll(), rebufferEvents: 0, rebufferSidHll: new Hll(),
        hasBs: 0, vBrSum: 0, vBrN: 0, brSum: 0, brN: 0, vBlSum: 0, vBlN: 0, blSum: 0, blN: 0,
        mtpSum: 0, mtpN: 0,
      };
      dst.asns.set(asn, into);
    }
    into.reqs += a.reqs;
    if (a.label && (!into.label || a.label < into.label)) into.label = a.label;
    into.sidHll.merge(a.sidHll);
    into.rebufferEvents += a.rebufferEvents;
    into.rebufferSidHll.merge(a.rebufferSidHll);
    into.hasBs += a.hasBs;
    into.vBrSum += a.vBrSum;
    into.vBrN += a.vBrN;
    into.brSum += a.brSum;
    into.brN += a.brN;
    into.vBlSum += a.vBlSum;
    into.vBlN += a.vBlN;
    into.blSum += a.blSum;
    into.blN += a.blN;
    into.mtpSum += a.mtpSum;
    into.mtpN += a.mtpN;
  }
  for (const [ot, n] of src.ots) dst.ots.set(ot, (dst.ots.get(ot) ?? 0) + n);
  for (const [sf, s] of src.sfs) {
    let into = dst.sfs.get(sf);
    if (!into) {
      into = { reqs: 0, sidHll: new Hll() };
      dst.sfs.set(sf, into);
    }
    into.reqs += s.reqs;
    into.sidHll.merge(s.sidHll);
  }
}

async function accumulateCmcdRawResidual(
  source: CmcdRollupSource,
  rawFiles: ManifestFile[],
  intervals: readonly TimeInterval[],
  statusFilter: string,
  target: PivotMaps,
  signal?: AbortSignal,
  telemetry?: CmcdTelemetryState,
): Promise<{
  minSampleProb: number;
  sawMatchingRow: boolean;
  allSidCaptured: boolean;
  sidReqs: number;
  brReqs: number;
  stReqs: number;
} | null> {
  const mergedIntervals = mergeTimeIntervals(intervals);
  const work: Array<{ file: ManifestFile; intervals: TimeInterval[] }> = [];
  const seen = new Set<string>();
  for (const iv of mergedIntervals) {
    for (const file of filesOverlapping(rawFiles, iv.startMs, iv.endMs)) {
      if (file.rows === 0 || seen.has(file.key)) continue;
      seen.add(file.key);
      const fileIvs = mergedIntervals
        .map((span) => clippedFileInterval(file, span.startMs, span.endMs))
        .filter((span): span is TimeInterval => span !== null);
      if (fileIvs.length > 0) work.push({ file, intervals: mergeTimeIntervals(fileIvs) });
    }
  }
  if (work.length === 0) {
    return { minSampleProb: 1, sawMatchingRow: false, allSidCaptured: true, sidReqs: 0, brReqs: 0, stReqs: 0 };
  }

  let invalidRaw = false;
  let minSampleProb = 1;
  let sawMatchingRow = false;
  let allSidCaptured = true;
  let sidReqs = 0;
  let brReqs = 0;
  let stReqs = 0;

  await mapLimit(work, CMCD_RESIDUAL_READ_CONCURRENCY, async ({ file, intervals: fileIvs }) => {
    if (invalidRaw) return;
    signal?.throwIfAborted();
    let bytes: ArrayBuffer;
    let cached = false;
    const fetchT0 = telemetry ? cmcdPerfNow() : 0;
    if (source.fetchRange && file.size > 0) {
      const project = projectedReader(source, CMCD_RESIDUAL_COLUMNS, signal, {
        fromMs: fileIvs[0].startMs,
        toMs: fileIvs[fileIvs.length - 1].endMs,
        intervals: fileIvs,
      });
      const projected = await project(file);
      if (projected.empty) {
        if (telemetry) recordInterval(telemetry.fetchIntervals, fetchT0, cmcdPerfNow());
        return;
      }
      const read = await projected.read();
      bytes = read.bytes;
      cached = Boolean(read.cached);
    } else {
      const read = await fetchRawCmcdFile(source, file, signal);
      bytes = read.bytes;
      cached = read.cached;
    }
    if (telemetry) {
      recordInterval(cached ? telemetry.cacheIntervals : telemetry.fetchIntervals, fetchT0, cmcdPerfNow());
    }
    if (invalidRaw) return;
    signal?.throwIfAborted();

    const decodeT0 = telemetry ? cmcdPerfNow() : 0;
    const metadata = parquetMetadata(bytes);
    if (
      metadata.key_value_metadata?.some(
        (kv) => kv.key === "flp_cmcd_summary" || kv.key === "flp_summary",
      )
    ) {
      invalidRaw = true;
      if (telemetry) telemetry.decodeMs += cmcdPerfNow() - decodeT0;
      return;
    }
    const schemaNames = new Set(metadata.schema.map((s) => s.name));
    if (!schemaNames.has("status") || !CMCD_RESIDUAL_ANY_KEYS.some((col) => schemaNames.has(col))) {
      if (telemetry) telemetry.decodeMs += cmcdPerfNow() - decodeT0;
      return;
    }
    const colsToRead = CMCD_RESIDUAL_COLUMNS.filter((col) => schemaNames.has(col));
    const parsed = await readColumns(bytes, colsToRead, true, { metadata });
    if (telemetry) telemetry.decodeMs += cmcdPerfNow() - decodeT0;

    const mergeT0 = telemetry ? cmcdPerfNow() : 0;
    const c = parsed.columns;
    const tsMsCol = c.get("ts_ms");
    const tsCol = c.get("timestamp");
    const statusCol = c.get("status");
    const sampleProbCol = c.get("sample_prob");
    const sourceCol = c.get("_fla_source_fields_v1");
    const sidCol = c.get("cmcd_sid");
    const cidCol = c.get("cmcd_cid");
    const brCol = c.get("cmcd_br");
    const blCol = c.get("cmcd_bl");
    const bsCol = c.get("cmcd_bs");
    const mtpCol = c.get("cmcd_mtp");
    const otCol = c.get("cmcd_ot");
    const sfCol = c.get("cmcd_sf");
    const stCol = c.get("cmcd_st");
    const tbCol = c.get("cmcd_tb");
    const suCol = c.get("cmcd_su");
    const geoCountryCol = c.get("geo_country");
    const countryCol = c.get("country");
    const clientAsnCol = c.get("client_asn");
    const asnCol = c.get("asn");
    const asNameCol = c.get("as_name");
    const ttfbMsCol = c.get("ttfb_ms");
    const ttfbCol = c.get("ttfb");
    const timeElapsedUsecCol = c.get("time_elapsed_usec");
    const elapsedCol = c.get("elapsed");

    for (let i = 0; i < parsed.rows; i++) {
      const sid = toNonEmptyStr(sidCol?.[i]);
      const br = toFiniteNum(brCol?.[i]);
      const bl = toFiniteNum(blCol?.[i]);
      const ot = toNonEmptyStr(otCol?.[i]);
      if (sid === null && br === null && bl === null && ot === null) continue;
      const tsMs = toFiniteMs(tsMsCol?.[i]) ?? toFiniteMs(tsCol?.[i]);
      if (tsMs === null || !fileIvs.some((iv) => tsMs >= iv.startMs && tsMs < iv.endMs)) continue;
      if (!matchesStatus(statusCol?.[i], statusFilter)) continue;

      sawMatchingRow = true;
      const prob = canonicalSampleProb(toFiniteNum(sampleProbCol?.[i]));
      const w = 1 / prob;
      if (prob < 1) minSampleProb = Math.min(minSampleProb, prob);
      const marker = sourceCol?.[i];
      allSidCaptured &&=
        sid !== null || (typeof marker === "string" && sourceFieldsFromMarker(marker, CMCD_SID_FIELD_SET).has("cmcd_sid"));
      if (sid !== null) sidReqs += w;
      if (br !== null) brReqs += w;
      const st = toNonEmptyStr(stCol?.[i]);
      if (st !== null) stReqs += w;

      const isVideo = ot === "v";
      const bs = toBool(bsCol?.[i]);
      const isRebuf = bs === true;
      const su = toBool(suCol?.[i]);
      const isSu = su === true;
      const tb = toFiniteNum(tbCol?.[i]);
      const mtp = toFiniteNum(mtpCol?.[i]);
      const cid = toNonEmptyStr(cidCol?.[i]);
      const sf = toNonEmptyStr(sfCol?.[i]);
      const country = toNonEmptyStr(geoCountryCol?.[i]) ?? toNonEmptyStr(countryCol?.[i]);
      const asnNum = toFiniteNum(clientAsnCol?.[i]) ?? toFiniteNum(asnCol?.[i]);
      const asName = toNonEmptyStr(asNameCol?.[i]);
      const ttfbMs = isSu
        ? (toFiniteNum(ttfbMsCol?.[i]) ??
            (toFiniteNum(ttfbCol?.[i]) !== null ? toFiniteNum(ttfbCol?.[i])! * 1000 : null) ??
            (toFiniteNum(timeElapsedUsecCol?.[i]) !== null ? toFiniteNum(timeElapsedUsecCol?.[i])! / 1000 : null) ??
            (toFiniteNum(elapsedCol?.[i]) !== null ? toFiniteNum(elapsedCol?.[i])! / 1000 : null))
        : null;

      const bucketMs = Math.floor(tsMs / CMCD_ROLLUP_BUCKET_MS) * CMCD_ROLLUP_BUCKET_MS;
      let b = target.buckets.get(bucketMs);
      if (!b) {
        b = newBucketAgg();
        target.buckets.set(bucketMs, b);
      }
      b.reqs += w;
      b.minTs = Math.min(b.minTs, tsMs);
      b.maxTs = Math.max(b.maxTs, tsMs);
      if (sid !== null) {
        b.sidHll.add(sid);
        if (isRebuf) b.rebufferSidHll.add(sid);
      }
      if (isRebuf) b.rebufferEvents += w;
      if (bs !== null) b.hasBs += w;
      if (su !== null) b.hasSu += w;
      if (ot !== null) b.hasOt += w;
      if (bl !== null) b.hasBl += w;
      if (br !== null) b.hasBr += w;
      if (mtp !== null) b.hasMtp += w;
      if (cid !== null) b.hasCid += w;
      if (br !== null) {
        b.brSum += br * w;
        b.brN += w;
        if (isVideo) {
          b.vBrSum += br * w;
          b.vBrN += w;
        }
      }
      if (tb !== null) {
        b.tbSum += tb * w;
        b.tbN += w;
        if (isVideo) {
          b.vTbSum += tb * w;
          b.vTbN += w;
        }
      }
      if (bl !== null) {
        b.blSum += bl * w;
        b.blN += w;
        const hv = Math.round(bl * 1000);
        b.blHist.addWeight(hv, w);
        if (isVideo) {
          b.vBlSum += bl * w;
          b.vBlN += w;
          b.vBlHist.addWeight(hv, w);
        }
      }
      if (mtp !== null) {
        b.mtpSum += mtp * w;
        b.mtpN += w;
        const hv = Math.round(mtp * 1000);
        b.mtpHist.addWeight(hv, w);
        if (isVideo) b.vMtpHist.addWeight(hv, w);
      }
      if (br !== null && tb !== null && tb > 0) {
        const ratio = br / tb;
        b.utilAllSum += ratio * w;
        b.utilAllN += w;
        if (isVideo) {
          b.utilSum += ratio * w;
          b.utilN += w;
        }
      }
      if (isSu) {
        b.startupRequests += w;
        if (bl !== null) {
          b.suBlSum += bl * w;
          b.suBlN += w;
        }
        if (ttfbMs !== null) {
          b.suTtfbSum += ttfbMs * w;
          b.suTtfbN += w;
        }
      }

      if (sid !== null) {
        const cur = target.sessions.get(sid);
        if (cur) {
          cur.firstTs = Math.min(cur.firstTs, tsMs);
          cur.lastTs = Math.max(cur.lastTs, tsMs);
          cur.reqs += w;
        } else {
          target.sessions.set(sid, { firstTs: tsMs, lastTs: tsMs, reqs: w });
        }
      }

      if (cid !== null) {
        let agg = target.contents.get(cid);
        if (!agg) {
          agg = {
            reqs: 0, sidHll: new Hll(), rebufferSidHll: new Hll(), hasBs: 0,
            vBrSum: 0, vBrN: 0, brSum: 0, brN: 0, vBlSum: 0, vBlN: 0, blSum: 0, blN: 0,
          };
          target.contents.set(cid, agg);
        }
        agg.reqs += w;
        if (sid !== null) {
          agg.sidHll.add(sid);
          if (isRebuf) agg.rebufferSidHll.add(sid);
        }
        if (bs !== null) agg.hasBs += w;
        if (br !== null) {
          agg.brSum += br * w;
          agg.brN += w;
          if (isVideo) {
            agg.vBrSum += br * w;
            agg.vBrN += w;
          }
        }
        if (bl !== null) {
          agg.blSum += bl * w;
          agg.blN += w;
          if (isVideo) {
            agg.vBlSum += bl * w;
            agg.vBlN += w;
          }
        }
      }

      if (country !== null) {
        let agg = target.countries.get(country);
        if (!agg) {
          agg = {
            reqs: 0, sidHll: new Hll(), rebufferEvents: 0, rebufferSidHll: new Hll(),
            hasBs: 0, vMtpHist: new Histogram(), mtpHist: new Histogram(),
          };
          target.countries.set(country, agg);
        }
        agg.reqs += w;
        if (sid !== null) {
          agg.sidHll.add(sid);
          if (isRebuf) agg.rebufferSidHll.add(sid);
        }
        if (isRebuf) agg.rebufferEvents += w;
        if (bs !== null) agg.hasBs += w;
        if (mtp !== null) {
          const hv = Math.round(mtp * 1000);
          agg.mtpHist.addWeight(hv, w);
          if (isVideo) agg.vMtpHist.addWeight(hv, w);
        }
      }

      if (asnNum !== null) {
        const asn = Math.trunc(asnNum);
        let agg = target.asns.get(asn);
        if (!agg) {
          agg = {
            reqs: 0, label: null, sidHll: new Hll(), rebufferEvents: 0, rebufferSidHll: new Hll(),
            hasBs: 0, vBrSum: 0, vBrN: 0, brSum: 0, brN: 0, vBlSum: 0, vBlN: 0, blSum: 0, blN: 0,
            mtpSum: 0, mtpN: 0,
          };
          target.asns.set(asn, agg);
        }
        agg.reqs += w;
        if (asName && (!agg.label || asName < agg.label)) agg.label = asName;
        if (sid !== null) {
          agg.sidHll.add(sid);
          if (isRebuf) agg.rebufferSidHll.add(sid);
        }
        if (isRebuf) agg.rebufferEvents += w;
        if (bs !== null) agg.hasBs += w;
        if (br !== null) {
          agg.brSum += br * w;
          agg.brN += w;
          if (isVideo) {
            agg.vBrSum += br * w;
            agg.vBrN += w;
          }
        }
        if (bl !== null) {
          agg.blSum += bl * w;
          agg.blN += w;
          if (isVideo) {
            agg.vBlSum += bl * w;
            agg.vBlN += w;
          }
        }
        if (mtp !== null) {
          agg.mtpSum += mtp * w;
          agg.mtpN += w;
        }
      }

      if (ot !== null) target.ots.set(ot, (target.ots.get(ot) ?? 0) + w);
      if (sf !== null) {
        let agg = target.sfs.get(sf);
        if (!agg) {
          agg = { reqs: 0, sidHll: new Hll() };
          target.sfs.set(sf, agg);
        }
        agg.reqs += w;
        if (sid !== null) agg.sidHll.add(sid);
      }
    }
    if (telemetry) telemetry.mergeMs += cmcdPerfNow() - mergeT0;
  });

  if (invalidRaw) return null;
  return { minSampleProb, sawMatchingRow, allSidCaptured, sidReqs, brReqs, stReqs };
}

function cmcdStatusFilter(params: CmcdQueryParams): string | null {
  const single = singleLowCardFilter(params.filters, params.custom_filters);
  if (!single || single.field !== "status" || !STATUS_CODE_RE.test(single.value)) {
    return null;
  }
  return single.value;
}

function decodeStatusKey(raw: string): [string, string] | null {
  const len = raw.length;
  if (len >= 7 && raw.charCodeAt(0) === 91 && raw.charCodeAt(1) === 34 && raw.charCodeAt(len - 2) === 34 && raw.charCodeAt(len - 1) === 93) {
    const sep = raw.indexOf('","', 2);
    if (sep !== -1 && raw.indexOf("\\", 2) === -1 && raw.indexOf('"', 2) === sep && raw.indexOf('"', sep + 3) === len - 2) {
      return [raw.slice(2, sep), raw.slice(sep + 3, len - 2)];
    }
  }
  try {
    const parsed: unknown = JSON.parse(raw);
    if (
      Array.isArray(parsed) &&
      parsed.length === 2 &&
      typeof parsed[0] === "string" &&
      typeof parsed[1] === "string"
    ) {
      return [parsed[0], parsed[1]];
    }
  } catch {
    return null;
  }
  return null;
}

/** Whether `cmcd_summary` may answer this /api/cmcd/aggregates read. */
export function cmcdRollupEligible(params: CmcdQueryParams): boolean {
  if (
    params.sections?.some((s) => s === "bitrate_ladder" || s === "stream_type_dist") ||
    (hasFilterValues(params.filters, params.custom_filters) && cmcdStatusFilter(params) === null)
  ) {
    return false;
  }
  return (params.bucket_seconds ?? 300) >= 300;
}

function joinCmcdListing(
  shared: SharedCmcdListing,
  signal?: AbortSignal,
): Promise<ManifestFile[] | null> {
  shared.waiters += 1;
  let left = false;
  const leave = () => {
    if (left) return;
    left = true;
    if (--shared.waiters === 0 && !shared.settled) shared.controller.abort();
  };
  const reason = () =>
    signal?.reason ?? Object.assign(new Error("aborted"), { name: "AbortError" });
  return new Promise<ManifestFile[] | null>((resolve, reject) => {
    const onAbort = () => {
      leave();
      reject(reason());
    };
    if (signal?.aborted) {
      onAbort();
      return;
    }
    signal?.addEventListener("abort", onAbort, { once: true });
    shared.promise.then(
      (value) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        resolve(value);
      },
      (error: unknown) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        reject(error);
      },
    );
  });
}

async function fetchCmcdSummaryPages(
  fetchJson: CmcdRollupSource["fetchJson"],
  fromIso: string,
  toIso: string,
  fromMs: number,
  toMs: number,
  maxFiles: number,
  signal?: AbortSignal,
  view?: "summary",
): Promise<ManifestFile[] | null> {
  const byKey = new Map<string, ManifestFile>();
  let windows = 0;
  let windowBytes = 0;
  let cursor: string | null = null;
  for (let pageIndex = 0; pageIndex < MAX_CMCD_LIST_PAGES; pageIndex++) {
    signal?.throwIfAborted();
    const params = new URLSearchParams({
      from: fromIso,
      to: toIso,
      dataset: "cmcd_summary",
    });
    if (view) params.set("view", view);
    if (cursor) params.set("cursor", cursor);
    const page = (await fetchJson(`/api/files?${params}`, signal)) as {
      files?: ManifestFile[];
      next_cursor?: string | null;
      complete?: boolean;
    };
    const pageFiles = Array.isArray(page?.files) ? page.files : [];
    for (const file of filesOverlapping(pageFiles, fromMs, toMs)) {
      if (byKey.has(file.key)) continue;
      if (file.rows === 0) continue;
      byKey.set(file.key, file);
      if (file.kind !== "hour" && file.kind !== "day") {
        windows += 1;
        windowBytes += typeof file.size === "number" && Number.isFinite(file.size) && file.size > 0 ? file.size : 0;
        if (windows > maxFiles || windowBytes > MAX_CMCD_WINDOW_BYTES) return null;
      }
    }
    if (page?.complete) return [...byKey.values()];
    if (!page?.next_cursor) return null;
    cursor = page.next_cursor;
  }
  return null;
}

async function listCmcdSummaryFiles(
  fetchJson: CmcdRollupSource["fetchJson"],
  fromIso: string,
  toIso: string,
  fromMs: number,
  toMs: number,
  maxFiles: number,
  signal?: AbortSignal,
  view?: "summary",
  options?: { fresh?: boolean },
): Promise<ManifestFile[] | null> {
  signal?.throwIfAborted();
  if (options?.fresh) {
    return (
      await fetchCmcdSummaryPages(
        fetchJson,
        fromIso,
        toIso,
        fromMs,
        toMs,
        maxFiles,
        signal,
        view,
      )
    )?.slice() ?? null;
  }
  const listKey = JSON.stringify([
    catalogReadIdentity(fetchJson),
    fromIso,
    toIso,
    fromMs,
    toMs,
    maxFiles,
    view ?? "",
  ]);
  const existing = inFlightCmcdListings.get(listKey);
  if (existing && !existing.settled && !existing.controller.signal.aborted) {
    return (await joinCmcdListing(existing, signal))?.slice() ?? null;
  }
  const controller = new AbortController();
  const own: SharedCmcdListing = {
    controller,
    waiters: 0,
    settled: false,
    promise: undefined as unknown as Promise<ManifestFile[] | null>,
  };
  own.promise = fetchCmcdSummaryPages(
    fetchJson,
    fromIso,
    toIso,
    fromMs,
    toMs,
    maxFiles,
    controller.signal,
    view,
  ).finally(() => {
    own.settled = true;
    if (inFlightCmcdListings.get(listKey) === own) {
      inFlightCmcdListings.delete(listKey);
    }
  });
  own.promise.catch(() => {});
  inFlightCmcdListings.set(listKey, own);
  return (await joinCmcdListing(own, signal))?.slice() ?? null;
}

/**
 * The fewest CMCD summary files for the range: `view=summary` replaces each hour whose
 * `hour_bundle` covers exactly its listed windows (and whole days likewise) with that bundle,
 * and the open hour's settled windows with its `open_bundle` snapshot (also kind `hour`).
 * Bundles merge their windows losslessly, so either listing gives the same aggregates. A server
 * without CMCD bundles rejects the view, and the per-window listing answers instead.
 */
async function listCmcdRollupFiles(
  fetchJson: CmcdRollupSource["fetchJson"],
  fromIso: string,
  toIso: string,
  fromMs: number,
  toMs: number,
  signal?: AbortSignal,
  options?: { fresh?: boolean },
): Promise<ManifestFile[] | null> {
  try {
    return await listCmcdSummaryFiles(
      fetchJson,
      fromIso,
      toIso,
      fromMs,
      toMs,
      MAX_CMCD_ROLLUP_FILES,
      signal,
      "summary",
      options,
    );
  } catch (error) {
    if (signal?.aborted) throw error;
  }
  return listCmcdSummaryFiles(
    fetchJson,
    fromIso,
    toIso,
    fromMs,
    toMs,
    MAX_CMCD_ROLLUP_FILES,
    signal,
    undefined,
    options,
  );
}

export async function cmcdFromRollup(
  params: CmcdQueryParams,
  source: CmcdRollupSource,
  signal?: AbortSignal,
) {
  if (!cmcdRollupEligible(params)) return null;
  const fromMs = parseEpochMs(params.start_time);
  const toMs = parseEpochMs(params.end_time);
  if (fromMs === null || toMs === null || toMs <= fromMs) return null;

  const telemetry = source.onRollupTelemetry ? createCmcdTelemetry() : undefined;
  const fromIso = new Date(fromMs).toISOString();
  const toIso = new Date(toMs).toISOString();
  try {
    const listT0 = telemetry ? cmcdPerfNow() : 0;
    const files = await listCmcdRollupFiles(
      source.fetchJson,
      fromIso,
      toIso,
      fromMs,
      toMs,
      signal,
    );
    if (telemetry) telemetry.planMs += cmcdPerfNow() - listT0;
    if (!files) return null;
    if (files.length === 0) {
      const available = typeof params.available === "boolean" ? params.available : true;
      const rawT0 = telemetry ? cmcdPerfNow() : 0;
      const raw = await fetchManifest(source.fetchJson, fromIso, toIso, signal, "request", "raw");
      if (telemetry) telemetry.planMs += cmcdPerfNow() - rawT0;
      if (raw.complete && !hasLegacyUncatalogedFiles(raw.files)) {
        return emptyCmcdAggregates(available);
      }
      return null;
    }
    try {
      return await cmcdFromFiles(files, params, fromMs, toMs, source, signal, telemetry);
    } catch (error) {
      if (signal?.aborted || !(error instanceof MissingCloudFileError)) throw error;
      const missing = files.find((file) => file.key === error.key);
      if (missing?.kind !== "hour" && missing?.kind !== "day") throw error;
      noteCmcdRejection(telemetry, "missing_parts", cmcdBundleKind(missing));
      if (telemetry) telemetry.replanCount += 1;
      // An open hour's snapshot is replaced as the hour grows: a fresh summary view names its
      // successor. A bundle storage lost stays listed, and its hours' windows answer exactly.
      const relistT0 = telemetry ? cmcdPerfNow() : 0;
      const relisted = await listCmcdRollupFiles(
        source.fetchJson,
        fromIso,
        toIso,
        fromMs,
        toMs,
        signal,
        { fresh: true },
      );
      if (telemetry) telemetry.planMs += cmcdPerfNow() - relistT0;
      if (relisted && relisted.length > 0 && !relisted.some((file) => file.key === error.key)) {
        try {
          return await cmcdFromFiles(relisted, params, fromMs, toMs, source, signal, telemetry);
        } catch (retryError) {
          if (signal?.aborted || !(retryError instanceof MissingCloudFileError)) throw retryError;
        }
      }
      console.warn(`fla: CMCD bundle ${error.key} is listed but missing; reading its windows`);
      const winT0 = telemetry ? cmcdPerfNow() : 0;
      const windows = await listCmcdSummaryFiles(
        source.fetchJson,
        fromIso,
        toIso,
        fromMs,
        toMs,
        MAX_CMCD_ROLLUP_FILES,
        signal,
        undefined,
        { fresh: true },
      );
      if (telemetry) telemetry.planMs += cmcdPerfNow() - winT0;
      if (!windows || windows.length === 0) return null;
      return await cmcdFromFiles(windows, params, fromMs, toMs, source, signal, telemetry);
    }
  } finally {
    if (telemetry && !signal?.aborted) {
      emitCmcdTelemetry(source, telemetry);
    }
  }
}

async function cmcdFromFiles(
  files: ManifestFile[],
  params: CmcdQueryParams,
  fromMs: number,
  toMs: number,
  source: CmcdRollupSource,
  signal?: AbortSignal,
  telemetry?: CmcdTelemetryState,
) {
  const statusFilter = cmcdStatusFilter(params);
  const statusKeyPrefix = statusFilter !== null ? `["${statusFilter}",` : null;
  const asnNamesReady = loadAsnNames();
  const globalMaps = newPivotMaps();
  const { buckets, sessions, contents, countries, asns, ots, sfs } = globalMaps;
  const fileDimTotals: Array<Map<string, number>> = [];
  const fileStatusDimTotals: Array<{ sawStatusBucket: boolean; dims: Map<string, number> }> = [];
  const offendingFiles: Array<{ file: ManifestFile; interval: TimeInterval | null }> = [];
  let minSampleProb = 1;
  let warnedStatusPivot = false;
  let rawRecoveryImpossible = false;
  let rawProbePromise: Promise<boolean> | null = null;

  await mapLimit(files, CMCD_FETCH_CONCURRENCY, async (file) => {
    if (rawRecoveryImpossible) return;
    if (rawProbePromise && !(await rawProbePromise)) return;
    const target = statusFilter !== null ? newPivotMaps() : globalMaps;
    const dims = new Map<string, number>();
    const statusDims = new Map<string, number>();
    let sawStatusBucket = false;
    let statusPivotTruncated = false;
    signal?.throwIfAborted();
    const cacheKey = cmcdFileCacheKey(source, file);
    let decoded = getCachedCmcdFile(cacheKey);
    if (!decoded) {
      const fetchT0 = telemetry ? cmcdPerfNow() : 0;
      const { bytes, cached } = await fetchLanes.run("summary", () => {
        signal?.throwIfAborted();
        return source.fetchFile(file.key, signal, {
          identity: wholeFileIdentity(source.cacheScope, file),
          expectedEtag: file.etag,
        });
      });
      if (telemetry) {
        recordInterval(cached ? telemetry.cacheIntervals : telemetry.fetchIntervals, fetchT0, cmcdPerfNow());
      }
      if (rawRecoveryImpossible) return;
      const decodeT0 = telemetry ? cmcdPerfNow() : 0;
      const metadata = parquetMetadata(bytes);
      const rawMinProb = metadata.key_value_metadata?.find(
        (entry) => entry.key === "flp_cmcd_summary_min_sample_prob",
      )?.value;
      const parsedMinProb = rawMinProb == null ? NaN : Number(rawMinProb);
      const fileMinSampleProb =
        Number.isFinite(parsedMinProb) && parsedMinProb > 0 && parsedMinProb <= 1
          ? parsedMinProb
          : 1;
      const parsed = await readColumns(bytes, ALL_COLS, true, {
        metadata,
        binaryColumns: BINARY_COL_SET,
      });
      if (telemetry) telemetry.decodeMs += cmcdPerfNow() - decodeT0;
      decoded = {
        rows: parsed.rows,
        columns: parsed.columns,
        minSampleProb: fileMinSampleProb,
      };
      setCachedCmcdFile(cacheKey, decoded);
      if (rawRecoveryImpossible) return;
    }
    const mergeT0 = telemetry ? cmcdPerfNow() : 0;
    const c = decoded.columns;
    const rowCount = decoded.rows;
    const kindCol = c.get("kind");
    const bucketCol = c.get("bucket");
    const keyCol = c.get("key");
    const labelCol = c.get("label");
    const truncCol = c.get("truncated");
    const reqsCol = c.get("reqs");
    const sidHllCol = c.get("sid_hll");
    const rebCol = c.get("rebuffer_events");
    const rebSidHllCol = c.get("rebuffer_sid_hll");
    const hasBsCol = c.get("has_bs");
    const hasSuCol = c.get("has_su");
    const hasOtCol = c.get("has_ot");
    const hasBlCol = c.get("has_bl");
    const hasBrCol = c.get("has_br");
    const hasMtpCol = c.get("has_mtp");
    const hasCidCol = c.get("has_cid");
    const brSumCol = c.get("br_sum");
    const brNCol = c.get("br_n");
    const tbSumCol = c.get("tb_sum");
    const tbNCol = c.get("tb_n");
    const blSumCol = c.get("bl_sum");
    const blNCol = c.get("bl_n");
    const mtpSumCol = c.get("mtp_sum");
    const mtpNCol = c.get("mtp_n");
    const vBrSumCol = c.get("v_br_sum");
    const vBrNCol = c.get("v_br_n");
    const vTbSumCol = c.get("v_tb_sum");
    const vTbNCol = c.get("v_tb_n");
    const vBlSumCol = c.get("v_bl_sum");
    const vBlNCol = c.get("v_bl_n");
    const utilSumCol = c.get("util_sum");
    const utilNCol = c.get("util_n");
    const utilAllSumCol = c.get("util_all_sum");
    const utilAllNCol = c.get("util_all_n");
    const suReqCol = c.get("startup_requests");
    const suBlSumCol = c.get("su_bl_sum");
    const suBlNCol = c.get("su_bl_n");
    const suTtfbSumCol = c.get("su_ttfb_sum");
    const suTtfbNCol = c.get("su_ttfb_n");
    const vBlHistCol = c.get("v_bl_hist");
    const blHistCol = c.get("bl_hist");
    const vMtpHistCol = c.get("v_mtp_hist");
    const mtpHistCol = c.get("mtp_hist");
    const minTsCol = c.get("min_ts");
    const maxTsCol = c.get("max_ts");
    const firstTsCol = c.get("first_ts");
    const lastTsCol = c.get("last_ts");

    for (let i = 0; i < rowCount; i++) {
      const rawKind = str(kindCol, i);
      const rawKey = str(keyCol, i);
      if (rawKind === "totals") {
        if (rawKey && truncCol?.[i] === true) {
          if (statusFilter !== null && rawKey === "status_pivot") {
            statusPivotTruncated = true;
            break;
          }
        }
        continue;
      }
      if (rawKind === "dim_totals") {
        if (rawKey) dims.set(rawKey, (dims.get(rawKey) ?? 0) + num(reqsCol, i));
        continue;
      }
      let kind = rawKind;
      let key = rawKey;
      if (statusFilter !== null) {
        if (rawKind === "s_dim_totals") {
          if (rawKey && rawKey.startsWith(statusKeyPrefix!)) {
            const pair = decodeStatusKey(rawKey);
            if (pair && pair[0] === statusFilter) {
              statusDims.set(pair[1], (statusDims.get(pair[1]) ?? 0) + num(reqsCol, i));
            }
          }
          continue;
        }
        if (!rawKind || !STATUS_PIVOT_KINDS.has(rawKind) || !rawKey || !rawKey.startsWith(statusKeyPrefix!)) {
          continue;
        }
        const pair = decodeStatusKey(rawKey);
        if (!pair || pair[0] !== statusFilter) continue;
        kind = rawKind.slice(2);
        key = pair[1];
        if (kind === "bucket") sawStatusBucket = true;
      }
      if (kind === "bucket") {
        const bucketMs = num(bucketCol, i);
        if (bucketMs + CMCD_ROLLUP_BUCKET_MS <= fromMs || bucketMs >= toMs) {
          continue;
        }
        let agg = target.buckets.get(bucketMs);
        if (!agg) {
          agg = newBucketAgg();
          target.buckets.set(bucketMs, agg);
        }
        agg.reqs += num(reqsCol, i);
        mergeHll(agg.sidHll, sidHllCol?.[i]);
        agg.rebufferEvents += num(rebCol, i);
        mergeHll(agg.rebufferSidHll, rebSidHllCol?.[i]);
        agg.hasBs += num(hasBsCol, i);
        agg.hasSu += num(hasSuCol, i);
        agg.hasOt += num(hasOtCol, i);
        agg.hasBl += num(hasBlCol, i);
        agg.hasBr += num(hasBrCol, i);
        agg.hasMtp += num(hasMtpCol, i);
        agg.hasCid += num(hasCidCol, i);
        agg.brSum += num(brSumCol, i);
        agg.brN += num(brNCol, i);
        agg.tbSum += num(tbSumCol, i);
        agg.tbN += num(tbNCol, i);
        agg.blSum += num(blSumCol, i);
        agg.blN += num(blNCol, i);
        agg.mtpSum += num(mtpSumCol, i);
        agg.mtpN += num(mtpNCol, i);
        agg.vBrSum += num(vBrSumCol, i);
        agg.vBrN += num(vBrNCol, i);
        agg.vTbSum += num(vTbSumCol, i);
        agg.vTbN += num(vTbNCol, i);
        agg.vBlSum += num(vBlSumCol, i);
        agg.vBlN += num(vBlNCol, i);
        agg.utilSum += num(utilSumCol, i);
        agg.utilN += num(utilNCol, i);
        agg.utilAllSum += num(utilAllSumCol, i);
        agg.utilAllN += num(utilAllNCol, i);
        agg.startupRequests += num(suReqCol, i);
        agg.suBlSum += num(suBlSumCol, i);
        agg.suBlN += num(suBlNCol, i);
        agg.suTtfbSum += num(suTtfbSumCol, i);
        agg.suTtfbN += num(suTtfbNCol, i);
        mergeHist(agg.vBlHist, vBlHistCol?.[i]);
        mergeHist(agg.blHist, blHistCol?.[i]);
        mergeHist(agg.vMtpHist, vMtpHistCol?.[i]);
        mergeHist(agg.mtpHist, mtpHistCol?.[i]);
        if (minTsCol?.[i] != null) agg.minTs = Math.min(agg.minTs, Number(minTsCol[i]));
        if (maxTsCol?.[i] != null) agg.maxTs = Math.max(agg.maxTs, Number(maxTsCol[i]));
      } else if (kind === "session" && key) {
        const firstTs = num(firstTsCol, i);
        const lastTs = num(lastTsCol, i);
        if (lastTs < fromMs || firstTs >= toMs) continue;
        const reqs = num(reqsCol, i);
        const cur = target.sessions.get(key);
        if (cur) {
          cur.firstTs = Math.min(cur.firstTs, firstTs);
          cur.lastTs = Math.max(cur.lastTs, lastTs);
          cur.reqs += reqs;
        } else {
          target.sessions.set(key, { firstTs, lastTs, reqs });
        }
      } else if (kind === "content" && key) {
        let agg = target.contents.get(key);
        if (!agg) {
          agg = {
            reqs: 0, sidHll: new Hll(), rebufferSidHll: new Hll(), hasBs: 0,
            vBrSum: 0, vBrN: 0, brSum: 0, brN: 0, vBlSum: 0, vBlN: 0, blSum: 0, blN: 0,
          };
          target.contents.set(key, agg);
        }
        agg.reqs += num(reqsCol, i);
        mergeHll(agg.sidHll, sidHllCol?.[i]);
        mergeHll(agg.rebufferSidHll, rebSidHllCol?.[i]);
        agg.hasBs += num(hasBsCol, i);
        agg.vBrSum += num(vBrSumCol, i);
        agg.vBrN += num(vBrNCol, i);
        agg.brSum += num(brSumCol, i);
        agg.brN += num(brNCol, i);
        agg.vBlSum += num(vBlSumCol, i);
        agg.vBlN += num(vBlNCol, i);
        agg.blSum += num(blSumCol, i);
        agg.blN += num(blNCol, i);
      } else if (kind === "country" && key) {
        let agg = target.countries.get(key);
        if (!agg) {
          agg = {
            reqs: 0, sidHll: new Hll(), rebufferEvents: 0, rebufferSidHll: new Hll(),
            hasBs: 0, vMtpHist: new Histogram(), mtpHist: new Histogram(),
          };
          target.countries.set(key, agg);
        }
        agg.reqs += num(reqsCol, i);
        mergeHll(agg.sidHll, sidHllCol?.[i]);
        agg.rebufferEvents += num(rebCol, i);
        mergeHll(agg.rebufferSidHll, rebSidHllCol?.[i]);
        agg.hasBs += num(hasBsCol, i);
        mergeHist(agg.vMtpHist, vMtpHistCol?.[i]);
        mergeHist(agg.mtpHist, mtpHistCol?.[i]);
      } else if (kind === "asn" && key) {
        const asn = Number(key);
        let agg = target.asns.get(asn);
        if (!agg) {
          agg = {
            reqs: 0, label: null, sidHll: new Hll(), rebufferEvents: 0, rebufferSidHll: new Hll(),
            hasBs: 0, vBrSum: 0, vBrN: 0, brSum: 0, brN: 0, vBlSum: 0, vBlN: 0, blSum: 0, blN: 0,
            mtpSum: 0, mtpN: 0,
          };
          target.asns.set(asn, agg);
        }
        agg.reqs += num(reqsCol, i);
        const label = str(labelCol, i);
        if (label && (!agg.label || label < agg.label)) agg.label = label;
        mergeHll(agg.sidHll, sidHllCol?.[i]);
        agg.rebufferEvents += num(rebCol, i);
        mergeHll(agg.rebufferSidHll, rebSidHllCol?.[i]);
        agg.hasBs += num(hasBsCol, i);
        agg.vBrSum += num(vBrSumCol, i);
        agg.vBrN += num(vBrNCol, i);
        agg.brSum += num(brSumCol, i);
        agg.brN += num(brNCol, i);
        agg.vBlSum += num(vBlSumCol, i);
        agg.vBlN += num(vBlNCol, i);
        agg.blSum += num(blSumCol, i);
        agg.blN += num(blNCol, i);
        agg.mtpSum += num(mtpSumCol, i);
        agg.mtpN += num(mtpNCol, i);
      } else if (kind === "ot" && key) {
        target.ots.set(key, (target.ots.get(key) ?? 0) + num(reqsCol, i));
      } else if (kind === "sf" && key) {
        let agg = target.sfs.get(key);
        if (!agg) {
          agg = { reqs: 0, sidHll: new Hll() };
          target.sfs.set(key, agg);
        }
        agg.reqs += num(reqsCol, i);
        mergeHll(agg.sidHll, sidHllCol?.[i]);
      }
    }
    if (statusFilter !== null) {
      if (statusPivotTruncated || !dims.has("status_pivot")) {
        const kind = cmcdBundleKind(file);
        const reason = statusPivotTruncated ? "truncated" : "missing";
        if (!warnedStatusPivot) {
          warnedStatusPivot = true;
          console.warn(`fla: cmcd status_pivot rejected kind=${kind} reason=${reason}`);
        }
        noteCmcdRejection(telemetry, "missing_parts", kind);
        const interval = clippedFileInterval(file, fromMs, toMs);
        offendingFiles.push({ file, interval });
        if (telemetry) telemetry.mergeMs += cmcdPerfNow() - mergeT0;
        if (!interval) {
          rawRecoveryImpossible = true;
          return;
        }
        if (!rawProbePromise) {
          rawProbePromise = fetchCmcdRawFilesForIntervals(source.fetchJson, [interval], signal)
            .then((raw) => raw !== null);
        }
        if (!(await rawProbePromise)) {
          rawRecoveryImpossible = true;
        }
        return;
      }
      mergePivotMaps(globalMaps, target);
      minSampleProb = Math.min(minSampleProb, decoded.minSampleProb);
      fileDimTotals.push(dims);
      fileStatusDimTotals.push({ sawStatusBucket, dims: statusDims });
    } else {
      minSampleProb = Math.min(minSampleProb, decoded.minSampleProb);
      fileDimTotals.push(dims);
    }
    if (telemetry) telemetry.mergeMs += cmcdPerfNow() - mergeT0;
  });

  if (statusFilter !== null && offendingFiles.length > 0) {
    if (rawRecoveryImpossible) return null;
    const rawIntervals: TimeInterval[] = [];
    for (const { interval } of offendingFiles) {
      if (!interval) return null;
      rawIntervals.push(interval);
    }
    const mergedIntervals = mergeTimeIntervals(rawIntervals);
    const planT0 = telemetry ? cmcdPerfNow() : 0;
    const rawFiles = await fetchCmcdRawFilesForIntervals(source.fetchJson, mergedIntervals, signal);
    if (telemetry) telemetry.planMs += cmcdPerfNow() - planT0;
    if (!rawFiles) return null;
    if (telemetry) telemetry.replanCount += 1;
    const residual = await accumulateCmcdRawResidual(
      source,
      rawFiles,
      mergedIntervals,
      statusFilter,
      globalMaps,
      signal,
      telemetry,
    );
    if (!residual) return null;
    minSampleProb = Math.min(minSampleProb, residual.minSampleProb);
    if (residual.sawMatchingRow) {
      const residualDims = new Map<string, number>([
        ["status_pivot", 1],
        ["bitrate_ladder", residual.brReqs],
        ["stream_type_dist", residual.stReqs],
      ]);
      if (residual.allSidCaptured) residualDims.set("cmcd_sid", residual.sidReqs);
      fileDimTotals.push(residualDims);
      fileStatusDimTotals.push({
        sawStatusBucket: true,
        dims: new Map([
          ["bitrate_ladder", residual.brReqs],
          ["stream_type_dist", residual.stReqs],
        ]),
      });
    }
  }

  const allFilesHaveDim = (name: string): { present: boolean; reqs: number } => {
    if (fileDimTotals.length === 0) return { present: false, reqs: 0 };
    let total = 0;
    for (const dims of fileDimTotals) {
      const v = dims.get(name);
      if (v === undefined) return { present: false, reqs: 0 };
      total += v;
    }
    return { present: true, reqs: total };
  };
  const finalMergeT0 = telemetry ? cmcdPerfNow() : 0;

  const overall = newBucketAgg();
  for (const agg of buckets.values()) {
    overall.reqs += agg.reqs;
    overall.sidHll.merge(agg.sidHll);
    overall.rebufferEvents += agg.rebufferEvents;
    overall.rebufferSidHll.merge(agg.rebufferSidHll);
    overall.hasBs += agg.hasBs;
    overall.hasSu += agg.hasSu;
    overall.hasOt += agg.hasOt;
    overall.hasBl += agg.hasBl;
    overall.hasBr += agg.hasBr;
    overall.hasMtp += agg.hasMtp;
    overall.hasCid += agg.hasCid;
    overall.brSum += agg.brSum;
    overall.brN += agg.brN;
    overall.tbSum += agg.tbSum;
    overall.tbN += agg.tbN;
    overall.blSum += agg.blSum;
    overall.blN += agg.blN;
    overall.mtpSum += agg.mtpSum;
    overall.mtpN += agg.mtpN;
    overall.vBrSum += agg.vBrSum;
    overall.vBrN += agg.vBrN;
    overall.vTbSum += agg.vTbSum;
    overall.vTbN += agg.vTbN;
    overall.vBlSum += agg.vBlSum;
    overall.vBlN += agg.vBlN;
    overall.utilSum += agg.utilSum;
    overall.utilN += agg.utilN;
    overall.utilAllSum += agg.utilAllSum;
    overall.utilAllN += agg.utilAllN;
    overall.startupRequests += agg.startupRequests;
    overall.suBlSum += agg.suBlSum;
    overall.suBlN += agg.suBlN;
    overall.suTtfbSum += agg.suTtfbSum;
    overall.suTtfbN += agg.suTtfbN;
    overall.vBlHist.merge(agg.vBlHist);
    overall.blHist.merge(agg.blHist);
    overall.vMtpHist.merge(agg.vMtpHist);
    overall.mtpHist.merge(agg.mtpHist);
  }

  const totalRequests = overall.reqs;
  const available = typeof params.available === "boolean" ? params.available : true;
  if (totalRequests === 0) return emptyCmcdAggregates(available);

  const activeSessions = Math.round(overall.sidHll.count());
  const rebufferSessions = Math.round(overall.rebufferSidHll.count());
  const sessionsKnown = allFilesHaveDim("cmcd_sid").present;
  const hasOt = overall.hasOt > 0;
  const has = (key: keyof Pick<BucketAgg, "hasBs" | "hasSu" | "hasBl" | "hasBr" | "hasMtp" | "hasCid">) =>
    overall[key] > 0;
  const hasBsEffective = has("hasBs") || has("hasBl");
  const hasSu = has("hasSu");
  const rebufferEvents = overall.rebufferEvents;
  const rebufferRate = totalRequests > 0 ? roundTo((rebufferEvents * 100) / totalRequests, 2) : 0;
  const avgBitrate = overall.brN > 0 ? overall.brSum / overall.brN : 0;
  const avgTopBitrate = overall.tbN > 0 ? overall.tbSum / overall.tbN : 0;
  const utilizationRatio = avgTopBitrate > 0 ? roundTo((avgBitrate * 100) / avgTopBitrate, 2) : 0;

  const bucketMs = Math.max(300, Math.min(14400, Math.floor(params.bucket_seconds ?? 300))) * 1000;
  const topN = Math.max(1, Math.min(100, Math.floor(params.top_n ?? 30)));
  const rebucketed = new Map<number, BucketAgg>();
  for (const [bMs, agg] of buckets) {
    const targetMs = Math.floor(bMs / bucketMs) * bucketMs;
    let dst = rebucketed.get(targetMs);
    if (!dst) {
      dst = newBucketAgg();
      rebucketed.set(targetMs, dst);
    }
    dst.reqs += agg.reqs;
    dst.sidHll.merge(agg.sidHll);
    dst.rebufferEvents += agg.rebufferEvents;
    dst.rebufferSidHll.merge(agg.rebufferSidHll);
    dst.hasBs += agg.hasBs;
    dst.hasSu += agg.hasSu;
    dst.brSum += agg.brSum;
    dst.brN += agg.brN;
    dst.tbSum += agg.tbSum;
    dst.tbN += agg.tbN;
    dst.blSum += agg.blSum;
    dst.blN += agg.blN;
    dst.mtpSum += agg.mtpSum;
    dst.mtpN += agg.mtpN;
    dst.vBrSum += agg.vBrSum;
    dst.vBrN += agg.vBrN;
    dst.vTbSum += agg.vTbSum;
    dst.vTbN += agg.vTbN;
    dst.vBlSum += agg.vBlSum;
    dst.vBlN += agg.vBlN;
    dst.utilSum += agg.utilSum;
    dst.utilN += agg.utilN;
    dst.utilAllSum += agg.utilAllSum;
    dst.utilAllN += agg.utilAllN;
    dst.startupRequests += agg.startupRequests;
    dst.suBlSum += agg.suBlSum;
    dst.suBlN += agg.suBlN;
    dst.suTtfbSum += agg.suTtfbSum;
    dst.suTtfbN += agg.suTtfbN;
    dst.vBlHist.merge(agg.vBlHist);
    dst.blHist.merge(agg.blHist);
    dst.vMtpHist.merge(agg.vMtpHist);
    dst.mtpHist.merge(agg.mtpHist);
  }

  const sortedBuckets = [...rebucketed.entries()].sort((a, b) => a[0] - b[0]);
  const newSessionCounts = new Map<number, number>();
  for (const s of sessions.values()) {
    const bMs = Math.floor(s.firstTs / bucketMs) * bucketMs;
    newSessionCounts.set(bMs, (newSessionCounts.get(bMs) ?? 0) + 1);
  }

  let peakViewers = 0;
  const sessions_ts: Record<string, unknown>[] = [];
  const buffer_health_ts: Record<string, unknown>[] = [];
  const bitrate_ts: Record<string, unknown>[] = [];
  const throughput_ts: Record<string, unknown>[] = [];
  const startup_ts: Record<string, unknown>[] = [];

  for (const [bMs, b] of sortedBuckets) {
    const tsIso = new Date(bMs).toISOString();
    const sess = Math.round(b.sidHll.count());
    const rebSess = Math.round(b.rebufferSidHll.count());
    if (sess > peakViewers) peakViewers = sess;
    const reqs = b.reqs;
    const rebuf = b.rebufferEvents;
    const encBrVal = hasOt ? (b.vBrN > 0 ? b.vBrSum / b.vBrN : null) : (b.brN > 0 ? b.brSum / b.brN : null);
    const topBrVal = hasOt ? (b.vTbN > 0 ? b.vTbSum / b.vTbN : null) : (b.tbN > 0 ? b.tbSum / b.tbN : null);
    const encBr = encBrVal ?? 0;
    const topBr = topBrVal ?? 0;
    const mtp = b.mtpN > 0 ? b.mtpSum / b.mtpN : 0;
    const blHist = hasOt ? b.vBlHist : b.blHist;
    const mtpHist = hasOt ? b.vMtpHist : b.mtpHist;
    const p10Buf = histQuantile(blHist, 0.1);
    const p50Buf = histQuantile(blHist, 0.5);
    const p95Buf = histQuantile(blHist, 0.95);
    const utilN = hasOt ? b.utilN : b.utilAllN;
    const utilSum = hasOt ? b.utilSum : b.utilAllSum;

    sessions_ts.push({
      bucket: tsIso,
      concurrent_sessions: sess,
      new_sessions: newSessionCounts.get(bMs) ?? 0,
      rebuffer_session_pct: hasBsEffective && sess > 0 ? roundTo((rebSess * 100) / sess, 2) : null,
      timestamp: tsIso,
      active_sessions: sess,
      rebuffer_events: rebuf,
      rebuffer_rate: reqs > 0 ? roundTo((rebuf * 100) / reqs, 2) : 0,
    });
    buffer_health_ts.push({
      bucket: tsIso,
      p50_buffer: p50Buf,
      p95_buffer: p95Buf,
      starvation_rate: hasBsEffective && reqs > 0 ? roundTo((rebuf * 100) / reqs, 2) : null,
      timestamp: tsIso,
      avg_buffer_ms: roundTo(b.blN > 0 ? b.blSum / b.blN : 0, 1),
      p10_buffer_ms: roundTo(p10Buf ?? 0, 1),
      p50_buffer_ms: roundTo(p50Buf ?? 0, 1),
      rebuffer_events: rebuf,
    });
    bitrate_ts.push({
      bucket: tsIso,
      avg_bitrate: round2(encBrVal),
      timestamp: tsIso,
      avg_encoded_bitrate: roundTo(encBr, 1),
      avg_top_bitrate: roundTo(topBr, 1),
      utilization_ratio: utilN > 0 ? roundTo(utilSum / utilN, 2) : null,
    });
    throughput_ts.push({
      bucket: tsIso,
      p50: histQuantile(mtpHist, 0.5),
      p95: histQuantile(mtpHist, 0.95),
      p99: histQuantile(mtpHist, 0.99),
      timestamp: tsIso,
      avg_throughput_kbps: roundTo(mtp, 1),
      avg_bitrate_kbps: roundTo(encBr, 1),
      headroom_ratio: encBr > 0 ? roundTo(mtp / encBr, 2) : 0,
    });
    startup_ts.push({
      bucket: tsIso,
      startup_ratio: hasSu && reqs > 0 ? roundTo((b.startupRequests * 100) / reqs, 2) : null,
      timestamp: tsIso,
      startup_requests: b.startupRequests,
      avg_startup_buffer_ms: roundTo(b.suBlN > 0 ? b.suBlSum / b.suBlN : 0, 1),
      avg_startup_ttfb_ms: roundTo(b.suTtfbN > 0 ? b.suTtfbSum / b.suTtfbN : 0, 2),
    });
  }

  const durationBucketCounts = new Map<string, number>();
  for (const label of CMCD_SESSION_DURATION_BUCKETS) durationBucketCounts.set(label, 0);
  let totalDurationSec = 0;
  for (const s of sessions.values()) {
    const dur = (s.lastTs - s.firstTs) / 1000;
    totalDurationSec += dur;
    const label = classifySessionDurationBucket(dur);
    durationBucketCounts.set(label, (durationBucketCounts.get(label) ?? 0) + 1);
  }
  const avgSessionDuration = sessions.size > 0 ? roundTo(totalDurationSec / sessions.size, 1) : 0;
  const session_duration_dist = CMCD_SESSION_DURATION_BUCKETS
    .filter((bucket) => durationBucketCounts.get(bucket))
    .map((bucket) => {
      const count = durationBucketCounts.get(bucket) ?? 0;
      return {
        bucket,
        duration_bucket: bucket,
        session_count: count,
        sessions: count,
        pct: sessions.size > 0 ? roundTo((count * 100) / sessions.size, 2) : 0,
      };
    });

  const top_content = !has("hasCid")
    ? []
    : [...contents.entries()]
        .map(([content_id, c]) => {
          const sess = Math.round(c.sidHll.count());
          const rebSess = Math.round(c.rebufferSidHll.count());
          const brAvg = hasOt ? (c.vBrN > 0 ? c.vBrSum / c.vBrN : null) : (c.brN > 0 ? c.brSum / c.brN : null);
          const blAvg = hasOt ? (c.vBlN > 0 ? c.vBlSum / c.vBlN : null) : (c.blN > 0 ? c.blSum / c.blN : null);
          return {
            content_id,
            sessions: sessionsKnown ? sess : null,
            session_count: sessionsKnown ? sess : null,
            requests: c.reqs,
            avg_bitrate_kbps: roundTo(brAvg ?? 0, 1),
            avg_bitrate: round2(brAvg),
            avg_buffer_length: round2(blAvg),
            rebuffer_rate: round2(sessionsKnown && hasBsEffective && sess > 0 ? (rebSess * 100) / sess : null),
          };
        })
        .sort((a, b) => (b.sessions ?? b.requests) - (a.sessions ?? a.requests) || a.content_id.localeCompare(b.content_id))
        .slice(0, topN);

  const rebuffer_by_country = !sessionsKnown || !hasBsEffective
    ? []
    : [...countries.entries()]
        .map(([country, c]) => {
          const sess = Math.round(c.sidHll.count());
          const rebSess = Math.round(c.rebufferSidHll.count());
          const mtpHist = hasOt ? c.vMtpHist : c.mtpHist;
          return {
            country,
            session_count: sess,
            median_throughput: histQuantile(mtpHist, 0.5),
            sessions: sess,
            requests: c.reqs,
            rebuffer_events: c.rebufferEvents,
            rebuffer_rate: round2(hasBsEffective && sess > 0 ? (rebSess * 100) / sess : null),
          };
        })
        .filter((row) => row.sessions > 0)
        .sort((a, b) => b.sessions - a.sessions || a.country.localeCompare(b.country))
        .slice(0, topN);

  await asnNamesReady;
  const rebuffer_by_asn = !sessionsKnown || !hasBsEffective
    ? []
    : [...asns.entries()]
        .map(([asn, a]) => {
          const sess = Math.round(a.sidHll.count());
          const rebSess = Math.round(a.rebufferSidHll.count());
          const rawName = (a.label ?? "").trim();
          const label = formatAsnDisplayLabel(asn, rawName);
          const as_name = rawName && !/^AS\d+$/i.test(rawName) ? rawName : label;
          const brAvg = hasOt ? (a.vBrN > 0 ? a.vBrSum / a.vBrN : null) : (a.brN > 0 ? a.brSum / a.brN : null);
          const blAvg = hasOt ? (a.vBlN > 0 ? a.vBlSum / a.vBlN : null) : (a.blN > 0 ? a.blSum / a.blN : null);
          return {
            asn,
            as_name,
            label,
            session_count: sess,
            avg_bitrate: round2(brAvg),
            avg_buffer_length: round2(blAvg),
            sessions: sess,
            requests: a.reqs,
            rebuffer_events: a.rebufferEvents,
            rebuffer_rate: round2(hasBsEffective && sess > 0 ? (rebSess * 100) / sess : null),
            avg_throughput_kbps: roundTo(a.mtpN > 0 ? a.mtpSum / a.mtpN : 0, 1),
          };
        })
        .filter((row) => row.sessions > 0)
        .sort((a, b) => b.sessions - a.sessions || a.asn - b.asn)
        .slice(0, topN);

  const object_type_dist = [...ots.entries()]
    .map(([object_type, reqs]) => ({
      object_type,
      request_count: reqs,
      requests: reqs,
      pct: totalRequests > 0 ? roundTo((reqs * 100) / totalRequests, 2) : 0,
    }))
    .sort((a, b) => b.requests - a.requests || a.object_type.localeCompare(b.object_type));

  const streaming_format_dist = [...sfs.entries()]
    .map(([format, s]) => ({
      format,
      streaming_format: format,
      session_count: sessionsKnown ? Math.round(s.sidHll.count()) : null,
      requests: s.reqs,
      pct: totalRequests > 0 ? roundTo((s.reqs * 100) / totalRequests, 2) : 0,
    }))
    .sort((a, b) => (b.session_count ?? b.requests) - (a.session_count ?? a.requests) || a.format.localeCompare(b.format));

  const statusDimMarker = (name: string): { present: boolean; reqs: number } => {
    if (fileStatusDimTotals.length === 0) return { present: false, reqs: 0 };
    let total = 0;
    for (const entry of fileStatusDimTotals) {
      const v = entry.dims.get(name);
      if (v !== undefined) {
        total += v;
      } else if (entry.sawStatusBucket) {
        return { present: false, reqs: 0 };
      }
    }
    return { present: true, reqs: total };
  };
  const ladderMarker =
    statusFilter !== null
      ? statusDimMarker("bitrate_ladder")
      : allFilesHaveDim("bitrate_ladder");
  const streamTypeMarker =
    statusFilter !== null
      ? statusDimMarker("stream_type_dist")
      : allFilesHaveDim("stream_type_dist");
  const needLadder = ladderMarker.present ? ladderMarker.reqs > 0 : overall.hasBr > 0;
  const needStreamType = streamTypeMarker.present ? streamTypeMarker.reqs > 0 : sfs.size > 0;
  const partialSections: CmcdAggregateSection[] = [];
  if (!params.sections?.length) {
    if (needLadder) partialSections.push("bitrate_ladder");
    if (needStreamType) partialSections.push("stream_type_dist");
  }

  const sampled = minSampleProb < 1;
  if (telemetry) telemetry.mergeMs += cmcdPerfNow() - finalMergeT0;
  return {
    available,
    has_data: true,
    _approx: true,
    _approx_note: sampled
      ? "Throughput percentiles are reconstructed from rollup histograms; counts and sums are inverse-probability estimates from sample_prob."
      : "Throughput percentiles are reconstructed from rollup histograms.",
    ...(sampled ? { sampling: { weighted: true, min_sample_prob: minSampleProb } } : {}),
    overview: {
      active_sessions: sessionsKnown ? activeSessions : null,
      peak_viewers: sessionsKnown ? peakViewers : null,
      avg_session_duration: sessionsKnown && sessions.size > 0 ? Math.round(totalDurationSec / sessions.size) : null,
      rebuffer_rate: sessionsKnown && hasBsEffective && activeSessions ? roundTo((rebufferSessions * 100) / activeSessions, 2) : null,
      avg_bitrate: round2(hasOt ? (overall.vBrN > 0 ? overall.vBrSum / overall.vBrN : null) : (overall.brN > 0 ? overall.brSum / overall.brN : null)),
      avg_buffer_length: round2(hasOt ? (overall.vBlN > 0 ? overall.vBlSum / overall.vBlN : null) : (overall.blN > 0 ? overall.blSum / overall.blN : null)),
      median_throughput: histQuantile(hasOt ? overall.vMtpHist : overall.mtpHist, 0.5),
    },
    summary: {
      active_sessions: sessionsKnown ? activeSessions : null,
      total_requests: totalRequests,
      rebuffer_events: rebufferEvents,
      rebuffer_rate: rebufferRate,
      avg_bitrate_kbps: roundTo(avgBitrate, 1),
      avg_buffer_ms: roundTo(overall.blN > 0 ? overall.blSum / overall.blN : 0, 1),
      avg_throughput_kbps: roundTo(overall.mtpN > 0 ? overall.mtpSum / overall.mtpN : 0, 1),
      peak_viewers: sessionsKnown ? peakViewers : null,
      avg_session_duration: sessionsKnown ? avgSessionDuration : null,
      utilization_ratio: utilizationRatio,
    },
    ...padCmcdTimeseries(
      {
        sessions_ts: sessionsKnown ? sessions_ts : [],
        buffer_health_ts: has("hasBl") ? buffer_health_ts : [],
        bitrate_ts: has("hasBr") ? bitrate_ts : [],
        throughput_ts: has("hasMtp") ? throughput_ts : [],
        startup_ts: hasSu ? startup_ts : [],
      },
      params.start_time,
      params.end_time,
      bucketMs,
    ),
    top_content,
    rebuffer_by_country,
    rebuffer_by_asn,
    object_type_dist,
    streaming_format_dist,
    session_duration_dist: sessionsKnown ? session_duration_dist : [],
    bitrate_ladder: [],
    stream_type_dist: [],
    partial_sections: partialSections,
  };
}
