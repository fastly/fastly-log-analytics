import { abortError } from "./abort";
import { parquetMetadata } from "hyparquet";
import { refStem } from "./bots/ref-stem";
import { joinSharedWork } from "./shared-work";
import { fetchLanes, rawLaneForBytes } from "./fetch-lanes";
import type { FileSource } from "./dashboard/engine";
import { Hll } from "./dashboard/hll";
import { fetchManifest, filesOverlapping, IncompleteManifestError, type ManifestFile } from "./dashboard/manifest";
import { readColumns } from "./dashboard/parquet";
import { projectedReader, wholeFileIdentity } from "./dashboard/projected-read";
import { DEFAULT_RESIDUAL_MAX_BYTES, mergeTimeIntervals, type TimeInterval } from "./dashboard/rollup-query";
import type { SummaryProjectionSource, SummarySpec } from "./dashboard/summary-projection";
import type { CloudDimensionBreakdownSpec } from "./breakdowns";
import {
  SECURITY_CONN_REUSE_BUCKETS,
  SECURITY_CONN_REUSE_LAST,
  SECURITY_DIMENSION_BREAKDOWNS,
  bucketOf,
  SECURITY_REQ_HEADER_BUCKETS,
  SECURITY_REQ_HEADER_LAST,
  type SecuritySectionName,
} from "./security";
import type { SecurityFilteredSec, SecuritySummary } from "./security-rollup";

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
const FIVE_MINUTES_MS = 300_000;
const MINUTE_MS = 60_000;
const PROXY_ROW_LIMIT = 5000;
const FILTERED_SEC_STATUS_K = 16;
const FILTERED_SEC_GROUP_KEYS = [
  "filtered_sec/status:overview_bw",
  "filtered_sec/status:req_header_size",
  "filtered_sec/status:conn_reuse",
  "filtered_sec/status:header_ip",
  "filtered_sec/status:bot_ua",
  "filtered_sec/status:tls_ciphers_sha_ip",
  "filtered_sec/status:tls_cipher_ip",
  "filtered_sec/status:ref_stem_ip",
] as const;
const RESIDUAL_READ_CONCURRENCY = 8;

async function fetchResidualFile(
  source: SummaryProjectionSource,
  file: ManifestFile,
  signal: AbortSignal,
  assertActive: () => void,
): Promise<ArrayBuffer> {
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
  assertActive();
  return (
    hasWhole
      ? await source.fetchFile(file.key, signal, fetchMode)
      : await fetchLanes.run(
          lane,
          () => {
            assertActive();
            return source.fetchFile(file.key, signal, fetchMode);
          },
          signal,
        )
  ).bytes;
}

let securityResidualEpoch = 0;
type ResidualResult = { key: string; summary: SecuritySummary; covers?: ManifestFile[] }[];
type InflightResidual = {
  epoch: number;
  wanted: ReadonlySet<string>;
  controller: AbortController;
  waiters: number;
  settled: boolean;
  promise: Promise<ResidualResult>;
};
type PendingResidualBatch = {
  epoch: number;
  source: SummaryProjectionSource;
  files: readonly ManifestFile[];
  fromMs: number;
  toMs: number;
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>;
  waiters: Array<{
    wanted: string[];
    cancelled: boolean;
    signal: AbortSignal;
    assertActive: () => void;
    resolve: (value: ResidualResult) => void;
    reject: (error: unknown) => void;
    cleanupAbort?: () => void;
  }>;
};
const pendingResidualBatches = new Map<string, PendingResidualBatch>();
const inflightResiduals = new Map<string, InflightResidual[]>();

export function clearSecurityResidualCache(): void {
  securityResidualEpoch += 1;
  for (const batch of pendingResidualBatches.values()) {
    for (const waiter of batch.waiters) {
      if (!waiter.cancelled) {
        waiter.cancelled = true;
        waiter.cleanupAbort?.();
        waiter.reject(abortError());
      }
    }
  }
  pendingResidualBatches.clear();
  for (const list of inflightResiduals.values()) {
    for (const entry of list) {
      entry.controller.abort(abortError());
    }
  }
  inflightResiduals.clear();
}

/** Maximum total listed bytes of unsummarized raw files rolled up on the client for /security. */
export const SECURITY_RESIDUAL_MAX_BYTES = DEFAULT_RESIDUAL_MAX_BYTES;

const CUSTOM_FALLBACK_COLUMNS = [
  "client_ip",
  "proxy_type",
  "waf_logged_rules",
  "waf_blocked_rules",
  "is_bot",
] as const;

const BREAKDOWN_SPECS: readonly CloudDimensionBreakdownSpec[] = Object.values(SECURITY_DIMENSION_BREAKDOWNS);
const BREAKDOWN_FIELDS = BREAKDOWN_SPECS.map((s) => s.field);
const TRACKED_FIELDS = [...new Set([...BREAKDOWN_FIELDS, "conn_requests", "p_type", "is_ipv6", "ua"])];

const unicodeLower = (s: string) => s.toLowerCase();

function verifiedBot(sig: string): string | null {
  if (!sig.toUpperCase().includes("VERIFIED-BOT.")) return null;
  return sig.includes("VERIFIED-BOT.") ? sig.replaceAll("VERIFIED-BOT.", "") : sig;
}

export function toNum(v: unknown): number | null {
  if (typeof v === "bigint") return Number(v);
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  if (v instanceof Date) return v.getTime();
  if (typeof v === "string" && v !== "") {
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

function toStr(v: unknown): string | null {
  if (v == null) return null;
  return String(v);
}

/** Raw columns required to build the residual `SecuritySummary` rows for `spec`. */
export function securityResidualColumns(spec?: SummarySpec | null): string[] {
  const cols = new Set<string>(["timestamp", "ts_ms", ...CUSTOM_FALLBACK_COLUMNS]);
  const has = (group: string) => !spec || spec.groups.has(group);
  if (has("overview")) cols.add("resp_bytes");
  if (has("all_fields")) {
    const allowed = spec?.fields?.get("all_fields");
    if (allowed) {
      for (const f of TRACKED_FIELDS) {
        if (allowed.has(f)) cols.add(f);
      }
    } else {
      for (const f of TRACKED_FIELDS) cols.add(f);
    }
  }
  if (has("all_fields_ip")) {
    const allowedIp = spec?.fields?.get("all_fields_ip");
    if (allowedIp) {
      for (const s of BREAKDOWN_SPECS) {
        if (s.includeUniqIp && allowedIp.has(s.field)) {
          cols.add(s.field);
          cols.add("ip");
        }
      }
      if (allowedIp.has("_ref_stem")) {
        cols.add("ip");
        cols.add("ua");
        cols.add("referer");
      }
    } else {
      for (const s of BREAKDOWN_SPECS) {
        if (s.includeUniqIp) cols.add(s.field);
      }
      cols.add("ip");
      if (!spec) {
        cols.add("ua");
        cols.add("referer");
      }
    }
  }
  if (has("bins")) {
    cols.add("req_header_bytes");
    cols.add("waf_sig");
  }
  if (has("header_ip")) {
    cols.add("ip");
    cols.add("req_header_bytes");
  }
  if (has("bot_ua")) {
    cols.add("ua");
    cols.add("resp_bytes");
    cols.add("ip");
  }
  if (has("tls_fp")) {
    cols.add("ja3");
    cols.add("ja4");
    cols.add("p_type");
    cols.add("country");
  }
  if (has("proxy")) {
    for (const c of ["ip", "asn", "rtt_min", "tcpi_min_rtt", "tcp_rtt", "tcpi_rtt", "lat", "lon", "pop"]) {
      cols.add(c);
    }
  }
  if (has("filtered_sec")) {
    for (const c of [
      "status",
      "resp_bytes",
      "req_header_bytes",
      "conn_requests",
      "ip",
      "ua",
      "referer",
      "tls_ciphers_sha",
      "tls_cipher",
    ]) {
      cols.add(c);
    }
  }
  return [...cols];
}

function emptyFilteredSec(): SecurityFilteredSec {
  return {
    overview: new Map(),
    reqHeaderBins: new Map(),
    connReuseBins: new Map(),
    headerIp: new Map(),
    botUa: new Map(),
    ipSketches: new Map(),
  };
}

function getOrCreate<K, V>(map: Map<K, V>, key: K, create: () => V): V {
  let entry = map.get(key);
  if (!entry) {
    entry = create();
    map.set(key, entry);
  }
  return entry;
}

function addFilteredSecIpSketch(
  fs: SecurityFilteredSec,
  field: string,
  status: string,
  key: string,
  ip: string,
): void {
  const byStatus = getOrCreate(fs.ipSketches, field, () => new Map<string, Map<string, Hll>>());
  const byKey = getOrCreate(byStatus, status, () => new Map<string, Hll>());
  let hll = byKey.get(key);
  if (!hll) {
    hll = new Hll();
    byKey.set(key, hll);
  }
  hll.add(ip);
}

export function matchesStatus(rawStatus: unknown, statusFilter: string): boolean {
  if (rawStatus == null) return false;
  if (typeof rawStatus === "bigint") return rawStatus.toString() === statusFilter;
  if (typeof rawStatus === "number") {
    return Number.isFinite(rawStatus) && Number.isInteger(rawStatus) && String(rawStatus) === statusFilter;
  }
  return String(rawStatus) === statusFilter;
}

type HourAcc = {
  summary: SecuritySummary;
  minuteSet: Set<number>;
  proxyTotal: number;
  covers: Map<string, ManifestFile>;
};

function createHourAcc(trackFilteredSec: boolean): HourAcc {
  const groups = new Set(["bins/conn_reuse", "header_ip/ip", "bot_ua/ua", "proxy/sample", "tls_fp/fp", "tls_fp/fp_country"]);
  if (trackFilteredSec) {
    for (const key of FILTERED_SEC_GROUP_KEYS) groups.add(key);
  }
  return {
    summary: {
      requests: 0,
      minutes: [],
      bins: new Map(),
      binsCut: new Set(),
      fields: new Map(),
      totals: new Map([["_ref_stem", { count: 0, truncated: false }]]),
      ...(trackFilteredSec ? { filteredSec: emptyFilteredSec() } : {}),
      ipSketches: new Map(),
      hasFieldIpTotals: true,
      ipTotals: new Map(),
      ipCoverage: new Map(),
      groups,
      groupsCut: new Set(),
      bandwidth: 0,
      headerIp: new Map(),
      botUa: new Map(),
      fp: new Map(),
      fpCountry: new Map(),
      proxy: new Map(),
    },
    minuteSet: new Set(),
    proxyTotal: 0,
    covers: new Map(),
  };
}

function incField(summary: SecuritySummary, field: string, value: string): void {
  let values = summary.fields.get(field);
  if (!values) {
    values = new Map();
    summary.fields.set(field, values);
  }
  values.set(value, (values.get(value) ?? 0) + 1);
  const total = summary.totals.get(field) ?? { count: 0, truncated: false };
  total.count += 1;
  summary.totals.set(field, total);
}

function addIpSketch(summary: SecuritySummary, field: string, key: string, ip: string): void {
  let byKey = summary.ipSketches.get(field);
  if (!byKey) {
    byKey = new Map();
    summary.ipSketches.set(field, byKey);
  }
  let hll = byKey.get(key);
  if (!hll) {
    hll = new Hll();
    byKey.set(key, hll);
  }
  hll.add(ip);
}

function incBin(summary: SecuritySummary, field: string, value: string, bucket: number): void {
  let values = summary.bins.get(field);
  if (!values) {
    values = new Map();
    summary.bins.set(field, values);
  }
  let byBucket = values.get(value);
  if (!byBucket) {
    byBucket = new Map();
    values.set(value, byBucket);
  }
  byBucket.set(bucket, (byBucket.get(bucket) ?? 0) + 1);
}

function residualBatchKey(
  source: SummaryProjectionSource,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>,
): string {
  const filesKey = files.map((f) => `${f.key}@${f.etag ?? f.size}`).join("\n");
  const windowsKey = residualWindows
    ? [...residualWindows.entries()]
        .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
        .map(([k, ivs]) => `${k}:${ivs.map((iv) => `${iv.startMs}-${iv.endMs}`).join(",")}`)
        .join("|")
    : "";
  return `${securityResidualEpoch}\0${source.cacheScope ?? "default"}\0${fromMs}\0${toMs}\0${filesKey}\0${windowsKey}`;
}

export function awaitSharedResidual(
  active: InflightResidual,
  signal: AbortSignal,
  assertActive: () => void,
): Promise<ResidualResult> {
  return joinSharedWork(active, signal, { beforeResolve: assertActive });
}

function findInflightResidual(key: string, epoch: number, wanted: readonly string[]): InflightResidual | undefined {
  const list = inflightResiduals.get(key);
  if (!list) return undefined;
  return list.find(
    (entry) =>
      entry.epoch === epoch &&
      !entry.settled &&
      !entry.controller.signal.aborted &&
      wanted.every((col) => entry.wanted.has(col)),
  );
}

function launchSharedResidual(
  key: string,
  epoch: number,
  source: SummaryProjectionSource,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  wanted: string[],
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>,
): InflightResidual {
  const controller = new AbortController();
  const assertSharedActive = () => {
    controller.signal.throwIfAborted();
    if (epoch !== securityResidualEpoch) throw abortError();
  };
  const created: InflightResidual = {
    epoch,
    wanted: new Set(wanted),
    controller,
    waiters: 0,
    settled: false,
    promise: undefined as unknown as Promise<ResidualResult>,
  };
  created.promise = executeReadSecurityResidual(
    source,
    files,
    fromMs,
    toMs,
    wanted,
    controller.signal,
    assertSharedActive,
    residualWindows,
  ).finally(() => {
    created.settled = true;
    const list = inflightResiduals.get(key);
    if (!list) return;
    const next = list.filter((entry) => entry !== created);
    if (next.length === 0) inflightResiduals.delete(key);
    else inflightResiduals.set(key, next);
  });
  const list = inflightResiduals.get(key) ?? [];
  list.push(created);
  inflightResiduals.set(key, list);
  return created;
}

function flushResidualBatch(key: string, batch: PendingResidualBatch): void {
  if (pendingResidualBatches.get(key) !== batch) return;
  pendingResidualBatches.delete(key);
  const active = batch.waiters.filter((waiter) => {
    waiter.cleanupAbort?.();
    return !waiter.cancelled && !waiter.signal.aborted;
  });
  if (active.length === 0) return;
  if (batch.epoch !== securityResidualEpoch) {
    const err = abortError();
    active.forEach((waiter) => waiter.reject(err));
    return;
  }
  const mergedWanted = [...new Set(active.flatMap((waiter) => waiter.wanted))];
  const shared =
    findInflightResidual(key, batch.epoch, mergedWanted) ??
    launchSharedResidual(
      key,
      batch.epoch,
      batch.source,
      batch.files,
      batch.fromMs,
      batch.toMs,
      mergedWanted,
      batch.residualWindows,
    );
  for (const waiter of active) {
    awaitSharedResidual(shared, waiter.signal, waiter.assertActive).then(waiter.resolve, waiter.reject);
  }
}

/**
 * Reads unsummarized residual raw Parquet files using column/row-group projection
 * and accumulates them into per-UTC-hour `SecuritySummary` entries so hourly
 * sections (including `ipv6_adoption`) remain exact across hour boundaries.
 */
export async function readSecurityResidual(
  source: SummaryProjectionSource,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null | undefined,
  signal: AbortSignal,
  assertActive: () => void,
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>,
): Promise<ResidualResult> {
  if (files.length === 0) return [];
  assertActive();
  const wanted = securityResidualColumns(spec);
  const epoch = securityResidualEpoch;
  const key = residualBatchKey(source, files, fromMs, toMs, residualWindows);
  const existing = findInflightResidual(key, epoch, wanted);
  if (existing) {
    return awaitSharedResidual(existing, signal, assertActive);
  }
  let batch = pendingResidualBatches.get(key);
  if (!batch) {
    batch = { epoch, source, files, fromMs, toMs, residualWindows, waiters: [] };
    pendingResidualBatches.set(key, batch);
    queueMicrotask(() => flushResidualBatch(key, batch!));
  }
  return new Promise((resolve, reject) => {
    const waiter: PendingResidualBatch["waiters"][number] = {
      wanted,
      cancelled: false,
      signal,
      assertActive,
      resolve,
      reject,
    };
    const onAbort = () => {
      if (waiter.cancelled) return;
      waiter.cancelled = true;
      reject(signal.reason ?? abortError());
    };
    signal.addEventListener("abort", onAbort, { once: true });
    waiter.cleanupAbort = () => signal.removeEventListener("abort", onAbort);
    batch!.waiters.push(waiter);
  });
}

async function executeReadSecurityResidual(
  source: SummaryProjectionSource,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  wanted: readonly string[],
  signal: AbortSignal,
  assertActive: () => void,
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>,
): Promise<ResidualResult> {
  const wholeProject = !residualWindows && source.fetchRange
    ? projectedReader(source, wanted, signal, { fromMs, toMs })
    : null;
  const trackFilteredSec = wanted.includes("status");
  const byHour = new Map<number, HourAcc>();
  const getHour = (hourMs: number) => {
    let acc = byHour.get(hourMs);
    if (!acc) {
      acc = createHourAcc(trackFilteredSec);
      byHour.set(hourMs, acc);
    }
    return acc;
  };

  let added = Promise.resolve();
  let hasDecodeError = false;
  let firstDecodeError: unknown;
  let next = 0;
  let fileSeq = 0;

  const accumulate = async (
    bytes: ArrayBuffer,
    seq: number,
    intervals: readonly TimeInterval[],
    file: ManifestFile,
  ) => {
    const schemaNames = new Set(parquetMetadata(bytes).schema.map((s) => s.name));
    const presentCustom = CUSTOM_FALLBACK_COLUMNS.filter((c) => schemaNames.has(c));
    const colsToRead = wanted.filter((c) => schemaNames.has(c));
    const { rows, columns } = await readColumns(bytes, colsToRead);
    const tsCol = columns.get("timestamp");
    const tsMsCol = columns.get("ts_ms");
    const statusCol = columns.get("status");
    const ipCol = columns.get("ip");
    const breakdownCols = BREAKDOWN_SPECS.map((s) => ({ spec: s, col: columns.get(s.field) }));
    const tlsShaCol = columns.get("tls_ciphers_sha");
    const tlsCipherCol = columns.get("tls_cipher");
    const connCol = columns.get("conn_requests");
    const pTypeCol = columns.get("p_type");
    const ipv6Col = columns.get("is_ipv6");
    const uaCol = columns.get("ua");
    const refCol = columns.get("referer");
    const reqHdrCol = columns.get("req_header_bytes");
    const wafSigCol = columns.get("waf_sig");
    const respBytesCol = columns.get("resp_bytes");
    const ja3Col = columns.get("ja3");
    const ja4Col = columns.get("ja4");
    const countryCol = columns.get("country");
    const asnCol = columns.get("asn");
    const rttMinCol = columns.get("rtt_min");
    const tcpiMinRttCol = columns.get("tcpi_min_rtt");
    const tcpRttCol = columns.get("tcp_rtt");
    const tcpiRttCol = columns.get("tcpi_rtt");
    const latCol = columns.get("lat");
    const lonCol = columns.get("lon");
    const popCol = columns.get("pop");

    const touchedHours = new Set<HourAcc>();
    for (let i = 0; i < rows; i++) {
      const ts = toNum(tsCol?.[i]) ?? toNum(tsMsCol?.[i]);
      if (ts === null || !intervals.some((iv) => ts >= iv.startMs && ts < iv.endMs)) continue;
      const hourMs = Math.floor(ts / HOUR_MS) * HOUR_MS;
      const acc = getHour(hourMs);
      touchedHours.add(acc);
      const s = acc.summary;

      s.requests += 1;
      acc.minuteSet.add(Math.floor(ts / MINUTE_MS) * MINUTE_MS);
      const respBytes = toNum(respBytesCol?.[i]) ?? 0;
      s.bandwidth += respBytes;

      const ip = toStr(ipCol?.[i]) ?? "";
      for (const { spec, col } of breakdownCols) {
        const val = toStr(col?.[i]);
        if (val !== null) {
          incField(s, spec.field, val);
          if (spec.includeUniqIp) {
            const addIp = val !== "" && ip !== "" ? 1 : 0;
            if (addIp) {
              addIpSketch(s, spec.field, val, ip);
            }
            s.ipTotals?.set(spec.field, (s.ipTotals.get(spec.field) ?? 0) + addIp);
            s.ipCoverage.set(spec.field, true);
          }
        }
      }
      const bucket5m = Math.floor(ts / FIVE_MINUTES_MS) * FIVE_MINUTES_MS;
      const conn = toNum(connCol?.[i]);
      if (conn !== null && conn > 0) {
        incBin(s, "conn_reuse", bucketOf(conn, SECURITY_CONN_REUSE_BUCKETS, SECURITY_CONN_REUSE_LAST), bucket5m);
      }
      const pType = toStr(pTypeCol?.[i]);
      if (pType !== null) incField(s, "p_type", pType);
      const isIpv6 = toStr(ipv6Col?.[i]);
      if (isIpv6 !== null) incField(s, "is_ipv6", isIpv6);
      const ua = toStr(uaCol?.[i]);
      if (ua !== null) {
        incField(s, "ua", ua);
        if (ua !== "") {
          const entry = s.botUa.get(ua) ?? { bytes: 0, requests: 0, withIp: 0 };
          entry.bytes += respBytes;
          entry.requests += 1;
          if (ip !== "") entry.withIp += 1;
          s.botUa.set(ua, entry);
        }
      }

      const stem = refStem(ip, ua ?? "", toStr(refCol?.[i]) ?? "", unicodeLower);
      if (stem !== null) {
        incField(s, "_ref_stem", stem);
        addIpSketch(s, "_ref_stem", stem, ip);
      }

      const reqHdr = toNum(reqHdrCol?.[i]);
      if (reqHdr !== null && reqHdr > 0) {
        incBin(s, "req_header_size", bucketOf(reqHdr, SECURITY_REQ_HEADER_BUCKETS, SECURITY_REQ_HEADER_LAST), bucket5m);
        if (ip !== "") {
          s.headerIp.set(ip, Math.max(s.headerIp.get(ip) ?? -Infinity, reqHdr));
        }
      }

      const wafSig = toStr(wafSigCol?.[i]);
      if (wafSig) {
        const bot = verifiedBot(wafSig);
        if (bot !== null) incBin(s, "verified_bot", bot, bucket5m);
      }

      const ja3 = toStr(ja3Col?.[i]);
      const ja4 = toStr(ja4Col?.[i]);
      const fp = (ja3 && ja3 !== "" ? ja3 : null) ?? (ja4 && ja4 !== "" ? ja4 : null);
      if (fp) {
        const entry = s.fp.get(fp) ?? { requests: 0, proxied: 0 };
        entry.requests += 1;
        if (pType && pType !== "") entry.proxied += 1;
        s.fp.set(fp, entry);
        const country = toStr(countryCol?.[i]);
        if (country && country !== "") {
          const key = JSON.stringify([fp, country]);
          s.fpCountry.set(key, (s.fpCountry.get(key) ?? 0) + 1);
        }
      }

      const rttMin = toNum(rttMinCol?.[i]) ?? toNum(tcpiMinRttCol?.[i]);
      if (rttMin !== null) {
        acc.proxyTotal += 1;
        s.proxyTotalRows = (s.proxyTotalRows ?? 0) + 1;
        if (s.proxy.size < PROXY_ROW_LIMIT) {
          const sampleKey = `${ts}:${seq}:${i}`;
          s.proxy.set(sampleKey, {
            ip: ipCol?.[i] ?? null,
            asn: asnCol?.[i] ?? null,
            rtt_min: rttMin,
            tcp_rtt: toNum(tcpRttCol?.[i]) ?? toNum(tcpiRttCol?.[i]),
            lat: toNum(latCol?.[i]),
            lon: toNum(lonCol?.[i]),
            pop: popCol?.[i] ?? null,
          });
        } else {
          s.groupsCut.add("proxy/sample");
        }
      }

      if (s.filteredSec) {
        const rawStatus = statusCol?.[i];
        const statusStr = rawStatus == null ? null : String(rawStatus);
        if (statusStr !== null && statusStr !== "") {
          const fs = s.filteredSec;
          const ov = fs.overview.get(statusStr) ?? { requests: 0, bandwidth: 0 };
          ov.requests += 1;
          ov.bandwidth += respBytes;
          fs.overview.set(statusStr, ov);
          if (reqHdr !== null) {
            const label = bucketOf(reqHdr, SECURITY_REQ_HEADER_BUCKETS, SECURITY_REQ_HEADER_LAST);
            const bins = getOrCreate(fs.reqHeaderBins, statusStr, () => new Map<string, number>());
            bins.set(label, (bins.get(label) ?? 0) + 1);
            if (ip !== "") {
              const ips = getOrCreate(fs.headerIp, statusStr, () => new Map<string, number>());
              ips.set(ip, Math.max(ips.get(ip) ?? -Infinity, reqHdr));
            }
          }
          if (conn !== null && conn > 0) {
            const label = bucketOf(conn, SECURITY_CONN_REUSE_BUCKETS, SECURITY_CONN_REUSE_LAST);
            const bins = getOrCreate(fs.connReuseBins, statusStr, () => new Map<string, number>());
            bins.set(label, (bins.get(label) ?? 0) + 1);
          }
          if (ua !== null && ua !== "") {
            const uas = getOrCreate(
              fs.botUa,
              statusStr,
              () => new Map<string, { bytes: number; requests: number; withIp: number }>(),
            );
            const entry = uas.get(ua) ?? { bytes: 0, requests: 0, withIp: 0 };
            entry.bytes += respBytes;
            entry.requests += 1;
            if (ip !== "") entry.withIp += 1;
            uas.set(ua, entry);
          }
          if (ip !== "") {
            const sha = toStr(tlsShaCol?.[i]);
            if (sha !== null && sha !== "") {
              addFilteredSecIpSketch(fs, "tls_ciphers_sha", statusStr, sha, ip);
            }
            const cipher = toStr(tlsCipherCol?.[i]);
            if (cipher !== null && cipher !== "") {
              addFilteredSecIpSketch(fs, "tls_cipher", statusStr, cipher, ip);
            }
            if (stem !== null) {
              addFilteredSecIpSketch(fs, "_ref_stem", statusStr, stem, ip);
            }
          }
        }
      }
    }

    // Record custom fallback columns present in the raw schema so callers fall back to DuckDB.
    for (const custom of presentCustom) {
      const col = columns.get(custom);
      let nonNull = 0;
      if (col) {
        for (let i = 0; i < rows; i++) {
          if (col[i] != null) nonNull += 1;
        }
      }
      for (const acc of touchedHours) {
        const prev = acc.summary.totals.get(custom) ?? { count: 0, truncated: false };
        prev.count += nonNull;
        acc.summary.totals.set(custom, prev);
      }
    }
    for (const [hourMs, acc] of byHour) {
      if (!touchedHours.has(acc)) continue;
      for (const iv of intervals) {
        const clippedStart = Math.max(iv.startMs, hourMs);
        const clippedEnd = Math.min(iv.endMs, hourMs + HOUR_MS);
        if (clippedEnd <= clippedStart) continue;
        const coverKey = `${file.key}\0${clippedStart}\0${clippedEnd}`;
        if (!acc.covers.has(coverKey)) {
          acc.covers.set(coverKey, {
            ...file,
            start: new Date(clippedStart).toISOString(),
            end: new Date(clippedEnd).toISOString(),
            row_group_spans: undefined,
          });
        }
      }
    }
  };

  const worker = async () => {
    let prevAdd: Promise<void> = Promise.resolve();
    while (next < files.length) {
      const file = files[next++];
      const seq = fileSeq++;
      assertActive();
      const intervals = residualWindows
        ? (residualWindows.get(file.key) ?? [{ startMs: fromMs, endMs: toMs }])
        : [{ startMs: fromMs, endMs: toMs }];
      if (intervals.length === 0) continue;
      let bytes: ArrayBuffer;
      if (source.fetchRange && file.size > 0) {
        const project = wholeProject ?? projectedReader(source, wanted, signal, {
          fromMs: intervals[0].startMs,
          toMs: intervals[intervals.length - 1].endMs,
          intervals,
        });
        const projected = await project(file);
        if (projected.empty) continue;
        bytes = (await projected.read()).bytes;
      } else {
        bytes = await fetchResidualFile(source, file, signal, assertActive);
      }
      assertActive();
      await prevAdd;
      if (hasDecodeError) throw firstDecodeError;
      const add = added.then(() => {
        if (hasDecodeError) return;
        assertActive();
        return accumulate(bytes, seq, intervals, file);
      }).catch((err) => {
        if (!hasDecodeError) {
          hasDecodeError = true;
          firstDecodeError = err;
        }
      });
      added = add;
      prevAdd = add;
      assertActive();
    }
  };

  await Promise.all(
    Array.from({ length: Math.min(RESIDUAL_READ_CONCURRENCY, files.length) }, worker),
  );
  await added;
  assertActive();
  if (hasDecodeError) throw firstDecodeError;

  return [...byHour.entries()]
    .sort(([a], [b]) => a - b)
    .map(([hourMs, acc]) => {
      acc.summary.minutes = [...acc.minuteSet].sort((a, b) => a - b);
      if (acc.summary.filteredSec && acc.summary.filteredSec.overview.size > FILTERED_SEC_STATUS_K) {
        for (const key of FILTERED_SEC_GROUP_KEYS) acc.summary.groupsCut.add(key);
      }
      return {
        key: `residual:${hourMs}`,
        summary: acc.summary,
        covers: [...acc.covers.values()],
      };
    });
}

type RawSource = SummaryProjectionSource & Partial<Pick<FileSource, "fetchJson">>;

const isoFloor = (ms: number) => new Date(Math.floor(ms / 1000) * 1000).toISOString();
const isoCeil = (ms: number) => new Date(Math.ceil(ms / 1000) * 1000).toISOString();

function subtractTimeIntervals(
  intervals: readonly TimeInterval[],
  covered: readonly TimeInterval[],
): TimeInterval[] {
  const mergedNeeded = mergeTimeIntervals(intervals);
  const mergedCovered = mergeTimeIntervals(covered);
  if (!mergedNeeded.length || !mergedCovered.length) return mergedNeeded;
  const out: TimeInterval[] = [];
  let ci = 0;
  for (const iv of mergedNeeded) {
    let cursor = iv.startMs;
    while (ci < mergedCovered.length && mergedCovered[ci].endMs <= cursor) ci++;
    for (let j = ci; j < mergedCovered.length && mergedCovered[j].startMs < iv.endMs; j++) {
      if (mergedCovered[j].startMs > cursor) {
        out.push({ startMs: cursor, endMs: mergedCovered[j].startMs });
      }
      cursor = Math.max(cursor, mergedCovered[j].endMs);
      if (cursor >= iv.endMs) break;
    }
    if (cursor < iv.endMs) out.push({ startMs: cursor, endMs: iv.endMs });
  }
  return out;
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

async function fetchRawFilesForIntervals(
  fetchJson: FileSource["fetchJson"],
  intervals: readonly TimeInterval[],
  signal?: AbortSignal,
): Promise<ManifestFile[] | null> {
  const chunks = splitIntervalsByDay(intervals);
  if (!chunks.length) return [];
  const results = await Promise.all(
    chunks.map(async (chunk) => {
      try {
        const raw = await fetchManifest(
          fetchJson,
          isoFloor(chunk.startMs),
          isoCeil(chunk.endMs),
          signal,
        );
        return raw.complete ? raw.files : null;
      } catch (error) {
        if (error instanceof IncompleteManifestError) return null;
        throw error;
      }
    }),
  );
  if (results.some((files) => files === null)) return null;
  const rawByKey = new Map<string, ManifestFile>();
  for (const files of results) {
    for (const file of files!) rawByKey.set(file.key, file);
  }
  return [...rawByKey.values()];
}

function coveredSpansOfFile(file: ManifestFile): TimeInterval[] {
  if (Array.isArray(file.row_group_spans) && file.row_group_spans.length > 0) {
    return file.row_group_spans
      .filter(([lo, hi]) => Number.isFinite(lo) && Number.isFinite(hi) && hi >= lo)
      .map(([lo, hi]) => ({ startMs: lo, endMs: hi + 1 }));
  }
  const s = Date.parse(file.start);
  const e = Date.parse(file.end);
  return Number.isFinite(s) && Number.isFinite(e) && e > s ? [{ startMs: s, endMs: e }] : [];
}

async function resolveRawWorkForCovers(
  source: RawSource,
  entries: readonly { covers?: readonly ManifestFile[] }[],
  rawFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  signal: AbortSignal,
): Promise<Map<number, Array<{ file: ManifestFile; intervals: TimeInterval[] }>> | null> {
  const rawByKey = new Map(rawFiles.map((f) => [f.key, f]));
  const allRawFiles = [...rawFiles];
  const byEntry = new Map<number, Map<string, TimeInterval[]>>();
  const addInterval = (entryIdx: number, key: string, startMs: number, endMs: number) => {
    const s = Math.max(fromMs, startMs);
    const e = Math.min(toMs, endMs);
    if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) return;
    let fileMap = byEntry.get(entryIdx);
    if (!fileMap) {
      fileMap = new Map();
      byEntry.set(entryIdx, fileMap);
    }
    let list = fileMap.get(key);
    if (!list) {
      list = [];
      fileMap.set(key, list);
    }
    list.push({ startMs: s, endMs: e });
  };

  const pending: Array<{ entryIdx: number; startMs: number; endMs: number }> = [];
  const neededRaw: TimeInterval[] = [];
  for (let entryIdx = 0; entryIdx < entries.length; entryIdx++) {
    const entry = entries[entryIdx];
    if (!entry.covers?.length) return null;
    for (const cover of entry.covers) {
      const s = Date.parse(cover.start);
      const e = Date.parse(cover.end);
      if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) return null;
      const cs = Math.max(fromMs, s);
      const ce = Math.min(toMs, e);
      if (ce <= cs) continue;
      if (rawByKey.has(cover.key)) {
        addInterval(entryIdx, cover.key, cs, ce);
      } else {
        const overlapping = filesOverlapping(allRawFiles, cs, ce);
        const uncovered = subtractTimeIntervals(
          [{ startMs: cs, endMs: ce }],
          overlapping.flatMap(coveredSpansOfFile),
        );
        if (uncovered.length === 0) {
          for (const rawFile of overlapping) addInterval(entryIdx, rawFile.key, cs, ce);
        } else {
          neededRaw.push(...uncovered);
          pending.push({ entryIdx, startMs: cs, endMs: ce });
        }
      }
    }
  }

  if (pending.length > 0) {
    if (!source.fetchJson) return null;
    const fetched = await fetchRawFilesForIntervals(source.fetchJson, neededRaw, signal);
    if (!fetched) return null;
    for (const file of fetched) {
      if (!rawByKey.has(file.key)) {
        rawByKey.set(file.key, file);
        allRawFiles.push(file);
      }
    }
    for (const item of pending) {
      const matched = filesOverlapping(allRawFiles, item.startMs, item.endMs);
      if (matched.length === 0) return null;
      for (const rawFile of matched) addInterval(item.entryIdx, rawFile.key, item.startMs, item.endMs);
    }
  }

  const out = new Map<number, Array<{ file: ManifestFile; intervals: TimeInterval[] }>>();
  for (const [entryIdx, fileMap] of byEntry) {
    out.set(
      entryIdx,
      [...fileMap.entries()].map(([key, ivs]) => ({
        file: rawByKey.get(key)!,
        intervals: mergeTimeIntervals(ivs),
      })),
    );
  }
  return out;
}

/**
 * Counts populated (non-null, non-empty) `tlsField` rows in raw Parquet files
 * covering only the given truncated summary entries, clipped to `[fromMs, toMs)`.
 * Fetches `view=raw` for any covered interval missing from `rawFiles` (such as
 * `summaryFirst` bundles), and returns `null` if raw coverage cannot be resolved.
 */
export async function readTlsPopulatedForIntervals(
  source: RawSource,
  truncatedEntries: readonly { covers?: readonly ManifestFile[] }[],
  rawFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  tlsField: string,
  signal?: AbortSignal,
  statusFilter?: string | null,
): Promise<number | null> {
  if (!truncatedEntries.length) return 0;
  const abortController = signal ? null : new AbortController();
  const effectiveSignal = signal ?? abortController!.signal;
  const resolved = await resolveRawWorkForCovers(source, truncatedEntries, rawFiles, fromMs, toMs, effectiveSignal);
  if (!resolved) return null;

  const mergedByKey = new Map<string, { file: ManifestFile; intervals: TimeInterval[] }>();
  for (const list of resolved.values()) {
    for (const item of list) {
      const prev = mergedByKey.get(item.file.key);
      if (prev) prev.intervals.push(...item.intervals);
      else mergedByKey.set(item.file.key, { file: item.file, intervals: [...item.intervals] });
    }
  }
  const work = [...mergedByKey.values()].map((item) => ({
    file: item.file,
    intervals: mergeTimeIntervals(item.intervals),
  }));
  if (!work.length) return 0;

  const wanted = statusFilter != null ? ["timestamp", "ts_ms", "status", tlsField] : ["timestamp", "ts_ms", tlsField];
  let populated = 0;
  let next = 0;

  const worker = async () => {
    while (next < work.length) {
      const { file, intervals } = work[next++];
      effectiveSignal.throwIfAborted();
      let bytes: ArrayBuffer;
      if (source.fetchRange && file.size > 0) {
        const project = projectedReader(source, wanted, effectiveSignal, {
          fromMs: intervals[0].startMs,
          toMs: intervals[intervals.length - 1].endMs,
          intervals,
        });
        const projected = await project(file);
        if (projected.empty) continue;
        bytes = (await projected.read()).bytes;
      } else {
        bytes = await fetchResidualFile(
          source,
          file,
          effectiveSignal,
          () => effectiveSignal.throwIfAborted(),
        );
      }
      effectiveSignal.throwIfAborted();
      const schemaNames = new Set(parquetMetadata(bytes).schema.map((s) => s.name));
      if (!schemaNames.has(tlsField)) continue;
      if (statusFilter != null && !schemaNames.has("status")) continue;
      const colsToRead = wanted.filter((c) => schemaNames.has(c));
      const { rows, columns } = await readColumns(bytes, colsToRead);
      const tsCol = columns.get("timestamp");
      const tsMsCol = columns.get("ts_ms");
      const statusCol = statusFilter != null ? columns.get("status") : undefined;
      const tlsCol = columns.get(tlsField);
      if (!tlsCol) continue;
      for (let i = 0; i < rows; i++) {
        const ts = toNum(tsCol?.[i]) ?? toNum(tsMsCol?.[i]);
        if (ts === null || !intervals.some((iv) => ts >= iv.startMs && ts < iv.endMs)) continue;
        if (statusFilter != null && !matchesStatus(statusCol?.[i], statusFilter)) continue;
        const val = toStr(tlsCol[i]);
        if (val !== null && val !== "") populated += 1;
      }
    }
  };

  await Promise.all(
    Array.from({ length: Math.min(RESIDUAL_READ_CONCURRENCY, work.length) }, worker),
  );
  return populated;
}

export type RawBreakdownRecovery = {
  fields: Map<string, Map<string, number>>;
  totals: Map<string, { count: number; truncated: boolean }>;
  ipSketches: Map<string, Map<string, Hll>>;
  ipCoverage: Map<string, boolean>;
};

/**
 * Rebuilds exact per-value counts and HLL IP sketches for specific failing
 * breakdown fields on only the given summary entries, projecting only
 * `["timestamp", "ts_ms", "ip", "client_ip", ...fields]` from raw Parquet.
 * Returns `null` if raw coverage is missing or if raw files contain `client_ip`
 * or lack `ip` while holding a requested breakdown field.
 */
export async function readBreakdownFieldsForEntries(
  source: RawSource,
  requests: readonly { entry: { covers?: readonly ManifestFile[] }; fields: readonly string[] }[],
  rawFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  signal?: AbortSignal,
  statusFilter?: string | null,
): Promise<Map<number, RawBreakdownRecovery> | null> {
  if (!requests.length) return new Map();
  const abortController = signal ? null : new AbortController();
  const effectiveSignal = signal ?? abortController!.signal;
  const resolved = await resolveRawWorkForCovers(
    source,
    requests.map((r) => r.entry),
    rawFiles,
    fromMs,
    toMs,
    effectiveSignal,
  );
  if (!resolved) return null;

  const out = new Map<number, RawBreakdownRecovery>();
  const fileTasks = new Map<
    string,
    {
      file: ManifestFile;
      wantedFields: Set<string>;
      consumers: Array<{ idx: number; fields: Set<string>; intervals: TimeInterval[] }>;
    }
  >();

  for (let idx = 0; idx < requests.length; idx++) {
    const reqFields = new Set(requests[idx].fields);
    const recovery: RawBreakdownRecovery = {
      fields: new Map(),
      totals: new Map(),
      ipSketches: new Map(),
      ipCoverage: new Map(),
    };
    for (const field of reqFields) {
      recovery.fields.set(field, new Map());
      recovery.totals.set(field, { count: 0, truncated: false });
      recovery.ipSketches.set(field, new Map());
      recovery.ipCoverage.set(field, true);
    }
    out.set(idx, recovery);

    for (const { file, intervals } of resolved.get(idx) ?? []) {
      let task = fileTasks.get(file.key);
      if (!task) {
        task = { file, wantedFields: new Set(), consumers: [] };
        fileTasks.set(file.key, task);
      }
      for (const field of reqFields) task.wantedFields.add(field);
      task.consumers.push({ idx, fields: reqFields, intervals });
    }
  }

  const work = [...fileTasks.values()];
  if (!work.length) return out;

  let unsupported = false;
  let next = 0;
  const worker = async () => {
    while (next < work.length && !unsupported) {
      const task = work[next++];
      effectiveSignal.throwIfAborted();
      const allIntervals = mergeTimeIntervals(task.consumers.flatMap((c) => c.intervals));
      if (!allIntervals.length) continue;
      const wanted =
        statusFilter != null
          ? ["timestamp", "ts_ms", "status", "ip", "client_ip", ...task.wantedFields]
          : ["timestamp", "ts_ms", "ip", "client_ip", ...task.wantedFields];
      let bytes: ArrayBuffer;
      if (source.fetchRange && task.file.size > 0) {
        const project = projectedReader(source, wanted, effectiveSignal, {
          fromMs: allIntervals[0].startMs,
          toMs: allIntervals[allIntervals.length - 1].endMs,
          intervals: allIntervals,
        });
        const projected = await project(task.file);
        if (projected.empty) continue;
        bytes = (await projected.read()).bytes;
      } else {
        bytes = await fetchResidualFile(
          source,
          task.file,
          effectiveSignal,
          () => effectiveSignal.throwIfAborted(),
        );
      }
      effectiveSignal.throwIfAborted();
      const schemaNames = new Set(parquetMetadata(bytes).schema.map((s) => s.name));
      if (schemaNames.has("client_ip")) {
        unsupported = true;
        return;
      }
      if (statusFilter != null && !schemaNames.has("status")) continue;
      const presentFields = [...task.wantedFields].filter((f) => schemaNames.has(f));
      if (!presentFields.length) continue;
      if (!schemaNames.has("ip")) {
        unsupported = true;
        return;
      }
      const colsToRead = (
        statusFilter != null
          ? ["timestamp", "ts_ms", "status", "ip", ...presentFields]
          : ["timestamp", "ts_ms", "ip", ...presentFields]
      ).filter((c) => schemaNames.has(c));
      const { rows, columns } = await readColumns(bytes, colsToRead);
      const tsCol = columns.get("timestamp");
      const tsMsCol = columns.get("ts_ms");
      const statusCol = statusFilter != null ? columns.get("status") : undefined;
      const ipCol = columns.get("ip");
      const fieldCols = new Map(presentFields.map((f) => [f, columns.get(f)]));
      for (let i = 0; i < rows; i++) {
        const ts = toNum(tsCol?.[i]) ?? toNum(tsMsCol?.[i]);
        if (ts === null) continue;
        if (statusFilter != null && !matchesStatus(statusCol?.[i], statusFilter)) continue;
        const ip = toStr(ipCol?.[i]) ?? "";
        for (const consumer of task.consumers) {
          if (!consumer.intervals.some((iv) => ts >= iv.startMs && ts < iv.endMs)) continue;
          const recovery = out.get(consumer.idx)!;
          for (const field of presentFields) {
            if (!consumer.fields.has(field)) continue;
            const col = fieldCols.get(field);
            if (!col) continue;
            const val = toStr(col[i]);
            if (val === null) continue;
            const total = recovery.totals.get(field)!;
            total.count += 1;
            const counts = recovery.fields.get(field)!;
            counts.set(val, (counts.get(val) ?? 0) + 1);
            if (val !== "" && ip !== "") {
              const sketches = recovery.ipSketches.get(field)!;
              let hll = sketches.get(val);
              if (!hll) {
                hll = new Hll();
                sketches.set(val, hll);
              }
              hll.add(ip);
            }
          }
        }
      }
    }
  };

  await Promise.all(
    Array.from({ length: Math.min(RESIDUAL_READ_CONCURRENCY, work.length) }, worker),
  );
  return unsupported ? null : out;
}

/**
 * Rebuilds exact filtered `SecuritySummary` entries for only the offending
 * summary or residual entries when `statusFilter` is active, projecting only
 * the columns required by `sections` and pushing `statusFilter` down before
 * accumulating into the same structures `statusSliceRollup` emits.
 */
export async function readFilteredSecurityEntries(
  source: RawSource,
  entries: readonly { key: string; covers?: readonly ManifestFile[]; summary: SecuritySummary }[],
  rawFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  statusFilter: string,
  sections: ReadonlySet<SecuritySectionName>,
  signal?: AbortSignal,
): Promise<Map<number, { key: string; covers?: readonly ManifestFile[]; summary: SecuritySummary }> | null> {
  if (!entries.length) return new Map();
  const abortController = signal ? null : new AbortController();
  const effectiveSignal = signal ?? abortController!.signal;
  const resolved = await resolveRawWorkForCovers(source, entries, rawFiles, fromMs, toMs, effectiveSignal);
  if (!resolved) return null;

  const needTlsSha = sections.has("tls_fingerprints") || sections.has("fingerprint_coverage");
  const needTlsFp = sections.has("tls_fingerprints");
  const needTlsCipher = sections.has("tls_ciphers");
  const needReqSize = sections.has("req_size_dist");
  const needConnReuse = sections.has("conn_reuse_dist");
  const needTopIpsHeader = sections.has("top_ips_header");
  const needWellknown = sections.has("wellknown_bots");
  const needBotEff = sections.has("bot_efficiency");
  const needProxyDist = sections.has("proxy_dist");
  const needTopBots = sections.has("top_bots");
  const needIpv6 = sections.has("ipv6_adoption");
  const needRespBytes = needWellknown || needBotEff;
  const needUa = needWellknown || needBotEff || needTopBots;
  const needIp = needTlsFp || needTlsCipher || needTopIpsHeader || needWellknown || needBotEff;
  const needClientIpCheck =
    needTopIpsHeader || needWellknown || needBotEff || needTlsFp || needTlsCipher;

  const wantedSet = new Set<string>(["timestamp", "ts_ms", "status"]);
  if (needTlsSha) wantedSet.add("tls_ciphers_sha");
  if (needTlsCipher) wantedSet.add("tls_cipher");
  if (needReqSize || needTopIpsHeader) wantedSet.add("req_header_bytes");
  if (needConnReuse) wantedSet.add("conn_requests");
  if (needRespBytes) wantedSet.add("resp_bytes");
  if (needUa) wantedSet.add("ua");
  if (needBotEff) wantedSet.add("referer");
  if (needIp) wantedSet.add("ip");
  if (needProxyDist) {
    wantedSet.add("p_type");
    wantedSet.add("proxy_type");
  }
  if (needIpv6) wantedSet.add("is_ipv6");
  if (needClientIpCheck) wantedSet.add("client_ip");
  const wanted = [...wantedSet];

  const makeEntryAcc = (minSampleProb?: number) => {
    const groups = new Set<string>();
    const ipCoverage = new Map<string, boolean>();
    const totals = new Map<string, { count: number; truncated: boolean }>();
    if (needReqSize) groups.add("bins/req_header_size");
    if (needConnReuse) groups.add("bins/conn_reuse");
    if (needTopIpsHeader) groups.add("header_ip/ip");
    if (needWellknown || needBotEff) groups.add("bot_ua/ua");
    if (needTlsFp) ipCoverage.set("tls_ciphers_sha", true);
    if (needTlsCipher) ipCoverage.set("tls_cipher", true);
    if (needBotEff) {
      groups.add("filtered_sec/status:ref_stem_ip");
      totals.set("_ref_stem", { count: 0, truncated: false });
    }
    const summary: SecuritySummary = {
      ...(minSampleProb !== undefined ? { minSampleProb } : {}),
      requests: 0,
      minutes: [],
      bins: new Map(),
      binsCut: new Set(),
      fields: new Map(),
      totals,
      ipSketches: new Map(),
      hasFieldIpTotals: true,
      ipTotals: new Map(),
      ipCoverage,
      groups,
      groupsCut: new Set(),
      bandwidth: 0,
      headerIp: new Map(),
      botUa: new Map(),
      fp: new Map(),
      fpCountry: new Map(),
      proxy: new Map(),
    };
    return { summary, minuteSet: new Set<number>() };
  };

  const accs = entries.map((entry) => makeEntryAcc(entry.summary.minSampleProb));
  const fileTasks = new Map<
    string,
    { file: ManifestFile; consumers: Array<{ idx: number; intervals: TimeInterval[] }> }
  >();
  for (let idx = 0; idx < entries.length; idx++) {
    for (const { file, intervals } of resolved.get(idx) ?? []) {
      let task = fileTasks.get(file.key);
      if (!task) {
        task = { file, consumers: [] };
        fileTasks.set(file.key, task);
      }
      task.consumers.push({ idx, intervals });
    }
  }

  const work = [...fileTasks.values()];
  let unsupported = false;
  let next = 0;

  const worker = async () => {
    while (next < work.length && !unsupported) {
      const task = work[next++];
      effectiveSignal.throwIfAborted();
      const allIntervals = mergeTimeIntervals(task.consumers.flatMap((c) => c.intervals));
      if (!allIntervals.length) continue;
      let bytes: ArrayBuffer;
      if (source.fetchRange && task.file.size > 0) {
        const project = projectedReader(source, wanted, effectiveSignal, {
          fromMs: allIntervals[0].startMs,
          toMs: allIntervals[allIntervals.length - 1].endMs,
          intervals: allIntervals,
        });
        const projected = await project(task.file);
        if (projected.empty) continue;
        bytes = (await projected.read()).bytes;
      } else {
        bytes = await fetchResidualFile(
          source,
          task.file,
          effectiveSignal,
          () => effectiveSignal.throwIfAborted(),
        );
      }
      effectiveSignal.throwIfAborted();
      const schemaNames = new Set(parquetMetadata(bytes).schema.map((s) => s.name));
      const hasClientIp = needClientIpCheck && schemaNames.has("client_ip");
      const hasProxyType = needProxyDist && schemaNames.has("proxy_type");
      if (hasClientIp || hasProxyType) {
        for (const consumer of task.consumers) {
          const { totals } = accs[consumer.idx].summary;
          if (hasClientIp && !totals.has("client_ip")) {
            totals.set("client_ip", { count: 0, truncated: false });
          }
          if (hasProxyType && !totals.has("proxy_type")) {
            totals.set("proxy_type", { count: 0, truncated: false });
          }
        }
        if (hasClientIp || hasProxyType) continue;
      }
      if (!schemaNames.has("status")) continue;
      if ((needTlsFp && schemaNames.has("tls_ciphers_sha") && !schemaNames.has("ip"))
        || (needTlsCipher && schemaNames.has("tls_cipher") && !schemaNames.has("ip"))) {
        unsupported = true;
        return;
      }
      const colsToRead = wanted.filter((c) => schemaNames.has(c));
      const { rows, columns } = await readColumns(bytes, colsToRead);
      const tsCol = columns.get("timestamp");
      const tsMsCol = columns.get("ts_ms");
      const statusCol = columns.get("status");
      const ipCol = columns.get("ip");
      const tlsShaCol = columns.get("tls_ciphers_sha");
      const tlsCipherCol = columns.get("tls_cipher");
      const reqHdrCol = columns.get("req_header_bytes");
      const connCol = columns.get("conn_requests");
      const respBytesCol = columns.get("resp_bytes");
      const uaCol = columns.get("ua");
      const refCol = columns.get("referer");
      const pTypeCol = columns.get("p_type");
      const ipv6Col = columns.get("is_ipv6");

      for (let i = 0; i < rows; i++) {
        const ts = toNum(tsCol?.[i]) ?? toNum(tsMsCol?.[i]);
        if (ts === null) continue;
        if (!matchesStatus(statusCol?.[i], statusFilter)) continue;
        const ip = toStr(ipCol?.[i]) ?? "";
        const respBytes = needRespBytes ? (toNum(respBytesCol?.[i]) ?? 0) : 0;
        const reqHdr = needReqSize || needTopIpsHeader ? toNum(reqHdrCol?.[i]) : null;
        const conn = needConnReuse ? toNum(connCol?.[i]) : null;
        const ua = needUa ? toStr(uaCol?.[i]) : null;
        const tlsSha = needTlsSha ? toStr(tlsShaCol?.[i]) : null;
        const tlsCipher = needTlsCipher ? toStr(tlsCipherCol?.[i]) : null;
        const pType = needProxyDist ? toStr(pTypeCol?.[i]) : null;
        const isIpv6 = needIpv6 ? toStr(ipv6Col?.[i]) : null;
        const stem = needBotEff ? refStem(ip, ua ?? "", toStr(refCol?.[i]) ?? "", unicodeLower) : null;
        const minuteMs = Math.floor(ts / MINUTE_MS) * MINUTE_MS;

        for (const consumer of task.consumers) {
          if (!consumer.intervals.some((iv) => ts >= iv.startMs && ts < iv.endMs)) continue;
          const acc = accs[consumer.idx];
          const s = acc.summary;
          s.requests += 1;
          s.bandwidth += respBytes;
          acc.minuteSet.add(minuteMs);
          if (tlsSha !== null) {
            incField(s, "tls_ciphers_sha", tlsSha);
            if (needTlsFp && tlsSha !== "" && ip !== "") {
              addIpSketch(s, "tls_ciphers_sha", tlsSha, ip);
              s.ipTotals.set("tls_ciphers_sha", (s.ipTotals.get("tls_ciphers_sha") ?? 0) + 1);
            }
          }
          if (tlsCipher !== null) {
            incField(s, "tls_cipher", tlsCipher);
            if (tlsCipher !== "" && ip !== "") {
              addIpSketch(s, "tls_cipher", tlsCipher, ip);
              s.ipTotals.set("tls_cipher", (s.ipTotals.get("tls_cipher") ?? 0) + 1);
            }
          }
          if (reqHdr !== null) {
            if (needReqSize) {
              incBin(s, "req_header_size", bucketOf(reqHdr, SECURITY_REQ_HEADER_BUCKETS, SECURITY_REQ_HEADER_LAST), 0);
            }
            if (needTopIpsHeader && ip !== "") {
              s.headerIp.set(ip, Math.max(s.headerIp.get(ip) ?? -Infinity, reqHdr));
            }
          }
          if (needConnReuse && conn !== null && conn > 0) {
            incBin(s, "conn_reuse", bucketOf(conn, SECURITY_CONN_REUSE_BUCKETS, SECURITY_CONN_REUSE_LAST), 0);
          }
          if (needTopBots && ua !== null) {
            incField(s, "ua", ua);
          }
          if ((needWellknown || needBotEff) && ua !== null && ua !== "") {
            const entry = s.botUa.get(ua) ?? { bytes: 0, requests: 0, withIp: 0 };
            entry.bytes += respBytes;
            entry.requests += 1;
            if (ip !== "") entry.withIp += 1;
            s.botUa.set(ua, entry);
          }
          if (needBotEff && stem !== null) {
            incField(s, "_ref_stem", stem);
            addIpSketch(s, "_ref_stem", stem, ip);
          }
          if (needProxyDist && pType !== null) {
            incField(s, "p_type", pType);
          }
          if (needIpv6 && isIpv6 !== null) {
            incField(s, "is_ipv6", isIpv6);
          }
        }
      }
    }
  };

  await Promise.all(
    Array.from({ length: Math.min(RESIDUAL_READ_CONCURRENCY, work.length) }, worker),
  );
  if (unsupported) return null;

  const out = new Map<number, { key: string; covers?: readonly ManifestFile[]; summary: SecuritySummary }>();
  for (let idx = 0; idx < entries.length; idx++) {
    const acc = accs[idx];
    acc.summary.minutes = [...acc.minuteSet].sort((a, b) => a - b);
    out.set(idx, {
      key: entries[idx].key,
      covers: entries[idx].covers,
      summary: acc.summary,
    });
  }
  return out;
}
