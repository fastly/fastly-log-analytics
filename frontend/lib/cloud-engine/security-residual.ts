import { abortError } from "./abort";
import { parquetMetadata } from "hyparquet";
import { refStem } from "./bots/ref-stem";
import { joinSharedWork } from "./shared-work";
import { fetchLanes, rawLaneForBytes } from "./fetch-lanes";
import { Hll } from "./dashboard/hll";
import { filesOverlapping, type ManifestFile } from "./dashboard/manifest";
import { readColumns } from "./dashboard/parquet";
import { projectedReader, wholeFileIdentity } from "./dashboard/projected-read";
import { DEFAULT_RESIDUAL_MAX_BYTES, type TimeInterval } from "./dashboard/rollup-query";
import type { SummaryProjectionSource, SummarySpec } from "./dashboard/summary-projection";
import type { CloudDimensionBreakdownSpec } from "./breakdowns";
import {
  SECURITY_CONN_REUSE_BUCKETS,
  SECURITY_CONN_REUSE_LAST,
  SECURITY_DIMENSION_BREAKDOWNS,
  bucketOf,
  SECURITY_REQ_HEADER_BUCKETS,
  SECURITY_REQ_HEADER_LAST,
} from "./security";
import type { SecurityFilteredSec, SecuritySummary } from "./security-rollup";

const HOUR_MS = 3_600_000;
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
const RESIDUAL_READ_CONCURRENCY = 4;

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
type ResidualResult = { key: string; summary: SecuritySummary }[];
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

type HourAcc = {
  summary: SecuritySummary;
  minuteSet: Set<number>;
  proxyTotal: number;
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
  let next = 0;
  let fileSeq = 0;

  const accumulate = async (bytes: ArrayBuffer, seq: number, intervals: readonly TimeInterval[]) => {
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
  };

  const worker = async () => {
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
      const add = added.then(() => {
        assertActive();
        return accumulate(bytes, seq, intervals);
      });
      added = add;
      await add;
      assertActive();
    }
  };

  await Promise.all(
    Array.from({ length: Math.min(RESIDUAL_READ_CONCURRENCY, files.length) }, worker),
  );
  assertActive();

  return [...byHour.entries()]
    .sort(([a], [b]) => a - b)
    .map(([hourMs, acc]) => {
      acc.summary.minutes = [...acc.minuteSet].sort((a, b) => a - b);
      if (acc.summary.filteredSec && acc.summary.filteredSec.overview.size > FILTERED_SEC_STATUS_K) {
        for (const key of FILTERED_SEC_GROUP_KEYS) acc.summary.groupsCut.add(key);
      }
      return { key: `residual:${hourMs}`, summary: acc.summary };
    });
}

/**
 * Counts populated (non-null, non-empty) `tlsField` rows in raw Parquet files
 * covering only the given truncated summary entries, clipped to `[fromMs, toMs)`.
 * Returns `null` if any entry lacks raw file coverage mapping.
 */
export async function readTlsPopulatedForIntervals(
  source: SummaryProjectionSource,
  truncatedEntries: readonly { covers?: readonly ManifestFile[] }[],
  rawFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  tlsField: string,
  signal?: AbortSignal,
): Promise<number | null> {
  if (!rawFiles.length) return null;
  const rawByKey = new Map(rawFiles.map((f) => [f.key, f]));
  const intervalsByKey = new Map<string, TimeInterval[]>();
  const addInterval = (key: string, startMs: number, endMs: number) => {
    const s = Math.max(fromMs, startMs);
    const e = Math.min(toMs, endMs);
    if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) return;
    let list = intervalsByKey.get(key);
    if (!list) {
      list = [];
      intervalsByKey.set(key, list);
    }
    list.push({ startMs: s, endMs: e });
  };

  for (const entry of truncatedEntries) {
    if (!entry.covers?.length) return null;
    for (const cover of entry.covers) {
      const s = Date.parse(cover.start);
      const e = Date.parse(cover.end);
      if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) return null;
      if (rawByKey.has(cover.key)) {
        addInterval(cover.key, s, e);
      } else {
        for (const rawFile of filesOverlapping([...rawFiles], Math.max(fromMs, s), Math.min(toMs, e))) {
          addInterval(rawFile.key, s, e);
        }
      }
    }
  }

  const work = [...intervalsByKey.entries()].map(([key, ivs]) => ({
    file: rawByKey.get(key)!,
    intervals: ivs.sort((a, b) => a.startMs - b.startMs),
  }));
  if (!work.length) return 0;

  const wanted = ["timestamp", "ts_ms", tlsField];
  const abortController = signal ? null : new AbortController();
  const effectiveSignal = signal ?? abortController!.signal;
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
      const colsToRead = wanted.filter((c) => schemaNames.has(c));
      const { rows, columns } = await readColumns(bytes, colsToRead);
      const tsCol = columns.get("timestamp");
      const tsMsCol = columns.get("ts_ms");
      const tlsCol = columns.get(tlsField);
      if (!tlsCol) continue;
      for (let i = 0; i < rows; i++) {
        const ts = toNum(tsCol?.[i]) ?? toNum(tsMsCol?.[i]);
        if (ts === null || !intervals.some((iv) => ts >= iv.startMs && ts < iv.endMs)) continue;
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
