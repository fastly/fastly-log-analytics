import type {
  ComputeBilling,
  FosUsageRow,
  UsageLoggingSettings,
} from "./summary";
import {
  INGEST_ASSUMPTIONS,
  INGEST_LIMITS,
  ingestShape,
  ingestTick,
} from "./ingestShape";
import { DAY_MS, LIST_RATES } from "./rates";
import {
  BYTES_PER_GB,
  STATIC_ASSETS_DEFAULTS,
  billedVcpuForExecutions,
  excessVcpuRate,
  priceCdnEgress,
  priceCdnRequests,
  priceComputeRequests,
  priceComputeVcpuMs,
  priceFosClassA,
  priceFosClassB,
  priceKvClassA,
  priceKvClassB,
  priceKvStorageGb,
  priceSecrets,
  priceStorageGb,
  servedByCdn,
  type StaticFosUsage,
} from "./pricing";

export const MONTH_DAYS = 30;

// Unlimited retention has no steady state. Project one year in both editions.
export const projectedRetentionDays = (days: number) => days === 0 ? 365 : days;

import type { components } from "../cloud-api.generated";

export interface EstimateInputs {
  requestsPerDay: number;
  edgeRequestsPerDay: number;
  /** Logging condition `fastly.ff.visits_this_service == 0`: only edge requests are logged. */
  edgeOnly: boolean;
  samplePct: number;
  logPeriodS: number;
  /** Raw files Fastly writes per log period, about one per POP node with traffic. */
  filesPerPeriod: number;
  gzBytesPerLine: number;
  /** Decompressed ÷ stored raw bytes (zstd); measured from `ingest_files.raw_bytes` when present. */
  rawBytesPerGzByte: number;
  parquetBytesPerRow: number;
  retentionDays: number;
  /** Raw files are deleted after conversion and billed only for the minimum days. */
  deleteAfter: boolean;
  minBilledDays: number;
  /** Pageviews a day on pages carrying the RUM tracker; 0 when RUM is off. */
  rumPageviewsPerDay: number;
  /** Percent of browser sessions the tracker samples (`rum.sample_rate`). */
  rumSamplePct: number;
  /** Batched `/rum-beacon` requests per sampled pageview: one per flush. */
  rumBeaconsPerPageview: number;
  rumGzBytesPerLine: number;
  /** Vitals and error rows one batched beacon line expands into. */
  rumRowsPerLine: number;
  rumParquetBytesPerRow: number;
  rumLogPeriodS: number;
  rumRetentionDays: number;
  /**
   * Session scoring: percent of edge requests preflighted to the scorer Compute service (first-pass
   * edge requests outside its URL exclusion, not DDoS-flagged). Null or absent when scoring is off.
   */
  scorerSharePct?: number | null;
}

/** What this install costs per day at rest, per raw file and per 1,000 logged lines. */
export interface UnitCosts {
  appRequestsPerDay: number;
  appVcpuMsPerDay: number;
  frontRequestsPerDay: number;
  deliveryGbPerDay: number;
  /** Fastly POPs that run the front clock health checks (`fla_clock`, `fla_flush`). */
  clockProbeSources: number;
  /** Response bytes per clock probe. */
  clockProbeBytes: number;
  fosClassAPerDay: number;
  fosClassBPerDay: number;
  kvClassAPerDay: number;
  kvClassBPerDay: number;
  fixedStoredGb: number;
  secrets: number;
  workerRequestsPerFile: number;
  frontRequestsPerFile: number;
  fosClassAPerFile: number;
  fosClassBPerFile: number;
  kvClassAPerFile: number;
  kvClassBPerFile: number;
  /** Parquet window files the ingest stage writes per raw file; each gets a summary. */
  windowFilesPerFile: number;
  vcpuMsPer1kLines: number;
  /** Worker CPU to write window summaries; maintenance is in the fixed app CPU. */
  summaryVcpuMsPer1kLines: number;
  /** Ceiling a busy window's summary file approaches, above its fixed footer. */
  summaryMaxKbPerWindow: number;
  /** Replaced partial bundles, still charged for the minimum storage duration. */
  summaryPartialGbPerDay: number;
  /** Compaction CPU per MB of column chunks copied into a compact. */
  compactVcpuMsPerMb: number;
  /** Session scorer vCPU per scored request, measured from its Fastly billing. */
  scorerVcpuMsPerRequest?: number;
  scorerBandwidthBytesPerRequest?: number;
  /** Scoring-matrix KV reads per scored request (returning sessions read it once). */
  scorerKvBPerRequest?: number;
  /** Scoring-matrix KV writes a day (matrix uploads and retrains). */
  scorerKvAPerDay?: number;
}

/** Per-service compaction setting (`svc:<id>` `compaction`). */
export type CompactionSetting = components["schemas"]["CompactionSetting"];

/** The calculator's compaction what-if. */
export interface CompactionInputs {
  enabled: boolean;
  targetMb: number;
  /** Hours of request logs fetched as Parquet files a day (dashboard filters and explorer). */
  hoursReadPerDay: number;
}

export const DEFAULT_COMPACTION: CompactionInputs = {
  enabled: true,
  targetMb: 128,
  hoursReadPerDay: 0,
};

/**
 * Small sources merged per single compaction execution within the 32-call HTTP budget
 * (`compaction.rs`: 3 secrets + state read + lease/job/final read-backs + multipart create,
 * checkpoint PUT, last part and complete + 1 HTTP GET per source; jobs chain up to
 * `MAX_SOURCES = 32` across passes).
 */
export const COMPACT_SOURCES_PER_EXECUTION = 13;
/**
 * The request compaction cron job's active cadence once caught up (`schedule::COMPACT_INTERVAL_S`),
 * and its idle `next_check_at` backoff cap (`admin/logs.rs`: 30 min = 1,800 s) when no eligible
 * sources exist. Each run is a compact-only stage execution on the worker service that reads the
 * installed service and the catalog head, and returns without a merge when nothing is due.
 */
export const COMPACT_JOB_INTERVAL_S = 60;
export const COMPACT_IDLE_INTERVAL_S = 1_800;
/** vCPU of one compaction job run that finds nothing to merge (assumed). */
export const COMPACT_DISPATCH_VCPU_MS = 8;
/** Output one execution can stream within its heap and 60 s. */
export const COMPACT_MAX_OUTPUT_MB = 250;
/** A one-row summary file: footer and schema of the long table (native, ZSTD(1)). */
export const SUMMARY_BASE_BYTES = 23_000;
/** Rows per window at which a summary reaches half its ceiling (native fit, 1–40,000 rows). */
export const SUMMARY_HALF_ROWS = 2_600;

export type EstimateRates = Pick<
  UsageLoggingSettings,
  | "storage_rate_per_gb_month"
  | "class_a_rate_per_1k"
  | "class_b_rate_per_10k"
  | "cdn_egress_rate_per_gb"
  | "cdn_request_rate_per_10k"
  | "compute_request_rate_per_million"
  | "compute_vcpu_rate_per_million_ms"
  | "compute_vcpu_free_ms_per_request"
  | "compute_vcpu_excess_rate_per_second"
  | "compute_vcpu_rounding_ms"
  | "kv_class_a_rate_per_million"
  | "kv_class_b_rate_per_million"
  | "kv_storage_rate_per_gb_month"
  | "secret_rate_per_month"
>;

export const LIST_PRICE_RATES: EstimateRates = {
  storage_rate_per_gb_month: LIST_RATES.storage_rate_per_gb_month,
  class_a_rate_per_1k: LIST_RATES.class_a_rate_per_1k,
  class_b_rate_per_10k: LIST_RATES.class_b_rate_per_10k,
  cdn_egress_rate_per_gb: LIST_RATES.cdn_egress_rate_per_gb,
  cdn_request_rate_per_10k: LIST_RATES.cdn_request_rate_per_10k,
  compute_request_rate_per_million: LIST_RATES.compute_request_rate_per_million,
  compute_vcpu_rate_per_million_ms: LIST_RATES.compute_vcpu_rate_per_million_ms,
  compute_vcpu_free_ms_per_request: LIST_RATES.compute_vcpu_free_ms_per_request,
  compute_vcpu_excess_rate_per_second:
    LIST_RATES.compute_vcpu_excess_rate_per_second,
  compute_vcpu_rounding_ms: LIST_RATES.compute_vcpu_rounding_ms,
  kv_class_a_rate_per_million: LIST_RATES.kv_class_a_rate_per_million,
  kv_class_b_rate_per_million: LIST_RATES.kv_class_b_rate_per_million,
  kv_storage_rate_per_gb_month: LIST_RATES.kv_storage_rate_per_gb_month,
  secret_rate_per_month: LIST_RATES.secret_rate_per_month,
};

/** Compact wire format (`zstd` + positional array) raw bytes per request log line. */
export const COMPACT_GZ_BYTES_PER_LINE = 165;
/** Compact wire format (`zstd` + positional array) raw bytes per RUM beacon log line. */
export const COMPACT_RUM_GZ_BYTES_PER_LINE = 95;

/** A small service with a five-minute log period, for visitors without an install. */
export const DEFAULT_INPUTS: EstimateInputs = {
  requestsPerDay: 1_000_000,
  edgeRequestsPerDay: 1_000_000,
  edgeOnly: true,
  samplePct: 100,
  logPeriodS: 300,
  filesPerPeriod: 109,
  gzBytesPerLine: COMPACT_GZ_BYTES_PER_LINE,
  rawBytesPerGzByte: INGEST_LIMITS.rawBytesPerGzByte,
  parquetBytesPerRow: 88,
  retentionDays: 30,
  deleteAfter: true,
  minBilledDays: 30,
  rumPageviewsPerDay: 0,
  rumSamplePct: 100,
  rumBeaconsPerPageview: 1,
  rumGzBytesPerLine: COMPACT_RUM_GZ_BYTES_PER_LINE,
  rumRowsPerLine: 6,
  rumParquetBytesPerRow: 30,
  rumLogPeriodS: 300,
  rumRetentionDays: 30,
};

/**
 * Idle-ingest dispatches coalesce their KV writes (`schedule.rs` `IDLE_WRITE_BATCH`): a batch is
 * flushed once every `IDLE_WRITE_BATCH` idle periods, not every period.
 */
export const IDLE_WRITE_BATCH = 6;

/**
 * Idle-ingest KV Class A writes a day. An idle dispatch runs once per log period (never faster
 * than every 5 s) and writes 2 keys (`cron:state` and the outbox bucket), batched one flush per
 * `IDLE_WRITE_BATCH` periods: 96/day at 300 s, 480/day at 60 s.
 */
export function idleIngestKvClassAPerDay(logPeriodS: number): number {
  return (86_400 / Math.max(5, logPeriodS) / IDLE_WRITE_BATCH) * 2;
}

/**
 * Unit costs measured on the reference install (2026-10-31: 2.3 billed days,
 * 8,159 raw files, 1.0M lines), adjusted for consolidated secrets, low-cardinality
 * Parquet sorting, column-specific encodings (DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT,
 * 64B stats truncation), and deduplicated single-pass inline summary construction.
 * Object Storage operations are code-derived because usage logging was off. The
 * measured prefill replaces each one it can derive. Fixed costs also include
 * a busy-bundle allowance: 720 turns/day, 795 ms vCPU, a 500 KB partial read,
 * one LIST and a partial PUT per turn (deletes are free). Billing replaces these fixed totals.
 *
 * Idle ingest dispatches write 2 KV keys each (`cron:state` and the outbox bucket), batched one
 * flush per `IDLE_WRITE_BATCH` idle periods (`idleIngestKvClassAPerDay`): `kvClassAPerDay` holds
 * the default-period value, and `estimateMonthly` rescales it to the chosen log period.
 * Fixed daily `fosClassAPerDay`, `kvClassBPerDay`, and `fixedStoredGb` also cover event-driven
 * Cloud DR state snapshots (`meta/cloud_dr_state.json`, classified under `pq_ops`), written when
 * service settings or saved views change and folded automatically into measured `fos_usage`.
 */
export const DEFAULT_UNITS: UnitCosts = {
  appRequestsPerDay: 62_000,
  appVcpuMsPerDay: 250_000 + 720 * 795,
  frontRequestsPerDay: 720,
  // Measured on a live install: 9,136,736 front requests a day at 1 s ≈ 2 checks × 53 POPs × 86,400,
  // and 18.7 GB ≈ 2 KB a probe.
  clockProbeSources: 53,
  clockProbeBytes: 2_000,
  deliveryGbPerDay: (720 * 500_000) / 1e9,
  fosClassAPerDay: 2_000 + 720 * 2,
  fosClassBPerDay: 1_000 + 720,
  kvClassAPerDay: idleIngestKvClassAPerDay(DEFAULT_INPUTS.logPeriodS),
  kvClassBPerDay: 10_000,
  fixedStoredGb: 0.006,
  secrets: 1,
  workerRequestsPerFile: 0.125,
  frontRequestsPerFile: 1,
  // 1 Fastly raw-log PUT + windowFilesPerFile window Parquet PUTs + ~1/22 shard intent-manifest
  // PUT (1 + 0.125 + ~0.045 ≈ 1.17). Per-window summaries and compaction PUTs/deletes are counted
  // separately in their own feature records.
  fosClassAPerFile: 1.17,
  fosClassBPerFile: 1,
  kvClassAPerFile: 0.25,
  kvClassBPerFile: 0.5,
  windowFilesPerFile: 0.125,
  vcpuMsPer1kLines: 64,
  summaryVcpuMsPer1kLines: 32,
  summaryMaxKbPerWindow: 380,
  summaryPartialGbPerDay: (720 * 500_000) / 1e9,
  compactVcpuMsPerMb: 22,
};

/** Logged lines per day after the logging condition and sampling. */
export function loggedLinesPerDay(inputs: EstimateInputs): number {
  const requests = inputs.edgeOnly
    ? inputs.edgeRequestsPerDay
    : inputs.requestsPerDay;
  return Math.max(0, requests * (inputs.samplePct / 100));
}

/**
 * Raw files per day. Each writing node emits one file per log period it logged
 * a line in, so λ lines spread over N nodes fill N(1 − e^(−λ/N)) files.
 */
export function rawFilesPerDay(inputs: EstimateInputs): number {
  const lines = loggedLinesPerDay(inputs);
  if (lines <= 0 || inputs.logPeriodS <= 0) return 0;
  const periods = 86_400 / inputs.logPeriodS;
  const nodes = Math.max(1, inputs.filesPerPeriod);
  return periods * nodes * -Math.expm1(-lines / periods / nodes);
}

/** Bytes of one summary file over `rows` rows: a fixed footer growing toward a ceiling. */
export function summaryBytes(rows: number, maxKb: number): number {
  const r = Math.max(0, rows);
  return SUMMARY_BASE_BYTES + (maxKb * 1000 * r) / (r + SUMMARY_HALF_ROWS);
}

export interface CompactionHour {
  executions: number;
  sourcesRead: number;
  /** Multipart parts uploaded across all merge executions (output bytes / part size). */
  partsUploaded: number;
  mbRewritten: number;
  /** Bytes of sources and intermediate compacts deleted after merging. */
  deletedBytes: number;
  filesLeft: number;
}

/**
 * One closed hour of `files` equal window files of `fileBytes`. Each execution merges up to
 * 13 sources below the target without exceeding it or the per-execution output, and merged
 * compacts still below the target become sources again, until the hour holds its target count.
 */
export function compactionPlan(
  files: number,
  fileBytes: number,
  compaction: CompactionInputs,
): CompactionHour {
  const out: CompactionHour = {
    executions: 0,
    sourcesRead: 0,
    partsUploaded: 0,
    mbRewritten: 0,
    deletedBytes: 0,
    filesLeft: Math.max(0, Math.round(files)),
  };
  const cap = Math.min(compaction.targetMb, COMPACT_MAX_OUTPUT_MB) * 1e6;
  const total = out.filesLeft * fileBytes;
  const wanted = Math.max(1, Math.ceil(total / (compaction.targetMb * 1e6)));
  let size = fileBytes;
  while (out.filesLeft > wanted) {
    const fanIn = Math.min(
      COMPACT_SOURCES_PER_EXECUTION,
      Math.floor(cap / size),
    );
    if (fanIn < 2) break;
    const full = Math.floor(out.filesLeft / fanIn);
    const rest = out.filesLeft % fanIn;
    const merged = full * fanIn + (rest > 1 ? rest : 0);
    const executions = full + (rest > 1 ? 1 : 0);
    out.executions += executions;
    out.sourcesRead += merged;
    out.partsUploaded +=
      full * Math.max(1, Math.ceil((fanIn * size) / INGEST_LIMITS.partBytes)) +
      (rest > 1 ? Math.max(1, Math.ceil((rest * size) / INGEST_LIMITS.partBytes)) : 0);
    out.mbRewritten += (merged * size) / 1e6;
    out.deletedBytes += merged * size;
    out.filesLeft = out.filesLeft - merged + executions;
    size = total / out.filesLeft;
  }
  return out;
}

export interface SummaryDay {
  windowFilesPerDay: number;
  classAPerDay: number;
  classBPerDay: number;
  vcpuMsPerDay: number;
  storedGb: number;
}

/** The install's request-ingest fan-out (config `ingest_relay`). */
export interface IngestOptions {
  relay: number;
}

export const DEFAULT_INGEST: IngestOptions = { relay: 0 };

/** Daily work the high-RPS ingest paths add; all zero for small files without relay. */
export interface IngestScaleDay {
  segmentsPerFile: number;
  shardsPerDay: number;
  extraWorkerRequestsPerDay: number;
  extraGetsPerDay: number;
  /** GB a day downloaded again because every segment reads the whole raw file. */
  extraRawGbPerDay: number;
  extraWindowsPerDay: number;
  skipVcpuMsPerDay: number;
  windowParts: number;
  multipartClassAPerDay: number;
  relayRequestsPerDay: number;
  relayVcpuMsPerDay: number;
}

export interface CompactionDay {
  /** Compaction job runs a day (one worker-service request each), merges or not. */
  dispatchesPerDay: number;
  /** Worker executions that merged files. */
  executionsPerDay: number;
  classAPerDay: number;
  classBPerDay: number;
  kvClassAPerDay: number;
  kvClassBPerDay: number;
  vcpuMsPerDay: number;
  /** Steady GB billed for merged-away objects' minimum days. */
  extraStoredGb: number;
  fileReadsSavedPerDay: number;
}

export type EstimateFeature =
  | "ingest"
  | "summaries"
  | "segments"
  | "multipart"
  | "relay"
  | "rum"
  | "compaction";

/** One feature's monthly usage of each Fastly product. vCPU is priced per execution group. */
export interface ProductUsage {
  storageGb: number;
  fosA: number;
  fosB: number;
  egressGb: number;
  frontRequests: number;
  computeRequests: number;
  billedVcpuMs: number;
  vcpuMs: number;
  kvA: number;
  kvB: number;
}

const NO_USAGE: ProductUsage = {
  storageGb: 0,
  fosA: 0,
  fosB: 0,
  egressGb: 0,
  frontRequests: 0,
  computeRequests: 0,
  billedVcpuMs: 0,
  vcpuMs: 0,
  kvA: 0,
  kvB: 0,
};

export interface StaticAssetsInputs {
  enabled: boolean;
  /** Billed bytes floor per month (active + 30d-retired objects). */
  billedFloorBytes: number;
  activeBytes: number;
  retired30dBytes: number;
  objectCount: number;
  /** Class A ops (PUT + LIST + DELETE) per deploy. */
  classAOpsPerDeploy: number;
  /** Class B HEAD ops per deploy (static CDN-miss GETs remain in CDN delivery). */
  headOpsPerDeploy: number;
  deploysPerMonth: number;
  minBilledDays: number;
  measured?: boolean;
  updatedAt?: string;
}

export const DEFAULT_STATIC_ASSETS: StaticAssetsInputs = {
  enabled: true,
  billedFloorBytes: STATIC_ASSETS_DEFAULTS.billedFloorBytes,
  activeBytes: STATIC_ASSETS_DEFAULTS.activeBytes,
  retired30dBytes: STATIC_ASSETS_DEFAULTS.retired30dBytes,
  objectCount: STATIC_ASSETS_DEFAULTS.objectCount,
  classAOpsPerDeploy: STATIC_ASSETS_DEFAULTS.lastDeployClassAOps,
  headOpsPerDeploy: STATIC_ASSETS_DEFAULTS.lastDeployHeadOps,
  deploysPerMonth: STATIC_ASSETS_DEFAULTS.deploysPerMonth,
  minBilledDays: STATIC_ASSETS_DEFAULTS.minBilledDays,
};

export function staticAssetsFromUsage(
  usage: StaticFosUsage | null | undefined,
  fallbackMinBilledDays: number = LIST_RATES.min_billed_days,
): StaticAssetsInputs {
  if (!usage) {
    return { ...DEFAULT_STATIC_ASSETS, minBilledDays: fallbackMinBilledDays };
  }
  return {
    enabled: true,
    billedFloorBytes: usage.billed_floor_bytes,
    activeBytes: usage.active_bytes,
    retired30dBytes: usage.retired_30d_bytes,
    objectCount: usage.object_count,
    classAOpsPerDeploy: usage.last_deploy_class_a_ops,
    headOpsPerDeploy: usage.last_deploy_head_ops,
    deploysPerMonth: 1,
    minBilledDays: usage.min_billed_days,
    measured: true,
    updatedAt: usage.updated_at,
  };
}

/** One line per Fastly product. */
export interface EstimateLine {
  id:
    | "storage"
    | "static_assets"
    | "delivery"
    | "compute"
    | "kv"
    | "scorer_compute"
    | "scorer_kv"
    | "secrets"
    | "config";
  label: string;
  detail: string;
  /** How the line is derived, for lines that only appear under some inputs. */
  help?: string;
  usd: number;
  /** Priced components, shown under the total; `usd` is their sum. */
  parts?: EstimatePart[];
  unavailable?: boolean;
  partial?: boolean;
}

export interface EstimatePart {
  label: string;
  usd: number;
}

/** A line's components and their sum, so the total can't drift from what it lists. */
function priced(parts: EstimatePart[]): { usd: number; parts: EstimatePart[] } {
  return { usd: parts.reduce((sum, part) => sum + part.usd, 0), parts };
}

export interface RumDay {
  beaconsPerDay: number;
  linesPerDay: number;
  rowsPerDay: number;
  filesPerDay: number;
  runsPerDay: number;
  storedGb: number;
}

export interface Estimate {
  linesPerDay: number;
  filesPerDay: number;
  lines: EstimateLine[];
  total: number;
  totals: ProductUsage;
  /** Monthly USD attributable to telemetry and operational logs at rest and in fixed FOS ops. */
  telemetryUsd: number;
  summaries: SummaryDay;
  ingest: IngestScaleDay;
  compaction: CompactionDay | null;
  rum: RumDay | null;
  /** Monthly USD by the feature that drives it, across products; absent when the feature doesn't apply. */
  featureUsd: Partial<Record<EstimateFeature, number>>;
}

const count = (n: number) => Math.round(n).toLocaleString("en-US");
const gb = (n: number) =>
  n < 10 ? n.toFixed(2) : Math.round(n).toLocaleString("en-US");

export function storageLine(detail: string, a: number, b: number, rateA: number, rateB: number,
  storageUsd: number, aUsd: number, bUsd: number): EstimateLine {
  return {
    id: "storage",
    label: "Object Storage",
    detail: [detail, `A ${count(a)} @ $${rateA}/1k`, `B ${count(b)} @ $${rateB}/1k`].filter(Boolean).join(" · "),
    ...priced([
      { label: "Storage", usd: storageUsd },
      { label: "Class A", usd: aUsd },
      { label: "Class B", usd: bUsd },
    ]),
  };
}

export function deliveryLine(egressGb: number, requests: number, detail: string,
  egressUsd: number, requestsUsd: number): EstimateLine {
  return {
    id: "delivery",
    label: "CDN delivery",
    detail: `${gb(egressGb)} GB (100 GB free) · ${count(requests)} ${detail}`,
    ...priced([{ label: "Egress", usd: egressUsd }, { label: "Requests", usd: requestsUsd }]),
  };
}

export function measuredScorerShare(requests: number, days: number, edgePerDay: number) {
  if (![requests, days, edgePerDay].every((n) => Number.isFinite(n) && n > 0)) return null;
  return Math.min(100, (requests / days / edgePerDay) * 100);
}

export function scorerVolume(edgePerDay: number, share: number, bytesPerRequest = 0) {
  const requests = MONTH_DAYS * edgePerDay * (share / 100);
  return { requests, egressGb: requests * bytesPerRequest / 1e9 };
}

type ScorerRates = Pick<EstimateRates,
  "compute_request_rate_per_million" | "compute_vcpu_rate_per_million_ms" |
  "compute_vcpu_free_ms_per_request" | "compute_vcpu_excess_rate_per_second" |
  "compute_vcpu_rounding_ms" | "kv_class_a_rate_per_million" | "kv_class_b_rate_per_million">;

// Cloud's app and worker consume account allowances first. High-Scale has no such base usage.
export function estimateScorer(
  requests: number, share: number,
  units: Pick<UnitCosts, "scorerVcpuMsPerRequest" | "scorerKvBPerRequest" | "scorerKvAPerDay">,
  rates: ScorerRates,
  base = { computeRequests: 0, billedVcpuMs: 0, kvA: 0, kvB: 0 },
) {
  const marginal = (price: (n: number) => number, used: number, extra: number) => price(used + extra) - price(used);
  const vcpuMs = units.scorerVcpuMsPerRequest == null ? null : requests * units.scorerVcpuMsPerRequest;
  const costRequests = marginal((n) => priceComputeRequests(n, rates.compute_request_rate_per_million), base.computeRequests, requests);
  const billed = billedVcpuForExecutions(vcpuMs ?? 0, requests, rates);
  const costVcpu = marginal((n) => priceComputeVcpuMs(n, excessVcpuRate(rates) * 1000), base.billedVcpuMs, billed.billedMs);
  const compute: EstimateLine = {
    id: "scorer_compute",
    label: "Compute (session scorer)",
    detail: `${count(requests)} reqs (${Math.round(share * 10) / 10}% of edge requests) · ${vcpuMs == null ? "vCPU not measured" : `${count(vcpuMs)} vCPU ms`}`,
    partial: vcpuMs == null,
    ...priced([
      { label: "Requests", usd: costRequests },
      ...(vcpuMs == null ? [] : [{ label: "vCPU", usd: costVcpu }]),
    ]),
  };
  const kvA = units.scorerKvAPerDay == null ? null : MONTH_DAYS * units.scorerKvAPerDay;
  const kvB = units.scorerKvBPerRequest == null ? null : requests * units.scorerKvBPerRequest;
  const kv: EstimateLine = {
    id: "scorer_kv",
    label: "KV Store (session scorer)",
    ...(kvA == null || kvB == null
      ? { unavailable: true, detail: "KV operations need Fastly stats; not included", usd: 0 }
      : {
          detail: `A ${count(kvA)} · B ${count(kvB)} matrix reads`,
          ...priced([
            { label: "Class A", usd: marginal((n) => priceKvClassA(n, rates.kv_class_a_rate_per_million), base.kvA, kvA) },
            { label: "Class B", usd: marginal((n) => priceKvClassB(n, rates.kv_class_b_rate_per_million), base.kvB, kvB) },
          ]),
        }),
  };
  return { compute, kv, costRequests, costVcpu };
}

export const FLUSH_CLOCK_INTERVAL_S = 240;

/**
 * The front `/_tick` health check's interval in seconds, as reconcile sets it
 * (`clock_interval_ms` in compute/cloud/src/admin/reconcile.rs): twice the shortest log
 * period the clock serves (request, and RUM when it has pageviews, whose ingest runs at least
 * every 5 s), between 1 and 120 s.
 */
export function clockIntervalS(inputs: Pick<EstimateInputs, "logPeriodS" | "rumLogPeriodS" | "rumPageviewsPerDay">): number {
  let period = Math.max(1, inputs.logPeriodS);
  if (inputs.rumPageviewsPerDay > 0) period = Math.min(period, Math.max(5, inputs.rumLogPeriodS));
  return Math.min(120, Math.max(1, period * 2));
}

/**
 * Billed front requests a day from the two clock health checks: every probing POP sends
 * `fla_clock` at `clockIntervalS` and `fla_flush` at `FLUSH_CLOCK_INTERVAL_S`. Billed totals
 * can't stand in for this, since they hold whatever interval the window ran at.
 */
export function clockProbesPerDay(
  inputs: Pick<EstimateInputs, "logPeriodS" | "rumLogPeriodS" | "rumPageviewsPerDay">,
  units: Pick<UnitCosts, "clockProbeSources">,
): number {
  return (
    units.clockProbeSources *
    86_400 *
    (1 / clockIntervalS(inputs) + 1 / FLUSH_CLOCK_INTERVAL_S)
  );
}

/** Monthly cost: what the install spends at rest plus per-file and per-line work at this traffic. */
export function estimateMonthly(
  inputs: EstimateInputs,
  units: UnitCosts,
  rates: EstimateRates,
  compaction: CompactionInputs = DEFAULT_COMPACTION,
  ingest: IngestOptions = DEFAULT_INGEST,
  staticAssets: StaticAssetsInputs | null = DEFAULT_STATIC_ASSETS,
): Estimate {
  const L = loggedLinesPerDay(inputs);
  const F = rawFilesPerDay(inputs);
  const month = (perDay: number) => perDay * MONTH_DAYS;

  const rawGbPerDay = (L * inputs.gzBytesPerLine) / 1e9;
  const parquetGbPerDay = (L * inputs.parquetBytesPerRow) / 1e9;
  const rawGbMonths =
    rawGbPerDay *
    Math.max(
      inputs.deleteAfter ? 0 : inputs.retentionDays,
      inputs.minBilledDays,
    );
  const parquetGbMonths =
    parquetGbPerDay * Math.max(inputs.retentionDays, inputs.minBilledDays);
  const storedGb = rawGbMonths + parquetGbMonths + units.fixedStoredGb;

  const classA = month(units.fosClassAPerDay + units.fosClassAPerFile * F);
  const classB = month(units.fosClassBPerDay + units.fosClassBPerFile * F);
  const probeIntervalS = clockIntervalS(inputs);
  const probesPerDay = clockProbesPerDay(inputs, units);
  const frontRequests = month(
    units.frontRequestsPerDay + units.frontRequestsPerFile * F + probesPerDay,
  );
  const scorer = scorerVolume(inputs.edgeRequestsPerDay, inputs.scorerSharePct ?? 0, units.scorerBandwidthBytesPerRequest);
  const deliveryGb = month(
    units.deliveryGbPerDay + rawGbPerDay + (probesPerDay * units.clockProbeBytes) / 1e9,
  );
  const computeRequests = month(
    units.appRequestsPerDay + units.workerRequestsPerFile * F,
  );
  const vcpuMs = month(
    units.appVcpuMsPerDay + (units.vcpuMsPer1kLines * L) / 1000,
  );
  // Idle-ingest KV writes scale with the log period. The calculator passes DEFAULT_UNITS and lets
  // the period vary, so rescale the default; a measured (or custom) base passes through unchanged.
  const kvClassAPerDay =
    units.kvClassAPerDay === idleIngestKvClassAPerDay(DEFAULT_INPUTS.logPeriodS)
      ? idleIngestKvClassAPerDay(inputs.logPeriodS)
      : units.kvClassAPerDay;
  const kvA = month(kvClassAPerDay + units.kvClassAPerFile * F);
  const kvB = month(units.kvClassBPerDay + units.kvClassBPerFile * F);
  const storedDays = Math.max(inputs.retentionDays, inputs.minBilledDays);
  const classAUsd = (n: number) => (n / 1000) * rates.class_a_rate_per_1k;
  const classBUsd = (n: number) => (n / 10_000) * rates.class_b_rate_per_10k;
  const egressUsd = (egressGb: number) =>
    priceCdnEgress(egressGb, rates.cdn_egress_rate_per_gb);
  const frontUsd = (n: number) =>
    priceCdnRequests(n, rates.cdn_request_rate_per_10k);
  const requestUsd = (n: number) =>
    (n / 1e6) * rates.compute_request_rate_per_million;
  const monthlyBilledMs = (dailyVcpuMs: number, dailyExecutions: number) =>
    month(billedVcpuForExecutions(dailyVcpuMs, dailyExecutions, rates).billedMs);

  // Window summaries are read through the front service into 24 hour bundles, and those into a day bundle.
  const windowFiles = units.windowFilesPerFile * F;
  const summaryGbPerDay =
    (windowFiles *
      summaryBytes(
        windowFiles > 0 ? L / windowFiles : 0,
        units.summaryMaxKbPerWindow,
      ) +
      24 * summaryBytes(L / 24, units.summaryMaxKbPerWindow) +
      summaryBytes(L, units.summaryMaxKbPerWindow)) /
    1e9;
  const summaries: SummaryDay = {
    windowFilesPerDay: windowFiles,
    classAPerDay: windowFiles + 24 + 1,
    classBPerDay: windowFiles + 24,
    vcpuMsPerDay: (units.summaryVcpuMsPer1kLines * L) / 1000,
    storedGb:
      summaryGbPerDay * storedDays +
      units.summaryPartialGbPerDay * inputs.minBilledDays,
  };

  // A file split into S segments runs S workers, each reading it through the front service,
  // decompressing and skipping the segments before its own, and writing its own windows.
  const shape = ingestShape(L, F, inputs.gzBytesPerLine);
  const S = shape.segments;
  const split = S > 1 ? F : 0;
  const windowsPerShard =
    units.workerRequestsPerFile > 0
      ? units.windowFilesPerFile / units.workerRequestsPerFile
      : 1;
  const extraWindows =
    split * Math.max(0, S * windowsPerShard - units.windowFilesPerFile);
  const allWindows = windowFiles + extraWindows;
  const windowBytes =
    allWindows > 0 ? (L * inputs.parquetBytesPerRow) / allWindows : 0;
  const parts = Math.ceil(windowBytes / INGEST_LIMITS.partBytes);
  const tick = ingestTick(
    shape,
    F / 86_400,
    units.vcpuMsPer1kLines + units.summaryVcpuMsPer1kLines,
    ingest.relay,
  );
  // Price the same volume as the workers even when it takes longer than a day to drain.
  const relayRequests = tick.relayCallsPerTick * Math.max(
    86_400 / tick.tickSeconds,
    (tick.shardsPerSecond * 86_400) / tick.shardsPerTick,
  );
  const ingestDay: IngestScaleDay = {
    segmentsPerFile: S,
    shardsPerDay: tick.shardsPerSecond * 86_400,
    extraWorkerRequestsPerDay:
      split * Math.max(0, S - units.workerRequestsPerFile),
    extraGetsPerDay: split * (S - 1),
    extraRawGbPerDay: (split * (S - 1) * shape.objectGz) / 1e9,
    extraWindowsPerDay: extraWindows,
    skipVcpuMsPerDay:
      split *
      (((shape.segmentBytes / 1024 / 1024) * S * (S - 1)) /
        2) *
      INGEST_ASSUMPTIONS.skipVcpuMsPerMib,
    windowParts: Math.max(1, parts),
    multipartClassAPerDay: parts > 1 ? allWindows * (parts + 1) : 0,
    relayRequestsPerDay: relayRequests,
    relayVcpuMsPerDay: relayRequests * INGEST_ASSUMPTIONS.relayVcpuMsPerCall,
  };

  let compactionDay: CompactionDay | null = null;
  if (compaction.enabled) {
    const filesPerHour = windowFiles / 24;
    const hour = compactionPlan(
      filesPerHour,
      filesPerHour > 0 ? (L * inputs.parquetBytesPerRow) / windowFiles : 0,
      compaction,
    );
    // Per execution: create and complete the multipart upload (2 Class A), plus one part PUT per
    // uploaded part; one LIST per closed hour finds the sources. DeleteObject(s) are Class A in
    // Fastly Object Storage, so each hour's merged-away sources cost one DeleteObjects call per
    // 1,000 objects. The source reads stay on Class B. When active files arrive, idle
    // `next_check_at` backoff is cleared so compaction runs up to log cadence (`COMPACT_JOB_INTERVAL_S`
    // floor), backing off to `COMPACT_IDLE_INTERVAL_S` (1,800 s) when idle.
    const dispatches =
      F > 0
        ? Math.max(
            86_400 / COMPACT_IDLE_INTERVAL_S,
            Math.min(
              86_400 / COMPACT_JOB_INTERVAL_S,
              86_400 / Math.max(COMPACT_JOB_INTERVAL_S, inputs.logPeriodS),
            ),
          )
        : 86_400 / COMPACT_IDLE_INTERVAL_S;
    const deleteBatches = hour.sourcesRead > 0 ? Math.ceil(hour.sourcesRead / 1000) : 0;
    compactionDay = {
      dispatchesPerDay: dispatches,
      executionsPerDay: hour.executions * 24,
      classAPerDay:
        (hour.partsUploaded + 2 * hour.executions + deleteBatches) * 24 +
        (hour.executions > 0 ? 24 : 0),
      classBPerDay: hour.sourcesRead * 24,
      kvClassAPerDay: 2 * hour.executions * 24,
      kvClassBPerDay: hour.executions * 24 + 2 * dispatches,
      vcpuMsPerDay:
        hour.mbRewritten * units.compactVcpuMsPerMb * 24 +
        dispatches * COMPACT_DISPATCH_VCPU_MS,
      extraStoredGb: ((hour.deletedBytes * 24) / 1e9) * inputs.minBilledDays,
      fileReadsSavedPerDay:
        Math.max(0, Math.round(filesPerHour) - hour.filesLeft) *
        compaction.hoursReadPerDay,
    };
  }

  // Each feature's monthly usage of each Fastly product; the breakdown lists products, not features.
  const features: Partial<Record<EstimateFeature, ProductUsage>> = {};
  const record = (id: EstimateFeature, usage: Partial<ProductUsage>) => {
    features[id] = { ...NO_USAGE, ...usage };
  };

  // One worker execution writes both the window Parquet and its summary (worker.rs:582-602), so
  // price their combined vCPU-ms once across the worker executions instead of applying the
  // per-execution free allowance twice. Ingest keeps the window-write share; summaries take the
  // incremental excess, so ingest's worker vCPU + summaries' vCPU == the single combined price.
  const workerExecutionsPerDay = units.workerRequestsPerFile * F;
  const ingestOnlyWorkerMs = monthlyBilledMs(
    (units.vcpuMsPer1kLines * L) / 1000,
    workerExecutionsPerDay,
  );
  const combinedWorkerMs = monthlyBilledMs(
    ((units.vcpuMsPer1kLines + units.summaryVcpuMsPer1kLines) * L) / 1000,
    workerExecutionsPerDay,
  );

  record("ingest", {
    storageGb: storedGb,
    fosA: classA,
    fosB: classB,
    egressGb: deliveryGb,
    frontRequests,
    computeRequests,
    billedVcpuMs:
      monthlyBilledMs(units.appVcpuMsPerDay, units.appRequestsPerDay) +
      ingestOnlyWorkerMs,
    vcpuMs,
    kvA,
    kvB,
  });
  record("summaries", {
    storageGb: summaries.storedGb,
    fosA: month(summaries.classAPerDay),
    fosB: month(summaries.classBPerDay),
    frontRequests: month(summaries.classBPerDay),
    billedVcpuMs: combinedWorkerMs - ingestOnlyWorkerMs,
    vcpuMs: month(summaries.vcpuMsPerDay),
  });
  const g = ingestDay;
  if (g.segmentsPerFile > 1) {
    // Raw files too big for one worker are cut into segments: extra worker runs, re-reads of the
    // whole compressed file through the front service, decompress-and-skip vCPU and extra windows.
    const reads = month(g.extraGetsPerDay + g.extraWindowsPerDay);
    record("segments", {
      storageGb:
        ((g.extraWindowsPerDay * SUMMARY_BASE_BYTES) / 1e9) * storedDays,
      fosA: month(2 * g.extraWindowsPerDay),
      fosB: reads,
      egressGb: month(g.extraRawGbPerDay),
      frontRequests: reads,
      computeRequests: month(g.extraWorkerRequestsPerDay),
      billedVcpuMs: monthlyBilledMs(
        g.skipVcpuMsPerDay,
        g.extraWorkerRequestsPerDay > 0 ? g.extraWorkerRequestsPerDay : split * S,
      ),
      vcpuMs: month(g.skipVcpuMsPerDay),
    });
  }
  if (g.multipartClassAPerDay > 0) {
    record("multipart", { fosA: month(g.multipartClassAPerDay) });
  }
  if (g.relayRequestsPerDay > 0) {
    record("relay", {
      computeRequests: month(g.relayRequestsPerDay),
      billedVcpuMs: monthlyBilledMs(g.relayVcpuMsPerDay, g.relayRequestsPerDay),
      vcpuMs: month(g.relayVcpuMsPerDay),
    });
  }
  let rumDay: RumDay | null = null;
  if (inputs.rumPageviewsPerDay > 0) {
    // Each sampled pageview's metrics and errors go out in one batched beacon per flush,
    // logged as one lean line on the customer's service and converted by rum_ingest.
    const beacons =
      inputs.rumPageviewsPerDay *
      (inputs.rumSamplePct / 100) *
      inputs.rumBeaconsPerPageview;
    const period = Math.max(5, inputs.rumLogPeriodS);
    const files = rawFilesPerDay({
      ...inputs,
      edgeOnly: true,
      edgeRequestsPerDay: beacons,
      samplePct: 100,
      logPeriodS: period,
    });
    const rows = beacons * inputs.rumRowsPerLine;
    const rawGb = (beacons * inputs.rumGzBytesPerLine) / 1e9;
    const rumStoredDays = Math.max(
      inputs.rumRetentionDays,
      inputs.minBilledDays,
    );
    rumDay = {
      beaconsPerDay: beacons,
      linesPerDay: beacons,
      rowsPerDay: rows,
      filesPerDay: files,
      runsPerDay: 86_400 / period,
      storedGb:
        rawGb *
          Math.max(
            inputs.deleteAfter ? 0 : inputs.rumRetentionDays,
            inputs.minBilledDays,
          ) +
        ((rows * inputs.rumParquetBytesPerRow) / 1e9) * rumStoredDays,
    };
    const r = rumDay;
    record("rum", {
      storageGb: r.storedGb,
      fosA: month(r.runsPerDay + units.fosClassAPerFile * r.filesPerDay),
      fosB: month(units.fosClassBPerFile * r.filesPerDay),
      egressGb: month(rawGb),
      frontRequests: month(r.beaconsPerDay + units.frontRequestsPerFile * r.filesPerDay),
      computeRequests: month(units.workerRequestsPerFile * r.filesPerDay),
      billedVcpuMs: monthlyBilledMs(
        (units.vcpuMsPer1kLines * r.linesPerDay) / 1000,
        units.workerRequestsPerFile * r.filesPerDay > 0
          ? units.workerRequestsPerFile * r.filesPerDay
          : r.runsPerDay,
      ),
      vcpuMs: month((units.vcpuMsPer1kLines * r.linesPerDay) / 1000),
      kvA: month(units.kvClassAPerFile * r.filesPerDay),
      kvB: month(units.kvClassBPerFile * r.filesPerDay),
    });
  }
  if (compactionDay) {
    const c = compactionDay;
    // Sources are read through the front service: a front request and a Class B miss each. Each
    // dashboard file read compaction saves is a front request and a Class B miss fewer.
    const saved = month(c.fileReadsSavedPerDay);
    record("compaction", {
      storageGb: c.extraStoredGb,
      fosA: month(c.classAPerDay),
      fosB: month(c.classBPerDay) - saved,
      frontRequests: month(c.classBPerDay) - saved,
      computeRequests: month(c.dispatchesPerDay + c.executionsPerDay),
      billedVcpuMs: monthlyBilledMs(c.vcpuMsPerDay, c.dispatchesPerDay + c.executionsPerDay),
      vcpuMs: month(c.vcpuMsPerDay),
      kvA: month(c.kvClassAPerDay),
      kvB: month(c.kvClassBPerDay),
    });
  }

  const all = Object.values(features).reduce<ProductUsage>(
    (sum, u) => {
      for (const key of Object.keys(sum) as (keyof ProductUsage)[]) sum[key] += u[key];
      return sum;
    },
    { ...NO_USAGE },
  );
  const vcpuRate = excessVcpuRate(rates);
  const scorerLines = inputs.scorerSharePct == null ? null :
    estimateScorer(scorer.requests, inputs.scorerSharePct, units, rates, all);
  const staticAssetsLine: EstimateLine | null =
    staticAssets && staticAssets.enabled
      ? (() => {
          const storageGb = Math.max(0, staticAssets.billedFloorBytes) / BYTES_PER_GB;
          const deploys = Math.max(0, staticAssets.deploysPerMonth);
          const classAOps = Math.max(0, staticAssets.classAOpsPerDeploy) * deploys;
          const headOps = Math.max(0, staticAssets.headOpsPerDeploy) * deploys;
          const retiredGb = Math.max(0, staticAssets.retired30dBytes) / BYTES_PER_GB;
          const retiredDetail = retiredGb > 0 ? `, incl. ${retiredGb.toFixed(3)} GB retired` : "";
          return {
            id: "static_assets" as const,
            label: "App static assets (FOS)",
            detail: `${storageGb.toFixed(3)} GB-mo (${count(staticAssets.objectCount)} objs, ${staticAssets.minBilledDays}d min${retiredDetail}) · A ${count(classAOps)} @ $${rates.class_a_rate_per_1k}/1k · B HEAD ${count(headOps)} @ $${rates.class_b_rate_per_10k}/10k`,
            help: "Shared install UI assets (identity, .gz, and .br) in Fastly Object Storage priced at marginal flat list rates. Static CDN-miss Class B GETs remain in CDN delivery.",
            ...priced([
              { label: "Storage", usd: storageGb * rates.storage_rate_per_gb_month },
              { label: "Class A (deploy)", usd: (classAOps / 1_000) * rates.class_a_rate_per_1k },
              { label: "Class B (HEAD)", usd: (headOps / 10_000) * rates.class_b_rate_per_10k },
            ]),
          };
        })()
      : null;
  const lines: EstimateLine[] = [
    {
      ...storageLine(
        `Raw logs: ${gb(rawGbMonths)} GB-mo · Parquet: ${gb(parquetGbMonths)} GB-mo · Summaries: ${gb(summaries.storedGb + (features.segments?.storageGb ?? 0))} GB-mo · RUM: ${gb(rumDay?.storedGb ?? 0)} GB-mo · Compaction: ${gb(compactionDay?.extraStoredGb ?? 0)} GB-mo · Other: ${gb(units.fixedStoredGb)} GB-mo`,
        all.fosA, all.fosB, rates.class_a_rate_per_1k, rates.class_b_rate_per_10k / 10,
        priceStorageGb(all.storageGb, rates.storage_rate_per_gb_month),
        priceFosClassA(all.fosA, rates.class_a_rate_per_1k), priceFosClassB(all.fosB, rates.class_b_rate_per_10k),
      ),
      help: "Raw logs, Parquet, summary bundles, RUM and fixed pq_ops storage (telemetry plus event-driven meta/cloud_dr_state.json DR snapshots), merged-away compaction sources billed their minimum days, and every feature's Class A and Class B operations.",
    },
    ...(staticAssetsLine ? [staticAssetsLine] : []),
    deliveryLine(all.egressGb, all.frontRequests,
      `front reqs (1M free), incl. ${count(probesPerDay)} clock probes/day (${probeIntervalS} s tick / ${FLUSH_CLOCK_INTERVAL_S} s flush)`,
      egressUsd(all.egressGb), frontUsd(all.frontRequests)),
    {
      id: "compute",
      label: "Compute (app + worker)",
      detail: `${count(all.computeRequests)} reqs · ${count(all.vcpuMs)} vCPU ms`,
      ...priced([
        { label: "Requests", usd: priceComputeRequests(all.computeRequests, rates.compute_request_rate_per_million) },
        { label: "vCPU", usd: priceComputeVcpuMs(all.billedVcpuMs, vcpuRate * 1000) },
      ]),
    },
    {
      id: "kv",
      label: "KV Store",
      detail: `${gb(0.005 + (windowFiles * storedDays * 250) / BYTES_PER_GB)} GB · A ${count(all.kvA)} · B ${count(all.kvB)}`,
      ...priced([
        { label: "Storage", usd: priceKvStorageGb(0.005 + (windowFiles * storedDays * 250) / BYTES_PER_GB, rates.kv_storage_rate_per_gb_month) },
        { label: "Class A", usd: priceKvClassA(all.kvA, rates.kv_class_a_rate_per_million) },
        { label: "Class B", usd: priceKvClassB(all.kvB, rates.kv_class_b_rate_per_million) },
      ]),
    },
    ...(scorerLines ? [scorerLines.compute, scorerLines.kv] : []),
    {
      id: "secrets",
      label: "Secret Store",
      detail: `${count(units.secrets)} secrets`,
      usd: priceSecrets(units.secrets, rates.secret_rate_per_month),
    },
    {
      id: "config",
      label: "Config Store",
      detail: "No usage charge",
      usd: 0,
    },
  ];
  const totalEgressUsd = egressUsd(all.egressGb);
  const effectiveEgressUsdPerGb =
    all.egressGb > 0 ? totalEgressUsd / all.egressGb : 0;
  const totalFrontRequestUsd = frontUsd(all.frontRequests);
  const effectiveFrontUsdPerReq =
    all.frontRequests > 0 ? totalFrontRequestUsd / all.frontRequests : 0;
  const featureUsd = (u: ProductUsage) =>
    u.storageGb * rates.storage_rate_per_gb_month +
    classAUsd(u.fosA) +
    classBUsd(u.fosB) +
    u.egressGb * effectiveEgressUsdPerGb +
    u.frontRequests * effectiveFrontUsdPerReq +
    requestUsd(u.computeRequests) +
    (u.billedVcpuMs / 1000) * vcpuRate +
    (u.kvA / 1e6) * rates.kv_class_a_rate_per_million +
    (u.kvB / 1e6) * rates.kv_class_b_rate_per_million;
  const byFeature = Object.fromEntries(
    Object.entries(features).map(([id, u]) => [id, featureUsd(u)]),
  ) as Partial<Record<EstimateFeature, number>>;
  const telemetryUsd =
    units.fixedStoredGb * rates.storage_rate_per_gb_month +
    classAUsd(month(units.fosClassAPerDay)) +
    classBUsd(month(units.fosClassBPerDay)) +
    (month(kvClassAPerDay) / 1e6) * rates.kv_class_a_rate_per_million +
    (month(units.kvClassBPerDay) / 1e6) * rates.kv_class_b_rate_per_million;
  return {
    linesPerDay: L,
    filesPerDay: F,
    lines,
    total: lines.reduce((sum, line) => sum + line.usd, 0),
    totals: all,
    featureUsd: byFeature,
    telemetryUsd,
    summaries,
    ingest: ingestDay,
    compaction: compactionDay,
    rum: rumDay,
  };
}

/** Callers whose Object Storage operations scale with raw files rather than time. */
export const PER_FILE_CALLERS = [
  "cron:ingest",
  "worker:ingest",
  "cron:raw_delete",
];

export interface IngestFileRow {
  timestamp: number;
  status: string;
  raw_size: number;
  /** Decompressed bytes; absent on rows written before ingest recorded it. */
  raw_bytes?: number;
  rows: number;
  /** Files summed into this row; absent for one file. */
  count?: number;
  /** Seconds of the minute at `timestamp` that had a file, as two 32-bit masks. */
  seconds?: [number, number];
}

export interface EstimateMeasurements {
  /** Length of the unit-cost window in days. */
  days: number;
  service: {
    log_period: number;
    sample_rate: number;
    edge_only: boolean;
    delete_after: boolean;
    log_retention_days: number;
    rum_enabled?: boolean;
    rum_log_period?: number;
    /** Fraction of sessions the RUM tracker samples. */
    rum_sample_rate?: number;
    rum_retention_days?: number;
    /** Service compaction configuration when reported by the backend. */
    compaction?: CompactionSetting;
    /** Configured `ingest_relay` fan-out when set. */
    ingest_relay?: number;
  } | null;
  /** Fastly-reported traffic per complete UTC day on the logged service. */
  traffic: Array<{ requests?: number; edge_requests?: number }> | null;
  billing: ComputeBilling | null;
  /** `null` when usage logging is off, so Object Storage operations were not recorded. */
  fos: FosUsageRow[] | null;
  files: IngestFileRow[];
  /** Parquet bytes, rows and window files the ingest stage wrote over the window. */
  parquet: { bytes: number; rows: number; files?: number };
  /** Beacon lines read and RUM rows and bytes written by rum_ingest over the window. */
  rum?: { lines: number; rows: number; bytes: number } | null;
  /** Bytes in non-request datasets at the latest storage reconcile. */
  fixedStoredBytes: number | null;
  minBilledDays: number;
}

export type Measured<T> = Partial<Record<keyof T, true>>;

export interface EstimatePrefill {
  inputs: EstimateInputs;
  units: UnitCosts;
  measuredInputs: Measured<EstimateInputs>;
  measuredUnits: Measured<UnitCosts>;
  /** Measured raw files and lines over the window, for the explanation. */
  window: { days: number; files: number; lines: number };
  compaction: CompactionInputs;
  /** The logged service's compaction setting, when the server reports one. */
  serviceCompaction: CompactionSetting | null;
  /** Whether RUM logging is enabled on the logged service. */
  rumEnabled?: boolean;
  /** Scorer billing could not be established; the estimate excludes its costs. */
  scorerUnavailable?: string;
  /** The install's `ingest_relay`; 0 when not reported. */
  relay: number;
  /** Non-secret install-level static UI asset accounting when reported by `compute-billing`. */
  staticFosUsage?: StaticFosUsage | null;
  staticAssets?: StaticAssetsInputs;
}

const CONVERTED = new Set(["converted", "split"]);
const MIN_PARQUET_SAMPLE_ROWS = 100;
const MIN_WINDOW_SAMPLE_FILES = 10;

/**
 * Derives the estimator from this install: Fastly's own traffic and billing figures plus the
 * ingest logs. Per-file and per-line units come from the window's conversions; what is left of
 * each billed total is the install's fixed daily cost. Anything without data keeps its default.
 */
export function measureEstimate(m: EstimateMeasurements): EstimatePrefill {
  const inputs = { ...DEFAULT_INPUTS, minBilledDays: m.minBilledDays };
  const units = { ...DEFAULT_UNITS };
  const measuredInputs: Measured<EstimateInputs> = { minBilledDays: true };
  const measuredUnits: Measured<UnitCosts> = {};
  const setInput = <K extends keyof EstimateInputs>(
    key: K,
    value: EstimateInputs[K],
  ) => {
    inputs[key] = value;
    measuredInputs[key] = true;
  };
  const setUnit = (key: keyof UnitCosts, value: number) => {
    if (!Number.isFinite(value)) return;
    units[key] = Math.max(0, value);
    measuredUnits[key] = true;
  };

  const setting = m.service?.compaction ?? null;
  const compaction: CompactionInputs = setting
    ? {
        ...DEFAULT_COMPACTION,
        enabled: setting.mode === "size_target",
        targetMb: setting.size_target_mb,
      }
    : { ...DEFAULT_COMPACTION };
  if (m.service) {
    setInput("logPeriodS", m.service.log_period);
    setInput("samplePct", m.service.sample_rate);
    setInput("edgeOnly", m.service.edge_only);
    setInput("deleteAfter", m.service.delete_after);
    setInput("retentionDays", projectedRetentionDays(m.service.log_retention_days));
    if (m.service.rum_enabled) {
      if (m.service.rum_log_period !== undefined)
        setInput("rumLogPeriodS", m.service.rum_log_period);
      if (m.service.rum_sample_rate !== undefined)
        setInput("rumSamplePct", m.service.rum_sample_rate * 100);
      if (m.service.rum_retention_days !== undefined)
        setInput("rumRetentionDays", projectedRetentionDays(m.service.rum_retention_days));
    }
  }
  if (m.rum && m.rum.lines > 0) {
    setInput("rumRowsPerLine", m.rum.rows / m.rum.lines);
    if (m.rum.rows > 0)
      setInput("rumParquetBytesPerRow", m.rum.bytes / m.rum.rows);
    const sampled = (inputs.rumSamplePct / 100) * inputs.rumBeaconsPerPageview;
    if (sampled > 0)
      setInput("rumPageviewsPerDay", m.rum.lines / m.days / sampled);
  }
  const days = m.traffic?.filter((day) => day.requests !== undefined) ?? [];
  if (days.length > 0) {
    const avg = (key: "requests" | "edge_requests") =>
      days.reduce((sum, day) => sum + (day[key] ?? 0), 0) / days.length;
    setInput("requestsPerDay", Math.round(avg("requests")));
    if (days.every((day) => day.edge_requests != null))
      setInput("edgeRequestsPerDay", Math.round(avg("edge_requests")));
  }

  const converted = m.files.filter((file) => CONVERTED.has(file.status));
  const countFiles = (files: IngestFileRow[]) =>
    files.reduce((sum, file) => sum + (file.count ?? 1), 0);
  const F = countFiles(converted);
  const sized = converted.filter((file) => (file.raw_bytes ?? 0) > 0 && file.raw_size > 0 && file.rows > 0);
  const compressed = sized.length > 0
    ? sized
    : converted.filter((file) => file.raw_size > 0 && file.rows > 0);
  const compressedRows = compressed.reduce((sum, file) => sum + file.rows, 0);
  const rawBytes = compressed.reduce((sum, file) => sum + file.raw_size, 0);
  if (compressedRows > 0) setInput("gzBytesPerLine", rawBytes / compressedRows);
  if (sized.length > 0) {
    setInput(
      "rawBytesPerGzByte",
      sized.reduce((sum, file) => sum + (file.raw_bytes ?? 0), 0) /
        sized.reduce((sum, file) => sum + file.raw_size, 0),
    );
  }
  if (m.parquet.rows >= MIN_PARQUET_SAMPLE_ROWS) {
    setInput("parquetBytesPerRow", m.parquet.bytes / m.parquet.rows);
  }
  if (
    F >= MIN_WINDOW_SAMPLE_FILES &&
    m.parquet.files !== undefined &&
    m.parquet.files >= MIN_WINDOW_SAMPLE_FILES
  ) {
    setUnit("windowFilesPerFile", m.parquet.files / F);
  }
  if (F > 0 && inputs.logPeriodS > 0) {
    const periods = new Set<number>();
    for (const file of converted) {
      const seconds = file.timestamp / 1000;
      if (!file.seconds) {
        periods.add(Math.floor(seconds / inputs.logPeriodS));
        continue;
      }
      for (let s = 0; s < 60; s++) {
        if ((file.seconds[s >> 5] >>> (s & 31)) & 1) {
          periods.add(Math.floor((seconds + s) / inputs.logPeriodS));
        }
      }
    }
    setInput("filesPerPeriod", Math.max(1, F / periods.size));
  }

  // Billing totals only span the hours Fastly reported, so per-day and per-file
  // units divide by that span and count only the files converted inside it.
  const b = m.billing;
  let scorerUnavailable = b ? b.scorerUnavailable : "billing_unavailable";
  const covered =
    b?.coveredFrom != null && b.coveredTo != null && b.coveredTo > b.coveredFrom
      ? { from: b.coveredFrom, to: b.coveredTo }
      : null;
  const W = covered
    ? Math.min(m.days, (covered.to - covered.from) / DAY_MS)
    : m.days;
  const computeBandwidthBytes = b
    ? Math.max(0, b.computeBandwidthBytes - (b.scorer?.bandwidthBytes ?? 0))
    : 0;
  const billed = covered
    ? converted.filter(
        (file) => file.timestamp >= covered.from && file.timestamp < covered.to,
      )
    : converted;
  const billedF = countFiles(billed);
  const billedLines = billed.reduce((sum, file) => sum + file.rows, 0);
  // Splits a billed total into a fixed daily part and the per-file default; a
  // total below the default's share means files cost less, not a negative fixed part.
  const split = (
    total: number,
    perDay: keyof UnitCosts,
    perFile: keyof UnitCosts,
  ) => {
    const fileShare = (units[perFile] ?? 0) * billedF;
    if (billedF > 0 && total < fileShare) {
      setUnit(perFile, total / billedF);
      setUnit(perDay, 0);
    } else {
      setUnit(perDay, (total - fileShare) / W);
    }
  };
  if (b) {
    const app = b.byRole?.app;
    const worker = b.byRole?.worker;
    if (app) {
      setUnit("appRequestsPerDay", app.requests / W);
      setUnit("appVcpuMsPerDay", app.vcpuMs / W);
    }
    if (worker && billedF > 0) {
      setUnit("workerRequestsPerFile", worker.requests / billedF);
    }
    if (worker && billedLines > 0) {
      const total = worker.vcpuMs / (billedLines / 1000);
      units.summaryVcpuMsPer1kLines = Math.min(
        units.summaryVcpuMsPer1kLines,
        total,
      );
      setUnit("vcpuMsPer1kLines", total - units.summaryVcpuMsPer1kLines);
    }
    setUnit("deliveryGbPerDay", computeBandwidthBytes / 1e9 / W);
    if (b.scorer) {
      const s = b.scorer;
      const days =
        s?.coveredFrom != null && s.coveredTo != null && s.coveredTo > s.coveredFrom
          ? (s.coveredTo - s.coveredFrom) / DAY_MS
          : W;
      const share = measuredScorerShare(s.requests, days, measuredInputs.edgeRequestsPerDay ? inputs.edgeRequestsPerDay : 0);
      if (share != null) {
        setInput("scorerSharePct", share);
        setUnit("scorerVcpuMsPerRequest", s.vcpuMs / s.requests);
        if (!s.bandwidthIncomplete) setUnit("scorerBandwidthBytesPerRequest", s.bandwidthBytes / s.requests);
        if (!s.kvIncomplete) {
          setUnit("scorerKvBPerRequest", s.kvClassB / s.requests);
          setUnit("scorerKvAPerDay", s.kvClassA / days);
        }
      } else {
        scorerUnavailable = "scorer_rate_unavailable";
      }
    }
    if (!b.kvIncomplete) {
      split(b.kvClassA, "kvClassAPerDay", "kvClassAPerFile");
      split(b.kvClassB, "kvClassBPerDay", "kvClassBPerFile");
    }
    if (b.secrets !== null) setUnit("secrets", b.secrets);
  }

  if (m.fos) {
    let fileA = 0;
    let fileB = 0;
    let fixedA = 0;
    let fixedB = 0;
    let fileFrontReqs = 0;
    let fixedFrontReqs = 0;
    let fixedBytesOut = 0;
    for (const row of m.fos) {
      const perFile = PER_FILE_CALLERS.includes(row.caller);
      if (row.op_class === "A") {
        if (perFile) fileA += row.op_count;
        else fixedA += row.op_count;
        continue;
      }
      if (row.op_class === "B") {
        if (perFile) fileB += row.op_count;
        else fixedB += row.op_count;
      }
      if (!servedByCdn(row)) continue;
      if (perFile) {
        fileFrontReqs += row.op_count;
      } else {
        fixedFrontReqs += row.op_count;
        fixedBytesOut += row.bytes_out;
      }
    }
    setUnit("fosClassAPerDay", fixedA / m.days);
    setUnit("fosClassBPerDay", fixedB / m.days);
    setUnit("frontRequestsPerDay", fixedFrontReqs / m.days);
    setUnit(
      "deliveryGbPerDay",
      fixedBytesOut / 1e9 / m.days +
        computeBandwidthBytes / 1e9 / W,
    );
    // Fastly's logging PUT of each raw file is a Class A operation this app never sees. The
    // `worker:ingest` Class A ops already include the per-window summary PUTs, and those same
    // window summaries are counted again in `summaries.classAPerDay`, so subtract the per-file
    // window count (clamped at zero) to avoid double-counting them.
    if (F > 0) {
      setUnit(
        "fosClassAPerFile",
        1 + Math.max(0, fileA / F - units.windowFilesPerFile),
      );
      setUnit("fosClassBPerFile", fileB / F);
      setUnit("frontRequestsPerFile", fileFrontReqs / F);
    }
  }
  // When Fastly Platform Metrics reports the front VCL service, use its real billed totals
  // (including dashboard reads, sweeps, headers, and probes) instead of only Compute/fos_usage.
  // Subtract the modeled raw-ingest and clock-probe terms so sliders still scale them without
  // double-counting at the current measured settings.
  if (b && b.cdnRequests !== null && b.cdnBandwidthBytes != null) {
    const measuredProbesPerDay = clockProbesPerDay(inputs, units);
    const measuredProbesGbPerDay = (measuredProbesPerDay * units.clockProbeBytes) / 1e9;
    const measuredRawGbPerDay =
      ((inputs.edgeOnly ? inputs.edgeRequestsPerDay : inputs.requestsPerDay) *
        (inputs.samplePct / 100) *
        inputs.gzBytesPerLine) /
      1e9;
    const frontGbPerDay = b.cdnBandwidthBytes / 1e9 / W;
    const frontReqsPerDay = b.cdnRequests / W;
    setUnit(
      "deliveryGbPerDay",
      computeBandwidthBytes / 1e9 / W +
        Math.max(0, frontGbPerDay - measuredRawGbPerDay - measuredProbesGbPerDay),
    );
    // Subtract every front request `estimateMonthly` already models (files, probes, summaries,
    // segments, RUM, compaction) so measured `billing.cdnRequests` is never double-counted.
    const modeledFrontReqsPerDay =
      estimateMonthly(
        inputs,
        { ...units, frontRequestsPerDay: 0 },
        LIST_PRICE_RATES,
        compaction,
        { relay: m.service?.ingest_relay ?? 0 },
      ).totals.frontRequests / MONTH_DAYS;
    setUnit("frontRequestsPerDay", Math.max(0, frontReqsPerDay - modeledFrontReqsPerDay));
  }
  if (m.fixedStoredBytes !== null) {
    setUnit("fixedStoredGb", m.fixedStoredBytes / 1e9);
  }

  const staticFosUsage = m.billing?.staticFosUsage ?? null;
  const staticAssets = staticAssetsFromUsage(staticFosUsage, m.minBilledDays);

  return {
    inputs,
    units,
    measuredInputs,
    measuredUnits,
    window: { days: W, files: billedF, lines: billedLines },
    compaction,
    serviceCompaction: setting,
    rumEnabled: Boolean(m.service?.rum_enabled),
    scorerUnavailable,
    relay: m.service?.ingest_relay ?? 0,
    staticFosUsage,
    staticAssets,
  };
}

export const estimateMonthlyUsage = estimateMonthly;
