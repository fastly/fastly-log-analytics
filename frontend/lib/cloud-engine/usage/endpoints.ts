import type { components } from "@/types/api.generated";
import type { EstimateRates } from "./estimate";
import type { MeasuredEstimate } from "./estimatePrefill";
import {
  priceStaticFosUsage,
  type StaticAssetsPeriodSummary,
  type StaticFosUsage,
} from "./pricing";
import { bucketUsage, type UsageBucketBy } from "./series";
import type { StorageBillingInterval, StorageBillingSummary } from "./storageBilling";
import {
  DEFAULT_SETTINGS,
  buildSevenLineCostTable,
  selectFosUsage,
  type ComputeBilling,
  type UsageInput,
  type UsageSummary,
} from "./summary";

type ApiSchemas = components["schemas"];

export type UsageCostTable = ReturnType<typeof buildSevenLineCostTable>;

export type CloudStorageIntervalWire = ApiSchemas["StorageBillingInterval"];

export interface UsageAvailability {
  status: "ok" | "partial" | "unavailable";
  complete: boolean;
  reason: string | null;
  provenance: string[];
}

const SAFE_REASON_CODE = /^[a-z0-9_:-]+$/i;
const HTTP_STATUS_SUFFIX = /\((\d{3})\)$/;

/** Extracts a non-sensitive machine reason code from an error without leaking raw messages. */
export function extractSafeUsageReason(err: unknown, fallback: string): string {
  if (err instanceof Error) {
    const trimmed = err.message.trim();
    if (trimmed && SAFE_REASON_CODE.test(trimmed)) return trimmed;
    const statusMatch = HTTP_STATUS_SUFFIX.exec(trimmed);
    if (statusMatch) return `http_${statusMatch[1]}`;
  }
  return fallback;
}

/** Builds a canonical UsageAvailability envelope preserving `status === "ok" <=> complete && reason === null`. */
export function buildUsageAvailability(args: {
  complete: boolean;
  reason?: string | null;
  provenance?: readonly string[];
  unavailable?: boolean;
}): UsageAvailability {
  const normalizedReason =
    typeof args.reason === "string" && args.reason.trim().length > 0
      ? args.reason.trim()
      : null;
  const provenance = Array.from(args.provenance ?? []);
  if (args.complete && normalizedReason === null) {
    return { status: "ok", complete: true, reason: null, provenance };
  }
  return {
    status: args.unavailable ? "unavailable" : "partial",
    complete: false,
    reason: normalizedReason,
    provenance,
  };
}

export type CloudCurrentStorageResponse = Omit<
  ApiSchemas["CurrentStorageResponse"],
  "storage_intervals" | "availability"
> & {
  storage_intervals?: CloudStorageIntervalWire[];
  compute_requests?: number;
  compute_vcpu_ms?: number;
  compute_billed_vcpu_ms?: number;
  kv_ops?: number | null;
  cache_lookups?: number;
  cache_replaces?: number | null;
  purges?: number | null;
  incurred?: UsageCostTable;
  reconciliation?: UsageSummary["storage"];
  seven_line_table?: UsageCostTable["lines"];
  static_fos_usage?: StaticFosUsage | null;
  static_assets?: StaticAssetsPeriodSummary | null;
  availability: UsageAvailability;
};

export type CloudUsageOperationsPoint = ApiSchemas["UsageOperationsPoint"] & {
  kv_class_a?: number;
  kv_class_b?: number;
  kv_usd?: number;
};

export type CloudUsageOperationsResponse = Omit<
  ApiSchemas["UsageOperationsResponse"],
  "data" | "availability"
> & {
  data: CloudUsageOperationsPoint[];
  availability: UsageAvailability;
};

export type CloudUsageBandwidthResponse = Omit<
  ApiSchemas["UsageBandwidthResponse"],
  "availability"
> & {
  reason?: string | null;
  availability: UsageAvailability;
};

export type CloudUsageLogActivityResponse = Omit<
  ApiSchemas["UsageLogActivityResponse"],
  "availability"
> & {
  reason?: string | null;
  availability: UsageAvailability;
};

export type CloudRumBreakdownResponse<T extends Record<string, unknown> = ApiSchemas["UsageRumBreakdownResponse"]> =
  Omit<T, "availability"> & {
    availability: UsageAvailability;
  };

export function buildCloudRumBreakdownResponse<T extends Record<string, unknown>>(
  payload: T,
  opts?: {
    complete?: boolean;
    reason?: string | null;
    provenance?: readonly string[];
    unavailable?: boolean;
  },
): CloudRumBreakdownResponse<T> {
  return {
    ...payload,
    availability: buildUsageAvailability({
      complete: opts?.complete ?? true,
      reason: opts?.reason ?? null,
      provenance: opts?.provenance ?? ["cloud:rum_parquet"],
      unavailable: opts?.unavailable ?? false,
    }),
  };
}

export type CloudPrefillResponse = Omit<ApiSchemas["PrefillResponse"], "cloud_measured"> & {
  cloud_measured?: MeasuredEstimate | null;
  reason?: string | null;
};

export interface CloudStorageBillingInput {
  intervals: readonly StorageBillingInterval[];
  summary: StorageBillingSummary;
  observedAt: number | null;
  deletedBytes: number;
  deletedBytesComplete: boolean;
  deletedBytesProvenance: string;
  impact: {
    requestLogBytes: number;
    rumLogBytes: number;
    rawLogsDeleted: boolean;
    processedRequestBytes: number;
    processedRumBytes: number;
    processedObjects: number;
    processedRequestObjects: number;
    compactionDeletedBytes: number;
    retentionDeletedBytes: number;
  };
  quarantineBytes?: number;
}

export interface BuildCloudUsageEndpointsArgs {
  fromMs: number;
  toMs: number;
  by: UsageBucketBy;
  input: UsageInput;
  summary: UsageSummary;
  storageBilling?: CloudStorageBillingInput | null;
  billing?: ComputeBilling | null;
  cdnBandwidthByHour?: Array<{ t: number; bytes: number }>;
  cdnRequestsByHour?: Array<{ t: number; requests: number }>;
  cdnStatsReason?: string | null;
  omitIntervals?: boolean;
  prefillEstimate?: MeasuredEstimate | null;
  estimatedBytesPerLine?: number | null;
}

function resolveBillingZone(egressRate: number): string {
  if (Math.abs(egressRate - 0.08) < 0.001) return "MBZ100";
  if (Math.abs(egressRate - 0.18) < 0.001) return "Global";
  return "MBZ200";
}

function toSnakeCaseStorageInterval(interval: StorageBillingInterval): CloudStorageIntervalWire {
  return {
    id: interval.id,
    dataset: interval.dataset,
    kind: interval.kind,
    bytes: interval.bytes,
    created_at: interval.createdAt ?? null,
    deleted_at: interval.deletedAt ?? null,
    billed_from: interval.billedFrom,
    billed_until: interval.billedUntil,
    complete: interval.complete,
    provenance: interval.provenance,
  };
}

/**
 * Builds OpenAPI-aligned responses for all Cloud `/api/usage/*` endpoints so the
 * Cloud adapter and unit tests share one contract source of truth.
 */
export function buildCloudUsageEndpoints(args: BuildCloudUsageEndpointsArgs) {
  const {
    fromMs,
    toMs,
    by,
    input,
    summary,
    storageBilling = null,
    billing = null,
    cdnBandwidthByHour,
    cdnRequestsByHour,
    cdnStatsReason = null,
    omitIntervals = false,
    prefillEstimate = null,
    estimatedBytesPerLine = null,
  } = args;

  const { rows: fosRows, derived: derivedFos } = selectFosUsage(input.rows, input.settings);
  const points = bucketUsage(
    input.rows,
    { from: fromMs, to: toMs, by },
    cdnBandwidthByHour,
    billing?.kvByHour,
    {
      classAPerMillion: input.settings.kv_class_a_rate_per_million,
      classBPerMillion: input.settings.kv_class_b_rate_per_million,
    },
    cdnRequestsByHour,
    fosRows,
  );
  const startIso = new Date(fromMs).toISOString();
  const endIso = new Date(toMs).toISOString();
  const hasCdnRequests = cdnRequestsByHour !== undefined;
  const hasCdnStats = cdnBandwidthByHour !== undefined && cdnRequestsByHour !== undefined;
  const hasKvStats = billing?.kvByHour !== undefined;

  return {
    currentStorage(includeIntervals = !omitIntervals): CloudCurrentStorageResponse {
      const sb = storageBilling;
      const intervals = sb?.intervals ?? [];
      const liveIntervals = intervals.filter((i) => i.kind === "live");
      const hasInventory = sb?.observedAt != null && !sb.summary.provenance.includes("cloud:inventory_incomplete");
      const liveBytes = liveIntervals.length > 0 || hasInventory
        ? liveIntervals.reduce((sum, i) => sum + i.bytes, 0)
        : summary.storage.totalBytes;
      const liveFiles = liveIntervals.length;
      const deletedBytes = sb?.deletedBytes ?? 0;
      const billedGbHours =
        sb && !sb.summary.complete ? null : (sb?.summary.totalGbHours ?? 0);
      const totalBilledGbHours = sb?.summary.totalGbHours ?? 0;
      const archiveBytes = (sb?.impact.processedRequestBytes ?? 0) + (sb?.impact.processedRumBytes ?? 0);
      const archiveObjects = sb?.impact.processedObjects ?? 0;
      const observedAtMs = sb?.observedAt ?? summary.storage.snapshotAt;

      const hours = Math.max(0, (toMs - fromMs) / 3_600_000);
      const staticFosUsage = billing?.staticFosUsage ?? null;
      const staticAssets = staticFosUsage
        ? priceStaticFosUsage(staticFosUsage, input.settings, hours)
        : null;
      const storageProvenance = sb?.summary.provenance ?? [];
      const storageComplete = sb?.summary.complete ?? false;
      const storageReasons: string[] = [];
      if (sb && !storageComplete) {
        if (storageProvenance.includes("cloud:inventory_incomplete")) {
          storageReasons.push("inventory_incomplete");
        }
        if (storageProvenance.includes("cloud:ingest_files_incomplete")) {
          storageReasons.push("ingest_files_incomplete");
        }
        if (storageProvenance.includes("cloud:fos_usage")) {
          storageReasons.push("fos_usage_fallback");
        }
        if (storageReasons.length === 0) {
          storageReasons.push("storage_billing_incomplete");
        }
      }
      const storageAvailability = buildUsageAvailability({
        complete: storageComplete,
        reason: sb === null
          ? "storage_billing_unavailable"
          : storageReasons.length > 0
            ? storageReasons.join(",")
            : null,
        provenance: storageProvenance,
        unavailable: sb === null,
      });
      const costLines = buildSevenLineCostTable({
        storageMeasurementUnavailableReason: storageAvailability.reason,
        hours,
        settings: input.settings,
        billedGbHours,
        classA: summary.totals.classA,
        classB: summary.totals.classB,
        loggedCdnRequests: summary.cdnRequests,
        loggedCdnBytes: summary.cdnBytes,
        loggedComputeRequests: summary.computeRequests,
        loggedComputeVcpuMs: summary.computeVcpuMs,
        loggedComputeSegments: summary.computeSegments,
        billing,
      });

      return {
        _is_cached: false,
        live_bytes: liveBytes,
        live_files: liveFiles,
        deleted_bytes: deletedBytes,
        deleted_bytes_complete: sb?.deletedBytesComplete ?? false,
        deleted_bytes_provenance: sb?.deletedBytesProvenance ?? "unknown",
        quarantine_bytes: sb?.quarantineBytes ?? 0,
        total_billed_bytes: liveBytes + deletedBytes,
        total_billed_gb_hours: totalBilledGbHours,
        storage_billing_complete: storageComplete,
        storage_billing_provenance: storageProvenance,
        live_billed_gb_hours: sb?.summary.liveGbHours ?? 0,
        deleted_billed_gb_hours: sb?.summary.deletedGbHours ?? 0,
        minimum_billed_gb_hours: sb?.summary.minimumBilledGbHours ?? 0,
        ...(includeIntervals ? { storage_intervals: intervals.map(toSnakeCaseStorageInterval) } : {}),
        observed_at: observedAtMs !== null ? new Date(observedAtMs).toISOString() : null,
        archive_bytes: archiveBytes,
        archive_objects: archiveObjects,
        archive_expired_bytes: sb?.impact.retentionDeletedBytes ?? 0,
        compaction_deleted_bytes: sb?.impact.compactionDeletedBytes ?? 0,
        total_files: liveFiles,
        total_bytes: liveBytes,
        start: startIso,
        end: endIso,
        rum_bytes: sb?.impact.rumLogBytes ?? 0,
        regular_log_bytes: sb?.impact.requestLogBytes ?? 0,
        processed_request_bytes: sb?.impact.processedRequestBytes ?? 0,
        processed_rum_bytes: sb?.impact.processedRumBytes ?? 0,
        processed_objects: sb?.impact.processedRequestObjects ?? 0,
        raw_logs_deleted: sb?.impact.rawLogsDeleted ?? true,
        compute_requests: summary.computeRequests,
        compute_vcpu_ms: summary.computeVcpuMs,
        compute_billed_vcpu_ms: summary.computeBilledVcpuMs ?? 0,
        kv_ops: summary.kvOps,
        cache_lookups: summary.cacheLookups,
        cache_replaces: summary.cacheReplaces,
        purges: summary.purges,
        incurred: costLines,
        reconciliation: summary.storage,
        seven_line_table: costLines.lines,
        static_fos_usage: staticFosUsage,
        static_assets: staticAssets,
        availability: storageAvailability,
      };
    },
    *storageIntervals(): IterableIterator<CloudStorageIntervalWire> {
      for (const interval of storageBilling?.intervals ?? []) {
        yield toSnakeCaseStorageInterval(interval);
      }
    },

    operations(): CloudUsageOperationsResponse {
      const complete =
        input.settings.enabled &&
        !derivedFos &&
        input.telemetryCoverage?.fos_usage === true;
      const provenance = [
        derivedFos ? "cron_runs" : "fos_usage",
        ...(hasKvStats ? ["fastly:platform-metrics"] : []),
      ];
      const reason = complete
        ? null
        : !input.settings.enabled
          ? "usage_logging_disabled"
          : derivedFos
            ? "derived_from_cron_runs"
            : "fos_usage_incomplete";
      const availability = buildUsageAvailability({
        complete,
        reason,
        provenance,
        unavailable: !input.settings.enabled,
      });
      return {
        _is_cached: false,
        source: "local",
        complete,
        ...(reason ? { reason } : {}),
        provenance,
        granularity: by,
        note: derivedFos
          ? "Estimated from cron runs because the Object Storage operation ledger is empty."
          : complete
            ? "Measured from this service's local Object Storage operation ledger."
            : "Local Object Storage operation ledger is incomplete or disabled for this range.",
        fos_fields_found: complete ? ["fos_usage.class_a", "fos_usage.class_b"] : [],
        total_class_a: summary.totals.classA,
        total_class_b: summary.totals.classB,
        data: points.map((p) => ({
          date: new Date(p.t).toISOString(),
          class_a: p.classA,
          class_b: p.classB,
          ...(hasKvStats
            ? {
                kv_class_a: p.kvClassA,
                kv_class_b: p.kvClassB,
                kv_usd: p.kvUsd,
              }
            : {}),
        })),
        availability,
      };
    },

    bandwidth(): CloudUsageBandwidthResponse {
      const data = hasCdnStats ? points.map((p) => ({
        time: new Date(p.t).toISOString(),
        bandwidth_bytes: p.bytesOut,
        requests: p.requests,
      })) : [];
      const reason = hasCdnStats ? null : (cdnStatsReason ?? "platform_metrics_unavailable");
      const availability = buildUsageAvailability({
        complete: hasCdnStats,
        reason,
        provenance: hasCdnStats ? ["fastly:platform-metrics"] : [],
        unavailable: !hasCdnStats,
      });
      return {
        _is_cached: false,
        total_bytes: data.reduce((sum, p) => sum + p.bandwidth_bytes, 0),
        total_requests: data.reduce((sum, p) => sum + p.requests, 0),
        total_log_bytes: summary.bytesRead,
        granularity: by,
        complete: hasCdnStats,
        covered_from: hasCdnStats ? Math.floor(fromMs / 1000) : null,
        covered_to: hasCdnStats ? Math.floor(toMs / 1000) : null,
        ...(reason ? { reason } : {}),
        data,
        availability,
      };
    },

    logActivity(): CloudUsageLogActivityResponse {
      const data = points.map((p) => ({
        time: new Date(p.t).toISOString(),
        row_count: p.logLines,
        bytes: p.bytesOut,
        api_requests: hasCdnRequests ? p.requests : null,
        fastly_log_records: null,
      }));
      const totalRows = data.reduce((sum, p) => sum + p.row_count, 0);
      const totalBytes = data.reduce((sum, p) => sum + p.bytes, 0);
      const reason = hasCdnRequests ? null : (cdnStatsReason ?? "platform_metrics_unavailable");
      const availability = buildUsageAvailability({
        complete: reason === null,
        reason,
        provenance: hasCdnRequests
          ? ["cloud:log_activity", "fastly:platform-metrics"]
          : ["cloud:log_activity"],
        unavailable: false,
      });
      return {
        _is_cached: false,
        data,
        total_rows: totalRows,
        total_bytes: totalBytes,
        total_api_requests: hasCdnRequests ? points.reduce((sum, p) => sum + p.requests, 0) : null,
        total_fastly_log_records: null,
        ...(reason ? { reason } : {}),
        granularity: by,
        availability,
      };
    },

    prefill(): CloudPrefillResponse {
      return buildCloudPrefillResponse({
        prefillEstimate,
        settings: input.settings,
        dataDays: summary.days,
        estimatedBytesPerLine,
      });
    },

    prefillRates(): CloudPrefillRatesResponse {
      return buildCloudPrefillRatesResponse({
        settings: input.settings,
        prefillEstimate,
        dataDays: summary.days,
      });
    },
  };
}

export type CloudPrefillRatesResponse = ApiSchemas["PrefillRatesResponse"] & EstimateRates & {
  reason?: string | null;
};

export function buildCloudPrefillRatesResponse(args: {
  settings: UsageInput["settings"];
  prefillEstimate?: MeasuredEstimate | null;
  dataDays?: number;
  reason?: string | null;
}): CloudPrefillRatesResponse {
  const { settings, prefillEstimate = null, dataDays = 0, reason = null } = args;
  const inputs = prefillEstimate?.inputs;
  const zone = resolveBillingZone(settings.cdn_egress_rate_per_gb);
  return {
    _is_cached: false,
    class_a_rate_per_1k: settings.class_a_rate_per_1k,
    class_b_rate_per_10k: settings.class_b_rate_per_10k,
    cdn_egress_rate_per_gb: settings.cdn_egress_rate_per_gb,
    cdn_request_rate_per_10k: settings.cdn_request_rate_per_10k,
    storage_rate_per_gb_month: settings.storage_rate_per_gb_month,
    min_billed_days: settings.min_billed_days,
    compute_request_rate_per_million: settings.compute_request_rate_per_million,
    compute_vcpu_rate_per_million_ms: settings.compute_vcpu_rate_per_million_ms,
    compute_vcpu_free_ms_per_request: settings.compute_vcpu_free_ms_per_request,
    compute_vcpu_excess_rate_per_second: settings.compute_vcpu_excess_rate_per_second,
    compute_vcpu_rounding_ms: settings.compute_vcpu_rounding_ms,
    kv_class_a_rate_per_million: settings.kv_class_a_rate_per_million,
    kv_class_b_rate_per_million: settings.kv_class_b_rate_per_million,
    secret_rate_per_month: settings.secret_rate_per_month,
    billing_zone: zone,
    fos_region: prefillEstimate?.fosRegion ?? null,
    data_days: prefillEstimate?.window.days ?? dataDays,
    log_period_seconds: inputs?.logPeriodS ?? null,
    sample_rate: inputs?.samplePct ?? 100,
    edge_only: inputs?.edgeOnly ?? false,
    delete_after: inputs?.deleteAfter ?? true,
    log_retention_days: inputs?.retentionDays ?? 30,
    rum_retention_days: inputs?.rumRetentionDays ?? 30,
    snapshot_interval_minutes: 5,
    ...(reason ? { reason } : {}),
  };
}

export function buildCloudPrefillResponse(args: {
  prefillEstimate?: MeasuredEstimate | null;
  settings?: UsageInput["settings"];
  dataDays?: number;
  estimatedBytesPerLine?: number | null;
  reason?: string | null;
}): CloudPrefillResponse {
  const {
    prefillEstimate = null,
    settings = DEFAULT_SETTINGS,
    dataDays = 0,
    estimatedBytesPerLine = null,
    reason = null,
  } = args;
  const rates = prefillEstimate?.rates ?? settings;
  const inputs = prefillEstimate?.inputs;
  const measured = prefillEstimate?.measuredInputs;
  const requests = inputs && measured?.requestsPerDay ? inputs.requestsPerDay : null;
  const edge = inputs && measured?.edgeRequestsPerDay ? inputs.edgeRequestsPerDay : null;
  const zone = resolveBillingZone(rates.cdn_egress_rate_per_gb);
  const fallbackBytes = inputs
    ? Math.max(1, Math.round(inputs.gzBytesPerLine * inputs.rawBytesPerGzByte))
    : null;
  return {
    _is_cached: false,
    class_a_rate_per_1k: rates.class_a_rate_per_1k,
    class_b_rate_per_10k: rates.class_b_rate_per_10k,
    cdn_egress_rate_per_gb: rates.cdn_egress_rate_per_gb,
    storage_rate_per_gb_month: rates.storage_rate_per_gb_month,
    min_billed_days: inputs?.minBilledDays ?? settings.min_billed_days,
    billing_zone: zone,
    fos_region: prefillEstimate?.fosRegion ?? null,
    estimated_bytes_per_line: estimatedBytesPerLine ?? fallbackBytes,
    data_days: prefillEstimate?.window.days ?? dataDays,
    log_period_seconds: inputs?.logPeriodS ?? null,
    sample_rate: inputs?.samplePct ?? 100,
    edge_only: inputs?.edgeOnly ?? false,
    delete_after: inputs?.deleteAfter ?? true,
    log_retention_days: inputs?.retentionDays ?? 30,
    rum_retention_days: inputs?.rumRetentionDays ?? 30,
    snapshot_interval_minutes: 5,
    requests_per_day: requests == null ? null : Math.round(requests),
    edge_requests_per_day: edge == null ? null : Math.round(edge),
    edge_ratio: edge != null && requests != null && requests > 0
      ? Number(((edge / requests) * 100).toFixed(2))
      : null,
    rum_beacons_per_day: inputs ? Math.round(inputs.rumPageviewsPerDay) : null,
    ...(reason ? { reason } : {}),
    ...(prefillEstimate ? { ...prefillEstimate, cloud_measured: prefillEstimate } : { rates }),
  };
}
