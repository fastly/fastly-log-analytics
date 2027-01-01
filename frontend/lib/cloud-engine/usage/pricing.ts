import { LIST_RATES } from "./rates";

/** Front-CDN requests (hit or miss); `DIRECT` rows are Compute calling Object Storage itself. */
export const servedByCdn = (row: { cdn_cache: string }): boolean => row.cdn_cache !== "DIRECT";

export interface PricingTier {
  /** Upper cumulative bound for this tier (Infinity for the top tier). */
  readonly upTo: number;
  /** Rate per `unitSize` units in USD. */
  readonly rate: number;
}

export const CDN_EGRESS_NEXT_TIER: Readonly<Record<number, number>> = {
  0.08: 0.08,
  0.12: 0.08,
  0.16: 0.12,
  0.18: 0.18,
  0.19: 0.14,
  0.28: 0.24,
};

/**
 * Compute progressive tiered cost. When `rateOverride` matches `defaultFirstPaidRate`,
 * full Fastly progressive tiers apply. When customized (or `0`), the free tier is still
 * respected and all billable units above it are priced at `rateOverride / unitSize`.
 */
export function priceProgressive(
  quantity: number,
  unitSize: number,
  tiers: readonly PricingTier[],
  rateOverride?: number,
  defaultFirstPaidRate?: number,
): number {
  if (!Number.isFinite(quantity) || quantity <= 0) return 0;
  const freeUpTo = tiers[0]?.rate === 0 ? tiers[0].upTo : 0;
  if (
    rateOverride !== undefined &&
    defaultFirstPaidRate !== undefined &&
    Math.abs(rateOverride - defaultFirstPaidRate) > 1e-12
  ) {
    const billable = Math.max(0, quantity - freeUpTo);
    return (billable / unitSize) * rateOverride;
  }
  let prev = 0;
  let total = 0;
  for (const tier of tiers) {
    if (quantity <= prev) break;
    const inTier = Math.min(quantity, tier.upTo) - prev;
    if (inTier > 0 && tier.rate > 0) {
      total += (inTier / unitSize) * tier.rate;
    }
    prev = tier.upTo;
  }
  return total;
}

const STORAGE_TIERS: readonly PricingTier[] = [
  { upTo: 5, rate: 0 },
  { upTo: 50_000, rate: 0.02 },
  { upTo: 500_000, rate: 0.018 },
  { upTo: Infinity, rate: 0.017 },
];

const FOS_CLASS_A_TIERS: readonly PricingTier[] = [
  { upTo: 1_000, rate: 0 },
  { upTo: Infinity, rate: 0.0025 },
];

const FOS_CLASS_B_TIERS: readonly PricingTier[] = [
  { upTo: 10_000, rate: 0 },
  { upTo: Infinity, rate: 0.004 },
];

const CDN_REQUEST_TIERS: readonly PricingTier[] = [
  { upTo: 1_000_000, rate: 0 },
  { upTo: 100_000_000, rate: 0.01 },
  { upTo: Infinity, rate: 0.0095 },
];

const COMPUTE_REQUEST_TIERS: readonly PricingTier[] = [
  { upTo: 10_000_000, rate: 0 },
  { upTo: 500_000_000, rate: 0.5 },
  { upTo: 5_000_000_000, rate: 0.49 },
  { upTo: 20_000_000_000, rate: 0.48 },
  { upTo: 50_000_000_000, rate: 0.45 },
  { upTo: 125_000_000_000, rate: 0.4 },
  { upTo: 500_000_000_000, rate: 0.3 },
  { upTo: Infinity, rate: 0.2 },
];

const COMPUTE_VCPU_TIERS: readonly PricingTier[] = [
  { upTo: 100_000_000, rate: 0 },
  { upTo: 5_000_000_000, rate: 0.05 },
  { upTo: 50_000_000_000, rate: 0.049 },
  { upTo: 200_000_000_000, rate: 0.048 },
  { upTo: 500_000_000_000, rate: 0.045 },
  { upTo: 1_000_000_000_000, rate: 0.04 },
  { upTo: 5_000_000_000_000, rate: 0.03 },
  { upTo: Infinity, rate: 0.02 },
];

const KV_CLASS_A_TIERS: readonly PricingTier[] = [
  { upTo: 100_000, rate: 0 },
  { upTo: 1_000_000, rate: 6.5 },
  { upTo: 10_000_000, rate: 6.0 },
  { upTo: Infinity, rate: 5.5 },
];

const KV_CLASS_B_TIERS: readonly PricingTier[] = [
  { upTo: 1_000_000, rate: 0 },
  { upTo: 100_000_000, rate: 0.55 },
  { upTo: 1_000_000_000, rate: 0.5 },
  { upTo: Infinity, rate: 0.45 },
];

const KV_STORAGE_TIERS: readonly PricingTier[] = [
  { upTo: 1, rate: 0 },
  { upTo: Infinity, rate: 0.5 },
];

const SECRET_TIERS: readonly PricingTier[] = [
  { upTo: 10, rate: 0 },
  { upTo: 100, rate: 5.0 },
  { upTo: 1_000, rate: 4.5 },
  { upTo: Infinity, rate: 4.0 },
];

export function priceStorageGb(gbMonths: number, ratePerGb: number = LIST_RATES.storage_rate_per_gb_month): number {
  return priceProgressive(gbMonths, 1, STORAGE_TIERS, ratePerGb, LIST_RATES.storage_rate_per_gb_month);
}

export function priceFosClassA(ops: number, ratePer1k: number = LIST_RATES.class_a_rate_per_1k): number {
  return priceProgressive(ops, 1_000, FOS_CLASS_A_TIERS, ratePer1k, LIST_RATES.class_a_rate_per_1k);
}

export function priceFosClassB(ops: number, ratePer10k: number = LIST_RATES.class_b_rate_per_10k): number {
  return priceProgressive(ops, 10_000, FOS_CLASS_B_TIERS, ratePer10k, LIST_RATES.class_b_rate_per_10k);
}

export function priceCdnEgress(gb: number, ratePerGb: number = LIST_RATES.cdn_egress_rate_per_gb): number {
  const nextRate = CDN_EGRESS_NEXT_TIER[ratePerGb];
  if (nextRate === undefined) {
    return priceProgressive(gb, 1, [{ upTo: 100, rate: 0 }, { upTo: Infinity, rate: ratePerGb }]);
  }
  return priceProgressive(gb, 1, [
    { upTo: 100, rate: 0 },
    { upTo: 10_000, rate: ratePerGb },
    { upTo: Infinity, rate: nextRate },
  ]);
}

export function priceCdnRequests(reqs: number, ratePer10k: number = LIST_RATES.cdn_request_rate_per_10k): number {
  return priceProgressive(reqs, 10_000, CDN_REQUEST_TIERS, ratePer10k, LIST_RATES.cdn_request_rate_per_10k);
}

export function priceComputeRequests(
  reqs: number,
  ratePerMillion: number = LIST_RATES.compute_request_rate_per_million,
): number {
  return priceProgressive(
    reqs,
    1_000_000,
    COMPUTE_REQUEST_TIERS,
    ratePerMillion,
    LIST_RATES.compute_request_rate_per_million,
  );
}

export function priceComputeVcpuMs(
  vcpuMs: number,
  ratePerMillionMs: number = LIST_RATES.compute_vcpu_rate_per_million_ms,
): number {
  return priceProgressive(
    vcpuMs,
    1_000_000,
    COMPUTE_VCPU_TIERS,
    ratePerMillionMs,
    LIST_RATES.compute_vcpu_rate_per_million_ms,
  );
}

export function priceKvClassA(ops: number, ratePerMillion: number = LIST_RATES.kv_class_a_rate_per_million): number {
  return priceProgressive(ops, 1_000_000, KV_CLASS_A_TIERS, ratePerMillion, LIST_RATES.kv_class_a_rate_per_million);
}

export function priceKvClassB(ops: number, ratePerMillion: number = LIST_RATES.kv_class_b_rate_per_million): number {
  return priceProgressive(ops, 1_000_000, KV_CLASS_B_TIERS, ratePerMillion, LIST_RATES.kv_class_b_rate_per_million);
}

export function priceKvStorageGb(
  gbMonths: number,
  ratePerGb: number = LIST_RATES.kv_storage_rate_per_gb_month,
): number {
  return priceProgressive(gbMonths, 1, KV_STORAGE_TIERS, ratePerGb, LIST_RATES.kv_storage_rate_per_gb_month);
}

export const BYTES_PER_GB = 1_000_000_000;

export function kvStorageGbMonthsFromHourlyMax(hourlyMaxBytes: readonly number[], hoursInMonth = 720): number {
  if (hourlyMaxBytes.length === 0 || hoursInMonth <= 0) return 0;
  let total = 0;
  for (const bytes of hourlyMaxBytes) {
    if (Number.isFinite(bytes) && bytes > 0) {
      total += bytes / BYTES_PER_GB / hoursInMonth;
    }
  }
  return total;
}

export function priceSecrets(secrets: number, ratePerMonth: number = LIST_RATES.secret_rate_per_month): number {
  return priceProgressive(secrets, 1, SECRET_TIERS, ratePerMonth, LIST_RATES.secret_rate_per_month);
}

/**
 * Billed excess vCPU ms for a single Compute Request under the contract terms:
 * `round(max(0, vcpuMs - freeMs) / roundingMs) * roundingMs`.
 */
export function billedVcpuMsPerRequest(
  vcpuMs: number,
  freeMs = 20,
  roundingMs = 10,
): number {
  const excess = Math.max(0, vcpuMs - freeMs);
  return roundingMs > 0 ? Math.round(excess / roundingMs) * roundingMs : excess;
}

export function excessVcpuRate(settings: {
  compute_vcpu_excess_rate_per_second?: number | null;
  compute_vcpu_rate_per_million_ms?: number | null;
}): number {
  const seconds = settings.compute_vcpu_excess_rate_per_second;
  if (seconds != null && Number.isFinite(seconds) && seconds >= 0) return seconds;
  const legacy = settings.compute_vcpu_rate_per_million_ms;
  return legacy != null && Number.isFinite(legacy) && legacy >= 0
    ? legacy / 1000
    : LIST_RATES.compute_vcpu_excess_rate_per_second;
}

export function billedVcpuForExecutions(
  totalVcpuMs: number,
  executions: number,
  settings: {
    compute_vcpu_free_ms_per_request: number;
    compute_vcpu_excess_rate_per_second: number;
    compute_vcpu_rounding_ms: number;
    compute_vcpu_rate_per_million_ms?: number;
  },
): { billedMs: number; usd: number } {
  if (executions <= 0 || totalVcpuMs <= 0) return { billedMs: 0, usd: 0 };
  const freeMs =
    Number.isFinite(settings.compute_vcpu_free_ms_per_request) &&
    settings.compute_vcpu_free_ms_per_request >= 0
      ? settings.compute_vcpu_free_ms_per_request
      : LIST_RATES.compute_vcpu_free_ms_per_request;
  const roundingMs =
    Number.isFinite(settings.compute_vcpu_rounding_ms) &&
    settings.compute_vcpu_rounding_ms >= 0
      ? settings.compute_vcpu_rounding_ms
      : LIST_RATES.compute_vcpu_rounding_ms;
  const perExecBilled = billedVcpuMsPerRequest(
    totalVcpuMs / executions,
    freeMs,
    roundingMs,
  );
  const billedMs = perExecBilled * executions;
  const usd = (billedMs / 1000) * excessVcpuRate(settings);
  return { billedMs, usd };
}

export const STATIC_FOS_USAGE_KEY = "static_fos_usage";

export const STATIC_ASSETS_DEFAULTS = {
  activeBytes: 80_770_249,
  immutableBytes: 72_548_139,
  hashedBytes: 8_222_110,
  objectCount: 654,
  retired30dBytes: 0,
  billedFloorBytes: 80_770_249,
  lastDeployClassAOps: 654,
  lastDeployPutOps: 654,
  lastDeployHeadOps: 0,
  lastDeployListOps: 0,
  lastDeployDeleteOps: 0,
  deploysPerMonth: 1,
  minBilledDays: LIST_RATES.min_billed_days,
} as const;

export interface StaticFosUsage {
  schema_version: 1;
  updated_at: string;
  active_bytes: number;
  immutable_bytes: number;
  hashed_bytes: number;
  object_count: number;
  retired_30d_bytes: number;
  billed_floor_bytes: number;
  last_deploy_class_a_ops: number;
  cumulative_class_a_ops: number;
  last_deploy_put_ops: number;
  last_deploy_head_ops: number;
  last_deploy_list_ops: number;
  last_deploy_delete_ops: number;
  min_billed_days: number;
}

const STATIC_FOS_KEYS = [
  "schema_version",
  "updated_at",
  "active_bytes",
  "immutable_bytes",
  "hashed_bytes",
  "object_count",
  "retired_30d_bytes",
  "billed_floor_bytes",
  "last_deploy_class_a_ops",
  "cumulative_class_a_ops",
  "last_deploy_put_ops",
  "last_deploy_head_ops",
  "last_deploy_list_ops",
  "last_deploy_delete_ops",
  "min_billed_days",
] as const;

const MAX_STATIC_FOS_BYTES = 1_000_000_000_000_000;
const MAX_STATIC_FOS_OPS = 1_000_000_000;
const MAX_STATIC_FOS_MIN_DAYS = 3_650;
const UTC_Z_RFC3339_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/;

function parseBoundedInt(record: Record<string, unknown>, key: string, max: number): number | null {
  const value = record[key];
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0 || value > max) {
    return null;
  }
  return value;
}

/** Parses and strictly validates non-secret `fla_config` `static_fos_usage` metadata. */
export function parseStaticFosUsage(raw: unknown): StaticFosUsage | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const record = raw as Record<string, unknown>;
  const keys = Object.keys(record);
  if (keys.length !== STATIC_FOS_KEYS.length) return null;
  for (const key of keys) {
    if (!(STATIC_FOS_KEYS as readonly string[]).includes(key)) return null;
  }
  if (record.schema_version !== 1) return null;
  if (
    typeof record.updated_at !== "string" ||
    !UTC_Z_RFC3339_RE.test(record.updated_at) ||
    !Number.isFinite(Date.parse(record.updated_at))
  ) {
    return null;
  }
  const active_bytes = parseBoundedInt(record, "active_bytes", MAX_STATIC_FOS_BYTES);
  const immutable_bytes = parseBoundedInt(record, "immutable_bytes", MAX_STATIC_FOS_BYTES);
  const hashed_bytes = parseBoundedInt(record, "hashed_bytes", MAX_STATIC_FOS_BYTES);
  const object_count = parseBoundedInt(record, "object_count", MAX_STATIC_FOS_OPS);
  const retired_30d_bytes = parseBoundedInt(record, "retired_30d_bytes", MAX_STATIC_FOS_BYTES);
  const billed_floor_bytes = parseBoundedInt(record, "billed_floor_bytes", MAX_STATIC_FOS_BYTES);
  const last_deploy_class_a_ops = parseBoundedInt(record, "last_deploy_class_a_ops", MAX_STATIC_FOS_OPS);
  const cumulative_class_a_ops = parseBoundedInt(record, "cumulative_class_a_ops", MAX_STATIC_FOS_OPS);
  const last_deploy_put_ops = parseBoundedInt(record, "last_deploy_put_ops", MAX_STATIC_FOS_OPS);
  const last_deploy_head_ops = parseBoundedInt(record, "last_deploy_head_ops", MAX_STATIC_FOS_OPS);
  const last_deploy_list_ops = parseBoundedInt(record, "last_deploy_list_ops", MAX_STATIC_FOS_OPS);
  const last_deploy_delete_ops = parseBoundedInt(record, "last_deploy_delete_ops", MAX_STATIC_FOS_OPS);
  const min_billed_days = parseBoundedInt(record, "min_billed_days", MAX_STATIC_FOS_MIN_DAYS);
  if (
    active_bytes === null ||
    immutable_bytes === null ||
    hashed_bytes === null ||
    object_count === null ||
    retired_30d_bytes === null ||
    billed_floor_bytes === null ||
    last_deploy_class_a_ops === null ||
    cumulative_class_a_ops === null ||
    last_deploy_put_ops === null ||
    last_deploy_head_ops === null ||
    last_deploy_list_ops === null ||
    last_deploy_delete_ops === null ||
    min_billed_days === null ||
    min_billed_days < 1
  ) {
    return null;
  }
  if (billed_floor_bytes !== active_bytes + retired_30d_bytes) return null;
  if (immutable_bytes + hashed_bytes > active_bytes) return null;
  if (last_deploy_class_a_ops !== last_deploy_put_ops + last_deploy_list_ops + last_deploy_delete_ops) {
    return null;
  }
  if (cumulative_class_a_ops < last_deploy_class_a_ops) return null;
  return {
    schema_version: 1,
    updated_at: record.updated_at,
    active_bytes,
    immutable_bytes,
    hashed_bytes,
    object_count,
    retired_30d_bytes,
    billed_floor_bytes,
    last_deploy_class_a_ops,
    cumulative_class_a_ops,
    last_deploy_put_ops,
    last_deploy_head_ops,
    last_deploy_list_ops,
    last_deploy_delete_ops,
    min_billed_days,
  };
}

export interface StaticAssetsPeriodSummary {
  billed_gb: number;
  active_gb: number;
  retired_30d_gb: number;
  billed_gb_hours: number;
  storage_usd: number;
  last_deploy_class_a_ops: number;
  last_deploy_head_ops: number;
  last_deploy_class_a_usd: number;
  last_deploy_class_b_usd: number;
  cumulative_class_a_ops: number;
  cumulative_class_a_usd: number;
  object_count: number;
  min_billed_days: number;
  updated_at: string;
  cdn_miss_gets_note: string;
}

export const STATIC_CDN_MISS_GETS_NOTE =
  "Static CDN-miss Class B GETs are included in front Platform Metrics and not broken out separately.";

export function priceStaticFosUsage(
  usage: StaticFosUsage,
  rates: {
    storage_rate_per_gb_month: number;
    class_a_rate_per_1k: number;
    class_b_rate_per_10k: number;
  },
  hours: number,
): StaticAssetsPeriodSummary {
  const safeHours = Number.isFinite(hours) && hours > 0 ? hours : 0;
  const months = safeHours / 720;
  const billed_gb = usage.billed_floor_bytes / BYTES_PER_GB;
  const active_gb = usage.active_bytes / BYTES_PER_GB;
  const retired_30d_gb = usage.retired_30d_bytes / BYTES_PER_GB;
  const billed_gb_hours = billed_gb * safeHours;
  return {
    billed_gb,
    active_gb,
    retired_30d_gb,
    billed_gb_hours,
    storage_usd: billed_gb * months * rates.storage_rate_per_gb_month,
    last_deploy_class_a_ops: usage.last_deploy_class_a_ops,
    last_deploy_head_ops: usage.last_deploy_head_ops,
    last_deploy_class_a_usd: (usage.last_deploy_class_a_ops / 1_000) * rates.class_a_rate_per_1k,
    last_deploy_class_b_usd: (usage.last_deploy_head_ops / 10_000) * rates.class_b_rate_per_10k,
    cumulative_class_a_ops: usage.cumulative_class_a_ops,
    cumulative_class_a_usd: (usage.cumulative_class_a_ops / 1_000) * rates.class_a_rate_per_1k,
    object_count: usage.object_count,
    min_billed_days: usage.min_billed_days,
    updated_at: usage.updated_at,
    cdn_miss_gets_note: STATIC_CDN_MISS_GETS_NOTE,
  };
}
