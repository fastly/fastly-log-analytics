import type { ComputeUsageResponse } from '@/lib/cloud-engine/usage/computeSeries'
import { billedVcpuForExecutions, excessVcpuRate, priceCdnEgress, priceCdnRequests, priceKvStorageGb } from '@/lib/cloud-engine/usage/pricing'
import { LIST_RATES, type PricingMode } from '@/lib/cloud-engine/usage/rates'

export const CDN_FREE_EGRESS_GB_PER_MONTH = 100
export const CDN_FREE_REQUESTS_PER_MONTH = 1_000_000

/** Matches the current incurred-cost billing math (mirrored in `shared/pricing_manifest.json`). */
export const INCURRED_PRICING_MODES = {
  storage: 'flat',
  fos_class_a: 'flat',
  fos_class_b: 'flat',
  cdn_egress: 'progressive',
  cdn_requests: 'progressive',
  compute_requests: 'flat',
  compute_vcpu_ms: 'flat',
  kv_class_a: 'flat',
  kv_class_b: 'flat',
  kv_storage: 'flat_after_free',
  secrets: 'flat_after_free',
} as const satisfies Record<string, PricingMode>

export type FreeTierInfo = {
  egressGbUsed: number
  egressGbAllowance: number
  requestsUsed: number | null
  requestsAllowance: number
  withinEgressFreeTier: boolean
  withinRequestsFreeTier: boolean
}

export type IncurredCostLine = {
  id: 'storage' | 'ops' | 'delivery' | 'compute' | 'kv' | 'scorer_compute' | 'scorer_kv' | 'secrets' | 'config'
  label: string
  /** USD, or null when the quantity is unavailable. */
  usd: number | null
  detail: string
  source: 'fastly' | 'logged' | 'none'
  /** Priced components shown under the line's total (CDN delivery: egress and requests). */
  parts?: Array<{ label: string; usd: number }>
  freeTier?: FreeTierInfo
}

export interface HighScaleRates {
  class_a_rate_per_1k: number
  class_b_rate_per_10k: number
  cdn_egress_rate_per_gb: number
  cdn_request_rate_per_10k?: number | null
  storage_rate_per_gb_month: number
  compute_request_rate_per_million?: number | null
  compute_vcpu_rate_per_million_ms?: number | null
  compute_vcpu_free_ms_per_request?: number | null
  compute_vcpu_excess_rate_per_second?: number | null
  compute_vcpu_rounding_ms?: number | null
  kv_class_a_rate_per_million?: number | null
  kv_class_b_rate_per_million?: number | null
}

/** The session-scorer Compute and KV rates from the High-Scale usage settings. */
export type ScorerRates = Pick<
  HighScaleRates,
  | 'compute_request_rate_per_million'
  | 'compute_vcpu_rate_per_million_ms'
  | 'compute_vcpu_free_ms_per_request'
  | 'compute_vcpu_excess_rate_per_second'
  | 'compute_vcpu_rounding_ms'
  | 'kv_class_a_rate_per_million'
  | 'kv_class_b_rate_per_million'
>

const fmt = (n: number) => Math.round(n).toLocaleString('en-US')

type StorageUsage = {
  billedGbHours: number | null
  storageMeasurementUnavailableReason?: string | null
  classA: number | null
  classB: number | null
  operationsSource?: string
}

export function incurredStorageLines(input: StorageUsage, r: HighScaleRates): IncurredCostLine[] {
  const accountOps = input.operationsSource === 'fastly'
  return [
    input.billedGbHours == null
      ? { id: 'storage', label: 'Object Storage', usd: null, detail: input.storageMeasurementUnavailableReason ? `Storage measurement incomplete: ${input.storageMeasurementUnavailableReason}` : 'Storage measurement unavailable', source: 'none' }
      : {
          id: 'storage',
          label: 'Object Storage',
          usd: (input.billedGbHours / 720) * r.storage_rate_per_gb_month,
          detail: `${input.billedGbHours.toFixed(2)} GB-hrs`,
          source: 'logged',
        },
    input.classA == null || input.classB == null
      ? { id: 'ops', label: 'Storage operations', usd: null, detail: 'Operations measurement unavailable', source: 'none' }
      : {
          id: 'ops',
          label: 'Storage operations',
          usd: (input.classA / 1000) * r.class_a_rate_per_1k + (input.classB / 10000) * r.class_b_rate_per_10k,
          detail: `A ${fmt(input.classA)} · B ${fmt(input.classB)}${accountOps ? ' (account-wide)' : ''}`,
          source: accountOps ? 'fastly' : 'logged',
        },
  ]
}

// Platform Metrics reports whole hours, even for shorter selections.
const billingMonths = (days: number) => Math.max(1, days * 24) / 720

/** Apply monthly CDN allowances and tier boundaries in proportion to the measured period. */
export function pricePeriodEgress(gb: number, days: number, rate: number): number | null {
  if (!Number.isFinite(days) || days <= 0) return null
  const months = billingMonths(days)
  return priceCdnEgress(gb / months, rate) * months
}

/** Monthly CDN free-tier allowances prorated over the measured period. */
export function proratedCdnFreeTier(days: number): { egressGb: number; requests: number } | null {
  if (!Number.isFinite(days) || days <= 0) return null
  const months = billingMonths(days)
  return {
    egressGb: CDN_FREE_EGRESS_GB_PER_MONTH * months,
    requests: CDN_FREE_REQUESTS_PER_MONTH * months,
  }
}

export function incurredDeliveryLine(input: {
  gb: number | null
  requests: number | null
  days: number
  source: 'fastly' | 'logged'
  requestDetail: string
}, rates: HighScaleRates): IncurredCostLine {
  const { gb, requests, days, source, requestDetail } = input
  const label = 'CDN delivery'
  const egressUsd = gb == null ? null : pricePeriodEgress(gb, days, rates.cdn_egress_rate_per_gb)
  if (gb == null || requests == null || egressUsd == null) {
    return { id: 'delivery', label, usd: null, detail: 'Delivery measurement unavailable', source: 'none' }
  }
  const months = billingMonths(days)
  const requestsUsd = priceCdnRequests(
    requests / months,
    rates.cdn_request_rate_per_10k ?? LIST_RATES.cdn_request_rate_per_10k,
  ) * months
  const allowance = proratedCdnFreeTier(days)!
  return {
    id: 'delivery',
    label,
    usd: egressUsd + requestsUsd,
    detail: `${gb.toFixed(2)} GB · ${fmt(requests)} ${requestDetail}`,
    source,
    parts: [
      { label: 'Egress', usd: egressUsd },
      { label: 'Requests', usd: requestsUsd },
    ],
    freeTier: {
      egressGbUsed: gb,
      egressGbAllowance: allowance.egressGb,
      requestsUsed: requests,
      requestsAllowance: allowance.requests,
      withinEgressFreeTier: gb <= allowance.egressGb,
      withinRequestsFreeTier: requests <= allowance.requests,
    },
  }
}

const rate = (value: number | null | undefined, fallback: number) =>
  value != null && Number.isFinite(value) ? value : fallback

type KvUsage = { kvClassA?: number; kvClassB?: number; kvIncomplete?: boolean }

export function incurredKvLine(
  id: 'kv' | 'scorer_kv',
  usage: KvUsage,
  rates: ScorerRates & { kv_storage_rate_per_gb_month?: number },
  storage?: { gb: number | null; months: number },
): IncurredCostLine {
  const label = storage ? 'KV Store (app + worker + front)' : 'KV Store (session scorer)'
  const { kvClassA, kvClassB } = usage
  if (usage.kvIncomplete || kvClassA == null || kvClassB == null) {
    return { id, label, usd: null, detail: 'KV operations measurement unavailable', source: 'none' }
  }
  const storageUsd =
    storage && storage.gb != null
      ? priceKvStorageGb(storage.gb, rates.kv_storage_rate_per_gb_month) * storage.months
      : 0
  const storageDetail =
    storage == null
      ? ''
      : storage.gb != null
        ? `${storage.gb.toFixed(2)} GB · `
        : 'Storage n/a · '
  return {
    id,
    label,
    usd: storageUsd +
      (kvClassA / 1e6) * rate(rates.kv_class_a_rate_per_million, LIST_RATES.kv_class_a_rate_per_million) +
      (kvClassB / 1e6) * rate(rates.kv_class_b_rate_per_million, LIST_RATES.kv_class_b_rate_per_million),
    detail: `${storageDetail}A ${fmt(kvClassA)} · B ${fmt(kvClassB)}`,
    source: 'fastly',
  }
}

type ScorerUsage =
  | ({ source: 'fastly'; requests: number; vcpuMs: number } & KvUsage)
  | { source: 'logged'; requests: number; sample_rate: number | null }
  | { source: 'unavailable'; reason: string }

export function incurredScorerLines(
  edition: 'cloud' | 'high-scale',
  scorer: ScorerUsage,
  r: ScorerRates,
): IncurredCostLine[] {
  const id = edition === 'cloud' ? 'scorer_compute' : 'compute'
  const kvId = edition === 'cloud' ? 'scorer_kv' : 'kv'
  const label = 'Compute (session scorer)'
  const kvLabel = 'KV Store (session scorer)'
  if (scorer.source === 'unavailable') {
    const detail = `Fastly stats unavailable (${scorer.reason.replaceAll('_', ' ')})`
    return [
      { id, label, usd: null, detail, source: 'none' },
      { id: kvId, label: kvLabel, usd: null, detail, source: 'none' },
    ]
  }
  const requestsUsd = (scorer.requests / 1e6) * rate(r.compute_request_rate_per_million, LIST_RATES.compute_request_rate_per_million)
  if (scorer.source === 'logged') {
    const sampled = scorer.sample_rate != null && scorer.sample_rate < 100 ? `, scaled from ${scorer.sample_rate}% sample` : ''
    return [
      { id, label, usd: requestsUsd, detail: `${fmt(scorer.requests)} reqs (logged${sampled}) · vCPU not logged`, source: 'logged' },
      { id: kvId, label: kvLabel, usd: null, detail: 'Needs Fastly stats', source: 'none' },
    ]
  }
  const vcpu = billedVcpuForExecutions(scorer.vcpuMs, scorer.requests, {
    compute_vcpu_free_ms_per_request: rate(r.compute_vcpu_free_ms_per_request, LIST_RATES.compute_vcpu_free_ms_per_request),
    compute_vcpu_rounding_ms: rate(r.compute_vcpu_rounding_ms, LIST_RATES.compute_vcpu_rounding_ms),
    compute_vcpu_excess_rate_per_second: excessVcpuRate(r),
  })
  return [
    {
      id, label, usd: requestsUsd + vcpu.usd,
      detail: `${fmt(scorer.requests)} reqs · ${fmt(scorer.vcpuMs)} vCPU ms`,
      source: 'fastly',
    },
    incurredKvLine(kvId, scorer, r),
  ]
}

export function highScaleIncurredLines(input: StorageUsage & {
  egressGb: number | null
  cdnRequests: number | null
  coveredDays: number
  compute?: ComputeUsageResponse
  rates: HighScaleRates
}): IncurredCostLine[] {
  const { compute, rates, egressGb, cdnRequests, coveredDays } = input
  const scorer = compute && compute.source !== 'not_applicable' && compute.scope === 'scorer' ? compute : null
  const lines = incurredStorageLines(input, rates)
  lines.push(incurredDeliveryLine({
    gb: egressGb,
    requests: cdnRequests,
    days: coveredDays,
    source: 'fastly',
    requestDetail: `reqs over ${coveredDays} days`,
  }, rates))
  if (scorer) {
    const usage: ScorerUsage = scorer.source === 'fastly'
      ? { source: 'fastly', requests: scorer.requests, vcpuMs: scorer.vcpu_ms, kvClassA: scorer.kv_class_a, kvClassB: scorer.kv_class_b }
      : scorer
    lines.push(...incurredScorerLines('high-scale', usage, rates))
  }
  return lines
}
