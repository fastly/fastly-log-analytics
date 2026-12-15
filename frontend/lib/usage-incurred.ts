import type { ComputeUsageResponse } from '@/lib/cloud-engine/usage/computeSeries'
import { billedVcpuForExecutions, priceCdnEgress, priceCdnRequests } from '@/lib/cloud-engine/usage/pricing'
import { LIST_RATES } from '@/lib/cloud-engine/usage/rates'

export type IncurredCostLine = {
  id: string
  label: string
  /** USD, or null when the quantity is unavailable. */
  usd: number | null
  detail: string
  source: 'fastly' | 'logged' | 'none'
  /** Priced components shown under the line's total (CDN delivery: egress and requests). */
  parts?: Array<{ label: string; usd: number }>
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

/**
 * High-Scale's incurred Fastly charges in Cloud's line format: Object Storage capacity and
 * operations, CDN egress, and, when session scoring runs, the scorer Compute service and its KV store.
 * A null quantity (its measurement failed) leaves that line unpriced.
 */
export function highScaleIncurredLines(input: {
  billedGbHours: number | null
  classA: number | null
  classB: number | null
  operationsSource?: string
  egressGb: number | null
  cdnRequests: number | null
  coveredDays: number
  compute?: ComputeUsageResponse
  rates: HighScaleRates
}): IncurredCostLine[] {
  const r = input.rates
  const accountOps = input.operationsSource === 'fastly'
  const compute = input.compute
  const scorerBandwidthUnavailable =
    (compute?.source === 'logged' || (compute?.source === 'unavailable' && compute.scope === 'scorer')) ||
    (compute?.source === 'fastly' && compute.scope === 'scorer' && compute.bandwidth_bytes == null)
  const scorerGb = compute?.source === 'fastly' && compute.scope === 'scorer' ? (compute.bandwidth_bytes ?? 0) / 1e9 : 0
  const deliveryGb = input.egressGb == null ? null : input.egressGb + scorerGb
  const lines: IncurredCostLine[] = [
    input.billedGbHours == null
      ? { id: 'storage', label: 'Object Storage', usd: null, detail: 'Storage measurement unavailable', source: 'none' }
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
    deliveryGb == null || input.cdnRequests == null || scorerBandwidthUnavailable
      ? { id: 'delivery', label: 'CDN delivery', usd: null, detail: scorerBandwidthUnavailable ? 'Scorer bandwidth measurement unavailable' : 'Delivery measurement unavailable', source: 'none' }
      : {
          id: 'delivery',
          label: 'CDN delivery',
          usd:
            priceCdnEgress(deliveryGb * 30 / input.coveredDays, r.cdn_egress_rate_per_gb) * input.coveredDays / 30 +
            priceCdnRequests(
              input.cdnRequests * 30 / input.coveredDays,
              r.cdn_request_rate_per_10k ?? LIST_RATES.cdn_request_rate_per_10k,
            ) * input.coveredDays / 30,
          detail: `${deliveryGb.toFixed(2)} GB · ${fmt(input.cdnRequests)} reqs over ${input.coveredDays} days${scorerGb > 0 ? ' (includes scorer Fastly stats)' : ''}`,
          source: 'logged',
          parts: [
            {
              label: 'Egress',
              usd: priceCdnEgress(deliveryGb * 30 / input.coveredDays, r.cdn_egress_rate_per_gb) * input.coveredDays / 30,
            },
            {
              label: 'Requests',
              usd: priceCdnRequests(
                input.cdnRequests * 30 / input.coveredDays,
                r.cdn_request_rate_per_10k ?? LIST_RATES.cdn_request_rate_per_10k,
              ) * input.coveredDays / 30,
            },
          ],
        },
  ]

  if (compute?.source === 'logged') {
    // Each logged preflight is one Compute request; vCPU and KV operations aren't logged.
    const sampled = compute.sample_rate != null && compute.sample_rate < 100 ? `, scaled from ${compute.sample_rate}% sample` : ''
    lines.push(
      {
        id: 'compute',
        label: 'Compute (session scorer)',
        usd:
          (compute.requests / 1e6) *
          (r.compute_request_rate_per_million ?? LIST_RATES.compute_request_rate_per_million),
        detail: `${fmt(compute.requests)} reqs (logged${sampled}) · vCPU not logged`,
        source: 'logged',
      },
      { id: 'kv', label: 'KV Store (session scorer)', usd: null, detail: 'Needs Fastly stats', source: 'none' },
    )
  } else if (compute?.source === 'unavailable' && compute.scope === 'scorer') {
    const detail = `Fastly stats unavailable (${compute.reason.replaceAll('_', ' ')})`
    lines.push(
      { id: 'compute', label: 'Compute (session scorer)', usd: null, detail, source: 'none' },
      { id: 'kv', label: 'KV Store (session scorer)', usd: null, detail, source: 'none' },
    )
  } else if (compute?.source === 'fastly' && compute.scope === 'scorer') {
    const rate = (value: number | null | undefined, fallback: number) =>
      value != null && Number.isFinite(value) ? value : fallback
    const vcpu = billedVcpuForExecutions(compute.vcpu_ms, compute.requests, {
      compute_vcpu_free_ms_per_request: rate(r.compute_vcpu_free_ms_per_request, LIST_RATES.compute_vcpu_free_ms_per_request),
      compute_vcpu_excess_rate_per_second: rate(
        r.compute_vcpu_excess_rate_per_second,
        LIST_RATES.compute_vcpu_excess_rate_per_second,
      ),
      compute_vcpu_rounding_ms: rate(r.compute_vcpu_rounding_ms, LIST_RATES.compute_vcpu_rounding_ms),
      compute_vcpu_rate_per_million_ms: rate(r.compute_vcpu_rate_per_million_ms, LIST_RATES.compute_vcpu_rate_per_million_ms),
    })
    const kvA = compute.kv_class_a ?? 0
    const kvB = compute.kv_class_b ?? 0
    lines.push(
      {
        id: 'compute',
        label: 'Compute (session scorer)',
        usd:
          (compute.requests / 1e6) * rate(r.compute_request_rate_per_million, LIST_RATES.compute_request_rate_per_million) +
          vcpu.usd,
        detail: `${fmt(compute.requests)} reqs · ${fmt(compute.vcpu_ms)} vCPU ms`,
        source: 'fastly',
      },
      {
        id: 'kv',
        label: 'KV Store (session scorer)',
        usd:
          (kvA / 1e6) * rate(r.kv_class_a_rate_per_million, LIST_RATES.kv_class_a_rate_per_million) +
          (kvB / 1e6) * rate(r.kv_class_b_rate_per_million, LIST_RATES.kv_class_b_rate_per_million),
        detail: `A ${fmt(kvA)} · B ${fmt(kvB)}`,
        source: 'fastly',
      },
    )
  }
  return lines
}
