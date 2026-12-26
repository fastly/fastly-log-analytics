import { describe, expect, it } from 'vitest'
import { highScaleIncurredLines, pricePeriodEgress } from './usage-incurred'

const RATES = {
  class_a_rate_per_1k: 0.0025,
  class_b_rate_per_10k: 0.004,
  cdn_egress_rate_per_gb: 0.12,
  cdn_request_rate_per_10k: 0.01,
  storage_rate_per_gb_month: 0.02,
}

const scorer = {
  source: 'fastly' as const,
  scope: 'scorer' as const,
  requests: 350_000,
  vcpu_ms: 75_000,
  billed_ms: 1_500_000,
  kv_class_a: 4,
  kv_class_b: 250_000,
  bandwidth_bytes: 0,
  app_requests: 350_000,
  worker_requests: 0,
  app_vcpu_ms: 75_000,
  worker_vcpu_ms: 0,
  covered_from: '2026-01-01T00:00:00Z',
  covered_to: '2026-01-01T02:00:00Z',
  data: [],
}

const base = {
  billedGbHours: 1440,
  classA: 20_000,
  classB: 500_000,
  operationsSource: 'logged',
  egressGb: 10,
  cdnRequests: 2_000_000,
  coveredDays: 2,
}

describe('pricePeriodEgress', () => {
  it('applies at least one hourly allowance and rejects unknown periods', () => {
    expect(pricePeriodEgress(0.1, 1 / 48, 0.12)).toBe(0)
    expect(pricePeriodEgress(1, 0, 0.12)).toBeNull()
    expect(pricePeriodEgress(1, NaN, 0.12)).toBeNull()
  })

  it('prorates the free allowance and next tier, including custom rates', () => {
    expect(pricePeriodEgress(0, 3, 0.12)).toBe(0)
    expect(pricePeriodEgress(10, 3, 0.12)).toBe(0)
    expect(pricePeriodEgress(1010, 3, 0.12)).toBeCloseTo(119.6)
    expect(pricePeriodEgress(1010, 3, 0.2)).toBeCloseTo(200)
  })
})

describe('highScaleIncurredLines', () => {
  it('prices storage, operations and CDN egress at the High-Scale rates', () => {
    const lines = highScaleIncurredLines({ ...base, rates: RATES })

    expect(lines.map((l) => l.id)).toEqual(['storage', 'ops', 'delivery'])
    expect(lines[0]).toMatchObject({ label: 'Object Storage', detail: '1440.00 GB-hrs', source: 'logged' })
    expect(lines[0].usd).toBeCloseTo(0.04, 10)
    expect(lines[1]).toMatchObject({ label: 'Storage operations', detail: 'A 20,000 · B 500,000', source: 'logged' })
    expect(lines[1].usd).toBeCloseTo(0.05 + 0.2, 10)
    expect(lines[2]).toMatchObject({ label: 'CDN delivery', detail: '10.00 GB · 2,000,000 reqs over 2 days', source: 'fastly' })
    // 10 GB / 2 days projects to 150 GB/month; 100 GB is free, then the
    // monthly $6 is prorated back to the two covered days.
    // Requests project to 30M/month; 1M is free, then $29/month is prorated.
    expect(lines[2].usd).toBeCloseTo(0.4 + (29 * 2) / 30, 10)
    expect(lines[2].parts).toEqual([
      { label: 'Egress', usd: 0.4 },
      { label: 'Requests', usd: (29 * 2) / 30 },
    ])
    expect(lines.some((line) => line.id === 'secrets')).toBe(false)
  })

  it('adds the session scorer Compute and KV lines from Fastly stats', () => {
    const lines = highScaleIncurredLines({ ...base, compute: scorer, rates: RATES })
    const compute = lines.find((l) => l.id === 'compute')
    const kv = lines.find((l) => l.id === 'kv')

    expect(compute).toMatchObject({
      label: 'Compute (session scorer)',
      detail: '350,000 reqs · 75,000 vCPU ms',
      source: 'fastly',
    })

    // 350k requests at $0.50/1M; 0.21 ms average vCPU sits under the 20 ms included per request.
    expect(compute?.usd).toBeCloseTo(0.175, 10)
    expect(kv).toMatchObject({ label: 'KV Store (session scorer)', detail: 'A 4 · B 250,000', source: 'fastly' })
    expect(kv?.usd).toBeCloseTo((4 / 1e6) * 6.5 + (250_000 / 1e6) * 0.55, 10)
  })

  it('keeps scorer bandwidth out of delivery cost', () => {
    const lines = highScaleIncurredLines({
      ...base, compute: { ...scorer, bandwidth_bytes: 10e9 }, rates: RATES,
    })
    const delivery = lines.find(line => line.id === 'delivery')!
    expect(delivery.parts?.[0].usd).toBeCloseTo(0.4)
    expect(delivery.detail).toContain('10.00 GB')
    expect(delivery.source).toBe('fastly')
  })

  it('does not confuse a missing KV class with a measured zero', () => {
    const kv = (kv_class_b?: number) => highScaleIncurredLines({
      ...base, compute: { ...scorer, kv_class_a: 0, kv_class_b }, rates: RATES,
    }).find(line => line.id === 'kv')
    expect(kv()).toMatchObject({ usd: null, source: 'none' })
    expect(kv(0)).toMatchObject({ usd: 0, source: 'fastly' })
  })

  it('leaves delivery unpriced without a period to prorate', () => {
    const lines = highScaleIncurredLines({ ...base, coveredDays: 0, rates: RATES })
    expect(lines.find(line => line.id === 'delivery')).toMatchObject({ usd: null, source: 'none' })
  })

  it('keeps delivery available when scorer bandwidth was not measured', () => {
    const lines = highScaleIncurredLines({
      ...base, compute: { ...scorer, bandwidth_bytes: null }, rates: RATES,
    })
    expect(lines.find(line => line.id === 'delivery')).toMatchObject({ usd: expect.any(Number), source: 'fastly' })
  })

  it('applies the monthly CDN request free tier at its exact boundary', () => {
    const atFreeTier = highScaleIncurredLines({
      ...base,
      egressGb: 0,
      cdnRequests: 1_000_000,
      coveredDays: 30,
      rates: RATES,
    })
    const aboveFreeTier = highScaleIncurredLines({
      ...base,
      egressGb: 0,
      cdnRequests: 1_010_000,
      coveredDays: 30,
      rates: RATES,
    })

    expect(atFreeTier.find((line) => line.id === 'delivery')?.usd).toBe(0)
    expect(atFreeTier.find((line) => line.id === 'delivery')?.freeTier).toEqual({
      egressGbUsed: 0,
      egressGbAllowance: 100,
      requestsUsed: 1_000_000,
      requestsAllowance: 1_000_000,
      withinEgressFreeTier: true,
      withinRequestsFreeTier: true,
    })
    expect(aboveFreeTier.find((line) => line.id === 'delivery')?.usd).toBeCloseTo(0.01)
    expect(aboveFreeTier.find((line) => line.id === 'delivery')?.freeTier).toMatchObject({
      withinEgressFreeTier: true,
      withinRequestsFreeTier: false,
    })
  })

  it('bills vCPU above the included milliseconds per request at the configured rates', () => {
    const heavy = { ...scorer, requests: 1_000, vcpu_ms: 50_000 }
    const rates = {
      ...RATES,
      compute_request_rate_per_million: 1,
      compute_vcpu_free_ms_per_request: 20,
      compute_vcpu_excess_rate_per_second: 0.001,
      compute_vcpu_rounding_ms: 10,
      kv_class_a_rate_per_million: 0,
      kv_class_b_rate_per_million: 0,
    }
    const lines = highScaleIncurredLines({ ...base, compute: heavy, rates })

    expect(lines.find((l) => l.id === 'compute')?.usd).toBeCloseTo(0.001 + 0.03, 10)
    expect(lines.find((l) => l.id === 'kv')?.usd).toBe(0)
  })

  it('uses a legacy vCPU rate when the per-second rate is absent', () => {
    const lines = highScaleIncurredLines({
      ...base,
      compute: { ...scorer, requests: 1_000, vcpu_ms: 50_000 },
      rates: { ...RATES, compute_request_rate_per_million: 0, compute_vcpu_rate_per_million_ms: 2 },
    })
    expect(lines.find(line => line.id === 'compute')?.usd).toBeCloseTo(0.06, 10)
  })

  it('honors an explicitly zero vCPU rate even when the legacy rate is nonzero', () => {
    const lines = highScaleIncurredLines({
      ...base,
      compute: { ...scorer, requests: 1_000, vcpu_ms: 50_000 },
      rates: {
        ...RATES,
        compute_request_rate_per_million: 0,
        compute_vcpu_excess_rate_per_second: 0,
        compute_vcpu_rate_per_million_ms: 1,
      },
    })
    expect(lines.find((line) => line.id === 'compute')?.usd).toBe(0)
  })

  it('marks the scorer lines unavailable when Fastly stats cannot be read', () => {
    const lines = highScaleIncurredLines({
      ...base,
      compute: { source: 'unavailable', reason: 'request_failed', scope: 'scorer' },
      rates: RATES,
    })

    expect(lines.find((l) => l.id === 'compute')).toMatchObject({ usd: null, source: 'none' })
    expect(lines.find((l) => l.id === 'kv')).toMatchObject({ usd: null, source: 'none' })
  })

  it('prices logged scorer preflights as Compute requests when Fastly stats are unread', () => {
    const lines = highScaleIncurredLines({
      ...base,
      compute: {
        source: 'logged',
        scope: 'scorer',
        reason: 'request_failed',
        sample_rate: 100,
        requests: 350_000,
        covered_from: null,
        covered_to: null,
        data: [],
      },
      rates: RATES,
    })

    expect(lines.find((l) => l.id === 'compute')).toMatchObject({
      label: 'Compute (session scorer)',
      detail: '350,000 reqs (logged) · vCPU not logged',
      source: 'logged',
    })
    expect(lines.find((l) => l.id === 'compute')?.usd).toBeCloseTo(0.175, 10)
    expect(lines.find((l) => l.id === 'kv')).toMatchObject({ usd: null, source: 'none', detail: 'Needs Fastly stats' })
    expect(lines.find((l) => l.id === 'delivery')).toMatchObject({ usd: expect.any(Number), source: 'fastly' })
  })

  it('omits the scorer lines when session scoring is off', () => {
    const lines = highScaleIncurredLines({
      ...base,
      compute: { source: 'not_applicable', data: [] },
      rates: RATES,
    })

    expect(lines.map((l) => l.id)).toEqual(['storage', 'ops', 'delivery'])
  })

  it('leaves a line unpriced when its measurement failed and labels account-wide operations', () => {
    const lines = highScaleIncurredLines({
      ...base,
      billedGbHours: null,
      egressGb: null,
      cdnRequests: null,
      operationsSource: 'fastly',
      rates: RATES,
    })

    expect(lines.find((l) => l.id === 'storage')).toMatchObject({ usd: null, source: 'none' })
    expect(lines.find((l) => l.id === 'delivery')).toMatchObject({ usd: null, source: 'none' })
    expect(lines.find((l) => l.id === 'ops')).toMatchObject({ source: 'fastly', detail: 'A 20,000 · B 500,000 (account-wide)' })
  })
})
