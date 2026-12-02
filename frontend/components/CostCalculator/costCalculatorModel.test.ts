import { describe, expect, it } from 'vitest'
import { calculate, DEFAULTS, priceQuantities, reducer, scorerPrefillFromUsage, type CalcState } from './costCalculatorModel'

const withScorer = (over: Partial<CalcState> = {}): CalcState => ({
  ...DEFAULTS,
  edgeReqDay: 1_000_000,
  scoringEnabled: true,
  scorerSharePct: 50,
  scorerVcpuMsPerReq: 0.5,
  scorerKvBPerReq: 0.2,
  scorerKvAPerMonth: 30,
  ...over,
})

describe('session scorer in the High-Scale monthly estimate', () => {
  it('adds nothing when session scoring is off', () => {
    const off = calculate({ ...withScorer(), scoringEnabled: false })
    const base = calculate(DEFAULTS)

    expect(off.scorerRequestsPerMonth).toBe(0)
    expect(off.costScorerCompute).toBe(0)
    expect(off.costScorerKv).toBe(0)
    expect(off.totalCost).toBeCloseTo(calculate({ ...DEFAULTS, edgeReqDay: 1_000_000 }).totalCost, 10)
    expect(base.costScorerCompute).toBe(0)
  })

  it('prices one Compute request per scored edge request, plus KV, into the total', () => {
    const r = calculate(withScorer())
    const fosOnly = calculate({ ...withScorer(), scoringEnabled: false })

    // 1M edge requests/day × 30 days × 50% scored.
    expect(r.scorerRequestsPerMonth).toBe(15_000_000)
    // Fastly's tiers, as Cloud's estimate prices them: the first 10M requests a month are free,
    // then $0.50/1M; 0.5 ms average vCPU stays under the 20 ms included per request.
    expect(r.costScorerRequests).toBeCloseTo((5_000_000 / 1e6) * 0.5, 10)
    expect(r.costScorerVcpu).toBe(0)
    expect(r.costScorerCompute).toBeCloseTo(2.5, 10)
    // KV: 3M matrix reads, the first 1M free, then $0.55/1M; 30 writes sit in the 100k free tier.
    expect(r.costScorerKv).toBeCloseTo((2_000_000 / 1e6) * 0.55, 10)
    expect(r.totalCost).toBeCloseTo(fosOnly.totalCost + r.costScorerCompute + r.costScorerKv, 10)
  })

  it('charges nothing while scored traffic stays inside the free tiers', () => {
    const r = calculate(withScorer({ edgeReqDay: 100_000 }))

    // 1.5M requests and 300k matrix reads a month.
    expect(r.scorerRequestsPerMonth).toBe(1_500_000)
    expect(r.costScorerCompute).toBe(0)
    expect(r.costScorerKv).toBe(0)
  })

  it('scores edge requests whether or not logging is edge-only, and ignores the log sample rate', () => {
    const a = calculate(withScorer({ edgeOnly: false, sampleRate: 10 }))
    const b = calculate(withScorer({ edgeOnly: true, sampleRate: 100 }))

    expect(a.scorerRequestsPerMonth).toBe(b.scorerRequestsPerMonth)
  })

  it('bills vCPU above the included milliseconds per request, after the free vCPU tier', () => {
    const r = calculate(withScorer({ scorerVcpuMsPerReq: 50, scorerSharePct: 100, edgeReqDay: 1_000_000 }))

    // 30M requests × (50 − 20) ms = 900M billed ms; the first 100M are free, then $0.05/1M ms.
    expect(r.costScorerVcpu).toBeCloseTo((800_000_000 / 1e6) * 0.05, 10)
  })

  it('takes the scorer rates from the usage settings prefill', () => {
    const s = reducer(withScorer(), {
      type: 'PREFILL',
      prefill: {
        compute_request_rate_per_million: 1,
        kv_class_b_rate_per_million: 1,
        kv_class_a_rate_per_million: 0,
      } as never,
    })
    const r = calculate(s)

    // Custom contract rates apply above the free tiers: (15M − 10M) × $1/1M and (3M − 1M) × $1/1M.
    expect(r.costScorerRequests).toBeCloseTo(5, 10)
    expect(r.costScorerKv).toBeCloseTo(2, 10)
  })
})

describe('scorerPrefillFromUsage', () => {
  const window = { covered_from: '2026-11-01T00:00:00Z', covered_to: '2026-11-03T00:00:00Z' }

  it('derives the scored share and per-request vCPU and KV from measured Fastly stats', () => {
    const p = scorerPrefillFromUsage(
      { source: 'fastly', scope: 'scorer', requests: 1_000_000, vcpu_ms: 250_000, kv_class_a: 4, kv_class_b: 200_000, ...window } as never,
      1_000_000,
    )

    expect(p).toEqual({
      scoringEnabled: true,
      // 500k scored requests/day over 1M edge requests/day.
      scorerSharePct: 50,
      scorerVcpuMsPerReq: 0.25,
      scorerKvBPerReq: 0.2,
      scorerKvAPerMonth: 60,
      scorerMeasured: 'fastly',
    })
  })

  it('uses logged requests for the share and leaves vCPU and KV unmeasured', () => {
    const p = scorerPrefillFromUsage(
      { source: 'logged', scope: 'scorer', requests: 400_000, sample_rate: 100, data: [], reason: 'request_failed', ...window } as never,
      1_000_000,
    )

    expect(p).toMatchObject({ scoringEnabled: true, scorerSharePct: 20, scorerVcpuMsPerReq: 0, scorerKvBPerReq: 0, scorerMeasured: 'logged' })
  })

  it('caps the share at 100% and reports scoring off when the scorer is not provisioned', () => {
    expect(
      scorerPrefillFromUsage({ source: 'fastly', scope: 'scorer', requests: 9_000_000, vcpu_ms: 0, kv_class_a: 0, kv_class_b: 0, ...window } as never, 1_000),
    ).toMatchObject({ scorerSharePct: 100 })
    expect(scorerPrefillFromUsage({ source: 'not_applicable', data: [] }, 1_000)).toEqual({ scoringEnabled: false })
    expect(scorerPrefillFromUsage(undefined, 1_000)).toBeNull()
  })

  it('keeps scoring on at the default share when usage cannot be measured', () => {
    expect(scorerPrefillFromUsage({ source: 'unavailable', reason: 'request_failed', scope: 'scorer' }, 1_000)).toEqual({
      scoringEnabled: true,
    })
  })
})

describe('priceQuantities export for external estimators', () => {
  it('prices measured monthly quantities consistently with calculate()', () => {
    const r = calculate(DEFAULTS)
    const priced = priceQuantities(DEFAULTS, {
      classAPerMonth: r.classAPerMonth,
      classBPerMonth: r.classBPerMonth,
      gbMonthsStored: r.totalGBStored,
      cdnEgressGB: r.cdnEgressGB,
    })

    expect(priced.costA).toBeCloseTo(r.costA, 10)
    expect(priced.costB).toBeCloseTo(r.costB, 10)
    expect(priced.costStorage).toBeCloseTo(r.costStorage, 10)
    expect(priced.costEgress).toBeCloseTo(r.costEgress, 10)
  })
})
