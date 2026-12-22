import { describe, expect, it } from 'vitest'
import { calculate, DEFAULTS, priceQuantities, reducer, scorerPrefillFromUsage, type CalcState, type PrefillResponse } from './costCalculatorModel'

describe('High-Scale estimator inputs', () => {
  it('uses the recent file measurements and preserves edits when they refresh', () => {
    const prefill = {
      estimated_bytes_per_line: 500,
      measured_bytes_per_line: 1200,
      measured_compressed_bytes_per_line: 200,
    }
    const measured = reducer(DEFAULTS, { type: 'PREFILL', prefill: prefill as never })
    expect(measured.bytesPerLine).toBe(1200)
    expect(calculate(measured).totalGzBytesPerMonth).toBeCloseTo(calculate(measured).reqDayEffective * 200 * 30)
    const edited = reducer(measured, { type: 'SET', key: 'bytesPerLine', value: 900 })
    const refreshed = reducer(edited, { type: 'PREFILL', prefill: prefill as never })
    expect(refreshed.bytesPerLine).toBe(900)
    expect(calculate(refreshed).totalGzBytesPerMonth).toBeCloseTo(calculate(refreshed).reqDayEffective * 150 * 30)
  })

  it('keeps edited traffic when measured prefill arrives while accepting configured prices', () => {
    const edited = reducer(DEFAULTS, { type: 'SET', key: 'reqDay', value: 100_000_000 })
    const result = reducer(edited, {
      type: 'PREFILL',
      prefill: { requests_per_day: 384_023, edge_requests_per_day: 300_000, class_a_rate_per_1k: 0.012 } as never,
    })
    expect(result.reqDay).toBe(100_000_000)
    expect(result.rateA).toBe(0.012)
  })

  it('scales edge traffic when total traffic changes unless edge traffic was edited separately', () => {
    const scaled = reducer(DEFAULTS, { type: 'SET', key: 'reqDay', value: 10_000_000 })
    expect(scaled.edgeReqDay).toBe(8_000_000)
    expect(calculate(scaled).reqDayEffective).toBeGreaterThan(calculate(DEFAULTS).reqDayEffective)
    const customEdge = reducer(scaled, { type: 'SET', key: 'edgeReqDay', value: 900_000 })
    expect(reducer(customEdge, { type: 'SET', key: 'reqDay', value: 20_000_000 }).edgeReqDay).toBe(900_000)
  })

  it('preserves the edge ratio when total traffic temporarily becomes zero', () => {
    const empty = reducer(DEFAULTS, { type: 'SET', key: 'reqDay', value: 0 })
    const restored = reducer(empty, { type: 'SET', key: 'reqDay', value: 1_000_000 })
    expect(restored.edgeReqDay).toBe(800_000)
  })

  it('charges the configured CDN request rate for projected raw-file reads', () => {
    const state = reducer({ ...DEFAULTS, logPeriod: 1, logNodes: 10, edgeReqDay: 20_000_000 }, {
      type: 'PREFILL', prefill: { cdn_request_rate_per_10k: 0.02 } as never,
    })
    const result = calculate(state)
    expect(result.logFilesPerMonth).toBeGreaterThan(1_000_000)
    expect(result.costCdnRequests).toBeCloseTo((result.logFilesPerMonth - 1_000_000) / 10_000 * 0.02)
    expect(calculate({ ...state, cdnEnabled: false }).costCdnRequests).toBe(0)
  })

  it('does not infer CDN delivery pricing from the storage region', () => {
    const state = reducer(DEFAULTS, {
      type: 'PREFILL', prefill: { fos_region: 'us-east-1' } as never,
    })
    expect(state.billingZone).toBe(DEFAULTS.billingZone)
    expect(state.rateEgress).toBe(DEFAULTS.rateEgress)
  })

  it('counts RUM raw objects per node per log period, not one upload per beacon', () => {
    const base = { ...DEFAULTS, reqDay: 0, edgeReqDay: 0, rumBeaconsDay: 0, logNodes: 2, rumLogPeriod: 300 }
    const withoutRum = calculate(base)
    const withRum = calculate({ ...base, rumBeaconsDay: 1_000_000 })
    // 288 periods a day x 2 nodes writes 576 objects; two per 5-minute snapshot gives 288 archive pages.
    const rawObjects = 576 * 30
    expect(withRum.classAPerMonth - withoutRum.classAPerMonth).toBeCloseTo(rawObjects + 288 * 30 * 3)
    expect(withRum.classBPerMonth - withoutRum.classBPerMonth).toBeCloseTo(rawObjects + 288 * 30 * 3)
    const retained = calculate({ ...base, rumBeaconsDay: 1_000_000, deleteLogs: false })
    expect(retained.classBPerMonth).toBeCloseTo(rawObjects)
    expect(withRum.cdnRequestsPerMonth - withoutRum.cdnRequestsPerMonth).toBeCloseTo(rawObjects)
    // Sparse beacons mostly land alone, so each is close to its own object.
    const sparse = calculate({ ...base, rumBeaconsDay: 10 })
    expect(sparse.cdnRequestsPerMonth - withoutRum.cdnRequestsPerMonth).toBeCloseTo(300, -1)
  })

  it('uses the measured log objects per flush as the node count, through traffic edits', () => {
    const prefill = { requests_per_day: 1_000_000, edge_requests_per_day: 800_000, log_period_seconds: 60 }
    const measured = reducer(DEFAULTS, { type: 'PREFILL', prefill: { ...prefill, avg_nodes_per_flush: 6 } as never })
    expect(calculate(measured).logFilesPerMonth).toBeCloseTo(1440 * 6 * 30)
    expect(reducer(measured, { type: 'SET', key: 'edgeReqDay', value: 8_000_000 }).logNodes).toBe(6)
    expect(reducer(measured, { type: 'PREFILL', prefill: prefill as never }).logNodes).toBe(6)
    expect(reducer(DEFAULTS, { type: 'PREFILL', prefill: prefill as never }).logNodes).toBe(100)
  })

  it('uses the configured RUM log period from the prefill', () => {
    const state = reducer(DEFAULTS, { type: 'PREFILL', prefill: { rum_log_period: 600 } as never })
    expect(state.rumLogPeriod).toBe(600)
  })

  it('uses content-hashed DR snapshot baseline rather than every 5m tick', () => {
    const r = calculate({ ...DEFAULTS, snapshotIntervalMinutes: 5 })
    expect(r.drStateSnapshotsPerMonth).toBe(30)
  })

  it('matches log_discovery cadence of max(5, logPeriod) for monthly syncs', () => {
    expect(calculate({ ...DEFAULTS, logPeriod: 60 }).syncsPerMonth).toBe(1_440 * 30)
    expect(calculate({ ...DEFAULTS, logPeriod: 3 }).syncsPerMonth).toBe(17_280 * 30)
  })

  it('counts the RUM archive once without inventing a second Parquet storage tier', () => {
    const base = { ...DEFAULTS, rumBeaconsDay: 0 }
    const result = calculate({ ...base, rumBeaconsDay: 1_000_000 })
    const archive = result.storageTiers.find(tier => tier.label === 'RUM archive')
    expect(archive).toBeDefined()
    expect(result.storageTiers.find(tier => tier.label === 'RUM data')).toBeUndefined()
    expect(result.totalGBStored - calculate(base).totalGBStored).toBeCloseTo(archive!.gbMonths, 10)
  })
})

const withScorer = (over: Partial<CalcState> = {}): CalcState => ({
  ...DEFAULTS,
  edgeReqDay: 1_000_000,
  scoringEnabled: true,
  scorerMeasured: 'fastly',
  scorerSharePct: 50,
  scorerVcpuMsPerReq: 0.5,
  scorerKvBPerReq: 0.2,
  scorerKvAPerDay: 1,
  ...over,
})

describe('session scorer in the High-Scale monthly estimate', () => {
  it.each([0, 0.001])('applies the configured excess rate %s after the monthly allowance', (rate) => {
    const result = calculate(withScorer({ scorerVcpuMsPerReq: 30, vcpuExcessPerSecond: rate }))
    expect(result.costScorerVcpu).toBeCloseTo(50_000 * rate, 8)
  })

  it('includes scorer delivery even when raw-file reads bypass the CDN', () => {
    const result = calculate(withScorer({ cdnEnabled: false, scorerBandwidthBytesPerReq: 10_000 }))
    expect(result.cdnEgressGB).toBe(150)
    expect(result.costEgress).toBeCloseTo(6)
  })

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

  it('uses legacy per-million pricing when prefill has no excess rate', () => {
    const state = reducer(withScorer({ scorerVcpuMsPerReq: 30 }), {
      type: 'PREFILL',
      prefill: { compute_vcpu_rate_per_million_ms: 2 } as PrefillResponse,
    })
    expect(calculate(state).costScorerVcpu).toBeCloseTo(100)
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
      scorerSharePct: 50,
      scorerVcpuMsPerReq: 0.25,
      scorerKvBPerReq: 0.2,
      scorerKvAPerDay: 2,
      scorerMeasured: 'fastly',
    })
  })

  it('uses logged requests for the share and leaves vCPU and KV unmeasured', () => {
    const p = scorerPrefillFromUsage(
      { source: 'logged', scope: 'scorer', requests: 400_000, sample_rate: 100, data: [], reason: 'request_failed', ...window } as never,
      1_000_000,
    )

    expect(p).toEqual({ scoringEnabled: true, scorerSharePct: 20, scorerMeasured: 'logged' })
  })

  it('caps the share at 100% and reports scoring off when the scorer is not provisioned', () => {
    expect(
      scorerPrefillFromUsage({ source: 'fastly', scope: 'scorer', requests: 9_000_000, vcpu_ms: 0, kv_class_a: 0, kv_class_b: 0, ...window } as never, 1_000),
    ).toMatchObject({ scorerSharePct: 100 })
    expect(scorerPrefillFromUsage({ source: 'not_applicable', data: [] }, 1_000)).toEqual({ scoringEnabled: false })
    expect(scorerPrefillFromUsage(undefined, 1_000)).toBeNull()
  })

  it('does not assume a share when usage cannot be measured', () => {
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
