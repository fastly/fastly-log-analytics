import { describe, expect, it } from "vitest";
import {
  DEFAULT_COMPACTION,
  DEFAULT_INPUTS,
  DEFAULT_UNITS,
  LIST_PRICE_RATES,
  MONTH_DAYS,
  estimateMonthly,
  measureEstimate,
  rawFilesPerDay,
  type EstimateFeature,
  type EstimateMeasurements,
  type UnitCosts,
} from "./estimate";

const NO_COMPACTION = { ...DEFAULT_COMPACTION, enabled: false };
import { INGEST_ASSUMPTIONS, INGEST_LIMITS } from "./ingestShape";
import { priceCdnEgress } from "./pricing";

const MIB = 1024 * 1024;
const BASE_IDS = ["storage", "static_assets", "delivery", "compute", "kv", "secrets", "config"];

const zeroUnits = Object.fromEntries(
  Object.keys(DEFAULT_UNITS).map((key) => [key, 0]),
) as unknown as UnitCosts;
const zeroRates = Object.fromEntries(
  Object.keys(LIST_PRICE_RATES).map((key) => [key, 0]),
) as unknown as typeof LIST_PRICE_RATES;

const atRps = (rps: number, logPeriodS = 60) => ({
  ...DEFAULT_INPUTS,
  requestsPerDay: rps * 86_400,
  edgeRequestsPerDay: rps * 86_400,
  gzBytesPerLine: 88,
  logPeriodS,
});

const line = (estimate: ReturnType<typeof estimateMonthly>, id: string) =>
  estimate.lines.find((l) => l.id === id);
const feature = (estimate: ReturnType<typeof estimateMonthly>, id: EstimateFeature) =>
  estimate.featureUsd[id];

describe("high-RPS ingest costs", () => {
  it("leaves today's estimate unchanged without relay, segments or multipart", () => {
    const defaults = estimateMonthly(
      DEFAULT_INPUTS,
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
      NO_COMPACTION,
      { relay: 0 },
    );
    expect(defaults.total).toBeCloseTo(6.85603193091652, 9);
    expect(defaults.lines.map((l) => l.id)).toEqual(BASE_IDS);
    const unsplit = estimateMonthly(
      atRps(1_000),
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
      NO_COMPACTION,
      { relay: 0 },
    );
    expect(unsplit.total).toBeGreaterThan(0);
    expect(unsplit.lines.map((l) => l.id)).toEqual(BASE_IDS);
  });

  it("charges each segment of a split raw file as a worker run with skipped decompression", () => {
    const inputs = atRps(100_000, 300);
    const F = rawFilesPerDay(inputs);
    const S = 20;
    const segmentBytes = INGEST_LIMITS.segmentBytes;
    const units = {
      ...zeroUnits,
      workerRequestsPerFile: 0.125,
      windowFilesPerFile: 0.125,
    };
    const requests = estimateMonthly(
      inputs,
      units,
      { ...zeroRates, compute_request_rate_per_million: 1 },
      DEFAULT_COMPACTION,
      { relay: 0 },
    );
    expect(feature(requests, "segments")!).toBeCloseTo(
      (F * (S - 0.125) * MONTH_DAYS) / 1e6,
      6,
    );
    const skippedMib =
      ((segmentBytes / MIB) * S * (S - 1)) / 2;
    const vcpu = estimateMonthly(
      inputs,
      units,
      { ...zeroRates, compute_vcpu_rate_per_million_ms: 1, compute_vcpu_excess_rate_per_second: 0.001 },
      DEFAULT_COMPACTION,
      { relay: 0 },
    );
    expect(feature(vcpu, "segments")!).toBeCloseTo(
      (F * skippedMib * INGEST_ASSUMPTIONS.skipVcpuMsPerMib * MONTH_DAYS) / 1e6,
      6,
    );
    const classA = estimateMonthly(
      inputs,
      units,
      { ...zeroRates, class_a_rate_per_1k: 1 },
      DEFAULT_COMPACTION,
      { relay: 0 },
    );
    expect(feature(classA, "segments")!).toBeCloseTo(
      (F * (S - 0.125) * 2 * MONTH_DAYS) / 1000,
      6,
    );
    expect(feature(classA, "multipart")).toBeUndefined();
  });

  it("charges the whole raw file's CDN download again for every segment after the first", () => {
    const inputs = atRps(100_000, 300);
    const egress = { ...zeroRates, cdn_egress_rate_per_gb: 0.12 };
    const estimate = estimateMonthly(
      inputs,
      { ...zeroUnits, workerRequestsPerFile: 0.125, windowFilesPerFile: 0.125 },
      egress,
      DEFAULT_COMPACTION,
      { relay: 0 },
    );
    // Progressive CDN bandwidth pricing (free 100 GB + $0.12 up to 10 TB + $0.08 above)
    // is shared proportionally across the base download and S-1 segment re-downloads (20 total at 5:1).
    const S = 20;
    const totalEgressGb = ((inputs.edgeRequestsPerDay * 88) / 1e9) * MONTH_DAYS * S;
    const totalDeliveryUsd = priceCdnEgress(totalEgressGb, 0.12);
    expect(feature(estimate, "segments")!).toBeCloseTo(totalDeliveryUsd * ((S - 1) / S), 3);
    expect(line(estimate, "delivery")!.usd).toBeCloseTo(totalDeliveryUsd, 3);
  });

  it("does not split a file that converts whole", () => {
    const estimate = estimateMonthly(
      atRps(1_000),
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
      DEFAULT_COMPACTION,
      { relay: 0 },
    );
    expect(feature(estimate, "segments")).toBeUndefined();
  });

  it("charges multipart create, parts and complete for windows above one part", () => {
    const inputs = { ...atRps(4_000), parquetBytesPerRow: 512 };
    const F = rawFilesPerDay(inputs);
    const windows = F * 0.125;
    const bytes =
      (inputs.edgeRequestsPerDay * inputs.parquetBytesPerRow) / windows;
    const parts = Math.ceil(bytes / INGEST_LIMITS.partBytes);
    expect(parts).toBeGreaterThan(1);
    const estimate = estimateMonthly(
      inputs,
      { ...zeroUnits, windowFilesPerFile: 0.125 },
      { ...zeroRates, class_a_rate_per_1k: 1 },
      DEFAULT_COMPACTION,
      { relay: 0 },
    );
    expect(feature(estimate, "multipart")!).toBeCloseTo(
      (windows * (parts + 1) * MONTH_DAYS) / 1000,
      6,
    );
    const small = estimateMonthly(
      { ...inputs, parquetBytesPerRow: 256 },
      { ...zeroUnits, windowFilesPerFile: 0.125 },
      LIST_PRICE_RATES,
    );
    expect(feature(small, "multipart")).toBeUndefined();
  });

  it("prices all 4 shards per file even when the daily volume exceeds capacity", () => {
    const inputs = atRps(100_000);
    const { ingest } = estimateMonthly(
      inputs,
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
      DEFAULT_COMPACTION,
      { relay: 16 },
    );
    expect(ingest.segmentsPerFile).toBe(4);
    expect(ingest.relayRequestsPerDay).toBeCloseTo(
      (4 / 14) * rawFilesPerDay(inputs),
    );
  });

  it("adds a relay execution per group of relayed shards only when relaying", () => {
    const inputs = atRps(3_500);
    const direct = estimateMonthly(
      inputs,
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
      DEFAULT_COMPACTION,
      { relay: 0 },
    );
    expect(feature(direct, "relay")).toBeUndefined();
    expect(direct.ingest.relayRequestsPerDay).toBe(0);
    const relayed = estimateMonthly(
      inputs,
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
      DEFAULT_COMPACTION,
      { relay: INGEST_LIMITS.maxRelayShards },
    );
    const { relayRequestsPerDay, shardsPerDay } = relayed.ingest;
    expect(relayRequestsPerDay).toBeGreaterThanOrEqual(
      shardsPerDay / INGEST_LIMITS.maxRelayShards,
    );
    expect(relayRequestsPerDay).toBeLessThan(shardsPerDay / 2);
    // At list/contract rates (20 ms free per request), the 5 ms relay execution
    // sits inside the per-request CPU allowance and bills only the request fee in featureUsd;
    // when total Compute requests remain under Fastly's 10M/mo free tier, marginal total delta is $0.
    expect(feature(relayed, "relay")!).toBeCloseTo(
      ((relayRequestsPerDay * MONTH_DAYS) / 1e6) *
        LIST_PRICE_RATES.compute_request_rate_per_million,
      9,
    );
    expect(relayed.total - direct.total).toBeCloseTo(0, 9);
    const relayedNoAllowance = estimateMonthly(
      inputs,
      DEFAULT_UNITS,
      {
        ...LIST_PRICE_RATES,
        compute_vcpu_free_ms_per_request: 0,
        compute_vcpu_rounding_ms: 0,
      },
      DEFAULT_COMPACTION,
      { relay: INGEST_LIMITS.maxRelayShards },
    );
    expect(feature(relayedNoAllowance, "relay")!).toBeCloseTo(
      ((relayRequestsPerDay * MONTH_DAYS) / 1e6) *
        LIST_PRICE_RATES.compute_request_rate_per_million +
        ((relayRequestsPerDay *
          INGEST_ASSUMPTIONS.relayVcpuMsPerCall *
          MONTH_DAYS) /
          1e6) *
          LIST_PRICE_RATES.compute_vcpu_rate_per_million_ms,
      9,
    );
  });
});

describe("relay prefill", () => {
  const measurements: EstimateMeasurements = {
    days: 7,
    service: {
      log_period: 60,
      sample_rate: 100,
      edge_only: true,
      delete_after: true,
      log_retention_days: 30,
    },
    traffic: null,
    billing: null,
    fos: null,
    files: [],
    parquet: { bytes: 0, rows: 0 },
    fixedStoredBytes: null,
    minBilledDays: 30,
  };

  it("takes the install's ingest_relay setting, else direct dispatch", () => {
    expect(measureEstimate(measurements).relay).toBe(0);
    expect(
      measureEstimate({
        ...measurements,
        service: { ...measurements.service!, ingest_relay: 4 },
      }).relay,
    ).toBe(4);
  });
});
