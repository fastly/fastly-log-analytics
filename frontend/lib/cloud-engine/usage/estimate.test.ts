import { describe, expect, it } from "vitest";
import {
  COMPACT_GZ_BYTES_PER_LINE,
  COMPACT_RUM_GZ_BYTES_PER_LINE,
  DEFAULT_COMPACTION,
  DEFAULT_INPUTS,
  DEFAULT_STATIC_ASSETS,
  DEFAULT_UNITS,
  LIST_PRICE_RATES,
  SUMMARY_BASE_BYTES,
  SUMMARY_HALF_ROWS,
  compactionPlan,
  COMPACT_IDLE_INTERVAL_S,
  COMPACT_JOB_INTERVAL_S,
  COMPACT_DISPATCH_VCPU_MS,
  estimateMonthly,
  clockIntervalS,
  measureEstimate,
  rawFilesPerDay,
  staticAssetsFromUsage,
  summaryBytes,
  IDLE_WRITE_BATCH,
  idleIngestKvClassAPerDay,
  type EstimateFeature,
  type EstimateMeasurements,
  type UnitCosts,
} from "./estimate";
import { BYTES_PER_GB, STATIC_ASSETS_DEFAULTS, parseStaticFosUsage } from "./pricing";
import { LIST_RATES } from "./rates";
import { INGEST_LIMITS } from "./ingestShape";
import {
  billedVcpuForExecutions,
  incurredCost,
  summarizeUsage,
  type ComputeBilling,
} from "./summary";
import { fixtureUsageInput } from "./fixtures";

const zeroUnits = Object.fromEntries(
  Object.keys(DEFAULT_UNITS).map((key) => [key, 0]),
) as unknown as UnitCosts;

const zeroRates = Object.fromEntries(
  Object.keys(LIST_PRICE_RATES).map((key) => [key, 0]),
) as unknown as typeof LIST_PRICE_RATES;

const line = (estimate: ReturnType<typeof estimateMonthly>, id: string) =>
  estimate.lines.find((l) => l.id === id)!;
const feature = (estimate: ReturnType<typeof estimateMonthly>, id: EstimateFeature) =>
  estimate.featureUsd[id];

describe("front clock probes", () => {
  it("ticks at twice the shortest log period, between 1 and 120 s, as reconcile sets it", () => {
    const off = { ...DEFAULT_INPUTS, rumPageviewsPerDay: 0 };
    expect(clockIntervalS({ ...off, logPeriodS: 60 })).toBe(120);
    expect(clockIntervalS({ ...off, logPeriodS: 40 })).toBe(80);
    expect(clockIntervalS({ ...off, logPeriodS: 300 })).toBe(120);
    expect(clockIntervalS({ ...off, logPeriodS: 1 })).toBe(2);
    expect(clockIntervalS({ ...off, logPeriodS: 60, rumLogPeriodS: 20 })).toBe(120);
    expect(clockIntervalS({ ...DEFAULT_INPUTS, rumPageviewsPerDay: 1, logPeriodS: 60, rumLogPeriodS: 20 })).toBe(40);
    expect(clockIntervalS({ ...DEFAULT_INPUTS, rumPageviewsPerDay: 1, logPeriodS: 60, rumLogPeriodS: 1 })).toBe(10);
  });

  it("prices both health checks from every probing POP as front requests and bytes", () => {
    const units = { ...zeroUnits, clockProbeSources: 53, clockProbeBytes: 2_000 };
    const rates = { ...zeroRates, cdn_request_rate_per_10k: 0.01, cdn_egress_rate_per_gb: 0.12 };
    const quiet = { ...DEFAULT_INPUTS, requestsPerDay: 0, edgeRequestsPerDay: 0, rumPageviewsPerDay: 0 };
    const delivery = (logPeriodS: number) =>
      line(estimateMonthly({ ...quiet, logPeriodS }, units, rates), "delivery").usd;
    const probes60 = 53 * 86_400 * (1 / 120 + 1 / 240) * 30;
    const probes20 = 53 * 86_400 * (1 / 40 + 1 / 240) * 30;
    const summaryReads = 24 * 30;
    expect(delivery(60)).toBeCloseTo(((probes60 + summaryReads - 1_000_000) / 10_000) * 0.01);
    expect(delivery(20)).toBeCloseTo(((probes20 + summaryReads - 1_000_000) / 10_000) * 0.01);
    expect(delivery(300)).toBeCloseTo(delivery(60));
    expect(line(estimateMonthly({ ...quiet, logPeriodS: 60 }, units, rates), "delivery").detail)
      .toContain("57,240 clock probes/day (120 s tick / 240 s flush)");
  });
});

describe("estimateMonthly", () => {
  it("splits each multi-component line into priced parts that add up to its total", () => {
    const est = estimateMonthly(
      { ...DEFAULT_INPUTS, rumPageviewsPerDay: 10_000 },
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
    );
    const labels = (id: string) => line(est, id).parts?.map((p) => p.label);
    expect(est.lines.map((l) => l.id)).toEqual([
      "storage",
      "static_assets",
      "delivery",
      "compute",
      "kv",
      "secrets",
      "config",
    ]);
    expect(labels("storage")).toEqual(["Storage", "Class A", "Class B"]);
    expect(labels("delivery")).toEqual(["Egress", "Requests"]);
    expect(labels("compute")).toEqual(["Requests", "vCPU"]);
    expect(labels("kv")).toEqual(["Storage", "Class A", "Class B"]);
    for (const l of est.lines) {
      if (!l.parts) continue;
      expect(l.parts.length).toBeGreaterThan(1);
      expect(l.parts.reduce((sum, p) => sum + p.usd, 0)).toBeCloseTo(l.usd, 9);
    }
    expect(line(est, "secrets").parts).toBeUndefined();
  });

  it("spreads logged lines over the period's writing nodes", () => {
    const at = (linesPerDay: number) => ({
      ...DEFAULT_INPUTS,
      logPeriodS: 10,
      filesPerPeriod: 50,
      requestsPerDay: linesPerDay,
      edgeRequestsPerDay: linesPerDay,
    });
    const sparse = rawFilesPerDay(at(500));
    expect(sparse).toBeLessThanOrEqual(500);
    expect(sparse).toBeCloseTo(500, 0);
    expect(rawFilesPerDay(at(8_640 * 50))).toBeCloseTo(
      8_640 * 50 * (1 - Math.exp(-1)),
    );
    expect(rawFilesPerDay(at(1e10))).toBeCloseTo(8_640 * 50);
    expect(rawFilesPerDay(at(0))).toBe(0);
  });

  it("logs edge requests only when asked, then samples", () => {
    const inputs = {
      ...DEFAULT_INPUTS,
      requestsPerDay: 3_000_000,
      edgeRequestsPerDay: 2_000_000,
      samplePct: 10,
    };
    expect(
      estimateMonthly(inputs, zeroUnits, LIST_PRICE_RATES).linesPerDay,
    ).toBe(200_000);
    expect(
      estimateMonthly(
        { ...inputs, edgeOnly: false },
        zeroUnits,
        LIST_PRICE_RATES,
      ).linesPerDay,
    ).toBe(300_000);
  });

  it("bills deleted raw files for the minimum days and kept ones for retention", () => {
    const inputs = {
      ...DEFAULT_INPUTS,
      edgeRequestsPerDay: 10_000_000,
      gzBytesPerLine: 100,
      parquetBytesPerRow: 0,
      retentionDays: 90,
      minBilledDays: 30,
    };
    const rates = { ...LIST_PRICE_RATES, storage_rate_per_gb_month: 1 };
    const stored = (deleteAfter: boolean) =>
      line(estimateMonthly({ ...inputs, deleteAfter }, zeroUnits, rates), "storage")
        .parts!.find((p) => p.label === "Storage")!.usd;
    expect(stored(true)).toBeGreaterThanOrEqual(25);
    expect(stored(true)).toBeLessThan(25.1);
    expect(stored(false) - stored(true)).toBeCloseTo(60);
  });

  it("adds fixed daily cost to per-file and per-line work over 30 days", () => {
    const units = {
      ...zeroUnits,
      appRequestsPerDay: 1_000_000,
      workerRequestsPerFile: 0.5,
      vcpuMsPer1kLines: 10,
      fosClassAPerFile: 3,
      secrets: 12,
    };
    const inputs = {
      ...DEFAULT_INPUTS,
      edgeRequestsPerDay: 1_000_000,
      filesPerPeriod: 1,
      logPeriodS: 60,
      gzBytesPerLine: 0,
      parquetBytesPerRow: 0,
    };
    const estimate = estimateMonthly(inputs, units, LIST_PRICE_RATES, {
      ...DEFAULT_COMPACTION,
      enabled: false,
    });
    expect(estimate.filesPerDay).toBe(1_440);
    // (1,000,000 + 0.5 × 1,440) × 30 = 30,021,600 requests (minus 10M free tier); 10 × 1,000 = 10,000 vCPU ms/day across 720 worker executions (~13.89 ms/exec, within 20 ms free tier => $0 excess CPU).
    expect(line(estimate, "compute").usd).toBeCloseTo(
      ((30_021_600 - 10_000_000) / 1e6) * 0.5,
    );
    expect(line(estimate, "storage").parts!.find((p) => p.label === "Class A")!.usd).toBeCloseTo(
      (((3 * 1_440 + 25) * 30 - 1_000) / 1000) * 0.0025,
    );
    expect(line(estimate, "secrets").usd).toBe(10);
    expect(estimate.total).toBeCloseTo(
      estimate.lines.reduce((sum, l) => sum + l.usd, 0),
    );
  });

  it("includes fixed daily KV Store operations in telemetryUsd", () => {
    const units = {
      ...zeroUnits,
      kvClassAPerDay: 10_000,
      kvClassBPerDay: 50_000,
    };
    const estimate = estimateMonthly(DEFAULT_INPUTS, units, LIST_PRICE_RATES);
    expect(estimate.telemetryUsd).toBeCloseTo(
      ((10_000 * 30) / 1e6) * LIST_PRICE_RATES.kv_class_a_rate_per_million +
        ((50_000 * 30) / 1e6) * LIST_PRICE_RATES.kv_class_b_rate_per_million,
    );
  });
});

describe("RUM", () => {
  const rum = {
    ...DEFAULT_INPUTS,
    edgeRequestsPerDay: 0,
    rumPageviewsPerDay: 100_000,
    rumSamplePct: 50,
    rumBeaconsPerPageview: 1,
    rumGzBytesPerLine: 200,
    rumRowsPerLine: 8,
    rumParquetBytesPerRow: 50,
    rumLogPeriodS: 300,
    rumRetentionDays: 30,
    minBilledDays: 30,
  };

  it("is off without pageviews and adds no line", () => {
    const estimate = estimateMonthly(
      DEFAULT_INPUTS,
      zeroUnits,
      LIST_PRICE_RATES,
    );
    expect(feature(estimate, "rum")).toBeUndefined();
  });

  it("logs one batched beacon line per sampled flush and bills its requests and storage", () => {
    const rates = {
      ...LIST_PRICE_RATES,
      storage_rate_per_gb_month: 1,
      cdn_request_rate_per_10k: 1,
      class_a_rate_per_1k: 0,
      class_b_rate_per_10k: 0,
      cdn_egress_rate_per_gb: 0,
    };
    const estimate = estimateMonthly(rum, zeroUnits, rates);
    const r = estimate.rum!;
    expect(r.linesPerDay).toBe(50_000);
    expect(r.rowsPerDay).toBe(400_000);
    expect(r.storedGb).toBeCloseTo(0.01 * 30 + 0.02 * 30);
    const rumReqs = 50_000 * 30;
    expect(feature(estimate, "rum")!).toBeCloseTo(
      r.storedGb + Math.max(0, rumReqs - 1_000_000) / 10_000,
      0,
    );
    expect(estimate.total).toBeCloseTo(
      estimate.lines.reduce((sum, l) => sum + l.usd, 0),
    );
  });

  it("runs rum_ingest once per RUM log period, each listing the raw prefix", () => {
    const rates = { ...zeroRates, class_a_rate_per_1k: 1 };
    const quiet = estimateMonthly(
      { ...rum, rumPageviewsPerDay: 1e-9 },
      zeroUnits,
      rates,
    );
    expect(quiet.rum!.runsPerDay).toBe(288);
    expect(feature(quiet, "rum")!).toBeCloseTo((288 * 30) / 1000, 3);
    expect(
      estimateMonthly({ ...rum, rumLogPeriodS: 60 }, zeroUnits, rates).rum!
        .runsPerDay,
    ).toBe(1_440);
  });

  it("charges per raw RUM file like request files", () => {
    const units = {
      ...zeroUnits,
      fosClassAPerFile: 3,
      workerRequestsPerFile: 1,
    };
    const rates = {
      ...zeroRates,
      class_a_rate_per_1k: 1,
      compute_request_rate_per_million: 1e6,
    };
    const estimate = estimateMonthly(
      { ...rum, filesPerPeriod: 1, rumPageviewsPerDay: 1e9 },
      units,
      rates,
    );
    expect(estimate.rum!.filesPerDay).toBeCloseTo(288);
    expect(feature(estimate, "rum")!).toBeCloseTo(
      ((3 * 288 + 288) * 30) / 1000 + 288 * 30,
    );
  });
});

describe("summary bundles", () => {
  const inputs = {
    ...DEFAULT_INPUTS,
    edgeRequestsPerDay: 1_440_000,
    filesPerPeriod: 1,
    logPeriodS: 60,
    retentionDays: 30,
  };
  const units = {
    ...zeroUnits,
    windowFilesPerFile: 1,
    workerRequestsPerFile: 1,
    summaryVcpuMsPer1kLines: 100,
    summaryMaxKbPerWindow: 380,
  };

  it("bills rewritten partials for the minimum duration, not request retention", () => {
    const rates = { ...zeroRates, storage_rate_per_gb_month: 1 };
    const unitsWithPartials = { ...units, summaryPartialGbPerDay: 0.5 };
    for (const [retentionDays, minBilledDays] of [
      [7, 30],
      [90, 60],
    ]) {
      const settings = { ...inputs, retentionDays, minBilledDays };
      const baseline = estimateMonthly(settings, units, rates);
      const rewritten = estimateMonthly(settings, unitsWithPartials, rates);
      expect(
        feature(rewritten, "summaries")! - feature(baseline, "summaries")!,
      ).toBeCloseTo(0.5 * minBilledDays);
    }
  });

  it("grows from a fixed footer toward a ceiling as windows get busier", () => {
    expect(summaryBytes(0, 380)).toBe(SUMMARY_BASE_BYTES);
    expect(summaryBytes(SUMMARY_HALF_ROWS, 380)).toBeCloseTo(
      SUMMARY_BASE_BYTES + 190_000,
    );
    expect(summaryBytes(1e9, 380)).toBeCloseTo(
      SUMMARY_BASE_BYTES + 380_000,
      -2,
    );
  });

  it("are always on: a summary per window file plus hour and day bundles", () => {
    const estimate = estimateMonthly(inputs, units, LIST_PRICE_RATES);
    const s = estimate.summaries;
    expect(s.windowFilesPerDay).toBe(1_440);
    expect(s.classAPerDay).toBe(1_440 + 24 + 1);
    expect(s.classBPerDay).toBe(1_440 + 24);
    expect(s.vcpuMsPerDay).toBe(100 * 1_440);
    const gbPerDay =
      (1_440 * summaryBytes(1_000, 380) +
        24 * summaryBytes(60_000, 380) +
        summaryBytes(1_440_000, 380)) /
      1e9;
    expect(s.storedGb).toBeCloseTo(gbPerDay * 30);
    const billedSummaryVcpuPerDay = 80 * 1_440;
    expect(feature(estimate, "summaries")!).toBeCloseTo(
      s.storedGb * 0.02 +
        ((s.classAPerDay * 30) / 1000) * 0.0025 +
        ((s.classBPerDay * 30) / 10_000) * 0.004 +
        ((billedSummaryVcpuPerDay * 30) / 1000) * 0.00005,
    );
  });
});

describe("compaction", () => {
  const inputs = {
    ...DEFAULT_INPUTS,
    edgeRequestsPerDay: 576_000,
    filesPerPeriod: 1,
    logPeriodS: 3_600,
    parquetBytesPerRow: 1_000,
    retentionDays: 30,
    minBilledDays: 30,
  };
  const units = {
    ...zeroUnits,
    windowFilesPerFile: 24,
    compactVcpuMsPerMb: 20,
  };
  const on = { ...DEFAULT_COMPACTION, enabled: true, targetMb: 64 };

  it("does not assume dashboard-read savings without a measured read baseline", () => {
    const estimate = estimateMonthly(inputs, units, LIST_PRICE_RATES, on);
    expect(estimate.compaction!.fileReadsSavedPerDay).toBe(0);
  });

  it("defaults to 128 MB compaction and costs nothing when explicitly off", () => {
    expect(DEFAULT_COMPACTION).toMatchObject({ enabled: true, targetMb: 128 });
    const defaultEstimate = estimateMonthly(inputs, units, LIST_PRICE_RATES);
    expect(defaultEstimate.compaction).not.toBeNull();

    const offEstimate = estimateMonthly(inputs, units, LIST_PRICE_RATES, {
      ...DEFAULT_COMPACTION,
      enabled: false,
    });
    expect(offEstimate.compaction).toBeNull();
    expect(defaultEstimate.total).toBeGreaterThan(offEstimate.total);
  });

  it("counts compaction's usage in the storage, operations, delivery, Compute and KV lines instead of its own", () => {
    const baseUnits = { ...units, kvClassBPerDay: 50_000, appRequestsPerDay: 400_000 };
    const withIt = estimateMonthly(inputs, baseUnits, LIST_PRICE_RATES, on);
    const off = estimateMonthly(inputs, baseUnits, LIST_PRICE_RATES, { ...on, enabled: false });
    const c = withIt.compaction!;
    expect(withIt.lines.map((l) => l.id)).not.toContain("compaction");
    const part = (e: typeof withIt, id: string, label: string) =>
      line(e, id).parts?.find((p) => p.label === label)?.usd ?? 0;
    expect(part(withIt, "storage", "Storage") - part(off, "storage", "Storage")).toBeCloseTo(
      c.extraStoredGb * LIST_PRICE_RATES.storage_rate_per_gb_month,
    );
    expect(part(withIt, "storage", "Class A") - part(off, "storage", "Class A")).toBeCloseTo(
      ((c.classAPerDay * 30) / 1000) * LIST_PRICE_RATES.class_a_rate_per_1k,
    );
    expect(part(withIt, "kv", "Class B") - part(off, "kv", "Class B")).toBeCloseTo(
      ((c.kvClassBPerDay * 30) / 1e6) * LIST_PRICE_RATES.kv_class_b_rate_per_million,
    );
    expect(part(withIt, "compute", "Requests") - part(off, "compute", "Requests")).toBeCloseTo(
      (((c.dispatchesPerDay + c.executionsPerDay) * 30) / 1e6) *
        LIST_PRICE_RATES.compute_request_rate_per_million,
    );
  });

  it("merges up to 13 sources per execution, level by level, until the hour reaches its target count", () => {
    const plan = compactionPlan(24, 1e6, on);
    expect(plan.executions).toBe(3);
    expect(plan.sourcesRead).toBe(26);
    expect(plan.mbRewritten).toBeCloseTo(48);
    expect(plan.deletedBytes).toBeCloseTo(48e6);
    expect(plan.filesLeft).toBe(1);
  });

  it("leaves sources already at the target, and stops below two per merge", () => {
    expect(compactionPlan(24, 70e6, on).executions).toBe(0);
    expect(compactionPlan(24, 0, on).filesLeft).toBe(1);
    expect(compactionPlan(24, 40e6, on).executions).toBe(0);
    const plan = compactionPlan(9, 20e6, on);
    expect(plan.executions).toBe(3);
    expect(plan.filesLeft).toBe(3);
  });

  it("caps one execution's output at the Compute budget", () => {
    const plan = compactionPlan(26, 100e6, {
      ...on,
      targetMb: 1_000,
    });
    expect(plan.executions).toBe(13);
    expect(plan.filesLeft).toBe(13);
  });

  it("counts multipart parts from output bytes over the FOS part size", () => {
    const plan = compactionPlan(24, 1e6, on);
    // Level 1: a 13-source merge (13 MB → 2 parts) and an 11-source merge (11 MB → 2 parts);
    // level 2: a 2-source merge of 12 MB compacts (24 MB → 3 parts). 2 + 2 + 3 = 7 parts.
    const part = (bytes: number) =>
      Math.max(1, Math.ceil(bytes / INGEST_LIMITS.partBytes));
    expect(plan.partsUploaded).toBe(part(13e6) + part(11e6) + part(24e6));
    expect(plan.partsUploaded).toBe(7);
    expect(plan.partsUploaded).toBeLessThan(plan.sourcesRead);
  });

  it("prices compaction Class A from parts, the two multipart calls and the delete batches", () => {
    const estimate = estimateMonthly(inputs, units, LIST_PRICE_RATES, on);
    const hour = compactionPlan(24, 1e6, on);
    const c = estimate.compaction!;
    const deleteBatches = Math.ceil(hour.sourcesRead / 1000);
    expect(c.classAPerDay).toBe(
      (hour.partsUploaded + 2 * hour.executions + deleteBatches) * 24 + 24,
    );
    expect(c.classBPerDay).toBe(hour.sourcesRead * 24);
    expect(c.classAPerDay).toBeLessThan((hour.sourcesRead + 3 * hour.executions) * 24 + 24);
  });

  it("bills every merged-away source and intermediate compact its minimum days", () => {
    const estimate = estimateMonthly(inputs, units, LIST_PRICE_RATES, on);
    const c = estimate.compaction!;
    const parquetGb = (576_000 * 1_000) / 1e9;
    expect(c.extraStoredGb).toBeCloseTo(((parquetGb * 48) / 24) * 30, 6);
    expect(c.executionsPerDay).toBe(3 * 24);
    // Per execution: create + complete multipart upload (2) plus one part per 8 MiB of output; a
    // LIST per hour; and one DeleteObjects Class A call for the 26 merged-away sources/hour.
    // 24 → (13,11) merges then a (2) merge: 2+2 parts, then 3 parts = 7 parts/hour.
    expect(estimate.compaction!.classAPerDay).toBe((7 + 2 * 3 + 1) * 24 + 24);
    expect(c.classBPerDay).toBe(26 * 24);
    expect(c.vcpuMsPerDay - c.dispatchesPerDay * COMPACT_DISPATCH_VCPU_MS).toBeCloseTo(
      48 * 20 * 24,
    );
    const at90 = estimateMonthly(
      { ...inputs, retentionDays: 90 },
      units,
      LIST_PRICE_RATES,
      on,
    ).compaction!;
    expect(at90.extraStoredGb).toBeCloseTo(c.extraStoredGb);
  });

  it("scales compaction dispatch cadence with log period and backs off to 1800 s when idle", () => {
    const estimate = estimateMonthly(inputs, units, LIST_PRICE_RATES, on);
    const c = estimate.compaction!;
    const activeDispatches = Math.max(
      86_400 / COMPACT_IDLE_INTERVAL_S,
      86_400 / Math.max(COMPACT_JOB_INTERVAL_S, inputs.logPeriodS),
    );
    expect(COMPACT_JOB_INTERVAL_S).toBe(60);
    expect(COMPACT_IDLE_INTERVAL_S).toBe(1_800);
    expect(c.dispatchesPerDay).toBe(activeDispatches);
    expect(c.kvClassBPerDay).toBe(3 * 24 + 2 * activeDispatches);
    expect(c.vcpuMsPerDay).toBeCloseTo(
      48 * 20 * 24 + activeDispatches * COMPACT_DISPATCH_VCPU_MS,
    );

    const period300 = estimateMonthly(
      { ...inputs, logPeriodS: 300 },
      units,
      LIST_PRICE_RATES,
      on,
    ).compaction!;
    expect(period300.dispatchesPerDay).toBe(86_400 / 300);

    const fastPeriod = estimateMonthly(
      { ...inputs, logPeriodS: 60 },
      units,
      LIST_PRICE_RATES,
      on,
    ).compaction!;
    expect(fastPeriod.dispatchesPerDay).toBe(86_400 / 60);

    const idleUnits = { ...units, appRequestsPerDay: 400_000, kvClassBPerDay: 50_000 };
    const idleDispatches = 86_400 / COMPACT_IDLE_INTERVAL_S;
    const idle = estimateMonthly(
      { ...inputs, edgeRequestsPerDay: 0 },
      idleUnits,
      LIST_PRICE_RATES,
      on,
    );
    expect(idle.compaction!.executionsPerDay).toBe(0);
    expect(idle.compaction!.dispatchesPerDay).toBe(idleDispatches);
    const idleOff = estimateMonthly(
      { ...inputs, edgeRequestsPerDay: 0 },
      idleUnits,
      LIST_PRICE_RATES,
      { ...on, enabled: false },
    );
    expect(idle.total - idleOff.total).toBeCloseTo(
      (idleDispatches * 30 * LIST_PRICE_RATES.compute_request_rate_per_million) / 1e6 +
        (idleDispatches * 30 * 2 * LIST_PRICE_RATES.kv_class_b_rate_per_million) / 1e6,
      6,
    );
  });

  it("offsets the cost with fewer dashboard file reads", () => {
    const readUnits = { ...units, frontRequestsPerDay: 50_000 };
    const estimate = estimateMonthly(inputs, readUnits, LIST_PRICE_RATES, {
      ...on,
      hoursReadPerDay: 10,
    });
    expect(estimate.compaction!.fileReadsSavedPerDay).toBe(230);
    const without = estimateMonthly(inputs, readUnits, LIST_PRICE_RATES, {
      ...on,
      hoursReadPerDay: 0,
    });
    const saved = 230 * 30;
    expect(
      without.total - estimate.total,
    ).toBeCloseTo((saved / 10_000) * 0.01 + (saved / 10_000) * 0.004);
  });

  it("applies Fastly Full Site Delivery monthly free tiers (100 GB bandwidth and 1M requests)", () => {
    const rates = { ...zeroRates, cdn_egress_rate_per_gb: 0.12, cdn_request_rate_per_10k: 0.01 };
    const quiet = { ...DEFAULT_INPUTS, requestsPerDay: 0, edgeRequestsPerDay: 0, rumPageviewsPerDay: 0 };
    const under = estimateMonthly(quiet, { ...zeroUnits, deliveryGbPerDay: 3, frontRequestsPerDay: 30_000 }, rates);
    expect(line(under, "delivery").usd).toBe(0);
    const over = estimateMonthly(quiet, { ...zeroUnits, deliveryGbPerDay: 5, frontRequestsPerDay: 50_000 }, rates);
    expect(line(over, "delivery").parts!.find((p) => p.label === "Egress")!.usd).toBeCloseTo(6.0);
    expect(line(over, "delivery").parts!.find((p) => p.label === "Requests")!.usd).toBeCloseTo(0.5);
  });
});

describe("usage audit fixes", () => {
  it("charges 1.17 Class A ops per raw file, not 3", () => {
    // 1 Fastly raw-log PUT + windowFilesPerFile window PUTs + ~1/22 shard intent-manifest PUT.
    expect(DEFAULT_UNITS.fosClassAPerFile).toBeCloseTo(1.17, 10);
    expect(DEFAULT_UNITS.fosClassAPerFile).not.toBe(3);
  });

  it("keeps low-volume Class A spend realistic (~$3-4/mo, not $25-70)", () => {
    const lowVolume = {
      ...DEFAULT_INPUTS,
      requestsPerDay: 200_000,
      edgeRequestsPerDay: 200_000,
      logPeriodS: 60,
      filesPerPeriod: 25,
    };
    const classA = (units: UnitCosts) =>
      line(estimateMonthly(lowVolume, units, LIST_PRICE_RATES), "storage").parts!.find(
        (p) => p.label === "Class A",
      )!.usd;
    const fixed = classA(DEFAULT_UNITS);
    expect(fixed).toBeGreaterThan(3);
    expect(fixed).toBeLessThan(4);
    expect(classA({ ...DEFAULT_UNITS, fosClassAPerFile: 3 })).toBeGreaterThan(fixed);
    const uncapped = { ...lowVolume, filesPerPeriod: 109 };
    expect(
      line(
        estimateMonthly(uncapped, { ...DEFAULT_UNITS, fosClassAPerFile: 3 }, LIST_PRICE_RATES),
        "storage",
      ).parts!.find((p) => p.label === "Class A")!.usd,
    ).toBeGreaterThan(25);
  });

  it("keeps every priced line's parts summing to its total and lines summing to the grand total", () => {
    const est = estimateMonthly(
      {
        ...DEFAULT_INPUTS,
        requestsPerDay: 200_000,
        edgeRequestsPerDay: 200_000,
        logPeriodS: 60,
        filesPerPeriod: 25,
        rumPageviewsPerDay: 50_000,
      },
      DEFAULT_UNITS,
      LIST_PRICE_RATES,
    );
    for (const l of est.lines) {
      if (!l.parts) continue;
      expect(l.parts.reduce((sum, p) => sum + p.usd, 0)).toBeCloseTo(l.usd, 9);
    }
    expect(est.lines.reduce((sum, l) => sum + l.usd, 0)).toBeCloseTo(est.total, 9);
  });

  it("prices the combined worker window+summary vCPU once, not the free tier twice", () => {
    const u = {
      ...zeroUnits,
      workerRequestsPerFile: 1,
      windowFilesPerFile: 1,
      vcpuMsPer1kLines: 30,
      summaryVcpuMsPer1kLines: 30,
      summaryMaxKbPerWindow: 380,
    };
    const inputs = {
      ...DEFAULT_INPUTS,
      edgeRequestsPerDay: 1_440_000,
      filesPerPeriod: 1,
      logPeriodS: 60,
    };
    const rates = {
      ...zeroRates,
      compute_vcpu_excess_rate_per_second: 0.00005,
      compute_vcpu_free_ms_per_request: 20,
      compute_vcpu_rounding_ms: 10,
    };
    const est = estimateMonthly(inputs, u, rates, {
      ...DEFAULT_COMPACTION,
      enabled: false,
    });
    const L = est.linesPerDay;
    const execs = u.workerRequestsPerFile * est.filesPerDay;
    const combined =
      billedVcpuForExecutions(
        ((u.vcpuMsPer1kLines + u.summaryVcpuMsPer1kLines) * L) / 1000,
        execs,
        rates,
      ).usd * 30;
    const ingestOnly =
      billedVcpuForExecutions((u.vcpuMsPer1kLines * L) / 1000, execs, rates).usd *
      30;
    expect(feature(est, "ingest")!).toBeCloseTo(ingestOnly);
    expect(feature(est, "summaries")!).toBeCloseTo(combined - ingestOnly);
    expect(feature(est, "ingest")! + feature(est, "summaries")!).toBeCloseTo(combined);
    const doubleCountedSummary =
      billedVcpuForExecutions((u.summaryVcpuMsPer1kLines * L) / 1000, execs, rates)
        .usd * 30;
    expect(combined).toBeGreaterThan(ingestOnly + doubleCountedSummary);
  });

  it("includes compaction DeleteObjects as Class A, one call per 1,000 merged-away sources", () => {
    const inputs = {
      ...DEFAULT_INPUTS,
      edgeRequestsPerDay: 576_000,
      filesPerPeriod: 1,
      logPeriodS: 3_600,
      parquetBytesPerRow: 1_000,
    };
    const units = { ...zeroUnits, windowFilesPerFile: 24, compactVcpuMsPerMb: 20 };
    const on = { ...DEFAULT_COMPACTION, enabled: true, targetMb: 64 };
    const est = estimateMonthly(inputs, units, LIST_PRICE_RATES, on);
    const hour = compactionPlan(24, 1e6, on);
    const deleteBatches = Math.ceil(hour.sourcesRead / 1000);
    expect(deleteBatches).toBe(1);
    expect(est.compaction!.classAPerDay).toBe(
      (hour.partsUploaded + 2 * hour.executions + deleteBatches) * 24 + 24,
    );
    // Deletes are no longer free: dropping them would undercount Class A.
    expect(est.compaction!.classAPerDay).toBeGreaterThan(
      (hour.partsUploaded + 2 * hour.executions) * 24 + 24,
    );
  });

  it("scales batched idle-ingest KV writes with the log period", () => {
    expect(IDLE_WRITE_BATCH).toBe(6);
    expect(idleIngestKvClassAPerDay(300)).toBe(96);
    expect(idleIngestKvClassAPerDay(60)).toBe(480);
    expect(idleIngestKvClassAPerDay(1)).toBe(idleIngestKvClassAPerDay(5));
    expect(DEFAULT_UNITS.kvClassAPerDay).toBe(idleIngestKvClassAPerDay(300));

    const rates = { ...zeroRates, kv_class_a_rate_per_million: 1 };
    const off = { ...DEFAULT_COMPACTION, enabled: false };
    const kvClassAUsd = (est: ReturnType<typeof estimateMonthly>) =>
      line(est, "kv").parts!.find((p) => p.label === "Class A")!.usd;
    const quiet = { ...DEFAULT_INPUTS, edgeRequestsPerDay: 0, rumPageviewsPerDay: 0 };
    const est300 = estimateMonthly({ ...quiet, logPeriodS: 300 }, DEFAULT_UNITS, rates, off);
    const est60 = estimateMonthly({ ...quiet, logPeriodS: 60 }, DEFAULT_UNITS, rates, off);
    const est5 = estimateMonthly({ ...quiet, logPeriodS: 5 }, DEFAULT_UNITS, rates, off);
    expect(est300.totals.kvA).toBeCloseTo(96 * 30);
    expect(est60.totals.kvA).toBeCloseTo(480 * 30);
    expect(kvClassAUsd(est300)).toBe(0);
    expect(kvClassAUsd(est60)).toBe(0);
    expect(kvClassAUsd(est5)).toBeCloseTo((5_760 * 30 - 100_000) / 1e6);
    expect(
      kvClassAUsd(
        estimateMonthly(
          { ...quiet, logPeriodS: 60 },
          { ...DEFAULT_UNITS, kvClassAPerDay: 5_000 },
          rates,
          off,
        ),
      ),
    ).toBeCloseTo((5_000 * 30 - 100_000) / 1e6);
  });

  it("does not double-count per-window summary Class A PUTs in the measured per-file ops", () => {
    const fosRow = (op_count: number) =>
      [{ caller: "worker:ingest", op_class: "A" as const, op_count }].map((row) => ({
        timestamp: 0,
        op: "PUT",
        dataset: "x",
        cdn_cache: "DIRECT" as const,
        bytes_in: 0,
        bytes_out: 0,
        bytes_deleted: 0,
        est_cost_usd: 0,
        ...row,
      }));
    const measured = measureEstimate({
      ...base,
      parquet: { bytes: 60_000, rows: 1_000, files: 100 },
      fos: fosRow(300),
    });
    expect(measured.units.windowFilesPerFile).toBe(1);
    // fileA/F = 3; subtract the 1 window summary PUT/file already in summaries: 1 + (3 - 1) = 3.
    expect(measured.units.fosClassAPerFile).toBe(3);

    const clamped = measureEstimate({
      ...base,
      parquet: { bytes: 60_000, rows: 1_000, files: 1_000 },
      fos: fosRow(300),
    });
    expect(clamped.units.windowFilesPerFile).toBe(10);
    expect(clamped.units.fosClassAPerFile).toBe(1);
  });
});

const billing: ComputeBilling = {
  requests: 0,
  executionTimeMs: 0,
  billedTimeMs: 0,
  coveredFrom: null,
  coveredTo: null,
  cdnBandwidthBytes: 7_000_000_000,
  computeBandwidthBytes: 1_000_000_000,
  cdnRequests: 70_000 + 100,
  kvClassA: 7_000 + DEFAULT_UNITS.kvClassAPerFile * 100,
  kvClassB: 70_000 + DEFAULT_UNITS.kvClassBPerFile * 100,
  secrets: 9,
  byRole: {
    app: { requests: 700_000, vcpuMs: 2_100_000 },
    worker: { requests: 50, vcpuMs: 40_000 },
  },
};

const base: EstimateMeasurements = {
  days: 7,
  service: {
    log_period: 10,
    sample_rate: 50,
    edge_only: false,
    delete_after: true,
    log_retention_days: 14,
  },
  traffic: [
    { requests: 3_000, edge_requests: 2_000 },
    { requests: 6_000, edge_requests: 4_000 },
  ],
  billing,
  fos: null,
  files: [
    ...Array.from({ length: 100 }, (_, i) => ({
      timestamp: Math.floor(i / 2) * 10_000,
      status: "converted",
      raw_size: 10_000,
      rows: 10,
    })),
    { timestamp: 0, status: "failed", raw_size: 99_999, rows: 0 },
  ],
  parquet: { bytes: 60_000, rows: 1_000 },
  fixedStoredBytes: 2_000_000_000,
  minBilledDays: 30,
};

describe("measureEstimate", () => {
  it("uses the same files for compressed size and compression ratio when some lack decoded sizes", () => {
    const measured = measureEstimate({
      ...base,
      files: [
        { timestamp: 0, status: "converted", raw_size: 100, raw_bytes: 1000, rows: 10 },
        { timestamp: 0, status: "converted", raw_size: 4000, rows: 10 },
      ],
    });
    expect(measured.inputs.gzBytesPerLine).toBe(10);
    expect(measured.inputs.rawBytesPerGzByte).toBe(10);
  });

  it("measures the real compression ratio from decompressed and stored raw bytes", () => {
    const files = base.files.map((file) =>
      file.status === "failed" ? file : { ...file, raw_bytes: file.raw_size * 12 },
    );
    const measured = measureEstimate({ ...base, files });
    expect(measured.inputs.rawBytesPerGzByte).toBeCloseTo(12);
    expect(measured.measuredInputs.rawBytesPerGzByte).toBe(true);
    const unmeasured = measureEstimate(base);
    expect(unmeasured.inputs.rawBytesPerGzByte).toBe(DEFAULT_INPUTS.rawBytesPerGzByte);
    expect(unmeasured.measuredInputs.rawBytesPerGzByte).toBeUndefined();
  });

  it("measures summed ingest rows like the files they stand for", () => {
    const files = Array.from({ length: 6 }, (_, i) => ({
      timestamp: i * 20_000,
      status: "converted",
      raw_size: 100,
      rows: 10,
    }));
    // Two minutes, each with files at seconds 0, 20 and 40.
    const seconds: [number, number] = [1 + (1 << 20), 1 << 8];
    const summed = [0, 60_000].map((timestamp) => ({
      timestamp,
      status: "converted",
      raw_size: 300,
      rows: 30,
      count: 3,
      seconds,
    }));
    const one = measureEstimate({ ...base, files });
    const many = measureEstimate({ ...base, files: summed });
    expect(many.inputs).toEqual(one.inputs);
    expect(many.measuredInputs).toEqual(one.measuredInputs);
  });

  it("keeps unavailable edge traffic unmeasured instead of turning it into zero", () => {
    const measured = measureEstimate({ ...base, traffic: [{ requests: 1000 }] });
    expect(measured.inputs.requestsPerDay).toBe(1000);
    expect(measured.measuredInputs.edgeRequestsPerDay).toBeUndefined();
    expect(measured.inputs.edgeRequestsPerDay).toBe(DEFAULT_INPUTS.edgeRequestsPerDay);
    const zero = measureEstimate({ ...base, traffic: [{ requests: 1000, edge_requests: 0 }] });
    expect(zero.inputs.edgeRequestsPerDay).toBe(0);
    expect(zero.measuredInputs.edgeRequestsPerDay).toBe(true);
  });
  it("models a year of storage for unlimited request and RUM retention", () => {
    const { inputs } = measureEstimate({
      ...base,
      service: { ...base.service!, log_retention_days: 0, rum_enabled: true, rum_retention_days: 0 },
    });
    expect(inputs).toMatchObject({ retentionDays: 365, rumRetentionDays: 365 });
  });

  it("takes traffic and logging settings from the logged service", () => {
    const { inputs, measuredInputs } = measureEstimate(base);
    expect(inputs).toMatchObject({
      requestsPerDay: 4_500,
      edgeRequestsPerDay: 3_000,
      samplePct: 50,
      edgeOnly: false,
      deleteAfter: true,
      retentionDays: 14,
      logPeriodS: 10,
      filesPerPeriod: 2,
      gzBytesPerLine: 1_000,
      parquetBytesPerRow: 60,
    });
    expect(measuredInputs.requestsPerDay).toBe(true);
  });

  it("splits billed totals into per-file work and a fixed daily remainder", () => {
    const { units, measuredUnits } = measureEstimate(base);
    expect(units.appRequestsPerDay).toBe(100_000);
    expect(units.appVcpuMsPerDay).toBe(300_000);
    expect(units.workerRequestsPerFile).toBe(0.5);
    expect(units.vcpuMsPer1kLines + units.summaryVcpuMsPer1kLines).toBe(40_000);
    // Uses real Fastly front-service totals (minus modeled probes and raw ingest so sliders stay accurate).
    // base's synthetic cdnRequests (10,014/day) is below its modeled clock probes, so the remainder clamps to 0.
    expect(units.frontRequestsPerDay).toBe(0);
    expect(units.deliveryGbPerDay).toBeGreaterThan(1 / 7);
    expect(units.kvClassAPerDay).toBe(1_000);
    expect(units.kvClassBPerDay).toBe(10_000);
    expect(units.secrets).toBe(9);
    expect(units.fixedStoredGb).toBe(2);
    expect(measuredUnits.kvClassAPerFile).toBeUndefined();
  });

  it("divides billed totals by the span Fastly actually reported", () => {
    const DAY = 86_400_000;
    const late = Array.from({ length: 100 }, () => ({
      timestamp: 3 * DAY,
      status: "converted",
      raw_size: 10_000,
      rows: 10,
    }));
    const { units, window } = measureEstimate({
      ...base,
      billing: { ...billing, coveredFrom: 0, coveredTo: 2 * DAY },
      files: [...base.files, ...late],
    });
    expect(window.days).toBe(2);
    expect(window.files).toBe(100);
    expect(units.appRequestsPerDay).toBe(350_000);
    expect(units.workerRequestsPerFile).toBe(0.5);
    expect(units.vcpuMsPer1kLines + units.summaryVcpuMsPer1kLines).toBe(40_000);
    // 2-day span: 1 GB/2 compute + (7 GB/2 front - modeled raw/probes).
    expect(units.deliveryGbPerDay).toBeGreaterThan(3.0);
    expect(units.deliveryGbPerDay).toBeLessThan(4.0);
  });

  it("prices worker summaries once and keeps bundle maintenance in the billed app total", () => {
    const { units } = measureEstimate({
      ...base,
      billing: {
        ...billing,
        byRole: {
          app: { requests: 700_000, vcpuMs: 70_000_000 },
          worker: { requests: 50, vcpuMs: 400 },
        },
      },
    });
    const estimate = estimateMonthly(
      { ...DEFAULT_INPUTS, edgeRequestsPerDay: 1_000 },
      units,
      { ...zeroRates, compute_vcpu_rate_per_million_ms: 1e6, compute_vcpu_excess_rate_per_second: 1000 },
      { ...DEFAULT_COMPACTION, enabled: false },
    );
    expect(line(estimate, "compute").usd).toBeCloseTo((10_000_000 + 400) * 30 - 100_000_000, 6);
  });

  it("caps the estimated summary share at the measured worker CPU", () => {
    const { units, measuredUnits } = measureEstimate({
      ...base,
      billing: {
        ...billing,
        byRole: { worker: { requests: 50, vcpuMs: 10 } },
      },
    });
    expect(units.vcpuMsPer1kLines).toBe(0);
    expect(units.summaryVcpuMsPer1kLines).toBe(10);
    expect(units.vcpuMsPer1kLines + units.summaryVcpuMsPer1kLines).toBe(10);
    expect(measuredUnits.summaryVcpuMsPer1kLines).toBeUndefined();
    const estimate = estimateMonthly(
      { ...DEFAULT_INPUTS, edgeRequestsPerDay: 1_000 },
      { ...units, appVcpuMsPerDay: 10_000_000 },
      { ...zeroRates, compute_vcpu_rate_per_million_ms: 1e6, compute_vcpu_excess_rate_per_second: 1000 },
      { ...DEFAULT_COMPACTION, enabled: false },
    );
    expect(line(estimate, "compute").usd).toBeCloseTo((10_000_000 + 10) * 30 - 100_000_000, 6);
  });

  it("attributes a bill smaller than the per-file default entirely to files", () => {
    const { units, measuredUnits } = measureEstimate({
      ...base,
      billing: { ...billing, kvClassA: 15 },
    });
    expect(units.kvClassAPerFile).toBe(0.15);
    expect(units.kvClassAPerDay).toBe(0);
    expect(measuredUnits.kvClassAPerFile).toBe(true);
  });

  it("keeps storage-operation defaults when usage logging is off", () => {
    const { units, measuredUnits } = measureEstimate(base);
    expect(units.fosClassAPerFile).toBe(DEFAULT_UNITS.fosClassAPerFile);
    expect(measuredUnits.fosClassAPerDay).toBeUndefined();
  });

  it("adds Fastly's unseen logging PUT to each file's logged operations", () => {
    const { units } = measureEstimate({
      ...base,
      fos: [
        { caller: "worker:ingest", op_class: "A", op_count: 100 },
        { caller: "cron:raw_delete", op_class: "A", op_count: 50 },
        { caller: "cron:ingest", op_class: "B", op_count: 100 },
        { caller: "cron:log_flush", op_class: "A", op_count: 70 },
        { caller: "api:query", op_class: "B", op_count: 700 },
        { caller: "api:query", op_class: "CDN_HIT", op_count: 9_999 },
      ].map((row) => ({
        timestamp: 0,
        op: "PUT",
        dataset: "x",
        cdn_cache: "DIRECT" as const,
        bytes_in: 0,
        bytes_out: 0,
        bytes_deleted: 0,
        est_cost_usd: 0,
        ...row,
        op_class: row.op_class as "A" | "B" | "CDN_HIT",
      })),
    });
    // fileA/F = 150/100 = 1.5, minus the 0.125 default window summaries already counted in
    // summaries.classAPerDay, plus 1 for Fastly's raw-log PUT: 1 + (1.5 - 0.125) = 2.375.
    expect(units.fosClassAPerFile).toBeCloseTo(2.375, 10);
    expect(units.fosClassBPerFile).toBe(1);
    expect(units.fosClassAPerDay).toBe(10);
    expect(units.fosClassBPerDay).toBe(100);
  });

  it("counts only front-served reads as front requests and delivery", () => {
    const read = { timestamp: 0, op: "GET", dataset: "x", caller: "api:query", op_class: "B" as const, bytes_in: 0, bytes_deleted: 0, est_cost_usd: 0 };
    const measure = (fos: Array<typeof read & { cdn_cache: "MISS" | "DIRECT"; op_count: number; bytes_out: number }>) =>
      measureEstimate({ ...base, fos }).units;
    const front = measure([{ ...read, cdn_cache: "MISS", op_count: 40, bytes_out: 4e9 }]);
    const withDirect = measure([
      { ...read, cdn_cache: "MISS", op_count: 40, bytes_out: 4e9 },
      { ...read, caller: "cron:log_compact", cdn_cache: "DIRECT", op_count: 60, bytes_out: 6e9 },
    ]);
    expect(withDirect.frontRequestsPerDay).toBe(front.frontRequestsPerDay);
    expect(withDirect.deliveryGbPerDay).toBe(front.deliveryGbPerDay);
    expect(withDirect.fosClassBPerDay).toBeGreaterThan(front.fosClassBPerDay!);
  });

  it("folds event-driven meta/cloud_dr_state.json fos_usage PUTs into fixed fosClassAPerDay rather than per-file ops", () => {
    const { units } = measureEstimate({
      ...base,
      days: 2,
      files: base.files.slice(0, 2),
      fos: [
        { caller: "worker:ingest", op_class: "A" as const, op_count: 6 },
        { caller: "api:/api/admin/services/svc-1", op_class: "A" as const, op_count: 14 },
      ].map((row) => ({
        timestamp: 0,
        op: "PUT",
        dataset: "pq_ops",
        cdn_cache: "DIRECT" as const,
        bytes_in: 4_096,
        bytes_out: 0,
        bytes_deleted: 0,
        est_cost_usd: 0,
        ...row,
      })),
    });
    // 6 worker:ingest ops / 2 files = 3, minus the 0.125 default window summaries already counted,
    // plus 1 Class A op/file for Fastly's raw log PUT = 1 + (3 - 0.125) = 3.875
    expect(units.fosClassAPerFile).toBeCloseTo(3.875, 10);
    expect(units.fosClassAPerDay).toBe(7);
  });

  it("keeps per-file defaults and charges billed totals as fixed when nothing converted", () => {
    const { units, measuredUnits, inputs } = measureEstimate({
      ...base,
      files: [],
      parquet: { bytes: 0, rows: 0 },
    });
    expect(units.workerRequestsPerFile).toBe(
      DEFAULT_UNITS.workerRequestsPerFile,
    );
    expect(measuredUnits.vcpuMsPer1kLines).toBeUndefined();
    expect(inputs.gzBytesPerLine).toBe(DEFAULT_INPUTS.gzBytesPerLine);
    expect(units.kvClassAPerDay).toBeCloseTo(
      (7_000 + DEFAULT_UNITS.kvClassAPerFile * 100) / 7,
    );
  });

  it("measures window files per raw file from the ingest runs", () => {
    const { units, measuredUnits } = measureEstimate({
      ...base,
      parquet: { bytes: 60_000, rows: 1_000, files: 25 },
    });
    expect(units.windowFilesPerFile).toBe(0.25);
    expect(measuredUnits.windowFilesPerFile).toBe(true);
  });

  it("keeps default parquetBytesPerRow and windowFilesPerFile below minimum sample floors", () => {
    const tail = measureEstimate({
      ...base,
      parquet: { bytes: 91_541, rows: 6, files: 3 },
    });
    expect(tail.inputs.parquetBytesPerRow).toBe(DEFAULT_INPUTS.parquetBytesPerRow);
    expect(tail.measuredInputs.parquetBytesPerRow).toBeUndefined();
    expect(tail.units.windowFilesPerFile).toBe(DEFAULT_UNITS.windowFilesPerFile);
    expect(tail.measuredUnits.windowFilesPerFile).toBeUndefined();

    const tinyFiles = measureEstimate({
      ...base,
      files: base.files.slice(0, 3),
      parquet: { bytes: 91_541, rows: 6, files: 3 },
    });
    expect(tinyFiles.inputs.parquetBytesPerRow).toBe(DEFAULT_INPUTS.parquetBytesPerRow);
    expect(tinyFiles.measuredInputs.parquetBytesPerRow).toBeUndefined();
    expect(tinyFiles.units.windowFilesPerFile).toBe(DEFAULT_UNITS.windowFilesPerFile);
    expect(tinyFiles.measuredUnits.windowFilesPerFile).toBeUndefined();

    const atFloor = measureEstimate({
      ...base,
      parquet: { bytes: 8_800, rows: 100, files: 10 },
    });
    expect(atFloor.inputs.parquetBytesPerRow).toBe(88);
    expect(atFloor.measuredInputs.parquetBytesPerRow).toBe(true);
    expect(atFloor.units.windowFilesPerFile).toBe(0.1);
    expect(atFloor.measuredUnits.windowFilesPerFile).toBe(true);
  });

  it("starts the compaction toggle from the service's setting", () => {
    const off = measureEstimate(base);
    expect(off.compaction).toEqual(DEFAULT_COMPACTION);
    expect(off.serviceCompaction).toBeNull();
    const setting = { mode: "size_target" as const, size_target_mb: 128 };
    const on = measureEstimate({
      ...base,
      service: { ...base.service!, compaction: setting },
    });
    expect(on.compaction).toEqual({
      ...DEFAULT_COMPACTION,
      enabled: true,
      targetMb: 128,
    });
    expect(on.serviceCompaction).toEqual(setting);
    const explicitOff = measureEstimate({
      ...base,
      service: {
        ...base.service!,
        compaction: { mode: "off", size_target_mb: 32 },
      },
    });
    expect(explicitOff.compaction).toMatchObject({
      enabled: false,
      targetMb: 32,
    });
  });

  it("measures RUM pageviews, rows per line and Parquet bytes from rum_ingest runs", () => {
    const { inputs, measuredInputs } = measureEstimate({
      ...base,
      service: {
        ...base.service!,
        rum_enabled: true,
        rum_log_period: 60,
        rum_sample_rate: 0.5,
        rum_retention_days: 7,
      },
      rum: { lines: 70_000, rows: 560_000, bytes: 28_000_000 },
    });
    expect(inputs).toMatchObject({
      rumLogPeriodS: 60,
      rumSamplePct: 50,
      rumRetentionDays: 7,
      rumRowsPerLine: 8,
      rumParquetBytesPerRow: 50,
      rumPageviewsPerDay: 20_000,
    });
    expect(measuredInputs.rumPageviewsPerDay).toBe(true);
  });

  it("falls back to every default without an install", () => {
    const { inputs, units } = measureEstimate({
      ...base,
      service: null,
      traffic: null,
      billing: null,
      files: [],
      parquet: { bytes: 0, rows: 0 },
      fixedStoredBytes: null,
    });
    expect(inputs).toEqual(DEFAULT_INPUTS);
    expect(units).toEqual(DEFAULT_UNITS);
    expect(DEFAULT_UNITS.secrets).toBe(1);
    expect(DEFAULT_UNITS.fosClassAPerDay).toBe(2_000 + 720 * 2);
    expect(DEFAULT_UNITS.kvClassAPerDay).toBe(96);
    expect(DEFAULT_UNITS.kvClassBPerDay).toBe(10_000);
    expect(DEFAULT_UNITS.kvClassAPerFile).toBe(0.25);
    expect(DEFAULT_UNITS.kvClassBPerFile).toBe(0.5);
    expect(DEFAULT_UNITS.workerRequestsPerFile).toBe(0.125);
    expect(DEFAULT_UNITS.windowFilesPerFile).toBe(0.125);
    expect(DEFAULT_UNITS.vcpuMsPer1kLines).toBe(64);
    expect(DEFAULT_UNITS.summaryVcpuMsPer1kLines).toBe(32);
    expect(DEFAULT_INPUTS.parquetBytesPerRow).toBe(88);
    expect(DEFAULT_INPUTS.rumParquetBytesPerRow).toBe(30);
    expect(COMPACT_GZ_BYTES_PER_LINE).toBe(165);
    expect(COMPACT_RUM_GZ_BYTES_PER_LINE).toBe(95);
  });
});

describe("contract CPU terms parity across /calculator and /usage", () => {
  const cpuOnlyRates = {
    ...zeroRates,
    compute_vcpu_rate_per_million_ms: LIST_PRICE_RATES.compute_vcpu_rate_per_million_ms,
    compute_vcpu_free_ms_per_request: 20,
    compute_vcpu_excess_rate_per_second: 0.00005,
    compute_vcpu_rounding_ms: 10,
  };

  it("applies the 20 ms free allowance and nearest-10ms rounding per execution in the calculator", () => {
    const at24 = estimateMonthly(
      { ...DEFAULT_INPUTS, edgeRequestsPerDay: 0, requestsPerDay: 0 },
      { ...zeroUnits, appRequestsPerDay: 1_000_000, appVcpuMsPerDay: 24_000_000 },
      cpuOnlyRates,
    );
    expect(line(at24, "compute").usd).toBe(0);

    const at26 = estimateMonthly(
      { ...DEFAULT_INPUTS, edgeRequestsPerDay: 0, requestsPerDay: 0 },
      { ...zeroUnits, appRequestsPerDay: 1_000_000, appVcpuMsPerDay: 26_000_000 },
      cpuOnlyRates,
    );
    expect(line(at26, "compute").usd).toBeCloseTo(((300_000_000 - 100_000_000) / 1000) * 0.00005);
  });

  it("produces the exact same CPU cost in /calculator and /usage for the same per-execution input", () => {
    const calc = estimateMonthly(
      { ...DEFAULT_INPUTS, edgeRequestsPerDay: 0, requestsPerDay: 0 },
      { ...zeroUnits, appRequestsPerDay: 100, appVcpuMsPerDay: 4_600 },
      cpuOnlyRates,
    );
    const calcCpuUsd = line(calc, "compute").usd;

    const usageSummary = summarizeUsage({
      ...fixtureUsageInput,
      days: 30,
      settings: {
        ...fixtureUsageInput.settings,
        ...cpuOnlyRates,
        compute_request_rate_per_million: 0,
      },
      rows: {
        fos_usage: [],
        cron_runs: [],
        cron_ticks: [],
        api_telemetry: [
          {
            timestamp: 1_761_800_000_000,
            source: "compute_api",
            path: "/api/files",
            files_fetched: 3_000,
            vcpu_ms: 3_000 * 46,
          },
        ],
      },
    });
    const usageIncurred = incurredCost({
      settings: {
        ...fixtureUsageInput.settings,
        ...cpuOnlyRates,
        compute_request_rate_per_million: 0,
      },
      hours: 720,
      billedGbHours: 0,
      classA: 0,
      classB: 0,
      loggedCdnRequests: 0,
      loggedCdnBytes: 0,
      loggedComputeRequests: usageSummary.computeRequests,
      loggedComputeVcpuMs: usageSummary.computeVcpuMs,
      loggedComputeSegments: usageSummary.computeSegments,
      billing: null,
    });
    const usageCpuUsd = usageIncurred.lines.find((l) => l.id === "compute")!.usd!;
    expect(calcCpuUsd).toBeCloseTo((3_000 * 30 / 1000) * 0.00005);
    expect(usageCpuUsd).toBeCloseTo(calcCpuUsd);
  });
});

describe("session scorer in the Cloud monthly estimate", () => {
  it.each([0, 0.001])("uses the excess vCPU rate %s after one shared allowance", (rate) => {
    const estimate = estimateMonthly(
      { ...DEFAULT_INPUTS, edgeRequestsPerDay: 1_000_000, scorerSharePct: 50, rumPageviewsPerDay: 0 },
      { ...zeroUnits, appRequestsPerDay: 1_000_000, appVcpuMsPerDay: 30_000_000, scorerVcpuMsPerRequest: 30 },
      { ...LIST_PRICE_RATES, compute_vcpu_excess_rate_per_second: rate },
      { ...DEFAULT_COMPACTION, enabled: false },
    );
    const cpu = (id: string) => line(estimate, id).parts?.find((p) => p.label === "vCPU")?.usd;
    expect(cpu("compute")).toBeCloseTo(200_000 * rate, 8);
    expect(cpu("scorer_compute")).toBeCloseTo(150_000 * rate, 8);
  });

  const scored = (sharePct: number | null) =>
    estimateMonthly(
      { ...DEFAULT_INPUTS, edgeRequestsPerDay: 1_000_000, scorerSharePct: sharePct },
      { ...DEFAULT_UNITS, scorerVcpuMsPerRequest: 0.5, scorerKvBPerRequest: 0.2, scorerKvAPerDay: 1 },
      LIST_PRICE_RATES,
    );

  it("adds no scorer lines when session scoring is off", () => {
    const est = scored(null);

    expect(est.lines.some((l) => l.id.startsWith("scorer"))).toBe(false);
    expect(est.total).toBeCloseTo(est.lines.reduce((sum, l) => sum + l.usd, 0), 10);
  });

  it("prices one scorer Compute request per scored edge request, plus its KV reads, into the total", () => {
    const off = scored(null);
    const on = scored(50);
    const compute = line(on, "scorer_compute");
    const kv = line(on, "scorer_kv");

    expect(compute.label).toBe("Compute (session scorer)");
    expect(compute.detail).toContain("15,000,000 reqs");
    expect(kv.label).toBe("KV Store (session scorer)");
    expect(kv.detail).toContain("B 3,000,000");
    expect(kv.detail).toContain("A 30");
    expect(compute.usd).toBeGreaterThan(0);
    expect(kv.usd).toBeGreaterThan(0);
    expect(on.total).toBeCloseTo(off.total + compute.usd + kv.usd, 10);
    expect(line(on, "compute").usd).toBeCloseTo(line(off, "compute").usd, 10);
    expect(line(on, "kv").usd).toBeCloseTo(line(off, "kv").usd, 10);
  });

  it("keeps scorer bandwidth out of delivery estimates", () => {
    const inputs = { ...DEFAULT_INPUTS, edgeRequestsPerDay: 1_000_000, scorerSharePct: 50 };
    const without = estimateMonthly(inputs, DEFAULT_UNITS, LIST_PRICE_RATES);
    const withBandwidth = estimateMonthly(
      inputs, { ...DEFAULT_UNITS, scorerBandwidthBytesPerRequest: 10000 }, LIST_PRICE_RATES,
    );
    expect(withBandwidth.totals.egressGb).toBeCloseTo(without.totals.egressGb, 8);
    expect(line(withBandwidth, "delivery").usd).toBeCloseTo(line(without, "delivery").usd, 8);
  });

  it("does not count scorer bandwidth twice in measured delivery units", () => {
    const withScorer = measureEstimate({
      ...base,
      billing: {
        ...billing,
        computeBandwidthBytes: 3_000_000_000,
        scorer: {
          requests: 10_500, vcpuMs: 5_250, bandwidthBytes: 2_000_000_000,
          billedMs: 0, kvClassA: 7, kvClassB: 2_100,
          coveredFrom: 0, coveredTo: 7 * 86_400_000,
        },
      },
    });
    const withoutScorer = measureEstimate({
      ...base,
      billing: { ...billing, computeBandwidthBytes: 1_000_000_000 },
    });
    expect(withScorer.units.deliveryGbPerDay).toBeCloseTo(withoutScorer.units.deliveryGbPerDay!, 10);
  });

  it("measures the scored share and per-request vCPU and KV from the scorer's billing", () => {
    const measured = measureEstimate({
      ...base,
      billing: {
        ...billing,
        scorer: {
          requests: 10_500,
          vcpuMs: 5_250,
          bandwidthBytes: 2_100_000,
          billedMs: 0,
          kvClassA: 7,
          kvClassB: 2_100,
          coveredFrom: 0,
          coveredTo: 7 * 86_400_000,
        },
      },
    });

    expect(measured.inputs.scorerSharePct).toBeCloseTo(50, 10);
    expect(measured.measuredInputs.scorerSharePct).toBe(true);
    expect(measured.units.scorerVcpuMsPerRequest).toBeCloseTo(0.5, 10);
    expect(measured.units.scorerBandwidthBytesPerRequest).toBeCloseTo(200, 10);
    expect(measured.units.scorerKvBPerRequest).toBeCloseTo(0.2, 10);
    expect(measured.units.scorerKvAPerDay).toBeCloseTo(1, 10);
  });

  it("keeps partial scorer measurements separate from explicit zeroes", () => {
    const result = measureEstimate({
      ...base,
      billing: { ...billing, scorer: {
        requests: 10_500, vcpuMs: 5_250, bandwidthBytes: 0, billedMs: 0,
        kvClassA: 0, kvClassB: 0, kvIncomplete: true, bandwidthIncomplete: true,
        coveredFrom: 0, coveredTo: 7 * 86_400_000,
      } },
    });
    expect(result.inputs.scorerSharePct).toBe(50);
    expect(result.units.scorerKvAPerDay).toBeUndefined();
    expect(result.units.scorerKvBPerRequest).toBeUndefined();
    expect(result.units.scorerBandwidthBytesPerRequest).toBeUndefined();
  });

  it("does not invent scorer usage when billing is unavailable", () => {
    const measured = measureEstimate({ ...base, billing: { ...billing, scorerUnavailable: "request_failed" } });

    expect(measured.inputs.scorerSharePct ?? null).toBeNull();
    expect(measured.scorerUnavailable).toBe("request_failed");
    expect(measured.measuredInputs.scorerSharePct).toBeUndefined();
    expect(measureEstimate(base).inputs.scorerSharePct ?? null).toBeNull();
  });

  it("marks scorer costs unavailable when the entire billing read fails", () => {
    const measured = measureEstimate({ ...base, billing: null });
    expect(measured.scorerUnavailable).toBe("billing_unavailable");
    expect(measured.inputs.scorerSharePct ?? null).toBeNull();
  });

  it("does not treat an enabled scorer with no recent requests as disabled", () => {
    const measured = measureEstimate({
      ...base,
      billing: {
        ...billing,
        scorer: {
          requests: 0, vcpuMs: 0, bandwidthBytes: 0, billedMs: 0, kvClassA: 0, kvClassB: 0,
          coveredFrom: 0, coveredTo: 7 * 86_400_000,
        },
      },
    });
    expect(measured.scorerUnavailable).toBe("scorer_rate_unavailable");
    expect(measured.inputs.scorerSharePct ?? null).toBeNull();
  });

  it("does not invent a scored share when edge traffic is unavailable", () => {
    const measured = measureEstimate({
      ...base,
      traffic: null,
      billing: {
        ...billing,
        scorer: {
          requests: 10, vcpuMs: 1, bandwidthBytes: 0, billedMs: 0, kvClassA: 0, kvClassB: 1,
          coveredFrom: 0, coveredTo: 7 * 86_400_000,
        },
      },
    });
    expect(measured.scorerUnavailable).toBe("scorer_rate_unavailable");
    expect(measured.inputs.scorerSharePct ?? null).toBeNull();
  });

  it("uses Fastly front-service bandwidth and requests instead of under-counting from fos_usage", () => {
    const DAY_GB = 57.51;
    const DAY_REQS = 300_000;
    const measured = measureEstimate({
      ...base,
      billing: {
        ...billing,
        cdnRequests: 7 * DAY_REQS,
        cdnBandwidthBytes: 7 * DAY_GB * 1e9,
      },
      fos: [
        {
          timestamp: 0,
          op: "GET",
          dataset: "pq_request",
          caller: "api:query",
          op_class: "B" as const,
          cdn_cache: "MISS" as const,
          op_count: 100,
          bytes_in: 0,
          bytes_out: 1e6,
          bytes_deleted: 0,
          est_cost_usd: 0,
        },
      ],
    });
    const est = estimateMonthly(measured.inputs, measured.units, LIST_PRICE_RATES, measured.compaction, {
      relay: measured.relay,
    });
    const delivery = est.lines.find((l) => l.id === "delivery")!;
    // 30 * (57.51 GB front + 1/7 GB compute) ~= 1729.6 GB -> ~$195 egress (not $0.0000).
    expect(est.totals.egressGb).toBeCloseTo(30 * (DAY_GB + 1 / 7), 1);
    // Exact to the single request: no double-count from summaries/segments/RUM/compaction.
    expect(est.totals.frontRequests).toBeCloseTo(30 * DAY_REQS, 0);
    expect(delivery.parts?.find((p) => p.label === "Egress")?.usd ?? 0).toBeGreaterThan(190);
  });
});

describe("app static assets (FOS) in Cloud estimate", () => {
  const zeroTraffic = {
    ...DEFAULT_INPUTS,
    requestsPerDay: 0,
    edgeRequestsPerDay: 0,
    rumPageviewsPerDay: 0,
  };

  it("includes static assets at canonical decimal list rates even for a zero-service base", () => {
    const est = estimateMonthly(zeroTraffic, zeroUnits, LIST_PRICE_RATES, {
      ...DEFAULT_COMPACTION,
      enabled: false,
    });
    const assets = line(est, "static_assets");
    expect(BYTES_PER_GB).toBe(1_000_000_000);
    expect(DEFAULT_STATIC_ASSETS.minBilledDays).toBe(LIST_RATES.min_billed_days);
    expect(assets.label).toBe("App static assets (FOS)");
    const expectedStorage = (STATIC_ASSETS_DEFAULTS.billedFloorBytes / 1e9) * LIST_RATES.storage_rate_per_gb_month;
    const expectedClassA = (STATIC_ASSETS_DEFAULTS.lastDeployClassAOps / 1_000) * LIST_RATES.class_a_rate_per_1k;
    expect(assets.parts?.find((p) => p.label === "Storage")?.usd).toBeCloseTo(expectedStorage, 10);
    expect(assets.parts?.find((p) => p.label === "Class A (deploy)")?.usd).toBeCloseTo(expectedClassA, 10);
    expect(assets.parts?.find((p) => p.label === "Class B (HEAD)")?.usd).toBe(0);
    expect(assets.usd).toBeCloseTo(expectedStorage + expectedClassA, 10);
    expect(est.total).toBeCloseTo(assets.usd, 10);
    expect(assets.detail).toContain("0.081 GB-mo (654 objs, 30d min)");

    const disabled = estimateMonthly(
      zeroTraffic,
      zeroUnits,
      LIST_PRICE_RATES,
      { ...DEFAULT_COMPACTION, enabled: false },
      undefined,
      { ...DEFAULT_STATIC_ASSETS, enabled: false },
    );
    expect(disabled.lines.some((l) => l.id === "static_assets")).toBe(false);
    expect(disabled.total).toBe(0);
  });

  it("prefills billed_floor_bytes, retired bytes, and deploy ops from static_fos_usage and respects custom rates", () => {
    const rawUsage = {
      schema_version: 1,
      updated_at: "2027-01-01T12:00:00Z",
      active_bytes: 100_000_000,
      immutable_bytes: 90_000_000,
      hashed_bytes: 10_000_000,
      object_count: 720,
      retired_30d_bytes: 50_000_000,
      billed_floor_bytes: 150_000_000,
      last_deploy_class_a_ops: 725,
      cumulative_class_a_ops: 1_450,
      last_deploy_put_ops: 720,
      last_deploy_head_ops: 40,
      last_deploy_list_ops: 2,
      last_deploy_delete_ops: 3,
      min_billed_days: 30,
    };
    const parsed = parseStaticFosUsage(rawUsage);
    expect(parsed).not.toBeNull();
    const measured = measureEstimate({
      ...base,
      billing: { ...billing, staticFosUsage: parsed },
    });
    expect(measured.staticFosUsage).toEqual(parsed);
    expect(measured.staticAssets).toMatchObject({
      enabled: true,
      billedFloorBytes: 150_000_000,
      retired30dBytes: 50_000_000,
      objectCount: 720,
      classAOpsPerDeploy: 725,
      headOpsPerDeploy: 40,
      measured: true,
    });
    const customRates = {
      ...LIST_PRICE_RATES,
      storage_rate_per_gb_month: 0.04,
      class_a_rate_per_1k: 0.005,
      class_b_rate_per_10k: 0.008,
    };
    const est = estimateMonthly(
      zeroTraffic,
      zeroUnits,
      customRates,
      { ...DEFAULT_COMPACTION, enabled: false },
      undefined,
      measured.staticAssets,
    );
    const assets = line(est, "static_assets");
    expect(assets.detail).toContain("0.150 GB-mo");
    expect(assets.detail).toContain("incl. 0.050 GB retired");
    expect(assets.usd).toBeCloseTo(
      0.15 * 0.04 + (725 / 1_000) * 0.005 + (40 / 10_000) * 0.008,
      10,
    );
  });

  it("falls back to measured per-build defaults when static_fos_usage is absent", () => {
    const measured = measureEstimate({ ...base, billing: { ...billing, staticFosUsage: null } });
    expect(measured.staticFosUsage).toBeNull();
    expect(measured.staticAssets).toEqual({
      ...DEFAULT_STATIC_ASSETS,
      minBilledDays: base.minBilledDays,
    });
    expect(staticAssetsFromUsage(undefined, 45)).toEqual({
      ...DEFAULT_STATIC_ASSETS,
      minBilledDays: 45,
    });
  });
});
