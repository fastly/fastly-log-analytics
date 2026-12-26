import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import {
  CDN_FREE_EGRESS_GB_PER_MONTH,
  CDN_FREE_REQUESTS_PER_MONTH,
  INCURRED_PRICING_MODES,
} from "@/lib/usage-incurred";
import {
  DEFAULT_INPUTS,
  DEFAULT_UNITS,
  LIST_PRICE_RATES,
  estimateMonthly,
} from "./estimate";
import {
  BYTES_PER_GB,
  CDN_EGRESS_NEXT_TIER,
  kvStorageGbMonthsFromHourlyMax,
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
} from "./pricing";
import { BILLING_ZONE_RATES, DEFAULT_BILLING_ZONE, FREE_SECRETS, LIST_RATES } from "./rates";

const REPO_ROOT = path.resolve(__dirname, "../../../..");

interface PricingManifest {
  default_billing_zone: string;
  billing_zone_rates: Record<string, number>;
  cdn_egress_next_tier: Record<string, number>;
  min_billed_days: number;
  free_secrets: number;
  cdn_free_egress_gb_per_month: number;
  cdn_free_requests_per_month: number;
  rates: Record<string, number>;
  products: Record<
    string,
    {
      pricing_mode: string;
      incurred_pricing_mode: string;
    }
  >;
}

function loadManifest(): PricingManifest {
  return JSON.parse(fs.readFileSync(path.join(REPO_ROOT, "shared/pricing_manifest.json"), "utf8")) as PricingManifest;
}

describe("Fastly tiered monthly pricing", () => {
  it("applies free tiers across all products", () => {
    expect(priceStorageGb(5)).toBe(0);
    expect(priceFosClassA(1_000)).toBe(0);
    expect(priceFosClassB(10_000)).toBe(0);
    expect(priceCdnEgress(100)).toBe(0);
    expect(priceCdnRequests(1_000_000)).toBe(0);
    expect(priceComputeRequests(10_000_000)).toBe(0);
    expect(priceComputeVcpuMs(100_000_000)).toBe(0);
    expect(priceKvClassA(100_000)).toBe(0);
    expect(priceKvClassB(1_000_000)).toBe(0);
    expect(priceKvStorageGb(1)).toBe(0);
    expect(priceKvStorageGb(3)).toBeCloseTo(1.0, 6);
    expect(kvStorageGbMonthsFromHourlyMax(Array.from({ length: 720 }, () => 2 * BYTES_PER_GB))).toBeCloseTo(2, 6);
    expect(priceSecrets(10)).toBe(0);
  });

  it("steps through progressive volume tiers", () => {
    expect(priceStorageGb(60_000)).toBeCloseTo(49_995 * 0.02 + 10_000 * 0.018, 6);
    expect(priceCdnEgress(15_000, 0.12)).toBeCloseTo(9_900 * 0.12 + 5_000 * 0.08, 6);
    expect(priceCdnEgress(15_000, 0.08)).toBeCloseTo(14_900 * 0.08, 6);
    expect(priceCdnEgress(15_000, 0.18)).toBeCloseTo(14_900 * 0.18, 6);
    expect(priceComputeRequests(600_000_000)).toBeCloseTo(490 * 0.5 + 100 * 0.49, 6);
    expect(priceComputeVcpuMs(6_000_000_000)).toBeCloseTo(4_900 * 0.05 + 1_000 * 0.049, 6);
    expect(priceKvClassA(15_000_000)).toBeCloseTo(0.9 * 6.5 + 9 * 6.0 + 5 * 5.5, 6);
    expect(priceKvClassB(150_000_000)).toBeCloseTo(99 * 0.55 + 50 * 0.5, 6);
    expect(priceSecrets(150)).toBeCloseTo(90 * 5 + 50 * 4.5, 6);
  });

  it("respects custom rate overrides while preserving free tiers", () => {
    expect(priceSecrets(15, 7)).toBeCloseTo(5 * 7, 6);
    expect(priceComputeRequests(20_000_000, 0)).toBe(0);
    expect(priceCdnEgress(200, 0.15)).toBeCloseTo(100 * 0.15, 6);
  });

  it("applies kv_storage_rate_per_gb_month overrides in estimateMonthly", () => {
    const units = { ...DEFAULT_UNITS, windowFilesPerFile: 1000 };
    const atList = estimateMonthly(DEFAULT_INPUTS, units, LIST_PRICE_RATES);
    const atCustom = estimateMonthly(DEFAULT_INPUTS, units, {
      ...LIST_PRICE_RATES,
      kv_storage_rate_per_gb_month: 2.0,
    });
    const listKvStorage = atList.lines.find((l) => l.id === "kv")?.parts?.find((p) => p.label === "Storage")?.usd ?? 0;
    const customKvStorage =
      atCustom.lines.find((l) => l.id === "kv")?.parts?.find((p) => p.label === "Storage")?.usd ?? 0;
    expect(listKvStorage).toBeGreaterThan(0);
    expect(customKvStorage).toBeCloseTo(listKvStorage * 4, 6);
  });
});

describe("shared/pricing_manifest.json parity", () => {
  const manifest = loadManifest();

  it("matches frontend rates, zones, egress tiers, and incurred pricing modes", () => {
    expect(DEFAULT_BILLING_ZONE).toBe(manifest.default_billing_zone);
    expect(BILLING_ZONE_RATES).toEqual(manifest.billing_zone_rates);
    expect(FREE_SECRETS).toBe(manifest.free_secrets);
    expect(CDN_FREE_EGRESS_GB_PER_MONTH).toBe(manifest.cdn_free_egress_gb_per_month);
    expect(CDN_FREE_REQUESTS_PER_MONTH).toBe(manifest.cdn_free_requests_per_month);
    expect(LIST_RATES.min_billed_days).toBe(manifest.min_billed_days);
    for (const [key, value] of Object.entries(manifest.rates)) {
      expect(LIST_RATES[key as keyof typeof LIST_RATES], key).toBe(value);
    }
    expect(CDN_EGRESS_NEXT_TIER).toEqual(
      Object.fromEntries(Object.entries(manifest.cdn_egress_next_tier).map(([k, v]) => [Number(k), v])),
    );
    for (const [product, mode] of Object.entries(INCURRED_PRICING_MODES)) {
      expect(manifest.products[product]?.incurred_pricing_mode, product).toBe(mode);
    }
  });

  it("matches backend/config.py and backend/routers/admin/admin_queries.py", () => {
    const configSrc = fs.readFileSync(path.join(REPO_ROOT, "backend/config.py"), "utf8");
    const zoneBlock = configSrc.match(/BILLING_ZONE_RATES[^=]*=\s*\{([^}]+)\}/);
    expect(zoneBlock).not.toBeNull();
    const parsedZones = Object.fromEntries(
      [...zoneBlock![1].matchAll(/"([^"]+)":\s*([0-9.]+)/g)].map((m) => [m[1], Number(m[2])]),
    );
    expect(parsedZones).toEqual(manifest.billing_zone_rates);

    const modelBlock = configSrc.match(/class _UsageLoggingConfigModel\(BaseModel\):([\s\S]*?)_USAGE_LOGGING_DEFAULTS/);
    expect(modelBlock).not.toBeNull();
    expect(modelBlock![1]).toMatch(new RegExp(`billing_zone:\\s*str\\s*=\\s*"${manifest.default_billing_zone}"`));
    expect(modelBlock![1]).toMatch(new RegExp(`min_billed_days:\\s*int\\s*=\\s*${manifest.min_billed_days}\\b`));
    for (const [key, value] of Object.entries(manifest.rates)) {
      const m = modelBlock![1].match(new RegExp(`^\\s*${key}:\\s*float\\s*=\\s*([0-9.]+)`, "m"));
      if (m) expect(Number(m[1]), key).toBe(value);
    }

    const adminSrc = fs.readFileSync(path.join(REPO_ROOT, "backend/routers/admin/admin_queries.py"), "utf8");
    expect(adminSrc).toContain("svcconfig.BILLING_ZONE_RATES");
    expect(adminSrc).toContain('defaults["class_a_rate_per_1k"]');
    expect(adminSrc).toContain('defaults["class_b_rate_per_10k"]');
    expect(adminSrc).toContain('defaults["cdn_egress_rate_per_gb"]');
    expect(adminSrc).not.toMatch(/class_a_rate_per_1k["']\s*,\s*0\.005/);
    expect(adminSrc).not.toMatch(/class_b_rate_per_10k["']\s*,\s*0\.01\b/);
  });

  it("matches compute/cloud/src/auth/settings.rs defaults", () => {
    const rustSrc = fs.readFileSync(path.join(REPO_ROOT, "compute/cloud/src/auth/settings.rs"), "utf8");
    const rustFnValues = Object.fromEntries(
      [...rustSrc.matchAll(/fn (rate_[a-z0-9_]+)\(\)\s*->\s*f64\s*\{\s*([0-9.]+)\s*\}/g)].map((m) => [m[1], Number(m[2])]),
    );
    const fnMap: Record<string, string> = {
      compute_request_rate_per_million: "rate_compute_request_rate_per_million",
      compute_vcpu_rate_per_million_ms: "rate_compute_vcpu_rate_per_million_ms",
      compute_vcpu_free_ms_per_request: "rate_compute_vcpu_free_ms",
      compute_vcpu_excess_rate_per_second: "rate_compute_vcpu_excess",
      compute_vcpu_rounding_ms: "rate_compute_vcpu_rounding_ms",
      cdn_request_rate_per_10k: "rate_cdn_request_rate_per_10k",
      kv_class_a_rate_per_million: "rate_kv_class_a_rate_per_million",
      kv_class_b_rate_per_million: "rate_kv_class_b_rate_per_million",
      kv_storage_rate_per_gb_month: "rate_kv_storage_rate_per_gb_month",
      secret_rate_per_month: "rate_secret_rate_per_month",
    };
    for (const [key, fnName] of Object.entries(fnMap)) {
      expect(rustFnValues[fnName], key).toBe(manifest.rates[key]);
    }
    const defaultBlock = rustSrc.match(/impl Default for UsageLogging\s*\{[\s\S]*?Self\s*\{([\s\S]*?)\}\s*\}/);
    expect(defaultBlock).not.toBeNull();
    expect(Number(defaultBlock![1].match(/min_billed_days:\s*([0-9.]+)/)?.[1])).toBe(manifest.min_billed_days);
    for (const key of [
      "class_a_rate_per_1k",
      "class_b_rate_per_10k",
      "cdn_egress_rate_per_gb",
      "storage_rate_per_gb_month",
    ]) {
      expect(Number(defaultBlock![1].match(new RegExp(`${key}:\\s*([0-9.]+)`))?.[1]), key).toBe(manifest.rates[key]);
    }
  });
});
