import { describe, expect, expectTypeOf, it } from "vitest";
import type { components } from "@/types/api.generated";
import {
  ALL_PERFORMANCE_SECTIONS,
  type PerformanceSectionName,
} from "./performance";
import type { OriginSectionName } from "./origin";
import {
  ALL_SECURITY_SECTIONS,
  type SecuritySectionName,
} from "./security";
import type { ValueSection } from "@/app/fastly-value/_sections/FastlyValueClient";

type GeneratedPerformanceSectionName = NonNullable<
  components["schemas"]["PerformanceRequest"]["sections"]
>[number];
type GeneratedOriginSectionName = NonNullable<
  components["schemas"]["OriginAggregatesRequest"]["sections"]
>[number];
type GeneratedSecuritySectionName = NonNullable<
  components["schemas"]["SecurityAggregatesRequest"]["sections"]
>[number];
type GeneratedValueSectionName = NonNullable<
  components["schemas"]["ValueSummaryRequest"]["sections"]
>[number];

describe("section-name contract parity", () => {
  it("uses the generated request section unions", () => {
    expectTypeOf<OriginSectionName>().toEqualTypeOf<GeneratedOriginSectionName>();
    expectTypeOf<PerformanceSectionName>().toEqualTypeOf<GeneratedPerformanceSectionName>();
    expectTypeOf<SecuritySectionName>().toEqualTypeOf<GeneratedSecuritySectionName>();
    expectTypeOf<ValueSection>().toEqualTypeOf<GeneratedValueSectionName>();
  });

  it("keeps complete runtime section arrays in their established order", () => {
    expect(ALL_PERFORMANCE_SECTIONS).toEqual([
      "top_urls",
      "top_asns",
      "ttl_dist",
      "waterfall",
      "scatter",
    ]);
    expect(ALL_SECURITY_SECTIONS).toEqual([
      "tls_fingerprints",
      "tls_ciphers",
      "fingerprint_coverage",
      "req_size_dist",
      "top_ips_header",
      "ipv6_adoption",
      "proxy_dist",
      "conn_reuse_dist",
      "verified_bots_ts",
      "ngwaf_verified_bots",
      "ngwaf_verified_bots_ts",
      "wellknown_bots",
      "bot_efficiency",
      "top_bots",
      "proxies",
    ]);

    expectTypeOf(ALL_PERFORMANCE_SECTIONS).toEqualTypeOf<
      readonly ["top_urls", "top_asns", "ttl_dist", "waterfall", "scatter"]
    >();
    expectTypeOf(ALL_SECURITY_SECTIONS).toEqualTypeOf<
      readonly [
        "tls_fingerprints",
        "tls_ciphers",
        "fingerprint_coverage",
        "req_size_dist",
        "top_ips_header",
        "ipv6_adoption",
        "proxy_dist",
        "conn_reuse_dist",
        "verified_bots_ts",
        "ngwaf_verified_bots",
        "ngwaf_verified_bots_ts",
        "wellknown_bots",
        "bot_efficiency",
        "top_bots",
        "proxies",
      ]
    >();
  });
});
