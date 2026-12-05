import type { components } from "@/types/api";

export type SecuritySectionName = NonNullable<
  components["schemas"]["SecurityAggregatesRequest"]["sections"]
>[number];

export interface SharedSecurityBreakdownSpec {
  section: SecuritySectionName;
  field: string;
  keyField: string;
  keyHeader: string;
  filterColumn: string;
  keyMaxWidthClass?: string;
  limit: number;
  includeUniqIp: boolean;
  includeSharePct: boolean;
  tieBreakAsc: boolean;
  requireAvailableColumn?: boolean;
  rejectOnCustomClientIp: boolean;
  optInField?: string;
}

export const SECURITY_SHARED_BREAKDOWN_SPECS = {
  tls_fingerprints: {
    section: 'tls_fingerprints',
    field: 'tls_ciphers_sha',
    keyField: 'fingerprint',
    keyHeader: 'Cipher Fingerprint (SHA)',
    filterColumn: 'tls_ciphers_sha',
    keyMaxWidthClass: 'max-w-[200px]',
    limit: 20,
    includeUniqIp: true,
    includeSharePct: false,
    tieBreakAsc: false,
    rejectOnCustomClientIp: true,
  },
  tls_ciphers: {
    section: 'tls_ciphers',
    field: 'tls_cipher',
    keyField: 'cipher',
    keyHeader: 'Cipher Suite',
    filterColumn: 'tls_cipher',
    keyMaxWidthClass: 'max-w-[260px]',
    limit: 20,
    includeUniqIp: true,
    includeSharePct: true,
    tieBreakAsc: true,
    requireAvailableColumn: true,
    rejectOnCustomClientIp: true,
    optInField: 'tls_cipher',
  },
} as const satisfies Record<string, SharedSecurityBreakdownSpec>;

export type SecuritySharedBreakdownSection = keyof typeof SECURITY_SHARED_BREAKDOWN_SPECS;

export type SecurityOptInSection = {
  [K in SecuritySharedBreakdownSection]: (typeof SECURITY_SHARED_BREAKDOWN_SPECS)[K] extends {
    optInField: string;
  }
    ? K
    : never;
}[SecuritySharedBreakdownSection];

export const SECURITY_OPT_IN_BREAKDOWNS: readonly { section: SecurityOptInSection; field: string }[] = (
  Object.values(SECURITY_SHARED_BREAKDOWN_SPECS) as readonly SharedSecurityBreakdownSpec[]
)
  .filter((spec): spec is SharedSecurityBreakdownSpec & { optInField: string } => Boolean(spec.optInField))
  .map((spec) => ({ section: spec.section as SecurityOptInSection, field: spec.optInField }));
