import type { components } from '@/types/api.generated'

export const SECURITY_SSR_SECTIONS = [
  'ngwaf_verified_bots',
  'ngwaf_verified_bots_ts',
  'wellknown_bots',
  'bot_efficiency',
  'tls_fingerprints',
  'fingerprint_coverage',
  'req_size_dist',
  'top_ips_header',
  'ipv6_adoption',
  'proxy_dist',
  'conn_reuse_dist',
] as const satisfies readonly NonNullable<components['schemas']['SecurityAggregatesRequest']['sections']>[number][]

export const SECURITY_SSR_DEFAULTS = {
  bucketSeconds: 3600,
} as const

export const ORIGIN_SSR_SECTIONS = [
  'summary',
  'timeseries',
  'slow_urls',
  'status_codes',
  'path_breakdown',
  'pop_latency',
  'ip_health',
] as const satisfies readonly NonNullable<components['schemas']['OriginAggregatesRequest']['sections']>[number][]

export const ORIGIN_SSR_DEFAULTS = {
  bucketMinutes: 1,
  metric: 'ttfb' as const,
  percentile: 'p95' as const,
  slowUrlsLimit: 20,
  slowUrlsMinRequests: 50,
  popLatencyLimit: 30,
  ipHealthLimit: 30,
} as const
