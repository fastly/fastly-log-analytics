# Security (`/security`)

Bot and threat analytics: NGWAF and well-known verified bots, TLS fingerprints, request-header anomalies, proxy/VPN usage, and a proxy watchdog with blocklist export.

Source: [`frontend/app/security/`](../../frontend/app/security/): `page.tsx` is a server wrapper that prefetches the default aggregates and dehydrates them on High-Scale (helpers in [`frontend/lib/ssr/upstream.ts`](../../frontend/lib/ssr/upstream.ts)); `_sections/SecurityClient.tsx`, `BotsSection.tsx`, `botsSectionConfig.tsx`, `ThreatIntelSection.tsx` (with `HelpDialog`), `ProxyWatchdogSection.tsx` (`traffic`/`isp`/`export`/`clients` `HelpDialog`s + `ImpossibleDistanceModal`), `ProxyWatchdogParts.tsx`.

## URL parameters

Shared range and filter parameters (see [dashboard.md](dashboard.md)) plus `tab` (`waf-activity` default, `threat-intel`, `proxy-watchdog`).

## Tabs and panels

- **WAF Activity**: Verified Bots (NGWAF) series, Verified Bot Names (NGWAF), Well-Known Bots (with rDNS verification state), Top TLS Fingerprints, Bot & Crawler Cost vs. Referrals chart and Value vs. Cost table, Request Header Size Distribution, Oversized Request Headers (by IP), IPv6 Adoption over Time, Proxy/Anonymizer Breakdown, Connection Reuse distribution. NGWAF cards only render when the service has an NGWAF workspace (`bootstrap.ngwaf_configured`).
- **Threat Intelligence**: TLS fingerprint / threat-intel list (`GET /api/security/threat-intel`). Active page filters apply in both editions.
- **VPN & Proxy Watchdog**: Active VPN & Proxy Users, Tunnel Requests, Impossible Distance Mismatches, Traffic Quality, Suspicious ISPs, and an export center that downloads a blocklist for a chosen threshold (with active page filters applied).

Rows link to the Dashboard with the relevant filter applied. Tables have column-visibility dropdowns; cards show per-card loading messages and error states.

## Roles

| Role | Access |
|---|---|
| Admin | Full, including raw IPs. |
| Analyst (remote share) | Read-only; window clamped to the invite; `mask_ips` masks `active_clients[].ip` and `top_ips_header[].ip` in aggregates and in the proxies export. |

## Backend

Routes in [`backend/routers/security.py`](../../backend/routers/security.py), models in [`backend/models/analytics/security.py`](../../backend/models/analytics/security.py).

- `POST /api/security/aggregates` (alias `POST /api/security/bundle`; `GET /api/security/bundle` also exists): `SecurityAggregatesRequest` with `bucket_seconds` and `sections` from `verified_bots_ts`, `ngwaf_verified_bots`, `ngwaf_verified_bots_ts`, `wellknown_bots`, `bot_efficiency`, `tls_fingerprints`, `fingerprint_coverage`, `req_size_dist`, `top_ips_header`, `ipv6_adoption`, `proxy_dist`, `conn_reuse_dist`, `proxies`, `top_bots`. Returns `SecurityAggregatesResponse` (including `_approx` and optional `_approx_note`; standalone `/api/security/top-bots` and `POST /api/security/proxies` endpoints were removed).
- `GET /api/security/threat-intel` (`start_time`, `end_time`, optional JSON `filters`): `ThreatIntelListResponse` of TLS fingerprints with request count, top country, matched WAF rule count, bot percentage and proxy flag.
- `GET /api/security/proxies/export` (`start_time`, `end_time`, `threshold`, `format` = `fastly-acl` CSV or plain text, optional JSON `filters`): streamed blocklist; the router masks IPs for analysts.

Bot enrichment uses the PostgreSQL `ngwaf_bots` and `rdns` tables. The ClickHouse reader ([`backend/high_scale/security.py`](../../backend/high_scale/security.py)) reads `request_facts` with the request filters bound (unfiltered NGWAF bot cards read `security_minute_dimensions`); NGWAF names are resolved at ingest; a ClickHouse failure propagates as an error.

### Known-bot classification

`top_bots.bots` (requested by the dashboard bundle's Fastly Bots card; the Security page itself does not request `top_bots`) takes the top 2,000 user agents by request count in the filtered range and classifies them at query time: every well-known-bots entry with an accepted pattern that matches the UA (case-insensitive search) adds that UA's count to the entry. Rows are `{id, name, category, request_count}` with `name` the title-cased id and `category` the entry's first category, sorted descending, top 10. With no UA logged the list is empty.

- High-Scale: `classify_ua_counts` in [`backend/repositories/security/watchdog.py`](../../backend/repositories/security/watchdog.py), using the list `bot_data_refresh` keeps current.
- Cloud: [`frontend/lib/cloud-engine/bots/classify.ts`](../../frontend/lib/cloud-engine/bots/classify.ts) in the browser (and Web Worker via `engine.worker.ts`), reading enabled UA bot-source IDs and classifier generation from `GET /api/bot-sources/classifier` via plain `fetch()` (kept decoupled from `@/lib/api` to avoid cyclic worker bundles, enforced by [`worker-import-safety.test.ts`](../../frontend/lib/cloud-engine/worker-import-safety.test.ts)) and compiling patterns against the bundled seed per generation. The seed is generated from [`backend/utils/well_known_bots_seed.json`](../../backend/utils/well_known_bots_seed.json) into `well-known-bots.generated.ts` (id, first category, patterns, referral stems, verification domains and aliases, about 74 KB raw / 19 KB gzip) and loaded lazily on the first classification. After changing the backend seed, run `node scripts/generate-well-known-bots.mjs` from `frontend/`; `classify.test.ts` fails when ids, categories, patterns, domains or aliases drift, and [`tests/utils/test_well_known_bots_browser_copy.py`](../../tests/utils/test_well_known_bots_browser_copy.py) fails when the referral stems differ from the backend's `extract_entry_referral_stems`. NGWAF verified bots (`ngwaf_configured`, `ngwaf_verified_bots`, `ngwaf_verified_bots_ts`, `ngwaf_bots`) are populated on Cloud from Compute `GET /api/security/ngwaf-bots` ([`compute/cloud/src/ingest/ngwaf_bots.rs`](../../compute/cloud/src/ingest/ngwaf_bots.rs), `securityNgwafBotsDecorator` in `adapter.ts`).

### Well-Known Bots and Bot Efficiency

Both installs use the same classification and the same row shapes (`WellknownBotRow`, `BotEfficiencyRow`).

- `wellknown_bots` keeps only user agents that match a known bot, takes the busiest 10,000 `(ua, ip)` pairs by request count, and groups them by bot: top 50 by requests, with unique IPs, sample IPs and per-IP verification counts. High-Scale takes up to 5,000 distinct user agents from its UA rollup, keeps up to 500 that match, reads the pairs for those only, and scales sampled counts back up (without a rollup it filters with the bots' UA regex instead). Cloud does the same against the bundled seed, but takes the 5,000 busiest user agents so the candidate list is deterministic.
- Verification: High-Scale checks each IP against bot CIDRs and cached reverse DNS, and counts an IP as `pending` until its lookup finishes. Cloud can't do reverse DNS from the browser and the seed has no CIDRs, so it reports what High-Scale reports before a lookup: `pending` for bots that publish verification domains, `unverified` for the rest, and never `verified` or `spoofed`. On Cloud the card's intro drops the FCrDNS/CIDR verification claim, and the Pending help text and cell tooltip say the IPs are not verified because the browser can't run reverse-DNS checks, instead of High-Scale's "check back soon".
- `bot_efficiency` ranks the top 2,000 user agents by response bytes, groups them by bot (or vendor) name, and sets each bot's share of site bytes against the unique human IPs referred by the same vendor (referer host stem, or a `<vendor>-user` / `-externalfetcher` UA): top 25 by bytes. High-Scale reads the sampled table and scales; Cloud reads every row. Cloud implements both in [`frontend/lib/cloud-engine/bots/summarize.ts`](../../frontend/lib/cloud-engine/bots/summarize.ts), ported from `summarize_wellknown_bot_rows` and `summarize_bot_efficiency_rows` in [`backend/repositories/security/watchdog.py`](../../backend/repositories/security/watchdog.py).

### Cloud summaries & sampling

- High-Scale unfiltered (`!cloudMode && unfiltered`) calls `GET /api/security/bundle` excluding `proxies`, and loads `proxies` lazily when `activeTab === 'proxy-watchdog'`; windows of 24 hours or longer, filtered or not, apply `_security_sample_stride` (up to `200`) on `request_facts`, scale counts back up, and return `_approx: true` with `_approx_note` (rendered by `<ApproxBadge>` on WAF Activity and Proxy Watchdog).
- With no filter values, Cloud answers sections from the v3 summary files ([`frontend/lib/cloud-engine/security-rollup.ts`](../../frontend/lib/cloud-engine/security-rollup.ts)). On the WAF Activity tab, Cloud splits two `POST /api/security/aggregates` requests:
  - The summary distributions request covers `SUMMARY_SECTIONS` (`ngwaf_verified_bots`, `ngwaf_verified_bots_ts`, `tls_fingerprints`, `fingerprint_coverage`, `req_size_dist`, `ipv6_adoption`, `proxy_dist`, `conn_reuse_dist`).
  - The row request covers `WAF_ACTIVITY_RAW_SECTIONS` (`wellknown_bots`, `bot_efficiency`, `top_ips_header`); `proxies` is loaded lazily for Proxy Watchdog.
- When page filters are active on Cloud (`isCloudMode() && hasActiveFilters`), `BotsSection` hides the NGWAF cards because Compute's `/api/security/ngwaf-bots` overlay is unfiltered.
- When a raw Cloud scan for `/api/security/aggregates`, `/api/security/bundle`, `/api/security/threat-intel`, or `/api/security/proxies/export` exceeds the single-shot 64 MiB / 256-file browser scan limit, `adapter.ts` executes a chunked scan-and-merge (`handleSecurityRequestChunked` -> `executeSecurityAggregatesChunked` / `executeSecurityThreatIntelChunked`), merging per-chunk HLL sketches (`tls_fingerprints` distinct IPs), histograms/buckets, `top_ips_header`, `ipv6_adoption`, `proxy_dist`, `wellknown_bots`, `bot_efficiency`, `proxies` (capped at 5,000 rows with `_approx: true` / `truncated: true`), and top-50 threat-intel fingerprints.

The row request is read from raw Parquet when the summaries predate the `header_ip`, `bot_ua` and `proxy` rows. The distribution cards paint without waiting for it. A "Data through" note gives the end of the summarized data on WAF Activity, Threat Intelligence and Proxy Watchdog. `verified_bots_ts` is implemented on both backends when `bucket_seconds` divides a day, though `SecurityClient.tsx` currently omits it from `SECURITY_SECTIONS`. `top_bots` (asked for by `/api/security/bundle`) is classified in the browser from the summaries' top 2,000 user agents, so the bot catalog stays in one place. Threat Intelligence reads the `tls_fp` rows.

Summaries return the raw response's shapes and values, with these exceptions:

- Fingerprint `ip_count` merges HLL sketches, so it is marked ≈.
- Bot efficiency referrals merge HLL sketches of the IPs each referrer stem sends, so the bot-efficiency card titles add "≈ referrals".
- Values whose summary top-K or histogram was cut are lower bounds, marked ≥: fingerprint `request_count`, request-header size, proxy type, connection reuse, `verified_bots_ts`, well-known bots, bot efficiency, `top_bots` and threat-intel requests.
- Threat-intel top country is marked ≈ when the per-fingerprint country list was cut. Ties go to the alphabetically first country, where the raw `MODE` picks any.
- Proxy Watchdog reads a sample of up to 300 RTT rows per summary file. Once a range holds more than the raw scan's 5,000 rows, or any file's sample was cut, the tab is marked ≈.
- Oversized headers keep every IP's largest header in each file, so they are exact.
- Well-known bots count each user agent's distinct IPs rather than the busiest 10,000 `(ua, ip)` pairs, and their IPs show as unique counts without per-IP samples.
- Threat intel shows no WAF rules or bot share, as on the raw Cloud scan, where those columns are absent.

Cloud falls back to the raw scan when any of these holds:

- A filter has values.
- A summary file is missing or incomplete, or predates the rows a section needs.
- `client_ip` or `proxy_type` is a custom field (`client_ip` also sends the row sections raw), or `waf_logged_rules`, `waf_blocked_rules` or `is_bot` is (threat intel).
- The empty value is missing from a truncated `tls_ciphers_sha` list.
- A requested dimension's IP-sketch list was cut to its top K, or its summaries lack explicit sketch-coverage provenance. Cloud uses the existing bounded raw/chunked scan rather than displaying a missing sketch as zero unique IPs. Complete summaries still report zero when the requests genuinely have no IP.
- A connection count isn't an integer.
- IPv6 is requested and a file spans more than one UTC hour (or only day bundles cover the range).

The summaries keep the per-value distinct-IP sketches only for `tls_ciphers_sha` and the referrer stem; nothing reads the others.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit raw scans stream disjoint chunks via `streamCloudRange` and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| WAF Activity: distribution cards (NGWAF names and series, TLS fingerprints, fingerprint coverage, header size, IPv6, proxy type, connection reuse) | High-Scale unfiltered: `GET /api/security/bundle`. High-Scale filtered and Cloud: `POST /api/security/aggregates` (`SecurityClient.tsx`); Cloud unfiltered sends the summary sections in their own request | Counts per TLS fingerprint, header-size bucket, connection bucket, IPv6 by hour, proxy type, NGWAF bot name per time bucket; distinct IPs per fingerprint | `backend/high_scale/security.py`: `request_facts`, stride-sampled from 24 h upward with counts scaled back and `_approx: true`; NGWAF from `security_minute_dimensions` unfiltered (or `request_facts` when filtered), falling back to ClickHouse `waf_req_id` + Postgres `ngwaf_bots` when `ngwaf_bot` is unenriched | Summaries (`all_fields`, `field_totals`, `bins`, `dim_totals`, `all_fields_ip`) through `securityFromRollup`; NGWAF from `GET /api/security/ngwaf-bots` | Raw scan (`SECURITY_SECTION_COLUMNS`), or chunked scan-and-merge (`executeSecurityAggregatesChunked`) when over the single-shot limit. NGWAF cards are hidden on Cloud while filters are active |
| WAF Activity: row cards (Well-Known Bots, Bot Cost vs Referrals, Value vs Cost, Oversized Headers by IP) | Same request as the distributions: `GET /api/security/bundle` on unfiltered High-Scale, `POST /api/security/aggregates` when filtered on either edition. Only unfiltered Cloud sends a separate `POST /api/security/aggregates` for rows | Per user agent and per IP rows; distinct IPs per referral source | `_wellknown_bots`, `_bot_efficiency`, `_top_ips_header`: `request_aggregates_1h_v2` (falling back to `request_aggregates` / `request_aggregates_v2` via `hourly_rollup_sql`) for the UA list when unfiltered, then `request_facts` | `bot_ua`, `header_ip`, `overview`, `all_fields_ip` summary rows. Cloud counts distinct IPs per UA where High-Scale ranks (UA, IP) pairs | Raw scan of `ip`, `ua`, `referer`, `resp_bytes` (or chunked scan-and-merge when over the single-shot limit) |
| Threat Intelligence fingerprint list | `GET /api/security/threat-intel` (`ThreatIntelSection.tsx`) with time range and active `filters` JSON | Per JA3/JA4: count, top country, proxy flag; top 50 | `get_security_threat_intel`: `request_facts` with active filters | `tls_fp` summary rows (`threatIntelFromRollup`) | Raw scan (`THREAT_INTEL_SCAN_COLUMNS`), or chunked scan-and-merge (`executeSecurityThreatIntelChunked`) when over the single-shot limit |
| Proxy Watchdog | Separate `proxies` request only while the tab is open: `GET /api/security/bundle` on unfiltered High-Scale, `POST /api/security/aggregates` on filtered High-Scale and all Cloud views | Per IP: RTT, geography, distance, tunnel counts | `_proxies`: `request_facts`, stride-sampled from 24 h upward with `_approx: true` | `proxy` summary rows, a per-file sample marked approximate (`tunnel_requests_count` and `suspicious_isps` scaled by `proxyTotalRows / sample_rows` when truncated) | Raw scan (or chunked scan-and-merge), capped at 5,000 rows (`_approx: true`, `truncated: true`) |
| Proxy blocklist export | `GET /api/security/proxies/export` with active `filters` JSON | Active clients at or above the chosen risk level (High, Medium or Low) | `routers/security.py`: calls `hs_proxies` with active filters | Always a raw scan; no summary path | Raw scan (or chunked scan-and-merge) with active filters applied; console error on non-OK HTTP status |

## Tests

- Frontend unit / Cloud: [`frontend/__tests__/app/security.test.tsx`](../../frontend/__tests__/app/security.test.tsx), [`frontend/__tests__/components/SecurityRollup.test.tsx`](../../frontend/__tests__/components/SecurityRollup.test.tsx), [`frontend/lib/cloud-engine/security-rollup.test.ts`](../../frontend/lib/cloud-engine/security-rollup.test.ts), [`frontend/lib/cloud-engine/security.test.ts`](../../frontend/lib/cloud-engine/security.test.ts)
- Backend: [`tests/routers/test_analytics_routers.py`](../../tests/routers/test_analytics_routers.py), [`tests/utils/test_rdns_cache.py`](../../tests/utils/test_rdns_cache.py)
- E2E: `Security Page Contract` in [`frontend/e2e/pages/core-analytics-pages.spec.ts`](../../frontend/e2e/pages/core-analytics-pages.spec.ts)
