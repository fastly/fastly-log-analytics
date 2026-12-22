# Origin Performance (`/origin`)

Backend-side view of a service: origin TTFB/TTLB, error rate, fetch volume, status codes, slowest URLs, latency by POP and per-origin-IP health.

Source: [`frontend/app/origin/`](../../frontend/app/origin/) (`page.tsx` prefetches and dehydrates `fetchOriginServerSide` via `HydrationBoundary` on default High-Scale loads; `_sections/OriginClient.tsx`, `Aggregates.tsx`, `Timeseries.tsx`, `LatencyHeatmap.tsx`, `originMetrics.ts`). Built on `ReportLayout`.

## URL parameters

Shared range and filter parameters (`range`, `start_time`, `end_time`, `filters`, see [dashboard.md](dashboard.md)) plus:

| Parameter | Values | Default |
|---|---|---|
| `metric` | `ttfb`, `ttlb` | `ttfb` |
| `percentile` | `p50`, `p95`, `p99` | `p95` |

## Panels

- KPI cards: Origin TTFB (P50), Origin TTFB (P95), Origin TTFB (P99), Origin TTLB (P95), CDN Overhead (P50), Origin Error Rate, Fetch Volume, Origin Payload (P50) (`Aggregates.tsx`). An `Approximate` badge appears when a section carries `_approx`.
- Origin Latency time series (metric/percentile toggles, trend smoothing) and Status Code Distribution (`Timeseries.tsx`).
- Tables: slowest URLs (`Includes URLs with ≥ 50 requests in the selected window`), latency by POP, origin IP health (`Includes origin IPs with ≥ 10 requests in the selected window`), plus the Origin Payload Size card; each table has a column-visibility dropdown (`LatencyHeatmap.tsx`).
- When no request reached origin the page shows "No Origin Metrics Yet" / "No Origin Metrics Found" instead of empty panels.
- Each card reserves fixed height and shows its own loading message; refetches dim the content instead of clearing it.

## Roles

| Role | Access |
|---|---|
| Admin | Full. |
| Analyst (remote share) | Read-only; window clamped to the invite ceiling by `RequestContext.clamp`. `/api/origin/` is in the analyst POST allowlist (`_ANALYST_ALLOWED_WRITE_PREFIXES`), so analysts can run these read queries. |

## Backend

Routes in [`backend/routers/origin.py`](../../backend/routers/origin.py), models in [`backend/models/analytics/origin.py`](../../backend/models/analytics/origin.py).

- `POST /api/origin/aggregates` (`OriginAggregatesResponse`): the page's primary call (per-section endpoints `/timeseries` and `/slow-urls` have been removed from `backend/routers/origin.py`). Request extends `RangeKeyedRequest` with `bucket_minutes`, `split_by_leg`, `timeseries_metric`, `timeseries_percentile`, `slow_urls_limit`, `slow_urls_min_requests`, `ip_health_limit`, `pop_latency_limit` and `sections` (any of `summary`, `timeseries`, `slow_urls`, `status_codes`, `path_breakdown`, `pop_latency`, `ip_health`). Requesting one of `timeseries` / `status_codes` / `path_breakdown`, or one of `pop_latency` / `ip_health`, pulls in the rest of its group (`_TS_STATUS_PATH_TRIPLE`, `_POP_IP_PAIR`). `OriginClient.tsx` tracks `initialTs` (`bucketMinutes`, `metric`, `percentile`) per scope/range/filters; when the user changes interval, metric, or percentile, `tsOverrideQuery` (`['origin', 'aggregates', 'timeseries']`) refetches only `['timeseries']` while summary/rollup sections stay cached and avoid a raw scan (`1s` is removed from `validIntervals` and mapped to `1 minute` in `OriginClient.tsx`).

The ClickHouse reader ([`backend/high_scale/origin.py`](../../backend/high_scale/origin.py)) serves unfiltered requests from the per-minute origin projections, which carry a mergeable log-histogram sketch per percentile metric; sketches are merged across the window with `quantilesExactWeightedArray`, so percentiles are computed over the union of requests (relative error bounded by `RELATIVE_ERROR`, about 1%), counts stay exact, and percentile sections set `_approx` with an `_approx_note`. A minute whose projection rows were lost can be re-derived from the archive ([reader-parity runbook](../runbooks/high-scale-reader-parity-backfill.md)). Any active filter reads `request_facts` with exact quantiles (`_approx: false`). The projections are used only when every `origin_minute_summary` and `origin_minute_dimensions` row in the range has `semantic_version` 2 (miss/pass counts and origin-latency eligibility from the cache-state classifier, `backend/core/cache_state.py`); a range holding any older row is read from `request_facts`, so old and new classifications are never mixed. Origin latency is OTTFB when logged, otherwise TTFB unless the cache state says no origin request was made (`HIT`, `HIT-STALE`, `HIT-SYNTH` without `-REFRESH`); misses are the `miss` outcome and passes the `pass` outcome (`PASS`, `HITPASS`, `UPGRADE`).

## Cloud

Unfiltered, the page splits sections v3 summaries can answer (`originRollupSections`) from the raw `bundle` ([`rollup-sections.ts`](../../frontend/lib/cloud-engine/rollup-sections.ts), [`origin-rollup.ts`](../../frontend/lib/cloud-engine/origin-rollup.ts), [`origin-residual.ts`](../../frontend/lib/cloud-engine/origin-residual.ts)) and renders `RollupDataThroughSlot`. `filtered_rollups` / `ORIGIN_FILTERED_SUMMARY_SPEC` was removed from `origin-rollup.ts`, so any active filter goes to the raw DuckDB scan. Note: High-Scale raises `ValueError` on `split_by_leg=True` (`backend/high_scale/origin.py`); Cloud injects `edge_only` from service settings in [`adapter.ts`](../../frontend/lib/cloud-engine/adapter.ts) and streams over-budget raw scans in bounded chunks via `handleOriginRequestChunked` (`origin.ts`, `streamCloudRange`) across the full range instead of narrowing. Any section the summaries can't match sends that whole request to the raw scan.

- `status_codes`: exact, from the per-field origin status counts. Raw when those counts were cut to a top K.
- `ip_health`: counts and error shares exact, p50/p95 ≈ from the IP's OTTFB or client TTFB histogram. Raw when an IP mixes the two or has rows without an origin status. Requests are shown as "≥ N" when the IP list was cut to a top K.
- `timeseries`: TTFB, with or without the leg split, on whole-minute buckets that tile a day; OTTLB always reads raw. Percentiles ≈. `miss_count` is exact, and null for buckets of a summary written before it counted misses (no page shows it, so it doesn't send the range to raw). For `ttlb`, High-Scale counts MISS rows with `latency_us IS NOT NULL` while Cloud raw scans count MISS rows with `ottlb IS NOT NULL`. The series read the per-leg origin series (`COALESCE(ottfb, ttfb)` histograms): `series5` for buckets that tile 5 minutes, otherwise the per-minute `series1` rows, which window summaries and hour bundles carry but day bundles don't (ranges under 24 hours get 1-minute buckets and never read a day bundle). Raw when a summary predates the rows it needs.
- `summary`: MISS/PASS counts and the origin 5xx rate exact; OTTFB, OTTLB, CDN overhead (`elapsed − ottlb`) and origin-bytes percentiles ≈, all over rows with an origin latency. High-Scale filters `obytes >= 0`, while Cloud (`origin.ts` and `origin-rollup.ts`) currently includes negative `obytes`. Raw when the median CDN overhead falls among negative values, which the histogram can't place.
- `slow_urls`: per-URL request counts exact, percentiles ≈, ranked by the histogram p50 descending, then `requests` descending, then `url` ascending (matching `origin.py` and `origin.ts`). Summaries keep each window's busiest 4,000 URLs (1,000 in day bundles); when the list was cut, request counts are lower bounds (the card's Approximate note says so) and the ranking is approximate.
- `path_breakdown` and `pop_latency`: request counts per edge flag and per POP exact, percentiles ≈.
- A section whose summary rows are missing (written before they existed) sends the request to the raw scan.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit raw scans stream disjoint chunks via `handleOriginRequestChunked` (`streamCloudRange`) and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| KPI cards (eight), payload size | `POST /api/origin/aggregates`: a summary request when unfiltered on Cloud (`rollupQuery`), otherwise one request for all sections (`bundle`, `OriginClient.tsx`; `rollupQuery` key omits `initialTs` when `timeseries` is not in `rollupSections`) | Overall miss and pass counts, 5xx share, origin TTFB, TTLB, CDN overhead and payload percentiles | `backend/high_scale/origin.py` `_origin_summary`: `origin_minute_summary`; filtered: `request_facts` | `origin` / `overview` summary rows (`originAggregatesFromRollup`) | Raw scan carrying the raw sections (`originScanColumns`), streaming and merging chunks via `handleOriginRequestChunked` when over the single-load limit |
| Latency timeseries | Same request (`timeseries` section); changes to `bucketMinutes`, `metric`, or `percentile` issue `tsOverrideQuery` (`['timeseries']` only) without refetching `summary` / `rollupQuery` | Per bucket: p50, p95, p99, miss count | `_timeseries`: `origin_minute_summary` | `series5` or `series1` rows, when the bucket is a whole number of minutes dividing a day and the metric is TTFB or TTLB (`1s` is disabled and mapped to `1 minute` in `OriginClient.tsx`) | Raw scan (`buildOriginTimeseriesSql` / chunked TDigest merge) |
| Status code pie | Same request, `status_codes` | Status counts | `_status_codes`: `origin_minute_dimensions` | Per-field origin status counts; raw when cut to the top values | Raw scan |
| Slowest URLs | Same request, `slow_urls` (limit 20, UI sends `slow_urls_min_requests: 50`; Cloud `origin.ts` / `origin-rollup.ts` default to `50` while High-Scale backend defaults to `10`, and `buildOriginSlowUrlsSql` itself defaults its parameter to `10`) | Per URL: count, p50, p95, p99, ranked by p50 DESC, `requests` DESC, `url` ASC | `_slow_urls`: `origin_minute_dimensions` | `urls/url` histogram; counts are lower bounds when the URL list was cut | Raw scan (`buildOriginSlowUrlsSql`) |
| Latency by PoP, Origin IP health | Same request, `pop_latency`, `ip_health` (limit 30) | Per PoP and per origin IP: counts, p50, p95, 5xx share | `origin_minute_dimensions` (`ip_health` requires `>= 10` requests; `pop_latency` has no minimum threshold) | `origin/pop` rows for `pop_latency`; `dims/oip` rows for `ip_health`; IPs under 10 origin-status rows are dropped (Cloud also excludes `oip == '-'`, while High-Scale keeps `oip == '-'`) | Raw scan |

## Tests

- Cloud / Component: [`frontend/lib/cloud-engine/origin.test.ts`](../../frontend/lib/cloud-engine/origin.test.ts), [`frontend/lib/cloud-engine/origin-rollup.test.ts`](../../frontend/lib/cloud-engine/origin-rollup.test.ts), [`frontend/__tests__/components/OriginAggregates.test.tsx`](../../frontend/__tests__/components/OriginAggregates.test.tsx)
- Backend: [`tests/routers/test_analytics_routers.py`](../../tests/routers/test_analytics_routers.py), [`tests/high_scale/test_query_service.py`](../../tests/high_scale/test_query_service.py), [`tests/high_scale/test_value_origin_parity.py`](../../tests/high_scale/test_value_origin_parity.py)
- E2E: `Origin Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts)
