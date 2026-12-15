# Performance (`/performance`)

End-to-end delivery latency for one service: an average latency waterfall, slowest URLs and networks (ASNs), cache TTL distribution, and an origin-vs-edge scatter.

Source: [`frontend/app/performance/`](../../frontend/app/performance/) (`page.tsx` prefetches and dehydrates `fetchPerformanceServerSide` via `HydrationBoundary` on default High-Scale loads; `_sections/PerformanceClient.tsx`, help dialogs in `PerformanceHelp.tsx`). Built on `ReportLayout`.

## URL parameters

Shared range and filter parameters (see [dashboard.md](dashboard.md)) plus `sort_by` (`avg`, `p50`, `p95`, `p99`; default `p99`). `PerformanceClient.tsx` keeps `distQuery` at `sort_by: 'p99'` and enables `topUrlsOverrideQuery` (`sections: ['top_urls']`, `sort_by`) when `sort_by !== 'p99'` so all 4 sort modes return the true top 20 URLs without refetching the other 4 sections.

## Panels

- End-to-End Latency Waterfall (Average): edge processing, origin wait, origin download, client download. Each component is averaged over the requests where it is known. Origin first byte is OTTFB when logged and `>= 0`, 0 when the cache state says no origin request was made (`origin == none`: `HIT`, `HIT-STALE`, `HIT-SYNTH` without `-REFRESH`), otherwise unknown. Origin last byte is 0 when there was no origin request and no OTTFB, OTTLB when the first byte is known and OTTLB is `>= 0`, otherwise unknown.
- Slowest URLs (`Includes URLs with > 5 requests in the selected window`) and Slowest Networks (`Includes networks (ASNs) with > 10 requests in the selected window`) tables (columns: requests, avg, p50, p95, p99) with column-visibility dropdowns. `PerformanceClient.tsx` fetches `top_urls` via `topUrlsOverrideQuery` whenever `sort_by` is not `p99` (and sorts the returned rows client-side as well).
- Cache TTL Distribution histogram.
- Origin vs Edge Processing scatter (sampled points, coloured by cache state). Origin is OTTFB; edge processing is TTFB minus OTTFB. Rows need positive OTTFB and TTFB and a non-negative edge duration.
- An `Approximate` badge shows when `_approx: true` (or rollup `≥ counts` / `≈ sample`); in rollup mode the tooltip clarifies that percentiles and ranking are estimated from summary histograms (`≈`) while averages and request counts are exact unless marked `≥` (non-rollup `_approx` notes weighted per-hour percentile estimates). `RollupDataThroughSlot` appears when applicable.

## Roles

| Role | Access |
|---|---|
| Admin | Full. |
| Analyst (remote share) | Read-only; `/api/performance/` is in the analyst POST allowlist, the window is clamped to the invite ceiling, IPs are masked per invite. |

## Backend

`POST /api/performance/aggregates` in [`backend/routers/performance.py`](../../backend/routers/performance.py) (that file also hosts the assets, CMCD and value routes). Models: [`backend/models/analytics/performance.py`](../../backend/models/analytics/performance.py).

- Request `PerformanceRequest`: `RangeKeyedRequest` fields (`filters`, `start_time`, `end_time`, `range_token`, `anchor`), `sort_by`, `sections` (`waterfall`, `scatter`, `top_urls`, `top_asns`, `ttl_dist`). `top_urls`/`top_asns` are always computed together, as are `waterfall`/`scatter`.
- Response `PerformanceAggregatesResponse`: `waterfall.avg` (`edge_processing`, `origin_wait`, `origin_download`, `client_download`; null only when the window has no requests), `waterfall.total_requests`, `waterfall.first_byte_requests` and `waterfall.last_byte_requests` (the rows behind each average), `top_urls[]` (`url`, `requests`, `avg`, `p50`, `p95`, `p99`), `top_asns[]` (`asn`, `label`, `requests`, plus the same percentiles), `ttl_dist[]` (`bucket`, `count`), `scatter[]` (`origin`, `edge`, `cache`), and `_approx`.

The ClickHouse reader ([`backend/high_scale/performance.py`](../../backend/high_scale/performance.py)) serves unfiltered requests from the minute projections (`performance_minute_dimensions` for URLs/ASNs, `performance_minute_summary` for the waterfall, `performance_scatter_samples` for the scatter); any active filter reroutes every section to `request_facts`. The waterfall reads `performance_minute_summary` only when every row in the range has `semantic_version` 3 (written with the cache-state classifier); a range holding any older row is computed from `request_facts` instead, so old and new semantics are never mixed. `performance_minute_dimensions` stores mergeable weighted latency sketches (`latency_sk_v`, `latency_sk_w`) evaluated with `quantilesExactWeightedArray(0.5, 0.95, 0.99)` (falling back to legacy request-weighted averages only for rows without sketches; `_approx: true`); filtered percentiles are exact. Stored latency columns hold microseconds and the reader divides by 1000. See [AGENTS.md](../../AGENTS.md) for the projection-table checklist.

## Cloud

Unfiltered, `ttl_dist` (exact counts from v3 `urls/ttl_bucket` summary rows, with fallback to `all_fields` TTL counts), `waterfall` (exact averages), `top_urls`, `top_asns` and `scatter` come from v3 summaries ([`performance-rollup.ts`](../../frontend/lib/cloud-engine/performance-rollup.ts)), with a raw fallback. The page reads all five in one summary call and loads no raw Parquet; any filter keeps one raw read for every section.

- `top_urls` and `top_asns` come from the summaries' `urls` rows, one per URL and per ASN with an elapsed histogram and an exact elapsed sum and count. Request counts and averages are exact, so sorting by average ranks like raw. p50, p95 and p99, and a ranking by them, come from the histogram, so the cards show Approximate. Each window summary keeps its 4,000 busiest URLs and 2,000 busiest ASNs (1,000 of each in day bundles); when it cut some, the card title shows "≥ counts" and a rarely requested slow URL can be missing from the ranking. Summaries written before the `urls` rows existed can't answer the rankings.
- `scatter` comes from the summaries' `sample` rows: each summary keeps the 300 rows with TTFB and OTTFB that have the smallest sample key, so the 300 smallest across the range are a uniform sample of it. Rows without positive OTTFB/TTFB or with `TTFB - OTTFB < 0` are dropped like raw. Raw samples by `hash(timestamp|url)` instead, so the points differ from a raw read's (each is still a real request), and a range can show fewer than 300 points where raw shows 300. The card title says "≈ sample" when the scatter came from summaries.

The raw sections run against normalized Parquet views in local DuckDB. Cached compressed files stay reusable; loading
does not copy every decoded column into a resident table. DuckDB can project the
columns needed by each query and apply eligible Parquet pruning.
Range loading reconciles the current manifest with resident
files: unchanged files stay loaded, fresh tails are added, and retired or replaced
files are removed before querying. File identities include the service and file
version, so changing services or replacing a file cannot reuse its old rows.
Discovered custom filters retain their native string, numeric or boolean types.
The existing 256-file and 64 MiB compressed single-load limits still apply; when a raw scan exceeds them, `handlePerformanceRequestChunked` / `executePerformanceAggregatesChunked` ([`performance.ts`](../../frontend/lib/cloud-engine/performance.ts)) streams and merges disjoint chunks via `streamCloudRange` across the full requested range instead of narrowing.

The 256 MB DuckDB query budget is separate from the compressed-file budget.
An out-of-memory or fatal database error fails the current request without replay.
A new request recreates the backend only after its old worker cleanup is confirmed
and can reuse the cached compressed bytes. High-cardinality queries can still
exceed the budget; Cloud does not thin the selected data to make them pass.

Analytical windows use half-open `[start, end)` bounds. File discovery rounds
outward to native second precision without widening the SQL window, so an
exact-endpoint record cannot change the count merely because files are regrouped.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit raw scans stream disjoint chunks via `handlePerformanceRequestChunked` (`streamCloudRange`) and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| Latency waterfall, scatter, Slowest URLs, Slowest networks, TTL distribution | `POST /api/performance/aggregates` (`PerformanceClient.tsx`). `distQuery` sends `sort_by: 'p99'` (`keyParts: ['p99']`); when `sort_by !== 'p99'`, `topUrlsOverrideQuery` sends `sections: ['top_urls']` and `sort_by` without refetching the other 4 sections | Waterfall averages; top URLs and ASNs with count, average, p50, p95, p99; TTL buckets; about 300 scatter points | `backend/high_scale/performance.py` `performance_aggregates`. Unfiltered: `performance_minute_dimensions`, `performance_minute_summary`, `performance_scatter_samples`, TTL from `request_aggregates`. Filtered: `request_facts` | `urls`, `waterfall` and `sample` summary rows (`performance-rollup.ts`); percentiles and the sample are marked approximate, cut lists as lower bounds | One projected raw scan (`PERFORMANCE_SCAN_COLUMNS` plus filter columns); streams and merges chunks via `executePerformanceAggregatesChunked` when over the single-load limit |

## Tests

- Cloud / Component: [`frontend/lib/cloud-engine/performance.test.ts`](../../frontend/lib/cloud-engine/performance.test.ts), [`frontend/lib/cloud-engine/performance-rollup.test.ts`](../../frontend/lib/cloud-engine/performance-rollup.test.ts), [`frontend/__tests__/components/OriginPerformanceRollup.test.tsx`](../../frontend/__tests__/components/OriginPerformanceRollup.test.tsx)
- Backend: [`tests/routers/test_analytics_routers.py`](../../tests/routers/test_analytics_routers.py)
- E2E: `Performance Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts)
