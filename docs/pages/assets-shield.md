# Assets & Shield (`/assets-shield`)

Caching diagnostics by asset type: request volume, egress, cache hit ratio, compression and TTL hotspots.

Source: [`frontend/app/assets-shield/`](../../frontend/app/assets-shield/): `page.tsx` is a server wrapper that prefetches and dehydrates the default aggregates; `_sections/AssetsClient.tsx`, `AssetsSummaryAndHelp.tsx`, `AssetsTables.tsx`. Built on `ReportLayout`.

## Panels

- Overview grid: one card per asset type (requests, egress, hit ratio, compression rate); each links to the Dashboard filtered to that category.
- Cache Efficiency by Asset Type: stacked cache states (HIT, MISS, PASS, ...) per type.
- Payload Compression Efficiency per type (`br`, `gzip`, uncompressed).
- Large Uncompressed Assets and Low TTL Assets tables.
- The banner names `ttl` or `resp_header_content_encoding` if the response lists the field in `missing_fields` or the service's log field settings (`active_log_field_ids` from bootstrap), once loaded, mark it inactive. With no data the page shows "No Asset Metrics Yet"; a failed query shows "Error Loading Assets Data".
- Each card has an info button explaining how its numbers are computed.

## Roles

- **High-Scale:**
  - **Admin:** Full access (`read_write`).
  - **Analyst (remote share):** Read-only; `/api/assets/` is in the analyst POST allowlist; window clamped to the invite.
- **Cloud Serverless:** `admin`, `analyst`, and `analyst_masked` execute `POST /api/assets/aggregates` locally in DuckDB-WASM / v3 summary bundles (Compute denies `/api/file` to `analyst_masked`).

## Backend

`POST /api/assets/aggregates` (and a query-string `GET` mirror) in [`backend/routers/performance.py`](../../backend/routers/performance.py); models in [`backend/models/analytics/performance.py`](../../backend/models/analytics/performance.py). High-Scale's `AssetsRequest` accepts range fields, `filters` and an optional `sections` list. The High-Scale page requests all sections together. Response `AssetsAggregatesResponse`: `asset_type_breakdown`, `cache_performance`, `compression_performance`, `large_uncompressed_assets`, `low_ttl_assets`, `missing_fields`. The ClickHouse reader (`assets_aggregates` in [`backend/high_scale/ingest_controller/service.py`](../../backend/high_scale/ingest_controller/service.py)) classifies URLs into asset types over visible `request_facts`.

## Classification (both editions)

Both editions classify and count by the same rules (High-Scale's `_ASSET_TYPE_CASE` in [`backend/high_scale/ingest_controller/service.py`](../../backend/high_scale/ingest_controller/service.py); Cloud's `ASSET_TYPE_SQL` in [`frontend/lib/cloud-engine/assets.ts`](../../frontend/lib/cloud-engine/assets.ts) and `url_asset_type` in [`compute/cloud/src/ingest/summary/writer.rs`](../../compute/cloud/src/ingest/summary/writer.rs)):

- Asset type from the URL's extension: Images, Documents, JavaScript/CSS, Fonts, Video, else API/Dynamic. No content type is logged, so it is never used.
- Cache status classification: `backend/core/cache_state.py` classifies each `cache` value from `catalog_data/fastly_cache_states.json`; an empty cache value is unknown (`other`), not a miss. Cache hit ratio is Fastly's `hit_ratio`: hits / (hits + misses), excluding PASS, synthetic, error and unknown states; 0 when an asset type has no hits or misses.
- Encoding: `br`, `gzip`, or `zstd` when the value contains them, else the logged value, else `uncompressed`. Compression rate is requests with an encoding of `gzip`, `br`, `deflate`, or `zstd` over compressible URLs (`.js .mjs .css .svg .html .json`).
- Large Uncompressed Assets: compressible URLs served uncompressed, status not 204 or 304, average body bytes `>= 10240` (`10 KB`), top 20 by bytes. Both editions emit aligned fields (`url`, `asset_type`, `content_encoding`, `requests`, `avg_size_bytes`, `avg_bytes`, `total_bytes`, `status`).
- Low Cache-TTL Hotspots: non-API URLs answered with `MISS` (`sum(cnt_ttl) > 0` on High-Scale and average `ttl < 3600`, `< 1h`), top 20 by requests. Both editions emit aligned fields (`url`, `asset_type`, `cache_status: 'MISS'`, `requests`, `avg_ttl_seconds`, `avg_ttl`, `hit_ratio_pct: 0.0`).

## Cloud

Cloud uses `sections` to split `POST /api/assets/aggregates` in the browser (`summary`, `large_uncompressed_assets`, `low_ttl_assets`; omitted means all). When the view is unfiltered, or its only filter is an exact-value `cache` filter, the page makes two reads: `summary` (the totals, the overview grid, Cache Efficiency and Payload Compression) and the two URL tables. The first is served from v3 summaries (the `assets` rows' `[asset_type, cache, encoding, compressed, compressible]` sums; summaries written before those keys fall back to the raw scan) and shows "Data through" above the grid. The URL tables mount when visible (`useInViewOnce` with `rootMargin: '0px'` in `AssetsClient.tsx`), and `assetsScanColumns` requests the `ASSETS_SCAN_COLUMNS` superset (URL, asset type, encoding, body size, status, TTL, cache, plus TTFB/origin timing columns so summary-fallback and table reads coalesce onto one scoped dataset). Any other filter keeps one raw read for every section. Over-budget raw scans stream and merge chunks via `queryAssetsAggregatesChunked` (`assets.ts`, `streamCloudRange`) across the full range instead of narrowing.

The summary read falls back to the raw scan when the summaries cut the asset keys to their top K, a key holds non-ASCII text, the asset request total differs from the overview's, or the range isn't covered by bundles. With a cache filter it also falls back when a `cache_status` column is logged, the `cache` values are cut to their top K, or any logged `cache` value is `OTHER` or not upper case. The URL tables always scan raw: summaries hold no per-URL TTL or body bytes.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit raw scans stream disjoint chunks via `queryAssetsAggregatesChunked` (`streamCloudRange`) and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| Overview grid, Cache Efficiency, Payload Compression | `POST /api/assets/aggregates` with `summary` (`rollupQuery`, `AssetsClient.tsx`) on Cloud when unfiltered or filtered only by an exact cache status; otherwise one request for all sections | Sums per asset type, cache status and encoding | `backend/high_scale/ingest_controller/service.py` `assets_aggregates`: `request_facts` | `assets` summary rows (`assets-rollup.ts`); raw when a summary predates those keys, the keys were cut to their top values, or a key holds non-ASCII text | An exact `cache` filter is applied to the same summary rows; any other filter is a raw scan (`ASSETS_SCAN_COLUMNS`) that streams chunks via `queryAssetsAggregatesChunked` when over the single-load limit |
| Large Uncompressed and Low-TTL tables | Included in the full request. On Cloud's split path, a separate request for the URL-table sections starts after the summary succeeds and the tables are in view | Top 20 URLs per table | Same handler, URL hotspot queries | Never summarised: always a raw scan (`ASSETS_SCAN_COLUMNS`) | Raw scan; streams and merges chunks via `queryAssetsAggregatesChunked` when over the single-load limit |

The same panel is embedded in the Assets tab of [Fastly Value](fastly-value.md) and issues the same requests there.

## Tests

- Cloud: [`frontend/lib/cloud-engine/assets-rollup.test.ts`](../../frontend/lib/cloud-engine/assets-rollup.test.ts), [`frontend/__tests__/components/AssetsValueRollup.test.tsx`](../../frontend/__tests__/components/AssetsValueRollup.test.tsx)
- E2E: `Assets & Shield Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts)
