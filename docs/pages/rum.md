# Real User Monitoring (`/rum`)

Browser-side telemetry (Grafana Faro SDK beacons delivered through the Fastly edge): Core Web Vitals, JS errors, environments, worst pages and a live event stream. The page also hosts RUM enablement for admins.

Source: [`frontend/app/rum/`](../../frontend/app/rum/) (`page.tsx` re-exports `_sections/RumClient.tsx`, `RumStatusSection.tsx`, `RumVitalsSection.tsx`, `RumTablesSection.tsx`, `RumHelp.tsx` with 21 help dialogs), dialogs in [`frontend/components/Rum/`](../../frontend/components/Rum/). Built on `ReportLayout`; not SSR-seeded. The admin-side ingestion and settings page is [admin/rum.md](admin/rum.md).

## Panels

- **RUM Status** card: enabled state and enable time, Faro SDK version card (admin), Enable RUM / Disable RUM dialogs (admin, streamed provisioning), installation snippet dialog. Analytics and live events are only requested when RUM is enabled; when no beacons exist in the window the page shows a no-data or empty-window card.
- **Vitals**: 5 Web Vitals cards (**LCP, CLS, INP, FCP, TTFB** p75 with `vitals.fid?.fcp`/`ttfb` fallback for legacy responses and a good / needs-improvement / poor distribution bar), Web Vitals trend, JS Error Rate trend.
- **Environments** (browser, OS, device donuts) and **Beacons Over Time** (pageviews, interactions, errors).
- **Worst Performing Pages** and **JavaScript Runtime Exceptions** tables.
- **Slowest URLs (Client TTLB vs Edge)** and **Slowest Networks (Client TTLB vs Edge)** tables (client-side resource TTLB percentiles `avg`, `p50`, `p95`, `p99` paired with matching edge elapsed times via `req_id`, sortable by `P99`, `P95`, `P50`, or `Avg`). On Cloud, `RumClient` initially passes `defer_resources=1` and lazily loads these tables via `resources_only=1` (`useInViewOnce`, `400px`) alongside `live-events` (`useInViewOnce`, `400px`) and `RawWindowNote`.
- **Live Activity Monitor**: newest page, resource timing (`ttlb`), and error events with a detail dialog showing extracted client fields, raw payload, and—when a `req_id` is present—the **Matching Edge Request Log** line fetched on demand (`GET .../rum/request-log`).

Standard filters apply across both editions. `RumClient` (`rumSupportedFilters`) forwards the 9 shared FilterBar columns `browser`, `os`, `device`, `country`, `pathname`, `city`, `region`, `pop`, `tls` so request-log-only columns don't trigger errors; directly on the API/engine, both editions also accept extended RUM columns (`req_id`, `resource_url`, `asn`, `client_id` / `session_id`, `metric_name`, `metric_value`, `metric_rating` / `rating`, `error_message` / `error_type`, `error_file` plus path/browser/OS/device aliases — High-Scale in `backend/high_scale/rum.py` and Cloud over all `RUM_VITALS_COLUMNS` / `RUM_ERRORS_COLUMNS` in `frontend/lib/cloud-engine/rum.ts` & `dashboard/duckdb.ts`). An unsupported column or malformed JSON is a `400 rum_filters_unsupported`; a filter is never silently dropped.

Beacons sampled below 100% (`sample_rate`, `error_sample_rate`, `resource_sample_rate`) store their active sampling rate per row so counts in analytics, live breakdowns, and Slowest URLs/Networks are inverse-probability weighted (`1 / sample_rate`) and flagged `estimated: true` when sampled rows are present (percentiles remain unweighted over observed timings).

When edge session scoring is active, `vcl_deliver` (priority 101) sets a `rum_cid` cookie from `req.http.x-edge-score:sid`, and the RUM tracker attaches it to beacons so RUM telemetry correlates directly with edge `edge_sid` sessions in both editions.

Request-only custom fields remain unsupported on RUM even after visiting request analytics. A field absent from one RUM dataset has NULL semantics: an include filter excludes those rows; an exclude filter keeps them. Cloud keeps vitals and errors in separate typed Parquet views over cached compressed files; request-schema changes do not change their SQL types, and stale range reads fail rather than returning success against a replacement dataset.

## Roles

| Capability | Admin | Analyst (remote share) |
|---|---|---|
| Analytics, live events, beacon health | yes | yes, read-only, window clamped; IP masking per invite |
| `GET /api/services/{id}/rum/status` | full status incl. drift | minimal `{enabled, enabled_at}` |
| Enable, disable, settings, versions, upgrade | yes (`require_admin`) | blocked (`403 admin_only`, `_ANALYST_BLOCKED_RUM_SUFFIXES`) |

## Backend & Cloud Differences

Routes under `/api/services/{service_id}/rum/...` in [`backend/routers/rum/`](../../backend/routers/rum/): `analytics.py`, `provisioning.py`, `beacon_ingest.py` (High-Scale), mapped in Cloud by [`frontend/lib/cloud-engine/adapter.ts`](../../frontend/lib/cloud-engine/adapter.ts) & [`rum-rollup.ts`](../../frontend/lib/cloud-engine/rum-rollup.ts). Models in [`backend/models/analytics/rum.py`](../../backend/models/analytics/rum.py).

- `GET .../rum/analytics` (`start_time`, `end_time`, `range_token`, `anchor`, `filters` as `{column: {mode, values}}`, plus Cloud `defer_resources=1` / `resources_only=1`): `RumAnalyticsResponse` with `no_data`, `estimated`, `beacon_count`, `pageview_count`, `interaction_count`, `error_count`, `vitals` (`lcp`, `cls`, `inp`, `fid`, `fcp`, `ttfb`), `worst_pages`, `slowest_urls`, `slowest_networks`, `errors`, `trends`, `environments`.
- `GET .../rum/live-events`: newest events (`time`, `type`, `path`, `desc`, `browser`, `os`, `req_id`, `resource_url`, `metric_name`, `metric_value`, `raw_log`).
- `GET .../rum/request-log` (`req_id`, optional `timestamp`): looks up the matching edge request log line for a `req_id` (`found`, `req_id`, `request`), masking client IPs for analysts in both editions (`analytics.py`, `adapter.ts`).
- `GET .../rum/beacon-health`, `GET .../rum/status`, `GET .../rum/versions`, `POST .../rum/enable`, `.../disable`, `.../upgrade`, `.../settings` (admin provisioning; see [admin/rum.md](admin/rum.md)), plus `/js/rum.js`, `/js/faro-sdk.js`, and `/rum-beacon`.

**High-Scale vs Cloud Serverless:**
- **High-Scale:** Reads `rum_vitals` and `rum_errors` in ClickHouse (`backend/high_scale/rum.py`), applying PK-range sampling strides (`4/8/16` on `>= 7d/14d/20d`) with automatic unsampled retry (`allow_sampling=False`) when sampled `beacons == 0`. Uses continuous p75 over facts, `rum_discovery` + `HighScaleWorker` ingest, and configurable Faro Web SDK versions fetched & SRI-verified from npm (`backend/core/faro_versions.py`).
- **Cloud Serverless:** Unfiltered `rum/analytics` reads `rum_summary` bundles (`rum-rollup.ts`), falling back to DuckDB-WASM raw Parquet scans (`MAX_RUM_RANGE_FILES = 2048` vs `256` request files, still capped at `64 MiB`) when filtered or when `merged.sampled` triggers fallback; loads request logs via `loadRequestEdges` for `rid` resource-TTLB matching. Self-hosts vendored, SHA-256-verified Grafana Faro SDK bundles compiled into Compute (`2.13.0` default, `2.10.0` legacy in `compute/cloud/src/logging/rum.rs`). Compute [`rum_ingest`](../cloud/crons/rum-ingest.md) uses `rum_grace_s = 12` with zero 120 s settle holdback so newly landed RUM objects appear immediately.

## Tests

- Frontend / Cloud: [`frontend/__tests__/app/rum.test.tsx`](../../frontend/__tests__/app/rum.test.tsx), [`frontend/lib/cloud-engine/rum.test.ts`](../../frontend/lib/cloud-engine/rum.test.ts), [`frontend/lib/cloud-engine/adapter-rum.test.ts`](../../frontend/lib/cloud-engine/adapter-rum.test.ts), [`frontend/lib/cloud-engine/rum-manifest-dedup.test.ts`](../../frontend/lib/cloud-engine/rum-manifest-dedup.test.ts)
- Backend: [`tests/high_scale/test_rum.py`](../../tests/high_scale/test_rum.py), [`tests/cron/test_rum_sync.py`](../../tests/cron/test_rum_sync.py), [`tests/routers/test_analytics_routers.py`](../../tests/routers/test_analytics_routers.py), [`tests/routers/test_rum_provisioning.py`](../../tests/routers/test_rum_provisioning.py)
