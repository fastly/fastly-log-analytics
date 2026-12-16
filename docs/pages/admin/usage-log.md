# FOS Usage Log (`/admin/usage-log`)

Per-operation ledger of every Fastly Object Storage (Class A and Class B) and CDN download call the system makes, attributed to the API route, cron job or worker that made it, with estimated cost and an ingest-accounting panel. It answers where storage and API spend comes from.

Source: [`frontend/app/admin/usage-log/`](../../../frontend/app/admin/usage-log/) (`page.tsx`, `loading.tsx`, `_sections/UsageLogClient.tsx`, `UsageLogTableAndCards.tsx`, `LogAccountingPanel.tsx`).

## URL parameters

`service` (optional), `category` (mapped to `usage_type`), `event_type` (mapped to `operation_type`), `source` (mapped to `process_context`), synced via `usageLogUrlParsers` (`UsageLogClient.tsx`).

## UI

- Toolbar: Refresh, Purge Logs (confirmation dialog) and Export CSV.
- KPI cards: FOS Class A Ops, FOS Class B Ops, CDN Egress, and estimated cost.
- Ingest accounting panel (`GET /api/admin/log-accounting`): Fastly's per-bucket log-emission counter against ingested rows, with a sustained-loss indicator.
- Filters: time presets (Last 1h, 24h, 7d, 30d), usage type (all, FOS Class A, FOS Class B, CDN), operation type, and process context (for example `cron:sync`).
- Ledger table. Issues a single `makeUsageQueryOpts('head', 500, !!activeServiceId)` query polling every 30 s (`UsageLogClient.tsx`); refetches keep the previous data on screen and dim it.

## Roles

Admin only (`require_admin` on High-Scale; `/api/admin/*` and `ops*` datasets require `Role::Admin` on Cloud).

## Cloud

The browser bridge (`admin-wire.ts`, `admin-reads.ts`) reads native `fos_usage` operational records (falling back to `derived_cron_counters` estimates marked at configured rates when receipts are absent), applies selected time and operation filters, and computes totals before pagination. On Cloud rows, `duration_ms` and `status` are `null`, `bytes` is `bytes_in + bytes_out`, `url` is `dataset`, `function_name` / `process_context` map from `caller`, and `CDN_HIT` normalizes to `CDN`. CSV export emits all filtered rows (ignoring UI `page_size`), omits `duration_ms` and `status`, includes `estimated_cost`, and applies CSV formula-injection escaping. Purge (`DELETE /api/admin/usage-log`) starts an async `deleteLogHistory("fos_usage")` (`delete_history`) job.

Ingest accounting (`LogAccountingPanel`) compares sample-adjusted request counts against processed rows for completed UTC days on Cloud (3 presets: `Last full day`, `Last 7d`, `Last 30d`, `catchup: null`, `measurement_basis: "native_sample_adjusted_daily"`), vs 4 hourly/daily presets (`Last 1h`/`24h`/`7d`/`30d` + `catchup` badge) on High-Scale. Missing measurements produce an unavailable explanation rather than zero gaps, and 2 or more consecutive days at or above a 5% deficit trigger the sustained-loss alert.

## Backend

Routes in [`backend/routers/admin/admin_queries.py`](../../../backend/routers/admin/admin_queries.py) (usage log, usage-logging settings and High-Scale-only system jobs) and [`backend/routers/admin/log_accounting.py`](../../../backend/routers/admin/log_accounting.py); models in [`backend/models/admin/health_and_sync.py`](../../../backend/models/admin/health_and_sync.py) and [`operations.py`](../../../backend/models/admin/operations.py).

- `GET /api/admin/usage-log` (`UsageLogResponse`): query `service_id`, `start`, `end`, `usage_type`, `process_context`, `operation_type`, `page`, `page_size`. High-Scale defaults to 100 entries per page (maximum 1,000); Cloud defaults to 50 (maximum 10,000). Returns `entries[]`, `total`, and `aggregate`.
- `GET /api/admin/usage-log/export`: CSV stream (`max_rows` default 100,000, up to 1,000,000 on High-Scale; all filtered rows on Cloud).
- `DELETE /api/admin/usage-log`: synchronous delete on High-Scale (`usage_log`, keeping `usage_log_hourly_summary`) vs `delete_history` job for `fos_usage` on Cloud.
- `GET`/`PATCH /api/admin/usage-logging`: global pricing and logging config (High-Scale includes `billing_zone` backend validation; Cloud adds 9 Compute/KV/CDN-request/Secret rate keys and debug visibility flags).
- `GET /api/admin/system-jobs`: **High-Scale only** (rejected in Cloud `adapter.ts`; not called on `/admin/usage-log`).
- `GET /api/admin/log-accounting[/{service_id}]`: accounting buckets (see [overview.md](overview.md) for the sustained-loss rule).

Every FOS and CDN call is recorded with a process context set by the caller (for example `cron:sync:<service>`, `api:GET /api/...`, or High-Scale worker contexts `worker:ingest:<domain>`, `worker:archive_flush:<domain>`, `worker:publication_retry`, `worker:deletion_sweep`, `worker:publication_reaper`, and `worker:system_cleanup`); entries are buffered in memory and flushed to PostgreSQL `usage_log`, with compact rollups kept in `usage_log_hourly_summary` ([`backend/core/metadata/usage_log.py`](../../../backend/core/metadata/usage_log.py), [`fos_usage.py`](../../../backend/core/metadata/fos_usage.py)). [`pg_schema.py`](../../../backend/core/metadata/pg_schema.py) configures insert-driven autovacuum on `usage_log` (`autovacuum_vacuum_insert_scale_factor = 0.0`, `autovacuum_vacuum_insert_threshold = 5000`, `autovacuum_vacuum_scale_factor = 0.01`, `autovacuum_analyze_scale_factor = 0.02`) so append-heavy telemetry tables maintain index-only visibility maps. Costs are computed at query time from the configured rates, so changing a rate re-prices history. Detailed rows are pruned by the `metadata_cleanup` cron after `retention_days` while the hourly summary is kept ([spec](../../cron/jobs/metadata-cleanup.md)).

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | High-Scale source | Cloud source |
|---|---|---|---|---|
| Ledger table | `GET /api/admin/usage-log`, first 500 rows, refetched every 30 s (`UsageLogClient.tsx`); `GET /api/admin/usage-log/export`; `DELETE /api/admin/usage-log` | Per-operation ledger rows | `admin_queries.py` usage-log handlers | `fos_usage` through the admin wire |
| Log accounting panel | `GET /api/admin/log-accounting` (`LogAccountingPanel.tsx`) | Aggregate accounting | `log_accounting.py` | Admin wire |

## Tests

- E2E: `/admin/usage-log — Admin FOS Usage & Class A/B Ledger Contract` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/core/test_metadata_db.py`](../../../tests/core/test_metadata_db.py), [`tests/routers/test_admin_ops_and_storage.py`](../../../tests/routers/test_admin_ops_and_storage.py)
