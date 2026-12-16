# Data Management (`/logs`)

Admin hub for one service's ingestion pipeline: cron schedule and run history, configuration audit history, ingested files, metadata/operational storage, raw/archive FOS browsers and the logs-table schema. Raw log exploration lives on [`/query`](query.md) and [`/high-scale/request-facts`](high-scale-request-facts.md).

Source: [`frontend/app/logs/`](../../frontend/app/logs/): `page.tsx` is a server wrapper (`force-dynamic` prefetch/dehydration on High-Scale; `LogsClient` in `_sections/`); `loading.tsx` reserves the header, quick-actions bar, tab list and table. Page state and polling are in `_sections/useLogsPageState.ts`.

## URL parameters

`service` (target service for the SSR seed), `tab` (`cron` default, `service_history`, `ingestion`, `storage`, `metadata_storage`, `raw`, `schema`), and the list filters `task`, `status` and `event` (each defaults to `all`).

## Roles

Admin only in both editions (`analystVisible: false` in `SERVICE_NAVIGATION` in [`AppLayoutChrome.tsx`](../../frontend/components/AppLayoutChrome.tsx)). High-Scale blocks remote share analysts in sidebar/UI and `_ANALYST_BLOCKED_PREFIXES` (`403 admin_only`) alongside `require_admin` on admin endpoints. Cloud Serverless rejects non-admin roles (`analyst`, `analyst_masked`) on `/logs` and `/api/admin/logs/*` with `403` in `compute/cloud/src/shell.rs` (redirecting unauthenticated GETs to `/share-login`).

## Quick actions

Import Logs (manual `log_discovery` on High-Scale; `POST /api/cron-runs/trigger` returning `{ run_id: "cloud-tick", status: "started" }` without SSE stream on Cloud), Backfill Logs (date-range dialog), NGWAF Bot Sync (`POST /api/services/{service_id}/ngwaf-sync` on High-Scale; disabled/absent in Cloud adapter because `ngwaf_bots` runs in the Compute stage rotation) and View Recent Logs. High-Scale long operations stream into an SSE console (`GET /api/cron-runs/{run_id}/stream`) and a floating operations dock.

## Tabs

1. **Cron Runs**: collapsible schedule overview plus the `cron_runs` table filterable by task and status, a live elapsed counter for running jobs, and **Purge Logs**. On Cloud the heading also shows the clock probe cadence and which log period sets it (e.g. "Each POP probes every 30 s (½ of the 60 s request log period)"), and `Purge Logs` starts an async `delete_history` job (`POST /api/admin/logs/delete-history` for `cron_runs`).
2. **Service History**: configuration and lifecycle audit events (`audit_logs` on High-Scale; Cloud operational `admin_audit` Parquet).
3. **Ingestion History**: filterable list of `ingested_files` (read-only).
4. **Archive Storage** (`storage`, *lazy-mounted*): hierarchical browser over processed Parquet archive objects (`GET /api/admin/storage-tree`). Single-file downloads use `/api/download` (and ZIP folders) on High-Scale vs `/api/file?service_id=...&key=...` on Cloud (no ZIP download).
5. **Metadata Storage** *(lazy-mounted)*: **High-Scale** shows PostgreSQL table sizes, retention windows, and **Run Cleanup Now**; **Cloud** renders **"Cloud Operational Storage"** (stating there is no PostgreSQL database, reading `retention_days_by_kind` from `/api/admin/operational-logging`, with no manual PostgreSQL cleanup action).
6. **Available Logs** (`raw`, *lazy-mounted*): hierarchical browser over the FOS `raw/` prefix. High-Scale supports ZIP folder (`/api/download-folder`) and single-file (`/api/download`) downloads; **Cloud hides ZIP and raw downloads**.
7. **Table Schema** *(lazy-mounted)*: **High-Scale** shows **"ClickHouse Schema"** (`GET /api/schema`); **Cloud** shows **"Parquet Schema"** (`Parquet Schema & Statistics` + **Clear Browser Cache** button).

Both `cronLogs` and `recentCronsQuery` set a 5-minute safety `refetchInterval` (`5 * 60_000` in `_sections/useLogsPageState.ts`, with 15 s `staleTime` on recent crons); updates arrive from manual refreshes and SSE (`High-Scale`) or `/api/ingest/events` notifications (`Cloud`).

## Backend & Cloud Differences

| Endpoint | Purpose |
|---|---|
| `GET /api/cron-runs`, `DELETE /api/cron-runs`, `DELETE /api/cron-runs/{log_id}` | Run history and purge (`views.py`; Cloud reads `ops:cron_runs` Parquet/outbox and maps `DELETE` to `delete_history`). |
| `POST /api/cron-runs/trigger` | **Cloud only:** immediate tick dispatch (`clock`). |
| `GET /api/cron-runs/{run_id}/stream` | **High-Scale only:** SSE stream for a manual run ([`backend/routers/services/crud.py`](../../backend/routers/services/crud.py)). |
| `GET /api/cron-schedule` | Configured intervals and next runs per service. |
| `GET /api/audit-logs` | Read-only, paged audit events (`event_type`, `page`, `per_page`, `sort`, `dir`). **Purge Logs** deletes cron history, not audit events. |
| `GET /api/admin/ingested-files` | Ingested file list (`sync_status.py`; Cloud reads `ops:ingest_files`). |
| `GET /api/schema` | Columns and types of the active table (`bootstrap.py` or Cloud `adapter.ts`). |
| `GET/PATCH /api/admin/operational-logging` | **Cloud only:** per-kind ops Parquet retention and flush configuration. |
| `GET /api/admin/metadata-storage`, `/metadata-retention`, `POST /metadata-cleanup`, `/reset-logs`, `/reset-rum` | **High-Scale:** PostgreSQL metadata storage/retention/reset (`metadata_storage.py`); Cloud bridges cleanup/reset actions onto native `retention_sweep` / `delete_data`. |
| `GET /api/admin/raw-tree`, `GET /api/admin/storage-tree`, `GET /api/download`, `GET /api/download-folder` | FOS raw & archive file browsers (`downloads.py` on High-Scale; Cloud lists via `ops`/FOS tree + `/api/file`). |
| `POST /api/admin/ingest-logs`, `POST /api/services/{service_id}/ngwaf-sync` | Manual import/backfill (`ingest.py`); NGWAF bot SSE trigger (High-Scale). |

On **High-Scale**, operational metadata is PostgreSQL 16 ([ADR-22](../adr/22-postgres-only-metadata.md); crons in [docs/cron](../cron/README.md)). On **Cloud**, operational telemetry (`cron_runs`, `ingest_files`, `fos_usage`, `admin_audit`) lives in Fastly KV outboxes flushed to FOS Operational Parquet ([docs/cloud/crons](../cloud/crons/README.md)).

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | High-Scale source | Cloud source |
|---|---|---|---|---|
| Cron Runs tab | `GET /api/cron-runs` (`page=1`, `per_page=500`, task and status filters; `useLogsPageState.ts`) | Cron run rows | Postgres `cron_runs` | Admin wire (`cloudAdminWire` in `adapter.ts`) |
| Quick actions, recent crons | `GET /api/cron-runs` (`per_page=10`, `since_id`); skipped when the Cron Runs tab already shows all tasks and statuses | Latest runs | Same | Same |
| Cron schedule tile | `GET /api/cron-schedule` | Schedule and next run | Backend scheduler (`bootstrap.py`) | Admin wire |
| Service History | `GET /api/audit-logs` | Audit rows | Postgres `audit_logs` | Admin wire |
| Ingestion History | `GET /api/admin/ingested-files` | Ingested file rows | Postgres `ingested_files` | `ops:ingest_files` |
| Metadata Storage | `MetadataStorageCard`: `/api/admin/metadata-storage` (High-Scale), `/api/admin/operational-logging` (Cloud) | Storage sizes | Postgres | Compute |
| Available Logs, Archive Storage | `GET /api/admin/raw-tree`, `GET /api/admin/storage-tree`; downloads through `/api/download-folder`, `/api/file` or `/api/download` | Object listings | Object storage listing | Object storage listing |
| Table Schema | `GET /api/schema`; shares its cache entry with the Query schema sidebar | Column list | Bootstrap schema handler | Field catalog |
| Actions | `POST /api/admin/ingest-logs`, `GET /api/cron-runs/{id}/stream` (SSE), `POST /api/services/{id}/ngwaf-sync`, `DELETE /api/cron-runs` | Job triggers | Job handlers | `POST /api/cron-runs/trigger` |

None of these read request logs, so the browser scan limit does not apply.

## Tests

- Backend: [`tests/routers/test_admin_ops_and_storage.py`](../../tests/routers/test_admin_ops_and_storage.py), [`tests/routers/test_admin_system_and_streams.py`](../../tests/routers/test_admin_system_and_streams.py), [`tests/cron/test_sync_job.py`](../../tests/cron/test_sync_job.py)
- E2E: `Data Management Page Contract` in [`frontend/e2e/pages/core-analytics-pages.spec.ts`](../../frontend/e2e/pages/core-analytics-pages.spec.ts)
