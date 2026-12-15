# Admin Overview (`/admin`)

Admin landing page: operational status cards, service management, system health, ingest quarantine and global settings.

Source: [`frontend/app/admin/page.tsx`](../../../frontend/app/admin/page.tsx) (`force-dynamic`) and [`frontend/app/admin/_sections/`](../../../frontend/app/admin/_sections/) (`AdminOverviewCards.tsx`, which exports `OperationsOverview`, `AdminServicesTable.tsx`, `AdminGlobalSettings.tsx`, `AdminDeferredSections.tsx`, `AdminHelp.tsx`). The System Health card is [`frontend/components/SystemHealthCard.tsx`](../../../frontend/components/SystemHealthCard.tsx); the quarantine section is `QuarantineSection` in [`frontend/app/control-room/_sections/QuarantineSection.tsx`](../../../frontend/app/control-room/_sections/QuarantineSection.tsx).

## Roles

Admin only in both editions. High-Scale blocks share analysts at the API (`_ANALYST_BLOCKED_PREFIXES` for `/api/admin/`, `/api/provision/`) and redirects them in `AppLayout`. Cloud Serverless enforces `Role::Admin` (`403`) on `/admin/*`, `/api/admin/*`, and `/api/provision/*` in `compute/cloud/src/shell.rs`. The same applies to every page under [`docs/pages/admin/`](.).

## UI & Edition Differences

- **Header links:** High-Scale links to Share Dashboard, Session Scoring, Live Queries, Queue, RUM, and ClickHouse (`ADMIN_PREFETCH_LINKS`, prefetching on hover). Cloud filters those links with `CLOUD_PRUNED_ADMIN_HREFS` (`AppLayoutChrome.tsx`), leaving **Share Dashboard, Session Scoring, and RUM** (and redirecting pruned `/admin/*` visits back to `/admin`).
- **Operations cards:** High-Scale renders Live Queries, Ingest Gap (log accounting), Notable Slow Queries, and Ingest Ledger (`IngestLedgerCard` polls every 10 s; the other three set a 5-minute safety `refetchInterval` with 10–30 s `staleTime`). **Cloud renders only Ingest Gap.**
- **Service Management table:** name, ID, FOS bucket (opaque `fla-<24hex>` on new provisions), storage/sync status (**ClickHouse** + **Cron Sync** with cron settings gear, **Rotate Key** for token-only FOS key rotation, and **Restore from FOS** on High-Scale vs **FOS Parquet** + **Edge Clock** `{log_period} Tick`, no Rotate Key or cron-settings UI, and **Recover from FOS** shown only when 0 services exist on Cloud), plus **View Terraform** (`ServiceTerraformDialog` exporting the `service_only` bundle in both editions), Delete Data (sync SSE `reset-logs` on High-Scale vs background Compute [`delete_data`](../../cloud/crons/delete-data.md) job on Cloud) and Teardown (`cloudTeardown` omits VCL proxy / local DB purge switches). Add Service opens the provisioning wizard (`mode -> token -> service -> [features -> ] storage -> [ngwaf -> fields -> ] execute`, plus **View & Export Terraform** in [`ProvisionWizard/`](../../../frontend/components/ProvisionWizard/), offering **Configure Fastly Service Automatically** vs **My Fastly Service is Managed by Terraform** in both editions, skipping `features`/`ngwaf`/`fields` in Attached mode, and skipping `ngwaf`/`fields` in RUM-only mode); Refresh Status refetches services and health.
- **System Health card:** High-Scale renders host Load/Memory/Data+Boot disk, ClickHouse disk mode & active queries, Scheduler liveness (`scheduler.last_run_at` / `age_s` from recent cron & in-flight runs), config backup age, recent cron failures, in-flight runs, and observability mode (5-minute poll + SSE; no PostgreSQL vitals tile). **Cloud renders "Compute & Edge Clock Health"** (`/_tick`, tick vCPU/duration, backend calls `/ 32`, DuckDB-WASM, FOS Parquet).
- **Quarantine section:** Lists unparseable log lines (`Download`, `Remove`, `Purge all` with SHA-256 details on High-Scale; Cloud lists container records and supports `Purge all` only, returning `501` on `?item_id=`).
- **Global settings:** diagnostics toggle (`DiagnosticsPanel`), `Log FOS / CDN usage` switch + retention days input, POP location modal (`Update POP Info` with a one-time Fastly API token refresh on High-Scale vs read-only `View POP Info` over the bundled dataset on Cloud), `BotSourcesPanel` (bundled sources + refresh on High-Scale via [`bot_sources.py`](../../../backend/routers/admin/bot_sources.py); full CRUD + classifier generation in Fastly KV Store via [`compute/cloud/src/admin/bot_sources.rs`](../../../compute/cloud/src/admin/bot_sources.rs) on Cloud), and Pricing & Retention Defaults (**12** rate fields rendered on High-Scale, including the 7 Compute/KV scorer rates, vs **14** including **2 `cloudOnly`** CDN-request and Secret Store rates on Cloud; note `billing_zone` exists on `PATCH /api/admin/usage-logging` without a UI input).
- An empty install (no service yet) still renders; global endpoints work without a service.

## Backend

Admin routes are in [`backend/routers/admin/`](../../../backend/routers/admin/) (prefix `/api`); service routes in [`backend/routers/services/`](../../../backend/routers/services/); provisioning in [`backend/routers/provision.py`](../../../backend/routers/provision.py).

| Area | Endpoints |
|---|---|
| Sync and storage state | `GET /api/sync-status` (`sync_status.py`) |
| Health | `GET /api/admin/health-snapshot` (aliases `/system-metrics`, `/health`) in `health.py`; unsupported in Cloud along with `/system-jobs` and `POST /api/admin/pop-locations/refresh` (`GET /api/admin/pop-locations` is implemented in Cloud returning the bundled read-only dataset) |
| Bot sources | `GET /api/admin/bot-sources`, `POST /api/admin/bot-sources/{source_id}/refresh`, and `POST /api/admin/bot-sources/refresh` (`/bots/refresh`) on High-Scale ([`bot_sources.py`](../../../backend/routers/admin/bot_sources.py)); full `GET`/`POST /api/admin/bot-sources`, `PATCH`/`DELETE /api/admin/bot-sources/{source_id}`, `GET /api/admin/bot-sources/classifier`, and session-readable `GET /api/bot-sources/classifier` on Cloud ([`bot_sources.rs`](../../../compute/cloud/src/admin/bot_sources.rs)) |
| Log accounting | `GET /api/admin/log-accounting[/{service_id}]`: compares Fastly's per-bucket log-emission counter with ingested rows and reports a sustained-loss alert after 2 or more consecutive completed buckets at or above 5% deficit (daily completed-UTC-day model on Cloud) |
| Operations cards | `GET /api/admin/queries/summary`, `GET /api/admin/slow-queries/count`, `GET /api/admin/ingest/status` (High-Scale only) |
| Manual jobs | High-Scale (`POST /api/admin/`: `sync/{service_id}`, `full-sweep/{service_id}`, `gap-heal/{service_id}`, `ledger/sweep/{service_id}`, `rum/discovery/{service_id}`, `metadata-cleanup`) return HTTP `200` `SyncStartResponse` and stream live SSE progress via `GET /api/cron-runs/{run_id}/stream`. Cloud maps trigger/cleanup onto `POST /api/cron-runs/trigger` & `POST /api/admin/logs/sweep`. |
| Quarantine | `GET /api/admin/quarantine`, `/quarantine/summary`, `/quarantine/download/{item_id}`, `POST /api/admin/quarantine/purge` (`quarantine.py`) |
| Services | `GET /api/services`, `PATCH /api/services/{service_id}/credentials`, `POST /api/services/{service_id}/cron-settings`, `/api/provision/*` (validate, execute, teardown, ngwaf-workspaces, `PATCH .../ngwaf-workspace`) |
| Global settings | `GET`/`PATCH /api/admin/debug-settings`, `GET`/`PATCH /api/admin/usage-logging`, `GET /api/admin/pop-locations`, `POST /api/admin/pop-locations/refresh` |

Operational metadata is PostgreSQL 16 only on High-Scale ([ADR-22](../../adr/22-postgres-only-metadata.md); crons in [docs/cron](../../cron/README.md)), or Fastly KV + FOS Operational Parquet on Cloud ([docs/cloud/crons](../../cloud/crons/README.md)).

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | High-Scale source | Cloud source |
|---|---|---|---|---|
| Live Queries, Ingest Gap, Slow Queries and Ingest Ledger cards | `GET /api/admin/queries/summary`, `/api/admin/log-accounting?hours=24`, `/api/admin/slow-queries/count`, `/api/admin/ingest/status` (`AdminOverviewCards.tsx`) | Counters | `admin_queries.py`, `log_accounting.py`, `health.py` | Only the Ingest Gap card is rendered |
| Services table, System Health, Quarantine, Global settings | `GET /api/services`, `PATCH /api/services/{service_id}/credentials`, `GET /api/provision/ngwaf-workspaces`, `PATCH /api/provision/services/{service_id}/ngwaf-workspace`, `GET /api/admin/health-snapshot` (High-Scale) / `GET /api/sync-status` (Cloud), quarantine routes, `/api/admin/pop-locations`, `/api/admin/debug-settings`, `/api/admin/usage-logging` (`AdminServicesTable.tsx`, `SystemHealthCard.tsx`, `QuarantineSection.tsx`, `AdminGlobalSettings.tsx`) | Configuration and operational metadata | Postgres and the health handlers | Services and settings from Compute. Cloud does not serve `/api/admin/health-snapshot`; its health card reads `GET /api/sync-status` (`useSyncStatus`) |
| Bot Sources & rDNS | `GET /api/admin/bot-sources`, `POST /api/admin/bot-sources/{source_id}/refresh`, `POST /api/admin/rdns/enrich`, `GET /api/admin/rdns/export` (High-Scale); `POST`/`PATCH`/`DELETE /api/admin/bot-sources*` (Cloud) (`BotSourcesPanel` in `BotSourcesAndJobsPanels.tsx`) | Verified bot registries & rDNS state | `bot_sources.py` + rDNS cache | Compute KV Store (`compute/cloud/src/admin/bot_sources.rs`) |

## Tests

- Frontend: [`frontend/__tests__/app/admin-overview.test.tsx`](../../../frontend/__tests__/app/admin-overview.test.tsx)
- E2E: `Admin Overview & Ingest Operations Page Contract (/admin)` and the provision/teardown tests in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/routers/test_admin_ops_and_storage.py`](../../../tests/routers/test_admin_ops_and_storage.py), [`tests/routers/test_admin_system_and_streams.py`](../../../tests/routers/test_admin_system_and_streams.py), [`tests/routers/test_provision.py`](../../../tests/routers/test_provision.py)
