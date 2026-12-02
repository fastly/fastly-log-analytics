# Task Queue (`/admin/queue`)

> **Edition Availability:** **High-Scale only.** Pruned from Cloud Serverless (`frontend/static-export-policy.json`, `CLOUD_PRUNED_ADMIN_HREFS`, `AppLayout.tsx` redirect to `/admin`). Cloud Serverless uses Fastly Compute Edge Clock (`/_tick`), `/api/cron-runs` on `/logs`, and container quarantine on `/admin` instead of APScheduler or PostgreSQL `high_scale_source_objects`.

Operational view of background work: ingest ledger state and the in-process scheduler.

Source: [`frontend/app/admin/queue/`](../../../frontend/app/admin/queue/) (`page.tsx`, `_sections/QueueOverviewPanels.tsx`, `QueueWorkerAndSchedulePanels.tsx`, `QueueLedgerInspector.tsx`).

## UI

- Header: Back to Admin and a Refresh action that refetches status and the ledger inspector. Live updates arrive on the `ingest-status` channel of the multiplexed admin stream (`GET /api/admin/events/stream`), falling back to 5-second polling if SSE is disconnected.
- In-Process Schedules: the APScheduler jobs registered in the backend. (`QueueClient` in `AdminQueueClient.tsx` renders `IngestLedgerSection` and `InProcessSchedulesSection`; it does **not** mount `QuarantineSection` or render an active-runs table.)
- Ingest Ledger Status: counts per state summed across services, clickable status cards and filter presets (`Needs Attention`, `Dead Letter`, `Quarantined`, `All Recent`), and `Retry` / `Dismiss` (`Retry All` / `Dismiss All`) bulk actions.

## Roles

Admin only (`/api/admin/` is analyst-blocked and every route here uses `require_admin`). The routes also work before any service exists.

## Backend

Routes in [`backend/routers/admin/health.py`](../../../backend/routers/admin/health.py); models in [`backend/models/admin/high_scale.py`](../../../backend/models/admin/high_scale.py).

- `GET /api/admin/ingest/status` (`IngestStatusResponse`): `ledger` (status to count), `inprocess_schedules`, `inprocess_active_runs` (not displayed by UI). Ingestion runs in stateless High-Scale workers (`python -m backend.high_scale.worker`).
- `GET /api/admin/ingest/ledger` (`status`: `problem` default, `all`, `dead_letter`, `quarantined`, `discovered`, `claimed`, `committed`; optional `service_id`; `limit` 1 to 500; `offset`).
- `POST /api/admin/ingest/ledger/retry` and `POST /api/admin/ingest/ledger/purge` (`IngestLedgerActionRequest`).

Control-plane state comes from PostgreSQL `high_scale_source_objects` ([ADR-16](../../adr/16-ingest-ledger.md)), scoped per service. See [docs/cron](../../cron/README.md) for the sweep jobs.

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | Source (High-Scale only) |
|---|---|---|---|
| Status counters and schedules | `GET /api/admin/ingest/status`, polled every 5 s unless the SSE stream is open (`AdminQueueClient.tsx`) | Counts per ingest state | `health.py`, cached 5 s |
| Ledger inspector | `GET /api/admin/ingest/ledger` (limit 50), loaded only when problems exist or a non-default filter is chosen | Ledger rows | Postgres `high_scale_source_objects` |
| Retry and purge | `POST /api/admin/ingest/ledger/retry`, `POST /api/admin/ingest/ledger/purge` (`AdminQueueClient.tsx`) | Actions | Same |

## Tests

- E2E: `Admin Task Queue & Ingest Ledger Page Contract (/admin/queue)` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/routers/test_admin_system_and_streams.py`](../../../tests/routers/test_admin_system_and_streams.py)
