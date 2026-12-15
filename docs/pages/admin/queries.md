# Live Query Monitor (`/admin/queries`)

> **Edition Availability:** **High-Scale only.** Pruned from Cloud Serverless (`frontend/static-export-policy.json`, `CLOUD_PRUNED_ADMIN_HREFS`, `AppLayout.tsx` redirect to `/admin`). Cloud queries execute client-side in browser DuckDB-WASM rather than server-side ClickHouse/PostgreSQL.

Real-time view of executing and recently completed queries across ClickHouse and PostgreSQL, with caller attribution (analyst, admin, cron, system) and a persisted slow-query history.

Source: [`frontend/app/admin/queries/`](../../../frontend/app/admin/queries/) (`_sections/QueryMonitorClient.tsx`, `QueryMonitorComponents.tsx`, `QueryMonitorSections.tsx`, `QueryMonitorDialogs.tsx`, `useQueryMonitorState.ts`).

## URL parameters

All are optional and cleared when at their default: `q` (text filter), `kind` (`all`, `analyst`, `admin`, `cron`, `system`), `view` (`all`, `live`, `past`), `slow` (slow-query threshold in ms), `db` (`all`, `ClickHouse`, `Postgres`), `nogroup` (`nogroup=1` when grouping disabled). The Admin overview's slow-queries card links here with `?view=past&slow=1000`.

## UI

- Active queries with live durations, attribution, caller, `View` (`All`/`Live only`/`Past only`), `DB` (`All DBs`/`ClickHouse`/`Postgres`), and `Cancel` confirmation modal (`cron`/`system` actions).
- Recently completed queries (briefly kept as faded rows) and a Notable Slow Queries panel with history buttons (`Recent`, `1 h`, `6 h`, `12 h`, `24 h`, `7 d`), threshold chips (`100 ms`, `500 ms` default, `1 s`, `2 s`, `5 s`), and a `"Copy queries"` clipboard button.
- Row click opens a SQL detail dialog (full SQL via `GET /api/admin/queries/{qid}`, copy to clipboard).
- Polling can be paused/resumed (`.`), `/` focuses search, and a keyboard-shortcuts dialog is available; polling pauses while the tab is hidden.

## Roles

Admin only (`require_admin` on every route; `/api/admin/` is analyst-blocked).

## Backend

Routes in [`backend/routers/admin/admin_queries.py`](../../../backend/routers/admin/admin_queries.py); the registry is [`backend/core/request_telemetry/query_registry.py`](../../../backend/core/request_telemetry/query_registry.py).

- `GET /api/admin/queries` (`SnapshotResponse`): active queries plus completed entries (`since_seq`, `include_completed`, `cold_limit`).
- `GET /api/admin/queries/summary`: counts for badges (active by engine, slow count, latest id).
- `GET /api/admin/queries/{qid}`: one query with its full SQL.
- `POST /api/admin/queries/{qid}/cancel` (`CancelResponse`): cancellation endpoint; rate limited per admin (429 `cancel_rate_limit_exceeded`).
- `GET /api/admin/slow-queries` (`since_hours`, `threshold_ms`, `kind`, `db_type`, `sort`, `limit`) and `GET /api/admin/slow-queries/count`: persisted history from the PostgreSQL `slow_queries` table.
- `GET /api/admin/app-config/query-monitor`: returns `{enabled: bool}` (stays reachable when `QUERY_MONITOR_ENABLED=0`, returning `{enabled: false}` to render a disabled banner rather than 404).

All query/slow-query data endpoints return 404 when `QUERY_MONITOR_ENABLED=0` (except `/app-config/query-monitor` which returns `{enabled: false}`); `QUERY_REGISTRY_DISABLED=1` bypasses the registry hot path entirely. The registry hooks the PostgreSQL cursor wrapper and the ClickHouse client.

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | Source (High-Scale only) |
|---|---|---|---|
| Query monitor config | `GET /api/admin/app-config/query-monitor` (`QueryMonitorClient.tsx`, `staleTime: 60_000`) | Feature enablement flag | `admin_queries.py` |
| Live query table | `GET /api/admin/queries`, polled every 300 ms while queries are active and every 1,500 ms otherwise (`QueryMonitorClient.tsx`) | Query registry rows | In-memory registry (`admin_queries.py`), latest 500 completed |
| Query detail dialog | `GET /api/admin/queries/{qid}` (`QueryMonitorDialogs.tsx`), refetched every 2 s while inspecting a live row | One query | Same |
| Slow queries | `GET /api/admin/slow-queries` (`QueryMonitorClient.tsx`, when history mode is `1 h`–`7 d`; `Recent` filters the in-memory buffer) | Slow query rows | Postgres `slow_queries` |
| Cancel | `POST /api/admin/queries/{qid}/cancel` (`QueryMonitorClient.tsx`) | Action | `query_registry.cancel_query` (interrupts ClickHouse or Postgres connection) |

## Tests

- E2E: `Admin Live Query Monitor Page Contract (/admin/queries)` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/routers/test_admin_ops_and_storage.py`](../../../tests/routers/test_admin_ops_and_storage.py), [`tests/core/test_metrics_and_telemetry.py`](../../../tests/core/test_metrics_and_telemetry.py)
