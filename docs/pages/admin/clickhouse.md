# ClickHouse Admin (`/admin/clickhouse`)

> **Edition Availability:** **High-Scale only.** Cloud Serverless excludes this page from its static build (`frontend/static-export-policy.json`). The route is in `CLOUD_PRUNED_ADMIN_HREFS` (`frontend/lib/generated/routes.generated.ts`), so `AppLayout.tsx` redirects it to `/admin`. Cloud Serverless runs no ClickHouse database and queries FOS Parquet directly in browser DuckDB-WASM.

Status, batch publication vitals, and bounded replay controls for ClickHouse and the FOS Archive. Linked on the High-Scale `/admin` overview header (`AdminOverviewCards.tsx`, not the sidebar). See [ADR-21](../../adr/21-high-scale-serving-architecture.md) for the serving and recovery architecture.

Source: [`frontend/app/admin/clickhouse/`](../../../frontend/app/admin/clickhouse/) (`page.tsx`, `loading.tsx`, `_sections/ClickHouseAdminClient.tsx`, `ClickHouseVitalsAndGeneration.tsx`, `ClickHouseReplayControlPanel.tsx`).

## URL parameters

`service` or `service_id` (optional; falls back to the active service or first service in store).

## UI

- Toolbar with the service, a health badge and Refresh.
- Cluster & Publication Vitals: engine enabled state, schema version, publication counts (`pending`, `claimed`, `failed`, `published`), oldest pending age, last published time, and expired dataset count.
- Active generation card: generation, dataset ID, coverage window, expiry, whether the target matches, coverage age.
- Bounded Artifact Replay Control Panel: choose Dataset Rebuild (`dataset_id`) or Generation Resume (`generation`), set the artifact limit, and keep Dry Run Preview checked or uncheck it to run for real.
- `ClickHouseVitalsAndGeneration.tsx` renders an `unavailable` banner when `status.health === 'unavailable'`; HTTP 503 responses from `/api/admin/clickhouse/status` are thrown by `unwrapClient` and shown in the query error alert (`admin-clickhouse-query-error`).

## Roles

Admin only (`require_admin`; `/api/admin/` is analyst-blocked).

## Backend

Routes in [`backend/routers/admin/clickhouse.py`](../../../backend/routers/admin/clickhouse.py); models `ClickHouseStatusResponse`, `ClickHouseReplayRequest`, `ClickHouseReplayResponse` in [`backend/models/admin/high_scale.py`](../../../backend/models/admin/high_scale.py); ClickHouse client and manifest code in [`backend/core/clickhouse/`](../../../backend/core/clickhouse/).

- `GET /api/admin/clickhouse/status?service_id=...` (`ClickHouseStatusResponse`): `enabled`, `health` (`ok`, `disabled`, `unavailable`), `schema_version`, `publication_counts`, `oldest_pending_age_seconds`, `last_published_at`, `active_generation`, `expired_dataset_count`. Without a configured ClickHouse client it returns 200 with `enabled: false, health: "disabled"`; missing service config, connection failure, or schema-version mismatch returns `503` (`load_service_config_or_503` / `health: "unavailable"`). Missing `service_id` is 400.
- `POST /api/admin/clickhouse/replay` (`ClickHouseReplayRequest`, `extra="forbid"`): `service_id`, exactly one of `dataset_id` or `generation`, `dry_run` (default true), `limit` (default 100). Over 100 artifacts is `422 invalid_replay_limit`; a missing or doubled reference is 422; a disabled engine is `409 clickhouse_disabled`; an unknown reference is `404 replay_not_found`; an expired, incompatible or over-cap reference is `409 replay_ineligible`; execution failure is a sanitized `503 replay_unavailable`. A dry run only validates retained metadata references (no FOS access, no audit rows, no manifest changes) and returns `planned_artifacts`. A real run loads sealed artifacts from FOS and publishes them, and records `requested`, `completed` or `failed` events in `audit_logs`. Responses never include artifact URLs or credentials.

The HTTP cap is 100 artifacts per request **and per dataset** (activation verifies the whole dataset) and the work is synchronous; larger datasets use the CLI (`python -m scripts.clickhouse_replay`). Key invariants:
- Use real psycopg pool transactions, not a wrapper whose `commit()` is a no-op.
- All reads on the fact tables require `FINAL`; only complete, content-verified generations activate (rebuilds allocate a new generation and load every artifact).
- Disabled/unavailable measurements are `null`, not zero; an expired active generation stays visible with `expired=true`.
- Replay requires a `read_write` service and uses only `FosArtifacts.load`, never export.
- Metrics: query IDs belong in logs, never metric labels; unknown lag/disk is not zero; enabled callbacks share a bounded authenticated disk probe and never run full generation readiness; replay CLI commands force-flush telemetry before exit.

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | Source (High-Scale only) |
|---|---|---|---|
| Cluster & Publication Vitals, Active Generation | `GET /api/admin/clickhouse/status?service_id=...` (`ClickHouseAdminClient.tsx`) | Cluster status and publication manifests | `backend/routers/admin/clickhouse.py`: Postgres manifests plus ClickHouse health |
| Bounded Artifact Replay Control Panel | `POST /api/admin/clickhouse/replay` (`ClickHouseAdminClient.tsx`) | Bounded replay dry-run or execution | `backend/routers/admin/clickhouse.py` |

## Tests

- E2E: `Page Spec: /admin/clickhouse (Admin ClickHouse Replay & Cluster Operations)` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/core/test_clickhouse.py`](../../../tests/core/test_clickhouse.py), [`tests/routers/test_admin_system_and_streams.py`](../../../tests/routers/test_admin_system_and_streams.py)
