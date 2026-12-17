# RUM Configuration (`/admin/rum`)

Admin page for a service's Real User Monitoring setup: enablement, collector settings, the pinned Faro Web SDK version and VCL drift. The analytics themselves are on [`/rum`](../rum.md).

Source: [`frontend/app/admin/rum/page.tsx`](../../../frontend/app/admin/rum/page.tsx) (a thin page with a Back to Admin link that renders `RumStatusPanel` from [`frontend/app/rum/_sections/RumStatusSection.tsx`](../../../frontend/app/rum/_sections/RumStatusSection.tsx)); dialogs in [`frontend/components/Rum/`](../../../frontend/components/Rum/) (`RumSettingsDialog.tsx`, `RumLifecycleDialogs.tsx`).

## URL parameters

`service` (optional; falls back to the active service in store or the first service from `GET /api/services`).

## UI

- Status card: enabled state and enable time, a VCL drift warning (`vcl_drift`) with a one-click **Re-apply** action when the deployed VCL no longer matches the expected one, refresh.
- Enable RUM and Disable RUM dialogs that stream provisioning progress. Enabling RUM in either edition automatically claims the `rid` request-log field (if not already enabled) so per-request Client TTLB measurements can be joined back to edge request logs; disabling RUM releases `rid` only if RUM claimed it and no other enabled feature requires it. Reconcile also scopes `Timing-Allow-Origin` to the Fastly service's own hostnames (capped at 20 `https://` origins), emits `Server-Timing: rid;desc=<x-req-id>` in `vcl_deliver`, and when edge session scoring is active emits `Set-Cookie: rum_cid=<x-edge-score:sid>` at `vcl_deliver` priority 101 so RUM sessions correlate with `edge_sid`.
- Settings & Faro SDK selection: `RumStatusSection` shows the Faro SDK version badge alongside `"RUM Settings"`, opening `RumSettingsDialog` with 5 capture toggles (`capture_vitals`, `capture_performance`, `capture_errors`, `capture_events`, `capture_resources`), 3 sampling rates (`sample_rate` and `error_sample_rate`, default `1.0`; `resource_sample_rate`, default `0.1`), **RUM Log Period** (`log_period`), **RUM Retention** (`retention_days`), `selected_version` (updating `faro_version`), and a custom VCL condition. (High-Scale fetches available stable `@grafana/faro-web-sdk` versions from npm with SRI/shasum verification and also exposes `POST .../rum/upgrade` directly; Cloud Serverless selects among the self-hosted vendored Faro SDK bundles compiled into Compute — `2.17.0` default, `2.13.0` and `2.10.0` selectable, SHA-256 verified.)

### Cloud runtime

Cloud uses the same enable, disable, settings and SDK upgrade dialogs, bridged to its native, generation-checked
`POST /api/admin/services/{id}/reconcile` job with the updated RUM configuration.
Progress comes from `/api/admin/jobs/{id}/step`; a failed job remains a failure, and settings are not
reported as saved until the job completes. Existing endpoint names, log periods and sampling settings are preserved.

Cloud disable preserves retained RUM data. The High-Scale log-file and bucket-deletion switches are not
shown in Cloud, and Cloud rejects requests that ask this action to delete either.

## Roles

Admin only. Enable, disable, settings, versions and upgrade are `require_admin` and are also blocked for analysts by `_ANALYST_BLOCKED_RUM_SUFFIXES` (`403 admin_only`). Analysts may call `GET /api/services/{id}/rum/status`, which returns only `{enabled, enabled_at}`.

## Backend

Routes in [`backend/routers/rum/provisioning.py`](../../../backend/routers/rum/provisioning.py), prefix `/api/services`; models in [`backend/models/analytics/rum.py`](../../../backend/models/analytics/rum.py) and [`backend/models/common/provision.py`](../../../backend/models/common/provision.py).

- `GET /api/services/{service_id}/rum/status` (`RumStatusResponse`): `enabled`, `enabled_at`, `deployed_vcl_sha`, `current_vcl_sha`, `vcl_drift`, `capture_*` (all 5 flags), `sample_rate`, `error_sample_rate`, `resource_sample_rate`, `custom_condition`, `supports_storage_purge` (`false` on Cloud).
- `POST .../rum/enable` and `POST .../rum/disable` (SSE on High-Scale; Cloud bridges to generation-checked `POST /api/admin/services/{id}/reconcile`): provision or tear down Fastly VCL snippets and the self-hosted Faro bundle in FOS.
- `POST .../rum/settings` (`RumSettingsUpdateRequest`): accepts the 5 `capture_*` booleans, 3 sample rates (`0.01..1.0`), `custom_condition`, `token` and optional `faro_version`, `log_period` (1–3,600 seconds on High-Scale; minimum 60 seconds when RUM is enabled on Cloud) and `retention_days` (0–3,650 days). Updates config and reconciles VCL/bundle (`skipped` when unchanged on High-Scale; Cloud waits for job completion).
- `GET .../rum/versions` (`RumVersionsResponse`: `available`, `current`, `latest`, `update_available`) and `POST .../rum/upgrade` (SSE, `version`, `token`): pin a different Faro SDK version; unknown versions are `400 unknown_faro_version`.

**Ingest & Storage:** High-Scale drives RUM ingest via `rum_discovery` + stateless worker (`backend/high_scale/`) into ClickHouse (`rum_vitals_facts`, `rum_error_facts`) with `ledger_rum_sweep` recovery ([docs/cron](../../cron/README.md)); Cloud Serverless converts `raw/rum/` via Compute `/_tick` [`rum_ingest`](../../cloud/crons/rum-ingest.md) (`client_vitals`, `client_errors` Parquet + `rum_summary_bundle`) read locally in DuckDB-WASM ([rum.md](../rum.md)).

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | High-Scale source | Cloud source |
|---|---|---|---|---|
| Service selector fallback | `GET /api/services` (`RumStatusSection.tsx`) | Service list & names | `backend/routers/services/` | Compute `/api/services` |
| RUM status panel, settings, enable, disable, upgrade | `GET /api/services/{id}/rum/status` (polled every 30 s), `GET .../rum/versions` (`RumFaroVersionCard`), `POST .../rum/settings`, `enable`, `disable`, `upgrade` (`RumStatusSection.tsx`, `RumSettingsDialog.tsx`, `RumLifecycleDialogs.tsx`) | Configuration | `backend/routers/rum/provisioning.py` | Compute reconcile job (`POST /api/admin/services/{id}/reconcile`) and `/api/rum/versions`, bridged by `adapter.ts` / `rum.ts` |

## Tests

- E2E: `/admin/rum — Admin RUM Ingestion & Configuration Contract` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/routers/test_provision.py`](../../../tests/routers/test_provision.py), [`tests/routers/test_rum_provisioning.py`](../../../tests/routers/test_rum_provisioning.py), [`tests/cron/test_rum_sync.py`](../../../tests/cron/test_rum_sync.py)
