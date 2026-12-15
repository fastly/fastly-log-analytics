# Alerts (`/alerts`)

> **Edition Availability:** **High-Scale only.** `/alerts` is pruned from the Cloud Serverless static build (`frontend/static-export-policy.json`), omitted/redirected in Cloud navigation (`CLOUD_PRUNED_NAV_HREFS`), and reported as `capabilities.alerts: false` by Compute (`compute/cloud/src/shell.rs`). Alerts rely on PostgreSQL `alerts`, ClickHouse `request_facts`, and APScheduler `alerts_evaluation_*`.

Admin page for threshold and anomaly alert rules over a service's request logs, with state tracking and Slack, PagerDuty and webhook notifications.

Source: [`frontend/app/alerts/`](../../frontend/app/alerts/): `page.tsx` is a server wrapper (`force-dynamic`) that prefetches the alert list; `_sections/AlertsClient.tsx`, `AlertsList.tsx`, `CreateAlertForm.tsx`, `CreateAlertFormFields.tsx`, `AlertPreview.tsx`.

## URL parameters

`service` (target service for the SSR seed) and `status` (`all` default, `alerting`, `ok`, `muted`).

## Roles

Admin only. `/api/alerts` is in the analyst blocklist (`_ANALYST_BLOCKED_PREFIXES` in [`backend/utils/remote_access.py`](../../backend/utils/remote_access.py)), `AppLayout` redirects analysts away from `/alerts`, and the mutating handlers additionally reject analyst sessions with `403 admin_only`.

## UI

- KPI cards: Total Rules, Alerting, Healthy (OK), Muted. Breach counts and row state badges (`Alerting`, `OK`, `Muted` in the `Last Triggered` column) track `enabled` + `is_alerting` (current breach state, separate from `last_triggered_at` notification history).
- Configured Alerts card with a status filter (`all`, alerting, ok, muted), per-rule enable/mute toggle, Test, Edit and Delete actions, and an empty state. Header actions: `Last Checked` badge (from `evaluated_at`, or "Not yet evaluated"), Evaluate Rules, Refresh Now and Create Alert.
- Rule editor: name, alert type (`standard` or `slo_burn`; selecting `slo_burn` sets `alert_type = 'slo_burn'`, `category = 'reliability'`, `metric = '5xx_rate'`, `evaluation_type = 'absolute'`, and `evaluation_scope = 'all'`), category (`reliability`, `performance`, `traffic`, `caching`), metric, scope (`all`, `edge`, `origin`), evaluation type (`absolute`, `relative_increase`, `relative_decrease`, `anomaly_zscore`), operator (`>`, `<`, `>=`, `<=`), threshold, window and comparison period (minutes), status codes for the specific-status metrics, z-score threshold and baseline days, SLO objective (`slo_objective`) and minimum request floor (`slo_min_requests`) for SLO Burn Rate Alerts, and notification channels (Slack, PagerDuty, webhook). A live preview chart (`/api/alerts/preview`) helps tune the threshold.
- Metrics (UI selector, `METRICS_BY_CATEGORY`): `requests`, `5xx`, `5xx_rate`, `4xx`, `4xx_rate`, `specific_status`, `specific_status_rate`, `p95_latency`, `hit_rate`, `bandwidth`, `ttfb` (`slo_burn` is chosen via the `Alert Type` selector, which sends `metric = '5xx_rate'`; backend schema in `alerts.py` also accepts `req_size`, `latency_p95`, and `throughput`).

## Backend

Routes in [`backend/routers/alerts.py`](../../backend/routers/alerts.py) (prefix `/api/alerts`); models `Alert`, `AlertChannel` in [`backend/models/common/bootstrap_alerts.py`](../../backend/models/common/bootstrap_alerts.py).

- `GET /api/alerts/` (all alerts, `limit` up to 2000, `status` filter `all|alerting|ok|muted` over `enabled` and `is_alerting`) and `GET /api/alerts/{service_id}`. Each `Alert` row carries `is_alerting` (`bool`, current breach state) and `last_evaluated_at` (`str | None`); `AlertListResponse` sets `evaluated_at` to `max(last_evaluated_at)` across returned alerts.
- `POST /api/alerts/` create; `PUT /api/alerts/{alert_id}` update; `PATCH /api/alerts/{alert_id}/enabled`; `DELETE /api/alerts/{alert_id}`.
- `POST /api/alerts/evaluate`: evaluate a service's enabled rules now. `POST /api/alerts/preview`: historical series for a candidate rule.
- `POST /api/alerts/{alert_id}/test` and `POST /api/alerts/{service_id}/{alert_id}/test`: send (or dry-run) a test notification.

`validate_webhook_url` (`backend/utils/webhook_url.py`) applies on create, update, and `_run_test_alert_webhook` test dispatches for the webhook URL and every channel URL: only `http`/`https` with a hostname; loopback, link-local, private, multicast, reserved and unspecified IPs and metadata/internal hostnames (`.internal`, `.local`, ...) are rejected with `400 invalid_webhook_url`.

Alerts are stored in the PostgreSQL `alerts` table ([`backend/core/metadata/alerts_db.py`](../../backend/core/metadata/alerts_db.py)) and are per instance (not synced in `admin_state.json`). Continuous evaluation is the `alerts_evaluation_{service_id}` cron ([spec](../cron/jobs/alerts-evaluation.md)).

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | Source (High-Scale only) |
|---|---|---|---|
| Rule list, KPI cards, status filter | `GET /api/alerts/{service_id}` or `GET /api/alerts/` (`AlertsClient.tsx`); refetched every log period and on window focus | Rule rows | Postgres `alerts` |
| Log period & field settings | `GET /api/services/{service_id}/logging-settings` (`AlertsClient.tsx`), deferred until the create/edit modal opens | `period` (sets list polling interval) and active log fields | Fastly logging config / Postgres |
| Evaluate Rules (header action and cron) | `POST /api/alerts/evaluate` | Each rule's metric over its window against its threshold, baseline or z-score | `request_facts`; SLO rules read `slo_burn_5m` and `slo_burn_hourly` |
| Create / edit preview chart | `POST /api/alerts/preview` (`CreateAlertForm.tsx`) | Historical series for the candidate rule | `request_facts`; SLO rules read `slo_burn_5m`. Cached 300 s |

## Tests

- Frontend: [`frontend/__tests__/app/alerts.test.tsx`](../../frontend/__tests__/app/alerts.test.tsx)
- E2E: `Alerts & Notifications Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts) (list, status filter, rule lifecycle, SSRF rejection)
