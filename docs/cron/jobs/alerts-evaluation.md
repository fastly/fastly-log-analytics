# Background Job Specification: `alerts_evaluation_{service_id}`

> **Edition Availability:** **High-Scale only.** `/alerts` and webhook alert evaluation are pruned/disabled in Cloud Serverless (`frontend/static-export-policy.json`, `capabilities.alerts: false`).

## 1. Overview & Objectives
- **Job Identifier:** `alerts_evaluation_{service_id}`
- **Category:** Alerting & Real-Time Anomaly Notification
- **Purpose:** Periodically evaluates user-configured alert threshold rules (error rates, bandwidth spikes, latency thresholds, 4xx/5xx ratios) against recent log windows in ClickHouse (`request_facts`) and dispatches webhook notifications (Slack, PagerDuty, generic webhooks).
- **Why It Runs:** Real-time visibility into edge anomalies requires proactive alerting. Without scheduled evaluation, anomalies are only discovered when a human actively loads a dashboard page.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** Runs every `cron_alerts.interval_seconds`, falling back to the service `log_period` (which defaults to 10s, `DEFAULT_LOG_PERIOD_SECONDS`); independent of `cron_sync.interval_seconds`.
- **Registration Gate (Important):** Gated on `cron_alerts.enabled` and `_service_has_alerts(service_id)`, which counts every alert row (`count_alerts`, enabled and disabled). The job is not registered when `cron_alerts.enabled` is false or the service has no alerts at all. A service whose alerts are all disabled still registers the job, and each tick writes a `skipped` "No alerts configured" row (`record_skip_row`).
- **Configurable Overrides:**
  - `provisioning.cron_alerts.enabled` (default: `true`).
  - `provisioning.cron_alerts.interval_seconds` (overrides default `log_period`).
- **Jitter & Misfire Policy:**
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=60s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler (Backend Pod) | Queries ClickHouse `request_facts` over the alert lookback window (e.g. last 5–15 min) and reads/updates alert state in PostgreSQL 16 (`alerts`). | Active request politeness gate (`should_defer_cron`) yields to interactive dashboard queries. Gated by `FLA_DEV_NO_CRONS=1`. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/alerts/{alert_id}/test` (webhook test) | Full alert CRUD and incident history. Dispatches webhook notifications to external channels. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Server-side alert daemon; notifications sent to configured webhooks. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Source & Politeness Check:**
   - Loads source via `get_source_for_service(service_id)`.
   - Checks `should_defer_cron("alerts", service_id)`. If active user queries are currently executing, defers until next interval to avoid contention.
2. **Alert Rule Fetch & Early Exit:**
   - Reads active alert configurations from PostgreSQL 16 table `alerts` via `backend.core.metadata` (per ADR-22).
   - Filters to `enabled_alerts = [a for a in alerts if a["enabled"]]`. If empty, logs `skipped` with summary "No alerts configured" and exits.
3. **Execution & Progress Initialization (`cron_run`):**
   - Wraps evaluation in `cron_run(service_id, "alerts", source=src, finalize_duration=True)` to acquire the per-service lease, track `cron_progress`, and guarantee duration finalization.
4. **ClickHouse Metrics Query:**
   - For each active alert, evaluates the alert rule against ClickHouse `request_facts`:
     - Checks the latest published event timestamp. If logs are older than 30 minutes, skips evaluation.
     - Constructs a parameterized ClickHouse query over the configured lookback window.
     - Evaluates threshold expression against the target metric.
   - If triggered: captures `(alert, webhook_url, payload, max_ts)` and emits progress event to `cron_progress`.
5. **Durable Timestamp Update:**
   - `update_last_triggered` writes all triggered alerts' timestamps to PostgreSQL before the first webhook goes out. A stalled webhook won't reset the quiet period. The admin-state export doesn't contain alert timestamps.
6. **Notification Dispatch:**
   - Posts legacy webhook payload if configured.
   - Posts to modern notification channels (Slack mrkdwn, PagerDuty Events API, generic HTTP webhooks) with timeouts.
   - Collects any webhook/channel transmission failures in `webhook_failures`.
7. **Status & Telemetry Recording:**
   - Status is recorded as `"warning"` if any alert triggered (`n_trig > 0`) or if any webhook failed to deliver (`webhook_failures`). Otherwise records `"success"`.
   - Emits done event to `cron_progress`.
   - Logs execution summary and counts in `cron_runs`.
   - In guaranteed `finally:` block, calls `end_progress(run_id)` and `finalize_cron_duration(src, run_id, start)`.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **ClickHouse Analytical Queries:** Every threshold query is instrumented via `query_registry` with latency attribution under category `"alerts"`.
  - **Webhook Dispatches:** Outbound HTTP calls use bounded timeouts (5s) and catch network errors to prevent crashing the evaluation loop.
  - **PostgreSQL 16 Operations:** Updates to `alerts` table execute through the pooled PostgreSQL connection (`backend.core.metadata.pg_pool`) per ADR-22.
- **Verification targets:**
  - Measure per-rule and overall evaluation latency in the target deployment; webhook timeouts and alert count can extend runtime.
- **Audit Checklist:**
  - Confirm lookback window leverages partition pruning.
  - Verify webhook failures do not block subsequent alert evaluations.
  - Verify timestamp persistence precedes webhook dispatch to eliminate notification storms on network timeouts.

---

## 7. Failure Modes & Recovery Runbooks
- **Active Dashboard Load:** Politeness gate defers evaluation to preserve UI interactivity.
- **Webhook Endpoint Timeout / 5xx:** Recorded in `webhook_failures`; cron run logged as `"warning"`; remaining alerts continue evaluation.
- **Corrupt Alert Query SQL:** Caught per-alert; logs error for individual alert while remaining alerts continue evaluation.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Test Alert Webhook:** `POST /api/alerts/{alert_id}/test`. On-demand evaluation: `POST /api/alerts/evaluate`; dry-run preview: `POST /api/alerts/preview`.
- **List Service Alerts:** `GET /api/alerts/{service_id}`.

---

## 9. Verification Checklist
- 1. Active request politeness deferral.
- 2. Warning status on triggered alerts.
- 3. Warning status on webhook dispatch failures.
- 4. Live progress events to `cron_progress`.
- 5. Dynamic rescheduling on `cron_alerts.interval_seconds` change.
- 6. Job disabled when `cron_alerts.enabled = False`.
- 7. Unregistered when 0 alerts configured.
