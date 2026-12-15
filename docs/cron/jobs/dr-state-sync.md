# Background Job Specification: `dr_state_sync_{service_id}`

> **Edition Availability:** **High-Scale only** (Kubernetes / active-standby multi-region or DR deployments). Cloud Serverless does not run `dr_state_sync`: Cloud stores control-plane state natively in Fastly KV Store and mirrors `{prefix}/meta/cloud_dr_state.json` to FOS on service-config, job-finalization, and view mutations.

---

## 1. Overview & Objectives
- **Job Identifier:** `dr_state_sync_{service_id}`
- **Category:** Disaster Recovery Snapshot Export
- **Purpose:** Exports a non-secret High-Scale control-plane snapshot to Fastly Object Storage at `meta/dr_state.json` (or `<prefix>/meta/dr_state.json`) for cold-start and disaster-recovery restore paths.
- **Implementation:** Scheduled in [`backend/cron/scheduler/runner.py`](../../../backend/cron/scheduler/runner.py), invoked via [`backend/cron/jobs/metadata.py`](../../../backend/cron/jobs/metadata.py) (`_run_dr_state_sync`), delegating to [`backend/core/metadata/state_sync.py`](../../../backend/core/metadata/state_sync.py).

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** Every `snapshot_interval_minutes` (default: 5 minutes), jitter `15s`.
- **Registration Gate:** Registered for every fully configured service while `_sync_jobs()` is active. `FLA_DEV_NO_CRONS=1` suppresses `_sync_jobs()` and therefore suppresses this job.
- **Executor Pool:** `maintenance` (`3` threads).
- **Jitter & Misfire Policy:** `max_instances=1`, `coalesce=True`, `misfire_grace_time=300s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **High-Scale** | APScheduler (`runner.py`) | Reads service config, views, alerts, scoring labels, and audit history; removes secret-bearing fields; writes `meta/dr_state.json` to FOS. | `max_instances=1`, `coalesce=True`; no `cron_runs` task lease. Gated by `FLA_DEV_NO_CRONS=1`. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active for configured services | None (internal daemon) | Snapshot object and scheduler/application logs. |
| **Analyst (Remote Share)** | N/A | Blocked (403 on all admin status routes) | No direct interaction. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. Resolves `snapshot_interval_minutes` from the service configuration and registers the interval job.
2. Calls `export_dr_state(service_id)`.
3. Builds a schema-versioned payload containing non-secret service configuration, views, alerts, scoring labels, and bounded audit history. `strip_secrets` recursively removes secret-looking keys.
4. Writes the payload to `meta/dr_state.json` (respecting the configured FOS prefix). Export is best-effort: failures are logged and retried at the next scheduled interval.

---

## 6. Verification Checklist
- 1. Verify `dr_state_sync_{service_id}` is registered for each fully configured service when `_sync_jobs()` is enabled.
- 2. Verify assignment to the `"maintenance"` executor pool with the resolved `snapshot_interval_minutes` and `jitter=15`.
- 3. Verify `FLA_DEV_NO_CRONS=1` suppresses registration alongside all other `_sync_jobs()`.
- 4. Verify the written key is `meta/dr_state.json` (or `<prefix>/meta/dr_state.json`) and the payload contains no secret-bearing keys.
