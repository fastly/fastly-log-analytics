# Background Job Specification: `rum_discovery_{service_id}`

> **Edition Availability:** **High-Scale** (`APScheduler` + `high_scale_source_objects` + `HighScaleWorker`). In **Cloud Serverless**, RUM ingestion runs via [`rum_ingest`](../../cloud/crons/rum-ingest.md) in the `/_tick` coordinator (immediately converting available immutable `raw/rum/` objects with `rum_grace_s = 12` and zero `settle_s` holdback).

---

## 1. Overview & Objectives
- **Job Identifier:** `rum_discovery_{service_id}`
- **Category:** RUM Discovery & Faro Bundle Reconciliation
- **Purpose:** Periodically lists one bounded page for each of the trailing five `raw/rum/` minute prefixes, records unseen keys in PostgreSQL `high_scale_source_objects` under the `rum_vitals` source domain, and reconciles the Faro client script bundle. Workers decode shared source objects into both `rum_vitals` and `rum_errors` outputs.
- **Why It Runs:** Client-side Core Web Vitals and JS error beacons are streamed to `raw/rum/`. Discovery decouples S3 LIST operations from worker-tier batch decoding and archiving, allowing RUM ingestion to scale seamlessly alongside request ingestion.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** `_resolve_rum_sync_interval` (`backend/cron/scheduler/lifecycle.py`): `max(5, rum.sync_interval_seconds)` when configured; else the RUM log period (`rum.log_period`, falling back to top-level `rum_log_period`) as `max(5, period // 2)` when it is 60s or more and `max(5, period)` below 60s; else the request `log_discovery` interval (min 5s).
- **Registration Gate:** Registered when `rum.enabled == true`.
- **Jitter & Misfire Policy:**
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=60s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler + Stateless Ingest Worker | Discovers FOS `raw/rum/` keys across five trailing minute prefixes, writes to PostgreSQL `high_scale_source_objects`, and lets workers publish verified batches to FOS Archive Parquet and ClickHouse (`rum_vitals_facts`, `rum_error_facts`). | PostgreSQL row-level locks & fenced claims on `high_scale_source_objects`. Gated by `FLA_DEV_NO_CRONS=1`. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/rum/discovery/{service_id}` | RUM queue and status metrics in Admin UI. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Server-side background daemon. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Prerequisite Checks:**
   - Checks `dev_mode_no_crons()`; skips if `FLA_DEV_NO_CRONS=1`.
   - Confirms active RUM configuration (`rum_enabled`) and a configured FOS source.
2. **Progress Lifecycle Start (`cron_run(..., finalize_running_backstop=True)`):**
   - Runs inside `cron_run(src, "rum_discovery", finalize_running_backstop=True)` (without `finalize_duration=True`) so active progress cleans up and any incomplete run row is finalized on exit.
3. **Faro Bundle Integrity & Upstream Drift Reconcile:**
   - Calls `_reconcile_faro_bundle(service_id, run_id)` (defined in [`backend/cron/jobs/rum_sync.py`](../../../backend/cron/jobs/rum_sync.py)).
   - If Faro reconciliation fails or reports an issue, tracks `faro_ok = False` and continues discovery.
4. **FOS LIST Call & Control-Plane Enqueue:**
   - Lists one page (up to 500 objects) for each trailing-minute prefix from `rum_minute_list_prefix`; this is not a four-hour `StartAfter` scan.
   - Inserts unseen keys into PostgreSQL `high_scale_source_objects` with `domain='rum_vitals'` and `status='discovered'`.
   - Stateless workers (`backend/high_scale/`) claim discovered RUM objects, decode both `rum_vitals` and `rum_errors` domains from shared objects (Trap #48), archive to FOS Parquet, and publish to ClickHouse.
5. **Telemetry & Finalization:**
   - Records `files_downloaded=discovered`, Faro warnings in `summary` / `error_message` if `not faro_ok`, and exits cleanly via `cron_run`.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **FOS S3 Calls:** LIST operations are attributed to the PostgreSQL `usage_log` table under `cron.rum_discovery`.
  - **PostgreSQL DML:** Ledger and originating-run outcome updates use the shared instrumented Postgres metadata connection.
- **Verification targets:**
  - Measure LIST and PostgreSQL insert latency in the target deployment; no fixed runtime is enforced.
- **Audit Checklist:**
  - Verify PostgreSQL index on `(service_id, domain, status)` is utilized.

---

## 7. Failure Modes & Recovery Runbooks
- **Worker Crash:** Orphaned claimed items are re-claimed by the next worker lease claim once `lease_until` passes; `ledger_rum_sweep_{service_id}` only counts expired claims (read-only) and surfaces them in its summary.
- **Faro Upstream Outage:** Discovery continues uninterrupted; run records status `"warning"`.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Trigger RUM Discovery:** `POST /api/admin/rum/discovery/{service_id}`.
- **Inspect Ledger Status:** `GET /api/admin/ingest/ledger?service_id={service_id}&status=all`.

---

## 9. Verification Checklist
- 1. Confirm RUM discovery across 5-minute sliding window with `status='success'`.
- 2. Confirm Faro bundle reconcile failure records `status='warning'` without halting beacon discovery.
- 3. Confirm clean progress lifecycle (`start_progress`, `end_progress`) and `finalize_cron_run_if_running`.
