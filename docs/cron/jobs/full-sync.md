# Background Job Specification: `full_sync_{service_id}`

> **Edition Availability:** **High-Scale only.** Cloud Serverless advances strictly along a forward KV watermark (`request_ingest` / `rum_ingest`) and supports explicit time-window backfills (`POST /api/admin/ingest-logs` with `start_time`/`end_time`), with no scheduled deep S3 LIST `full_sync` cron.

## 1. Overview & Objectives
- **Job Identifier:** `full_sync_{service_id}`
- **Category:** Full Cloud Bucket Sweep & Gap Reconciliation
- **Purpose:** Performs a bounded, paginated LIST from the start of the FOS `raw/request/` prefix to discover and enqueue unrecorded keys into PostgreSQL (`high_scale_source_objects`) for asynchronous worker ingestion.
- **Why It Runs:** Real-time discovery only inspects recent minute prefixes. Repeated scheduled sweeps provide a broader catch-net for late or previously missed objects, subject to the configured file and duration budgets.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Cron trigger (`cron`)
- **Default Schedule:** Every 6 hours at :30 (03:30, 09:30, 15:30, 21:30 UTC).
- **Timing Rationale:** 4x daily execution provides rapid recovery of late-arriving logs without waiting 24 hours. The 03:30 run sits after `metadata_cleanup` (03:15 UTC).
- **Configurable Overrides:**
  - `provisioning.cron_full_sweep.enabled` (default: true).
  - `provisioning.cron_full_sweep.cron_hours` (default: `"3,9,15,21"`).
  - `provisioning.cron_full_sweep.cron_minute` (default: `30`).
  - `provisioning.cron_full_sweep.max_files` (override default dynamic file budget).
  - `provisioning.cron_full_sweep.max_seconds` (override default dynamic duration budget).
- **Jitter & Misfire Policy:**
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=3600s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler + Stateless Ingest Workers | Full S3 LIST via `discover_prefix`, bulk inserts unrecorded keys into PostgreSQL control-plane ledger, and processes batches via the stateless worker into FOS Archive Parquet and ClickHouse. | Distributed PostgreSQL row locks. Active-request deferral (`should_defer_cron("full_sync", service_id)`). Gated by `FLA_DEV_NO_CRONS=1`. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/full-sweep/{service_id}` | Complete audit log in Admin UI. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Reads server-side ingested state; no cron interaction. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Pre-Flight & Politeness Gate (Before Lease):**
   - Evaluates `_refuse_if_dev_no_crons("full_sync", service_id)` (`FLA_DEV_NO_CRONS=1` aborts before taking the lease) and `should_defer_cron("full_sync", service_id)` (defers when active UI queries are running, bypassed when `force=True`).
   - Enters `cron_run(src, "full_sync")` to acquire the per-service `full_sync` lease and start progress.
2. **Fixed Default & Configured Budgeting:**
   - Reads optional `provisioning.cron_full_sweep.max_files` (default `20,000`) and `max_seconds` (default `900s`); `gap_heal` severity bands may pass larger explicit overrides.
3. **Bounded FOS LIST & Control-Plane Diff:**
   - `discover_prefix(service_id, max_files=..., max_seconds=...)` pages forward from the beginning of `raw/request/` until the prefix is exhausted or either budget is reached, and inserts unseen keys into PostgreSQL `high_scale_source_objects` as `status='discovered'`.
   - `full_sync` only discovers keys; stateless workers (`python -m backend.high_scale.worker`) claim, decode, quarantine corrupt lines/containers, archive to FOS Parquet, and publish batches asynchronously.
4. **Telemetry, Timing & Progress Reporting:**
   - Emits real-time SSE progress events to `cron_progress`.
   - Records `files_downloaded=discovered`, `summary`, and `cron_runs` terminal status via `cron_run`.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **FOS S3 LIST Calls:** Full paginated LIST is attributed to `cron.full_sync` in PostgreSQL's `usage_log` table.
  - **PostgreSQL Queries:** Diff check and ledger insert queries use indexed lookups.
  - **Ingest Telemetry:** Number of discovered missing files is explicitly logged in `cron_runs.summary` and `outcome_counters`.
- **Execution bounds:**
  - Defaults are at most 20,000 newly discovered files or 900 seconds per run. Reaching a bound is a clean partial sweep, not proof that the full prefix was audited.

---

## 7. Failure Modes & Recovery Runbooks
- **S3 504 / Gateway Timeout on Huge Buckets:** Lists the whole `raw/request/` prefix with flat `list_objects_v2` pages (no delimiter) of at most `MAX_SOURCE_PAGE_SIZE` (500) keys, resuming from the previous page's continuation token. The per-run file and time bounds stop a sweep before one tick lists an unbounded bucket.
- **Active Dashboard Queries:** `should_defer_cron` yields full sweep ticks while users are actively running queries.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Trigger Full Sweep:** `POST /api/admin/full-sweep/{service_id}`.
- **Inspect Status:** `GET /api/sync-status?service_id={service_id}`.

---

## 9. Verification Checklist
- 1. Manual API trigger `POST /api/admin/full-sweep/{service_id}` returns HTTP 200 with `run_id`, requires admin authorization, and denies analysts with HTTP 403.
- 2. Execution records in `cron_runs` with status `success`, duration, non-zero `files_downloaded`, and structured `outcome_counters`.
- 3. Usage log attributes FOS Class A LIST calls to `cron.full_sync` under `process_context="cron.full_sync"`.
- 4. Under `FLA_DEV_NO_CRONS=1`, verify job does not register or execute.
- 5. Active-request deferral when `should_defer_cron("full_sync", service_id)` is True, bypassed when `force=True`.
- 6. `discover_prefix(service_id)` pages from the start of the request prefix and stops at prefix exhaustion or the configured bounds.
- 7. Worker ingestion and quarantine outcomes are verified separately from the discovery run because processing is asynchronous.
- 8. Scheduler registration, rescheduling, and disabling via `provisioning.cron_full_sweep`.
