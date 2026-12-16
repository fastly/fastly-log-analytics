# Background Job Specification: `metadata_cleanup_{service_id}`

> **Edition Availability:** **High-Scale only** (PostgreSQL 16 operational tables). Cloud Serverless expires FOS operational Parquet (`cron_runs`, `ingest_files`, `fos_usage`, `admin_audit`, `platform_errors`, `api_telemetry`) via [`retention_sweep`](../../cloud/crons/retention-sweep.md) and [`log_flush`](../../cloud/crons/log-flush.md) audit-key GC.

## 1. Overview & Objectives
- **Job Identifier:** `metadata_cleanup_{service_id}`
- **Category:** Operational Database Retention & Pruning
- **Purpose:** Trims historical operational records from PostgreSQL 16 `METADATA_DSN` according to configured retention windows. The pruned tables are `_CLEANUP_TABLES` in `pg_schema.py`: `usage_log`, `ingested_files`, `cron_runs`, `slow_queries`, and `quarantined_files` (only when `metadata_retention.quarantine_days` is set; it has no default). Rollups are never pruned. Quarantine-cap enforcement occurs during writes in worker/ingest code; no separate quarantine cron or FOS deletion is executed.
- **Why It Runs:** Continuous streaming writes hundreds of operational records per hour. Scheduled pruning bounds PostgreSQL table growth and keeps indexed lookups efficient.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Cron trigger (`cron`)
- **Default Schedule:** Daily at 03:15 UTC (`hour=3, minute=15`).
- **Timing Rationale:** Runs before `full_sync` (03:30 UTC) so the daily maintenance window stays sequenced across phases.
- **Configurable Overrides:**
  - `provisioning.cron_metadata_cleanup.enabled` (default: `true`).
  - `provisioning.cron_metadata_cleanup.cron_hour` (default: `3`).
  - `provisioning.cron_metadata_cleanup.cron_minute` (default: `15`).
  - `metadata_retention.usage_log_days` (default: `2` days; editable via `PATCH /api/admin/metadata-retention`).
  - `metadata_retention.ingested_files_days` (default: `1` day; editable via `PATCH /api/admin/metadata-retention`).
  - `metadata_retention.cron_runs_days` (default: `7` days; editable via `PATCH /api/admin/metadata-retention`).
  - `metadata_retention.slow_queries_days` (default: `7` days).
  - `metadata_retention.rollups_days` (default: `90` days in `DEFAULT_METADATA_RETENTION`, but unused: no rollup table is pruned and `rollups_deleted` is always `0`).
  - `metadata_retention.quarantine_days` (no default; `quarantined_files` is skipped unless set).
- **Jitter & Misfire Policy:**
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=3600s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler (Backend Pod) | Connects to PostgreSQL `METADATA_DSN` and issues bounded chunked `DELETE FROM` statements (`ctid IN (SELECT ctid ... LIMIT 5000)`). | PostgreSQL connection pool and transaction; politeness gate yields if active dashboard queries are running. Gated by `FLA_DEV_NO_CRONS=1`. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/metadata-cleanup/{service_id}` (or `POST /api/admin/metadata-cleanup`) | Pruning statistics in Admin UI via SSE streaming. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Server-side maintenance only; no direct interaction. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Kill-Switch Protection (`FLA_DEV_NO_CRONS=1`):**
   - Checks `dev_mode_no_crons()`. If active, immediately logs and exits without performing cleanup or allocating a run ID.
2. **Active Query Politeness Check:**
   - Calls `should_defer_cron("metadata_cleanup", service_id)`. If active user requests are running on the dashboard, gracefully exits to avoid contention with active analytical queries.
3. **Progress Initialization:**
   - Enters `cron_run(service_id, "metadata_cleanup", source=src, finalize_duration=True)` and registers execution in `cron_progress`.
4. **Config Resolution:**
   - Loads `DEFAULT_METADATA_RETENTION` merged with the service configuration stored in PostgreSQL (`metadata_retention`): defaults are `usage_log_days=2`, `ingested_files_days=1`, `cron_runs_days=7`, `slow_queries_days=7`, `rollups_days=90` (unused). `quarantine_days` has no default, so `quarantined_files` is skipped unless configured. A table whose retention resolves to 0 days is skipped. (`PATCH /api/admin/metadata-retention` exposes updates for `usage_log_days`, `ingested_files_days`, and `cron_runs_days`.)
5. **Purge Ingested Files:**
   - Trims request rows older than `ingested_files_days` (default 1 day). Trims RUM rows (`client_vitals` / `client_errors`) after `max(ingested_files_days, log_retention_days + 1)`, retaining those markers one day beyond the configured raw-log retention.
   - Deletes rows in 5,000-row chunks using `ctid IN (SELECT ctid FROM ... LIMIT 5000)`.
6. **Purge Usage Log Records:**
   - Deletes raw `usage_log` rows older than `usage_log_days` in 5,000-row chunks.
   - *Note:* Hourly summary rollups in `usage_log_hourly_summary` are preserved indefinitely for billing and audit history.
7. **Purge Cron Execution Logs & Slow Queries:**
   - Deletes `cron_runs` older than `cron_runs_days` in 5,000-row chunks.
   - Deletes `slow_queries` older than `slow_queries_days` using unix-epoch cutoff (`started_at_utc < time.time() - days * 86400`).
8. **PostgreSQL Autovacuum & Storage Management:**
   - Under PostgreSQL 16 MVCC, dead tuples are managed by autovacuum without blocking concurrent operations or requiring exclusive table locks.
9. **Telemetry, Progress & Duration Finalization:**
   - Emits `done` event to `cron_progress`.
   - Records deleted row tallies (`rows_ingested=total_deleted`) and execution status in `cron_runs`.
   - On exit, `cron_run(..., finalize_duration=True)` calls `end_progress(run_id)` and `finalize_cron_duration(...)`.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **FOS Calls:** Zero FOS calls for quarantine maintenance; evidence is local-only and capped at 1,000 items during write discovery.
  - **PostgreSQL Operations:** Every `DELETE FROM` statement executes in 5,000-row chunks via PostgreSQL connection pool (`psycopg_pool.ConnectionPool`) with instrumented timings.
  - **Lock Wait Time:** Inspect `app.thread_wait_ms` when validating cleanup under load.
- **Verification targets:**
  - Measure cleanup duration and lock wait in the target deployment; the implementation enforces 5,000-row delete batches, not a fixed wall-clock limit.
- **Audit Checklist:**
  - Confirm `usage_log_hourly_summary` is NOT deleted (billing history preserved).
  - Verify request `ingested_files` rows older than `ingested_files_days` are trimmed.
  - Verify RUM `ingested_files` rows are trimmed once past the raw retention window (`max(ingested_files_days, log_retention_days + 1)`).
  - Confirm zero FOS calls executed during cleanup.

---

## 7. Failure Modes & Recovery Runbooks
- **PostgreSQL Pool Contention / Statement Timeout:** Handled gracefully; politeness gate prevents contention with active dashboard users. Connection pool manages transaction lifecycle with automatic rollback on error.
- **Per-table Failures:** An exception while trimming one table is logged as a warning, counted as 0 deleted rows, and emitted as a `skipped` progress event; the remaining tables still run and the run records `success`. Only failures outside the per-table loop are recorded in `cron_runs` as `error` (`cleanup failed: ...`). `cron_run` always runs `finalize_cron_duration` and `end_progress`.

### Local Quarantine Evidence
- Each malformed line and corrupt gzip container is one item in a shared 1,000-item cap for that service. There is no age-based expiry or cloud deletion.
- Evidence is stored under `data/services/{service_id}/quarantine/`, outside static web roots, with metadata in the service metadata database.
- Cap eviction happens synchronously during quarantine writes in ingest.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Trigger Cleanup (with Service ID):** `POST /api/admin/metadata-cleanup/{service_id}`.
- **Trigger Cleanup (Default Service):** `POST /api/admin/metadata-cleanup`.
- **Streaming Response:** Returns Server-Sent Events (`status`, `progress`, `done`, `error`).
- **Inspect DB Storage Stats:** `GET /api/admin/metadata-storage`.

---

## 9. Verification Checklist
- 1. Active request politeness deferral.
- 2. Progress events emitted to `cron_progress`.
- 3. Duration finalization in `finally:` block.
- 4. Dynamic scheduler rescheduling on `cron_metadata_cleanup` config change.
- 5. Job disabled when `cron_metadata_cleanup.enabled = False`.
- 6. Streaming progress on manual trigger.
- 7. Kill-switch protection under `FLA_DEV_NO_CRONS=1` and scheduler registration check.
- 8. Zero FOS calls contract.
- 9. Retention window pruning of `ingested_files` (request rows past `ingested_files_days` and RUM window `max(ingested_files_days, log_retention_days + 1)`).
- 10. `usage_log` chunked deletion in 5,000-row batches while preserving `usage_log_hourly_summary`.
- 11. `cron_runs` (7d) and `slow_queries` (7d unix-epoch) default retention.
- 12. Manual trigger path parity (`POST /api/admin/metadata-cleanup/{service_id}` and `POST /api/admin/metadata-cleanup`).
