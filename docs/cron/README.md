# Background Tasks & Cron Jobs (High-Scale)

This directory contains the specification, telemetry contract, and verification checklist for every scheduled background task and APScheduler / worker loop in the **High-Scale** edition of **Fastly Log Analytics** (ClickHouse + PostgreSQL 16 + stateless worker fleet).

> **Cloud Serverless Edition:** Cloud Serverless runs on Fastly Compute with zero origin scheduler processes; its clock (`/_tick`, `/_flush`), ingest fan-out, and maintenance-stage jobs are documented in [`docs/cloud/crons/README.md`](../cloud/crons/README.md).
>
> | Aspect | High-Scale | Cloud Serverless |
> |---|---|---|
> | **Scheduler** | In-process APScheduler (`backend/cron/scheduler/runner.py`) + stateless workers (`backend/high_scale/worker.py`) | Front VCL health checks (`/_tick` at `clock_interval_ms` = `120 s`, `/_flush` at `240 s`) with shield claim-before-ack sleep TTL (up to `60 s` idle on `/_tick`, `3,600 s` idle on `/_flush`, `5 s` lease) + Compute dispatcher ([`clock.md`](../cloud/crons/clock.md)) |
> | **Ingest Discovery & Conversion** | `log_discovery_{id}`, `rum_discovery_{id}`, `full_sync_{id}`, `gap_heal_{id}` + `HighScaleWorker` | `request_ingest`, `rum_ingest`, `ingest_worker` (`/_internal/ingest`), `raw_delete` |
> | **Recovery Sweeps** | `ledger_sweep_{id}`, `ledger_rum_sweep_{id}` (`high_scale_source_objects`) | Self-resuming KV plans/watermarks + `raw_delete` queue |
> | **Retention & Compaction** | Worker `HighScaleArchiveExpirer` + ClickHouse table `TTL`s + `metadata_cleanup_{id}` | `retention_sweep`, `log_compact`, `request_compact` / `rum_compact` (`/_internal/stage`) |
> | **Summary / Enrichments** | `insights_prewarmer_{id}`, `alerts_evaluation_{id}`, `rdns_enrichment`, `bot_data_refresh`, `ngwaf_sync_{id}`, `dr_state_sync_{id}`, `share_audit_purge` | `summary_bundle` (`request`, `cmcd_summary`, `rum`), `ngwaf_bots`, `storage_reconcile`, `delete_history`, `delete_data` |

---

## 1. Design Principles

Every scheduled background job in this system adheres to these principles:

1. **Modular Specification Structure:**
   - Every background job has a dedicated specification file under [`docs/cron/jobs/`](jobs/) documenting its purpose, cadence, execution path, role permissions, step-by-step lifecycle, query audit contract, failure modes, manual triggers, and verification checklist.
2. **Query, API Call & Telemetry Instrumentation:**
   - Background jobs use the shared query, storage-usage, progress, and system-job instrumentation where their execution path supports it.
   - Verification should confirm the expected ClickHouse/PostgreSQL queries, FOS S3 operations, Fastly API calls, and DNS activity are attributed for the specific job. The global singleton jobs use the in-memory `system_jobs` tracker rather than PostgreSQL `cron_runs`.
3. **Multi-Engine Accounting & Observability:**
   - Jobs that interact with **ClickHouse** register queries with `query_registry.register("ClickHouse", ...)` so they appear in the Live Query Monitor (`/admin/queries`); slow-query records are persisted for post-run inspection.
   - Jobs that perform FOS S3 operations record Class A / Class B counts in PostgreSQL's `usage_log` table.
   - Jobs that modify operational metadata or control-plane state use the shared PostgreSQL 16 connection pool (`backend/core/metadata/pg_pool.py`) and its query instrumentation.
4. **Strict Concurrency & Pod Safety:**
   - Per-service jobs that run through `cron_run` prevent overlapping executions using the job's `(service_id, task)` lease in PostgreSQL (`cron_runs`); a task-scoped lease does not serialize unrelated cron types. APScheduler also sets `max_instances=1` per registered job.
   - Global jobs (`bot_data_refresh`, `rdns_enrichment`, `share_audit_purge`) use `@global_job` and in-memory status tracking. `dr_state_sync` is a direct scheduled export and does not acquire a `cron_runs` task lease.
   - Jobs that maintain pod-local caches (`insights_prewarmer`, `bot_data_refresh`) run on the web serving pod's APScheduler. Stateless ingest work runs in the dedicated worker process (`python -m backend.high_scale.worker`).
5. **Local-Only Safety Gate (`FLA_DEV_NO_CRONS=1`):**
   - Development and test environments can run safely without racing production FOS buckets or generating external write costs.
   - When `FLA_DEV_NO_CRONS=1` is set, [`runner.py`](../../backend/cron/scheduler/runner.py) skips `_sync_jobs()` entirely: no cloud-writing or per-service jobs (`log_discovery`, `rum_discovery`, `full_sync`, `gap_heal`, `ledger_sweep`, `ledger_rum_sweep`, `alerts_evaluation`, `metadata_cleanup`, `ngwaf_sync`, `dr_state_sync`) or global maintenance jobs are scheduled. Only the local-safe `insights_prewarmer_{id}` job is registered via `_register_dev_local_safe_jobs()`, unless `FLA_DEV_LOCAL_CRONS=0` also disables it.
6. **Run Lifecycles:**
   - Per-service operational jobs wrap their run-tracked work in `cron_run(service_id, task, ...)` ([`backend/cron/scheduler/lifecycle.py`](../../backend/cron/scheduler/lifecycle.py)), which acquires the `(service_id, task)` lease through `start_cron_run`, manages progress, writes the terminal `cron_runs` row, and applies the configured finalization backstops.
   - `CronLeaseHeldError` ([`backend/core/metadata/cron_runs.py`](../../backend/core/metadata/cron_runs.py)) means another run holds the lease: `cron_run` records a clean skip (`run.skipped`), never an error.
   - `record_skip_row(source, task, summary, ...)` records a pre-flight skip that never takes the lease (nothing to evaluate) as one terminal row.
   - Global jobs report through `@global_job`/`system_jobs`; `dr_state_sync` performs a best-effort FOS export without a `cron_runs` lifecycle.
7. **Graceful Degradation & Autonomous Recovery:**
   - Background tasks must be idempotent. Re-running a job on the same data must never produce duplicate rows or corrupt control-plane state.
   - `ledger_sweep` and `ledger_rum_sweep` count expired claims and unleased `discovered` rows with an error or no update for at least 30 seconds. They enqueue missed FOS keys, but workers reclaim the rows.

---

## 2. Unified Scheduling & Ingest Topology

Fastly Log Analytics uses a unified scheduling and ingestion architecture across single-host Docker Compose and multi-pod Kubernetes deployments:

```mermaid
flowchart TD
    WebAPScheduler["Backend APScheduler<br/>(Discovery, Sweeps, Alerts, Prewarming, Maintenance)"]
    WorkerFleet["Stateless Ingest Workers<br/>(python -m backend.high_scale.worker)"]
    PGLedger["PostgreSQL 16<br/>(Metadata & Ingest Control Plane)"]
    CHCluster["ClickHouse<br/>(Serving & Facts)"]
    FOSCloud["Fastly Object Storage (FOS)<br/>s3://{bucket}/"]

    WebAPScheduler -->|Discovery & Ledger State| PGLedger
    WorkerFleet -->|Fenced Batch Claims & Manifests| PGLedger
    WorkerFleet -->|Read Raw & Write Canonical Archive| FOSCloud
    WorkerFleet -->|Publish Verified Batches| CHCluster
    WebAPScheduler -->|Alerts & Prewarmer| CHCluster
```

---

## 3. Roles & Permission Governance

Background jobs respect tenant isolation and dual-role permission models:

| Role | Permitted Jobs | Permitted Actions | Architectural Rationale |
|---|---|---|---|
| **Admin** | **All Active Jobs:** Full discovery, retention expiry, full sweeps, ledger sweeps, alerting, prewarming, and housekeeping. | Manual trigger endpoints under `/api/admin/*`. | Admins own the data plane and cloud storage credentials. |
| **Analyst (Remote Live Share)** | **Zero Cron Execution:** Read-only analyst sessions connect over HTTPS to the admin's running process. | All cron execution APIs blocked with HTTP 403. | Analysts share the running host server; all background maintenance is handled by the host admin process. |

---

## 4. Background Job Inventory & Specification Catalog

Below is the catalog of scheduled background tasks. Click the link in the **Specification File** column to view the operational contract, query audit rules, and verification checklist for each job:

| Job Identifier | Default Cadence | Executor Threadpool | Engine / Target | Role Scope | Specification File |
|---|---|---|---|---|---|
| `log_discovery_{id}` | Derived (`max(5, log_period)`; `cron_sync.interval_mins` / `interval_seconds` override; skips redundant steady-state FOS LIST when worker cursor is fresh) | streaming [10] | APScheduler + Stateless Worker | Admin | [log-discovery.md](jobs/log-discovery.md) |
| `rum_discovery_{id}` | Derived (`rum.sync_interval_seconds`, else `max(5, rum.log_period)`, else the `log_discovery` interval; min 5s; skips redundant steady-state FOS LIST when worker cursor is fresh and deduplicates shared `rum_errors`) | streaming [10] | APScheduler + Stateless Worker | Admin | [rum-discovery.md](jobs/rum-discovery.md) (Faro & RUM sync contract: [rum-sync.md](jobs/rum-sync.md)) |
| `ledger_sweep_{id}` | Every 15 min (`cron_ledger_sweep`, when `request_sync_enabled`) | default [10] | APScheduler + Postgres Control Plane | Admin | [ledger-sweep.md](jobs/ledger-sweep.md) |
| `ledger_rum_sweep_{id}` | Every 15 min (`cron_ledger_rum_sweep`, when RUM enabled) | default [10] | APScheduler + Postgres Control Plane | Admin | [ledger-rum-sweep.md](jobs/ledger-rum-sweep.md) |
| `full_sync_{id}` | 03:30, 09:30, 15:30, 21:30 UTC (`cron_full_sweep`) | default [10] | APScheduler + FOS / Postgres Control Plane | Admin | [full-sync.md](jobs/full-sync.md) |
| `gap_heal_{id}` | Every 60 min (`cron_gap_heal`) | default [10] | APScheduler + Fastly Stats / ClickHouse | Admin | [gap-heal.md](jobs/gap-heal.md) |
| `metadata_cleanup_{id}` | Daily 03:15 UTC (`cron_metadata_cleanup`) | maintenance [3] | APScheduler + PostgreSQL 16 | Admin | [metadata-cleanup.md](jobs/metadata-cleanup.md) |
| `alerts_evaluation_{id}` | Every `cron_alerts.interval_seconds`, else `max(60, log_period)` sec (default 60s floor; caches 7-day z-score baselines & batches PG updates; registered when any alert exists, enabled or disabled) | default [10] | APScheduler + ClickHouse | Admin | [alerts-evaluation.md](jobs/alerts-evaluation.md) |
| `insights_prewarmer_{id}` | Every 240 sec (jitter 15s, demand-driven) | maintenance [3] | APScheduler + ClickHouse | Admin | [insights-prewarmer.md](jobs/insights-prewarmer.md) |
| `rdns_enrichment` | Every 5 min (jitter 15s, 1h active lookback) | maintenance [3] | APScheduler + ClickHouse / PostgreSQL 16 | Global / Admin | [rdns-enrichment.md](jobs/rdns-enrichment.md) |
| `bot_data_refresh` | Daily 02:00 UTC | maintenance [3] | APScheduler | Global / Admin | [bot-data-refresh.md](jobs/bot-data-refresh.md) |
| `ngwaf_sync_{id}` | Every 5 min (`cron_ngwaf.interval_mins`), when NGWAF linked | maintenance [3] | APScheduler + PostgreSQL 16 | Admin | [ngwaf-sync.md](jobs/ngwaf-sync.md) |
| `dr_state_sync_{id}` | Every `snapshot_interval_minutes` (default 5 min, jitter 15s; content-hashed so unchanged payloads skip FOS PUTs) | maintenance [3] | APScheduler + FOS `meta/dr_state.json` / Postgres | Admin | [dr-state-sync.md](jobs/dr-state-sync.md) |
| `share_audit_purge` | Daily 03:45 UTC | maintenance [3] | APScheduler + PostgreSQL 16 | Global / Admin | [share-audit-purge.md](jobs/share-audit-purge.md) |


### 4.1 Standalone Worker Loops (`backend/high_scale/worker.py`)

In addition to claiming and ingesting `discovered` request/RUM objects from `high_scale_source_objects`, `HighScaleWorker` runs five periodic housekeeping loops independently of APScheduler:

| Worker Loop | Cadence | Purpose |
|---|---|---|
| `_run_archive_flushes` | Checks every 10 s | Calls `coordinator.flush_archive_snapshot` per service and domain, consolidating appended source objects into one archive snapshot on each service's `snapshot_interval_minutes` |
| `_run_publication_retries` | Every 30 s | Retries pending ClickHouse publication promotions |
| `_run_deletion_sweeps` | Every `60 s` | Deletes acknowledged source objects from FOS for up to 20 s, page by page (when `delete_after` is enabled, verifying replayability via `1 HEAD`/batch) and runs `HighScaleArchiveExpirer` to expire Archive Parquet manifests past retention |
| `_run_publication_reaper` | Every 60 s (300 s grace) | Cleans stale/failed intermediate ClickHouse publication batches |
| `_run_system_cleanups` | Every 300 s (TTL DDL daily / startup only) | Periodic worker memory/disk, ClickHouse TTL enforcement (daily), and temporary artifact cleanup |

### 4.2 Retention

No scheduled job expires log data (`metadata_cleanup_{id}` only prunes operational tables). Two mechanisms do it, independently:

- **ClickHouse serving tables** expire rows through fixed table `TTL`s in `backend/high_scale/sql/*.sql`: 30 days for the fact and minute/bucket tables, 90 days for `request_aggregates_1h_v2` (along with `network_hourly_dimensions_v1`, `performance_hourly_dimensions_v1`, `origin_hourly_dimensions_v1`, and `cmcd_session_hourly_{country,asn}_v1` and their marker tables). These don't follow the per-service retention settings. Daily-partitioned tables set `ttl_only_drop_parts`, so ClickHouse drops an expired day in one go instead of rewriting parts to remove a few rows at a time. A row can stay up to about a day past its TTL. The worker adds the setting at startup to tables that don't have one.
- **FOS archive Parquet** is expired by `HighScaleArchiveExpirer` (`backend/high_scale/postgres_control/deletion.py`), which `_run_deletion_sweeps` runs at most every 30 s. It keeps request archives for `provisioning.cron_sync.data_retention_days` (default 30) and RUM archives for `rum_retention_days` (defaults to the request value), plus a one-day margin (`ARCHIVE_EXPIRY_MARGIN_DAYS`). `0` keeps that archive forever. Each expired manifest's artifact is deleted from FOS and the manifest gets `archive_expired_at`; a failed delete stays eligible for the next sweep.

---

## 5. Universal Telemetry, Timing & Multi-Engine Query Audit Mandate

Every background job participates in the telemetry and audit harness:

### 5.1 Storage & Operational Logging
1. **`cron_runs` Table in PostgreSQL 16 (`backend/core/metadata/cron_runs.py`):**
   - Per-service jobs using `cron_run` record status, duration, summary, error details, and applicable typed counters. Global jobs instead expose in-memory status through `/api/admin/system-jobs`; `dr_state_sync` logs its best-effort export.
2. **PostgreSQL `usage_log` Billing & Cost Telemetry:**
   - Any job executing FOS operations records Class A (PUT, DELETE, LIST) and Class B (GET) calls with exact operation attributes.
3. **`cron_progress` Server-Sent Events (SSE):**
   - Ingest and maintenance tasks emit live step-by-step progress events consumed by the Admin UI (`/admin`, backed by `GET /api/sync-status` and `GET /api/cron-runs/{run_id}/stream`).

### 5.2 Multi-Engine Query Auditing Rules
- **ClickHouse Operations:** ClickHouse-backed job paths use the shared query client/registry instrumentation. Verification should check that the expected alert, insights, publication, and accounting queries appear in the Live Query Monitor (`/admin/queries`).
- **PostgreSQL Control-Plane & Ledger Operations:** State transitions (`discovered` -> `claimed` -> `published` / `committed`) use parameterized queries and record transaction durations.
- **PostgreSQL Metadata Access:** All reads and writes to operational metadata and state tables flow through the PostgreSQL connection pool (`psycopg_pool.ConnectionPool`) per ADR-22, recording pool wait times (`app.thread_wait_ms`).

---

## 6. Concurrency, Locking, Backpressure & Resource Governance

To maintain sub-second UI responsiveness while background jobs run:

1. **3-Executor Thread Pool Architecture (`backend/cron/scheduler/runner.py`):**
   - The in-process APScheduler partitions execution across three isolated `ThreadPoolExecutor` pools configured in `backend/cron/scheduler/runner.py`:
     - **`streaming` (10 worker threads):** Dedicated to latency-critical, high-frequency discovery (`log_discovery_`, `rum_discovery_`).
     - **`maintenance` (3 worker threads):** Dedicated to periodic housekeeping and analytics precomputation jobs (`insights_prewarmer_`, `metadata_cleanup_`, `rdns_enrichment`, `bot_data_refresh`, `ngwaf_sync_`, `dr_state_sync_`, `share_audit_purge`).
     - **`default` (10 worker threads):** Allocated for alerting, ledger sweeps, full sweeps, and gap healing (`alerts_evaluation_`, `full_sync_`, `gap_heal_`, `ledger_sweep_`, `ledger_rum_sweep_`).
   - **Starvation Isolation:** Segregating heavy maintenance jobs into a bounded pool (3 threads) prevents multi-step operations from monopolizing execution slots, keeping high-frequency streaming discovery responsive.

2. **Per-Service Task Leases:**
   - Scheduled per-service operations using `cron_run` acquire a task-scoped `(service_id, task)` lease in PostgreSQL (`cron_runs`). Global jobs and `dr_state_sync` rely on APScheduler's `max_instances=1` rather than that lease.

3. **Usage Refresh Throttling (`_claim_heavy_refresh`):**
   - Auxiliary usage updates after `log_discovery` (`backfill_fastly_edge_writes()`, `reconcile_fastly_stats()`, and `run_usage_log_cleanup()`) are adaptively throttled with `max(60.0, 10.0 * last_refresh_cost_s)` seconds between runs ([`lifecycle.py`](../../backend/cron/scheduler/lifecycle.py)), preventing CPU churn on busy ingest streams.

4. **Adaptive Gap Healing Throttle:**
   - If sustained log loss is detected by `gap_heal_{service_id}`, subsequent sweeps are throttled by severity band to prevent cascading full sweeps when losses are caused by upstream Fastly edge drop policies.

5. **Watchdog Threshold (`_CRON_HARD_CAP_S` = 300s):**
   - `@cron_task` runs each job in `_watchdog_executor` with a 300s `fut.result(timeout=...)` threshold. Exceeding it logs an error and keeps waiting on `fut.result()` so the worker finishes cleanup (`cron_run` finalization, `CronHeartbeat` stop + thread connection release, `flush_usage_log`, and attribution reset) before releasing the APScheduler slot.
   - `full_sync` (`_run_full_sweep`) enforces `max_files` and `max_seconds` (from arguments, `gap_heal` severity bands, or `provisioning.cron_full_sweep`) inside paginated discovery, returning the partial sweep count cleanly when a budget is reached.

---

## 7. Automated Verification & Testing Runbook

When verifying background jobs during automated test suites or manual verification:

### Verification Checklist:
- [ ] **1. Scheduler Registration Audit:**
  - Inspect `scheduler.get_jobs()`.
  - Confirm every job in the catalog is registered according to role and activation gates (e.g. `alerts_evaluation` only registers when alerts exist; `ngwaf_sync` only registers when an NGWAF workspace is linked).
- [ ] **2. Manual API Triggering:**
  - Execute manual POST triggers (all Admin-only; analysts get HTTP 403) and verify HTTP 200 response:
    - `/api/admin/sync/{service_id}` (`log_discovery`)
    - `/api/admin/rum/discovery/{service_id}` (`rum_discovery`)
    - `/api/admin/full-sweep/{service_id}` (`full_sync`)
    - `/api/admin/gap-heal/{service_id}` (`gap_heal`)
    - `/api/admin/ledger/sweep/{service_id}` (`ledger_sweep`)
    - `/api/admin/rum/ledger/sweep/{service_id}` (`ledger_rum_sweep`)
    - `/api/admin/metadata-cleanup/{service_id}` (`metadata_cleanup`)
    - `/api/admin/ngwaf/sync/{service_id}` and `/api/services/{service_id}/ngwaf-sync` (`ngwaf_sync`)
    - `/api/alerts/evaluate` and `/api/alerts/{service_id}/{alert_id}/test` (`alerts_evaluation`)
    - `/api/admin/rdns/enrich` (`rdns_enrichment`), `/api/admin/bot-sources/refresh` (`bot_data_refresh`), `/api/admin/share/purge` (`share_audit_purge`), `/api/admin/ingest-logs` (`log_discovery` / backfill)
- [ ] **3. Lifecycle Verification:**
  - For `cron_run` jobs, inspect PostgreSQL `cron_runs` and verify the expected terminal status and duration.
  - For global jobs, inspect `/api/admin/system-jobs`. For `dr_state_sync`, verify the FOS object and scheduler/application logs.
- [ ] **4. Telemetry & Query Audit Verification:**
  - Verify queries appear in Live Query Monitor (`/admin/queries`) under `ClickHouse` and `Postgres`.
  - Verify FOS operations are attributed in PostgreSQL's `usage_log` table.
- [ ] **5. Dev Safety Verification (`FLA_DEV_NO_CRONS=1`):**
  - Launch application with `FLA_DEV_NO_CRONS=1`.
  - Confirm cloud-writing jobs are not registered and do not fire.
  - Confirm local-safe jobs (`insights_prewarmer`) register and run normally unless `FLA_DEV_LOCAL_CRONS=0` is also set.
