# Background Job Specification: `ledger_sweep_{service_id}`

> **Edition Availability:** **High-Scale only.** Cloud Serverless recovers stalled ingest plans via KV `lease_until` (90 s) in [`request_ingest`](../../cloud/crons/request-ingest.md) and retries failed raw deletions via `ingest:deleteq:*` in [`raw_delete`](../../cloud/crons/raw-delete.md).

## 1. Overview & Objectives
- **Job Identifier:** `ledger_sweep_{service_id}`
- **Category:** Distributed State Machine Crash Recovery & Missing-Source Visibility
- **Purpose:** Counts stalled request rows and `source_missing` objects in PostgreSQL `high_scale_source_objects` and checks one bounded page from the start of `raw/request/` for unrecorded keys. Per-line evidence is captured by the worker at conversion time.
- **Why It Runs:** Workers can restart or lose connectivity mid-batch. The sweep reports stalls and enqueues missed keys. Workers claim or reclaim the rows through `claim_sources_batch`.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** Every 15 minutes (`minutes=15`, `misfire_grace_time=300s`).
- **Registration Gate:** Registered when `request_sync_enabled` is true (`runner.py`).
- **Configurable Overrides:**
  - `provisioning.cron_ledger_sweep.enabled` (default: `true`).
  - `provisioning.cron_ledger_sweep.interval_minutes` (default: `15`).
- **Jitter & Misfire Policy:**
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=300s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler + Stateless Worker / Control Plane | Connects to PostgreSQL `METADATA_DSN`; reads stalled rows and inserts newly listed keys into `high_scale_source_objects`, then counts `source_missing` rows with `PostgresControlPlane.count_sources_by_status()`. | Both counts run in read-only transactions; discovery inserts use the fenced owner epoch. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/ledger/sweep/{service_id}` | Ingestion health, recovery metrics, and quarantine visibility in Admin UI. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Server-side background daemon. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Prerequisite Check:**
   - Returns early when `FLA_DEV_NO_CRONS=1` (`_refuse_if_dev_no_crons`), when the service config cannot be loaded, or when no FOS source is configured.
2. **Progress & Telemetry Initialization:**
   - Enters `cron_run(service_id, "ledger_sweep", ...)` and emits an initial status event.
3. **Count Stalled Rows & Bounded LIST:**
   - `PostgresControlPlane.expired_claims(...)` selects up to 500 `request` rows: `claimed` rows with expired leases and unleased `discovered` rows where `last_error` is non-null or `updated_at` is at least 30 seconds old. `reclaimed` and `redispatched` both report this same read-only count. The sweep neither reclaims nor redispatches those rows.
   - Calls `S3SourceObjectLister` with `cursor=None` and the default 500-object page size. The legacy `lookback_hours` argument is ignored; this sweep does not persist or advance a LIST cursor.
   - Counts request-domain rows in `source_missing` state with `count_sources_by_status` (falling back to `operational_snapshot` only for control planes without it) rather than querying a legacy `ingest_ledger` dead-letter table.
4. **Status & Telemetry Recording:**
   - Wraps execution in `cron_run(src, "ledger_sweep", ...)` (recording `"warning"` when `source_missing` rows exist, otherwise `"success"`, and finalizing duration in `finally`).

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **PostgreSQL DML:** Inspect `high_scale_source_objects` discovery inserts; the expired-claim and `source_missing` queries are read-only.
  - **FOS S3 Calls:** Confirm the bounded prefix LIST is represented in PostgreSQL `usage_log`.
- **Verification targets:**
  - Measure expired-claim query and total sweep latency in the target deployment; no fixed runtime is enforced by this function.
- **Audit Checklist:**
  - Verify PostgreSQL indexes `high_scale_source_objects_claim_idx` `(service_id, status, lease_until)` and `high_scale_source_objects_domain_status_idx` `(service_id, domain, status)` are utilized.
  - Verify warning status appears when request-domain `source_missing` items exist.

---

## 7. Failure Modes & Recovery Runbooks
- **PostgreSQL Database Connection Failure:** Caught in try/except; logs error in `cron_runs`.
- **Missing-Source Accumulation:** Surfaces as a warning when `operational_snapshot` reports request objects in `source_missing`.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Trigger Sweep:** `POST /api/admin/ledger/sweep/{service_id}`.
- **Inspect Quarantine:** `GET /api/admin/ledger/quarantine?service_id={service_id}`.

---

## 9. Verification Checklist
- 1. Live progress initialization and completion.
- 2. Duration finalization in `finally` block.
- 3. Status warning on request-domain `source_missing` rows.
- 4. Dynamic rescheduling on `cron_ledger_sweep.interval_minutes` change.
- 5. Job disabled when `cron_ledger_sweep.enabled = False`.
- 6. Both summary counters include expired claims and eligible unleased `discovered` rows without changing their leases.
- 7. Manual trigger endpoint `POST /api/admin/ledger/sweep/{service_id}` and quarantine inspection `GET /api/admin/ledger/quarantine`.
