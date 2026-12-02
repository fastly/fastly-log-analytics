# Background Job Specification: `ledger_sweep_{service_id}`

> **Edition Availability:** **High-Scale only.** Cloud Serverless recovers stalled ingest plans via KV `lease_until` (90 s) in [`request_ingest`](../../cloud/crons/request-ingest.md) and retries failed raw deletions via `ingest:deleteq:*` in [`raw_delete`](../../cloud/crons/raw-delete.md).

## 1. Overview & Objectives
- **Job Identifier:** `ledger_sweep_{service_id}`
- **Category:** Distributed State Machine Crash Recovery & Missing-Source Visibility
- **Purpose:** Acts as the automated crash-net for distributed ingestion against PostgreSQL `high_scale_source_objects` (`PostgresControlPlane`): reclaims expired worker claims, checks `operational_snapshot` for `source_missing` request objects, and lists one bounded page from the start of `raw/request/` to enqueue unrecorded keys. Per-line evidence is captured by the worker at conversion time.
- **Why It Runs:** Ingest workers can restart, lose network connectivity, or be evicted mid-batch. Without an autonomous control-plane sweeper, claimed objects would stay stuck in `claimed` status, creating silent data holes.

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
| **Unified ClickHouse Architecture** | APScheduler + Stateless Worker / Control Plane | Connects to PostgreSQL `METADATA_DSN`; queries and mutates `high_scale_source_objects`, then reads `PostgresControlPlane.operational_snapshot()`. | PostgreSQL row-level locking in control-plane claim transitions. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/ledger/sweep/{service_id}` | Ingestion health, recovery metrics, and quarantine visibility in Admin UI. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Server-side background daemon. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Prerequisite Check:**
   - Loads config and verifies `read_write` service mode and `FLA_DEV_NO_CRONS=1` gate.
2. **Progress & Telemetry Initialization:**
   - Enters `cron_run(service_id, "ledger_sweep", ...)` and emits an initial status event.
3. **Reclaim Stuck Claims & Bounded LIST:**
   - Calls `PostgresControlPlane.expired_claims(...)` against `high_scale_source_objects` to reclaim expired worker claims back to eligible discovery state.
   - Calls `S3SourceObjectLister` with `cursor=None` and the default 500-object page size. The legacy `lookback_hours` argument is ignored; this sweep does not persist or advance a LIST cursor.
   - Reads `operational_snapshot` and counts request-domain rows in `source_missing` state rather than querying a legacy `ingest_ledger` dead-letter table.
4. **Status & Telemetry Recording:**
   - Wraps execution in `cron_run(src, "ledger_sweep", ...)` (recording `"warning"` when persistent failures exist, otherwise `"success"`, and finalizing duration in `finally`).

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **PostgreSQL DML:** Inspect `high_scale_source_objects` claim reclamation and discovery inserts.
  - **FOS S3 Calls:** Confirm the bounded prefix LIST is represented in PostgreSQL `usage_log`.
- **Verification targets:**
  - Measure reclaim and total sweep latency in the target deployment; no fixed runtime is enforced by this function.
- **Audit Checklist:**
  - Verify PostgreSQL index on `(service_id, status, claimed_at)` is utilized.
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
- 6. Stale worker claim reclamation.
- 7. Manual trigger endpoint `POST /api/admin/ledger/sweep/{service_id}` and quarantine inspection `GET /api/admin/ledger/quarantine`.
