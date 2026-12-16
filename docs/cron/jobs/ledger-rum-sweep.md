# Background Job Specification: `ledger_rum_sweep_{service_id}`

> **Edition Availability:** **High-Scale only.** Cloud Serverless handles RUM ingest lease takeover and retries directly inside [`rum_ingest`](../../cloud/crons/rum-ingest.md).

---

## 1. Overview & Objectives
- **Job Identifier:** `ledger_rum_sweep_{service_id}`
- **Category:** Distributed State Machine Crash Recovery & RUM Source Sweep
- **Purpose:** Counts stalled `rum_vitals` rows and `source_missing` objects in PostgreSQL `high_scale_source_objects` and checks one bounded page from the start of `raw/rum/`.
- **Why It Runs:** RUM beacon ingestion can encounter malformed client telemetry or worker evictions. The sweep reports stalls and enqueues missed keys. Workers claim or reclaim the rows through `claim_sources_batch`.
- **Ownership boundary:** `rum_discovery_{service_id}` owns minute discovery; RUM ingest workers (`backend/high_scale/`) own lease reclamation, record validation, quarantine capture, durable archive & ClickHouse publication, and source acknowledgement. This sweep only enqueues missed keys and surfaces control-plane state.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** Every 15 minutes (`minutes=15`).
- **Registration Gate:** Registered when `rum.enabled == true` (configurable via `provisioning.cron_ledger_rum_sweep` or alias `provisioning.cron_rum_ledger_sweep`).
- **Jitter & Misfire Policy:**
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=300s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler + Stateless Worker / Control Plane | Reads stalled rows and discovers the `rum_vitals` domain in `high_scale_source_objects`, then counts `source_missing` rows with `count_sources_by_status`. | Both counts run in read-only transactions; discovery inserts use the fenced owner epoch. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/rum/ledger/sweep/{service_id}` | RUM missing-source and recovery visibility in Admin UI. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Server-side background daemon. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Prerequisite Checks:**
   - Checks `dev_mode_no_crons()`; skips if `FLA_DEV_NO_CRONS=1`.
   - Confirms active RUM configuration (`rum_enabled`) and a configured FOS source.
2. **Progress Lifecycle Start:**
   - Enters `cron_run(service_id, "ledger_rum_sweep", ...)` and emits an initial status event.
3. **Count Stalled Rows & Bounded LIST:**
   - `PostgresControlPlane.expired_claims(...)` selects up to 500 `rum_vitals` rows: `claimed` rows with expired leases and unleased `discovered` rows where `last_error` is non-null or `updated_at` is at least 30 seconds old. `reclaimed` and `redispatched` both report this same read-only count. The sweep neither reclaims nor redispatches those rows.
   - Calls `S3SourceObjectLister` with `cursor=None` and the default 500-object page size on `raw/rum/`. The legacy `lookback_hours` argument is ignored; this sweep does not enforce a four-hour window or persist a LIST cursor.
   - Counts RUM-domain rows in `source_missing` state with `count_sources_by_status` (falling back to `operational_snapshot` only for control planes without it).
4. **Warning & Status Evaluation (`cron_run(..., finalize_running_backstop=True)`):**
   - If failed / missing-source RUM items exist: records status `"warning"` with summary details; otherwise records `"success"`.
   - Guaranteed cleanup finalizes active progress and run status via `cron_run`.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **PostgreSQL DML:** Discovery inserts are timed and instrumented; the expired-claim and `source_missing` queries are read-only.
  - **FOS Calls:** S3 LIST diff calls are logged in PostgreSQL's `usage_log` table.
- **Verification targets:**
  - Measure sweep and transaction latency in the target deployment; no fixed runtime is enforced by this function.
- **Audit Checklist:**
  - Confirm the sweep requests one page from the start of `raw/rum/`; `lookback_hours` has no effect.
  - Verify that poison-pill RUM beacons transition to `quarantined` without worker crashes.

---

## 7. Failure Modes & Recovery Runbooks
- **Postgres Database Timeout:** Retries on subsequent tick; logs warning.
- **Missing RUM Sources:** `source_missing` RUM objects surface as `"warning"` status in `cron_runs`.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Trigger RUM Sweep:** `POST /api/admin/rum/ledger/sweep/{service_id}`.
- **Inspect Quarantine:** `GET /api/admin/ledger/quarantine?service_id={service_id}&source_type=rum`.

---

## 9. Verification Checklist
- 1. Confirm both summary counters include expired claims and eligible unleased `discovered` rows without changing their leases.
- 2. Confirm RUM-domain `source_missing` accumulation records `status='warning'`.
- 3. Confirm clean progress lifecycle (`start_progress`, `end_progress`) and `finalize_cron_run_if_running`.
- 4. Confirm manual trigger endpoint `POST /api/admin/rum/ledger/sweep/{service_id}` with re-entrancy 409, RUM-disabled 400, and RBAC 403 enforcement.
- 5. Confirm quarantine inspection with `source_type=rum` filtering and exact item counts across `/api/admin/ledger/quarantine` and `/api/admin/quarantine`.
- 6. Confirm dynamic scheduler registration, interval override via `cron_ledger_rum_sweep.interval_minutes`, and `enabled: false` clean unregistration.
- 7. Confirm duration tracking and telemetry finalization via `finalize_cron_duration`.
