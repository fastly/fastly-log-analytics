# Background Job Specification: `gap_heal_{service_id}`

> **Edition Availability:** **High-Scale only.** Cloud Serverless compares ingested counts with Fastly Platform Metrics on demand in [`/usage` / `LogAccountingPanel`](../../pages/admin/usage-log.md) and relies on time-range backfill rather than a scheduled `gap_heal` cron.

## 1. Overview & Objectives
- **Job Identifier:** `gap_heal_{service_id}`
- **Category:** Autonomous Loss Detection & Reactive Self-Healing
- **Purpose:** Periodically evaluates Fastly log accounting metrics against actual ingested events in ClickHouse / PostgreSQL control plane. If sustained log loss is detected (>= 2 consecutive completed hourly buckets with >= 5% loss between Fastly edge billable counts and ingested rows), it automatically triggers a targeted full sweep (`_run_full_sweep`) to heal the gap.
- **Why It Runs:** Network blips, queue overflows, or edge delivery anomalies can result in delayed log bursts. Waiting for scheduled full sweeps could leave analytics incomplete for hours. The gap-heal evaluator continuously audits delivery fidelity and reacts dynamically to restore complete data within minutes.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** Every 30 minutes (`interval_minutes = 30`).
- **Timing Rationale:** Fastly Platform Metrics updates every ~5-15 minutes, and hourly buckets finalize on the hour. A 30-minute cadence ensures quick detection of closed hourly loss runs without redundant API traffic.
- **Configurable Overrides:**
  - `provisioning.cron_gap_heal.enabled` (default: true).
  - `provisioning.cron_gap_heal.interval_minutes` (default: 30; dynamic scheduler rescheduling supported).
- **Adaptive Severity Bands & Throttle Cooldowns:**
  - `critical` (>= 80% gap or >= 500k lost lines): 0h throttle (fires immediately on every tick), expands sweep budget to 100k files / 1800s.
  - `severe` (>= 50% gap or >= 100k lost lines): 0.25h (15 min) throttle, expands sweep budget to 50k files / 1500s.
  - `elevated` (>= 10% gap or >= 10k lost lines): 2h throttle, default sweep budget (20k files / 900s).
  - `mild` (floor / baseline): 4h throttle, default sweep budget (20k files / 900s).
- **Jitter & Misfire Policy:**
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=600s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler + Stateless Workers | Compares entity-level Fastly Platform Metrics against ClickHouse / PostgreSQL control-plane counts; triggers `_run_full_sweep` (`discover_prefix`) if sustained loss occurs. | Active-request deferral (`should_defer_cron("gap_heal", service_id)`). Gated by `FLA_DEV_NO_CRONS=1`. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/gap-heal/{service_id}` | Accounting loss alerts in Admin UI. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Benefits from healed data; no cron interaction. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Prerequisite & Politeness Check:**
   - Verifies service has a valid `logging_service_id` or `service_id` configured.
   - Checks `FLA_DEV_NO_CRONS=1` (aborts if set).
   - Evaluates `should_defer_cron("gap_heal", service_id)`. If active user queries are running, yields to preserve dashboard query latency.
2. **Accounting Computation:**
   - Calls `compute_log_accounting(src, hours=24, by="hour")`.
   - Queries the Platform Metrics entity endpoint for edge-recorded billable request counts in 1-hour buckets.
   - Queries ClickHouse / PostgreSQL control plane for ingested request counts in the same hourly buckets.
3. **Loss Analysis:**
   - Compares Edge Count vs Ingested Count across completed buckets (ignores the active, in-progress hour).
   - Detects `SustainedLossAlert`: triggered if >= 2 consecutive buckets exhibit >= 5% deficit (`loss_pct >= 0.05`).
   - If no sustained loss: records `status="success"` in `cron_runs` and exits.
4. **Severity Classification & Adaptive Throttle Check:**
   - Evaluates `_gap_heal_severity(sustained.max_gap_pct, sustained.total_lost_lines)` to select the severity band (`mild`, `elevated`, `severe`, `critical`).
   - Checks elapsed hours since last successful trigger for `service_id`.
   - If within the throttle cooldown: logs `status="warning"` with `throttled` summary and exits without re-triggering.
5. **Reactive Full Sweep Invocation:**
   - If sustained loss detected and throttle permits:
     - Logs `status="warning"` and emits status event to `cron_progress`.
     - Marks trigger timestamp in `_GAP_HEAL_LAST_TRIGGER[service_id]`.
     - Synchronously triggers `_run_full_sweep(service_id, max_files=band.sweep_max_files, max_seconds=band.sweep_max_seconds)`.
6. **Duration Finalization (`cron_run(..., finalize_duration=True)`):**
   - Runs inside `cron_run(service_id, "gap_heal", source=src, finalize_duration=True)` so the context manager finalizes progress and duration on every exit path.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **Fastly API Calls:** Entity-level Platform Metrics counts are cached in `_FASTLY_COUNTS_CACHE` (stale-while-revalidate, 60s fresh TTL, 1800s stale TTL) to prevent rate limit exhaustion.
  - **ClickHouse / Control Plane Accounting Queries:** ClickHouse, local and latest-ingest count queries across hourly partitions use the same 60s fresh / 1800s stale caches (`backend/routers/admin/log_accounting.py`).
  - **Audit Logging:** Every gap heal evaluation records its findings in `cron_runs` (warning when sustained loss is detected or throttled).
- **Verification targets:**
  - Measure cached accounting and Fastly API latency in the target deployment.

---

## 7. Failure Modes & Recovery Runbooks
- **Fastly API Timeout / 500:** `compute_log_accounting` raises `fastly_stats_failed`; the run is recorded as a success with summary "Fastly stats unavailable for service (skipped)" and retries on the next 30m tick. No false-positive sweep is triggered. A Fastly auth failure instead returns local/ClickHouse counts only.
- **Zero Log Ingest on Idle Service:** If Fastly reports 0 requests, gap is 0%; no sweep triggered.
- **Active Dashboard Queries:** `should_defer_cron` yields gap heal evaluation while users are actively running queries.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Trigger Gap Check & Heal:** `POST /api/admin/gap-heal/{service_id}`.
- **Inspect Accounting Data:** `GET /api/admin/log-accounting` and `GET /api/admin/log-accounting/{service_id}`.

---

## 9. Verification Checklist
- 1. Active request politeness deferral.
- 2. Sustained loss detection triggering `_run_full_sweep`.
- 3. Warning status logged for both triggered and throttled loss.
- 4. Severity bands classification.
- 5. Critical loss throttle bypass and widened budget.
- 6. Severe loss 15-minute throttle.
- 7. Dynamic rescheduling on `interval_minutes` config change.
- 8. Kill switch protection.
- 9. Manual trigger endpoint `POST /api/admin/gap-heal/{service_id}`, run_id reuse, and force bypass.
