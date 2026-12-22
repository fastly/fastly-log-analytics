# Background Job Specification: `insights_prewarmer_{service_id}`

> **Edition Availability:** **High-Scale only.** Cloud Serverless computes all 51 anomaly detectors on demand in the browser via DuckDB-WASM and pre-computed v3 summary bundles ([`summary_bundle`](../../cloud/crons/summary-bundle.md), [`docs/pages/insights.md`](../../pages/insights.md)).

## 1. Overview & Objectives
- **Job Identifier:** `insights_prewarmer_{service_id}`
- **Category:** Analytics Cache Prewarming & Anomaly Pre-Computation
- **Purpose:** Precomputes baseline statistical distributions and anomaly detection metrics for the Insights page (`/insights`) against ClickHouse (`backend/high_scale/insights/`), prewarming the in-memory cache every 240 seconds.
- **Why It Runs:** Calculating statistical anomaly baselines across 51 detectors requires multi-dimensional aggregations and percentile calculations. The cache TTL is 300 seconds (`INSIGHTS_CACHE_TTL = 300`). The 240s cadence refreshes active cache shapes before expiry when the job is eligible to run.
- **Resource Policy:** Warm only the adaptive default for admin and eligible analyst shapes, using the background evaluator (`_BACKGROUND_MAX_WORKERS = 2`, ClickHouse `max_threads` from `INSIGHTS_BG_MAX_THREADS`, default 3). Do not automatically warm the additional 24h/720h month comparison; it remains available on demand.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** Every 240 seconds (`seconds=240`, `jitter=15`).
- **Timing Rationale:** The 240s base interval is shorter than the 300s cache TTL, but jitter, demand gating, active-query deferral, ingest activity, scheduler delay, or query failure can still leave a cold cache. Page requests fall back to on-demand execution.
- **Configurable Overrides:**
  - `provisioning.cron_insights_prewarmer.enabled` (default: `true`).
  - `provisioning.cron_insights_prewarmer.interval_seconds` (default: `240`).
- **Jitter & Misfire Policy:**
  - Jitter: 15 seconds.
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=360s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler (Backend Pod) | Queries ClickHouse via `backend/high_scale/insights/` and populates the module memory cache `_INSIGHTS_CACHE` (`backend/high_scale/insights/evaluator.py`). | Active request politeness gate (`should_defer_cron`) defers when user queries are active. Permitted under `FLA_DEV_NO_CRONS=1`. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | Internal trigger / `POST /api/insights` | Instantaneous `/insights` render. |
| **Analyst (Remote Share)** | Active (Admin Process) | Server-side execution | Prewarms distinct active analyst clamp shapes (`analyst_clamp_cache_key`) while remote sharing is active. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Demand, Registry & Politeness Checks:**
   - Defers when `should_defer_cron("insights_prewarmer", service_id)` sees active interactive dashboard queries.
   - Checks demand-driven activity (`is_insights_active(service_id, src, idle_minutes=...)`, idle window from `cron_insights_prewarmer.idle_minutes` or `INSIGHTS_PREWARM_IDLE_MINUTES`, default 30 minutes); skips without wasting ClickHouse cycles if no recent `/api/insights` request exists.
   - Defers while `log_discovery` or `rum_discovery` is running and the cache is still warm (`_running_ingest`; `_cache_cold` forces a run once the last full warm is older than `INSIGHTS_CACHE_TTL`), and skips when the service is not in the High-Scale service registry.
   - Respects `FLA_DEV_LOCAL_CRONS=0` (when set alongside `FLA_DEV_NO_CRONS=1`, skips even local prewarming).
2. **Adaptive Parameter Resolution & `cron_run` Lifecycle:**
   - Reads cached extent status via `svcconfig.get_status(src["name"])`, derives `(window_hours, baseline_hours)` with `pick_insights_default`, and enters `cron_run(service_id, "insights_prewarmer", source=src)` to acquire the lease and start progress tracking.
3. **Admin & Analyst Cache Prewarming:**
   - Evaluates `insights_endpoint(...)` with `force_refresh=True` to populate the admin cache shape, and `keep_finished_hours=True` so it does not read finished hours again ([how](../../pages/insights.md)).
   - If sharing is live, attempts up to `_MAX_ANALYST_SHAPES = 8` distinct active invite clamps. It may stop early if ingest starts or the active-request politeness gate trips.
4. **Telemetry & Duration Finalization:**
   - Emits `done` to `cron_progress`, writes `success` to `cron_runs` with warmed shapes/hours, and finalizes duration via `cron_run`.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **Zero FOS Calls:** Strictly ClickHouse execution; 0 cloud storage calls.
  - **ClickHouse Statements:** Analytical queries registered via `query_registry` under category `"insights"`.
- **Verification targets:**
  - Measure prewarm latency and cache size in the target deployment; these are operational characteristics rather than scheduler guarantees.
- **Audit Checklist:**
  - Verify user request to `/api/insights` returns `is_cached=True` after prewarmer run.
  - Verify active dashboard queries cause prewarmer to defer cleanly without logging error.

---

## 7. Failure Modes & Recovery Runbooks
- **Active Dashboard Load:** Politeness gate defers prewarming cleanly.
- **Prewarmer Exception:** Logged as `"error"` in `cron_runs`; dashboard users fall back gracefully to on-demand query execution upon loading `/insights`.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Interactive Warm Trigger:** `POST /api/insights` with the service and `window_hours` / `baseline_hours` in the request body (forces execution and populates cache).

---

## 9. Verification Checklist
- **Requirement 1 — Cadence and Trigger:** Interval timer uses a 240-second base interval with 15-second jitter; verify cache behavior under scheduler delay and deferral as well as the nominal cadence.
- **Requirement 2 — Dynamic Registration Gating, Rescheduling & Unregistration:** Job disabled when `cron_insights_prewarmer.enabled=False`; rescheduled with custom interval on `cron_insights_prewarmer.interval_seconds` update; cleanly unregistered and removed from scheduler when disabled.
- **Requirement 3 — Pod Safety:** Runs on the web serving pod's APScheduler to warm the pod-local `_INSIGHTS_CACHE`.
- **Requirement 4 — Local Safety under `FLA_DEV_NO_CRONS=1`:** Registered and executed as a local-safe read-only cache prewarmer during dev mode via `_register_dev_local_safe_jobs`.
- **Requirement 5 — Politeness Deferral:** Cleanly defers execution via `should_defer_cron("insights_prewarmer", service_id)` when active user queries are running on the dashboard.
- **Requirement 6 — Adaptive Parameter Resolution:** Adaptively derives `(window_hours, baseline_hours)` based on service log history extents via `pick_insights_default`.
- **Requirement 7 — Admin Cache Prewarming & Subsequent Reuse:** Populates the admin cache shape with `force_refresh=True`; verify a subsequent request reports a cache hit when no deferral, expiry, or failure intervenes.
- **Requirement 8 — Remote Share Analyst Clamp Shapes:** When remote sharing is active, extracts up to eight distinct active clamp shapes and attempts them until completed or interrupted by ingest/politeness checks.
- **Requirement 9 — Telemetry, Progress & Outcome Logging:** Emits `cron_progress` SSE events, attributes analytical queries to category `"insights"`, and records `success` run in PostgreSQL `cron_runs`.
- **Requirement 10 — Guaranteed Duration Finalization:** Ensures `finalize_cron_duration` and `end_progress` are executed in a guaranteed `finally` block even when prewarming errors.
