# Background Job Specification: `log_discovery_{service_id}`

> **Edition Availability:** **High-Scale** (`APScheduler` + `high_scale_source_objects` + `HighScaleWorker`). In **Cloud Serverless**, request discovery, sharded worker conversion, and KV commit are coordinated inside the edge clock tick (`request_ingest`, see [`docs/cloud/crons/request-ingest.md`](../../cloud/crons/request-ingest.md)).

## 1. Overview & Objectives
- **Job Identifier:** `log_discovery_{service_id}` (historically `sync_{service_id}`)
- **Category:** Core Ingestion & Stream Ingestion Data Plane
- **Purpose:** Continuously discovers and coordinates ingestion of new `.gz` / `.zst` log files streamed from Fastly Real-Time Log Streaming to Fastly Object Storage (FOS) under `raw/request/**/*.{zst,gz}`.
- **Why It Runs:** Log data is streamed into FOS continuously. Without discovery and ingestion, new CDN events never enter the analytics pipeline.

---

## 2. Scheduling & Cadence
- **Trigger Type:** Interval timer (`interval`)
- **Default Schedule:** Derived from `log_period`:
  - `interval_seconds = max(5, log_period)`.
- **Configurable Overrides:**
  - `provisioning.cron_sync.interval_mins` (takes top UI priority).
  - `provisioning.cron_sync.interval_seconds` (written by provisioning scripts).
  - Minimum hardcoded clamp: 5 seconds.
- **Jitter & Misfire Policy:**
  - Jitter: `None` if `interval_seconds <= 15` else `2` seconds (`runner.py`).
  - `max_instances=1`, `coalesce=True`, `misfire_grace_time=60s`.

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **Unified ClickHouse Architecture** | APScheduler + Stateless Ingest Worker (`python -m backend.high_scale.worker`) | Scans recent minute prefixes on FOS `raw/request/`, records discovered keys in PostgreSQL control-plane table (`high_scale_source_objects`), claims batches under fenced owner epochs (`HIGH_SCALE_DEFAULT_MAX_BATCH_OBJECTS = 50`, lowered to `10` on lightweight Compose profiles), writes canonical Archive Parquet to FOS (`high-scale/archive/`), and publishes verified batches to ClickHouse (`request_facts`). | Distributed PostgreSQL row locks & fenced owner epochs. Gated by `FLA_DEV_NO_CRONS=1` (`_sync_jobs()` skipped). |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Active | `POST /api/admin/sync/{service_id}` | Full access to raw ingestion status and logs. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Reads server-side ingested state; no cron interaction. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **Pre-Flight Checks:** Verify service configuration and FOS credentials. Check `FLA_DEV_NO_CRONS=1` (exits immediately if set).
   - Unlike the maintenance crons, `log_discovery` has no start-of-tick active-request gate (`should_defer_cron`).
2. **FOS LIST & Discovery (`sync.py`):**
   - Runs a single bounded pass across the trailing 2 minutes of `raw/request/` prefixes. The separate `ledger_sweep` job diffs unrecorded keys via `S3SourceObjectLister` cursor.
   - **Backfill window:** when the caller passes `start_time` and/or `end_time` (Backfill Logs, `POST /api/admin/ingest-logs`), the run instead lists every minute partition overlapping that window, using whole-hour prefixes for fully covered hours. An omitted end means now, an omitted start means 5 minutes before the end, and the end is clamped to now. Windows longer than 7 days, reversed, or unparseable fail the run with `Backfill window rejected`. The scan has a 180 s budget, which keeps it inside the next periodic pass's 5-minute lookback while it holds the `log_discovery` lease. If the budget runs out, the run ends with status `warning` and names the partition to resume from.
   - Records unseen keys in PostgreSQL `high_scale_source_objects` under `domain='request'` with object identity, size/version metadata, and `status='discovered'`. The current control-plane row does not store `originating_task` or `originating_run_id`.
   - Each newly recorded key (request or RUM) also counts Fastly's delivery as one Class A `PUT_OBJECT` in `usage_log` (function `fastly.edge`, context `fastly:log_write`), in the same transaction; a failed usage write is logged and doesn't block discovery.
   - `log_discovery` records `files_downloaded=discovered` in `cron_runs`; actual download, conversion, quarantine capture, archive upload, and ClickHouse publication run asynchronously in `HighScaleWorker`.
3. **Stateless Worker Page Pipeline (`backend/high_scale/worker.py`):**
   - Claims batches of objects (`HIGH_SCALE_MAX_BATCH_OBJECTS`, default `50` in `coordinator.py` or `10` in Docker Compose, bounded by `HIGH_SCALE_MAX_BATCH_BYTES`) under fenced owner epochs.
   - Downloads and decodes objects concurrently (`HIGH_SCALE_OBJECT_CONCURRENCY`) in memory.
   - Writes a merged, checksum-verified Archive Parquet file to FOS (`high-scale/archive/`) and registers the `ArchiveManifest` in PostgreSQL.
   - Bulk-inserts rows into ClickHouse `request_facts` as `pending`, verifies the count, flips the batch publication gate to `visible`, and acknowledges the batch sources in PostgreSQL.
4. **Adaptive Usage Refresh (`_claim_heavy_refresh`):** If `_claim_heavy_refresh(service_id)` succeeds (interval scaled dynamically as `max(60.0, 10.0 * last_refresh_cost_s)`, or on a forced run), runs `backfill_fastly_edge_writes()`, `reconcile_fastly_stats()`, and `run_usage_log_cleanup()`.
5. **Quarantine Handling:**
   - Valid rows continue ingesting when individual lines are malformed. Each bad line is captured as a separate exact-byte item under `data/services/{service_id}/quarantine/`; corrupt gzip containers are captured as one complete gzip item.
   - Metadata records request/RUM source type, original FOS key, line ordinal, byte offset/length when known, normalized error category, bounded error text, and SHA-256.
   - Quarantine is diagnostic evidence, not a re-ingest queue. PostgreSQL advisory locking serializes evidence writes and FIFO-cap enforcement (1,000 items per service).
6. **Discovery Status vs Worker Status:**
   - The discovery run records whether LIST/enqueue work succeeded and stores `files_downloaded=discovered`.
   - Download, parsing, quarantine, archive publication, and source deletion happen asynchronously in `HighScaleWorker`. Inspect `high_scale_source_objects`, archive/publication manifests, worker logs, quarantine metadata, and operational snapshots for those outcomes; they do not retroactively change the completed discovery `cron_runs` row.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **FOS S3 API Calls:** Confirm discovery LIST and worker GET/PUT/DELETE operations are attributed in PostgreSQL `usage_log`.
  - **PostgreSQL Operations:** Ledger, `ingested_files`, `cron_runs`, and outcome-counter writes use the shared instrumented metadata connection.
  - **ClickHouse Operations:** Publication and verification queries are registered through `query_registry.register("ClickHouse", ...)`.
  - **Fastly API Calls:** Reconcile calls to the Platform Metrics aggregate endpoint log latency and response codes.
- **Verification targets:**
  - Measure steady-state discovery latency and worker memory in the target deployment.
  - Worker memory ceiling: <= 2 GiB under default lightweight batch settings (`HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`).
- **Audit Checklist:**
  - Confirm zero Class A API call proliferation (validate LIST pagination).
  - Confirm the usage refresh respects the adaptive minimum interval.

---

## 7. Failure Modes & Recovery Runbooks
- **FOS Rate Limiting / 429:** botocore retries with backoff (`_fos_boto_config`: `adaptive` mode, 3 attempts). If an object still fails, the worker returns its claimed rows to `discovered` with `last_error` set (`fail_sources_batch`) so a later claim retries it, and continues other batches. The worker never writes `cron_runs`; the completed discovery row is unchanged.
- **Corrupted `.gz` File / Bad Rows:** Captures exact local evidence when possible and continues the remaining batch. Corrupt or oversized sources, and in a mixed batch any source whose dead-letter ratio exceeds the limit, are isolated and returned to `discovered` with `last_error`. Inspect `high_scale_source_objects`, worker logs and quarantine metadata for these outcomes.
- **FOS Deletion Failure:** The asynchronous deletion sweep leaves the source in place and retries on the next sweep. When a safety check refuses it (the archive copy is missing or incomplete), the sweep notes why in `last_error`, logs one warning, moves on to other objects, and tries again after an hour; `/admin/queue` lists these files.

### Quarantine retention and admin surface
- The cap is 1,000 items per service, shared by malformed lines and corrupt gzip items.
- There is no age-based expiry and no configurable override. New writes enforce the cap immediately by evicting oldest individual items.
- Evidence is admin-only. Analysts are denied by backend authorization, regardless of UI visibility.
- `GET /api/admin/quarantine/summary` reports item/byte counts, request/RUM counts, category counts, and time extents. `GET /api/admin/quarantine/download/{item_id}` streams exact bytes with a 50 MiB limit. `POST /api/admin/quarantine/purge` purges one item via `item_id` or all items when omitted.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Trigger Ingestion:** `POST /api/admin/sync/{service_id}` (supports `?force=true`).
- **Inspect Live Progress:** `GET /api/cron-runs/{run_id}/stream` (SSE stream).
- **Inspect Status:** `GET /api/sync-status?service_id={service_id}` and `/admin/clickhouse`.

---

## 9. Verification Checklist
- 1. Trigger `POST /api/admin/sync/{service_id}` with synthetic `.gz` files in FOS; verify HTTP 200 response.
- 2. Confirm discovery execution records in `cron_runs` with status `success` and non-zero `files_downloaded` when unseen keys are found.
- 3. Verify the PostgreSQL `usage_log` table attributes FOS Class A LIST and Class B GET calls to `cron.log_discovery`.
- 4. Wait for worker publication, then confirm rows are queryable via `POST /api/dashboard/bundle`.
- 5. Confirm the adaptive usage-log phase runs no more often than its calculated throttle permits.
- 6. Under `FLA_DEV_NO_CRONS=1`, verify job does not register or execute.
- 7. Verify source objects transition `discovered → claimed → acknowledged` in the PostgreSQL control plane and publish visibly in ClickHouse.
- 8. Verify malformed-line and corrupt-gzip outcomes through worker/control-plane state and quarantine evidence, including cap eviction, private downloads, and analyst denial.
