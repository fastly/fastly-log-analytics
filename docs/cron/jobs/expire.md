# Background Job Specification: `expire_{service_id}` *(Retired APScheduler Job)*

> **Edition Availability & Status:**
> - **High-Scale:** The standalone `expire_{service_id}` APScheduler job was retired and removed from [`backend/cron/scheduler/runner.py`](../../../backend/cron/scheduler/runner.py). In current `v3.0.0-beta1` High-Scale deployments, Archive Parquet expiration runs continuously inside the stateless worker loop (`HighScaleWorker._run_deletion_sweeps` via `HighScaleArchiveExpirer`, `<= 30s` cadence with `MARGIN_DAYS = 1` safety margin), and ClickHouse serving tables `TTL` (`request_facts`, `rum_vitals_facts`, `rum_error_facts`) expire partitions automatically via native ClickHouse `TTL`s.
> - **Cloud Serverless:** Handled by the `retention_sweep` stage on the Compute stage worker ([`docs/cloud/crons/retention-sweep.md`](../../cloud/crons/retention-sweep.md)), which deletes expired `processed/request/`, `processed/rum/`, and `processed/ops/{kind}/` folders every 6 hours.

## 1. Overview & Objectives
- **Historical Job Identifier:** `expire_{service_id}` (superseded by `HighScaleArchiveExpirer` + ClickHouse `TTL`)
- **Category:** Data Retention & Archive Cost Reclamation
- **Purpose:** Documents the two current retention mechanisms that replaced this scheduler job: native ClickHouse table TTLs prune serving data, while `HighScaleArchiveExpirer` removes expired FOS Archive Parquet artifacts and marks their PostgreSQL manifests expired.
- **Why It Runs:** ClickHouse and the rebuild archive have separate lifecycles. ClickHouse applies its configured TTL independently; the worker keeps Archive Parquet through the matching retention window plus a one-day margin before deleting it.

---

## 2. Scheduling & Cadence
- **High-Scale Runtime Schedule:** No APScheduler job is registered. `HighScaleWorker._run_deletion_sweeps` ([`backend/high_scale/worker.py`](../../../backend/high_scale/worker.py)) invokes `HighScaleArchiveExpirer` on its `<= 30s` deletion-sweep cadence, while ClickHouse enforces per-table `TTL` policies natively.
- **Configurable Overrides:**
  - `provisioning.cron_sync.data_retention_days` (`0` = retain request archives forever).
  - `provisioning.cron_sync.rum_retention_days` (`0` = retain RUM archives forever; defaults to request retention).

---

## 3. Architecture Execution Matrix
| Component | Execution Engine | Data Path | Concurrency & Locks |
|---|---|---|---|
| **ClickHouse serving data** | Native MergeTree TTL | Prunes expired `request_facts`, `rum_vitals_facts`, and `rum_error_facts` data according to table TTL configuration. | ClickHouse-managed; no APScheduler job or `cron_runs` lease. |
| **FOS Archive Parquet** | `HighScaleWorker._run_deletion_sweeps` / `HighScaleArchiveExpirer` | Selects expirable `high_scale_archive_manifests`, deletes archive artifacts, then marks `archive_expired_at`. | Worker sweep, bounded by its per-pass limit; failures remain eligible for a later sweep. |

---

## 4. Role & Permissions Matrix
| Role | Job State | Manual API Trigger | Data Visibility |
|---|---|---|---|
| **Admin (`read_write`)** | Worker and ClickHouse retention active | Retention configuration and storage inspection endpoints | Retention and storage status in Admin UI. |
| **Analyst (Remote Share)** | N/A | Blocked (403) | Reads server-side ClickHouse state; no cron interaction. |

---

## 5. Execution Lifecycle & Step-by-Step Logic
1. **ClickHouse TTL Pruning:**
   - ClickHouse table TTLs independently prune expired request and RUM serving rows. The retired `expire` job does not issue ClickHouse retention statements.
2. **Archive Retention Selection:**
   - `HighScaleArchiveExpirer` maps `data_retention_days` to the request archive and `rum_retention_days` to the RUM archives, adding `MARGIN_DAYS = 1`.
   - *Crucial Rule:* A setting of `0` means **keep forever**.
3. **FOS Archive Unlinking:**
   - Unlinks expired archive Parquet objects from `s3://{bucket}/high-scale/archive/` (`HIGH_SCALE_ARCHIVE_PREFIX`) and marks their manifest rows expired in PostgreSQL.
4. **Quarantine Consistency (Local Metadata Only):**
   - Quarantine evidence is local-only, has no age-based expiry, and is capped at 1,000 items per service during ingestion writes. This job does not perform quarantine eviction.
5. **Telemetry & Log Recording:**
   - FOS delete usage is flushed through the worker's storage-usage path. This worker operation does not create an `expire` row in `cron_runs`.
   - Worker logs identify archive-expiry failures; failed manifests are left unexpired for a later sweep.

---

## 6. Telemetry, Timing & Query Audit Contract
- **Instrumentation to verify:**
  - **FOS S3 Deletes:** Confirm archive delete calls are reflected in PostgreSQL `usage_log`.
  - **ClickHouse TTL:** Inspect table TTL definitions and retained partitions directly; there is no scheduler-issued retention query to find in `cron_runs`.
- **Bounded execution:**
  - Each worker sweep uses a configured item limit and retries remaining or failed manifests on later sweeps.
- **Audit Checklist:**
  - Verify `data_retention_days = 0` never deletes historical logs.
  - Verify expired archive objects are unlinked, recorded in `usage_log`, and marked with `archive_expired_at`.

---

## 7. Failure Modes & Recovery Runbooks
- **S3 403 / Access Denied on Delete:** The worker logs the specific S3 error and retries the manifest on a later sweep; verify FOS access key permissions.
- **ClickHouse TTL Delay:** Inspect ClickHouse TTL/merge status independently; archive expiration uses the configured retention plus margin and does not drive ClickHouse pruning.

---

## 8. Manual Trigger Endpoints & Admin Controls
- **Inspect Status:** `GET /api/sync-status?service_id={service_id}` and `/admin/clickhouse`.

---

## 9. Verification Checklist
- 1. Confirm no `expire_{service_id}` APScheduler job is registered.
- 2. Confirm FOS Class A delete requests are recorded in PostgreSQL's `usage_log` when archive artifacts expire.
- 3. Confirm successfully deleted manifests receive `archive_expired_at`; failed deletes remain eligible for a later worker sweep.
- 4. Confirm ClickHouse TTLs prune serving data independently of worker archive expiration.
