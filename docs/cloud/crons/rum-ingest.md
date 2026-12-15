# rum_ingest

Converts settled/available raw zstd NDJSON RUM beacon objects in `raw/rum/` into dual-domain Parquet window files under `processed/rum/client_vitals/` and `processed/rum/client_errors/` using the same sharded coordinator and worker pipeline as [`request_ingest`](request-ingest.md).

> **High-Scale Edition:** Runs via [`rum_discovery_{service_id}`](../../cron/jobs/rum-discovery.md) + stateless worker decoding (`backend/high_scale/`) into ClickHouse `rum_vitals_facts` and `rum_error_facts`, recovered by [`ledger_rum_sweep_{service_id}`](../../cron/jobs/ledger-rum-sweep.md).

## How it works

- **Trigger & grace (`admin/schedule.rs`, `admin/mod.rs`):** Runs on `/_tick` when RUM is enabled (`rum.enabled == true`), once per `rum.log_period` (at least `MIN_LOG_PERIOD = 60` s) after `rum_grace_s = 12` s (`INGEST_GRACE_S = 12`), or while `more_pending` is set.
- **Zero settle holdback (`ingest/mod.rs`, `ingest/coordinator.rs`):** Fastly writes immutable `raw/rum/` objects on completion, so `rum_ingest` skips the 120 s `SETTLE_S` holdback (`settle_s = 0` for normal RUM discovery) and converts newly landed objects immediately on close. Out-of-order POP uploads within the recent `settle_s` lookback are deduplicated via `rum_recent_candidates` / `RUM_RECENT_DONE_FIELD` on `ingest:rum:watermark`. (Manual backfills and closed-hour `summary_bundle` still honor `settle_s`.)
- **Dual-domain conversion (`ingest/worker.rs`, `ingest/rum.rs`):** One `raw/rum/` object can carry both Core Web Vitals and JS runtime error beacons; workers emit outputs per table (`client_vitals`, `client_errors`) inside the same shard plan.
- **Deletion queue (`raw_delete`):** `dispatch` (`admin/mod.rs`) runs `rum_ingest` with `defer_deleteq: true`, so a clean commit hands its `ingest:deleteq:` record for the converted `raw/rum/` keys to the same tick's inline raw delete instead of writing it to KV first; otherwise the record goes to KV for [`raw_delete`](raw-delete.md). With `delete_after` off, raw delete keeps the raw objects and only consumes the queue records.
- **Status & live badge:** Writes `cron_runs` rows (`cron_kind = "rum_ingest"`), updates `last_rum_sync_at` -> `sync_status.rum.last_sync_at` (merging `cron_state.jobs.rum.last_run`), and triggers `/api/ingest/events` (`event: rum`) so the header `SyncStatusBadge` refreshes live.

## Tests & Code

- Tests: `compute/cloud/tests/ingest/rum_and_wire_formats.rs`, `compute/cloud/tests/ingest/freshness.rs`.
- Code: `compute/cloud/src/admin/schedule.rs`, `compute/cloud/src/admin/mod.rs`, `compute/cloud/src/ingest/coordinator.rs`, `compute/cloud/src/ingest/mod.rs`.
