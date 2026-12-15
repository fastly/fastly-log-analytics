# delete_data

Admin-initiated, fenced background job that clears a service's ingested request and RUM Parquet datasets, summary bundles, NGWAF bot summaries, and KV watermarks/state cleanly across multiple `flp-worker` executions (`reset:delete_data`).

> **High-Scale Edition:** Deleting service data in High-Scale runs synchronously with SSE streaming via `POST /api/admin/reset-logs` (`reset-rum`), truncating ClickHouse partitions and removing PostgreSQL metadata / FOS Archive objects (`docs/pages/admin/overview.md`).

## How it works

- **Trigger & priority (`admin/reset.rs`, `admin/logs.rs`):** Started on demand by an admin from `/admin` (`Delete Data` action -> `cloudDeleteData`). On `/_internal/stage` (`stage-worker.md`), `reset::reset_stage` runs **before** the round-robin maintenance rotation whenever a `reset:delete_data` job is active (and sets `delete_pending: true` when stopped only by its execution budget so the tick keeps scheduling immediately).
- **Fencing (`reset::fencing`):** Records `reset_cas_at` on watermarks/catalog heads with `retirement_grace_until` (`DELETE_GRACE_S` margin) so live/in-flight readers are fenced cleanly before old objects are removed. While fencing is active, `retention_sweep`, `storage_reconcile`, `summary_bundle`, and `ngwaf_bots` skip their turns.
- **Resumable cleanup & edge purge:** Tracks per-dataset cursors (`cursors`), deleted file/byte counters, retryable CDN surrogate purges (`purge_pending`), and up to `MAX_MESSAGES = 50` progress lines inside KV `reset:delete_data` (`ResetJob`). Writes a `cron_runs` row with `cron_kind = "delete_data"`.

## Tests & Code

- Tests: `compute/cloud/tests/service_jobs/delete_data.rs`.
- Code: `compute/cloud/src/admin/reset.rs`, `compute/cloud/src/admin/logs.rs`.
