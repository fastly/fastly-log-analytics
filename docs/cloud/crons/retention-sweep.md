# retention_sweep

Deletes whole expired hour folders, and expired day-level files (`compact=`, `day_bundle=`, `partial=`), from each processed and summary dataset. Every dataset keeps its own resumable generation in KV.

## Purpose

Applies per-dataset retention limits:
- `log_retention_days` to `processed/request/`
- `rum_retention_days` to `processed/rum/`
- the per-kind operational retention to `processed/ops/{kind}/`
- `log_retention_days` to the request summaries and summary bundles (including CMCD), and `rum_retention_days` to the RUM summary bundles

A value of `0` means keep forever.

### Settings

These follow v3. Each install sets them in the provisioning wizard (Storage step, Data Retention Policy) and changes them later in Logging settings (General Settings):

| Setting | Default | Range | UI label |
|---|---|---|---|
| `delete_after` | on | bool | Auto-Delete Raw Logs |
| `log_retention_days` | 30 | 0–3650, 0 = forever | Request Log Retention |
| `rum_retention_days` | 30 | 0–3650, 0 = forever | RUM Telemetry Retention |
| `log_period` | 60 s | 60–3600 s | Log Period |
| `rum_log_period` | 300 s | 60–3600 s | RUM Log Period |

The UI offers v3's choices: 1, 3, 7, 14, 30, 90, 180 or 365 days, or Forever.
- `Provision` (`admin/model.rs`) accepts `delete_after` and both retention fields and rejects retention above 3,650 days (`deserialize_retention`, `MAX_RETENTION_DAYS`).
- `PATCH /api/admin/services/{sid}` saves them, and `validate_service` (`admin/mod.rs`) enforces the same bound.
- Provisioning copies the input fields (`provision`, `admin/mod.rs`).
- The auto-delete switch appears only when request logging is enabled; when enabled, converted `raw/rum/` objects are also deleted by [`raw_delete`](raw-delete.md) (RUM ingest runs with `defer_deleteq: true`, like request ingest).

## Why it exists

Without it, FOS storage would grow without bound. This retention sweep replaces High-Scale's `expire` job and removes whole folders, so listing-based manifests reflect deletions immediately without rewriting files.

## How it works

**Trigger** (`sweep_stage`, `admin/logs.rs`)
1. On its round-robin turn in the stage worker ([stage-worker.md](stage-worker.md)), require `reserve + 3` calls, where `reserve` is `STAGE_CALL_RESERVE` (12). If there is room, read KV `retention:state` (which stores `last_sweep = {at, complete, next}` and `purge_pending`).
2. The sweep is due if any of these hold:
   - there is no `last_sweep`;
   - `complete` is false;
   - at least 6 h have passed since `at` (`SWEEP_INTERVAL_S`, `ingest/retention.rs`).
3. If due, run `retention_sweep_from_state(store, settings, reserve, None, next, ...)`. An unfinished sweep resumes at the first unfinished dataset.
4. On success, deleted keys are written as `ingest_files` rows with `status = parquet_deleted` (`write_parquet_deleted_logs`), and `last_sweep` (`{at, complete: !more_pending, next}`) is saved back into `retention:state` in the same CAS (`admin_cas_gen`).

**Sweep** (`retention_sweep_from_state`)
- A sweep that starts at dataset 0 (not a resumed one) first retires expired request-catalog entries (`catalog::retire_reserving`, needs `room(5)`). While retired entries are still in their grace period, the `request`, `summary:request` and `summary_bundle:request` datasets are skipped and the sweep stays unfinished.
- After the first dataset that deleted something, the sweep stops once the execution has used 700 ms of vCPU (`VCPU_STOP_MS`).
- Before its first delete the sweep records `purge_pending` inside `retention:state` via `admin_cas_gen` (without pre-writing `datasets`). At the end, while `purge_pending` is set, it purges the surrogate key `fla-fos-{sid}` on the front service (`purge_edge`) and clears `purge_pending` in the final `retention:state` CAS, so no expired object is still served from the edge. A missing front service id or token is logged and not retried until the next sweep; an API error leaves `purge_pending` set and the sweep unfinished.

**Datasets** (`datasets`, `ingest/retention.rs`)
- `request` and `rum`, then `ops:{kind}` for each `LogKind`, then `summary:request`, `summary_bundle:request`, `summary_bundle:cmcd_summary`, `summary:cmcd_summary` (all with `log_retention_days`), `summary_bundle:rum` (`rum_retention_days`), `bloom:request` (`log_retention_days`), `bloom:rum` (`rum_retention_days`) and `ops:ingest_billing` (the `ingest_files` retention; see [log-compact.md](log-compact.md#billing-rollup)). New datasets are added at the end so stored resume indexes keep naming the same datasets.
- Ops days come from `retention_days_by_kind`. If a kind has no entry, `default_retention_days` applies: `admin_audit` 365; `cron_runs`, `ingest_files`, `platform_errors`, `fos_usage`, and `storage_inventory` 30; `api_telemetry` 14. Retired historical `cron_ticks` files keep their legacy 14-day default.
- Datasets with 0 days are skipped.

**Per dataset** (`sweep_dataset`, `ingest/retention.rs`)
1. Read KV `retention:{name}` = `{generation, cutoff_ts, cursor, pending, done, updated}`.
2. Compute `cutoff = floor_hour(now − days)`. The generation is `name@YYYY-MM-DD`, from the cutoff's day.
   - A different generation restarts discovery from the beginning, carrying over any `pending` keys.
3. Delete any `pending` keys first (`delete_keys`: DeleteObjects, with the worker fallback if enabled). Persist the result. Failures stay pending, and the dataset reports itself unfinished.
4. LIST 1,000 keys from `cursor`. A key is expired if its folder ends at or before the cutoff (`folder_end`):
   - an `hour=`, `hour_bundle=HH-` or `open_bundle=HH-` folder ends at hour + 1 h;
   - a `compact=`, `day_bundle=` or `partial=` file under `day=` ends at day + 1;
   - keys may sit under a `sha256=` folder, and under `processed/rum/` only the `client_vitals`, `client_errors` and `summary` subfolders count. Keys outside the `year=/month=/day=` layout are never deleted.
   - The first LIST of `processed/request/` starts after `cmcd_summary0`, skipping the `cmcd_summary*` folders that have their own datasets.
5. Discovery is `done` when there is no next page, or when the page reaches a live folder. Summary bundles and `processed/rum/` are not ordered by time, so for them only the last page ends discovery.
6. Make the expired keys `pending`, then loop: the next pass deletes them.
   - Progress is kept in memory and written once per dataset on the way out, by one CAS against the generation read at the start. A lost CAS raises `retention_state_conflict`. A KV read right after a write can return the old generation, so a second CAS in the same execution could lose to the first.
   - If the execution stops before that write, the next run re-LISTs from the stored cursor; keys already deleted are gone from the LIST.
   - Every step is gated by `room(n)`: the 40 s wall guard plus enough calls above the reserve.

**Outputs:** FOS objects deleted, `fos_usage` delete records, `ingest_files` `parquet_deleted` rows, an edge purge of the front service, and `retention:*` KV state.

## Roles and permissions

Admin only. The manual sweep endpoint is audited. Retention days are edited by admins: service fields through the service settings, ops kinds through `PATCH /api/admin/operational-logging`.

## Manual triggers and admin controls

- `POST /api/admin/logs/sweep` (`sweep`, `admin/logs.rs`):
  - Returns 409 `data_reset_in_progress` while a data reset is fencing the service.
  - Runs a sweep with a fresh wall clock, resuming at `next` when the last sweep was unfinished (otherwise from dataset 0), keeping `max(STAGE_CALL_RESERVE, AUDIT_TAIL)` calls. It writes the `parquet_deleted` rows when 4 calls above the audit tail remain and persists `last_sweep` inside `retention:state`.
  - Returns `{deleted, failed, bytes, more_pending, datasets, backend_calls}`. Returns 502 on error.
  - Audited as `log_retention_sweep_requested`. It writes no `cron_runs` row.
  - No page sends it today. The Cloud adapter maps `POST /api/admin/metadata-cleanup` with `action: "sweep_retention"` to it (`frontend/lib/cloud-engine/adapter.ts`, `sweepRetention` in `telemetry/admin.ts`).
- `GET /api/admin/logs/status` returns `last_sweep` (`status`, `admin/logs.rs`).

## Telemetry

- Each `cron_runs` row (`cron_kind = retention_sweep`, buffer `{run_id}-maint`) records:
  - `deleted_files`
  - `bytes_written`, which here means bytes found expired
  - `more_pending`
  - `details_json = {datasets: [{dataset, retention_days, complete, deleted, failed}], failed}`
- The outcome is `done`, `partial` or `error`. No row is written when no sweep is due; a due sweep writes a row even when nothing expired, so the 6-hour cadence shows.
- `report.logs` (`retention.delete_failed`, `retention.purge_failed` and the worker logs) is not written anywhere.

## Constraints and gotchas

**Cost**
- The `retention:state` GET costs 1 call in the stage execution whenever the turn reaches the sweep, even when no sweep is due.
- Each dataset costs 1 LIST per page and 1 DeleteObjects POST per page with expired keys (more with the worker fallback); dataset progress, `last_sweep`, and `purge_pending` share `retention:state`.
- A sweep that deletes anything adds the `purge_pending` CAS (`admin_cas_gen` to avoid a reread) and the edge purge API call, clearing `purge_pending` in the final `retention:state` CAS.

**Cadence**
- A finished generation is not rescanned until the cutoff day changes. Folders that expire later the same UTC day therefore wait until the next day's generation, even though the sweep runs every 6 h.
- **v3 / High-Scale equivalents:** [Retention](../../cron/README.md#42-retention) (`HighScaleArchiveExpirer` + ClickHouse table `TTL`s) covers request/RUM data expiry; [`metadata-cleanup.md`](../../cron/jobs/metadata-cleanup.md) covers operational table pruning. (`share-audit-purge` is High-Scale only; Cloud retains `admin_audit` Parquet via this sweep.)

## Tests

`compute/cloud/tests/ingest/` (`catalog_and_retention.rs`, `sweep_and_api.rs`):
- `sweep_deletes_whole_hour_folders_older_than_each_datasets_cutoff`
- `sweep_keeps_expired_day_compaction_only_when_its_day_is_still_inside_retention`
- `sweep_persists_each_batch_before_deleting_and_resumes_after_a_crash`
- `failed_keys_stay_pending_and_a_completed_generation_is_not_rescanned`
- `shortening_retention_starts_a_new_generation_from_the_beginning`
- `sweep_and_reconcile_endpoints_run_on_demand_and_are_audited`
- `ticks_delete_converted_raw_objects_and_sweep_every_six_hours`
- `the_retention_sweep_still_runs_on_ticks_with_a_compaction_backlog`
- `retention_loops_stop_at_the_wall_and_resume`

## Notes

- `fos_usage` retention uses the `LogKind` default (30 days unless overridden under `retention_days_by_kind` via `PATCH /api/admin/operational-logging`). A manual sweep (`POST /api/admin/logs/sweep`) writes no `cron_runs` row.

## Code

- `compute/cloud/src/ingest/retention.rs`: `SWEEP_INTERVAL_S`, `VCPU_STOP_MS`, `STAGE_CALL_RESERVE`, `STATE_KEY`, `LastSweep`, `SweepReport`, `SweepState`, `datasets`, `folder_end`, `retention_sweep`, `retention_sweep_from`, `retention_sweep_from_state`, `last_sweep_of`, `purge_edge`, `sweep_dataset`.
- `compute/cloud/src/ingest/catalog.rs`: `retire_reserving`.
- `compute/cloud/src/admin/logs.rs`: `sweep` (endpoint), `sweep_stage`, `write_parquet_deleted_logs`.
- `compute/cloud/src/admin/model.rs`: `Provision`, `MAX_RETENTION_DAYS`, `deserialize_retention`.
- `compute/cloud/src/telemetry/mod.rs`: `LogKind::default_retention_days`, `OperationalLogSettings` (defaults and validation).
