# retention_sweep

Deletes whole expired hour folders, and expired day-level `compact=` files, from each processed dataset. Every dataset keeps its own resumable generation in KV.

## Purpose

Applies Q17 retention:
- `log_retention_days` to `processed/request/`
- `rum_retention_days` to `processed/rum/`
- the per-kind operational retention to `processed/ops/{kind}/`

A value of `0` means keep forever.

### Settings

These follow v3. Each install sets them in the provisioning wizard (Storage step, Data Retention Policy) and changes them later in Logging settings (General Settings):

| Setting | Default | Range | UI label |
|---|---|---|---|
| `delete_after` | on | bool | Auto-Delete Raw Logs |
| `log_retention_days` | 30 | 0–3650, 0 = forever | Request Log Retention |
| `rum_retention_days` | 30 | 0–3650, 0 = forever | RUM Telemetry Retention |
| `log_period` | 60 s | 1–3600 s | Log Period |
| `rum_log_period` | 300 s | 1–3600 s | RUM Log Period |

The UI offers v3's choices: 1, 3, 7, 14, 30, 90, 180 or 365 days, or Forever.
- `Provision` (`admin/model.rs:342-353`) accepts the three retention fields and rejects retention above 3,650 days.
- `PATCH /api/admin/services/{sid}` saves them, and `validate_service` (`admin/mod.rs:670`) enforces the same bound.
- Provisioning copies the input fields (`admin/mod.rs:1010-1012`).
- The auto-delete switch appears only when request logging is enabled; when enabled, `rum_ingest` also enqueues converted `raw/rum/` objects onto `ingest:deleteq:` (`defer_deleteq: true`) for [`raw_delete`](raw-delete.md).

## Why it exists

Without it, FOS storage would grow without bound. The master plan answers Q17 with a retention sweep, and it replaces v3's `expire` job. The sweep never rewrites files: it removes whole folders, so the listing-based manifests reflect the deletion immediately.

## How it works

**Trigger** (`sweep_stage`, `admin/logs.rs:899-955`)
1. On its round-robin turn in the stage worker ([stage-worker.md](stage-worker.md)), check `enough(5)` (`TAIL 3 + 5` calls). If there is room, read KV `retention:last_sweep` = `{at, complete, next}`.
2. The sweep is due if any of these hold:
   - there is no record;
   - `complete` is false;
   - at least 6 h have passed since `at` (`SWEEP_INTERVAL_S`, `retention.rs:27`).
3. If due, run `retention_sweep_from(store, settings, TAIL, None, next)`. An unfinished sweep resumes at the first unfinished dataset.
4. Afterwards, `note_sweep` CASes `{at, complete: !more_pending, next}`. The CAS result is ignored (`logs.rs:452-460`).

**Datasets** (`datasets`, `retention.rs:513-554`)
- `request` and `rum`, plus `ops:{kind}` for each `LogKind`.
- Ops days come from `retention_days_by_kind`. If a kind has no entry, `default_retention_days` applies: `admin_audit` 365; `cron_runs`, `ingest_files`, `platform_errors`, `fos_usage`, and `storage_inventory` 30; `api_telemetry` 14. Retired historical `cron_ticks` files keep their legacy 14-day default.
- Datasets with 0 days are skipped (`retention.rs:639`).

**Per dataset** (`sweep_dataset`, `retention.rs:789-911`)
1. Read KV `retention:{name}` = `{generation, cutoff_ts, cursor, pending, done, updated}`.
2. Compute `cutoff = floor_hour(now − days)`. The generation is `name@YYYY-MM-DD`, from the cutoff's day.
   - A different generation restarts discovery from the beginning, carrying over any `pending` keys.
3. Delete any `pending` keys first (`delete_keys`: DeleteObjects, with the worker fallback if enabled). Persist the result. Failures stay pending, and the dataset reports itself unfinished.
4. LIST 1,000 keys from `cursor`. A key is expired if its folder ends at or before the cutoff (`folder_end`, `559-598`):
   - an hour folder ends at hour + 1 h;
   - a `compact=` file under `day=` ends at day + 1.
5. Discovery is `done` when there is no next page, or when the page reaches a live folder.
6. Persist the expired keys as `pending` **before** deleting them. Then loop.
   - Each persist is a CAS plus a re-read. A lost CAS raises `retention_state_conflict`.
   - Every step is gated by `room(n)`: the 40 s wall guard plus enough calls.

**Outputs:** FOS objects deleted, `fos_usage` delete records, and `retention:*` KV state.

## Roles and permissions

Admin only. The manual sweep endpoint is audited. Retention days are edited by admins: service fields through the service settings, ops kinds through `PATCH /api/admin/operational-logging`.

## Manual triggers and admin controls

- `POST /api/admin/logs/sweep` (`logs.rs:414-450`):
  - Runs a full sweep from dataset 0, with reserve 0 and a fresh wall clock, then calls `note_sweep`.
  - Returns `{deleted, failed, bytes, more_pending, datasets, backend_calls}`. Returns 502 on error.
  - Audited as `log_retention_sweep_requested`. It writes no `cron_runs` row.
  - No page sends it today. The Cloud adapter maps `POST /api/admin/metadata-cleanup` with `action: "sweep_retention"` to it (`frontend/lib/cloud-engine/adapter.ts:1610-1612`).
- `GET /api/admin/logs/status` returns `last_sweep` (`logs.rs:174-187`).

## Telemetry

- Each `cron_runs` row (`cron_kind = retention_sweep`, buffer `{run_id}-maint`) records:
  - `deleted_files`
  - `bytes_written`, which here means bytes found expired
  - `more_pending`
  - `details_json = {datasets: [{dataset, retention_days, complete, deleted, failed}], failed}`
- The outcome is `done`, `partial` or `error`. No row is written when the sweep did nothing.
- `report.logs` (`retention.delete_failed` and the worker logs) is not written anywhere.

## Constraints and gotchas

**Cost**
- The `retention:last_sweep` GET costs 1 call in the stage execution whenever the turn reaches the sweep, even when no sweep is due.
- Each page costs 1 LIST, plus a CAS and GET to persist, then 1 delete POST, plus a CAS and GET.

**Cadence**
- A finished generation is not rescanned until the cutoff day changes. Folders that expire later the same UTC day therefore wait until the next day's generation, even though the sweep runs every 6 h.
- **v3 / High-Scale equivalents:** [`expire.md`](../../cron/jobs/expire.md) (`HighScaleArchiveExpirer` + ClickHouse table `TTL`s) covers request/RUM data expiry; [`metadata-cleanup.md`](../../cron/jobs/metadata-cleanup.md) covers operational table pruning. (`share-audit-purge` is High-Scale only; Cloud retains `admin_audit` Parquet via this sweep.)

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

- `compute/cloud/src/ingest/retention.rs:27`, `490-616`: interval, report, state, `datasets`, `folder_end`, `retention_sweep`.
- `compute/cloud/src/ingest/retention.rs:619-702`: `retention_sweep_from`.
- `compute/cloud/src/ingest/retention.rs:789-911`: `sweep_dataset`.
- `compute/cloud/src/admin/logs.rs:28`, `414-460`, `899-955`: key, endpoint, `note_sweep`, wiring.
- `compute/cloud/src/telemetry/mod.rs:164-170`, `1265-1293`: defaults and validation.
