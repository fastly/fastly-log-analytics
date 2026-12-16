# delete_history

An admin-started, resumable job that deletes one operational log kind's Parquet history older than N days, or all of it, then purges that kind from the front CDN.

## Purpose

Lets an admin remove operational log history on demand, for example after a noisy incident or before a demo. It covers one `LogKind` under `processed/ops/{kind}/`. Request and RUM data are out of scope.

## Why it exists

Scheduled retention only removes data once it ages past the configured cutoff. Destructive ad-hoc history deletion runs strictly on demand and never on a schedule. A deletion can span thousands of objects, more than one Compute execution's 32 calls, so the job persists its own state and the tick finishes whatever the request could not.

## How it works

**Start** (`POST /api/admin/logs/delete-history`, `delete_history` in `admin/logs.rs`)
1. The body is `{kind, older_than_days}`. `kind` is any `LogKind`. `older_than_days` is 1–3650 (`MAX_HISTORY_DAYS`) or `null`. Anything else returns 400 `invalid_input`.
2. Read KV `logs:delete_history` (`JOB_KEY`). An incomplete job returns 409 `history_job_in_progress`.
3. Compute the cutoff:
   - with N days: `floor_hour(now − N days)`;
   - with `null`: `floor_hour(now) + 2 h`, so the current and next hour are included.
4. CAS-create the job `{kind, older_than_days, cutoff_ts, status: "deleting", actor, started_at, updated_at, deleted, error}` (`HistoryJob`). A lost CAS also returns 409.
5. Run `step_history` once inside the request, with reserve 0 and a fresh wall clock. Return `{job}`.

**Step** (`step_history`, `admin/logs.rs`)
1. **`deleting`**, if `room(3)`: run `retention::history_sweep(store, kind, cutoff_ts, …)` (`ingest/retention.rs`).
   - This is the retention core with fixed state key `history:{kind}` and generation `history:{kind}@{cutoff}`. It lists, persists pending keys, then deletes via DeleteObjects or the fallback.
   - When nothing is pending, `kv_delete history:{kind}` and set status `purging`.
2. **`purging`**, if `room(3)`: read config `front_service_id` and the Fastly token secret named by `service.fastly_token_ref`. Then POST `/service/{front}/purge/fla-fos-ops-{kind}` to the Fastly API.
   - 2xx sets status `complete`.
   - Any other status sets `error = purge_status_N` and leaves the job in `purging`.
3. CAS the job only if status, `deleted` or `error` changed.

**Tick continuation** (`history_stage`, `admin/logs.rs`)
- Delete-history runs on its round-robin turn in the stage worker ([stage-worker.md](stage-worker.md), `history_stage`, dispatched from `maintenance_stage` in `admin/logs.rs`).
- If `enough(4)`, read the job. If it is not `complete`, run `step_history` with reserve `TAIL` (3).

**State:** KV `logs:delete_history` and `history:{kind}`. FOS objects are deleted. The front-service surrogate key is purged.

## Roles and permissions

Admin only (`/api/admin/*` is admin-gated and routed in `Shell::route`, `shell.rs`). The start is audited as `log_history_delete_started`, with target `{kind}:older_than_days={N}` or `{kind}:all`. Tick steps are not audited separately.

## Manual triggers and admin controls

- `POST /api/admin/logs/delete-history` starts the job. On Cloud the shared pages reach it through the adapter with no `older_than_days`: the `/logs` purge (`DELETE /api/cron-runs`, `frontend/app/logs/_sections/useLogsPageState.ts`) starts a `cron_runs` job (`dispatchCloudRequest`, `frontend/lib/cloud-engine/adapter.ts`), and the `/admin/usage-log` purge (`DELETE /api/admin/usage-log`) starts a `fos_usage` job (`cloudAdminWire`, `frontend/lib/cloud-engine/admin-wire.ts`).
- `GET /api/admin/logs/status` returns the job (`status`, `admin/logs.rs`).
- `POST /api/cron-runs/trigger` advances a running job right away.
- The job cannot be cancelled. Once it completes, a new one can be started.

## Telemetry

- A `cron_runs` row with `cron_kind = "delete_history"`, in buffer `{run_id}-maint`, is written for every tick step. Its fields:
  - `deleted_files`
  - `more_pending`
  - outcome `partial`, `done` or `error`
  - `error`
  - `details_json = {kind, status}`
- The step run inside the request writes no row.

## Constraints and gotchas

**Budget and cost**
- Whenever the turn reaches delete-history, the stage execution spends 1 call reading `logs:delete_history`, even when no job exists.
- A purge costs 1 Fastly API call. Reading the token adds a secret read on first use.

**Wall time**
- `step_history`'s own `room` checks only calls. The sweep inside it also stops at the 40 s wall guard (`Store::within_wall` in `history_sweep`, `ingest/retention.rs`).
- The Fastly API timeout is clipped to the remaining tick time (`transport::request_timeout`).

**Errors and lost state**
- If the in-request step fails, the response includes the error but the error is not persisted.
- If the purge keeps failing, for example because the token is missing, the job stays `purging`. It retries every tick and blocks any new job.

**Scope**
- Only FOS files and the CDN copy are removed. Rows still buffered in Core Cache or the KV outbox for that kind are untouched. They land in a later flush, and for best-effort kinds `clear-cache` drops them.
- With `null`, newly flushed files in the current hour are deleted too, because the cutoff is now + 2 h. Files flushed after the job completes stay.

**Machinery**
- This is a bespoke KV job. It does not use the `job:<id>` engine (`route` and `step` in `admin/mod.rs`), and its row is not `cron_kind = job_step`.

## Failure modes and recovery

- **Crash mid-sweep:** `history:{kind}` keeps the pending keys and cursor, and the next tick resumes (`history_sweep_deletes_one_kind_up_to_its_fixed_cutoff_and_resumes`).
- **Purge failure:** retried every tick until 2xx. Fix the token or `front_service_id`.
- **A second request while a job runs:** 409.

## Tests

`compute/cloud/tests/ingest/sweep_and_api.rs` and `catalog_and_retention.rs`:
- `history_sweep_deletes_one_kind_up_to_its_fixed_cutoff_and_resumes`
- `history_sweep_with_a_future_cutoff_clears_the_whole_kind`
- `delete_history_runs_as_a_resumable_job_ending_in_one_front_purge`
- `delete_history_refuses_a_second_job_and_resumes_from_the_tick`

## Notes

- For full dataset deletion of request/RUM logs, see [delete-data.md](delete-data.md). `delete_history` uses its bespoke KV job `logs:delete_history` (rather than the `job:<id>` provisioning/reconcile engine) and covers `processed/ops/{kind}/` only.
- In High-Scale, metadata table trimming runs via [`metadata_cleanup`](../../cron/jobs/metadata-cleanup.md) (`metadata_retention`).

## Code

- `compute/cloud/src/admin/logs.rs`: constants (`JOB_KEY`, `LAST_SWEEP_KEY`, `MAX_HISTORY_DAYS`).
- `compute/cloud/src/admin/logs.rs`: `HistoryJob`.
- `compute/cloud/src/admin/logs.rs`: start endpoint (`delete_history`).
- `compute/cloud/src/admin/logs.rs`: `step_history`.
- `compute/cloud/src/admin/logs.rs`: stage wiring (`history_stage`).
- `compute/cloud/src/ingest/retention.rs`: `history_sweep`.
- `compute/cloud/src/ingest/retention.rs`: shared `sweep_dataset`.
