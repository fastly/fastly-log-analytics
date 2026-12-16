# raw_delete

Deletes raw `.zst`/`.zstd` (and legacy `.gz`) objects only after ingest has queued them as converted. Uses S3 `DeleteObjects`, with an optional `fla-worker` fan-out fallback.

## Purpose

Remove raw logs from `raw/request/` once they exist as Parquet, so that raw storage does not grow without bound when `delete_after` is enabled.

## Why it exists

The ingest watermark only proves that a key was listed. It does not prove the key was converted. Deleting only from per-run queues written at ingest commit means a raw object is never removed unless its rows are already in `processed/` (module docs of `ingest/mod.rs`).

## How it works

**Trigger**
- Runs in the clock tick directly after request and RUM ingest (`dispatch`, `admin/mod.rs`). It stays in the tick because it must follow the coordinator's `deleteq` ordering.
- Both ingest steps run with `defer_deleteq: true`. When a commit has no held objects and 2 spare calls, the coordinator does not write `ingest:deleteq:{plan_id}` but hands the record back (`Report::pending_deleteq`) as an **inline queue** for this tick. Otherwise the record is written to KV before the watermark commit.
- The stage runs when there is an inline queue, or when the KV queues need a check: raw_delete is `more_pending` or due, maintenance is due, a plan had failed objects (held cleanup), or ingest converted objects without handing an inline queue. An ingest error does not skip it.
- If the stage errors, the inline queues are written to KV (`preserve_inline_deleteqs`) so a later tick deletes them.
- Ingest leaves `RAW_DELETE_CALLS` (5) for it on top of the tick reserve (`INGEST_RESERVE`). raw_delete keeps `TICK_TAIL` (6) calls free for the cron_runs outbox append and the `cron:state` CAS.
- Usage caller: `cron:raw_delete`.

**Steps** (`retention::raw_delete_with_inline`, `ingest/retention.rs`)
1. If `service.delete_after` is false, the raw keys are kept, but each queue record and its `inflight_keys` manifests are still deleted, so records do not accumulate (`delete_raw`).
2. Decode the inline queues. The KV check below runs only when the caller asked for it (`check_kv`).
3. Check `room(5)`: under the 40 s wall guard (`WALL_STOP`, `Store::within_wall`, `ingest/storage.rs`), with `reserve + 5` calls left. Then `kv_list("ingest:deleteq:", limit 20)` (`QUEUES_PER_TICK`). A next cursor sets `more_pending`. Keys already held inline are skipped.
4. `admin_get` each queue record `{run_id, keys, sizes, inflight_keys, held, planned_at, at}` while `room(3)` holds. Once any queue is loaded, loading also stops after 700 ms of vCPU (`VCPU_STOP_MS`).
   - For each stream (request, or RUM when the record has `stream`) read that stream's watermark once. A record whose plan id the watermark does not name is checked against the stream's `ingest:plan` (`uncommitted_plan`, `room(2)`); the record of the current uncommitted plan is skipped: a crash or lost CAS between the deleteq write and the watermark commit must not delete raw objects of an uncommitted plan.
5. Record the queued sizes in the usage aggregator, then make one `delete_keys` call over the raw keys (only when `delete_after` is on) and `inflight_keys` of every loaded queue. It needs room for the DeleteObjects POSTs, one KV write per inline queue and 2 calls per queue with held objects; otherwise it deletes nothing and sets `more_pending`:
   - **DeleteObjects:** one POST `?delete` per 1,000 keys (`Store::delete_objects`, `DELETE_BATCH`). A key counts as deleted only if the response confirms it in `<Deleted>`; any other key counts as failed. An error on the first chunk makes the whole call fail. An error on a later chunk marks the remaining keys as failed.
   - **Fallback:** only when DeleteObjects itself errors and `settings.worker_delete_fallback` is true (the default, `OperationalLogSettings`).
     - `fan_out` sends up to `retention_fanout` calls (default 8, range 1–16), each carrying up to 28 keys (`WORKER_KEYS`), to `fla-worker` at `POST /_internal/delete` with `x-fla-worker-key` (`fan_out`; `worker_delete` in `sdk.rs`). If the first call fails the whole call fails; a later failure, or keys beyond the fan-out, count as failed.
     - The worker checks the key in constant time and limits deletion to `processed/` or `raw/` under the service prefix. It issues single DELETEs, treats 404 as deleted, and counts keys left after 40 s of wall time as failed (`worker` in `sdk.rs`, `handle_worker_delete`, `safe_scope`, `safe_key`).
6. For each deleted key, write an `ingest_files` row with `state_version = 2`, `raw_deleted = true` and `raw_deleted_at`.
7. Update each queue:
   - All keys deleted: `kv_delete` the queue record (an inline queue needs no write).
   - Some keys deleted: CAS it down to the remaining keys. An inline queue is written create-only to KV with the remaining keys and sets `more_pending`.
   - No keys deleted and nothing held: leave a KV record unchanged and count the keys as failed.
   - Without room for the write, a KV queue is left for the next tick; an inline queue is still written create-only to KV, or the stage fails with `backend_budget_exhausted` when only the reserve is left.
8. Move held objects to quarantine. Commit also lists every failed or quarantined object of the plan in the queue record's `held` array (`{key, size, status, reason, attempts}`, `held_object`; written by `commit` in `coordinator.rs`, legacy `finish_legacy` in `ingest/mod.rs`). When `held` is non-empty, raw_delete needs `room(2)`. It then makes a create-only `admin_cas` of `ingest:quarantine:{run_id}` `{run_id, objects, first_seen, at}` before it deletes or CASes the queue (a CASed queue keeps `"held": []`). `first_seen` is the record's `planned_at` (the plan's `created_at`; legacy records fall back to `at`). This also happens when `delete_after` is off, and a queue that holds only held objects is still processed. The raw keys themselves are kept; only the admin purge (`POST /api/admin/quarantine/purge`, `quarantine_purge` in `ingest/api.rs`) deletes them.

**State and outputs**
- KV: `ingest:deleteq:{run_id}`, consumed and removed by this stage.
- KV: `ingest:quarantine:{run_id}`, created here from `held` and consumed only by `POST /api/admin/quarantine/purge`.
- FOS: raw objects deleted.
- `fos_usage` delete counts and bytes, recorded through `usage.record_deleted` and `note_sizes`.

## Roles and permissions

There is no endpoint. The stage runs from `/_tick` or from the admin manual trigger. The worker endpoint accepts only requests that carry the `worker_secret` peer key (403 otherwise).

## Manual triggers and admin controls

- `POST /api/cron-runs/trigger` runs ingest and then raw_delete.
- `delete_after` is a per-service setting, default `true` (test `services_default_to_delete_after_and_thirty_day_retention`). There is no separate raw-delete endpoint.

## Telemetry

- `cron_runs` row (`cron_kind = raw_delete`).
  - Outcome: `done`, or `partial` when `more_pending`; `error` if the stage fails.
  - Fields: `deleted_files`, `bytes_written` (here, bytes deleted), `backend_requests_used`.
  - When some keys fail, `error = raw_delete_failed_{n}` (`dispatch`, `admin/mod.rs`).
- `ingest_files` v2 rows, one per deleted raw key.
- The fallback adds a `retention.delete_objects_failed` entry to a local log vector. raw_delete passes a throwaway `Vec` to `delete_keys`, so neither the entry nor worker logs are recorded for this stage.

## Constraints and gotchas

- Call cost per tick:
  - 1 list
  - one GET per KV queue, up to 20, plus one watermark GET per stream and up to 2 plan-check calls per stream
  - 1 POST for every 1,000 keys
  - 1 delete or CAS per queue that changed
- Each worker fallback call costs 1 call, plus a one-time `worker_secret` read (`worker_delete`). Each worker execution has its own 32-call budget.
- A tick handles at most 20 KV queue records (`QUEUES_PER_TICK`) plus the same tick's inline records. Each record names one plan's converted objects.
- If the budget runs out after the delete, a queue that was fully deleted is not updated (`room(1)`). The next tick deletes those keys again. If FOS behaves like S3 and reports missing keys as `<Deleted>` (this has not been verified live), that tick writes a second `ingest_files` v2 row for each one.
- `failed` and `quarantined` raw objects are never deleted by this stage. Their keys travel as `held` and land in `ingest:quarantine:{run_id}`. Because they are at or below the watermark, they are never re-listed or re-ingested.
- Queue records written before `held` existed have no held objects; their failed and quarantined keys appear only in `ingest_files` rows and are not listed by the quarantine view.
- The worker fallback depends on the `worker_delete_fallback` setting. log_compact forces it off (`telemetry/compact.rs`).

## Failure modes and recovery

- **DeleteObjects unsupported or failing:** the worker fan-out runs if enabled. Otherwise the stage errors, every KV queue is kept and the inline queues are written to KV.
- **Per-key errors:** the queue is CASed down to those keys and retried on a later tick (test `per_key_delete_errors_are_requeued_and_retried`).
- **Ingest error in this tick:** the failed step hands no inline queue, but the stage still runs for any other inline queue and, when a check is due, for the KV queues.
- **`delete_after` toggled off:** queues build up in KV and drain once it is turned back on.

## Tests

`compute/cloud/tests/ingest/` (`catalog_and_retention.rs`, `plans_and_workers.rs`, `sweep_and_api.rs`), including raw delete queue consumption, `delete_after` gating, S3 `DeleteObjects` batching, worker fan-out fallback, and held quarantine records.

## Notes

- Handles deletion queues from both `request_ingest` and `rum_ingest` (both run with `defer_deleteq: true`); quarantine `attempts` reflects the plan lease attempt.
- High-Scale handles raw source deletion in `HighScaleWorker._run_deletion_sweeps` (`backend/high_scale/worker.py`).

## Code

- `compute/cloud/src/ingest/retention.rs`: `QUEUES_PER_TICK`, `WORKER_KEYS`, `VCPU_STOP_MS`, `delete_keys`, `fan_out`, `handle_worker_delete`, `raw_delete`, `raw_delete_with_inline`.
- `compute/cloud/src/ingest/coordinator.rs`: `Options::defer_deleteq`, `commit` (deleteq record and inline handoff).
- `compute/cloud/src/ingest/mod.rs`: `QUARANTINE_PREFIX`, `held_object`, `finish_legacy`.
- `compute/cloud/src/ingest/storage.rs`: `Store`, `WALL_STOP`, `DELETE_BATCH`, `delete`, `delete_objects`.
- `compute/cloud/src/sdk.rs`: `worker_delete` and the `worker` router.
- `compute/cloud/src/admin/mod.rs`: `TICK_TAIL`, `RAW_DELETE_CALLS`, `INGEST_RESERVE`, `preserve_inline_deleteqs`, stage wiring in `dispatch`.
