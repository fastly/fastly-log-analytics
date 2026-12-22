# log_compact

Merges a UTC day's operational window files into bounded `compact=` chunks, then deletes the merged sources through a KV delete queue.

## Purpose

The flush writes up to 288 window files per kind per day. Compaction cuts that file count so `/logs` history loads quickly. It applies to `processed/ops/{kind}/` only.

## Why it exists

Small files make browser reads slow and LIST-heavy. Request and RUM window files are compacted separately, by the compaction job (`ingest/compaction.rs`, `cron_kind` `request_compact` and `rum_compact`), not by this stage.

## How it works

**Trigger**
- Runs on `fla-worker` as one of the eight round-robin maintenance stages (`compact_stage`, `admin/logs.rs`). See [stage-worker.md](stage-worker.md).
- It takes its turn only when all of these hold:
  - `compaction_enabled` is set (default true);
  - at least `TAIL (3) + MIN_COMPACT_CALLS (6)` = 9 calls remain in the stage execution;
  - secret `cdn_key` exists;
  - the run did some work. An idle run passes the turn to the next stage in the same execution.
- The function is called with reserve `TAIL + 2`, leaving `TAIL + 1` calls after its trailing state CAS.

**Coverage rule** (module doc in `telemetry/compact.rs`; `analyze`, `classify`)
- `compact={a}-{b}-c{nsrc}-n{rows}-{tags}.parquet` lives in the `day=DD/` folder.
- `tags` are the sorted 16-hex FNV-1a hashes of the source window file names (`compact_key`). Legacy 8-hex tags remain readable.
- A compact file covers exactly those windows, whether or not they still exist.
- Legacy names without tags fall back to the `[a, b]` range rule. Such a file is valid only while all or none of its `nsrc` windows are listed.
- The browser applies the same rule (`namesWindow` in `frontend/lib/cloud-engine/telemetry/engine.ts`, `compactTag` in `frontend/lib/cloud-engine/parquet-key.ts`).

**Steps** (`log_compact`, `telemetry/compact.rs`)
1. Read KV `logs:compact_state`, which holds `done` per kind, `pending` queue ids and `checked` times.
2. For each kind, pick the days to process:
   - New days run from `done + 1` (or `today − min(retention, 30)`) up to `closed_last = (now − 2 h)/day − 1`.
   - The last 2 days are revisited at most every 6 h, to pick up late windows.
   - If the closed days didn't hit the budget, open days (after `closed_last`) are checked at most every 15 min. They compact only full batches of `CHUNK_SOURCES` (24) windows at least 5 min old and never advance `done`.
3. Process each day with `compact_day`:
   - **List.** Requires `room(6)`. LIST the day folder, 1,000 keys. If there is a next page, the day is `Blocked("compact_day_too_large")`.
   - **Requeue.** Find valid compact files whose sources are not queued. GET each one through the CDN and check its row count (`compact_rows_mismatch` on failure), then re-enqueue its sources.
   - **Size the chunk.** The chunk size is the largest `n ≤ 24` with `room(n + 2)`. `next_chunk` also caps a chunk at 1 MiB of compressed source bytes and 8,000 rows. A window over those caps stays loose.
   - **Build and write.** GET the sources via the CDN (`compact_source_missing`), merge and dedupe on `event_id`, then make **one PUT** of the chunk.
   - **Queue.** Only after the PUT, add the sources to `logs:compact_delete:{kind}:{day}` (`compact_queue_conflict`).
4. Days that hit the budget stop the run (`more_pending`). A `Blocked` day skips to the next kind.
5. Drain the delete queues (`drain`), unless the run stopped on wall time.
   - Each queue needs `room(3)`.
   - Only this service's `window=`/`compact=` keys in the queue's own day are deleted (`is_compactable`).
   - Deletion uses `delete_keys` with `worker_delete_fallback` forced off.
   - Failed keys are CASed back into the queue.
6. CAS `logs:compact_state` if it changed.

**Stop guards:** 40 s since the tick started, 700 ms vCPU, 72 MiB reported heap, or 88 MiB linear-memory high-water.

## Billing rollup

`/usage` needs 30 days of the `ingest_files` ledger to price storage minimum terms. The rollup summarizes compacted days into `processed/ops/ingest_billing/` so the browser does not download all of them (`telemetry/billing_rollup.rs`).

**Trigger.** It runs in the `log_compact` turn, after compaction, when `delete_after` is on. A backlog that compaction can still work through defers it. A compaction error does not, because a log kind that cannot compact stays pending for weeks. When at most one day is waiting it runs in the turn itself, only while under 400 ms of vCPU is used. When two or more days are waiting, or a day is partly summarized, the turn hands the work to up to 8 chained worker passes (`maintenance: "billing_rollup"`), each with its own 32-call budget, until a pass makes no progress or the stage nears its 40 s wall limit. If a worker cannot be dispatched, the turn does the rollup itself. Its work is reported on the `log_compact` run as `details_json.billing_rollup` (`parts`, `sources`, `bytes`, `deleted`), with `passes` and `worker_vcpu_ms` when workers ran.

**Days.** Newest first, over the ledger's retention (at most 31 days), and only days compaction has finished. The last 2 days are checked again at most every 6 h. State is in KV `logs:billing_state`.

**Parts.** `day=DD/hour=23/window={a}-{b}-billing{tag}-n{rows}.parquet`, each covering up to 32 ledger files. Row kinds (`rec`):
- `source`: the name of a covered ledger file.
- `pair`: deleted raw files, grouped by creation and deletion minute, with size-weighted mean times.
- `open`: any other raw key, kept by name so later rows can still be merged into it.
- `conv`: conversions grouped by minute, with a mask of the seconds that had one.

If a day's ledger file set changes, its parts are deleted and rebuilt. If a delete fails, the parts stay in state and a later turn retries the day. A day with more than 1,000 objects, more than 5,000 unpaired raw keys, or an unreadable ledger file gets no parts.

**Reader rule** (`telemetry/engine.ts`, `telemetry/billing-part.ts`). A part is used only while every ledger file it names is still listed; everything else is read from the ledger, so a missing or stale part costs requests, not accuracy. Summaries have no output keys or deleted Parquet keys, so billing reads use them only for days that end before the storage snapshot's cutoffs; the Cost Estimator's conversions-only read uses them for any day.

A `pair` has no raw key, so a second delete row for the same file in a later part (possible if `raw_delete` stops between deleting and updating its queue) counts that file's bytes twice.

Parts expire with the `ingest_files` retention ([retention-sweep.md](retention-sweep.md)).

## Roles and permissions

There is no endpoint. The stage runs only from the tick. `compaction_enabled` is changed by an admin through `PATCH /api/admin/operational-logging`, which is audited.

## Manual triggers and admin controls

- `POST /api/cron-runs/trigger` dispatches one maintenance stage from `maint_next`, like a clock tick.
- There is no compaction status endpoint. `/logs` shows the `log_compact` runs.

## Telemetry

- A `cron_runs` row (`cron_kind = log_compact`) in buffer `{run_id}-maint` (`compact_stage`, `admin/logs.rs`).
- Field mapping: `listed_files` = sources, `parquet_files_written` = chunks, `rows_written`, `bytes_written`, `deleted_files`, `more_pending`. `error` holds the first error.
- Outcome:
  - `done` or `partial` when anything was written or deleted;
  - `error` on an error;
  - `partial` when budget stopped the run;
  - no row when the run was idle.

## Constraints and gotchas

- A full 24-source chunk needs about `nsrc + 4` calls. The chunk is sized to fit the calls that remain, so an idle tick writes small chunks.
- Peak heap is bounded by the 1 MiB compressed-source and 8,000-row chunk caps. Independent guards stop new work at 72 MiB reported heap or 88 MiB linear-memory high-water, below Compute's 128 MiB limit.
- A day with more than 1,000 objects never compacts (`compact_day_too_large`).
- Compacted-away files still bill 30 days (`min_billed_days`, `auth/settings.rs`).
- Compaction and retention never run in the same execution. Retention removes a `compact=` file only with its expired day (`ingest/retention.rs`).
- The source comment in `drain` (`telemetry/compact.rs`) says worker fan-out "is not charged to the tick budget". In fact `worker_delete` charges 1 call (`sdk.rs`). The fallback is disabled here either way.

## Failure modes and recovery

- **PUT fails:** nothing is queued or deleted (`a_failed_commit_queues_and_deletes_nothing`).
- **Crash after the PUT, before the queue is written:** the next listing finds the valid compact file and requeues its sources (`rerunning_produces_the_same_keys_and_bytes_and_repairs_a_lost_queue`).
- **Wrong row count:** the compact file is ignored and no sources are deleted.
- **Partial source delete:** the compact file stays valid and no row is hidden.

## Tests

- `compute/cloud/src/telemetry/compact.rs`: unit tests.
- `compute/cloud/tests/ingest/sweep_and_api.rs` and `catalog_and_retention.rs`: integration tests (`closed_day_is_merged_in_chunks_of_at_most_24_and_deduplicated`, `coverage_is_the_recorded_source_set_and_a_late_window_in_range_is_still_read`, `partial_source_deletes_never_hide_rows_or_invalidate_the_compact`, `a_chunk_is_sized_to_the_calls_that_fit_and_never_exceeds_them`, `a_failed_commit_queues_and_deletes_nothing`, `request_and_rum_files_are_never_touched`, `the_delete_queue_only_removes_this_services_ops_window_and_compact_keys`, `a_window_over_the_row_cap_stays_loose_and_readable`, `compaction_stops_cleanly_at_the_wall_time_limit_and_resumes_next_tick`, `a_tick_with_a_backlog_stays_inside_the_lookup_and_call_limits`, `an_idle_tick_runs_log_compact`).

## Notes

- Request and RUM compaction run as their own compact-only job ([compaction.md](compaction.md)); on High-Scale, ClickHouse handles background part merges natively.
- A day folder with more than 1,000 ops objects stops at `compact_day_too_large`.

## Code

- `compute/cloud/src/telemetry/compact.rs`: design notes and constants (module doc).
- `compute/cloud/src/telemetry/compact.rs`: key format (`compact_key`, `parse_compact`), `analyze`, `classify`.
- `compute/cloud/src/telemetry/compact.rs`: queues (`read_queue`, `enqueue`), `next_chunk`.
- `compute/cloud/src/telemetry/compact.rs`: `compact_day`.
- `compute/cloud/src/telemetry/compact.rs`: `is_compactable`, `drain`.
- `compute/cloud/src/telemetry/compact.rs`: `log_compact`.
- `compute/cloud/src/admin/logs.rs`: `MIN_COMPACT_CALLS` and wiring (`compact_stage`).
- `compute/cloud/src/telemetry/billing_rollup.rs`: `billing_rollup`, `backlogged`, the worker handler and unit tests.
- `compute/cloud/src/admin/logs.rs`: `chain_billing_rollup` and `record_billing`.
