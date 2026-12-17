# Cloud Serverless Crons (`compute/cloud`)

`fla`'s tick-driven background jobs for the **Cloud Serverless** edition (`compute/cloud/`). Two health-check probes run from every Fastly POP: `fla_clock` (`/_tick`) at `clock_interval_ms` (`2×` the shortest log period, clamped to 1–120 s — **120 s** for every saved Cloud install, since log periods are at least 60 s), and `fla_flush` (`/_flush`) at `FLUSH_CLOCK_INTERVAL_MS` (**240 s**). `Shell::prepare_clock` claims the Core Cache schedule lease *before* sending the `200 OK` ack, so the IAD shield caches each answer for Compute's sleep TTL (up to 60 s on `/_tick` and up to 3,600 s on `/_flush` while idle, up to 5 s while a lease is held, dropping to 1 s only on cache misses), avoiding 1 s double-wakes; a turn that stops with work left starts the next one itself. On `/_tick` a dispatcher decides from a Core Cache schedule whether ingest (`request_ingest`, `rum_ingest`), `raw_delete`, `fla-worker` compaction, or a maintenance stage on `fla-worker` is due; on `/_flush` it decides whether the operational-log flush is due. Idle probes do nothing and write nothing.

> **High-Scale Edition:** High-Scale deployments schedule background jobs in FastAPI APScheduler (`docs/cron/README.md`) + stateless ingest workers (`python -m backend.high_scale.worker`); see [`docs/cron/README.md`](../../cron/README.md).
>
> This directory documents the code under `compute/cloud/`. Bare paths such as `admin/mod.rs` are relative to `compute/cloud/src/`.

## Purpose

`fla` has no server, no scheduler process, and no state that survives between requests. Each "cron" here is one stage run during a single Compute execution: in `crate::admin::record_tick`, in `crate::admin::record_flush`, or in a `fla-worker` execution the tick dispatches. All state lives in KV, Core Cache and FOS.

## Why it exists

Compute only runs when a request arrives. The front VCL service supplies that request itself, so ingestion and housekeeping keep running without outside infrastructure.

## How it works

The clock and the tick orchestration are documented in [clock.md](clock.md). In summary:
- A VCL health check probes `/_tick` from every POP at `clock_interval_ms` (120 s on Cloud), while `/_flush` probes at `FLUSH_CLOCK_INTERVAL_MS` (240 s), both maintained by reconcile (`compute/cloud/src/admin/reconcile.rs`); VCL caches the answer at the IAD shield up to 5 s while a lease is held, or for the sleep TTL Compute returns while nothing is due (up to 60 s on `/_tick`, up to 3,600 s on `/_flush`). `main.rs` runs `Shell::prepare_clock` (`compute/cloud/src/shell.rs`) to claim the Core Cache schedule lease before flushing the early 200 answer, then finishes in `Shell::finish_clock`. A turn that leaves work starts the next one by calling its own `/_tick` with the CDN key, which the front passes past its cache (up to `MAX_CLOCK_CONTINUATIONS` = 3 in a row; [clock.md](clock.md)).
- `record_tick` / `prepare_clock_turn` claims the Core Cache schedule record `fla-sched-v1` with one atomic replace (`compute/cloud/src/admin/schedule.rs`). Off-shield, idle and busy ticks stop there with no backend call (steady-state idle dispatches are batched in Core Cache via `IDLE_WRITE_BATCH = 6` / `deferred_idle`). A due tick takes a 55 s lease and runs `request_ingest` (plus `rum_ingest` when RUM is enabled, dispatching one maintenance stage request and optional compact-only `StageRequest` beside the shards) → `raw_delete` (hourly safety check or when pending/converting, rather than every idle maintenance tick) → rows → `cron:state` save → lease release.
- Request ingest is due once per `log_period` (at least 60 s) after `INGEST_GRACE_S` (`12` s), and on every tick while `more_pending` remains. After a productive run (one that converted files or left `more_pending`, which sets `jobs.ingest.last_productive`), it is also due every `ingest_tail_poll_s` (`5–15` s: `period / 4` clamped to `5..=15` s, so `15` s at 60 s `log_period`) for one `log_period` (active-tail polling, `JobState::active_tail_next` in `admin/schedule.rs`), so uploads from POPs that flush at different times land promptly; an idle period falls back to the once-per-period cadence. RUM ingest uses `rum_grace_s = 12` (with no 120 s `SETTLE_S` holdback: newly listed immutable `raw/rum/` objects convert immediately on close, deduplicated via `rum_recent_candidates` in `ingest/coordinator.rs` and `RUM_RECENT_DONE_FIELD` in `ingest/mod.rs`). Maintenance is due every `MAINT_INTERVAL_S` (`120` s) — backing off to `next_check_at = now + 300` s when an entire rotation returns `idle` — or `MAINT_CATCHUP_S` (`2` s) while `summary_bundle` has actionable work; compaction runs as its own job every `COMPACT_INTERVAL_S` (`60` s), backing off via `next_check_at` up to `now + 1,800` s when idle (cleared on fresh ingest/reset) or `COMPACT_CATCHUP_S` (`2` s) while behind; while `jobs.ingest.more_pending` is set the catch-up cadence yields and compaction waits its full interval (`compact_at`, `admin/schedule.rs`). The Config Store keys `grace_s` and `run_interval_s` are written at provisioning for setup-check compatibility but ignored. Durable per-job state is in KV `cron:state.jobs`; the cache record mirrors it and is rebuilt after an eviction.
- The maintenance stage runs on `fla-worker` (`/_internal/stage`): a pending Delete Data job first, then the first of the 8 `MAINT_STAGES` (`retention_sweep` → `log_compact` → `delete_history` → `storage_reconcile` → `summary_bundle` → `request_compact` [always skipped; runs in its own compaction job] → `delete_data` → `ngwaf_bots`) from `cron:state.maint_next` that has work ([stage-worker.md](stage-worker.md)).
- A second health check probes `/_flush` the same way. `prepare_clock_turn("/_flush")` / `record_flush` claims its own record `fla-flush-sched-v1` and runs `log_flush`, alone in its execution, waking on `flush_min_interval_s` (300 s default, capped at `180 s` when `dev_telemetry` is active) when idle and on the next turn while work remains, with `next_ttl_s_capped` returning up to `3,600 s` while sleeping.
- Each execution has 32 backend calls, and KV operations charge the budget too (`BackendBudget`, `admin/transport.rs`). Each also has 64 Core Cache operations (`CACHE_OP_BUDGET`, `shell.rs`).
  - A stage is admitted only if its call need fits the remaining budget.
  - Stage loops stop starting new work 40 s into the execution (`WALL_STOP`); the maintenance stage on `fla-worker` stops at 20 s (`STAGE_STOP`, `admin/stage.rs`).
  - Unfinished work resumes from KV on the next tick.

| Cron | `cron_kind` | Runs when | File |
|---|---|---|---|
| The clock (`/_tick`) | none (idle ticks counted on the next `cron_runs` row) | Probes every 120 s from each POP; shield-cached up to 60 s when idle (up to 5 s while a lease is held, 1 s floor while due), and self-continues at once after a turn that left work; decides what is due from `log_period` & maintenance intervals | [clock.md](clock.md) |
| Request ingest | `request_ingest` | Once per `log_period` after `INGEST_GRACE_S` (`12` s), every `ingest_tail_poll_s` (`5–15` s, `15` s at 60 s `log_period`) for one `log_period` after a productive run, and every tick while a backlog remains | [request-ingest.md](request-ingest.md) |
| RUM ingest | `rum_ingest` | Once per `rum.log_period` after `rum_grace_s` (`12` s), converting newly available `raw/rum/` objects immediately without 120 s settle holdback | [rum-ingest.md](rum-ingest.md) |
| Ingest worker (`/_internal/ingest`) | none (reported by `request_ingest` / `rum_ingest`) | Per ingest shard, dispatched by the coordinator to `fla-worker` | [ingest-worker.md](ingest-worker.md) |
| Raw delete | `raw_delete` | After a successful request/RUM ingest (when `delete_after` is on), and every tick while deletes remain queued | [raw-delete.md](raw-delete.md) |
| The flush probe (`/_flush`) → log flush | `log_flush` | Probes every 240 s from each POP (shield-cached up to 60 s when idle, up to 5 s while a lease is held); flushes at most once a minute when idle, back to back via continuation while work remains | [log-flush.md](log-flush.md) |
| Stage worker (`/_internal/stage`) | none (each stage writes its own row) | Every `MAINT_INTERVAL_S` (`120` s) or `MAINT_CATCHUP_S` (`2` s) while bundles/delete need catch-up, dispatched to `fla-worker` | [stage-worker.md](stage-worker.md) |
| Request and RUM compaction | `request_compact`, `rum_compact` | Every `COMPACT_INTERVAL_S` (`60` s) or `COMPACT_CATCHUP_S` (`2` s) on its own `fla-worker` execution when `compaction` is on (only every `COMPACT_INTERVAL_S` during ingest catch-up) | [compaction.md](compaction.md) |
| Summary bundle | `summary_bundle` | Its round-robin turn (and catch-up every `2` s) on the stage worker across `request`, `cmcd_summary`, and `rum` | [summary-bundle.md](summary-bundle.md) |
| NGWAF verified bots sync | `ngwaf_bots` | Its round-robin turn on the stage worker (`SYNC_INTERVAL_S = 300` s) when NGWAF workspace + token exist | [ngwaf-bots.md](ngwaf-bots.md) |
| Delete Data | `delete_data` | Before rotation + on its turn while an admin-started Delete Data job runs | [delete-data.md](delete-data.md) |
| Log compact | `log_compact` | Its round-robin turn on the stage worker, when an ops day has work | [log-compact.md](log-compact.md) |
| Retention sweep | `retention_sweep` | Its turn, every 6 h and every turn until a sweep completes | [retention-sweep.md](retention-sweep.md) |
| Storage reconcile | `storage_reconcile` | Its turn, every 6 hours on its own or after an admin request | [storage-reconcile.md](storage-reconcile.md) |
| Delete history | `delete_history` | Its turn, while an admin-started ops-history delete job is incomplete | [delete-history.md](delete-history.md) |

Provisioning, reconcile and teardown jobs (`job:<id>`) are not tick stages. They advance only through admin calls to `POST /api/admin/jobs/{id}/step` (`route` → `step`, `admin/mod.rs`).

## Roles and permissions

`/_tick` and `/_flush` carry only the front service key; they are limited to GET on the exact path, cached for 1 s (unless a continuation carries the CDN key) and run only on the shield. `/_internal/stage` needs the worker peer key. Every manual control is admin-only. Details are in [clock.md](clock.md) and each cron file.

## Manual triggers and admin controls

`POST /api/cron-runs/trigger` runs a full tick right away (see [clock.md](clock.md)). Per-cron endpoints are listed in each file.

## Telemetry

Runs are recorded in:
- `cron:state.runs` (the last 50 runs, in KV);
- `cron_runs` (one row per stage that ran, with `idle_ticks` and `idle_vcpu_ms` counting the idle probes before it, and `worker_executions` counting the fla-worker requests this execution sent, plus the peer executions its ingest relays started).

Idle probes write nothing. `cron_ticks` is retired.

A `partial` outcome is a stage that stopped at its execution budget (calls, wall time, vCPU, a held lease, or a request compaction state write the KV API had not yet shown, `stopped: state_lag`) with `more_pending`; the next turn continues it. The `/logs` Jobs tab shows it as Success with a "More queued" tag. Partial Success there means the run rejected lines (`bad_lines` > 0), and Error means the row carries an error.

Field details are in [clock.md](clock.md).

## Code

- `compute/cloud/src/admin/schedule.rs`: the Core Cache dispatcher's claim, due rules, sleep TTL (`next_ttl_s`), and release.
- `compute/cloud/src/admin/mod.rs`: `record_flush`, `record_tick` and `dispatch`.
- `compute/cloud/src/admin/stage.rs`; `compute/cloud/src/admin/logs.rs`: the stage worker and `maintenance_stage`.
