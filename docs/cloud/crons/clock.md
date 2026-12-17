# clock (`/_tick`)

The clock behind every background job. Every Fastly POP sends a health-check probe at `clock_interval_ms` (`2×` the shortest log period, clamped to 1–120 s — **120 s** for every saved Cloud service, whose log periods are at least 60 s). The IAD shield caches each answer for the sleep TTL Compute returns (up to 60 s while idle, up to 5 s while a lease is held, dropping to a 1 s minimum floor only while work is due with no lease held), so probes do not wake Compute every second when nothing is due or a turn is already running. A turn that stops with work left starts the next one itself instead of waiting for a probe. A dispatcher decides, from a Core Cache schedule record, whether any job is due — ingest cadence follows the service's `log_period` (≥ 60 s), not a 1 s schedule. Most ticks are idle: they make no backend call and write nothing. A tick that is due runs ingest and raw delete, and dispatches one maintenance stage to `fla-worker`. A second probe, `/_flush` (`fla_flush`, fixed at **240 s** per POP), runs the operational-log flush in its own execution ([log-flush.md](log-flush.md)).

## Purpose

Supplies the only schedule `fla` has. The dispatcher (`compute/cloud/src/admin/schedule.rs`) triggers:
- ingest, once per log period after grace, and on every tick while a backlog remains (coordinator plus up to 8 shard workers). Both `request_ingest` (`INGEST_GRACE_S = 12` s) and `rum_ingest` (`rum_grace_s = 12` s, converting newly arrived immutable `raw/rum/` objects without a 120 s `SETTLE_S` holdback via `rum_recent` dedup) share the period trigger;
- raw delete, after a successful ingest (or deferred from `rum_ingest` when `delete_after` is enabled), or on its own while deletes remain queued;
- one maintenance stage on `fla-worker` every `MAINT_INTERVAL_S` (120 s), or `MAINT_CATCHUP_S` (2 s) while `summary_bundle` has work left. A pending Delete Data job advances first; then the first of the eight `MAINT_STAGES` with work runs, in round-robin order: `retention_sweep`, `log_compact`, `delete_history`, `storage_reconcile`, `summary_bundle`, `request_compact` (skipped here: it is its own job, below), `delete_data`, `ngwaf_bots` ([stage-worker.md](stage-worker.md));
- request and RUM compaction, as its own compact-only job on `fla-worker`, every `COMPACT_INTERVAL_S` (60 s) or `COMPACT_CATCHUP_S` (2 s) while it has a backlog (yielding when `jobs.ingest.more_pending` is set) while compaction is configured ([compaction.md](compaction.md)).

It records only the jobs that ran. It is not a page. `/admin` and `/logs` display it and can trigger it.

## Why it exists

Compute runs only when a request arrives, and there is no server, scheduler process or memory that survives between requests. The front VCL service generates that request itself, so ingestion and housekeeping need no outside infrastructure. Every probe is a billed front request (across probing POPs: `fla_clock` every `120 s` and `fla_flush` every `240 s`), and so is every Compute execution it causes.

## How it works

**Trigger**
1. The health check `fla_clock` sends `GET /_tick` at `check_interval` and expects 200 (`clock_healthcheck` in `compute/cloud/infra/provision.py`). Provisioning creates it at 1,000 ms; the first reconcile job, and every one after (a log settings save, or a deploy's reconcile), sets `fla_clock` to `clock_interval_ms` (`compute/cloud/src/admin/reconcile.rs`: `2×` the shortest of the request and RUM log periods, RUM counted at no less than 5 s, between 1 and 120 s) and `fla_flush` to `FLUSH_CLOCK_INTERVAL_MS` (`240 s`). The reconcile's `front_clock` step clones, updates, validates and activates the front service only when an interval differs, using the install's own token; a dry run reports it as `front_changes`.
   - It is attached to a dummy backend that no request selects; its condition `fla_clock_never` is `"false"` (`resource_plan`, `flush_clock_backend` and `bootstrap` in `provision.py`).
2. The `/_tick`/`/_flush` block in `vcl_recv` (`main.vcl`) allows only GET (anything else gets 405), drops the query string, marks the request `x-fla-tick` and removes cookies.
3. The `x-fla-tick` branch of `vcl_fetch` (`main.vcl`) strips cookies and security headers and caches the response with no grace or stale serving: for 1 s, or, when a 200 carries `x-fla-tick-ttl`, for that sleep TTL minus the response's `Age`.
4. `fla_tick` is shielded at `iad-va-us` (`backend(..., shield=True)` → `SHIELD_MAP["us-east-1"]`, `provision.py`). The POPs probe every 120 s (`/_tick`) / 240 s (`/_flush`) out of step; while idle, the shield caches Compute's sleep TTL (`x-fla-tick-ttl`, up to 60 s) so probes are absorbed at the shield, while a lease is held it caches up to `5 s` (`LEASE_POLL_TTL_S`), and while work is due with no lease held the 1 s TTL floor caps Compute wakes to at most about one per second.
   - **Continuation:** a request that carries `x-fla-continue` and the CDN key in `x-fastly-key` (checked with `digest.secure_is_equal`) is passed past the cache on every hop (`x-fla-tick-pass`, `main.vcl`). Only `fla` holds that key; a client-sent `x-fla-tick-pass` is stripped.
5. The `/_flush` probe (`fla_flush` on backend `fla_flush_clock`) takes the same VCL path with its own key; see [log-flush.md](log-flush.md).
6. **Claim-before-ack (`main.rs` → `Shell::prepare_clock` → `Shell::finish_clock`).** `main.rs` is an undecorated `main` (`Request::from_client`/`send_to_client`). For a front-authorized `GET /_tick` or `/_flush` on `fla`, `Shell::prepare_clock` (`shell.rs`) calls `admin::prepare_clock_turn`, claiming the Core Cache schedule lease (`schedule::claim_with_record` / `claim`) **before** computing `clock_response` (`200 public, max-age=<ttl>`, `x-fla-tick-ttl: <ttl>`), and flushes that ack before running work. Because the lease is already held when `clock_ttl_s` runs, due turns immediately advertise `x-fla-tick-ttl: 5` (`LEASE_POLL_TTL_S`) instead of `1`, eliminating 1 s double-wakes, while idle ticks sleep up to `REFRESH_S` (`60` s) and idle `/_flush` sleeps up to `3,600` s. `Shell::finish_clock` then executes any claimed turn (`Tick`/`Flush`), calls `continue_clock` only when work ran, and logs `work_status` on `request.end`. A health check therefore never waits on a long job.
7. `Shell::route` (`shell.rs`) accepts only the exact path `/_tick` (anything else gets 403) and keeps `record_tick(runtime, "clock", "clock")` for direct callers/tests.
8. **Continue.** After the turn, `Shell::continue_clock` checks `schedule::clock_continue_wanted`: on the shield, the record still wants a run and no lease is held. Then it sends `GET /_tick` through `fla_front` with the CDN key and `x-fla-continue: <depth>` (`FastlyRuntime::continue_clock`, 10 s timeout, logged as `clock.continue`), so the next turn starts at once instead of at the next probe. Depth stops at `MAX_CLOCK_CONTINUATIONS` (3, `shell.rs`); a failed continuation leaves the next probe to start the turn. `/_flush` continues the same way.

**Dispatch** (`record_tick`, `compute/cloud/src/admin/mod.rs`; `schedule.rs`)
1. Refuse to run on the worker service, or on anything that is not `fla`: `worker_tick_forbidden`, which becomes 403.
2. **Off the shield:** return 200 `off_shield` with no work. Only the IAD execution owns the Core Cache record, and a POP that misses the shield must not run jobs.
3. **Claim.** One Core Cache replace of `fla-sched-v1` (`schedule::claim`, `schedule.rs`). Concurrent replaces of one key are serialized (`ReplaceStrategy::Wait`), so two ticks from two POPs, or two executions in the same second, cannot both win. The claim:
   - always sets `last_seen`;
   - returns `Busy` while another execution's `lease_until` is in the future;
   - takes the lease (`owner` = this run's id, `lease_until` = now + 55 s) when a job is due, the mirror is older than `REFRESH_S` (60 s), or the record is missing (eviction rebuild);
   - otherwise counts an idle tick: `idle_ticks += 1`, `idle_vcpu_ms += this execution's vCPU`, and returns `Idle`.
   Idle and busy ticks end there: no backend call, no KV write, no log row.
4. **Due-ness** (`schedule::due`, `schedule.rs`), decided from the record's mirror of KV `cron:state.jobs` plus the service's `log_period`:
   - ingest: `sync_interval = max(5, log_period)` (v3, `MIN_PERIOD_S`). The 5 s floor never binds for a saved service: settings validation rejects a `log_period` (or RUM `log_period`) below `MIN_LOG_PERIOD` (60 s, `log_period_below_minimum` / `rum_log_period_below_minimum`), and loading a service raises an older, smaller value to 60 s. Period *p* is ready when `now - INGEST_GRACE_S ≥ (p+1) × period`, where `INGEST_GRACE_S` is **12 s**. RUM ingest uses the same `rum_grace_s = 12` s allowance and immediately converts newly landed immutable `raw/rum/` objects (`rum_recent_candidates` + `RUM_RECENT_DONE_FIELD` dedup) instead of waiting an extra 120 s `SETTLE_S`. Ingest is due when the newest ready period is past `last_success_period`, or when the last run left `more_pending` (catch-up on every tick until the backlog is gone). Request ingest also has an active tail: a run that converted files or left `more_pending` sets `jobs.ingest.last_productive`, and for one `log_period` after it, with no backlog, ingest is due again `ingest_tail_poll_s` (**5..=15 s**, `period / 4` clamped between `INGEST_TAIL_POLL_S = 5` s and `INGEST_TAIL_POLL_MAX_S = 15` s — **15 s** at a 60 s `log_period`) after the previous run (`JobState::active_tail_next`, also used by `next_ingest_at` for the sleep TTL), so uploads from POPs that flush at different times are picked up without polling during idle periods. RUM ingest has no active tail;
   - raw delete: while the last run left `more_pending` or `rum_ingest` deferred deletion work;
   - maintenance: every `MAINT_INTERVAL_S` (120 s), backing off via `next_check_at` to `300` s when a rotation returns `idle: true`, or `MAINT_CATCHUP_S` (**2 s**) after a turn whose `summary_bundle` left actionable work pending (the stage reply's `bundle_pending`; `schedule::maint_catching_up`, cleared on fresh ingest/reset). A turn on another stage keeps the previous flag, and a bundle turn that ends with nothing pending or only an error clears it. A Delete Data step that stopped only for its budget (`delete_pending`) makes maintenance due again on the next tick. Each turn runs the first rotating stage with work (the eight `MAINT_STAGES`, of which `request_compact` is always skipped); request/RUM compaction is not in the rotation;
   - request compaction: its own job, only while the service has compaction configured and `jobs.ingest.more_pending` is false: every `COMPACT_INTERVAL_S` (60 s) while active, backing off via `next_check_at` up to `1,800` s when idle (cleared on fresh ingest/reset), or `COMPACT_CATCHUP_S` (**2 s**) after a run that left `more_pending`. It runs as a compact-only `StageRequest` (`compact_only: true`) with the whole 20 s stage wall for chained worker passes, dispatched as a second `extra` beside the maintenance stage (or alone), so a compaction backlog drains at the job's own cadence instead of waiting for a maintenance turn;
   - a failed job backs off `RETRY_S` (30 s), a busy one `BUSY_RETRY_S` (5 s); steady-state idle ingest dispatches batch up to `IDLE_WRITE_BATCH` (6) ticks in Core Cache before persisting KV `cron:state`.
5. **Run** (`dispatch`, `admin/mod.rs`). The lease holder reads `cron:state` and the installed service, recomputes due-ness from the durable state, and runs:
   - **request_ingest** through `ingest::coordinator::coordinate_reporting` with `reserve = INGEST_RESERVE` (7: `RAW_DELETE_CALLS` plus what `TICK_TAIL` needs beyond the coordinator's own `TICK_RESERVE`) and, when maintenance or compaction is due, `extra` requests: the `StageRequest` for `/_internal/stage`, starting at `cron:state.maint_next`, then the compact-only one. They go out in the same `worker_dispatch` batch as the shard workers, so each costs the tick 1 call. When only they are due, they are sent alone;
   - **raw_delete**, after a successful ingest or when only raw delete is due, keeping `TICK_TAIL` (6) calls: a GET and CAS so the `cron_runs` append joins its bucket's outbox key, its overflow fallback, and `CRON_STATE_CALLS`. With 4, every catch-up dispatch wrote its own overflow key;
   - for manual triggers only, a FOS manifest `meta/cron-runs/dt=…/{run_id}.json`.
6. **Record.** One `cron_runs` row per stage that ran. A due ingest is logged even when it found nothing (`outcome: idle`), so the per-period cadence stays visible; raw delete is logged only when it did something. The first row carries the idle counters handed over by the claim (`idle_ticks`, `idle_vcpu_ms`) and `worker_executions`, the fla-worker requests this execution sent (shards, extras, stage worker and delete fan-out) plus the peer executions each ingest relay started. A relay reports the shards it dispatched; a relay whose reply was lost or that failed counts its whole group, an upper bound because the tick cannot see how many it reached. The stage worker's rows come back in its reply. Rows are appended to the KV outbox, keeping `CRON_STATE_CALLS` (3) for the state save.
7. **Save.** `save_cron_state` CASes `cron:state` (merge and retry once on conflict): `last_tick`, `last_bucket`, `runs` (newest first, capped at 50), `jobs` (per-job `last_run`, `last_success_period`, `retry_after`, `more_pending`, `last_status`, `last_duration_ms`; merged so the later run wins and the ingested period never moves back), and the round-robin. A save error fails the tick instead of being swallowed. The round-robin moves only when the stored `maint_next` still equals the start this tick dispatched: a reply sets `maint_next = next`; two unanswered dispatches in a row move it on by one (`MAINT_MISS_LIMIT`).
8. **Release.** After the KV save, `schedule::release` (`schedule.rs`) clears the lease only if this run still owns it, stores the new mirror, and returns any idle counters that no row carried. A dispatch that fails before producing a mirror (a `cron:state` read, install load or state save error) sets the record's `retry_after` to now + `RETRY_S`, and `tick_wanted` stays false until then; otherwise the stale mirror would still say its jobs are due and the next 1 s tick would dispatch again. A successful dispatch clears it. KV is written first, so an evicted or expired record can never bring a finished job back.
9. Emit `cron.tick`, then purge the status cache.

**Without Core Cache.** If the claim itself fails, the tick emits `cron.schedule_unavailable` and dispatches from KV alone. Every job keeps its own fence (ingest plan and watermark CAS, the deleteq CAS, the flush KV lease), so a duplicate dispatch finds nothing to do.

**Budget**
- **Backend calls:** 32 per execution (`BackendBudget`, `admin/transport.rs`).
  - Charged: KV get, CAS, list and delete; FOS requests; Fastly API calls; secret reads; worker calls.
  - Not charged: Core Cache lookups, replaces and purges. They count against the separate `CACHE_OP_BUDGET` (64 per execution, `shell.rs`), which keeps every execution under Fastly's undocumented Core Cache transaction limit. A running tick uses 4 (claim, release, two telemetry); an idle tick uses 1.
  - Telemetry writes have their own 8-call allowance (`TELEMETRY_ALLOWANCE`, `admin/transport.rs`).
- **Admission:** `admit_stage` is `remaining >= needed` (`admin/mod.rs`). The coordinator sizes its fan-out so its own calls, the shards, the stage request, `RAW_DELETE_CALLS` and its reserve fit in 32.
- **Wall time:** stage loops stop starting work 40 s after the tick began (`Store::within_wall`, `ingest/storage.rs`). The lease (55 s) covers that plus the tail. The stage worker stops at `STAGE_STOP` (20 s, `admin/stage.rs`); operational-log compaction stops at 40 s, 700 ms vCPU, 72 MiB reported heap, or 88 MiB linear-memory high-water.

**State**
- Core Cache `fla-sched-v1` at IAD (24 h TTL, not durable): `last_seen`, `owner`, `lease_until`, `idle_ticks`, `idle_vcpu_ms`, `refreshed_at`, `retry_after`, and the `mirror` (`configured`, `log_period_s`, `jobs`).
- KV `cron:state`: `last_bucket`, `last_tick` (last *run*, not last probe), `runs`, `jobs`, `maint_next`, `maint_misses`. Each stage's own keys are listed in its file.
- The service's `log_period` (provisioning config, `admin/model.rs`) sets the ingest cadence.

## Roles and permissions

- `/_tick` and `/_flush` need the front service's key (`front_authorized`), like every request. They are bounded by VCL (GET only, cached for at least 1 s unless a continuation carries the CDN key), by the exact-path check, by the shield check and by the service-id check.
- `GET /api/cron-runs`, `POST /api/cron-runs/trigger` and `GET /api/sync-status` are admin-only (`authorize_admin`).

## Manual triggers and admin controls

- `POST /api/cron-runs/trigger` (empty body) runs `record_tick` with `trigger = "manual"` (`Shell::route`, `shell.rs`). It forces the claim, treats ingest, raw delete and (on the shield) maintenance as due, and writes the FOS manifest. It returns 409 `cron_busy` while a scheduled run holds the lease, and 409 when no service is installed. It does not flush; use `POST /api/admin/logs/flush` for that.
  - The web caller is in the Cloud adapter (`dispatchCloudRequest`, `frontend/lib/cloud-engine/adapter.ts`): it maps a `POST /api/admin/ingest-logs` with no `start_time`/`end_time` onto this trigger.
- `GET /api/cron-runs` returns `cron:state.runs` plus `last_tick_at`, `next_tick_at`, `clock_interval_s` (the probe interval in whole seconds, rounded up) and `clock` (`probe_interval_s`, `log_period_s`, `rum_log_period_s`), which `/logs` shows as "Each POP probes every 120 s (2× the 60 s request log period)". `last_tick_at` is the schedule record's `last_seen` on the shield, else the last run in KV.
- The per-stage endpoints (flush, sweep, delete-history, clear-cache, reconcile) are documented in each cron file.

## Telemetry

- **Idle ticks write nothing.** They are counted in the schedule record and handed to the next run, which writes them as `idle_ticks` and `idle_vcpu_ms` on its first `cron_runs` row. `/usage` adds them to Compute requests and vCPU, together with one request per distinct clock `run_id` and each row's `worker_executions`. If the record is evicted, the counts since the last run are lost; the run rows are not.
- **`cron_runs`:** one row per stage that ran (`StageRow::json`), including vCPU, calls used, `cache_lookups` (Core Cache operations), `more_pending` and the idle counters. Durable, held in the KV `logq_{sid}_{bucket}` outbox batch keys. The stage worker writes the maintenance stage's row itself; `/_flush` writes the flush row.
- **`cron_ticks`** is retired: nothing writes it since the dispatcher replaced it. Older rows stay readable on `/logs` until retention removes them.
- **`cron:state.runs`:** the last 50 runs in KV (`MAX_HISTORY_ENTRIES`).
- **Other:** `cron.tick` and `cron.schedule_unavailable` admin events; manual ticks write the FOS manifest.

## Constraints and gotchas

- **No memory between ticks:** every resume point is a KV record. The Core Cache record is an accelerator, not a source of truth.
- **Executions:** each probe that reaches Compute is one billed execution, idle or not, and each continuation adds one front request and one execution while a backlog lasts. At one execution a second, `/_tick` would be about 86,400 a day, 2.6 M a month, and `/_flush` doubles that; the sleep TTL cuts this while nothing is due. The probes themselves are billed front requests whatever reaches Compute; the Cost Estimator models them from the log period (`clockIntervalS`, [cost-methodology.md](../cost-methodology.md)).
- **Wall time:** the limits assume the 60 s trial limit and a documented 50 ms CPU per execution. Every guard measures from the start of the execution. Compaction enforces a 40 ms vCPU stop (`compaction.rs`), `summary_bundle` enforces 320–600 ms per-phase vCPU stops (`bundle.rs`), and ingest workers enforce an 800 ms vCPU stop (`worker.rs`) — none enforce a hard 50 ms cap across ingest.
- **KV writes:** repeated writes to one key within an execution are spaced at least 1.1 s apart (`kv_write_delay_ms`, `admin/transport.rs`).
- **Cadence:** the probe interval is the clock checks' `check_interval`: 1000 ms at provisioning, then `clock_interval_ms` from every reconcile. `CLOCK_INTERVAL_S` (1) remains the shield cache's minimum TTL and the fallback without an installed service. The ingest cadence comes from `log_period` (at least 60 s); the maintenance cadence is `MAINT_INTERVAL_S`. The Config Store keys `grace_s` and `run_interval_s` are legacy: provisioning still writes them (180 and 120) and the setup check still requires them, but nothing reads them, so changing them has no effect. Log rows and the outbox still use 120 s buckets (`ROW_BUCKET_S`).
- **Off-shield probes** return `off_shield`. A POP that cannot reach the shield runs nothing, by design.
- **Stage order:** ingest (with the maintenance stage in its dispatch batch) → raw_delete → rows → state save → release. `TICK_STAGES` is `["request_ingest", "rum_ingest", "raw_delete"]` (`admin/mod.rs`).

## Failure modes and recovery

- **The clock stops:** nothing runs. The "Ingestion clock" system check (`run_checks`, `checks.rs`) reads the schedule record on the shield and fails when no tick arrived within two probe intervals (at least 10 s), reading the interval from the front's `fla_clock` health check. It uses `schedule::check_seen`, not the raw `last_seen`: while no lease is held, the clock counts as seen up to the record's next scheduled wake (capped at `last_seen + REFRESH_S`), because that is exactly how long the shield serves the cached sleep answer without a probe reaching Compute. Once that wake passes with no probe, freshness stays pinned to it, so the check fails about 10 s after a missed wake. While a lease is held, Compute answers with up to a `5 s` TTL (`LEASE_POLL_TTL_S`), well inside the check limit. Off the shield it falls back to `cron:state.last_tick` with a 300 s limit (`DURABLE_CLOCK_LIMIT_S`) and warns. Use the manual trigger until the clock is fixed.
- **Core Cache evicted or unavailable:** the next tick finds no record, takes the lease and rebuilds the mirror from KV; nothing reruns, because the durable job state already records the last runs. If the claim errors, every tick reads KV until the cache recovers.
- **A holder dies mid-run:** its lease expires after 55 s and the next tick takes over. The jobs' own fences stop duplicate work.
- **No service or control plane:** the tick stores an unconfigured mirror and does nothing until the next refresh.
- **Ingest errors:** raw delete is skipped and ingest backs off 30 s. The maintenance stage was already dispatched; the flush is independent.

## Verification checklist

1. "Ingestion clock" passes, and `last_tick_at` on `/api/cron-runs` is seconds old.
2. `request_ingest` rows appear about once per log period, each carrying `idle_ticks` close to the seconds since the previous run.
3. `more_pending` on `cron_runs` clears within a few ticks after load stops, with `clock.continue` log events between the turns of a backlog.
4. Both clock health checks on the front service show `check_interval` equal to `clock_interval_ms` (`fla_clock`) and `FLUSH_CLOCK_INTERVAL_MS` (`fla_flush`).
5. No `logq_depth_high` warning.
6. The `ingest:watermark` minute advances and the raw backlog drains.
7. A manual trigger writes a manifest under `meta/cron-runs/` and an audit row.

## Tests

- `compute/cloud/tests/ingest/` (`catalog_and_retention.rs`, `core_and_backfill.rs`, `freshness.rs`, `plans_and_workers.rs`, `rum_and_wire_formats.rs`, `sweep_and_api.rs`):
  - `record_tick_logs_only_runs_carries_idle_ticks_and_keeps_fifty_runs`
  - `idle_ticks_and_flush_probes_make_no_backend_call_or_kv_write`
  - `duplicate_and_concurrent_ticks_run_a_due_job_once`
  - `an_evicted_schedule_is_rebuilt_from_kv_without_rerunning_jobs`
  - `ingest_is_scheduled_by_the_clamped_log_period_after_its_grace`
  - `idle_ticks_and_flush_probes_run_an_overdue_flush_sweep_and_reconcile_within_a_bounded_window`
  - `simulation::*`: two simulated days of 1 s `/_tick` and `/_flush` probes at 52 raw files per 60 s log period, with per-execution call and cache-op budgets, exact-row checks and ingest latency
- `compute/cloud/tests/service_jobs/cron_and_cmcd.rs` (`shield_ticks_manual_trigger_fos_manifest_and_audit_logs_end_to_end`), `compute/cloud/tests/service_jobs/provisioning.rs` (`reconcile_sets_the_front_clock_health_checks_from_the_log_periods`), `compute/cloud/tests/route_auth/auth_routes.rs` (`tick_requires_exact_path`)
- `compute/cloud/src/shell.rs`, `src/admin/schedule.rs`, `src/admin/reconcile.rs`, `src/checks.rs`, `compute/cloud/vcl/front/tests/front.test.vcl`

**Resource limits**
- Guarded limits enforced in Compute: `MAX_WINDOWS_PER_OBJECT` (12, `ingest/mod.rs`), `MAX_DECOMPRESSED_BYTES` (48 MiB, `ingest/convert.rs`), `MAX_PENDING_ENTRIES` (1,000, `telemetry/flush.rs`), `MAX_RECONCILE_KINDS` (32, `ingest/retention.rs`), and heap snapshots (`heap_mib`, `sdk.rs`).

**Operational telemetry & admin surfaces**
- KV operation, Core Cache replace, and purge counters per tick are recorded on every `cron_runs` row (`kv_ops`, `cache_replaces`, `purges`, `StageRow::json`) and summed by `/usage`.
- Clock health is surfaced as the "Ingestion clock" system check on `/admin` and the Cron Runs tab on `/logs`. Quarantine inspection and purge live in `QuarantineSection` on `/admin` (`frontend/app/admin/page.tsx`).

**Edition scope & parity**
- Cadence: `fla_clock` probes every 120 s per POP (`clock_interval_ms`, `2×` the shortest log period clamped to 1–120 s) and `fla_flush` probes every 240 s per POP (`FLUSH_CLOCK_INTERVAL_MS`), with shield sleep-TTL caching up to 60 s when idle (up to 5 s while a lease is held); ingest follows `sync_interval = max(5, log_period)` (with `log_period` held to at least 60 s).
- Progress updates use polling on Cloud rather than SSE (with live `/api/ingest/events` notifications for `request`, `rum`, and `service_sync` completion).
- High-Scale-only jobs not applicable on Cloud: `insights-prewarmer`, `alerts-evaluation`, `bot-data-refresh`, `rdns-enrichment`, `share-audit-purge`, `gap-heal`, `full-sync`, `metadata-cleanup`, `dr-state-sync`. (NGWAF verified bots sync runs on Cloud via the `ngwaf_bots` maintenance stage — see [ngwaf-bots.md](ngwaf-bots.md).)

## Code

- `compute/cloud/vcl/front/main.vcl`: method check and query drop (`vcl_recv`), 1 s or sleep TTL (`vcl_fetch`).
- `compute/cloud/infra/provision.py`: backends and shield (`backend`, `resource_plan`), health checks (`clock_healthcheck`, `flush_clock_backend`), `clock_interval_s` (`resource_plan`), conditions (`bootstrap`).
- `compute/cloud/src/main.rs` (`main`): the early clock acknowledgement.
- `compute/cloud/src/shell.rs`: `clock_response` and `clock_ack`, `/_tick` and `/_flush` and the manual trigger (`Shell::route`), `continue_clock`.
- `compute/cloud/src/admin/schedule.rs`: the claim (`claim`), due rules (`due`), sleep TTL (`next_ttl_s`), release (`release`) and `last_seen` / `check_seen`.
- `compute/cloud/src/admin/mod.rs`: `clock_ttl_s`, budget constants (`admit_stage`, `CRON_STATE_CALLS`, `TICK_TAIL`, `RAW_DELETE_CALLS`, `INGEST_RESERVE`), `record_flush`, `record_tick` and `dispatch`.
- `compute/cloud/src/admin/stage.rs`, `compute/cloud/src/admin/logs.rs`: the stage worker and `maintenance_stage`.
- `compute/cloud/src/admin/transport.rs`: wall timeouts and `BackendBudget`.
