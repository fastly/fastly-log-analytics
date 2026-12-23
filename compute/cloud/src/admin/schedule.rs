//! The `/_tick` dispatcher's schedule.
//!
//! The front service's `/_tick` health check probes `fla` every `1..=120` s (`clock_interval_ms`,
//! shield-cached for `1` s, up to `5` s while a lease is held, or up to `60` s while idle via `x-fla-tick-ttl`). Each
//! tick claims the Core Cache schedule record with one serialized replace (`ReplaceStrategy::
//! Wait` queues concurrent replaces of the key, so two ticks cannot both take the lease). The
//! claim either records an idle tick (`last_seen` and the idle counters, nothing else: no
//! backend call and no KV write) or takes the lease (`owner`, `lease_until`) for one execution
//! that then loads the durable state and runs the jobs that are due. The durable truth stays in
//! KV `cron:state` (`CronState::jobs`); the record mirrors it and is rebuilt from it after an
//! eviction. Completion writes KV first and then releases the lease with an owner-checked
//! replace, so an evicted or expired record can never bring a finished job back.
//!
//! Every job keeps its own fencing (ingest plan/watermark CAS, the deleteq CAS, the flush KV
//! lease), so the claim is what keeps idle ticks free; a duplicate dispatch after a lost record
//! finds nothing to do.

use super::model::CronState;
use crate::shell::{Clock, CoreCacheEntry, CoreCacheError};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::time::Duration;

pub trait ScheduleStore: Clock {
    fn vcpu_ms(&self) -> u64;
    fn on_log_shield(&self) -> bool;
    fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError>;
    fn core_cache_replace(
        &self,
        key: &str,
        surrogate_keys: &[&str],
        ttl: Duration,
        update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
    ) -> Result<(), CoreCacheError>;
}

impl<T: crate::shell::Runtime + ?Sized> ScheduleStore for T {
    fn vcpu_ms(&self) -> u64 {
        crate::shell::Runtime::vcpu_ms(self)
    }

    fn on_log_shield(&self) -> bool {
        crate::shell::Runtime::on_log_shield(self)
    }

    fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
        crate::shell::Runtime::core_cache_lookup(self, key)
    }

    fn core_cache_replace(
        &self,
        key: &str,
        surrogate_keys: &[&str],
        ttl: Duration,
        update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
    ) -> Result<(), CoreCacheError> {
        crate::shell::Runtime::core_cache_replace(self, key, surrogate_keys, ttl, update)
    }
}

/// One record per install (one install logs one service in its own account).
pub const SCHED_KEY: &str = "fla-sched-v1";
/// The `/_flush` probe's own wake record.
pub const FLUSH_SCHED_KEY: &str = "fla-flush-sched-v1";
/// The holder's whole execution: the 40 s work guard, the telemetry and state tail, margin.
pub const LEASE_S: u64 = 55;
/// Maximum shield-cache TTL while a lease is actively held, avoiding 1/sec no-op Compute wakes.
pub const LEASE_POLL_TTL_S: u64 = 5;
/// v3's `sync_interval = max(5, log_period)`.
pub const MIN_PERIOD_S: u64 = 5;
/// Log-delivery grace allowance past a polling period boundary.
pub const INGEST_GRACE_S: u64 = 12;

pub fn ingest_grace_s(_log_period_s: u64) -> u64 {
    INGEST_GRACE_S
}
/// While recent uploads arrived, re-poll at [`ingest_tail_poll_s`] for one log period so
/// unsynchronized POP flushes are picked up promptly without polling during idle periods.
pub const INGEST_TAIL_POLL_S: u64 = 5;
/// Maximum active-tail polling interval for longer log periods (`period / 4`, capped at 15 s).
pub const INGEST_TAIL_POLL_MAX_S: u64 = 15;

pub fn ingest_tail_poll_s(log_period_s: u64) -> u64 {
    (period_s(log_period_s) / 4).clamp(INGEST_TAIL_POLL_S, INGEST_TAIL_POLL_MAX_S)
}
/// One maintenance stage dispatch per this many seconds (the 120 s clock's old cadence) ...
pub const MAINT_INTERVAL_S: u64 = 120;
/// Bounded catch-up cadence for `summary_bundle` when an ingest backlog is active.
pub const MAINT_BACKLOG_INTERVAL_S: u64 = 30;
/// ... or this many while `summary_bundle` has work left, so closed hours get their bundles
/// within minutes instead of falling behind the windows ingest writes.
pub const MAINT_CATCHUP_S: u64 = 2;

/// Whether maintenance catches up after an answered stage execution: `summary_bundle`'s own
/// answer when the rotation reached it, otherwise the previous one, so turns that other stages
/// take keep the cadence.
pub fn maint_catching_up(previous: bool, bundle_pending: Option<bool>) -> bool {
    bundle_pending.unwrap_or(previous)
}
/// Request and RUM compaction share one job, apart from the maintenance rotation. Only an
/// actionable backlog gets `COMPACT_CATCHUP_S`; blocked runs without progress wait the interval.
pub const COMPACT_INTERVAL_S: u64 = 60;
/// Bounded catch-up cadence for compaction when both compact and ingest have active backlogs.
pub const COMPACT_BACKLOG_INTERVAL_S: u64 = 15;
pub const COMPACT_CATCHUP_S: u64 = 2;
/// How often an idle schedule re-reads KV, so config changes (log period, a new install) and
/// writes made off the shield reach the mirror without a job running.
pub const REFRESH_S: u64 = 60;
/// Backoff after a failed job; a busy one retries after `BUSY_RETRY_S`.
pub const RETRY_S: u64 = 30;
pub const BUSY_RETRY_S: u64 = 5;
/// Steady-state idle `request_ingest` dispatches buffered in Core Cache per durable KV flush.
pub const IDLE_WRITE_BATCH: u32 = 6;
/// An idle `/_flush` probe wakes a real flush this often; one that left work wakes the next.
pub const FLUSH_WAKE_S: u64 = 60;
const RECORD_TTL: Duration = Duration::from_secs(86_400);

/// Positive evidence from one compact-only worker reply, never inferred from dispatcher status.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactIdle {
    pub request_compact: bool,
    pub rum_compact: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobState {
    /// Attribution from actual execution; legacy global state is not service evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_idle: Option<CompactIdle>,
    #[serde(default)]
    pub last_run: Option<u64>,
    /// Ingest only: the newest period index (`(t - ingest_grace_s) / period`) fully ingested.
    #[serde(default)]
    pub last_success_period: Option<u64>,
    /// Clamped cadence of `last_success_period`. Legacy or changed-cadence watermarks are
    /// ignored until a successful bounded ingest replaces them; backlog and fencing stay intact.
    #[serde(default)]
    pub last_success_period_s: Option<u64>,
    #[serde(default)]
    pub retry_after: u64,
    /// The last run left work: due again on the next tick (catch-up).
    #[serde(default)]
    pub more_pending: bool,
    #[serde(default)]
    pub last_status: String,
    #[serde(default)]
    pub last_duration_ms: u64,
    /// Consecutive `request_ingest` runs that found no raw files and left no pending work.
    #[serde(default)]
    pub idle_streak: u32,
    /// Timestamp of the last productive run (found/converted work), driving active-tail polling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_productive: Option<u64>,
    /// Downstream idle check hint (`next_compaction_check`, idle maintenance cycle backoff) so
    /// the shield Core Cache mirror does not dispatch workers until useful work can exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_at: Option<u64>,
    /// Compute service version that last executed this job, so a new deploy runs one
    /// confirmation pass even when idle backoff would otherwise skip it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_version: Option<String>,
}

impl JobState {
    fn success_period(&self, log_period_s: u64) -> Option<u64> {
        self.last_success_period
            .filter(|_| self.last_success_period_s == Some(period_s(log_period_s)))
    }

    pub fn record_success(&mut self, period: u64, log_period_s: u64) {
        self.last_success_period = self.success_period(log_period_s).max(Some(period));
        self.last_success_period_s = Some(period_s(log_period_s));
    }

    fn active_tail_next(&self, period: u64) -> Option<u64> {
        let (prod_at, last_run) = self.last_productive.zip(self.last_run)?;
        let tail_end = prod_at.saturating_add(period);
        let tail_next = last_run.saturating_add(ingest_tail_poll_s(period));
        (tail_next < tail_end).then_some(tail_next)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Jobs {
    #[serde(default)]
    pub ingest: JobState,
    #[serde(default)]
    pub raw_delete: JobState,
    #[serde(default)]
    pub maint: JobState,
    /// The RUM stream's ingest, on its own log period.
    #[serde(default)]
    pub rum: JobState,
    /// Request compaction, on its own cadence so a backlog never waits for the rotation.
    #[serde(default)]
    pub compact: JobState,
}

impl Jobs {
    /// The later run wins. Watermarks advance monotonically only within the same known cadence.
    pub fn merge(&mut self, ours: &Jobs) {
        for (mine, theirs) in [
            (&mut self.ingest, &ours.ingest),
            (&mut self.raw_delete, &ours.raw_delete),
            (&mut self.maint, &ours.maint),
            (&mut self.rum, &ours.rum),
            (&mut self.compact, &ours.compact),
        ] {
            let same_cadence = mine.last_success_period_s.is_some()
                && mine.last_success_period_s == theirs.last_success_period_s;
            let success = mine.last_success_period.max(theirs.last_success_period);
            let productive = mine.last_productive.max(theirs.last_productive);
            if theirs.last_run >= mine.last_run {
                *mine = theirs.clone();
            }
            if same_cadence {
                mine.last_success_period = success;
            }
            mine.last_productive = productive;
        }
    }
}

/// What the dispatcher needs to decide due-ness without reading KV.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mirror {
    pub configured: bool,
    pub log_period_s: u64,
    pub jobs: Jobs,
    /// The RUM endpoint's log period; `0` while RUM is off.
    #[serde(default)]
    pub rum_log_period_s: u64,
    /// Whether request compaction is configured, so its job is scheduled.
    #[serde(default)]
    pub compaction: bool,
}

impl Mirror {
    pub fn from_state(state: &CronState, log_period: Option<u32>) -> Self {
        Self {
            configured: log_period.is_some(),
            log_period_s: log_period.map_or(crate::logging::DEFAULT_LOG_PERIOD as u64, u64::from),
            jobs: state.jobs.clone(),
            rum_log_period_s: 0,
            compaction: false,
        }
    }

    /// Schedules the request compaction job while compaction is configured.
    pub fn with_compaction(mut self, enabled: bool) -> Self {
        self.compaction = enabled;
        self
    }

    /// Schedules RUM ingest on `rum_log_period` (`None` while RUM is off).
    pub fn with_rum(mut self, rum_log_period: Option<u32>) -> Self {
        self.rum_log_period_s = rum_log_period.map_or(0, |p| u64::from(p.max(1)));
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeferredIdleRun {
    pub run: super::model::CronRun,
    pub row: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_rows: Vec<serde_json::Value>,
}

/// The Core Cache record. Not durable: everything but `last_seen` and the idle counters is
/// rebuilt from KV.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sched {
    #[serde(default)]
    pub last_seen: u64,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub lease_until: u64,
    #[serde(default)]
    pub idle_ticks: u64,
    #[serde(default)]
    pub idle_vcpu_ms: u64,
    #[serde(default)]
    pub refreshed_at: u64,
    #[serde(default)]
    pub mirror: Mirror,
    /// The flush record only: when an idle `/_flush` probe next starts a real flush.
    #[serde(default)]
    pub wake_at: u64,
    /// The clock record only: a dispatch that failed before writing a mirror holds further
    /// ticks off until then.
    #[serde(default)]
    pub retry_after: u64,
    /// `cron:state` generation from the last durable KV read/write on the shield, so deferred
    /// idle dispatches detect when an external writer (such as `backfill`) updates `cron:state`.
    #[serde(default)]
    pub cron_generation: Option<String>,
    /// Steady-state idle `request_ingest` dispatches buffered in Core Cache until the
    /// [`IDLE_WRITE_BATCH`]-th idle dispatch or the next productive/maintenance/manual dispatch
    /// flushes their `CronRuns` outbox rows and `cron:state` history together.
    #[serde(default)]
    pub deferred_idle: Vec<DeferredIdleRun>,
}

/// Whether the clock record wants a run: past any dispatch backoff, a job is due or the mirror
/// is stale.
pub fn tick_wanted(record: &Sched, now: u64) -> bool {
    now >= record.retry_after
        && (now >= record.refreshed_at + REFRESH_S || due(&record.mirror, now).any())
}

/// When [`tick_wanted`] next becomes `true` for `record`.
pub fn tick_wake_at(record: &Sched) -> u64 {
    let refresh_at = record.refreshed_at.saturating_add(REFRESH_S);
    let due_at = if record.mirror.configured {
        let jobs = &record.mirror.jobs;
        let ingest_at = if jobs.ingest.more_pending || jobs.ingest.last_success_period.is_none() {
            jobs.ingest.retry_after
        } else {
            next_ingest_at(&record.mirror)
        };
        let raw_delete_at = if jobs.raw_delete.more_pending {
            jobs.raw_delete.retry_after
        } else {
            u64::MAX
        };
        let maint_at = maint_at(jobs);
        let rum_at = if mirror_rum_off(&record.mirror) {
            u64::MAX
        } else if jobs.rum.more_pending || jobs.rum.last_success_period.is_none() {
            jobs.rum.retry_after
        } else {
            next_rum_at(&record.mirror)
        };
        let compact_at = if record.mirror.compaction {
            compact_at(jobs)
        } else {
            u64::MAX
        };
        ingest_at
            .min(raw_delete_at)
            .min(maint_at)
            .min(rum_at)
            .min(compact_at)
    } else {
        u64::MAX
    };
    refresh_at.min(due_at).max(record.retry_after)
}

/// Whether the flush record wants a run.
pub fn flush_wanted(record: &Sched, now: u64) -> bool {
    now >= record.wake_at
}

/// When [`flush_wanted`] next becomes `true` for `record`.
pub fn flush_wake_at(record: &Sched) -> u64 {
    record.wake_at
}

/// How many seconds the shield may cache a probe response before Compute next wants a wake.
/// Returns `1` off the shield, when no record is cached, or when work is already due with no
/// lease held; returns up to [`LEASE_POLL_TTL_S`] (capped at remaining lease time) while a lease
/// is held; otherwise sleeps until `wake_at(record)`, capped at [`REFRESH_S`].
pub fn next_ttl_s(
    runtime: &impl ScheduleStore,
    key: &str,
    wanted: fn(&Sched, u64) -> bool,
    wake_at: fn(&Sched) -> u64,
) -> u64 {
    next_ttl_s_capped(runtime, key, wanted, wake_at, REFRESH_S)
}

/// Like [`next_ttl_s`], with an explicit upper bound `max_ttl_s` instead of [`REFRESH_S`].
pub fn next_ttl_s_capped(
    runtime: &impl ScheduleStore,
    key: &str,
    wanted: fn(&Sched, u64) -> bool,
    wake_at: fn(&Sched) -> u64,
    max_ttl_s: u64,
) -> u64 {
    if !runtime.on_log_shield() {
        return 1;
    }
    let now = runtime.now();
    let Some(record) = peek(runtime, key) else {
        return 1;
    };
    if record.lease_until > now {
        return record
            .lease_until
            .saturating_sub(now)
            .clamp(1, LEASE_POLL_TTL_S);
    }
    if wanted(&record, now) {
        return 1;
    }
    wake_at(&record)
        .saturating_sub(now)
        .clamp(1, max_ttl_s.max(1))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Due {
    /// The period index a successful ingest reaches.
    pub ingest: Option<u64>,
    pub raw_delete: bool,
    pub maint: bool,
    /// The RUM period index a successful RUM ingest reaches.
    pub rum: Option<u64>,
    pub compact: bool,
}

impl Due {
    pub fn any(&self) -> bool {
        self.ingest.is_some() || self.raw_delete || self.maint || self.rum.is_some() || self.compact
    }
}

fn mirror_rum_off(mirror: &Mirror) -> bool {
    mirror.rum_log_period_s == 0
}

pub fn period_s(log_period_s: u64) -> u64 {
    log_period_s.max(MIN_PERIOD_S)
}

/// Polling period reached by `now`, not a claim that upstream delivery is complete.
pub fn ready_period(now: u64, log_period_s: u64) -> u64 {
    now.saturating_sub(ingest_grace_s(log_period_s)) / period_s(log_period_s)
}

/// When ingest is next due with no backlog: the end of the next polling period.
pub fn next_ingest_at(mirror: &Mirror) -> u64 {
    let period = period_s(mirror.log_period_s);
    let cadence_at = mirror.jobs.ingest.success_period(period).map_or(0, |p| {
        p.saturating_add(1)
            .saturating_mul(period)
            .saturating_add(ingest_grace_s(mirror.log_period_s))
    });
    mirror
        .jobs
        .ingest
        .active_tail_next(period)
        .map_or(cadence_at, |tail_next| tail_next.min(cadence_at))
        .max(mirror.jobs.ingest.retry_after)
}

/// When RUM ingest is next due with no backlog, as [`next_ingest_at`] on the RUM period.
pub fn next_rum_at(mirror: &Mirror) -> u64 {
    let period = period_s(mirror.rum_log_period_s);
    mirror
        .jobs
        .rum
        .success_period(period)
        .map_or(0, |p| {
            p.saturating_add(1)
                .saturating_mul(period)
                .saturating_add(rum_grace_s(mirror.rum_log_period_s))
        })
        .max(mirror.jobs.rum.retry_after)
}

fn rum_grace_s(log_period_s: u64) -> u64 {
    ingest_grace_s(log_period_s)
}

pub fn ready_rum_period(now: u64, log_period_s: u64) -> u64 {
    now.saturating_sub(rum_grace_s(log_period_s)) / period_s(log_period_s)
}

fn bundle_catchup_yields(jobs: &Jobs, now: u64) -> bool {
    jobs.maint.more_pending
        && jobs.maint.retry_after > 0
        && jobs.ingest.more_pending
        && jobs
            .maint
            .last_run
            .is_some_and(|last| now < last.saturating_add(MAINT_BACKLOG_INTERVAL_S))
}

fn compact_catchup_yields(jobs: &Jobs, now: u64) -> bool {
    let interval = if jobs.compact.more_pending {
        COMPACT_BACKLOG_INTERVAL_S
    } else {
        COMPACT_INTERVAL_S
    };
    jobs.ingest.more_pending
        && match jobs.compact.last_run {
            Some(last) => now < last.saturating_add(interval),
            None => jobs
                .ingest
                .last_productive
                .is_none_or(|prod| now < prod.saturating_add(interval)),
        }
}

pub fn due(mirror: &Mirror, now: u64) -> Due {
    if !mirror.configured {
        return Due::default();
    }
    let jobs = &mirror.jobs;
    let ready = ready_period(now, mirror.log_period_s);
    let active_tail = !jobs.ingest.more_pending
        && jobs
            .ingest
            .active_tail_next(period_s(mirror.log_period_s))
            .is_some_and(|tail_next| now >= tail_next);
    let ingest_at = if jobs.ingest.more_pending {
        jobs.ingest.retry_after
    } else {
        next_ingest_at(mirror)
    };
    let ingest = (now >= ingest_at
        && (jobs.ingest.more_pending
            || active_tail
            || jobs.ingest.success_period(mirror.log_period_s) < Some(ready)))
    .then_some(ready);
    Due {
        ingest,
        raw_delete: jobs.raw_delete.more_pending && now >= jobs.raw_delete.retry_after,
        maint: !bundle_catchup_yields(jobs, now) && now >= maint_at(jobs),
        rum: (!mirror_rum_off(mirror) && now >= jobs.rum.retry_after)
            .then(|| ready_rum_period(now, mirror.rum_log_period_s))
            .filter(|ready| {
                jobs.rum.more_pending
                    || jobs.rum.success_period(mirror.rum_log_period_s) < Some(*ready)
            }),
        compact: mirror.compaction && !compact_catchup_yields(jobs, now) && now >= compact_at(jobs),
    }
}

/// When the maintenance job next runs: its catch-up time while it has a backlog (yielding
/// `summary_bundle` catch-up to an active ingest backlog, while `Delete Data` never yields),
/// otherwise its interval after the last run.
pub fn maint_at(jobs: &Jobs) -> u64 {
    let bundle_catchup = jobs.maint.more_pending && jobs.maint.retry_after > 0;
    if jobs.maint.more_pending && !(bundle_catchup && jobs.ingest.more_pending) {
        jobs.maint.retry_after
    } else {
        let interval = if bundle_catchup && jobs.ingest.more_pending {
            MAINT_BACKLOG_INTERVAL_S
        } else {
            MAINT_INTERVAL_S
        };
        jobs.maint
            .last_run
            .map_or(0, |last| last.saturating_add(interval))
            .max(jobs.maint.next_check_at.unwrap_or(0))
            .max(jobs.maint.retry_after)
    }
}

/// When the compaction job next runs: its catch-up time while it has a backlog, otherwise its
/// interval after the last run (or any mirrored `next_check_at` when idle).
pub fn compact_at(jobs: &Jobs) -> u64 {
    // Compaction rides along the ingest tick, which waits for it, so while ingest itself has a
    // backlog the 2s catch-up cadence would take ingest's budget; use a bounded backlog interval
    // when compaction also has pending work, or the full interval otherwise.
    let interval = if jobs.compact.more_pending && jobs.ingest.more_pending {
        COMPACT_BACKLOG_INTERVAL_S
    } else {
        COMPACT_INTERVAL_S
    };
    if jobs.compact.more_pending && !jobs.ingest.more_pending {
        jobs.compact.retry_after
    } else if jobs.ingest.more_pending && jobs.compact.last_run.is_none() {
        jobs.ingest
            .last_productive
            .map_or(u64::MAX, |prod| prod.saturating_add(interval))
            .max(jobs.compact.next_check_at.unwrap_or(0))
            .max(jobs.compact.retry_after)
    } else {
        jobs.compact
            .last_run
            .map_or(0, |last| last.saturating_add(interval))
            .max(jobs.compact.next_check_at.unwrap_or(0))
            .max(jobs.compact.retry_after)
    }
}

/// Read-only projection of the dispatcher's jobs. Rotating stages have no independent timer.
pub fn task_schedules(
    runtime: &impl ScheduleStore,
    state: &CronState,
    service: Option<&super::model::Service>,
) -> Vec<serde_json::Value> {
    use serde_json::json;
    let Some(service) = service else {
        return Vec::new();
    };
    let now = runtime.now();
    let mirror = Mirror::from_state(state, Some(service.log_period))
        .with_rum(service.rum.enabled.then_some(service.rum.log_period));
    let jobs = &mirror.jobs;
    let raw_delete_execution =
        (jobs.raw_delete.service_id.as_deref() == Some(service.service_id.as_str())).then(|| {
            let status = match jobs.raw_delete.last_status.as_str() {
                status @ ("idle" | "done" | "partial" | "busy" | "error" | "missed"
                | "unprovisioned") => status,
                _ => "unknown",
            };
            json!({
                "service_id": service.service_id,
                "last_run": jobs.raw_delete.last_run,
                "status": status,
                "more_pending": jobs.raw_delete.more_pending,
                "retry_after": jobs.raw_delete.retry_after,
            })
        });
    let pending_at = |job: &JobState| job.more_pending.then_some(job.retry_after.max(now));
    let ingest_at = |job: &JobState, next: u64| {
        if job.more_pending {
            job.retry_after.max(now)
        } else {
            next.max(now)
        }
    };
    let maint_at = maint_at(jobs).max(now);
    let entry =
        |task: &str, last: Option<u64>, next: Option<u64>, interval: Option<u64>, basis: &str| {
            json!({
                "task": task,
                "last_run_time": last.map(super::rfc3339_from_secs),
                "next_run_time": next.map(super::rfc3339_from_secs),
                "interval_s": interval,
                "schedule_basis": basis,
            })
        };
    let mut schedules = vec![
        entry(
            super::TICK_STAGES[0],
            jobs.ingest.last_run,
            Some(ingest_at(&jobs.ingest, next_ingest_at(&mirror))),
            Some(period_s(mirror.log_period_s)),
            "log_period",
        ),
        entry(
            super::TICK_STAGES[1],
            jobs.rum.last_run,
            service
                .rum
                .enabled
                .then(|| ingest_at(&jobs.rum, next_rum_at(&mirror))),
            service
                .rum
                .enabled
                .then(|| period_s(mirror.rum_log_period_s)),
            "log_period",
        ),
        entry(
            super::TICK_STAGES[2],
            jobs.raw_delete.last_run,
            pending_at(&jobs.raw_delete),
            None,
            "pending_work",
        ),
        entry(
            "maintenance",
            jobs.maint.last_run,
            Some(maint_at),
            Some(MAINT_INTERVAL_S),
            "dispatcher",
        ),
        entry(
            "log_flush",
            None,
            peek(runtime, FLUSH_SCHED_KEY).map(|record| record.wake_at.max(now)),
            Some(FLUSH_WAKE_S),
            "flush_wake",
        ),
        entry(
            "cloud_ingest_clock",
            state.last_tick,
            next_tick_at(runtime, state.last_tick),
            // The front clock health checks probe at this interval (whole seconds, rounded up).
            Some(super::reconcile::clock_interval_ms(service).div_ceil(1000)),
            "coordinator",
        ),
    ];
    schedules[2]["execution"] = raw_delete_execution.into();
    if !service.rum.enabled {
        schedules[1]["disabled_reason"] = json!("RUM is disabled");
    }
    for task in super::logs::MAINT_STAGES {
        let mut row = if task == "request_compact" && service.compaction.target_bytes().is_some() {
            entry(
                task,
                jobs.compact.last_run,
                Some(compact_at(jobs).max(now)),
                Some(COMPACT_INTERVAL_S),
                "dispatcher",
            )
        } else if task == "storage_reconcile" {
            entry(
                task,
                None,
                None,
                Some(crate::ingest::retention::RECONCILE_INTERVAL_S),
                "maintenance_turn",
            )
        } else {
            entry(task, None, None, None, "maintenance_turn")
        };
        if task == "delete_data" && service.data_reset.is_none() {
            row["disabled_reason"] = json!("No manual data reset is queued");
        }
        if task == "request_compact" {
            let mut executions = json!({});
            let job = &jobs.compact;
            if service.compaction.target_bytes().is_none() {
                row["disabled_reason"] = json!("Request compaction is disabled");
            } else if !super::reset::fencing(service)
                && job.service_id.as_deref() == Some(service.service_id.as_str())
                && job.last_status == "done"
                && job.last_run.is_some_and(|at| {
                    at <= now
                        && now
                            < at.saturating_add(COMPACT_INTERVAL_S)
                                .max(job.next_check_at.unwrap_or(0))
                })
            {
                let idle = job.compact_idle.unwrap_or_default();
                for (kind, verified) in [
                    ("request_compact", idle.request_compact),
                    (
                        "rum_compact",
                        idle.rum_compact && service.rum.enabled && service.data_reset.is_none(),
                    ),
                ] {
                    if verified {
                        executions[kind] = json!({
                            "service_id": service.service_id, "last_run": job.last_run,
                            "status": "idle", "more_pending": false, "retry_after": 0,
                        });
                    }
                }
            }
            row["dataset_executions"] = executions;
        }
        schedules.push(row);
    }
    schedules.push(entry(
        "catalog_gc",
        None,
        None,
        Some(crate::ingest::catalog_gc::GC_INTERVAL_S),
        "maintenance_turn",
    ));
    for row in &mut schedules {
        let Some(task) = row["task"].as_str() else {
            continue;
        };
        if let Some(health) = state.stage_health.get(task) {
            let existing = row["last_run_time"].as_str().and_then(|s| {
                // Compare RFC3339 strings directly (UTC Z format from rfc3339_from_secs).
                let candidate = super::rfc3339_from_secs(health.last_run);
                (s >= candidate.as_str()).then_some(())
            });
            if existing.is_none() {
                row["last_run_time"] = json!(super::rfc3339_from_secs(health.last_run));
            }
            row["last_outcome"] = json!(health.outcome);
            if let Some(code) = &health.last_error_code {
                row["last_error_code"] = json!(code);
            }
        }
    }
    schedules
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Claim {
    /// Nothing due; the tick was counted.
    Idle,
    /// Another execution holds the lease; the tick was counted.
    Busy,
    /// This execution holds the lease. The idle counters are handed to it (and zeroed in the
    /// record) to go on its cron_runs rows, or back via [`release`].
    Run { idle_ticks: u64, idle_vcpu_ms: u64 },
}

fn decode(entry: Option<CoreCacheEntry>) -> Option<Sched> {
    entry.and_then(|(body, _)| serde_json::from_slice(&body).ok())
}

fn encode(record: &Sched) -> CoreCacheEntry {
    (serde_json::to_vec(record).unwrap_or_default(), Vec::new())
}

/// The atomic claim: one serialized replace of `key`. `force` (a manual run) takes a free lease
/// even when `wanted` says nothing is due. A missing record takes the lease to rebuild it.
pub fn claim(
    runtime: &impl ScheduleStore,
    key: &str,
    token: &str,
    force: bool,
    wanted: fn(&Sched, u64) -> bool,
) -> Result<Claim, String> {
    claim_with_record(runtime, key, token, force, wanted).map(|(claim, _)| claim)
}

/// Like [`claim`], also returning the snapshot of the [`Sched`] record written on claim.
pub fn claim_with_record(
    runtime: &impl ScheduleStore,
    key: &str,
    token: &str,
    force: bool,
    wanted: fn(&Sched, u64) -> bool,
) -> Result<(Claim, Sched), String> {
    let now = runtime.now();
    let vcpu = runtime.vcpu_ms();
    let outcome = RefCell::new(Claim::Idle);
    let snapshot = RefCell::new(Sched::default());
    runtime
        .core_cache_replace(key, &[], RECORD_TTL, &|existing| {
            let found = decode(existing);
            let rebuild = found.is_none();
            let mut record = found.unwrap_or_default();
            record.last_seen = now;
            let held = record.lease_until > now && record.owner.as_deref() != Some(token);
            let wanted = force || rebuild || wanted(&record, now);
            *outcome.borrow_mut() = if held {
                Claim::Busy
            } else if wanted {
                record.owner = Some(token.to_owned());
                record.lease_until = now + LEASE_S;
                Claim::Run {
                    idle_ticks: std::mem::take(&mut record.idle_ticks),
                    idle_vcpu_ms: std::mem::take(&mut record.idle_vcpu_ms),
                }
            } else {
                Claim::Idle
            };
            if !matches!(*outcome.borrow(), Claim::Run { .. }) {
                record.idle_ticks += 1;
                record.idle_vcpu_ms += vcpu;
            }
            *snapshot.borrow_mut() = record.clone();
            encode(&record)
        })
        .map_err(|error| format!("schedule_claim_failed:{error:?}"))?;
    Ok((outcome.into_inner(), snapshot.into_inner()))
}

/// Ends a run after its durable write: clears the lease if this execution still holds it and
/// applies `update` (the new mirror or wake time), and hands back idle counters no cron_runs row
/// carried. A lease that expired and was taken over is left to its new holder, whose own
/// release updates the record; so is a record with no owner, which a newer run already released
/// (or an eviction emptied, and the next claim rebuilds).
pub fn release(
    runtime: &impl ScheduleStore,
    key: &str,
    token: &str,
    update: &dyn Fn(&mut Sched),
    idle: (u64, u64),
) -> Result<(), String> {
    let now = runtime.now();
    runtime
        .core_cache_replace(key, &[], RECORD_TTL, &|existing| {
            let mut record = decode(existing).unwrap_or_default();
            if record.owner.as_deref() == Some(token) {
                record.owner = None;
                record.lease_until = 0;
                record.refreshed_at = now;
                update(&mut record);
            }
            record.idle_ticks += idle.0;
            record.idle_vcpu_ms += idle.1;
            encode(&record)
        })
        .map_err(|error| format!("schedule_release_failed:{error:?}"))
}

/// Whether a clock turn that just finished should start the next one now rather than wait for a
/// probe: on the shield, with the record still wanting a run and no lease held.
pub fn clock_continue_wanted(runtime: &impl ScheduleStore, path: &str) -> bool {
    if !runtime.on_log_shield() {
        return false;
    }
    let now = runtime.now();
    match path {
        "/_tick" => continue_wanted(peek(runtime, SCHED_KEY).as_ref(), now, tick_wanted),
        "/_flush" => continue_wanted(peek(runtime, FLUSH_SCHED_KEY).as_ref(), now, flush_wanted),
        _ => false,
    }
}

fn continue_wanted(record: Option<&Sched>, now: u64, wanted: fn(&Sched, u64) -> bool) -> bool {
    record.is_some_and(|record| record.lease_until <= now && wanted(record, now))
}

/// The cached record, read without claiming (status surfaces and the health check).
pub fn peek(runtime: &impl ScheduleStore, key: &str) -> Option<Sched> {
    decode(runtime.core_cache_lookup(key).ok().flatten())
}

/// When the clock was last seen: the IAD record's `last_seen` on the shield, else `None` with
/// the caller falling back to the durable last run.
pub fn last_seen(runtime: &impl ScheduleStore) -> Option<u64> {
    runtime
        .on_log_shield()
        .then(|| peek(runtime, SCHED_KEY))
        .flatten()
        .map(|record| record.last_seen)
}

/// Effective clock freshness for system checks on the shield: while the shield is intentionally
/// caching `/_tick` until its next scheduled wake, the clock is healthy through that wake time;
/// once the wake time passes without a probe, freshness stays pinned to the missed wake so the
/// 10 s staleness check fires on schedule.
pub fn check_seen(runtime: &impl ScheduleStore) -> Option<u64> {
    if !runtime.on_log_shield() {
        return None;
    }
    let now = runtime.now();
    let record = peek(runtime, SCHED_KEY)?;
    if record.lease_until <= record.last_seen {
        let wake = tick_wake_at(&record).min(record.last_seen.saturating_add(REFRESH_S));
        Some(record.last_seen.max(wake.min(now)))
    } else {
        Some(record.last_seen)
    }
}

/// When the clock will next wake on the shield, else `last_tick + 1`.
pub fn next_tick_at(runtime: &impl ScheduleStore, last_tick: Option<u64>) -> Option<u64> {
    if runtime.on_log_shield() {
        if let Some(record) = peek(runtime, SCHED_KEY) {
            let now = runtime.now();
            let wake = if record.lease_until > now || tick_wanted(&record, now) {
                now.saturating_add(1)
            } else {
                tick_wake_at(&record).min(record.last_seen.max(now).saturating_add(REFRESH_S))
            };
            return Some(wake);
        }
    }
    last_tick.map(|ts| ts.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_continues_only_while_the_clock_record_wants_a_run_and_no_lease_is_held() {
        let now = 1_800_000_000;
        let stale = Sched::default();
        assert!(continue_wanted(Some(&stale), now, tick_wanted));
        let leased = Sched {
            lease_until: now + 30,
            ..Sched::default()
        };
        assert!(!continue_wanted(Some(&leased), now, tick_wanted));
        let fresh = Sched {
            refreshed_at: now,
            ..Sched::default()
        };
        assert!(!continue_wanted(Some(&fresh), now, tick_wanted));
        let backing_off = Sched {
            retry_after: now + 60,
            ..Sched::default()
        };
        assert!(!continue_wanted(Some(&backing_off), now, tick_wanted));
        assert!(!continue_wanted(None, now, tick_wanted));
    }

    #[test]
    fn legacy_watermarks_wake_after_backoff_without_losing_backlog_state() {
        let now = 1_800_003_600;
        let state: CronState = serde_json::from_value(serde_json::json!({
            "last_tick": now,
            "last_bucket": now / 120,
            "maint_next": 3,
            "rum_first": true,
            "jobs": {
                "ingest": {
                    "last_run": now,
                    "last_success_period": ready_period(now, 10),
                    "retry_after": now + 30,
                    "last_status": "error"
                },
                "rum": {
                    "last_run": now,
                    "last_success_period": ready_period(now, 10),
                    "retry_after": now + 30
                },
                "raw_delete": {"more_pending": true, "retry_after": now + 40},
                "maint": {"last_run": now}
            }
        }))
        .unwrap();
        let mirror = Mirror::from_state(&state, Some(60)).with_rum(Some(300));
        let record = Sched {
            refreshed_at: now,
            mirror: mirror.clone(),
            ..Default::default()
        };
        assert_eq!(next_ingest_at(&mirror), now + 30);
        assert_eq!(next_rum_at(&mirror), now + 30);
        assert_eq!(tick_wake_at(&record), now + 30);
        assert!(!tick_wanted(&record, now + 29));
        let due = due(&mirror, now + 30);
        assert_eq!(due.ingest, Some(ready_period(now + 30, 60)));
        assert_eq!(due.rum, Some((now + 30 - rum_grace_s(300)) / period_s(300)));
        assert_eq!(mirror.jobs, state.jobs);
        assert!(mirror.jobs.raw_delete.more_pending);
        assert_eq!(state.maint_next, 3);
        assert!(state.rum_first);
    }

    #[test]
    fn durable_merge_does_not_compare_watermarks_from_different_cadences() {
        let old: Jobs = serde_json::from_value(serde_json::json!({
            "ingest": {
                "last_run": 1_800_000_000,
                "last_success_period": 180_000_000,
                "last_success_period_s": 10
            }
        }))
        .unwrap();
        let new: Jobs = serde_json::from_value(serde_json::json!({
            "ingest": {
                "last_run": 1_800_000_060,
                "last_success_period": 30_000_001,
                "last_success_period_s": 60,
                "more_pending": true,
                "retry_after": 1_800_000_090
            }
        }))
        .unwrap();
        for (mut stored, other) in [(old.clone(), new.clone()), (new.clone(), old)] {
            stored.merge(&other);
            assert_eq!(stored.ingest, new.ingest);
        }
    }

    #[test]
    fn compaction_catch_up_yields_to_an_ingest_backlog() {
        let now = 1_800_000_000;
        let mut jobs = Jobs {
            compact: JobState {
                last_run: Some(now),
                more_pending: true,
                retry_after: now + COMPACT_CATCHUP_S,
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(compact_at(&jobs), now + COMPACT_CATCHUP_S);
        jobs.ingest.more_pending = true;
        assert_eq!(compact_at(&jobs), now + COMPACT_BACKLOG_INTERVAL_S);
        jobs.compact.more_pending = false;
        assert_eq!(compact_at(&jobs), now + COMPACT_INTERVAL_S);
    }

    #[test]
    fn compaction_does_not_fire_while_ingest_backlog_is_draining() {
        let now = 1_800_000_000;
        let mut mirror = Mirror {
            configured: true,
            log_period_s: 60,
            compaction: true,
            ..Default::default()
        };
        mirror.jobs.ingest.more_pending = true;
        assert!(!due(&mirror, now).compact);
        mirror.jobs.ingest.more_pending = false;
        assert!(due(&mirror, now).compact);

        mirror.jobs.ingest.more_pending = true;
        mirror.jobs.compact = JobState {
            last_run: Some(now - COMPACT_CATCHUP_S),
            more_pending: true,
            retry_after: now,
            ..Default::default()
        };
        assert!(!due(&mirror, now).compact);

        let past_backlog = now - COMPACT_CATCHUP_S + COMPACT_BACKLOG_INTERVAL_S;
        assert!(due(&mirror, past_backlog).compact);

        mirror.jobs.compact.more_pending = false;
        let past_interval = now - COMPACT_CATCHUP_S + COMPACT_INTERVAL_S;
        assert!(!due(&mirror, past_backlog).compact);
        assert!(due(&mirror, past_interval).compact);

        mirror.jobs.compact.last_run = None;
        mirror.jobs.ingest.last_productive = Some(now);
        assert!(!due(&mirror, now + COMPACT_INTERVAL_S - 1).compact);
        assert!(due(&mirror, now + COMPACT_INTERVAL_S).compact);
    }

    #[test]
    fn tick_wake_at_matches_tick_wanted_boundary() {
        let base = 1_000_000 * 60 + INGEST_GRACE_S;
        let mut record = Sched {
            last_seen: base,
            refreshed_at: base,
            mirror: Mirror {
                configured: true,
                log_period_s: 60,
                jobs: Jobs {
                    ingest: JobState {
                        last_run: Some(base),
                        last_success_period: Some(ready_period(base, 60)),
                        last_success_period_s: Some(60),
                        ..Default::default()
                    },
                    maint: JobState {
                        last_run: Some(base),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                rum_log_period_s: 0,
                compaction: false,
            },
            ..Default::default()
        };
        let wake = tick_wake_at(&record);
        assert_eq!(wake, base + 60);
        assert!(!tick_wanted(&record, wake - 1));
        assert!(tick_wanted(&record, wake));

        // Longer log period caps idle sleep at REFRESH_S (60s) via refreshed_at + REFRESH_S.
        record.mirror.log_period_s = 300;
        record.mirror.jobs.ingest.last_success_period = Some(ready_period(base, 300));
        record.mirror.jobs.ingest.last_success_period_s = Some(300);
        let wake_refresh = tick_wake_at(&record);
        assert_eq!(wake_refresh, base + REFRESH_S);
        assert!(!tick_wanted(&record, wake_refresh - 1));
        assert!(tick_wanted(&record, wake_refresh));

        // Catch-up (more_pending) wakes immediately (retry_after = 0 <= base).
        record.mirror.jobs.ingest.more_pending = true;
        assert!(tick_wake_at(&record) <= base);
        assert!(tick_wanted(&record, base));

        // Sustaining ingest backlog with compaction waits COMPACT_INTERVAL_S without starving.
        record.mirror.compaction = true;
        record.mirror.jobs.ingest.last_productive = Some(base);
        record.mirror.jobs.ingest.retry_after = base + 120;
        record.mirror.jobs.maint.last_run = Some(base);
        record.mirror.jobs.maint.retry_after = base + 120;
        record.refreshed_at = base + 120;
        let compact_wake = tick_wake_at(&record);
        assert_eq!(compact_wake, base + COMPACT_INTERVAL_S);
        assert!(!tick_wanted(&record, compact_wake - 1));
        assert!(tick_wanted(&record, compact_wake));
    }

    #[test]
    fn schedule_claim_and_release_work_with_narrow_schedule_store() {
        struct MemScheduleStore {
            now: u64,
            entry: RefCell<Option<CoreCacheEntry>>,
        }

        impl crate::shell::Clock for MemScheduleStore {
            fn now(&self) -> u64 {
                self.now
            }
        }

        impl ScheduleStore for MemScheduleStore {
            fn vcpu_ms(&self) -> u64 {
                5
            }
            fn on_log_shield(&self) -> bool {
                true
            }
            fn core_cache_lookup(
                &self,
                _key: &str,
            ) -> Result<Option<CoreCacheEntry>, crate::shell::CoreCacheError> {
                Ok(self.entry.borrow().clone())
            }
            fn core_cache_replace(
                &self,
                _key: &str,
                _surrogate_keys: &[&str],
                _ttl: Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                let next = update(self.entry.borrow_mut().take());
                *self.entry.borrow_mut() = Some(next);
                Ok(())
            }
        }

        let store = MemScheduleStore {
            now: 1_800_000_000,
            entry: RefCell::new(None),
        };
        assert_eq!(
            claim(&store, SCHED_KEY, "tok-1", false, tick_wanted).unwrap(),
            Claim::Run {
                idle_ticks: 0,
                idle_vcpu_ms: 0,
            }
        );
        assert_eq!(
            claim(&store, SCHED_KEY, "tok-2", false, tick_wanted).unwrap(),
            Claim::Busy
        );
        assert_eq!(last_seen(&store), Some(1_800_000_000));
        release(&store, SCHED_KEY, "tok-1", &|_| {}, (0, 0)).unwrap();
        assert_eq!(peek(&store, SCHED_KEY).and_then(|s| s.owner), None);
    }

    #[test]
    fn maint_catch_up_yields_to_ingest_backlog_while_delete_data_never_yields() {
        let now = 1_800_000_000;
        let mut jobs = Jobs {
            maint: JobState {
                last_run: Some(now),
                more_pending: true,
                retry_after: now + MAINT_CATCHUP_S,
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(maint_at(&jobs), now + MAINT_CATCHUP_S);

        // Bundle catch-up (more_pending && retry_after > 0) yields while ingest has a backlog.
        jobs.ingest.more_pending = true;
        assert_eq!(maint_at(&jobs), now + MAINT_BACKLOG_INTERVAL_S);

        // Delete Data (more_pending && retry_after == 0) never yields to an ingest backlog.
        jobs.maint.retry_after = 0;
        assert_eq!(maint_at(&jobs), 0);

        jobs.maint.more_pending = false;
        assert_eq!(maint_at(&jobs), now + MAINT_INTERVAL_S);
    }

    #[test]
    fn bundle_catch_up_does_not_fire_while_ingest_backlog_is_draining_while_delete_data_does() {
        let now = 1_800_000_000;
        let mut mirror = Mirror {
            configured: true,
            log_period_s: 60,
            ..Default::default()
        };
        mirror.jobs.ingest.more_pending = true;
        mirror.jobs.maint = JobState {
            last_run: Some(now - MAINT_CATCHUP_S),
            more_pending: true,
            retry_after: now,
            ..Default::default()
        };
        assert!(!due(&mirror, now).maint);
        mirror.jobs.ingest.more_pending = false;
        assert!(due(&mirror, now).maint);

        // Sustained ingest backlogs must not starve retention_sweep past MAINT_BACKLOG_INTERVAL_S.
        let past_interval = now - MAINT_CATCHUP_S + MAINT_BACKLOG_INTERVAL_S;
        mirror.jobs.ingest.more_pending = true;
        mirror.jobs.ingest.retry_after = past_interval + 60;
        assert!(due(&mirror, past_interval).maint);

        // Delete Data (more_pending && retry_after == 0) still fires during ingest.more_pending.
        mirror.jobs.ingest.more_pending = true;
        mirror.jobs.maint.retry_after = 0;
        assert!(due(&mirror, now).maint);
    }

    #[test]
    fn next_ttl_s_caps_lease_hold_and_respects_shield_and_due_state() {
        struct TtlStore {
            now: u64,
            shield: bool,
            entry: RefCell<Option<CoreCacheEntry>>,
        }

        impl crate::shell::Clock for TtlStore {
            fn now(&self) -> u64 {
                self.now
            }
        }

        impl ScheduleStore for TtlStore {
            fn vcpu_ms(&self) -> u64 {
                1
            }
            fn on_log_shield(&self) -> bool {
                self.shield
            }
            fn core_cache_lookup(
                &self,
                _key: &str,
            ) -> Result<Option<CoreCacheEntry>, crate::shell::CoreCacheError> {
                Ok(self.entry.borrow().clone())
            }
            fn core_cache_replace(
                &self,
                _key: &str,
                _surrogate_keys: &[&str],
                _ttl: Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                let next = update(self.entry.borrow_mut().take());
                *self.entry.borrow_mut() = Some(next);
                Ok(())
            }
        }

        let now = 1_800_000_000;
        let off_shield = TtlStore {
            now,
            shield: false,
            entry: RefCell::new(None),
        };
        assert_eq!(
            next_ttl_s(&off_shield, SCHED_KEY, tick_wanted, tick_wake_at),
            1
        );

        let no_record = TtlStore {
            now,
            shield: true,
            entry: RefCell::new(None),
        };
        assert_eq!(
            next_ttl_s(&no_record, SCHED_KEY, tick_wanted, tick_wake_at),
            1
        );

        let store = TtlStore {
            now,
            shield: true,
            entry: RefCell::new(Some(encode(&Sched {
                refreshed_at: now,
                lease_until: now + 20,
                ..Default::default()
            }))),
        };
        assert_eq!(
            next_ttl_s(&store, SCHED_KEY, tick_wanted, tick_wake_at),
            LEASE_POLL_TTL_S
        );

        *store.entry.borrow_mut() = Some(encode(&Sched {
            refreshed_at: now,
            lease_until: now + 3,
            ..Default::default()
        }));
        assert_eq!(next_ttl_s(&store, SCHED_KEY, tick_wanted, tick_wake_at), 3);

        *store.entry.borrow_mut() = Some(encode(&Sched {
            refreshed_at: now,
            lease_until: now + 1,
            ..Default::default()
        }));
        assert_eq!(next_ttl_s(&store, SCHED_KEY, tick_wanted, tick_wake_at), 1);

        // No lease held + work wanted -> 1 s.
        *store.entry.borrow_mut() = Some(encode(&Sched {
            refreshed_at: now - REFRESH_S,
            lease_until: 0,
            ..Default::default()
        }));
        assert_eq!(next_ttl_s(&store, SCHED_KEY, tick_wanted, tick_wake_at), 1);

        // No lease held + idle -> remaining time until wake_at, clamped 1..=REFRESH_S.
        *store.entry.borrow_mut() = Some(encode(&Sched {
            refreshed_at: now - 15,
            lease_until: 0,
            ..Default::default()
        }));
        assert_eq!(next_ttl_s(&store, SCHED_KEY, tick_wanted, tick_wake_at), 45);

        *store.entry.borrow_mut() = Some(encode(&Sched {
            wake_at: now + 300,
            lease_until: 0,
            ..Default::default()
        }));
        assert_eq!(
            next_ttl_s_capped(&store, FLUSH_SCHED_KEY, flush_wanted, flush_wake_at, 3_600),
            300
        );
    }

    #[test]
    fn compact_at_and_maint_at_honor_next_check_at_until_pending_or_cleared() {
        let mut jobs = Jobs::default();
        jobs.compact.last_run = Some(1_000);
        jobs.compact.next_check_at = Some(1_600);
        assert_eq!(compact_at(&jobs), 1_600);
        jobs.compact.more_pending = true;
        jobs.compact.retry_after = 1_002;
        assert_eq!(compact_at(&jobs), 1_002);
        jobs.compact.more_pending = false;
        jobs.compact.next_check_at = None;
        assert_eq!(compact_at(&jobs), 1_060);

        jobs.maint.last_run = Some(2_000);
        jobs.maint.next_check_at = Some(2_300);
        assert_eq!(maint_at(&jobs), 2_300);
        jobs.maint.more_pending = true;
        jobs.maint.retry_after = 2_002;
        assert_eq!(maint_at(&jobs), 2_002);
        jobs.maint.more_pending = false;
        jobs.maint.next_check_at = None;
        assert_eq!(maint_at(&jobs), 2_000 + MAINT_INTERVAL_S);
    }
}
