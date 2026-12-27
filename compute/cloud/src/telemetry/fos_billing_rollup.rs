//! `fos_billing_rollup`: calendar-month summaries of `fos_usage`, so the Usage page does not
//! read every `fos_usage` file across its billing window.
//!
//! One part per calendar month sits at
//! `processed/ops/fos_billing/year=YYYY/month=MM/day={last_day_in_part}/hour=23/window={first_day_min}-{last_day_end_min}-billing{tag}-n{rows}.parquet`
//! where `day={last_day_in_part}` keeps retention alive until the newest day inside it expires.
//! Each part holds `source` rows naming every covered `fos_usage` file and `agg` rows rolled up
//! by `(day, op, op_class, dataset, caller, cdn_cache, created_at_ms)`.

use super::compact::{self, CLOSE_GRACE_S, DAY_S, REVISIT_DAYS, REVISIT_INTERVAL_S};
use super::{LogKind, OperationalLogSettings};
use crate::admin::{fos_credentials, valid_bucket, Record, Service};
use crate::catalog::is_valid_fos_region;
use crate::http;
use crate::ingest::{
    convert::{rows_to_parquet, Column, Kind},
    parse_processed,
    retention::safe_scope,
    scope,
    storage::{Object, Store, CDN_READ_LIMIT, WALL_STOP},
    worker::worker_reply,
};
use crate::shell::Runtime;
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
};
use bytes::Bytes;
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

pub const DATASET: &str = "fos_billing";
/// Compaction leaves this much of the execution's vCPU before a rollup starts.
pub const START_VCPU_MS: u64 = 400;
const STATE_KEY: &str = "logs:fos_billing_state";
const CHECKED_CACHE_KEY: &str = "fla:fos_billing:checked:v1";
const CHECKED_SURROGATE: &str = "fla-fos-billing-checked";
const CHECKED_CACHE_TTL: Duration = Duration::from_secs((REVISIT_DAYS + 2) as u64 * DAY_S as u64);
const LOOKBACK_DAYS: i64 = 31;
const DAY_MS: i64 = DAY_S * 1000;
const MINUTE_PER_DAY: i64 = DAY_S / 60;
/// Cold backfill processes at most this many source files per worker pass.
const COLD_BATCH_LIMIT: usize = 20;
/// A month LIST, one source GET and the part PUT.
const MIN_CALLS: u32 = 3;
/// Calls a worker pass holds back for a KV read that falls back to the API.
const WORKER_RESERVE: u32 = 2;

const FOS_COLUMNS: [&str; 13] = [
    "timestamp",
    "op",
    "op_class",
    "op_count",
    "dataset",
    "sample_key",
    "caller",
    "bytes_in",
    "bytes_out",
    "bytes_deleted",
    "bytes_deleted_complete",
    "cdn_cache",
    "est_cost_usd",
];

const PART_COLUMNS: [&str; 15] = [
    "rec",
    "day",
    "name",
    "op",
    "op_class",
    "dataset",
    "caller",
    "cdn_cache",
    "c_ms",
    "d_ms",
    "created_at_ms",
    "n",
    "bytes_in",
    "bytes_out",
    "bytes_deleted",
];

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FosBillingReport {
    pub parts: u32,
    pub sources: u64,
    pub bytes: u64,
    pub deleted: u64,
    pub more_pending: bool,
    /// Another writer moved the state, so this pass's progress was not recorded.
    pub conflict: bool,
    pub errors: Vec<String>,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct State {
    /// Keyed by `"YYYY-MM"`.
    months: BTreeMap<String, MonthState>,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct MonthState {
    /// Map of UTC epoch day to the FNV-1a hex tag of that day's visible `fos_usage` files.
    days: BTreeMap<i64, String>,
    part: Option<String>,
    complete: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    stale_parts: Vec<String>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
struct CheckedMonth {
    at: i64,
    through: i64,
}

enum MonthOutcome {
    Continue,
    Stop,
}

pub struct Prepared {
    window: (i64, i64),
    record: Option<Record>,
    state: State,
    pub backlogged: bool,
}

fn month_id(year: i32, month: u8) -> String {
    format!("{year:04}-{month:02}")
}

fn year_month_of(day: i64) -> (i32, u8) {
    let t = time::OffsetDateTime::from_unix_timestamp(day * DAY_S)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    (t.year(), u8::from(t.month()))
}

fn months_in_window(first: i64, last: i64) -> Vec<(String, i32, u8, i64)> {
    if last < first {
        return Vec::new();
    }
    let mut by_month: BTreeMap<(i32, u8), i64> = BTreeMap::new();
    for day in first..=last {
        by_month.insert(year_month_of(day), day);
    }
    by_month
        .into_iter()
        .rev()
        .map(|((year, month), last_day)| (month_id(year, month), year, month, last_day))
        .collect()
}

fn load_checked(runtime: &impl Runtime) -> (BTreeMap<String, CheckedMonth>, bool) {
    let cached = runtime
        .core_cache_lookup(CHECKED_CACHE_KEY)
        .ok()
        .flatten()
        .and_then(|(body, _)| serde_json::from_slice::<BTreeMap<String, CheckedMonth>>(&body).ok());
    let cache_hit = cached.is_some();
    (cached.unwrap_or_default(), cache_hit)
}

fn save_checked(runtime: &impl Runtime, checked: &BTreeMap<String, CheckedMonth>) {
    if crate::shell::cache_ops_remaining(runtime) == 0 {
        return;
    }
    if let Ok(body) = serde_json::to_vec(checked) {
        let _ = runtime.core_cache_put(
            CHECKED_CACHE_KEY,
            &[CHECKED_SURROGATE],
            CHECKED_CACHE_TTL,
            body,
            Vec::new(),
        );
    }
}

pub fn fos_billing_rollup<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    settings: &OperationalLogSettings,
    reserve: u32,
) -> Result<FosBillingReport, String> {
    fos_billing_rollup_with_compacted(store, cdn_key, settings, reserve, None)
}

pub fn fos_billing_rollup_with_compacted<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    settings: &OperationalLogSettings,
    reserve: u32,
    compacted_through: Option<i64>,
) -> Result<FosBillingReport, String> {
    let runtime = store.runtime;
    let mut report = FosBillingReport::default();
    if runtime.admin_remaining_calls() < reserve + MIN_CALLS {
        report.more_pending = true;
        return Ok(report);
    }
    let Some(prepared) = check_backlog(runtime, settings, compacted_through)? else {
        return Ok(report);
    };
    fos_billing_rollup_with_state(store, cdn_key, reserve, prepared)
}

pub fn fos_billing_rollup_with_state<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    prepared: Prepared,
) -> Result<FosBillingReport, String> {
    let runtime = store.runtime;
    let mut report = FosBillingReport::default();
    if runtime.admin_remaining_calls() < reserve + MIN_CALLS {
        report.more_pending = true;
        return Ok(report);
    }
    let (first, last) = prepared.window;
    let now = runtime.now() as i64;
    let today = now.div_euclid(DAY_S);
    let record = prepared.record;
    let mut state = prepared.state;
    let original = state.clone();
    let (mut checked, cache_hit) = load_checked(runtime);
    let original_checked = checked.clone();
    let active_months = months_in_window(first, last);
    let active_ids: BTreeSet<&str> = active_months
        .iter()
        .map(|(id, _, _, _)| id.as_str())
        .collect();
    let room = |need: u32| runtime.admin_remaining_calls() >= reserve + need;

    let expired_ids: Vec<String> = state
        .months
        .keys()
        .filter(|id| !active_ids.contains(id.as_str()))
        .cloned()
        .collect();
    let mut stopped = false;
    for id in expired_ids {
        let mut entry = state.months.get(&id).cloned().unwrap_or_default();
        if let Some(old_part) = entry.part.take() {
            entry.stale_parts.push(old_part);
        }
        if !entry.stale_parts.is_empty() {
            if !room(1) {
                state.months.insert(id, entry);
                report.more_pending = true;
                stopped = true;
                break;
            }
            match drain_stale_parts(store, &mut entry, &mut report) {
                Ok(true) => {
                    state.months.remove(&id);
                }
                Ok(false) => {
                    entry.complete = false;
                    state.months.insert(id, entry);
                    report.more_pending = true;
                    stopped = true;
                    break;
                }
                Err(error) => {
                    entry.complete = false;
                    state.months.insert(id, entry);
                    report.errors.push(error);
                    report.more_pending = true;
                    stopped = true;
                    break;
                }
            }
        } else {
            state.months.remove(&id);
        }
    }
    checked.retain(|id, entry| {
        active_ids.contains(id.as_str()) && now - entry.at < (REVISIT_DAYS + 2) * DAY_S
    });

    if !stopped {
        for (id, year, month, month_last_day) in active_months {
            let mut entry = state.months.get(&id).cloned().unwrap_or_default();
            let last_checked = checked.get(&id).copied();
            let has_revisit_day = month_last_day >= today - REVISIT_DAYS;
            let fresh = last_checked.is_some_and(|c| {
                c.through >= month_last_day && (!has_revisit_day || now - c.at < REVISIT_INTERVAL_S)
            });
            if entry.complete && entry.stale_parts.is_empty() && fresh {
                continue;
            }
            let outcome = roll_month(
                store,
                cdn_key,
                reserve,
                (year, month, month_last_day),
                (first, last),
                &mut entry,
                &mut checked,
                &mut report,
            );
            state.months.insert(id, entry);
            match outcome {
                Ok(MonthOutcome::Continue) => {}
                Ok(MonthOutcome::Stop) => {
                    report.more_pending = true;
                    break;
                }
                Err(error) => {
                    report.errors.push(error);
                    report.more_pending = true;
                    break;
                }
            }
        }
    }
    if checked != original_checked || (!cache_hit && !checked.is_empty()) {
        save_checked(runtime, &checked);
    }
    if state != original {
        let value = serde_json::to_value(&state).map_err(|_| "fos_billing_state_encode")?;
        if !runtime.admin_cas(
            STATE_KEY,
            record.as_ref().map(|r| r.generation.as_str()),
            &value,
        )? {
            report.more_pending = true;
            report.conflict = true;
        }
    }
    Ok(report)
}

/// The closed days of the billing window, or `None` until `fos_usage` has been compacted.
fn day_window<R: Runtime>(
    runtime: &R,
    settings: &OperationalLogSettings,
    compacted_through: Option<i64>,
) -> Result<Option<(i64, i64)>, String> {
    let compacted = match compacted_through {
        Some(day) => day,
        None => match compact::compacted_through(runtime, LogKind::FosUsage)? {
            Some(day) => day,
            None => return Ok(None),
        },
    };
    let now = runtime.now() as i64;
    let retention = settings
        .retention_days_by_kind
        .get(LogKind::FosUsage.as_str())
        .copied()
        .unwrap_or_else(|| LogKind::FosUsage.default_retention_days());
    let lookback = match retention {
        0 => LOOKBACK_DAYS,
        days => i64::from(days).min(LOOKBACK_DAYS),
    };
    let first = now.div_euclid(DAY_S) - lookback;
    let last = compacted.min((now - CLOSE_GRACE_S).div_euclid(DAY_S) - 1);
    Ok(Some((first, last)))
}

/// Loads `fos_billing` rollup state once and reports whether a worker pass should handle a
/// cold/incomplete month or pending stale-part deletions.
pub fn check_backlog<R: Runtime>(
    runtime: &R,
    settings: &OperationalLogSettings,
    compacted_through: Option<i64>,
) -> Result<Option<Prepared>, String> {
    let Some((first, last)) = day_window(runtime, settings, compacted_through)? else {
        return Ok(None);
    };
    let record = runtime.admin_get(STATE_KEY)?;
    let state: State = record
        .as_ref()
        .and_then(|r| Deserialize::deserialize(&r.value).ok())
        .unwrap_or_default();
    let active_months = months_in_window(first, last);
    let backlogged = active_months.iter().any(|(id, _, _, _)| {
        state
            .months
            .get(id)
            .is_none_or(|m| !m.complete || !m.stale_parts.is_empty())
    });
    Ok(Some(Prepared {
        window: (first, last),
        record,
        state,
        backlogged,
    }))
}

/// One rollup pass in its own worker execution, with the whole call and vCPU budget.
pub(crate) fn handle_authorized_worker<R: Runtime>(
    runtime: &R,
    request: &http::Request,
    started: Instant,
) -> http::Response {
    let calls_at_start = runtime.admin_remaining_calls();
    let reply = |value| worker_reply(runtime, calls_at_start, started, value);
    let Ok(body) = request.json::<Value>() else {
        return http::Response::new(400, "Invalid request").private();
    };
    let Ok(service) = Service::deserialize(&body["service"]) else {
        return http::Response::new(400, "Invalid service").private();
    };
    let Ok(settings) = OperationalLogSettings::deserialize(&body["settings"]) else {
        return http::Response::new(400, "Invalid settings").private();
    };
    if !safe_scope(&scope(&service))
        || !valid_bucket(&service.fos_bucket)
        || !is_valid_fos_region(service.fos_region.as_str())
    {
        return http::Response::new(400, "Invalid service").private();
    }
    let Some((access_key, secret_key)) = fos_credentials(runtime, &service) else {
        return reply(json!({"status":"error","error":"credentials_unavailable"}));
    };
    let cdn_key = match runtime.secret("cdn_key") {
        Ok(Some(key)) if !key.is_empty() => key,
        _ => return reply(json!({"status":"error","error":"cdn_key_unavailable"})),
    };
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("cron:log_compact");
    }
    let pass_started = body["wall_ms"].as_u64().map_or(started, |ms| {
        let wall = Duration::from_millis(ms).min(WALL_STOP);
        started.checked_sub(WALL_STOP - wall).unwrap_or(started)
    });
    let store = Store {
        runtime,
        service: &service,
        access_key,
        secret_key,
        started: pass_started,
        vcpu_start: 0,
    };
    let compacted_through = body["compacted_through"].as_i64();
    match fos_billing_rollup_with_compacted(
        &store,
        &cdn_key,
        &settings,
        WORKER_RESERVE,
        compacted_through,
    ) {
        Ok(report) => reply(json!({"status":"ok","report":report})),
        Err(error) => reply(json!({"status":"error","error":error})),
    }
}

#[allow(clippy::too_many_arguments)]
fn roll_month<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    (year, month, month_last_day): (i32, u8, i64),
    (first, last): (i64, i64),
    entry: &mut MonthState,
    checked: &mut BTreeMap<String, CheckedMonth>,
    report: &mut FosBillingReport,
) -> Result<MonthOutcome, String> {
    let runtime = store.runtime;
    let room = |need: u32| runtime.admin_remaining_calls() >= reserve + need;
    let stop = || {
        runtime.admin_elapsed(store.started) >= compact::WALL_STOP
            || runtime.vcpu_ms() >= compact::VCPU_STOP_MS
            || runtime
                .heap_mib()
                .is_some_and(|m| m >= compact::HEAP_STOP_MIB)
            || runtime
                .linear_memory_high_water_bytes()
                .is_some_and(|b| b >= compact::LINEAR_MEMORY_STOP_BYTES)
    };
    if !entry.stale_parts.is_empty() {
        if !room(1) || stop() {
            return Ok(MonthOutcome::Stop);
        }
        if !drain_stale_parts(store, entry, report)? {
            entry.complete = false;
            return Ok(MonthOutcome::Stop);
        }
    }
    if !room(MIN_CALLS) || stop() {
        return Ok(MonthOutcome::Stop);
    }

    let id = month_id(year, month);
    let scope = crate::ingest::scope(store.service);
    let prefix = format!(
        "{scope}processed/ops/{}/year={year:04}/month={month:02}/",
        LogKind::FosUsage.as_str()
    );
    let mut objects = Vec::new();
    let mut token: Option<String> = None;
    loop {
        if !room(MIN_CALLS) || stop() {
            return Ok(MonthOutcome::Stop);
        }
        let page = store.list(&prefix, None, token.as_deref(), 1000, None)?;
        objects.extend(page.objects);
        match page.next_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }

    let listed_by_day = group_visible_by_day(&objects, (year, month), (first, last));
    let listed_tags: BTreeMap<i64, String> = listed_by_day
        .iter()
        .map(|(&day, files)| (day, tag(files.iter().map(String::as_str))))
        .collect();
    let now = runtime.now() as i64;
    checked.insert(
        id,
        CheckedMonth {
            at: now,
            through: month_last_day,
        },
    );

    let unchanged_days = entry.days == listed_tags;
    if unchanged_days && (entry.part.is_some() || listed_by_day.is_empty()) {
        entry.complete = true;
        return Ok(MonthOutcome::Continue);
    }

    let mut part = Part::default();
    let old_part_key = entry.part.clone();
    let mut reset_old_part = false;
    if let Some(old_key) = old_part_key.as_deref() {
        if !room(3) || stop() {
            return Ok(MonthOutcome::Stop);
        }
        match store.get(cdn_key, old_key, CDN_READ_LIMIT)? {
            Some(body) => {
                if let Err(error) = part.load_existing(body) {
                    report
                        .errors
                        .push(format!("fos_billing_part_{error}: {old_key}"));
                    part = Part::default();
                    entry.days.clear();
                    reset_old_part = true;
                }
            }
            None => {
                entry.days.clear();
                entry.part = None;
                entry.complete = false;
                reset_old_part = true;
            }
        }
    }

    // Determine which days to drop and which source files still need to be read.
    let mut changed = reset_old_part;
    let existing_days: BTreeSet<i64> = entry
        .days
        .keys()
        .copied()
        .chain(part.source_days())
        .collect();
    for day in existing_days {
        if !listed_tags.contains_key(&day) {
            part.drop_day(day);
            entry.days.remove(&day);
            changed = true;
        }
    }

    let mut pending_files: Vec<(i64, String)> = Vec::new();
    for (&day, files) in &listed_by_day {
        let wanted_tag = &listed_tags[&day];
        if entry.days.get(&day) == Some(wanted_tag) {
            continue;
        }
        let listed_set: BTreeSet<&str> = files.iter().map(String::as_str).collect();
        let existing_sources = part.sources_for_day(day);
        let previously_committed = entry.days.contains_key(&day);
        let has_stale_source = existing_sources
            .iter()
            .any(|name| !listed_set.contains(name.as_str()));
        if previously_committed || has_stale_source {
            part.drop_day(day);
            entry.days.remove(&day);
            changed = true;
            for key in files {
                pending_files.push((day, key.clone()));
            }
        } else {
            let have_set: BTreeSet<String> = existing_sources.into_iter().collect();
            for key in files {
                if !have_set.contains(key) {
                    pending_files.push((day, key.clone()));
                }
            }
        }
    }

    let mut stopped = false;
    let mut read_count = 0usize;
    let mut missing_source = false;
    for (day, key) in pending_files {
        if read_count >= COLD_BATCH_LIMIT || !room(2) || stop() {
            stopped = true;
            break;
        }
        let Some(body) = store.get(cdn_key, &key, CDN_READ_LIMIT)? else {
            missing_source = true;
            stopped = true;
            break;
        };
        if let Err(error) = part.add_fos_usage(&key, day, body) {
            report
                .errors
                .push(format!("fos_billing_source_{error}: {key}"));
            return Err(format!("fos_billing_source_{error}: {key}"));
        }
        read_count += 1;
        changed = true;
    }

    if listed_by_day.is_empty() || part.sources.is_empty() {
        if let Some(old_key) = entry.part.take() {
            entry.stale_parts.push(old_key);
        }
        entry.days.clear();
        if !entry.stale_parts.is_empty() && (!room(1) || !drain_stale_parts(store, entry, report)?)
        {
            entry.complete = false;
            return Ok(MonthOutcome::Stop);
        }
        entry.complete = !stopped && !missing_source && listed_by_day.is_empty();
        return Ok(if stopped {
            MonthOutcome::Stop
        } else {
            MonthOutcome::Continue
        });
    }

    // Only mark days complete once every currently listed source file for that day is in `part`.
    let mut all_days_complete = true;
    for (&day, files) in &listed_by_day {
        let have: BTreeSet<String> = part.sources_for_day(day).into_iter().collect();
        if files.iter().all(|key| have.contains(key)) {
            entry.days.insert(day, listed_tags[&day].clone());
        } else {
            entry.days.remove(&day);
            all_days_complete = false;
        }
    }

    if changed {
        let first_day = *part.sources.values().map(|s| &s.day).min().unwrap();
        let last_day = *part.sources.values().map(|s| &s.day).max().unwrap();
        let last_dom = time::OffsetDateTime::from_unix_timestamp(last_day * DAY_S)
            .unwrap_or(time::OffsetDateTime::UNIX_EPOCH)
            .day();
        let first_day_min = first_day * MINUTE_PER_DAY;
        let last_day_end_min = (last_day + 1) * MINUTE_PER_DAY - 1;
        let name = tag(part.sources.keys().map(String::as_str));
        let (body, rows) = part.encode()?;
        let new_key = format!(
            "{scope}processed/ops/{DATASET}/year={year:04}/month={month:02}/day={last_dom:02}/hour=23/window={first_day_min}-{last_day_end_min}-billing{name}-n{rows}.parquet"
        );
        let size = body.len() as u64;
        if old_part_key.as_deref() != Some(new_key.as_str()) {
            store.put(&new_key, body)?;
            if let Some(old_key) = old_part_key {
                entry.stale_parts.push(old_key);
            }
            entry.part = Some(new_key);
            report.parts += 1;
            report.sources += read_count as u64;
            report.bytes += size;
        }
    }

    if !entry.stale_parts.is_empty() && (!room(1) || !drain_stale_parts(store, entry, report)?) {
        entry.complete = false;
        return Ok(MonthOutcome::Stop);
    }

    entry.complete =
        all_days_complete && !stopped && !missing_source && entry.stale_parts.is_empty();
    Ok(if entry.complete {
        MonthOutcome::Continue
    } else {
        MonthOutcome::Stop
    })
}

fn drain_stale_parts<R: Runtime>(
    store: &Store<'_, R>,
    entry: &mut MonthState,
    report: &mut FosBillingReport,
) -> Result<bool, String> {
    if entry.stale_parts.is_empty() {
        return Ok(true);
    }
    let result = store.delete_objects(&entry.stale_parts)?;
    report.deleted += result.deleted.len() as u64;
    entry.stale_parts = result.failed;
    Ok(entry.stale_parts.is_empty())
}

fn group_visible_by_day(
    objects: &[Object],
    (year, month): (i32, u8),
    (first, last): (i64, i64),
) -> BTreeMap<i64, Vec<String>> {
    let keys: Vec<String> = objects
        .iter()
        .map(|object| object.key.clone())
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    let start = |key: &str| {
        parse_processed(key)
            .map(|name| name.start)
            .or_else(|| compact::parse_compact_name(key).map(|c| c.a as i64))
    };
    let mut by_day: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    for key in compact::visible(&keys, &[]) {
        let Some(day) = day_of_key(&key) else {
            continue;
        };
        if day < first || day > last || year_month_of(day) != (year, month) {
            continue;
        }
        by_day.entry(day).or_default().push(key);
    }
    for files in by_day.values_mut() {
        files.sort_by_cached_key(|key| (start(key), key.clone()));
    }
    by_day
}

fn day_of_key(key: &str) -> Option<i64> {
    let ms = if key.starts_with("year=") {
        parse_hive_partition_start_ms(&format!("/{key}"))?
    } else {
        parse_hive_partition_start_ms(key)?
    };
    Some(ms.div_euclid(DAY_MS))
}

/// Parses `/year=YYYY/month=MM/day=DD[/hour=HH]/` into epoch ms at hour (or day) start,
/// matching `frontend/lib/cloud-engine/parquet-key.ts`.
pub(crate) fn parse_hive_partition_start_ms(key: &str) -> Option<i64> {
    let bytes = key.as_bytes();
    let mut search_from = 0;
    while let Some(rel) = key[search_from..].find("/year=") {
        let start = search_from + rel;
        search_from = start + 1;
        let rest = &bytes[start..];
        // Minimum: `/year=YYYY/month=MM/day=DD/` (28 bytes)
        if rest.len() < 28 {
            continue;
        }
        let Some(year) = parse_digits(&rest[6..10]).map(|v| v as i32) else {
            continue;
        };
        if &rest[10..17] != b"/month=" {
            continue;
        }
        let Some(month) = parse_digits(&rest[17..19]).filter(|&m| (1..=12).contains(&m)) else {
            continue;
        };
        if &rest[19..24] != b"/day=" {
            continue;
        }
        let Some(day) = parse_digits(&rest[24..26]).filter(|&d| (1..=31).contains(&d)) else {
            continue;
        };
        let hour = if rest[26] == b'/' && rest.len() >= 34 && &rest[26..32] == b"/hour=" {
            let Some(h) = parse_digits(&rest[32..34]).filter(|&h| h <= 23) else {
                continue;
            };
            if rest.get(34) != Some(&b'/') {
                continue;
            }
            h as u8
        } else if rest[26] == b'/' {
            0
        } else {
            continue;
        };
        let Ok(month_enum) = time::Month::try_from(month as u8) else {
            continue;
        };
        let Ok(date) = time::Date::from_calendar_date(year, month_enum, day as u8) else {
            continue;
        };
        let Ok(dt) = date.with_hms(hour, 0, 0) else {
            continue;
        };
        return Some(dt.assume_utc().unix_timestamp() * 1000);
    }
    None
}

fn parse_digits(slice: &[u8]) -> Option<u32> {
    let mut val = 0u32;
    for &b in slice {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val * 10 + u32::from(b - b'0');
    }
    Some(val)
}

fn created_at_for(op: &str, caller: &str, sample_key: &str) -> Option<i64> {
    if matches!(op, "DELETE" | "DELETE_OBJECTS")
        && (caller.ends_with("cron:retention") || caller.ends_with("cron:delete_data"))
    {
        parse_hive_partition_start_ms(sample_key)
    } else {
        None
    }
}

fn tag<'a>(names: impl Iterator<Item = &'a str>) -> String {
    let joined = names.collect::<Vec<_>>().join("\n");
    format!("{:016x}", compute_common::crypto::fnv1a64(joined.bytes()))
}

struct Source {
    name: String,
    day: i64,
    rows: u64,
    min_ts: Option<i64>,
    max_ts: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct AggKey {
    day: i64,
    op: String,
    op_class: String,
    dataset: String,
    caller: String,
    cdn_cache: String,
    created_at_ms: Option<i64>,
}

#[derive(Default)]
struct Agg {
    min_ts: Option<i64>,
    max_ts: Option<i64>,
    n: i64,
    bytes_in: i64,
    bytes_out: i64,
    bytes_deleted: i64,
    del_complete_seen: bool,
    del_complete: Option<bool>,
    est_cost_usd: f64,
}

impl Agg {
    fn merge_ts(&mut self, min_ts: Option<i64>, max_ts: Option<i64>) {
        if let Some(ts) = min_ts {
            self.min_ts = Some(self.min_ts.map_or(ts, |cur| cur.min(ts)));
        }
        if let Some(ts) = max_ts {
            self.max_ts = Some(self.max_ts.map_or(ts, |cur| cur.max(ts)));
        }
    }

    fn merge_del_complete(&mut self, next: Option<bool>) {
        if !self.del_complete_seen {
            self.del_complete_seen = true;
            self.del_complete = next;
        } else {
            self.del_complete = match (self.del_complete, next) {
                (None, None) => None,
                (Some(true), Some(true)) => Some(true),
                _ => Some(false),
            };
        }
    }
}

#[derive(Default)]
struct Part {
    sources: BTreeMap<String, Source>,
    aggs: BTreeMap<AggKey, Agg>,
}

impl Part {
    fn source_days(&self) -> BTreeSet<i64> {
        self.sources
            .values()
            .map(|s| s.day)
            .chain(self.aggs.keys().map(|k| k.day))
            .collect()
    }

    fn sources_for_day(&self, day: i64) -> Vec<String> {
        self.sources
            .values()
            .filter(|s| s.day == day)
            .map(|s| s.name.clone())
            .collect()
    }

    fn drop_day(&mut self, day: i64) {
        self.sources.retain(|_, s| s.day != day);
        self.aggs.retain(|k, _| k.day != day);
    }

    fn load_existing(&mut self, body: Vec<u8>) -> Result<(), &'static str> {
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(body)).map_err(|_| "footer")?;
        let reader = builder.build().map_err(|_| "reader")?;
        for batch in reader {
            let batch = batch.map_err(|_| "batch")?;
            let rec = string_col(&batch, "rec")?;
            let day = int_col(&batch, "day")?;
            let name = string_col(&batch, "name")?;
            let op = string_col(&batch, "op")?;
            let op_class = string_col(&batch, "op_class")?;
            let dataset = string_col(&batch, "dataset")?;
            let caller = string_col(&batch, "caller")?;
            let cdn_cache = string_col(&batch, "cdn_cache")?;
            let c_ms = int_col(&batch, "c_ms")?;
            let d_ms = int_col(&batch, "d_ms")?;
            let created_at_ms = int_col(&batch, "created_at_ms")?;
            let n = int_col(&batch, "n")?;
            let bytes_in = int_col(&batch, "bytes_in")?;
            let bytes_out = int_col(&batch, "bytes_out")?;
            let bytes_deleted = int_col(&batch, "bytes_deleted")?;
            let del_complete = bool_col(&batch, "del_complete")?;
            let est_cost_usd = float_col(&batch, "est_cost_usd")?;
            for i in 0..batch.num_rows() {
                let Some(row_day) = int_val(day, i) else {
                    return Err("day_missing");
                };
                match text(rec, i) {
                    Some("source") => {
                        let source_name = text(name, i).ok_or("source_name")?.to_owned();
                        self.sources.insert(
                            source_name.clone(),
                            Source {
                                name: source_name,
                                day: row_day,
                                rows: int_val(n, i).unwrap_or(0).max(0) as u64,
                                min_ts: int_val(c_ms, i),
                                max_ts: int_val(d_ms, i),
                            },
                        );
                    }
                    Some("agg") => {
                        let key = AggKey {
                            day: row_day,
                            op: text(op, i).unwrap_or("").to_owned(),
                            op_class: text(op_class, i).unwrap_or("").to_owned(),
                            dataset: text(dataset, i).unwrap_or("").to_owned(),
                            caller: text(caller, i).unwrap_or("").to_owned(),
                            cdn_cache: text(cdn_cache, i).unwrap_or("").to_owned(),
                            created_at_ms: int_val(created_at_ms, i),
                        };
                        let agg = self.aggs.entry(key).or_default();
                        agg.merge_ts(int_val(c_ms, i), int_val(d_ms, i));
                        agg.n += int_val(n, i).unwrap_or(0);
                        agg.bytes_in += int_val(bytes_in, i).unwrap_or(0);
                        agg.bytes_out += int_val(bytes_out, i).unwrap_or(0);
                        agg.bytes_deleted += int_val(bytes_deleted, i).unwrap_or(0);
                        agg.merge_del_complete(bool_val(del_complete, i));
                        agg.est_cost_usd += float_val(est_cost_usd, i)
                            .filter(|v| v.is_finite())
                            .unwrap_or(0.0);
                    }
                    _ => return Err("rec_invalid"),
                }
            }
        }
        Ok(())
    }

    fn add_fos_usage(
        &mut self,
        key: &str,
        source_day: i64,
        body: Vec<u8>,
    ) -> Result<(), &'static str> {
        let mut source = Source {
            name: key.to_owned(),
            day: source_day,
            rows: 0,
            min_ts: None,
            max_ts: None,
        };
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(body)).map_err(|_| "footer")?;
        let roots: Vec<usize> = builder
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| FOS_COLUMNS.contains(&field.name().as_str()))
            .map(|(index, _)| index)
            .collect();
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
        let reader = builder
            .with_projection(mask)
            .build()
            .map_err(|_| "reader")?;
        for batch in reader {
            let batch = batch.map_err(|_| "batch")?;
            let timestamp = time_col(&batch, "timestamp")?;
            let op = string_col(&batch, "op")?;
            let op_class = string_col(&batch, "op_class")?;
            let op_count = int_col(&batch, "op_count")?;
            let dataset = string_col(&batch, "dataset")?;
            let sample_key = string_col(&batch, "sample_key")?;
            let caller = string_col(&batch, "caller")?;
            let bytes_in = int_col(&batch, "bytes_in")?;
            let bytes_out = int_col(&batch, "bytes_out")?;
            let bytes_deleted = int_col(&batch, "bytes_deleted")?;
            let bytes_deleted_complete = bool_col(&batch, "bytes_deleted_complete")?;
            let cdn_cache = string_col(&batch, "cdn_cache")?;
            let est_cost_usd = float_col(&batch, "est_cost_usd")?;
            for i in 0..batch.num_rows() {
                source.rows += 1;
                let ts = time_val(timestamp, i);
                if let Some(ms) = ts {
                    source.min_ts = Some(source.min_ts.map_or(ms, |cur| cur.min(ms)));
                    source.max_ts = Some(source.max_ts.map_or(ms, |cur| cur.max(ms)));
                }
                let op_str = text(op, i).unwrap_or("");
                let caller_str = text(caller, i).unwrap_or("");
                let sample_str = text(sample_key, i).unwrap_or("");
                let agg_key = AggKey {
                    day: ts.map_or(source_day, |ms| ms.div_euclid(DAY_MS)),
                    op: op_str.to_owned(),
                    op_class: text(op_class, i).unwrap_or("").to_owned(),
                    dataset: text(dataset, i).unwrap_or("").to_owned(),
                    caller: caller_str.to_owned(),
                    cdn_cache: text(cdn_cache, i).unwrap_or("").to_owned(),
                    created_at_ms: created_at_for(op_str, caller_str, sample_str),
                };
                let agg = self.aggs.entry(agg_key).or_default();
                agg.merge_ts(ts, ts);
                agg.n += int_val(op_count, i).unwrap_or(0);
                agg.bytes_in += int_val(bytes_in, i).unwrap_or(0);
                agg.bytes_out += int_val(bytes_out, i).unwrap_or(0);
                agg.bytes_deleted += int_val(bytes_deleted, i).unwrap_or(0);
                agg.merge_del_complete(bool_val(bytes_deleted_complete, i));
                agg.est_cost_usd += float_val(est_cost_usd, i)
                    .filter(|v| v.is_finite())
                    .unwrap_or(0.0);
            }
        }
        self.sources.insert(key.to_owned(), source);
        Ok(())
    }

    fn encode(&self) -> Result<(Vec<u8>, usize), String> {
        let mut rows: Vec<Map<String, Value>> =
            Vec::with_capacity(self.sources.len() + self.aggs.len());
        let mut push = |value: Value| {
            if let Value::Object(map) = value {
                rows.push(map);
            }
        };
        for s in self.sources.values() {
            push(json!({
                "rec": "source",
                "day": s.day,
                "name": s.name,
                "op": "",
                "op_class": "",
                "dataset": "",
                "caller": "",
                "cdn_cache": "",
                "c_ms": s.min_ts,
                "d_ms": s.max_ts,
                "created_at_ms": null,
                "n": s.rows,
                "bytes_in": 0,
                "bytes_out": 0,
                "bytes_deleted": 0,
                "del_complete": null,
                "est_cost_usd": 0.0,
            }));
        }
        for (key, agg) in &self.aggs {
            push(json!({
                "rec": "agg",
                "day": key.day,
                "name": "",
                "op": key.op,
                "op_class": key.op_class,
                "dataset": key.dataset,
                "caller": key.caller,
                "cdn_cache": key.cdn_cache,
                "c_ms": agg.min_ts,
                "d_ms": agg.max_ts,
                "created_at_ms": key.created_at_ms,
                "n": agg.n,
                "bytes_in": agg.bytes_in,
                "bytes_out": agg.bytes_out,
                "bytes_deleted": agg.bytes_deleted,
                "del_complete": agg.del_complete,
                "est_cost_usd": agg.est_cost_usd,
            }));
        }
        let refs: Vec<&Map<String, Value>> = rows.iter().collect();
        Ok((rows_to_parquet(&part_columns(), &refs)?, rows.len()))
    }
}

fn part_columns() -> Vec<Column> {
    let column = |id, kind| Column { id, kind };
    let mut cols: Vec<Column> = PART_COLUMNS
        .into_iter()
        .map(|id| match id {
            "rec" | "name" | "op" | "op_class" | "dataset" | "caller" | "cdn_cache" => {
                column(id, Kind::Utf8)
            }
            _ => column(id, Kind::Int64),
        })
        .collect();
    cols.push(column("del_complete", Kind::Bool));
    cols.push(column("est_cost_usd", Kind::Float64));
    cols
}

fn string_col<'a>(
    batch: &'a arrow_array::RecordBatch,
    name: &str,
) -> Result<Option<&'a StringArray>, &'static str> {
    batch
        .column_by_name(name)
        .map(|c| c.as_any().downcast_ref().ok_or("string_type"))
        .transpose()
}

fn int_col<'a>(
    batch: &'a arrow_array::RecordBatch,
    name: &str,
) -> Result<Option<&'a Int64Array>, &'static str> {
    batch
        .column_by_name(name)
        .map(|c| c.as_any().downcast_ref().ok_or("int_type"))
        .transpose()
}

fn time_col<'a>(
    batch: &'a arrow_array::RecordBatch,
    name: &str,
) -> Result<Option<&'a TimestampMillisecondArray>, &'static str> {
    batch
        .column_by_name(name)
        .map(|c| c.as_any().downcast_ref().ok_or("time_type"))
        .transpose()
}

fn bool_col<'a>(
    batch: &'a arrow_array::RecordBatch,
    name: &str,
) -> Result<Option<&'a BooleanArray>, &'static str> {
    batch
        .column_by_name(name)
        .map(|c| c.as_any().downcast_ref().ok_or("bool_type"))
        .transpose()
}

fn float_col<'a>(
    batch: &'a arrow_array::RecordBatch,
    name: &str,
) -> Result<Option<&'a Float64Array>, &'static str> {
    batch
        .column_by_name(name)
        .map(|c| c.as_any().downcast_ref().ok_or("float_type"))
        .transpose()
}

fn text(array: Option<&StringArray>, i: usize) -> Option<&str> {
    array.filter(|a| a.is_valid(i)).map(|a| a.value(i))
}

fn int_val(array: Option<&Int64Array>, i: usize) -> Option<i64> {
    array.filter(|a| a.is_valid(i)).map(|a| a.value(i))
}

fn time_val(array: Option<&TimestampMillisecondArray>, i: usize) -> Option<i64> {
    array.filter(|a| a.is_valid(i)).map(|a| a.value(i))
}

fn bool_val(array: Option<&BooleanArray>, i: usize) -> Option<bool> {
    array.filter(|a| a.is_valid(i)).map(|a| a.value(i))
}

fn float_val(array: Option<&Float64Array>, i: usize) -> Option<f64> {
    array.filter(|a| a.is_valid(i)).map(|a| a.value(i))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::{
        compact::tests::open_day_tests::{test_service, OpenDayRt},
        schema,
    };
    use std::time::Instant;

    // 2026-11-10 UTC
    const DAY: i64 = 20_767;

    fn day_ms(day: i64) -> i64 {
        day * DAY_MS
    }

    #[allow(clippy::too_many_arguments)]
    fn fos_row(
        ts: i64,
        op: &str,
        op_class: &str,
        op_count: i64,
        dataset: &str,
        sample_key: &str,
        caller: &str,
        bytes_in: i64,
        bytes_out: i64,
        bytes_deleted: i64,
        bytes_deleted_complete: Option<bool>,
        cdn_cache: &str,
        est_cost_usd: f64,
    ) -> Value {
        json!({
            "timestamp": ts,
            "op": op,
            "op_class": op_class,
            "op_count": op_count,
            "dataset": dataset,
            "sample_key": sample_key,
            "caller": caller,
            "bytes_in": bytes_in,
            "bytes_out": bytes_out,
            "bytes_deleted": bytes_deleted,
            "bytes_deleted_complete": bytes_deleted_complete,
            "cdn_cache": cdn_cache,
            "est_cost_usd": est_cost_usd,
        })
    }

    fn put_fos(rt: &OpenDayRt, day: i64, minute: i64, rows: &[Value]) -> String {
        let start = day * MINUTE_PER_DAY + minute;
        let key = format!(
            "processed/ops/fos_usage/{}hour=00/window={start}-{start}-t{minute}-n{}.parquet",
            compact::day_folder_of(day),
            rows.len()
        );
        let body = schema::to_parquet(LogKind::FosUsage, rows).unwrap();
        rt.bucket.borrow_mut().insert(key.clone(), body);
        key
    }

    fn set_compacted(rt: &OpenDayRt, fos_day: Option<i64>, ingest_day: Option<i64>) {
        let mut done = Map::new();
        if let Some(d) = fos_day {
            done.insert("fos_usage".into(), json!(d));
        }
        if let Some(d) = ingest_day {
            done.insert("ingest_files".into(), json!(d));
        }
        rt.kv
            .borrow_mut()
            .insert("logs:compact_state".into(), (1, json!({"done": done})));
    }

    fn rt_at(day: i64, hour: i64) -> OpenDayRt {
        let rt = OpenDayRt::new(((day + 1) * DAY_S + hour * 3600) as u64);
        set_compacted(&rt, Some(day), None);
        rt
    }

    fn run(rt: &OpenDayRt) -> FosBillingReport {
        rt.remaining.set(200);
        run_with(rt, 0)
    }

    fn run_with(rt: &OpenDayRt, reserve: u32) -> FosBillingReport {
        let service = test_service();
        let store = Store {
            runtime: rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        fos_billing_rollup(&store, "ck", &OperationalLogSettings::default(), reserve).unwrap()
    }

    fn parts(rt: &OpenDayRt) -> Vec<String> {
        rt.bucket
            .borrow()
            .keys()
            .filter(|key| key.contains("/fos_billing/"))
            .cloned()
            .collect()
    }

    fn part_rows(rt: &OpenDayRt, key: &str) -> Vec<Value> {
        let body = rt.bucket.borrow()[key].clone();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(body))
            .unwrap()
            .build()
            .unwrap();
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            for i in 0..batch.num_rows() {
                let mut row = Map::new();
                for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                    let value = if column.is_null(i) {
                        Value::Null
                    } else if let Some(a) = column.as_any().downcast_ref::<StringArray>() {
                        json!(a.value(i))
                    } else if let Some(a) = column.as_any().downcast_ref::<Int64Array>() {
                        json!(a.value(i))
                    } else if let Some(a) = column.as_any().downcast_ref::<Float64Array>() {
                        json!(a.value(i))
                    } else {
                        json!(column
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .unwrap()
                            .value(i))
                    };
                    row.insert(field.name().clone(), value);
                }
                out.push(Value::Object(row));
            }
        }
        out
    }

    fn of<'a>(rows: &'a [Value], rec: &'a str) -> Vec<&'a Value> {
        rows.iter().filter(|r| r["rec"] == rec).collect()
    }

    #[test]
    fn aggregates_multi_day_month_with_tristate_del_complete_and_created_at_ms() {
        let rt = rt_at(DAY, 5);
        let d0 = DAY - 1;
        let d1 = DAY;
        let hour_key = "pq/processed/request/year=2026/month=10/day=05/hour=07/window=1.parquet";
        let day_key = "pq/processed/request/year=2026/month=10/day=06/compact=1.parquet";
        let expected_hour_ms = time::Date::from_calendar_date(2026, time::Month::October, 5)
            .unwrap()
            .with_hms(7, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp()
            * 1000;
        let expected_day_ms = time::Date::from_calendar_date(2026, time::Month::October, 6)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp()
            * 1000;

        let s0 = put_fos(
            &rt,
            d0,
            10,
            &[
                fos_row(
                    day_ms(d0) + 1_000,
                    "GET",
                    "B",
                    2,
                    "pq_request",
                    hour_key,
                    "api:query",
                    0,
                    500,
                    0,
                    None,
                    "HIT",
                    0.01,
                ),
                fos_row(
                    day_ms(d0) + 9_000,
                    "GET",
                    "B",
                    3,
                    "pq_request",
                    hour_key,
                    "api:query",
                    0,
                    700,
                    0,
                    None,
                    "HIT",
                    0.02,
                ),
                fos_row(
                    day_ms(d0) + 2_000,
                    "DELETE_OBJECTS",
                    "A",
                    1,
                    "pq_request",
                    hour_key,
                    "cron:retention",
                    0,
                    0,
                    100,
                    Some(true),
                    "",
                    0.001,
                ),
                fos_row(
                    day_ms(d0) + 8_000,
                    "DELETE_OBJECTS",
                    "A",
                    2,
                    "pq_request",
                    hour_key,
                    "cron:retention",
                    0,
                    0,
                    200,
                    Some(true),
                    "",
                    0.002,
                ),
            ],
        );
        let s1 = put_fos(
            &rt,
            d1,
            20,
            &[
                // One true and one false -> Some(false)
                fos_row(
                    day_ms(d1) + 1_000,
                    "DELETE",
                    "A",
                    1,
                    "pq_request",
                    day_key,
                    "worker:cron:delete_data",
                    0,
                    0,
                    50,
                    Some(true),
                    "",
                    0.005,
                ),
                fos_row(
                    day_ms(d1) + 5_000,
                    "DELETE",
                    "A",
                    1,
                    "pq_request",
                    day_key,
                    "worker:cron:delete_data",
                    0,
                    0,
                    60,
                    Some(false),
                    "",
                    0.006,
                ),
                // One true and one absent -> Some(false)
                fos_row(
                    day_ms(d1) + 2_000,
                    "DELETE",
                    "A",
                    1,
                    "raw_request",
                    hour_key,
                    "cron:retention",
                    0,
                    0,
                    10,
                    Some(true),
                    "",
                    0.001,
                ),
                fos_row(
                    day_ms(d1) + 4_000,
                    "DELETE",
                    "A",
                    1,
                    "raw_request",
                    hour_key,
                    "cron:retention",
                    0,
                    0,
                    20,
                    None,
                    "",
                    0.002,
                ),
                // Non-retention DELETE must have created_at_ms = null
                fos_row(
                    day_ms(d1) + 3_000,
                    "DELETE",
                    "A",
                    1,
                    "pq_request",
                    hour_key,
                    "cron:log_compact",
                    0,
                    0,
                    30,
                    Some(true),
                    "",
                    0.003,
                ),
            ],
        );

        let report = run(&rt);
        assert_eq!((report.parts, report.sources), (1, 2), "{report:?}");
        assert!(!report.more_pending);
        let keys = parts(&rt);
        assert_eq!(keys.len(), 1);
        let parsed = parse_processed(&keys[0]).unwrap();
        assert_eq!(
            (parsed.start, parsed.end),
            (d0 * MINUTE_PER_DAY, (d1 + 1) * MINUTE_PER_DAY - 1)
        );
        let (y, m) = year_month_of(d1);
        let last_dom = time::OffsetDateTime::from_unix_timestamp(d1 * DAY_S)
            .unwrap()
            .day();
        assert!(keys[0].starts_with(&format!(
            "processed/ops/fos_billing/year={y:04}/month={m:02}/day={last_dom:02}/hour=23/"
        )));

        let rows = part_rows(&rt, &keys[0]);
        assert_eq!(parsed.rows, Some(rows.len() as u64));

        let sources = of(&rows, "source");
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0]["name"], s0);
        assert_eq!(sources[0]["day"], d0);
        assert_eq!(sources[0]["n"], 4);
        assert_eq!(sources[0]["c_ms"], day_ms(d0) + 1_000);
        assert_eq!(sources[0]["d_ms"], day_ms(d0) + 9_000);
        assert_eq!(sources[0]["del_complete"], Value::Null);
        assert_eq!(sources[0]["created_at_ms"], Value::Null);
        assert_eq!(sources[1]["name"], s1);
        assert_eq!(sources[1]["day"], d1);

        let aggs = of(&rows, "agg");
        assert_eq!(aggs.len(), 5);

        let get_agg = aggs.iter().find(|r| r["op"] == "GET").unwrap();
        assert_eq!(get_agg["day"], d0);
        assert_eq!(get_agg["n"], 5);
        assert_eq!(get_agg["bytes_out"], 1200);
        assert_eq!(get_agg["c_ms"], day_ms(d0) + 1_000);
        assert_eq!(get_agg["d_ms"], day_ms(d0) + 9_000);
        assert_eq!(get_agg["created_at_ms"], Value::Null);
        assert_eq!(get_agg["del_complete"], Value::Null);
        assert!((get_agg["est_cost_usd"].as_f64().unwrap() - 0.03).abs() < 1e-9);

        let ret_ok = aggs
            .iter()
            .find(|r| r["op"] == "DELETE_OBJECTS" && r["caller"] == "cron:retention")
            .unwrap();
        assert_eq!(ret_ok["created_at_ms"], expected_hour_ms);
        assert_eq!(ret_ok["del_complete"], true);
        assert_eq!(ret_ok["bytes_deleted"], 300);

        let del_tf = aggs
            .iter()
            .find(|r| r["caller"] == "worker:cron:delete_data")
            .unwrap();
        assert_eq!(del_tf["created_at_ms"], expected_day_ms);
        assert_eq!(del_tf["del_complete"], false);
        assert_eq!(del_tf["bytes_deleted"], 110);

        let del_tn = aggs.iter().find(|r| r["dataset"] == "raw_request").unwrap();
        assert_eq!(del_tn["created_at_ms"], expected_hour_ms);
        assert_eq!(del_tn["del_complete"], false);

        let del_non_ret = aggs
            .iter()
            .find(|r| r["caller"] == "cron:log_compact")
            .unwrap();
        assert_eq!(del_non_ret["created_at_ms"], Value::Null);
        assert_eq!(del_non_ret["del_complete"], true);
    }

    #[test]
    fn incremental_update_replaces_changed_day_and_deletes_old_part() {
        let rt = rt_at(DAY, 5);
        put_fos(
            &rt,
            DAY - 1,
            1,
            &[fos_row(
                day_ms(DAY - 1),
                "PUT",
                "A",
                1,
                "pq_request",
                "",
                "cron:ingest",
                100,
                0,
                0,
                None,
                "",
                0.01,
            )],
        );
        put_fos(
            &rt,
            DAY,
            1,
            &[fos_row(
                day_ms(DAY),
                "GET",
                "B",
                1,
                "pq_request",
                "",
                "api:query",
                0,
                200,
                0,
                None,
                "MISS",
                0.02,
            )],
        );
        let first = run(&rt);
        assert_eq!((first.parts, first.sources), (1, 2));
        let before = parts(&rt);
        assert_eq!(before.len(), 1);

        // Add a late file on DAY and advance past revisit interval.
        put_fos(
            &rt,
            DAY,
            2,
            &[fos_row(
                day_ms(DAY) + 5_000,
                "GET",
                "B",
                2,
                "pq_request",
                "",
                "api:query",
                0,
                300,
                0,
                None,
                "MISS",
                0.03,
            )],
        );
        assert_eq!(run(&rt).parts, 0, "skipped before revisit interval");

        rt.now.set(rt.now.get() + REVISIT_INTERVAL_S as u64);
        let second = run(&rt);
        assert_eq!((second.parts, second.deleted), (1, 1), "{second:?}");
        assert_eq!(second.sources, 2, "only changed DAY's 2 files fetched");
        let after = parts(&rt);
        assert_eq!(after.len(), 1);
        assert_ne!(after, before);
        let rows = part_rows(&rt, &after[0]);
        assert_eq!(of(&rows, "source").len(), 3);
        let get_agg = of(&rows, "agg")
            .into_iter()
            .find(|r| r["op"] == "GET")
            .unwrap();
        assert_eq!(get_agg["n"], 3);
        assert_eq!(get_agg["bytes_out"], 500);
        assert_eq!(get_agg["d_ms"], day_ms(DAY) + 5_000);
    }

    #[test]
    fn cold_backfill_stops_at_batch_limit_and_resumes_next_pass() {
        let rt = rt_at(DAY, 5);
        for i in 0..25 {
            put_fos(
                &rt,
                DAY,
                i,
                &[fos_row(
                    day_ms(DAY) + i * 1_000,
                    "GET",
                    "B",
                    1,
                    "pq_request",
                    "",
                    "api:query",
                    0,
                    10,
                    0,
                    None,
                    "HIT",
                    0.001,
                )],
            );
        }
        let first = run(&rt);
        assert_eq!((first.parts, first.sources), (1, 20), "{first:?}");
        assert!(first.more_pending);
        let mid_parts = parts(&rt);
        assert_eq!(mid_parts.len(), 1);
        assert_eq!(of(&part_rows(&rt, &mid_parts[0]), "source").len(), 20);

        let second = run(&rt);
        assert_eq!(
            (second.parts, second.sources, second.deleted),
            (1, 5, 1),
            "{second:?}"
        );
        assert!(!second.more_pending);
        let final_parts = parts(&rt);
        assert_eq!(final_parts.len(), 1);
        assert_ne!(final_parts, mid_parts);
        let rows = part_rows(&rt, &final_parts[0]);
        assert_eq!(of(&rows, "source").len(), 25);
        assert_eq!(of(&rows, "agg")[0]["n"], 25);
        assert_eq!(of(&rows, "agg")[0]["bytes_out"], 250);
    }

    #[test]
    fn unchanged_revisit_updates_core_cache_without_kv_cas() {
        let rt = rt_at(DAY, 5);
        put_fos(
            &rt,
            DAY,
            1,
            &[fos_row(
                day_ms(DAY),
                "GET",
                "B",
                1,
                "pq_request",
                "",
                "api:query",
                0,
                100,
                0,
                None,
                "HIT",
                0.01,
            )],
        );
        run(&rt);
        let gen_after_first = rt.kv.borrow()[STATE_KEY].0;
        let (y, m) = year_month_of(DAY);
        let id = month_id(y, m);
        let cached_before: BTreeMap<String, CheckedMonth> =
            serde_json::from_slice(&rt.cache.borrow()[CHECKED_CACHE_KEY].0).unwrap();
        assert_eq!(cached_before[&id].at, rt.now() as i64);

        rt.now.set(rt.now.get() + REVISIT_INTERVAL_S as u64);
        let revisit = run(&rt);
        assert_eq!((revisit.parts, revisit.deleted), (0, 0));
        assert_eq!(rt.kv.borrow()[STATE_KEY].0, gen_after_first);
        let cached_after: BTreeMap<String, CheckedMonth> =
            serde_json::from_slice(&rt.cache.borrow()[CHECKED_CACHE_KEY].0).unwrap();
        assert_eq!(cached_after[&id].at, rt.now() as i64);
    }

    #[test]
    fn gates_on_fos_usage_compaction_independently_of_ingest_files() {
        let rt = OpenDayRt::new(((DAY + 1) * DAY_S + 5 * 3600) as u64);
        set_compacted(&rt, None, Some(DAY));
        put_fos(
            &rt,
            DAY,
            1,
            &[fos_row(
                day_ms(DAY),
                "GET",
                "B",
                1,
                "pq_request",
                "",
                "api:query",
                0,
                10,
                0,
                None,
                "HIT",
                0.01,
            )],
        );
        assert_eq!(run(&rt).parts, 0);
        assert!(parts(&rt).is_empty());

        set_compacted(&rt, Some(DAY), None);
        assert_eq!(run(&rt).parts, 1);
        assert_eq!(parts(&rt).len(), 1);
    }

    #[test]
    fn retries_stale_part_delete_after_failure() {
        let rt = rt_at(DAY, 5);
        put_fos(
            &rt,
            DAY,
            1,
            &[fos_row(
                day_ms(DAY),
                "GET",
                "B",
                1,
                "pq_request",
                "",
                "api:query",
                0,
                10,
                0,
                None,
                "HIT",
                0.01,
            )],
        );
        run(&rt);
        let before = parts(&rt);
        put_fos(
            &rt,
            DAY,
            2,
            &[fos_row(
                day_ms(DAY) + 5_000,
                "GET",
                "B",
                1,
                "pq_request",
                "",
                "api:query",
                0,
                20,
                0,
                None,
                "HIT",
                0.02,
            )],
        );
        rt.now.set(rt.now.get() + REVISIT_INTERVAL_S as u64);
        rt.fail_deletes.set(true);

        let failed = run(&rt);
        assert_eq!((failed.parts, failed.deleted), (1, 0), "{failed:?}");
        assert!(failed.more_pending);
        assert!(!failed.errors.is_empty());
        assert_eq!(parts(&rt).len(), 2);

        rt.fail_deletes.set(false);
        let retried = run(&rt);
        assert_eq!((retried.parts, retried.deleted), (0, 1), "{retried:?}");
        assert!(!retried.more_pending);
        let after = parts(&rt);
        assert_eq!(after.len(), 1);
        assert_ne!(after, before);
    }
}
