//! `billing_rollup`: per-day summaries of the `ingest_files` ledger, so the Usage page does not
//! read every ledger file of its 30-day billing window.
//!
//! A part `processed/ops/ingest_billing/…/day=DD/hour=23/window={a}-{b}-billing{tag}-n{rows}`
//! summarizes some of one compacted day's ledger files and names them in its `source` rows. A
//! reader uses a part only while every named file is still listed and reads everything else
//! from the ledger, so a missing or stale part costs requests, never accuracy.
//!
//! Row kinds (`rec`), mirroring the browser's ledger fold:
//! - `source`: a covered ledger file (`name`).
//! - `pair`: deleted raw files whose creation and deletion are both covered, grouped by minute;
//!   `c_ms`/`d_ms` are size-weighted means.
//! - `open`: any other raw key, kept by name so later rows can still be merged into it.
//! - `conv`: conversions grouped by minute, with a mask of the seconds that had one.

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
use arrow_array::{Array, BooleanArray, Int64Array, StringArray, TimestampMillisecondArray};
use bytes::Bytes;
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

pub const DATASET: &str = "ingest_billing";
/// Compaction leaves this much of the execution's vCPU before a rollup starts.
pub const START_VCPU_MS: u64 = 400;
const STATE_KEY: &str = "logs:billing_state";
const CHECKED_CACHE_KEY: &str = "fla:billing:checked:v1";
const CHECKED_SURROGATE: &str = "fla-billing-checked";
const CHECKED_CACHE_TTL: Duration = Duration::from_secs((REVISIT_DAYS + 2) as u64 * DAY_S as u64);
const LOOKBACK_DAYS: i64 = 31;
const PART_SOURCES: usize = 32;
/// A day with more unpaired raw keys than this is left to the ledger: a summary would not be
/// much smaller.
const MAX_OPEN: usize = 5000;
/// A day LIST, one source GET and the part PUT.
const MIN_CALLS: u32 = 3;
/// Calls a worker pass holds back for a KV read that falls back to the API.
const WORKER_RESERVE: u32 = 2;
const MINUTE_MS: i64 = 60_000;
const COLUMNS: [&str; 10] = [
    "timestamp",
    "dataset",
    "raw_key",
    "raw_size",
    "raw_bytes",
    "rows",
    "status",
    "state_version",
    "raw_deleted",
    "raw_deleted_at",
];

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct BillingReport {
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
    days: BTreeMap<i64, Day>,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Day {
    /// Tag of the day's ledger file names when it was last listed.
    set: String,
    /// Files, in listing order, already covered by `parts`.
    next: usize,
    /// Nothing left to summarize: every file is covered, or the day is left to the ledger.
    complete: bool,
    parts: Vec<String>,
}

enum DayOutcome {
    Continue,
    Stop,
}

pub struct Prepared {
    window: (i64, i64),
    record: Option<Record>,
    state: State,
    legacy_checked: BTreeMap<i64, i64>,
    pub backlogged: bool,
}

fn load_checked(runtime: &impl Runtime, legacy: &BTreeMap<i64, i64>) -> (BTreeMap<i64, i64>, bool) {
    let cached = runtime
        .core_cache_lookup(CHECKED_CACHE_KEY)
        .ok()
        .flatten()
        .and_then(|(body, _)| serde_json::from_slice::<BTreeMap<i64, i64>>(&body).ok());
    let cache_hit = cached.is_some();
    let mut checked = cached.unwrap_or_default();
    for (&day, &at) in legacy {
        checked
            .entry(day)
            .and_modify(|cur| *cur = (*cur).max(at))
            .or_insert(at);
    }
    (checked, cache_hit)
}

fn save_checked(runtime: &impl Runtime, checked: &BTreeMap<i64, i64>) {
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

pub fn billing_rollup<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    settings: &OperationalLogSettings,
    reserve: u32,
) -> Result<BillingReport, String> {
    billing_rollup_with_compacted(store, cdn_key, settings, reserve, None)
}

pub fn billing_rollup_with_compacted<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    settings: &OperationalLogSettings,
    reserve: u32,
    compacted_through: Option<i64>,
) -> Result<BillingReport, String> {
    let runtime = store.runtime;
    let mut report = BillingReport::default();
    if runtime.admin_remaining_calls() < reserve + MIN_CALLS {
        report.more_pending = true;
        return Ok(report);
    }
    let Some(prepared) = check_backlog(runtime, settings, compacted_through)? else {
        return Ok(report);
    };
    billing_rollup_with_state(store, cdn_key, reserve, prepared)
}

pub fn billing_rollup_with_state<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    prepared: Prepared,
) -> Result<BillingReport, String> {
    let runtime = store.runtime;
    let mut report = BillingReport::default();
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
    let (mut checked, cache_hit) = load_checked(runtime, &prepared.legacy_checked);
    let original_checked = checked.clone();
    state.days.retain(|day, _| *day >= first);
    checked.retain(|day, at| *day >= first && now - *at < (REVISIT_DAYS + 2) * DAY_S);
    for day in (first..=last).rev() {
        let mut entry = state.days.get(&day).cloned().unwrap_or_default();
        let last_checked = checked.get(&day).copied().unwrap_or(0);
        let revisit = day >= today - REVISIT_DAYS && now - last_checked >= REVISIT_INTERVAL_S;
        if entry.complete && !revisit {
            continue;
        }
        let outcome = roll_day(
            store,
            cdn_key,
            reserve,
            day,
            &mut entry,
            &mut checked,
            &mut report,
        );
        state.days.insert(day, entry);
        match outcome {
            Ok(DayOutcome::Continue) => {}
            Ok(DayOutcome::Stop) => {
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
    if checked != original_checked || (!cache_hit && !checked.is_empty()) {
        save_checked(runtime, &checked);
    }
    if state != original {
        let value = serde_json::to_value(&state).map_err(|_| "billing_state_encode")?;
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

/// The closed days of the billing window, or `None` until the ledger has been compacted.
fn day_window<R: Runtime>(
    runtime: &R,
    settings: &OperationalLogSettings,
    compacted_through: Option<i64>,
) -> Result<Option<(i64, i64)>, String> {
    let compacted = match compacted_through {
        Some(day) => day,
        None => match compact::compacted_through(runtime, LogKind::IngestFiles)? {
            Some(day) => day,
            None => return Ok(None),
        },
    };
    let now = runtime.now() as i64;
    let retention = settings
        .retention_days_by_kind
        .get(LogKind::IngestFiles.as_str())
        .copied()
        .unwrap_or_else(|| LogKind::IngestFiles.default_retention_days());
    let lookback = match retention {
        0 => LOOKBACK_DAYS,
        days => i64::from(days).min(LOOKBACK_DAYS),
    };
    let first = now.div_euclid(DAY_S) - lookback;
    let last = compacted.min((now - CLOSE_GRACE_S).div_euclid(DAY_S) - 1);
    Ok(Some((first, last)))
}

struct LoadedState {
    record: Option<Record>,
    state: State,
    legacy_checked: BTreeMap<i64, i64>,
}

fn load_state<R: Runtime>(runtime: &R) -> Result<LoadedState, String> {
    let record = runtime.admin_get(STATE_KEY)?;
    let state = record
        .as_ref()
        .and_then(|r| Deserialize::deserialize(&r.value).ok())
        .unwrap_or_default();
    let mut legacy_checked = BTreeMap::new();
    if let Some(days) = record
        .as_ref()
        .and_then(|r| r.value.get("days"))
        .and_then(Value::as_object)
    {
        for (day_str, entry) in days {
            if let (Ok(day), Some(at)) = (
                day_str.parse::<i64>(),
                entry.get("checked").and_then(Value::as_i64),
            ) {
                if at > 0 {
                    legacy_checked.insert(day, at);
                }
            }
        }
    }
    Ok(LoadedState {
        record,
        state,
        legacy_checked,
    })
}

/// Loads billing rollup state once and reports whether more than one turn's work is waiting:
/// two or more unfinished days, or one partly summarized.
pub fn check_backlog<R: Runtime>(
    runtime: &R,
    settings: &OperationalLogSettings,
    compacted_through: Option<i64>,
) -> Result<Option<Prepared>, String> {
    let Some((first, last)) = day_window(runtime, settings, compacted_through)? else {
        return Ok(None);
    };
    let LoadedState {
        record,
        state,
        legacy_checked,
    } = load_state(runtime)?;
    let unfinished: Vec<Option<&Day>> = (first..=last)
        .map(|day| state.days.get(&day))
        .filter(|entry| !entry.is_some_and(|d| d.complete))
        .collect();
    let backlogged =
        unfinished.len() > 1 || unfinished.iter().any(|d| d.is_some_and(|d| d.next > 0));
    Ok(Some(Prepared {
        window: (first, last),
        record,
        state,
        legacy_checked,
        backlogged,
    }))
}

/// Whether more than one turn's work is waiting: two or more unfinished days, or one partly
/// summarized.
pub fn backlogged<R: Runtime>(
    runtime: &R,
    settings: &OperationalLogSettings,
) -> Result<bool, String> {
    Ok(check_backlog(runtime, settings, None)?.is_some_and(|p| p.backlogged))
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
    match billing_rollup_with_compacted(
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

fn roll_day<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    day: i64,
    entry: &mut Day,
    checked: &mut BTreeMap<i64, i64>,
    report: &mut BillingReport,
) -> Result<DayOutcome, String> {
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
    if !room(MIN_CALLS) || stop() {
        return Ok(DayOutcome::Stop);
    }
    let scope = crate::ingest::scope(store.service);
    let folder = compact::day_folder_of(day);
    let prefix = format!(
        "{scope}processed/ops/{}/{folder}",
        LogKind::IngestFiles.as_str()
    );
    let page = store.list(&prefix, None, None, 1000, None)?;
    let sources = if page.next_token.is_some() {
        Vec::new()
    } else {
        ledger_files(&page.objects)
    };
    let set = tag(sources.iter().map(String::as_str));
    checked.insert(day, runtime.now() as i64);
    if entry.set != set {
        if !entry.parts.is_empty() && (!room(1) || !drop_parts(store, entry, report)?) {
            return Ok(DayOutcome::Stop);
        }
        *entry = Day {
            set,
            ..Day::default()
        };
    } else if entry.complete {
        return Ok(DayOutcome::Continue);
    }
    while entry.next < sources.len() {
        let mut part = Part::default();
        let mut stopped = false;
        for key in sources[entry.next..].iter().take(PART_SOURCES) {
            if !room(2) || stop() {
                stopped = true;
                break;
            }
            let Some(body) = store.get(cdn_key, key, CDN_READ_LIMIT)? else {
                // Compaction replaced it since the LIST; the next run relists.
                entry.set.clear();
                return Ok(DayOutcome::Stop);
            };
            if let Err(error) = part.add(key, body) {
                report.errors.push(format!("billing_source_{error}: {key}"));
                return skip_day(store, entry, report);
            }
            if part.open_count() > MAX_OPEN {
                return skip_day(store, entry, report);
            }
        }
        if part.sources.is_empty() {
            return Ok(DayOutcome::Stop);
        }
        let covered = part.sources.len();
        let name = tag(part.sources.iter().map(|s| s.name.as_str()));
        let (body, rows) = part.encode()?;
        let start = day * DAY_S / 60;
        let key = format!(
            "{scope}processed/ops/{DATASET}/{folder}hour=23/window={start}-{}-billing{name}-n{rows}.parquet",
            start + DAY_S / 60 - 1
        );
        let size = body.len() as u64;
        store.put(&key, body)?;
        entry.parts.push(key);
        entry.next += covered;
        report.parts += 1;
        report.sources += covered as u64;
        report.bytes += size;
        if stopped {
            return Ok(DayOutcome::Stop);
        }
    }
    entry.complete = true;
    Ok(DayOutcome::Continue)
}

fn skip_day<R: Runtime>(
    store: &Store<'_, R>,
    entry: &mut Day,
    report: &mut BillingReport,
) -> Result<DayOutcome, String> {
    if !drop_parts(store, entry, report)? {
        return Ok(DayOutcome::Stop);
    }
    entry.next = 0;
    entry.complete = true;
    Ok(DayOutcome::Continue)
}

/// Deletes the day's parts through the endpoint only, since worker fan-out is not charged to the
/// tick budget. Survivors stay in state and the day stays open, so a later turn retries them.
fn drop_parts<R: Runtime>(
    store: &Store<'_, R>,
    entry: &mut Day,
    report: &mut BillingReport,
) -> Result<bool, String> {
    if entry.parts.is_empty() {
        return Ok(true);
    }
    let set = std::mem::take(&mut entry.set);
    entry.complete = false;
    let result = store.delete_objects(&entry.parts)?;
    report.deleted += result.deleted.len() as u64;
    entry.parts = result.failed;
    let dropped = entry.parts.is_empty();
    if dropped {
        entry.set = set;
    }
    Ok(dropped)
}

/// The files a reader of the day folder counts, oldest first.
fn ledger_files(objects: &[Object]) -> Vec<String> {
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
    let mut files: Vec<String> = compact::visible(&keys, &[]).into_iter().collect();
    files.sort_by_cached_key(|key| (start(key), key.clone()));
    files
}

fn tag<'a>(names: impl Iterator<Item = &'a str>) -> String {
    let joined = names.collect::<Vec<_>>().join("\n");
    format!("{:016x}", compute_common::crypto::fnv1a64(joined.bytes()))
}

struct Source {
    name: String,
    rows: u64,
    min_ts: Option<i64>,
    max_ts: Option<i64>,
}

/// One ledger row, reduced to what the fold reads.
struct Row<'a> {
    ts: Option<i64>,
    rum: bool,
    raw_key: &'a str,
    size: Option<i64>,
    raw_bytes: Option<i64>,
    rows: Option<i64>,
    converted: bool,
    version: i64,
    deleted: bool,
    deleted_at: Option<i64>,
}

struct Life {
    rum: bool,
    earliest: Option<i64>,
    saw_live: bool,
    size: Option<i64>,
    deleted: bool,
    deleted_at: Option<i64>,
    row_at: i64,
    version: i64,
}

#[derive(Default)]
struct Pair {
    n: i64,
    bytes: i64,
    weighted_created: i128,
    weighted_deleted: i128,
    created: i128,
    deleted: i128,
}

#[derive(Default)]
struct Conversions {
    n: i64,
    bytes: i64,
    raw_bytes: i64,
    rows: i64,
    seconds: u64,
}

#[derive(Default)]
struct Part {
    sources: Vec<Source>,
    lives: HashMap<String, Life>,
    paired: usize,
    conversions: BTreeMap<(i64, bool, bool, bool), Conversions>,
}

impl Part {
    fn add(&mut self, key: &str, body: Vec<u8>) -> Result<(), &'static str> {
        let mut source = Source {
            name: key.to_owned(),
            rows: 0,
            min_ts: None,
            max_ts: None,
        };
        read_ledger(body, |row| {
            source.rows += 1;
            if let Some(ts) = row.ts {
                source.min_ts = Some(source.min_ts.map_or(ts, |m| m.min(ts)));
                source.max_ts = Some(source.max_ts.map_or(ts, |m| m.max(ts)));
            }
            self.fold(row);
        })?;
        self.sources.push(source);
        Ok(())
    }

    fn fold(&mut self, row: Row<'_>) {
        // A raw-delete row also carries `converted`; only the conversion itself counts.
        if let (Some(ts), true, false) = (row.ts, row.converted, row.deleted) {
            let size = row.size.unwrap_or(0);
            let raw_bytes = row.raw_bytes.unwrap_or(0);
            let rows = row.rows.unwrap_or(0);
            let group = (ts.div_euclid(MINUTE_MS), size > 0, rows > 0, raw_bytes > 0);
            let c = self.conversions.entry(group).or_default();
            c.n += 1;
            c.bytes += size;
            c.raw_bytes += raw_bytes;
            c.rows += rows;
            c.seconds |= 1 << (ts.rem_euclid(MINUTE_MS) / 1000);
        }
        if row.raw_key.is_empty() {
            return;
        }
        let row_at = row.deleted_at.or(row.ts).unwrap_or(0);
        let Some(life) = self.lives.get_mut(row.raw_key) else {
            let life = Life {
                rum: row.rum,
                earliest: row.ts,
                saw_live: !row.deleted,
                size: row.size,
                deleted: row.deleted,
                deleted_at: row.deleted_at,
                row_at,
                version: row.version,
            };
            self.paired += usize::from(life.is_pair());
            self.lives.insert(row.raw_key.to_owned(), life);
            return;
        };
        let was_pair = life.is_pair();
        life.rum |= row.rum;
        if let Some(ts) = row.ts {
            life.earliest = Some(life.earliest.map_or(ts, |e| e.min(ts)));
        }
        life.saw_live |= !row.deleted;
        life.size = life.size.or(row.size);
        if row.version > life.version || (row.version == life.version && row_at > life.row_at) {
            life.deleted = row.deleted;
            life.deleted_at = row.deleted_at;
            life.row_at = row_at;
            life.version = row.version;
        }
        let is_pair = life.is_pair();
        self.paired = self.paired + usize::from(is_pair) - usize::from(was_pair);
    }

    fn open_count(&self) -> usize {
        self.lives.len() - self.paired
    }

    fn encode(&self) -> Result<(Vec<u8>, usize), String> {
        let mut rows: Vec<Map<String, Value>> = Vec::new();
        let mut push = |value: Value| {
            if let Value::Object(map) = value {
                rows.push(map);
            }
        };
        for s in &self.sources {
            push(
                json!({"rec": "source", "name": s.name, "n": s.rows, "c_ms": s.min_ts, "d_ms": s.max_ts}),
            );
        }
        let mut pairs: BTreeMap<(bool, i64, i64), Pair> = BTreeMap::new();
        let mut open = BTreeSet::new();
        for (raw_key, life) in &self.lives {
            match (life.is_pair(), life.size, life.earliest) {
                (true, Some(size), Some(created)) => {
                    let deleted = life.deleted_at.unwrap_or(life.row_at);
                    let p = pairs
                        .entry((
                            life.rum,
                            created.div_euclid(MINUTE_MS),
                            deleted.div_euclid(MINUTE_MS),
                        ))
                        .or_default();
                    p.n += 1;
                    p.bytes += size;
                    p.weighted_created += i128::from(size) * i128::from(created);
                    p.weighted_deleted += i128::from(size) * i128::from(deleted);
                    p.created += i128::from(created);
                    p.deleted += i128::from(deleted);
                }
                _ => {
                    open.insert(raw_key.as_str());
                }
            }
        }
        for ((rum, _, _), p) in &pairs {
            let mean = |weighted: i128, plain: i128| {
                if p.bytes > 0 {
                    (weighted / i128::from(p.bytes)) as i64
                } else {
                    (plain / i128::from(p.n)) as i64
                }
            };
            push(json!({
                "rec": "pair", "rum": rum, "n": p.n, "bytes": p.bytes,
                "c_ms": mean(p.weighted_created, p.created),
                "d_ms": mean(p.weighted_deleted, p.deleted),
            }));
        }
        for raw_key in open {
            let life = &self.lives[raw_key];
            push(json!({
                "rec": "open", "name": raw_key, "rum": life.rum, "c_ms": life.earliest,
                "d_ms": life.deleted_at, "bytes": life.size, "deleted": life.deleted,
                "seen": life.saw_live, "row_at": life.row_at, "version": life.version,
            }));
        }
        for (&(minute, ..), c) in &self.conversions {
            push(json!({
                "rec": "conv", "c_ms": minute * MINUTE_MS, "n": c.n, "bytes": c.bytes,
                "raw_bytes": c.raw_bytes, "rows": c.rows,
                "sec_lo": c.seconds & 0xffff_ffff, "sec_hi": c.seconds >> 32,
            }));
        }
        let refs: Vec<&Map<String, Value>> = rows.iter().collect();
        Ok((rows_to_parquet(&part_columns(), &refs)?, rows.len()))
    }
}

impl Life {
    /// Creation, size and final deletion are all known, so nothing later can change it.
    fn is_pair(&self) -> bool {
        self.deleted && self.saw_live && self.size.is_some() && self.earliest.is_some()
    }
}

fn part_columns() -> Vec<Column> {
    let column = |id, kind| Column { id, kind };
    vec![
        column("rec", Kind::Utf8),
        column("name", Kind::Utf8),
        column("rum", Kind::Bool),
        column("c_ms", Kind::Int64),
        column("d_ms", Kind::Int64),
        column("n", Kind::Int64),
        column("bytes", Kind::Int64),
        column("raw_bytes", Kind::Int64),
        column("rows", Kind::Int64),
        column("sec_lo", Kind::Int64),
        column("sec_hi", Kind::Int64),
        column("deleted", Kind::Bool),
        column("seen", Kind::Bool),
        column("row_at", Kind::Int64),
        column("version", Kind::Int64),
    ]
}

/// Calls `row` for every row of a ledger file.
fn read_ledger(body: Vec<u8>, mut row: impl FnMut(Row<'_>)) -> Result<(), &'static str> {
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(body)).map_err(|_| "footer")?;
    let roots: Vec<usize> = builder
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| COLUMNS.contains(&field.name().as_str()))
        .map(|(index, _)| index)
        .collect();
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|_| "reader")?;
    for batch in reader {
        let batch = batch.map_err(|_| "batch")?;
        let strings = |name: &str| -> Result<Option<&StringArray>, &'static str> {
            batch
                .column_by_name(name)
                .map(|c| c.as_any().downcast_ref().ok_or("string_type"))
                .transpose()
        };
        let ints = |name: &str| -> Result<Option<&Int64Array>, &'static str> {
            batch
                .column_by_name(name)
                .map(|c| c.as_any().downcast_ref().ok_or("int_type"))
                .transpose()
        };
        let times = |name: &str| -> Result<Option<&TimestampMillisecondArray>, &'static str> {
            batch
                .column_by_name(name)
                .map(|c| c.as_any().downcast_ref().ok_or("time_type"))
                .transpose()
        };
        let timestamp = times("timestamp")?;
        let dataset = strings("dataset")?;
        let raw_key = strings("raw_key")?;
        let raw_size = ints("raw_size")?;
        let raw_bytes = ints("raw_bytes")?;
        let rows = ints("rows")?;
        let status = strings("status")?;
        let version = ints("state_version")?;
        let deleted: Option<&BooleanArray> = batch
            .column_by_name("raw_deleted")
            .map(|c| c.as_any().downcast_ref().ok_or("bool_type"))
            .transpose()?;
        let deleted_at = times("raw_deleted_at")?;
        for i in 0..batch.num_rows() {
            let int = |a: Option<&Int64Array>| a.filter(|a| a.is_valid(i)).map(|a| a.value(i));
            let time = |a: Option<&TimestampMillisecondArray>| {
                a.filter(|a| a.is_valid(i)).map(|a| a.value(i))
            };
            row(Row {
                ts: time(timestamp),
                rum: text(dataset, i) == Some("rum"),
                raw_key: text(raw_key, i).unwrap_or(""),
                size: int(raw_size).filter(|v| *v >= 0),
                raw_bytes: int(raw_bytes).filter(|v| *v >= 0),
                rows: int(rows).filter(|v| *v >= 0),
                converted: matches!(text(status, i), Some("converted" | "split")),
                version: int(version).unwrap_or(0),
                deleted: deleted
                    .filter(|a| a.is_valid(i))
                    .is_some_and(|a| a.value(i)),
                deleted_at: time(deleted_at),
            });
        }
    }
    Ok(())
}

fn text(array: Option<&StringArray>, i: usize) -> Option<&str> {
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

    const DAY: i64 = 20_000;

    fn day_ms(day: i64) -> i64 {
        day * DAY_S * 1000
    }

    fn converted(raw: &str, ts: i64, size: i64) -> Value {
        json!({"timestamp": ts, "dataset": "request", "raw_key": raw, "raw_size": size,
            "raw_bytes": size * 10, "rows": 5, "status": "converted", "state_version": 1,
            "raw_deleted": false})
    }

    fn deleted(raw: &str, ts: i64, size: i64) -> Value {
        json!({"timestamp": ts, "dataset": "request", "raw_key": raw, "raw_size": size,
            "status": "converted", "state_version": 2, "raw_deleted": true, "raw_deleted_at": ts})
    }

    fn put_ledger(rt: &OpenDayRt, day: i64, minute: i64, rows: &[Value]) -> String {
        let start = day * DAY_S / 60 + minute;
        let key = format!(
            "processed/ops/ingest_files/{}hour=00/window={start}-{start}-t{minute}-n{}.parquet",
            compact::day_folder_of(day),
            rows.len()
        );
        let body = schema::to_parquet(LogKind::IngestFiles, rows).unwrap();
        rt.bucket.borrow_mut().insert(key.clone(), body);
        key
    }

    fn set_compacted(rt: &OpenDayRt, day: i64) {
        rt.kv.borrow_mut().insert(
            "logs:compact_state".into(),
            (1, json!({"done": {"ingest_files": day}})),
        );
    }

    fn run(rt: &OpenDayRt) -> BillingReport {
        rt.remaining.set(200);
        run_with(rt, 0)
    }

    fn run_with(rt: &OpenDayRt, reserve: u32) -> BillingReport {
        let service = test_service();
        let store = Store {
            runtime: rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        billing_rollup(&store, "ck", &OperationalLogSettings::default(), reserve).unwrap()
    }

    fn parts(rt: &OpenDayRt) -> Vec<String> {
        rt.bucket
            .borrow()
            .keys()
            .filter(|key| key.contains("/ingest_billing/"))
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

    fn rt_at(hour: i64) -> OpenDayRt {
        let rt = OpenDayRt::new(((DAY + 1) * DAY_S + hour * 3600) as u64);
        set_compacted(&rt, DAY);
        rt
    }

    #[test]
    fn summarizes_a_compacted_day_and_keeps_unpaired_keys_by_name() {
        let rt = rt_at(5);
        let t = day_ms(DAY) + 3 * MINUTE_MS;
        let first = put_ledger(
            &rt,
            DAY,
            3,
            &[
                converted("raw/a", t + 1_000, 100),
                converted("raw/b", t + 2_000, 300),
                converted("raw/straddle", t + 2_500, 7),
            ],
        );
        let second = put_ledger(
            &rt,
            DAY,
            4,
            &[
                deleted("raw/a", t + 10_000, 100),
                deleted("raw/b", t + 20_000, 300),
                deleted("raw/previous_day", t + 20_000, 9),
            ],
        );

        let report = run(&rt);
        assert_eq!((report.parts, report.sources), (1, 2), "{report:?}");
        assert!(!report.more_pending);
        let keys = parts(&rt);
        assert_eq!(keys.len(), 1);
        let start = DAY * DAY_S / 60;
        let parsed = parse_processed(&keys[0]).unwrap();
        assert_eq!((parsed.start, parsed.end), (start, start + 1439));
        assert!(keys[0].contains("/hour=23/"));

        let rows = part_rows(&rt, &keys[0]);
        assert_eq!(parsed.rows, Some(rows.len() as u64));
        let sources: Vec<&str> = of(&rows, "source")
            .iter()
            .map(|r| r["name"].as_str().unwrap())
            .collect();
        assert_eq!(sources, [first.as_str(), second.as_str()]);
        let pairs = of(&rows, "pair");
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0]["n"], 2);
        assert_eq!(pairs[0]["bytes"], 400);
        assert_eq!(pairs[0]["c_ms"], t + (1_000 * 100 + 2_000 * 300) / 400);
        assert_eq!(pairs[0]["d_ms"], t + (10_000 * 100 + 20_000 * 300) / 400);
        let open = of(&rows, "open");
        assert_eq!(open.len(), 2);
        assert_eq!(open[0]["name"], "raw/previous_day");
        assert_eq!(
            (&open[0]["deleted"], &open[0]["seen"]),
            (&json!(true), &json!(false))
        );
        assert_eq!(open[1]["name"], "raw/straddle");
        assert_eq!(
            (&open[1]["deleted"], &open[1]["seen"]),
            (&json!(false), &json!(true))
        );
        let conv = of(&rows, "conv");
        assert_eq!(conv.len(), 1, "raw-delete rows are not conversions");
        assert_eq!(conv[0]["n"], 3);
        assert_eq!(conv[0]["bytes"], 407);
        assert_eq!(conv[0]["raw_bytes"], 4070);
        assert_eq!(conv[0]["rows"], 15);
        assert_eq!(conv[0]["sec_lo"], (1 << 1) | (1 << 2));
        assert_eq!(conv[0]["sec_hi"], 0);

        let again = run(&rt);
        assert_eq!((again.parts, again.deleted), (0, 0));
        assert_eq!(parts(&rt), keys);
    }

    #[test]
    fn rebuilds_a_recent_day_when_its_files_change() {
        let rt = rt_at(5);
        let t = day_ms(DAY);
        put_ledger(&rt, DAY, 1, &[converted("raw/a", t, 1)]);
        run(&rt);
        let before = parts(&rt);
        put_ledger(&rt, DAY, 2, &[deleted("raw/a", t + 5_000, 1)]);

        assert_eq!(run(&rt).parts, 0, "not due for a revisit yet");
        rt.now.set(rt.now.get() + REVISIT_INTERVAL_S as u64);
        let report = run(&rt);

        assert_eq!((report.parts, report.deleted), (1, 1), "{report:?}");
        let after = parts(&rt);
        assert_eq!(after.len(), 1);
        assert_ne!(after, before);
        assert_eq!(of(&part_rows(&rt, &after[0]), "pair").len(), 1);
    }

    #[test]
    fn retries_the_parts_a_failed_delete_left_behind() {
        let rt = rt_at(5);
        let t = day_ms(DAY);
        put_ledger(&rt, DAY, 1, &[converted("raw/a", t, 1)]);
        run(&rt);
        let before = parts(&rt);
        put_ledger(&rt, DAY, 2, &[deleted("raw/a", t + 5_000, 1)]);
        rt.now.set(rt.now.get() + REVISIT_INTERVAL_S as u64);
        rt.fail_deletes.set(true);

        let failed = run(&rt);
        assert_eq!((failed.parts, failed.deleted), (0, 0), "{failed:?}");
        assert!(!failed.errors.is_empty(), "{failed:?}");
        assert_eq!(parts(&rt), before);

        // Past the revisit window, only the open state can bring the day back.
        rt.fail_deletes.set(false);
        rt.now.set(rt.now.get() + 5 * DAY_S as u64);
        set_compacted(&rt, DAY);
        let retried = run(&rt);
        assert_eq!((retried.parts, retried.deleted), (1, 1), "{retried:?}");
        assert_eq!(parts(&rt).len(), 1);
        assert_ne!(parts(&rt), before);
    }

    #[test]
    fn waits_for_compaction_to_finish_a_day() {
        let rt = rt_at(5);
        set_compacted(&rt, DAY - 1);
        put_ledger(&rt, DAY, 1, &[converted("raw/a", day_ms(DAY), 1)]);

        assert_eq!(run(&rt).parts, 0);
        assert!(parts(&rt).is_empty());
    }

    #[test]
    fn resumes_a_day_that_runs_out_of_backend_calls() {
        let rt = rt_at(5);
        set_compacted(&rt, DAY);
        let files: Vec<String> = (0..4)
            .map(|i| {
                put_ledger(
                    &rt,
                    DAY,
                    i,
                    &[converted(
                        &format!("raw/{i}"),
                        day_ms(DAY) + i * MINUTE_MS,
                        1,
                    )],
                )
            })
            .collect();
        // compact-state read, billing-state read, LIST and two source GETs before the reserve.
        rt.remaining.set(10);
        let first = run_with(&rt, 4);
        assert_eq!((first.parts, first.sources), (1, 2), "{first:?}");
        assert!(first.more_pending);

        let mut covered = Vec::new();
        run(&rt);
        for key in parts(&rt) {
            covered.extend(
                of(&part_rows(&rt, &key), "source")
                    .iter()
                    .map(|r| r["name"].as_str().unwrap().to_owned()),
            );
        }
        covered.sort();
        let mut expected = files.clone();
        expected.sort();
        assert_eq!(covered, expected);
    }

    #[test]
    fn unchanged_revisit_updates_core_cache_without_kv_cas() {
        let rt = rt_at(5);
        put_ledger(&rt, DAY, 1, &[converted("raw/a", day_ms(DAY), 1)]);
        run(&rt);
        let gen_after_first = rt.kv.borrow()[STATE_KEY].0;
        assert!(rt.kv.borrow()[STATE_KEY].1["days"][DAY.to_string()]
            .get("checked")
            .is_none());
        let cached_before: BTreeMap<i64, i64> =
            serde_json::from_slice(&rt.cache.borrow()[CHECKED_CACHE_KEY].0).unwrap();
        assert_eq!(cached_before[&DAY], rt.now() as i64);

        rt.now.set(rt.now.get() + REVISIT_INTERVAL_S as u64);
        let revisit = run(&rt);
        assert_eq!((revisit.parts, revisit.deleted), (0, 0));
        assert_eq!(rt.kv.borrow()[STATE_KEY].0, gen_after_first);
        let cached_after: BTreeMap<i64, i64> =
            serde_json::from_slice(&rt.cache.borrow()[CHECKED_CACHE_KEY].0).unwrap();
        assert_eq!(cached_after[&DAY], rt.now() as i64);
    }
}
