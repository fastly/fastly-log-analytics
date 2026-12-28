//! Fail-closed, resumable mark-and-sweep GC for superseded `processed/_catalog/` and
//! `processed/_sources/` objects.
//!
//! Ephemeral discovery cursors (`cursor-`, `forks-`, `delta-`) are already swept by age in
//! [`super::retention`]. Immutable catalog and source-index nodes cannot be deleted by age alone
//! because unchanged day/block/source nodes remain referenced indefinitely. Instead, this GC:
//! 1. **Marks** every key reachable from the live `CATALOG_KEY` head (`manifest`, `recent`
//!    manifests, `days` -> `hours` -> `Block.previous` chains, and bundles — never following
//!    `Manifest.previous`) plus `WATERMARK_KEY["raw_sources"]` and
//!    `manifest["request_watermark"]["raw_sources"]`. Any read/parse/missing error aborts the
//!    cycle without deleting a single object.
//! 2. **Sweeps** objects under `processed/_catalog/` and `processed/_sources/` that are NOT in
//!    the keep set, NOT ephemeral cursors, and have `LastModified <= started_at - GC_GRACE_S`
//!    (48 hours).

use super::{
    catalog::{self, Block, Day, Head},
    compaction::mtime,
    retention::delete_keys_with_budget,
    scope,
    storage::Store,
    WATERMARK_KEY,
};
use crate::{shell::Runtime, telemetry::OperationalLogSettings};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

/// Single KV document tracking mark-and-sweep progress across ticks.
pub const GC_KEY: &str = "catalog:gc";
/// Daily cadence so GC never competes with primary ingest or retention.
pub const GC_INTERVAL_S: u64 = 24 * 3600;
/// Retry an aborted GC cycle after 1 hour instead of waiting a full day.
pub const GC_ERROR_RETRY_S: u64 = 3600;
/// Never delete an object modified within 48 hours of GC start.
pub const GC_GRACE_S: u64 = 2 * 24 * 3600;
/// Retain orphaned `gc-keep-*` lists for 7 days so a slow cycle cannot lose its own keep list
/// while still reclaiming leftovers from aborted or crashed runs.
const GC_KEEP_MAX_AGE_S: u64 = 7 * 24 * 3600;
/// Stop marking/sweeping past this vCPU mark inside one maintenance execution.
pub const GC_VCPU_STOP_MS: u64 = 500;
/// Fail closed if the live reachable set exceeds this cap rather than truncating it.
const GC_MAX_KEEP_KEYS: usize = 25_000;
const GC_KEEP_MAX_BYTES: usize = 4 * 1024 * 1024;
const SWEEP_PREFIXES: [&str; 2] = ["processed/_catalog/", "processed/_sources/"];

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    pub phase: String,
    pub deleted: u64,
    pub failed: u64,
    pub bytes: u64,
    pub more_pending: bool,
    pub error: Option<String>,
    pub logs: Vec<Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    #[default]
    Mark,
    Sweep,
    Done,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct GcState {
    phase: Phase,
    started_at: u64,
    cutoff: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    completed_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
    // Mark-phase state (cleared before Sweep so KV stays small).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    keep: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    manifest_queue: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    day_queue: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    block_queue: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bundle_queue: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    source_queue: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    visited: BTreeSet<String>,
    // Sweep-phase state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keep_key: Option<String>,
    #[serde(default)]
    prefix_idx: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending_sizes: Vec<u64>,
    #[serde(default)]
    deleted: u64,
    #[serde(default)]
    bytes: u64,
}

pub fn completed_at(value: &Value) -> Option<u64> {
    value.get("completed_at").and_then(Value::as_u64)
}

/// Compact operational status without dumping mark-phase `keep`/`visited` key lists.
pub fn status_summary(value: &Value) -> Value {
    let arr_len = |key: &str| value[key].as_array().map_or(0, Vec::len);
    let queue_len = arr_len("manifest_queue")
        + arr_len("day_queue")
        + arr_len("bundle_queue")
        + arr_len("block_queue")
        + arr_len("source_queue");
    serde_json::json!({
        "phase": value["phase"],
        "started_at": value["started_at"],
        "completed_at": value["completed_at"],
        "deleted": value["deleted"].as_u64().unwrap_or(0),
        "bytes": value["bytes"].as_u64().unwrap_or(0),
        "last_error": value["last_error"],
        "prefix_idx": value["prefix_idx"].as_u64().unwrap_or(0),
        "pending_count": arr_len("pending"),
        "visited_count": arr_len("visited"),
        "keep_count": arr_len("keep"),
        "queue_len": queue_len,
    })
}

fn is_ephemeral_cursor(key: &str, catalog_prefix: &str) -> bool {
    key.strip_prefix(catalog_prefix).is_some_and(|rel| {
        rel.starts_with("cursor-") || rel.starts_with("forks-") || rel.starts_with("delta-")
    })
}

fn is_gc_keep(key: &str, catalog_prefix: &str) -> bool {
    key.strip_prefix(catalog_prefix)
        .is_some_and(|rel| rel.starts_with("gc-keep-"))
}

fn add_keep(state: &mut GcState, key: &str) -> Result<bool, String> {
    if state.keep.contains(key) {
        return Ok(false);
    }
    if state.keep.len() >= GC_MAX_KEEP_KEYS {
        return Err("catalog_gc_keep_limit".into());
    }
    state.keep.insert(key.to_owned());
    Ok(true)
}

fn collect_source_keys(value: &Value, source_prefix: &str, out: &mut Vec<String>) {
    match value {
        Value::String(s) if s.starts_with(source_prefix) => out.push(s.clone()),
        Value::Array(items) => {
            for item in items {
                collect_source_keys(item, source_prefix, out);
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                collect_source_keys(v, source_prefix, out);
            }
        }
        _ => {}
    }
}

fn queue_source_keys(
    state: &mut GcState,
    value: &Value,
    source_prefix: &str,
) -> Result<(), String> {
    let mut found = Vec::new();
    collect_source_keys(value, source_prefix, &mut found);
    for key in found {
        if add_keep(state, &key)? && !state.visited.contains(&key) {
            state.source_queue.push(key);
        }
    }
    Ok(())
}

fn seed_state(
    watermark: &Value,
    catalog_prefix: &str,
    source_prefix: &str,
    now: u64,
) -> Result<GcState, String> {
    let head: Head = catalog::head(watermark)?;
    let mut state = GcState {
        phase: Phase::Mark,
        started_at: now,
        cutoff: now.saturating_sub(GC_GRACE_S) as i64,
        ..Default::default()
    };
    if let Some(manifest) = head.manifest.as_deref() {
        if manifest.starts_with(catalog_prefix) && add_keep(&mut state, manifest)? {
            state.manifest_queue.push(manifest.to_owned());
        }
    }
    for event in &head.recent {
        if let Some(manifest) = event.manifest.as_deref() {
            if manifest.starts_with(catalog_prefix) {
                add_keep(&mut state, manifest)?;
            }
        }
    }
    for day_key in head.days.values() {
        if day_key.starts_with(catalog_prefix) && add_keep(&mut state, day_key)? {
            state.day_queue.push(day_key.clone());
        }
    }
    for r in head
        .hour_bundles
        .values()
        .chain(head.open_bundles.values())
        .chain(head.sub_bundles.values())
        .chain(head.day_bundles.values())
    {
        if r.key.starts_with(catalog_prefix) && add_keep(&mut state, &r.key)? {
            state.bundle_queue.push(r.key.clone());
        }
    }
    if !watermark["raw_sources"].is_null() {
        queue_source_keys(&mut state, &watermark["raw_sources"], source_prefix)?;
    }
    Ok(state)
}

fn abort_state(mut state: GcState, reason: String, now: u64) -> GcState {
    state.phase = Phase::Done;
    state.completed_at = Some(now);
    state.last_error = Some(reason);
    state.keep.clear();
    state.manifest_queue.clear();
    state.day_queue.clear();
    state.block_queue.clear();
    state.bundle_queue.clear();
    state.source_queue.clear();
    state.visited.clear();
    state.pending.clear();
    state.pending_sizes.clear();
    state
}

fn is_transient_fos_error(err: &str) -> bool {
    matches!(err, "backend_deadline" | "backend_send_failed" | "timeout")
        || err.ends_with("_http_429")
        || err.ends_with("_http_500")
        || err.ends_with("_http_502")
        || err.ends_with("_http_503")
        || err.ends_with("_http_504")
}

fn read_json_required<R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    limit: usize,
) -> Result<Value, String> {
    let bytes = store
        .get_direct(key, limit)?
        .ok_or_else(|| format!("catalog_gc_missing:{key}"))?;
    serde_json::from_slice(&bytes).map_err(|_| format!("catalog_gc_invalid:{key}"))
}

fn save_state<R: Runtime>(
    runtime: &R,
    expected_gen: Option<&str>,
    state: &GcState,
) -> Result<(), String> {
    let value = serde_json::to_value(state).map_err(|_| "catalog_gc_encode_failed".to_owned())?;
    if !runtime.admin_cas(GC_KEY, expected_gen, &value)? {
        return Err("catalog_gc_conflict".into());
    }
    Ok(())
}

/// Runs one bounded mark-and-sweep GC step when due (or resuming). Returns `None` when not due.
pub fn step<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
    reserve: u32,
) -> Result<Option<GcReport>, String> {
    let runtime = store.runtime;
    let room = |need: u32| store.within_wall() && runtime.admin_remaining_calls() >= reserve + need;
    if !room(3) {
        return Ok(None);
    }
    let record = runtime.admin_get(GC_KEY)?;
    let expected_gen = record.as_ref().map(|r| r.generation.clone());
    let now = runtime.now();
    let scope_prefix = scope(store.service);
    let catalog_prefix = format!("{scope_prefix}processed/_catalog/");
    let source_prefix = format!("{scope_prefix}processed/_sources/");

    let mut state = match record {
        Some(ref rec) => {
            let parsed: GcState =
                serde_json::from_value(rec.value.clone()).unwrap_or_else(|_| GcState {
                    phase: Phase::Done,
                    completed_at: Some(0),
                    ..Default::default()
                });
            if matches!(parsed.phase, Phase::Done) {
                let done_at = parsed.completed_at.unwrap_or(0);
                let interval = if parsed.last_error.is_some() {
                    GC_ERROR_RETRY_S
                } else {
                    GC_INTERVAL_S
                };
                if now.saturating_sub(done_at) < interval {
                    return Ok(None);
                }
                let Some(wm_rec) = runtime.admin_get(WATERMARK_KEY)? else {
                    return Ok(None);
                };
                if wm_rec.value["catalog"].is_null() {
                    return Ok(None);
                }
                seed_state(&wm_rec.value, &catalog_prefix, &source_prefix, now)?
            } else {
                parsed
            }
        }
        None => {
            let Some(wm_rec) = runtime.admin_get(WATERMARK_KEY)? else {
                return Ok(None);
            };
            if wm_rec.value["catalog"].is_null() {
                return Ok(None);
            }
            seed_state(&wm_rec.value, &catalog_prefix, &source_prefix, now)?
        }
    };

    let mut report = GcReport::default();
    match state.phase {
        Phase::Mark => {
            let mark_res: Result<bool, String> = (|| {
                let mut fetched = false;
                while room(2) && (!fetched || store.vcpu_ms() < GC_VCPU_STOP_MS) {
                    if let Some(key) = state.manifest_queue.pop() {
                        if state.visited.contains(&key) {
                            continue;
                        }
                        let val =
                            match read_json_required(store, &key, catalog::INGEST_MANIFEST_LIMIT) {
                                Ok(val) => val,
                                Err(err) if is_transient_fos_error(&err) => {
                                    state.manifest_queue.push(key);
                                    return Ok(false);
                                }
                                Err(err) => return Err(err),
                            };
                        state.visited.insert(key);
                        fetched = true;
                        let rs = &val["request_watermark"]["raw_sources"];
                        if !rs.is_null() {
                            queue_source_keys(&mut state, rs, &source_prefix)?;
                        }
                    } else if let Some(key) = state.day_queue.pop() {
                        if state.visited.contains(&key) {
                            continue;
                        }
                        let val = match read_json_required(store, &key, catalog::MANIFEST_LIMIT) {
                            Ok(val) => val,
                            Err(err) if is_transient_fos_error(&err) => {
                                state.day_queue.push(key);
                                return Ok(false);
                            }
                            Err(err) => return Err(err),
                        };
                        state.visited.insert(key.clone());
                        fetched = true;
                        let day: Day = serde_json::from_value(val)
                            .map_err(|_| format!("catalog_gc_day_invalid:{key}"))?;
                        for r in day.hours.values() {
                            if r.key.starts_with(&catalog_prefix)
                                && add_keep(&mut state, &r.key)?
                                && !state.visited.contains(&r.key)
                            {
                                state.block_queue.push(r.key.clone());
                            }
                        }
                    } else if let Some(key) = state.bundle_queue.pop() {
                        if state.visited.contains(&key) {
                            continue;
                        }
                        let val =
                            match read_json_required(store, &key, catalog::bundles::COVERAGE_LIMIT)
                            {
                                Ok(val) => val,
                                Err(err) if is_transient_fos_error(&err) => {
                                    state.bundle_queue.push(key);
                                    return Ok(false);
                                }
                                Err(err) => return Err(err),
                            };
                        state.visited.insert(key.clone());
                        fetched = true;
                        let coverage: catalog::bundles::Coverage = serde_json::from_value(val)
                            .map_err(|_| format!("catalog_gc_bundle_invalid:{key}"))?;
                        for r in coverage.hours.values() {
                            if r.key.starts_with(&catalog_prefix)
                                && add_keep(&mut state, &r.key)?
                                && !state.visited.contains(&r.key)
                            {
                                state.block_queue.push(r.key.clone());
                            }
                        }
                    } else if let Some(key) = state.block_queue.pop() {
                        if state.visited.contains(&key) {
                            continue;
                        }
                        // Pre-fix in-flight KV state queued bundle Coverage keys in block_queue.
                        let val =
                            match read_json_required(store, &key, catalog::bundles::COVERAGE_LIMIT)
                            {
                                Ok(val) => val,
                                Err(err) if is_transient_fos_error(&err) => {
                                    state.block_queue.push(key);
                                    return Ok(false);
                                }
                                Err(err) => return Err(err),
                            };
                        state.visited.insert(key.clone());
                        fetched = true;
                        if let Ok(block) = serde_json::from_value::<Block>(val.clone()) {
                            if let Some(prev) = block.previous {
                                if prev.key.starts_with(&catalog_prefix)
                                    && add_keep(&mut state, &prev.key)?
                                    && !state.visited.contains(&prev.key)
                                {
                                    state.block_queue.push(prev.key);
                                }
                            }
                        } else if let Ok(coverage) =
                            serde_json::from_value::<catalog::bundles::Coverage>(val)
                        {
                            for r in coverage.hours.values() {
                                if r.key.starts_with(&catalog_prefix)
                                    && add_keep(&mut state, &r.key)?
                                    && !state.visited.contains(&r.key)
                                {
                                    state.block_queue.push(r.key.clone());
                                }
                            }
                        } else {
                            return Err(format!("catalog_gc_block_invalid:{key}"));
                        }
                    } else if let Some(key) = state.source_queue.pop() {
                        if state.visited.contains(&key) {
                            continue;
                        }
                        let val = match read_json_required(store, &key, super::source_index::LIMIT)
                        {
                            Ok(val) => val,
                            Err(err) if is_transient_fos_error(&err) => {
                                state.source_queue.push(key);
                                return Ok(false);
                            }
                            Err(err) => return Err(err),
                        };
                        state.visited.insert(key);
                        fetched = true;
                        queue_source_keys(&mut state, &val, &source_prefix)?;
                    } else {
                        return Ok(true);
                    }
                }
                Ok(false)
            })();

            match mark_res {
                Err(reason) => {
                    report.phase = "aborted".into();
                    report.error = Some(reason.clone());
                    let aborted = abort_state(state, reason, runtime.now());
                    save_state(runtime, expected_gen.as_deref(), &aborted)?;
                    Ok(Some(report))
                }
                Ok(false) => {
                    report.phase = "mark".into();
                    report.more_pending = true;
                    save_state(runtime, expected_gen.as_deref(), &state)?;
                    Ok(Some(report))
                }
                Ok(true) => {
                    if !room(3) {
                        report.phase = "mark".into();
                        report.more_pending = true;
                        save_state(runtime, expected_gen.as_deref(), &state)?;
                        return Ok(Some(report));
                    }
                    // Write keep list outside `cursor-*` so 1-day cursor retention cannot delete
                    // an active cycle's keep list; our own sweep skips `keep_key` and reclaims
                    // stale `gc-keep-*` leftovers after `GC_KEEP_MAX_AGE_S`.
                    let mut body = Vec::new();
                    for k in &state.keep {
                        body.extend_from_slice(k.as_bytes());
                        body.push(b'\n');
                    }
                    if body.len() > GC_KEEP_MAX_BYTES {
                        let reason = "catalog_gc_keep_bytes_limit".to_owned();
                        report.phase = "aborted".into();
                        report.error = Some(reason.clone());
                        let aborted = abort_state(state, reason, runtime.now());
                        save_state(runtime, expected_gen.as_deref(), &aborted)?;
                        return Ok(Some(report));
                    }
                    let keep_key = format!("{catalog_prefix}gc-keep-{}.txt", state.started_at);
                    store.put_verified(&keep_key, body)?;
                    state.keep.clear();
                    state.visited.clear();
                    state.keep_key = Some(keep_key);
                    state.phase = Phase::Sweep;
                    state.prefix_idx = 0;
                    state.cursor = None;
                    report.phase = "sweep".into();
                    report.more_pending = true;
                    save_state(runtime, expected_gen.as_deref(), &state)?;
                    Ok(Some(report))
                }
            }
        }
        Phase::Sweep => {
            report.phase = "sweep".into();
            let Some(keep_key) = state.keep_key.clone() else {
                let aborted = abort_state(state, "catalog_gc_missing_keep_key".into(), now);
                save_state(runtime, expected_gen.as_deref(), &aborted)?;
                report.phase = "aborted".into();
                report.error = aborted.last_error;
                return Ok(Some(report));
            };
            let Some(keep_bytes) = store.get_direct(&keep_key, GC_KEEP_MAX_BYTES)? else {
                let aborted = abort_state(state, "catalog_gc_keep_lost".into(), now);
                save_state(runtime, expected_gen.as_deref(), &aborted)?;
                report.phase = "aborted".into();
                report.error = aborted.last_error;
                return Ok(Some(report));
            };
            let keep_set: BTreeSet<String> = match std::str::from_utf8(&keep_bytes) {
                Ok(text) => text
                    .lines()
                    .filter(|l| !l.is_empty())
                    .map(str::to_owned)
                    .collect(),
                Err(_) => {
                    if room(2) {
                        let _ = store.delete(&keep_key);
                    }
                    let aborted = abort_state(state, "catalog_gc_keep_invalid".into(), now);
                    save_state(runtime, expected_gen.as_deref(), &aborted)?;
                    report.phase = "aborted".into();
                    report.error = aborted.last_error;
                    return Ok(Some(report));
                }
            };
            let keep_cutoff = state.started_at.saturating_sub(GC_KEEP_MAX_AGE_S) as i64;

            let mut done = false;
            loop {
                if !state.pending.is_empty() {
                    if !room(2) {
                        break;
                    }
                    if let Some(usage) = runtime.usage_agg() {
                        usage.note_sizes(
                            state
                                .pending
                                .iter()
                                .map(String::as_str)
                                .zip(state.pending_sizes.iter().copied()),
                        );
                    }
                    let outcome = delete_keys_with_budget(
                        store,
                        &state.pending,
                        settings,
                        &mut report.logs,
                        || room(2),
                    )?;
                    report.deleted += outcome.deleted.len() as u64;
                    report.failed += outcome.failed.len() as u64;
                    state.deleted += outcome.deleted.len() as u64;
                    let deleted_set: BTreeSet<&str> =
                        outcome.deleted.iter().map(String::as_str).collect();
                    let mut kept_pending = Vec::new();
                    let mut kept_sizes = Vec::new();
                    for (k, sz) in state
                        .pending
                        .iter()
                        .zip(state.pending_sizes.iter().copied())
                    {
                        if deleted_set.contains(k.as_str()) {
                            report.bytes += sz;
                            state.bytes += sz;
                        } else {
                            kept_pending.push(k.clone());
                            kept_sizes.push(sz);
                        }
                    }
                    state.pending = kept_pending;
                    state.pending_sizes = kept_sizes;
                    if !state.pending.is_empty() {
                        break;
                    }
                }
                if state.prefix_idx >= SWEEP_PREFIXES.len() {
                    done = true;
                    break;
                }
                if !room(2) || (report.deleted > 0 && store.vcpu_ms() >= GC_VCPU_STOP_MS) {
                    break;
                }
                let prefix = format!("{scope_prefix}{}", SWEEP_PREFIXES[state.prefix_idx]);
                let page = store.list(&prefix, state.cursor.as_deref(), None, 1000, None)?;
                let mut dead = Vec::new();
                let mut dead_sizes = Vec::new();
                for obj in &page.objects {
                    if obj.key == keep_key
                        || is_ephemeral_cursor(&obj.key, &catalog_prefix)
                        || keep_set.contains(&obj.key)
                    {
                        continue;
                    }
                    let obj_cutoff = if is_gc_keep(&obj.key, &catalog_prefix) {
                        keep_cutoff
                    } else {
                        state.cutoff
                    };
                    if let Some(at) = mtime(obj) {
                        if (at as i64) <= obj_cutoff {
                            dead.push(obj.key.clone());
                            dead_sizes.push(obj.size);
                        }
                    }
                }
                if page.next_token.is_none() {
                    state.prefix_idx += 1;
                    state.cursor = None;
                } else {
                    state.cursor = page.objects.last().map(|o| o.key.clone());
                }
                if !dead.is_empty() {
                    state.pending = dead;
                    state.pending_sizes = dead_sizes;
                }
            }

            if done {
                if room(2) {
                    let _ = store.delete(&keep_key);
                }
                state.phase = Phase::Done;
                state.completed_at = Some(runtime.now());
                state.keep_key = None;
                state.last_error = None;
                report.phase = "done".into();
                report.more_pending = false;
            } else {
                report.more_pending = true;
            }
            save_state(runtime, expected_gen.as_deref(), &state)?;
            Ok(Some(report))
        }
        Phase::Done => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        admin::{FosRequest, FosResponse, Record},
        ingest::worker::worker_service,
        setup::SetupStores,
        shell::Runtime,
        telemetry::usage::UsageAgg,
    };
    use serde_json::json;
    use std::{cell::RefCell, collections::BTreeMap, time::Instant};

    type ObjectEntry = (Vec<u8>, Option<String>);

    struct GcRt {
        now: u64,
        objects: RefCell<BTreeMap<String, ObjectEntry>>,
        kv: RefCell<BTreeMap<String, Record>>,
        deleted: RefCell<Vec<String>>,
        usage: UsageAgg,
    }

    impl GcRt {
        fn put_json(&self, key: &str, value: Value, lm: &str) {
            self.objects.borrow_mut().insert(
                key.to_owned(),
                (value.to_string().into_bytes(), Some(lm.to_owned())),
            );
        }
        fn run_until_done(&self, store: &Store<'_, Self>) -> (u64, u64, Option<String>) {
            let settings = OperationalLogSettings::default();
            let mut deleted = 0;
            let mut bytes = 0;
            for _ in 0..20 {
                let Some(report) = step(store, &settings, 0).unwrap() else {
                    break;
                };
                deleted += report.deleted;
                bytes += report.bytes;
                if let Some(err) = report.error {
                    return (deleted, bytes, Some(err));
                }
                if !report.more_pending {
                    break;
                }
            }
            (deleted, bytes, None)
        }
    }

    impl SetupStores for GcRt {
        fn config_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn secret_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(true)
        }
    }

    impl Runtime for GcRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([1; 32])
        }
        fn now(&self) -> u64 {
            self.now
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_remaining_calls(&self) -> u32 {
            32
        }
        fn usage_agg(&self) -> Option<&UsageAgg> {
            Some(&self.usage)
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            Ok(self.kv.borrow().get(key).cloned())
        }
        fn admin_cas(
            &self,
            key: &str,
            expected: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            let mut kv = self.kv.borrow_mut();
            if kv.get(key).map(|r| r.generation.as_str()) != expected {
                return Ok(false);
            }
            let next = kv
                .get(key)
                .and_then(|r| r.generation.parse::<u64>().ok())
                .unwrap_or(0)
                + 1;
            kv.insert(
                key.to_owned(),
                Record {
                    generation: next.to_string(),
                    value: value.clone(),
                },
            );
            Ok(true)
        }
        fn admin_fos_etag(
            &self,
            req: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&req.body)));
            let resp = self.admin_fos(req)?;
            Ok((resp, Some(etag)))
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            let resp = |status: u16, body: Vec<u8>| {
                Ok(FosResponse {
                    status,
                    body,
                    retry_after: None,
                    cdn_cache: None,
                })
            };
            match req.method {
                "GET" if req.key.is_empty() => {
                    let mut prefix = String::new();
                    let mut start_after = String::new();
                    for (k, v) in url::form_urlencoded::parse(req.query.as_bytes()) {
                        if k == "prefix" {
                            prefix = v.into_owned();
                        } else if k == "start-after" {
                            start_after = v.into_owned();
                        }
                    }
                    let mut xml =
                        String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                    for (key, (body, lm)) in self.objects.borrow().iter() {
                        if !key.starts_with(&prefix)
                            || (!start_after.is_empty() && key.as_str() <= start_after.as_str())
                        {
                            continue;
                        }
                        let lm_tag = lm
                            .as_deref()
                            .map(|t| format!("<LastModified>{t}</LastModified>"))
                            .unwrap_or_default();
                        xml.push_str(&format!(
                            "<Contents><Key>{key}</Key><Size>{}</Size>{lm_tag}</Contents>",
                            body.len()
                        ));
                    }
                    xml.push_str("</ListBucketResult>");
                    resp(200, xml.into_bytes())
                }
                "GET" => match self.objects.borrow().get(req.key) {
                    Some((body, _)) => resp(200, body.clone()),
                    None => resp(404, Vec::new()),
                },
                "PUT" => {
                    let now_lm = super::super::rfc3339(self.now as i64);
                    self.objects
                        .borrow_mut()
                        .insert(req.key.to_owned(), (req.body.to_vec(), Some(now_lm)));
                    resp(200, Vec::new())
                }
                "HEAD" => match self.objects.borrow().get(req.key) {
                    Some(_) => resp(200, Vec::new()),
                    None => resp(404, Vec::new()),
                },
                "DELETE" => {
                    self.objects.borrow_mut().remove(req.key);
                    self.deleted.borrow_mut().push(req.key.to_owned());
                    resp(204, Vec::new())
                }
                "POST" if req.query.contains("delete") => {
                    let body = String::from_utf8_lossy(&req.body);
                    let mut xml = String::from("<DeleteResult>");
                    for chunk in body.split("<Key>").skip(1) {
                        if let Some((k, _)) = chunk.split_once("</Key>") {
                            self.objects.borrow_mut().remove(k);
                            self.deleted.borrow_mut().push(k.to_owned());
                            xml.push_str(&format!("<Deleted><Key>{k}</Key></Deleted>"));
                        }
                    }
                    xml.push_str("</DeleteResult>");
                    resp(200, xml.into_bytes())
                }
                _ => resp(405, Vec::new()),
            }
        }
    }

    fn base_block(hour: i64, previous: Option<&str>) -> Value {
        json!({
            "version": 2,
            "service_id": "svc",
            "generation": 1,
            "hour": hour,
            "previous": previous.map(|k| json!({"key": k, "generation": 1})),
            "files": [],
            "summaries": [],
            "replaces": [],
            "committed_at": {}
        })
    }

    #[test]
    fn mark_and_sweep_deletes_only_old_unreachable_catalog_and_source_nodes() {
        let now = 1_800_000_000u64;
        let old = super::super::rfc3339((now - 5 * 86_400) as i64);
        let stale_keep = super::super::rfc3339((now - 8 * 86_400) as i64);
        let recent = super::super::rfc3339((now - 3600) as i64);
        let rt = GcRt {
            now,
            objects: RefCell::new(BTreeMap::new()),
            kv: RefCell::new(BTreeMap::new()),
            deleted: RefCell::new(Vec::new()),
            usage: UsageAgg::default(),
        };
        let live_manifest = "processed/_catalog/manifest-live.json";
        let recent_manifest = "processed/_catalog/manifest-recent.json";
        let dead_manifest = "processed/_catalog/manifest-dead.json";
        let live_day = "processed/_catalog/day-live.json";
        let live_blk_head = "processed/_catalog/blk-head.json";
        let live_blk_prev = "processed/_catalog/blk-prev.json";
        let day_bundle = "processed/_catalog/bundle-day.json";
        let bundle_blk = "processed/_catalog/blk-from-bundle.json";
        let dead_blk = "processed/_catalog/blk-dead.json";
        let recent_dead = "processed/_catalog/blk-within-grace.json";
        let cursor = "processed/_catalog/cursor-leave-alone.json";
        let young_keep = "processed/_catalog/gc-keep-1799568000.txt";
        let old_keep = "processed/_catalog/gc-keep-1799308800.txt";
        let src_day = "processed/_sources/day-live.json";
        let src_leaf = "processed/_sources/leaf-live.json";
        let src_manifest = "processed/_sources/leaf-manifest.json";
        let src_dead = "processed/_sources/leaf-dead.json";

        rt.put_json(
            live_manifest,
            json!({
                "version": 2,
                "previous": dead_manifest,
                "request_watermark": { "raw_sources": { "0": src_manifest } }
            }),
            &old,
        );
        rt.put_json(recent_manifest, json!({"version": 2}), &old);
        rt.put_json(dead_manifest, json!({"version": 2}), &old);
        rt.put_json(
            live_day,
            json!({
                "version": 2,
                "hours": { "3600": { "key": live_blk_head, "generation": 1 } }
            }),
            &old,
        );
        rt.put_json(live_blk_head, base_block(3600, Some(live_blk_prev)), &old);
        rt.put_json(live_blk_prev, base_block(3600, None), &old);
        rt.put_json(
            day_bundle,
            json!({
                "file": {
                    "key": "processed/summary_bundle/year=2026/month=12/day=20/day_bundle=1-2.parquet",
                    "rows": 10,
                    "bytes": 100
                },
                "start": 0,
                "end": 86400,
                "windows": [],
                "hours": { "7200": { "key": bundle_blk, "generation": 1 } },
                "built_generation": 10
            }),
            &old,
        );
        rt.put_json(bundle_blk, base_block(7200, None), &old);
        rt.put_json(dead_blk, base_block(7200, None), &old);
        rt.put_json(recent_dead, base_block(7200, None), &recent);
        rt.put_json(cursor, json!({"c": 1}), &old);
        rt.put_json(young_keep, json!({"k": 1}), &old);
        rt.put_json(old_keep, json!({"k": 2}), &stale_keep);
        rt.put_json(src_day, json!({"0": src_leaf}), &old);
        rt.put_json(
            src_leaf,
            json!({"through": "raw/request/a", "keys": []}),
            &old,
        );
        rt.put_json(
            src_manifest,
            json!({"through": "raw/request/b", "keys": []}),
            &old,
        );
        rt.put_json(
            src_dead,
            json!({"through": "raw/request/c", "keys": []}),
            &old,
        );

        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "catalog": {
                        "version": 2,
                        "generation": 10,
                        "manifest": live_manifest,
                        "recent": [
                            { "cursor": "1", "generation": 9, "committed_at": null, "manifest": recent_manifest },
                            { "cursor": "2", "generation": 10, "committed_at": null, "manifest": live_manifest }
                        ],
                        "days": { "0": live_day },
                        "day_bundles": { "0": { "key": day_bundle, "generation": 10 } }
                    },
                    "raw_sources": { "0": src_day }
                }),
            },
        );
        let svc = worker_service("svc", "us-east-1", "logs", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let (deleted, bytes, err) = rt.run_until_done(&store);
        assert_eq!(err, None);
        assert_eq!(deleted, 4);
        assert!(bytes > 0);
        let summary = status_summary(&rt.kv.borrow()[GC_KEY].value);
        assert_eq!(summary["phase"], "done");
        assert_eq!(summary["deleted"], 4);
        assert_eq!(summary["bytes"], bytes);
        assert_eq!(summary["visited_count"], 0);
        assert_eq!(summary["keep_count"], 0);
        assert_eq!(summary["queue_len"], 0);
        assert!(summary.get("keep").is_none());
        assert!(summary.get("visited").is_none());
        // Mark-phase counters reflect live queue and visited counts without exposing raw keys.
        let mark_summary = status_summary(&json!({
            "phase": "mark",
            "visited": ["a", "b"],
            "keep": ["a", "b", "c"],
            "day_queue": ["d"],
            "block_queue": ["e", "f"],
        }));
        assert_eq!(mark_summary["visited_count"], 2);
        assert_eq!(mark_summary["keep_count"], 3);
        assert_eq!(mark_summary["queue_len"], 3);
        assert!(mark_summary.get("keep").is_none());
        let active_keep = format!("processed/_catalog/gc-keep-{now}.txt");
        let mut gone: Vec<String> = rt
            .deleted
            .borrow()
            .iter()
            .filter(|k| k.as_str() != active_keep)
            .cloned()
            .collect();
        gone.sort();
        assert_eq!(gone, vec![dead_blk, old_keep, dead_manifest, src_dead]);
        for kept in [
            live_manifest,
            recent_manifest,
            live_day,
            live_blk_head,
            live_blk_prev,
            day_bundle,
            bundle_blk,
            recent_dead,
            cursor,
            young_keep,
            src_day,
            src_leaf,
            src_manifest,
        ] {
            assert!(
                rt.objects.borrow().contains_key(kept),
                "expected {kept} kept"
            );
        }
        assert!(
            !rt.objects.borrow().contains_key(&active_keep),
            "expected finished active keep list deleted"
        );
    }

    #[test]
    fn transient_error_check_distinguishes_retryable_from_fatal() {
        assert!(is_transient_fos_error("backend_deadline"));
        assert!(is_transient_fos_error("backend_send_failed"));
        assert!(is_transient_fos_error("fos_get_http_503"));
        assert!(is_transient_fos_error("fos_get_http_429"));
        assert!(!is_transient_fos_error("catalog_gc_missing:x"));
        assert!(!is_transient_fos_error("catalog_gc_block_invalid:x"));
        assert!(!is_transient_fos_error("catalog_gc_keep_limit"));
    }

    #[test]
    fn mark_failure_aborts_without_deleting_anything() {
        let now = 1_800_000_000u64;
        let old = super::super::rfc3339((now - 5 * 86_400) as i64);
        let rt = GcRt {
            now,
            objects: RefCell::new(BTreeMap::new()),
            kv: RefCell::new(BTreeMap::new()),
            deleted: RefCell::new(Vec::new()),
            usage: UsageAgg::default(),
        };
        let dead = "processed/_catalog/blk-dead.json";
        rt.put_json(dead, base_block(7200, None), &old);
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "catalog": {
                        "version": 2,
                        "generation": 1,
                        "manifest": null,
                        "recent": [{ "cursor": "1", "generation": 1, "committed_at": null }],
                        "days": { "0": "processed/_catalog/day-missing.json" }
                    }
                }),
            },
        );
        let svc = worker_service("svc", "us-east-1", "logs", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let (deleted, _, err) = rt.run_until_done(&store);
        assert_eq!(deleted, 0);
        assert!(err
            .as_deref()
            .is_some_and(|e| e.contains("catalog_gc_missing")));
        assert!(rt.objects.borrow().contains_key(dead));
    }
}
