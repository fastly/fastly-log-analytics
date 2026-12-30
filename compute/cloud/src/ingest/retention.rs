//! Deletion of raw objects after conversion and of expired Parquet datasets.
//!
//! `raw_delete` consumes only `ingest:deleteq:*` records written by the converter, so an object
//! is removed only after it was converted. A queue record is dropped once its keys are confirmed
//! deleted; keys that failed stay queued for the next tick. Failed and quarantined objects a
//! queue record carries as `held` move to an `ingest:quarantine:<plan id>` record instead; they
//! are deleted only by an admin purge.

use super::{
    compaction::mtime,
    hour_dir, scope,
    storage::{DeleteResult, Store},
    DELETEQ_PREFIX, QUARANTINE_PREFIX,
};
use crate::{
    admin::{transport, ApiRequest},
    http,
    shell::Runtime,
    telemetry::{self, write_log, LogBuffer, LogKind, OperationalLogSettings, WritableLogKind},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
};

const QUEUES_PER_TICK: u32 = 20;
const DELETEQ_LIST_PAGE: u32 = 1000;
pub const WORKER_KEYS: usize = 28;
const DAY_S: i64 = 86_400;
pub const SWEEP_INTERVAL_S: u64 = 6 * 3600;
pub const VCPU_STOP_MS: u64 = 700;
/// Backend calls kept in reserve by `admin::logs::sweep_stage` so each Compute execution
/// stays well below Compute's 32-call limit (stopping sweep work at <= 20 calls, leaving
/// 12 calls for the stage tail; `last_sweep` folds into `retention:state`).
pub const STAGE_CALL_RESERVE: u32 = 12;
/// Single KV document holding `done_days`, per-dataset sweep cursors, `last_sweep`, and `purge_pending`.
pub const STATE_KEY: &str = "retention:state";

/// Deletes with `DeleteObjects`; if the endpoint itself fails and the fallback is enabled, keys go
/// to up to `retention_fanout` worker calls of at most `WORKER_KEYS` each. Keys left over are
/// reported as failed so the caller requeues them.
pub fn delete_keys<R: Runtime>(
    store: &Store<'_, R>,
    keys: &[String],
    settings: &OperationalLogSettings,
    logs: &mut Vec<Value>,
) -> Result<DeleteResult, String> {
    delete_keys_with_budget(store, keys, settings, logs, || {
        store.within_wall() && store.runtime.admin_remaining_calls() > 0
    })
}

pub(crate) fn delete_keys_with_budget<R: Runtime>(
    store: &Store<'_, R>,
    keys: &[String],
    settings: &OperationalLogSettings,
    logs: &mut Vec<Value>,
    can_delete: impl Fn() -> bool,
) -> Result<DeleteResult, String> {
    match store.delete_objects(keys) {
        Ok(result) => Ok(result),
        Err(error) if settings.worker_delete_fallback => {
            logs.push(json!({"event": "retention.delete_objects_failed", "error": error}));
            if crate::admin::clock_forbidden(store.runtime) {
                let mut result = DeleteResult::default();
                for (i, key) in keys.iter().enumerate() {
                    if i >= WORKER_KEYS || !can_delete() {
                        result.failed.extend_from_slice(&keys[i..]);
                        break;
                    }
                    if safe_key(key, &scope(store.service)) && store.delete(key).is_ok() {
                        result.deleted.push(key.clone());
                    } else {
                        result.failed.push(key.clone());
                    }
                }
                return Ok(result);
            }
            fan_out(store, keys, settings, logs)
        }
        Err(error) => Err(error),
    }
}

fn fan_out<R: Runtime>(
    store: &Store<'_, R>,
    keys: &[String],
    settings: &OperationalLogSettings,
    logs: &mut Vec<Value>,
) -> Result<DeleteResult, String> {
    let mut result = DeleteResult::default();
    let calls = settings.retention_fanout.max(1) as usize;
    for (index, chunk) in keys.chunks(WORKER_KEYS).enumerate() {
        if index >= calls {
            result
                .failed
                .extend(keys[index * WORKER_KEYS..].iter().cloned());
            break;
        }
        let body = json!({
            "service_id": store.service.service_id, "region": store.service.fos_region,
            "bucket": store.service.fos_bucket, "prefix": scope(store.service), "keys": chunk,
        });
        let reply = match store.runtime.worker_delete(&body) {
            Ok(reply) => reply,
            Err(error) => {
                if index == 0 {
                    return Err(error);
                }
                result
                    .failed
                    .extend(keys[index * WORKER_KEYS..].iter().cloned());
                break;
            }
        };
        let names = |field: &str| -> BTreeSet<String> {
            reply[field]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        };
        let deleted = names("deleted");
        for key in chunk {
            if deleted.contains(key) {
                result.deleted.push(key.clone());
            } else {
                result.failed.push(key.clone());
            }
        }
        if let Some(entries) = reply["logs"].as_array() {
            logs.extend(entries.iter().take(4).cloned());
        }
    }
    if let Some(usage) = store.runtime.usage_agg() {
        // The worker writes no usage rows, so its billed DELETEs are counted here.
        for key in &result.deleted {
            usage.record_fos("DELETE", key, "", Some(204), 0, 0, 0);
        }
    }
    Ok(result)
}

pub(crate) fn safe_scope(prefix: &str) -> bool {
    prefix.is_empty()
        || (prefix.ends_with('/')
            && !prefix.starts_with('/')
            && !prefix.contains("//")
            && prefix.split('/').all(|part| part != ".." && part != "."))
}

pub(crate) fn safe_key(key: &str, prefix: &str) -> bool {
    key.len() <= 1024
        && key.starts_with(prefix)
        && (key[prefix.len()..].starts_with("processed/")
            || key[prefix.len()..].starts_with("raw/")
            || key[prefix.len()..].starts_with("meta/cron-runs/"))
        && !key.contains("//")
        && !key.chars().any(char::is_control)
        && key.split('/').all(|part| part != ".." && part != ".")
}

/// Worker side of the fan-out: deletes at most `WORKER_KEYS` keys of one service prefix.
/// It never writes operational logs; what happened goes back in the response.
pub fn handle_worker_delete<R: Runtime>(runtime: &R, request: &http::Request) -> http::Response {
    let deny = |status: u16, text: &'static str| http::Response::new(status, text).private();
    if !super::worker::authorized(runtime, request) {
        return deny(403, "Forbidden");
    }
    let Ok(body) = request.json::<Value>() else {
        return deny(400, "Invalid request");
    };
    let text = |field: &str| body[field].as_str().unwrap_or_default().to_owned();
    let (sid, region, bucket, prefix) = (
        text("service_id"),
        text("region"),
        text("bucket"),
        text("prefix"),
    );
    let keys: Vec<String> = body["keys"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|k| k.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let count = body["keys"].as_array().map_or(0, Vec::len);
    if keys.len() != count
        || count == 0
        || count > WORKER_KEYS
        || sid.is_empty()
        || !sid.chars().all(|c| c.is_ascii_alphanumeric())
        || !crate::catalog::is_valid_fos_region(region.as_str())
        || !crate::admin::valid_bucket(&bucket)
        || !safe_scope(&prefix)
        || !keys.iter().all(|key| safe_key(key, &prefix))
    {
        return deny(400, "Invalid request");
    }
    let Some((access, secret_key)) = super::worker::worker_service(&sid, &region, &bucket, &prefix)
        .ok()
        .and_then(|service| crate::admin::fos_credentials(runtime, &service))
    else {
        return deny(503, "Credentials unavailable");
    };
    let (mut deleted, mut failed) = (Vec::new(), Vec::new());
    let started = std::time::Instant::now();
    for key in keys {
        if runtime.admin_elapsed(started) >= super::storage::WALL_STOP {
            failed.push(key);
            continue;
        }
        let response = runtime.admin_fos(crate::admin::FosRequest::new(
            "DELETE",
            &region,
            &bucket,
            &key,
            &access,
            &secret_key,
        ));
        match response {
            Ok(r) if (200..300).contains(&r.status) || r.status == 404 => deleted.push(key),
            _ => failed.push(key),
        }
    }
    let logs = json!([{"event": "retention.worker_delete", "deleted": deleted.len(), "failed": failed.len()}]);
    http::Response::new(
        200,
        json!({"deleted": deleted, "failed": failed, "logs": logs}).to_string(),
    )
    .header("content-type", "application/json")
    .private()
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DeleteReport {
    pub queues: u64,
    /// Failed and quarantined objects moved from queue records to quarantine records.
    pub quarantined: u64,
    pub deleted: u64,
    pub failed: u64,
    pub bytes: u64,
    pub more_pending: bool,
    pub backend_calls: u32,
}

struct Queue {
    key: String,
    generation: String,
    run_id: String,
    stream: Option<String>,
    keys: Vec<String>,
    sizes: Vec<u64>,
    /// Intent manifests of the committed plan; deleted with its raw objects.
    inflight: Vec<String>,
    /// Stored sizes of `inflight`, 0 where unknown.
    inflight_sizes: Vec<u64>,
    /// Failed and quarantined objects, moved to a quarantine record and never deleted here.
    held: Vec<Value>,
    planned_at: u64,
}

fn decode_queue(key: String, generation: String, value: &Value) -> Result<Queue, String> {
    Ok(Queue {
        key,
        generation,
        run_id: value["run_id"].as_str().unwrap_or_default().to_owned(),
        stream: value["stream"].as_str().map(str::to_owned),
        keys: Deserialize::deserialize(&value["keys"]).map_err(|_| "deleteq_invalid")?,
        sizes: Deserialize::deserialize(&value["sizes"]).unwrap_or_default(),
        inflight: Deserialize::deserialize(&value["inflight_keys"]).unwrap_or_default(),
        inflight_sizes: Deserialize::deserialize(&value["inflight_sizes"]).unwrap_or_default(),
        held: Deserialize::deserialize(&value["held"]).unwrap_or_default(),
        planned_at: value["planned_at"]
            .as_u64()
            .unwrap_or_else(|| value["at"].as_u64().unwrap_or(0)),
    })
}

/// The plan of `stream` whose watermark commit has not landed yet, if any (2 calls).
fn uncommitted_plan<R: Runtime>(
    runtime: &R,
    stream: &str,
    committed: Option<&str>,
) -> Result<Option<String>, String> {
    let plan = runtime.admin_get(&super::plan_key(stream))?;
    Ok(plan
        .and_then(|r| super::plan_id_of(&r.value).map(str::to_owned))
        .filter(|run| Some(run.as_str()) != committed))
}

/// Deletes the converted raw objects named by queue records, keeping `reserve` backend calls free.
pub fn raw_delete<R: Runtime>(
    store: &Store<'_, R>,
    buffer: &LogBuffer,
    reserve: u32,
    settings: &OperationalLogSettings,
) -> Result<DeleteReport, String> {
    raw_delete_with_inline(store, buffer, reserve, settings, &[], true)
}

/// Deletes converted raw objects from in-memory `inline_queues` (committed earlier in the same
/// tick) and optionally sweeps KV `ingest:deleteq:` records when `check_kv` is true.
pub fn raw_delete_with_inline<R: Runtime>(
    store: &Store<'_, R>,
    buffer: &LogBuffer,
    reserve: u32,
    settings: &OperationalLogSettings,
    inline_queues: &[(String, Value)],
    check_kv: bool,
) -> Result<DeleteReport, String> {
    let mut report = DeleteReport::default();
    // With `delete_after` off the raw keys stay in FOS, but queue records and their inflight
    // manifests are still consumed so they do not pile up.
    let delete_raw = store.service.delete_after;
    let runtime = store.runtime;
    let started_with = runtime.admin_remaining_calls();
    let vcpu_start = runtime.vcpu_ms();
    let room = |need: u32| store.within_wall() && runtime.admin_remaining_calls() >= reserve + need;
    let kv_room =
        |need: u32| store.within_wall() && crate::shell::kv_ops_remaining(runtime) >= need;
    let mut queues = Vec::new();
    for (key, value) in inline_queues {
        queues.push(decode_queue(key.clone(), String::new(), value)?);
    }
    if check_kv {
        let mut cursor: Option<String> = None;
        let mut loaded = 0u32;
        let mut more = false;
        let mut committed = BTreeMap::<&str, Option<String>>::new();
        let mut uncommitted = BTreeMap::<&str, Option<String>>::new();
        loop {
            if !kv_room(5)
                || (cursor.is_some()
                    && !queues.is_empty()
                    && runtime.vcpu_ms().saturating_sub(vcpu_start) >= VCPU_STOP_MS)
            {
                more = true;
                break;
            }
            let page = runtime.kv_list(DELETEQ_PREFIX, cursor.as_deref(), DELETEQ_LIST_PAGE)?;
            let next = page.next_cursor;
            let mut stopped = false;
            for key in page.keys {
                if queues.iter().any(|q| q.key == key) {
                    continue;
                }
                if loaded >= QUEUES_PER_TICK
                    || !kv_room(3)
                    || (!queues.is_empty()
                        && runtime.vcpu_ms().saturating_sub(vcpu_start) >= VCPU_STOP_MS)
                {
                    stopped = true;
                    break;
                }
                let Some(record) = runtime.admin_get(&key)? else {
                    continue;
                };
                let stream = if record.value["stream"] == super::rum::STREAM {
                    super::rum::STREAM
                } else {
                    "request"
                };
                if !committed.contains_key(stream) {
                    let watermark = runtime.admin_get(&super::watermark_key(stream))?;
                    committed.insert(
                        stream,
                        watermark
                            .and_then(|record| record.value["run_id"].as_str().map(str::to_owned)),
                    );
                }
                let run = key.strip_prefix(DELETEQ_PREFIX);
                if committed[stream].as_deref() != run {
                    if !uncommitted.contains_key(stream) {
                        if !kv_room(2) {
                            stopped = true;
                            break;
                        }
                        uncommitted.insert(
                            stream,
                            uncommitted_plan(runtime, stream, committed[stream].as_deref())?,
                        );
                    }
                    if uncommitted[stream].as_deref() == run {
                        continue;
                    }
                }
                queues.push(decode_queue(key, record.generation, &record.value)?);
                loaded += 1;
            }
            if stopped {
                more = true;
                break;
            }
            let Some(next_cursor) = next else {
                break;
            };
            if loaded >= QUEUES_PER_TICK || cursor.as_deref() == Some(next_cursor.as_str()) {
                more = true;
                break;
            }
            cursor = Some(next_cursor);
        }
        report.more_pending = more;
    }
    let all: Vec<String> = queues
        .iter()
        .flat_map(|q| {
            q.keys
                .iter()
                .filter(|_| delete_raw)
                .chain(&q.inflight)
                .cloned()
        })
        .collect();
    if all.is_empty() && queues.is_empty() {
        report.backend_calls = started_with - runtime.admin_remaining_calls();
        return Ok(report);
    }
    if let Some(usage) = runtime.usage_agg() {
        usage.note_sizes(queues.iter().flat_map(|q| {
            let raw = q
                .keys
                .iter()
                .map(String::as_str)
                .zip(q.sizes.iter().copied());
            let inflight = q
                .inflight
                .iter()
                .map(String::as_str)
                .zip(q.inflight_sizes.iter().copied())
                .filter(|&(_, size)| size > 0);
            raw.chain(inflight)
        }));
    }
    let inline_retry_calls = queues
        .iter()
        .filter(|queue| queue.generation.is_empty())
        .count() as u32;
    let delete_calls = if inline_retry_calls == 0 {
        1
    } else {
        all.len().div_ceil(super::storage::DELETE_BATCH) as u32
    };
    let held_checkpoints = 2 * queues.iter().filter(|queue| !queue.held.is_empty()).count() as u32;
    let outcome = if all.is_empty() {
        Default::default()
    } else if !room(delete_calls) || !kv_room(inline_retry_calls + held_checkpoints) {
        report.more_pending = true;
        Default::default()
    } else {
        delete_keys_with_budget(store, &all, settings, &mut Vec::new(), || {
            room(1) && kv_room(inline_retry_calls + held_checkpoints)
        })?
    };
    let deleted: std::collections::BTreeSet<&String> = outcome.deleted.iter().collect();
    let now_ms = runtime.now() as i64 * 1000;
    for queue in &queues {
        let mut remaining = (Vec::new(), Vec::new());
        for (index, key) in queue.keys.iter().enumerate().filter(|_| delete_raw) {
            let size = queue.sizes.get(index).copied().unwrap_or(0);
            if deleted.contains(key) {
                report.deleted += 1;
                report.bytes += size;
                write_log(
                    runtime,
                    buffer,
                    WritableLogKind::IngestFiles,
                    json!({
                        "run_id": queue.run_id, "dataset": queue.stream.as_deref().unwrap_or("request"), "raw_key": key,
                        "raw_size": size, "status": "converted", "state_version": 2,
                        "raw_deleted": true, "raw_deleted_at": now_ms,
                    }),
                );
            } else {
                remaining.0.push(key.clone());
                remaining.1.push(size);
            }
        }
        let (inflight, inflight_sizes): (Vec<&String>, Vec<u64>) = queue
            .inflight
            .iter()
            .enumerate()
            .filter(|(_, key)| !deleted.contains(*key))
            .map(|(index, key)| (key, queue.inflight_sizes.get(index).copied().unwrap_or(0)))
            .unzip();
        let emptied = remaining.0.is_empty() && inflight.is_empty();
        let is_inline = queue.generation.is_empty();
        let raw_keys = if delete_raw { queue.keys.len() } else { 0 };
        let failed = (remaining.0.len() + inflight.len()) as u64;
        let unchanged = remaining.0.len() == raw_keys && inflight.len() == queue.inflight.len();
        if !is_inline && !emptied && unchanged && queue.held.is_empty() {
            report.failed += failed;
            continue;
        }
        let kv_need = if is_inline && emptied && queue.held.is_empty() {
            0
        } else if queue.held.is_empty() {
            1
        } else {
            2
        };
        if kv_need > 0 && !kv_room(kv_need) {
            report.more_pending = true;
            if is_inline {
                // Preserve the committed handoff even after the FOS work window closes.
                if crate::shell::kv_ops_remaining(runtime) == 0 {
                    return Err("kv_op_budget_exhausted".into());
                }
                let value = inline_queues
                    .iter()
                    .find(|(key, _)| key == &queue.key)
                    .map(|(_, value)| value)
                    .ok_or("deleteq_invalid")?;
                runtime.admin_cas(&queue.key, None, value)?;
                report.failed += failed;
            }
            continue;
        }
        if !queue.held.is_empty() {
            // Create-only: after a crash between this and the queue update the record is there.
            runtime.admin_cas(
                &format!("{QUARANTINE_PREFIX}{}", queue.run_id),
                None,
                &json!({
                    "run_id": queue.run_id, "objects": queue.held,
                    "first_seen": queue.planned_at, "at": runtime.now(),
                }),
            )?;
            report.quarantined += queue.held.len() as u64;
        }
        if emptied {
            if !is_inline {
                runtime.kv_delete(&queue.key)?;
            }
            report.queues += 1;
        } else {
            report.failed += failed;
            let mut value: Value = json!({
                "run_id": queue.run_id, "keys": remaining.0, "sizes": remaining.1,
                "inflight_keys": inflight, "inflight_sizes": inflight_sizes, "held": [],
                "planned_at": queue.planned_at, "at": runtime.now(),
            });
            if let Some(stream) = &queue.stream {
                value["stream"] = stream.clone().into();
            }
            if is_inline {
                report.more_pending = true;
                runtime.admin_cas(&queue.key, None, &value)?;
            } else {
                runtime.admin_cas(&queue.key, Some(&queue.generation), &value)?;
            }
        }
    }
    report.backend_calls = started_with - runtime.admin_remaining_calls();
    Ok(report)
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct SweepReport {
    pub datasets: Vec<Value>,
    pub deleted: u64,
    pub failed: u64,
    pub bytes: u64,
    pub more_pending: bool,
    pub backend_calls: u32,
    pub logs: Vec<Value>,
    pub deleted_keys: Vec<String>,
    /// Index of the first dataset left unfinished, so the next sweep can skip the finished ones.
    pub resume_from: usize,
}

#[derive(Serialize, Deserialize, Default, Clone)]
struct SweepState {
    generation: String,
    cutoff_ts: i64,
    cursor: Option<String>,
    pending: Vec<String>,
    /// Sizes of the leading `pending` keys, so a later execution can still record their bytes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending_sizes: Vec<u64>,
    done: bool,
    updated: u64,
}

impl SweepState {
    fn retain_pending(&mut self, keys: Vec<String>) {
        let sizes: BTreeMap<&str, u64> = self
            .pending
            .iter()
            .map(String::as_str)
            .zip(self.pending_sizes.iter().copied())
            .collect();
        self.pending_sizes = keys
            .iter()
            .map_while(|key| sizes.get(key.as_str()).copied())
            .collect();
        self.pending = keys;
    }
}

/// Completion marker stored under `retention:state.last_sweep` after a scheduled or manual sweep.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LastSweep {
    pub at: u64,
    pub complete: bool,
    #[serde(default)]
    pub next: usize,
}

#[derive(Serialize, Deserialize, Default, Clone)]
struct RetentionState {
    #[serde(default)]
    done_days: BTreeMap<String, String>,
    #[serde(default)]
    datasets: BTreeMap<String, SweepState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_sweep: Option<LastSweep>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    purge_pending: Option<u64>,
}

/// Reads `last_sweep` from a `retention:state` value, returning `None` if absent or invalid.
pub fn last_sweep_of(value: &Value) -> Option<LastSweep> {
    value
        .get("last_sweep")
        .filter(|v| !v.is_null())
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// The datasets a sweep covers: `(name, key prefix, retention days)`.
pub fn datasets(
    service: &crate::admin::Service,
    settings: &OperationalLogSettings,
) -> Vec<(String, String, u32)> {
    let scope = scope(service);
    let mut out = vec![
        (
            "request".to_owned(),
            format!("{scope}processed/request/"),
            service.log_retention_days,
        ),
        (
            "rum".to_owned(),
            format!("{scope}processed/rum/"),
            service.rum_retention_days,
        ),
    ];
    for kind in LogKind::ALL {
        let days = settings
            .retention_days_by_kind
            .get(kind.as_str())
            .copied()
            .unwrap_or_else(|| kind.default_retention_days());
        out.push((
            format!("ops:{}", kind.as_str()),
            format!("{scope}processed/ops/{}/", kind.as_str()),
            days,
        ));
    }
    // Last, so resume indexes persisted before summaries existed still name the same datasets.
    out.push((
        "summary:request".to_owned(),
        super::summary::summary_prefix(&scope, "request"),
        service.log_retention_days,
    ));
    out.push((
        "summary_bundle:request".to_owned(),
        super::bundle::bundle_prefix(&scope, "request"),
        service.log_retention_days,
    ));
    out.push((
        "summary_bundle:cmcd_summary".to_owned(),
        super::bundle::bundle_prefix(&scope, "cmcd_summary"),
        service.log_retention_days,
    ));
    out.push((
        "summary:cmcd_summary".to_owned(),
        super::cmcd_summary::cmcd_summary_prefix(&scope, "request"),
        service.log_retention_days,
    ));
    out.push((
        "summary_bundle:rum".to_owned(),
        super::bundle::bundle_prefix(&scope, "rum"),
        service.rum_retention_days,
    ));
    out.push((
        "bloom:request".to_owned(),
        format!("{scope}processed/bloom/request/"),
        service.log_retention_days,
    ));
    out.push((
        "bloom:rum".to_owned(),
        format!("{scope}processed/bloom/rum/"),
        service.rum_retention_days,
    ));
    let ledger_days = settings
        .retention_days_by_kind
        .get(LogKind::IngestFiles.as_str())
        .copied()
        .unwrap_or_else(|| LogKind::IngestFiles.default_retention_days());
    out.push((
        format!("ops:{}", crate::telemetry::billing_rollup::DATASET),
        format!(
            "{scope}processed/ops/{}/",
            crate::telemetry::billing_rollup::DATASET
        ),
        ledger_days,
    ));
    // Ephemeral catalog discovery cursors expire after `SNAPSHOT_SECONDS` (600 s); a 1-day
    // cutoff keeps a 144x margin while stopping unbounded `processed/_catalog/` growth.
    for (name, tag) in [
        ("catalog_cursor", "cursor-"),
        ("catalog_forks", "forks-"),
        ("catalog_delta", "delta-"),
    ] {
        out.push((
            name.to_owned(),
            format!("{scope}processed/_catalog/{tag}"),
            1,
        ));
    }
    // Appended so persisted resume indexes keep naming the same earlier datasets.
    out.push((
        "ngwaf_bots".to_owned(),
        format!("{scope}processed/ngwaf_bots/"),
        service.log_retention_days,
    ));
    let cron_days = settings
        .retention_days_by_kind
        .get(LogKind::CronRuns.as_str())
        .copied()
        .unwrap_or_else(|| LogKind::CronRuns.default_retention_days());
    out.push((
        "meta:cron_runs".to_owned(),
        format!("{scope}meta/cron-runs/"),
        cron_days,
    ));
    let fos_usage_days = settings
        .retention_days_by_kind
        .get(LogKind::FosUsage.as_str())
        .copied()
        .unwrap_or_else(|| LogKind::FosUsage.default_retention_days());
    out.push((
        format!("ops:{}", crate::telemetry::fos_billing_rollup::DATASET),
        format!(
            "{scope}processed/ops/{}/",
            crate::telemetry::fos_billing_rollup::DATASET
        ),
        fos_usage_days,
    ));
    out.push((
        "session_segments".to_owned(),
        super::session_segments::prefix(&scope),
        service.log_retention_days,
    ));
    out
}

fn is_catalog_cursor_dataset(name: &str) -> bool {
    matches!(name, "catalog_cursor" | "catalog_forks" | "catalog_delta")
}

fn iso_day_end(day: &str) -> Option<i64> {
    let bytes = day.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year: i32 = day[0..4].parse().ok()?;
    let month: u8 = day[5..7].parse().ok()?;
    let day_num: u8 = day[8..10].parse().ok()?;
    let date =
        time::Date::from_calendar_date(year, time::Month::try_from(month).ok()?, day_num).ok()?;
    Some(date.with_hms(0, 0, 0).ok()?.assume_utc().unix_timestamp() + DAY_S)
}

/// End of the folder a key lives in, or `None` if the key is not under a `year=/month=/day=`
/// (and optionally `hour=`), `day=YYYY-MM-DD.json`, or `dt=YYYY-MM-DD/<file>.json` layout.
/// Day-level `compact=`, `day_bundle=` and `partial=` files end with their day;
/// `hour_bundle=HH-` files end with their hour.
fn folder_end(key: &str, prefix: &str) -> Option<i64> {
    let relative = key.strip_prefix(prefix)?;
    if prefix.ends_with("processed/ngwaf_bots/") {
        return iso_day_end(relative.strip_prefix("day=")?.strip_suffix(".json")?);
    }
    if prefix.ends_with("meta/cron-runs/") {
        let (dir, file) = relative.split_once('/')?;
        if file.is_empty() || file.contains('/') || !file.ends_with(".json") {
            return None;
        }
        return iso_day_end(dir.strip_prefix("dt=")?);
    }
    let relative = if prefix.ends_with("processed/bloom/request/") {
        relative.strip_suffix(".bf")?
    } else if prefix.ends_with("processed/bloom/rum/") {
        let (table, rest) = relative.strip_suffix(".bf")?.split_once('/')?;
        if !matches!(table, "client_vitals" | "client_errors") {
            return None;
        }
        rest
    } else {
        relative
    };
    let relative = if prefix.ends_with("processed/rum/") {
        let (subfolder, rest) = relative.split_once('/')?;
        if !matches!(subfolder, "client_vitals" | "client_errors" | "summary") {
            return None;
        }
        rest
    } else {
        relative
    };
    let relative = if relative.starts_with("sha256=") {
        let (hash, rest) = relative.split_once('/')?;
        (hash.len() == 71 && hash[7..].bytes().all(|b| b.is_ascii_hexdigit())).then_some(rest)?
    } else {
        relative
    };
    let mut parts = relative.split('/');
    let mut field = |name: &str| -> Option<i64> {
        parts
            .next()?
            .strip_prefix(name)?
            .strip_prefix('=')?
            .parse()
            .ok()
    };
    let (year, month, day) = (field("year")?, field("month")?, field("day")?);
    let date = time::Date::from_calendar_date(
        i32::try_from(year).ok()?,
        time::Month::try_from(u8::try_from(month).ok()?).ok()?,
        u8::try_from(day).ok()?,
    )
    .ok()?;
    let start = date.with_hms(0, 0, 0).ok()?.assume_utc().unix_timestamp();
    let next = parts.next()?;
    if ["compact=", "day_bundle=", "partial="]
        .iter()
        .any(|p| next.starts_with(p))
    {
        return Some(start + DAY_S);
    }
    let hour: i64 = match next
        .strip_prefix("hour_bundle=")
        .or_else(|| next.strip_prefix("open_bundle="))
        .or_else(|| next.strip_prefix("sub_bundle="))
    {
        Some(name) => name.get(..2)?.parse().ok()?,
        None => next.strip_prefix("hour=")?.parse().ok()?,
    };
    (0..24)
        .contains(&hour)
        .then_some(start + hour * 3600 + 3600)
}

fn day_name(ts: i64) -> String {
    hour_dir(ts)[..hour_dir(ts).len() - "hour=00/".len()].to_owned()
}

fn state_value(state: &SweepState) -> Value {
    serde_json::to_value(state).unwrap_or(Value::Null)
}

/// Sweeps expired objects from every dataset, or only `only` when given.
pub fn retention_sweep<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
    reserve: u32,
    only: Option<&str>,
) -> Result<SweepReport, String> {
    retention_sweep_from(store, settings, reserve, only, 0)
}

/// Like `retention_sweep`, starting at dataset index `from` to resume an unfinished sweep.
pub fn retention_sweep_from<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
    reserve: u32,
    only: Option<&str>,
    from: usize,
) -> Result<SweepReport, String> {
    retention_sweep_from_state(store, settings, reserve, only, from, None, false)
}

/// Sweeps expired objects from dataset index `from`, reusing `preloaded` `STATE_KEY` state when
/// supplied and folding `last_sweep` into the same `STATE_KEY` CAS when `record_last_sweep` is set.
pub fn retention_sweep_from_state<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
    reserve: u32,
    only: Option<&str>,
    from: usize,
    preloaded: Option<Option<crate::admin::Record>>,
    record_last_sweep: bool,
) -> Result<SweepReport, String> {
    let runtime = store.runtime;
    let started_with = runtime.admin_remaining_calls();
    let mut report = SweepReport::default();
    let room = |need: u32| store.within_wall() && runtime.admin_remaining_calls() >= reserve + need;
    let mut first_unfinished = None;
    // Only retire expired catalog entries at the start of a sweep (or a targeted single-dataset
    // sweep). Resumed ticks (`from > 0`) already cleared `request` at index 0 after retirement
    // succeeded, so repeating `retire_reserving` on every resumed tick wastes KV/FOS calls.
    let catalog_grace = if from > 0 && only.is_none() {
        0
    } else if room(5) {
        super::catalog::retire_reserving(store, reserve)?
    } else {
        report.more_pending = true;
        runtime.now().saturating_add(1)
    };
    let state_record = match preloaded {
        Some(record) => record,
        None => {
            let state_need = if only.is_some() { 3 } else { 2 };
            if room(state_need) {
                runtime.admin_get(STATE_KEY)?
            } else {
                report.more_pending = true;
                report.resume_from = from;
                report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
                return Ok(report);
            }
        }
    };
    let mut doc: RetentionState = state_record
        .as_ref()
        .and_then(|r| serde_json::from_value(r.value.clone()).ok())
        .unwrap_or_default();
    let mut state_gen = state_record.as_ref().map(|r| r.generation.clone());
    let mut state_gen_lost = false;
    let mut state_gen_pre_mark: Option<String> = None;
    let mut marked_since: Option<u64> = doc.purge_pending;
    let mut purge_marked_this_run = false;
    let marked = Cell::new(doc.purge_pending.is_some());
    let mut state_dirty = false;
    for (index, (name, prefix, days)) in datasets(store.service, settings).into_iter().enumerate() {
        if index < from || only.is_some_and(|o| o != name) || days == 0 {
            continue;
        }
        if catalog_grace > runtime.now()
            && (prefix == super::processed_prefix(store.service)
                || name == "bloom:request"
                || prefix
                    == super::summary::summary_prefix(&super::scope(store.service), "request")
                || prefix == super::bundle::bundle_prefix(&super::scope(store.service), "request"))
        {
            report.more_pending = true;
            first_unfinished.get_or_insert(index);
            continue;
        }
        // Measured for the whole execution: a maintenance step may follow a Delete Data step.
        if report.deleted > 0 && runtime.vcpu_ms() >= VCPU_STOP_MS {
            report.more_pending = true;
            first_unfinished.get_or_insert(index);
            break;
        }
        // Keep room to persist dirty state (and re-read its generation if `mark_purge` lost it)
        // before starting another dataset.
        if state_dirty && !room(3 + u32::from(state_gen_lost)) {
            report.more_pending = true;
            first_unfinished.get_or_insert(index);
            break;
        }
        let now = runtime.now() as i64;
        let cutoff_ts = (now - days as i64 * DAY_S).div_euclid(3600) * 3600;
        let wanted = format!("{name}@{}", day_name(cutoff_ts));
        if only.is_none() && doc.done_days.get(&name).map(String::as_str) == Some(wanted.as_str()) {
            report.datasets.push(json!({
                "dataset": name, "retention_days": days, "complete": true,
                "deleted": 0, "failed": 0,
            }));
            continue;
        }
        let before = (report.deleted, report.failed);
        let stored_dataset = doc.datasets.get(&name).cloned();
        let mut mark_purge = || -> Result<(), String> {
            if doc.purge_pending.is_some() {
                return Ok(());
            }
            let since = runtime.now();
            let mut snapshot = doc.clone();
            snapshot.purge_pending = Some(since);
            let value =
                serde_json::to_value(&snapshot).map_err(|_| "state_encoding_failed".to_string())?;
            let pre_mark = state_gen.clone();
            let (committed, new_gen) =
                runtime.admin_cas_gen(STATE_KEY, state_gen.as_deref(), &value)?;
            if !committed {
                return Err("retention_state_conflict".into());
            }
            doc.purge_pending = Some(since);
            marked_since = Some(since);
            purge_marked_this_run = true;
            match new_gen {
                Some(gen_id) => state_gen = Some(gen_id),
                None => {
                    state_gen_pre_mark = pre_mark;
                    state_gen = None;
                    state_gen_lost = true;
                }
            }
            Ok(())
        };
        let cursor_dataset = is_catalog_cursor_dataset(&name);
        let (finished, save) = sweep_target(
            store,
            &Target {
                name: &name,
                prefix: &prefix,
                cutoff: None,
                days,
                purge: (!cursor_dataset).then_some(&marked),
            },
            stored_dataset.as_ref(),
            (!cursor_dataset).then_some(&mut mark_purge as &mut MarkPurgeFn<'_>),
            settings,
            &room,
            &mut report,
        )?;
        if let Some(next) = save {
            doc.datasets.insert(name.clone(), next);
            state_dirty = true;
        }
        if only.is_none()
            && finished
            && doc.done_days.get(&name).map(String::as_str) != Some(wanted.as_str())
        {
            doc.done_days.insert(name.clone(), wanted);
            state_dirty = true;
        }
        report.more_pending |= !finished;
        if !finished {
            first_unfinished.get_or_insert(index);
        }
        report.datasets.push(json!({
            "dataset": name, "retention_days": days, "complete": finished,
            "deleted": report.deleted - before.0, "failed": report.failed - before.1,
        }));
    }
    if doc.purge_pending.is_some() {
        if !room(3) {
            report.more_pending = true;
        } else {
            match purge_edge(store) {
                Ok(()) => {
                    doc.purge_pending = None;
                    state_dirty = true;
                }
                Err((error, retry)) => {
                    report
                        .logs
                        .push(json!({"event": "retention.purge_failed", "error": error}));
                    report.more_pending |= retry;
                }
            }
        }
    }
    report.resume_from = first_unfinished.unwrap_or(0);
    if state_dirty || record_last_sweep {
        let need = 1 + u32::from(state_gen_lost);
        let can_persist = if record_last_sweep {
            runtime.admin_remaining_calls() >= reserve.max(need)
        } else {
            room(need)
        };
        if !can_persist {
            report.more_pending = true;
        } else {
            if state_gen_lost {
                match runtime.admin_get(STATE_KEY)? {
                    None => {
                        report.more_pending = true;
                        report.backend_calls =
                            started_with.saturating_sub(runtime.admin_remaining_calls());
                        return Ok(report);
                    }
                    Some(current)
                        if state_gen_pre_mark.as_deref() == Some(current.generation.as_str()) =>
                    {
                        report.more_pending = true;
                        report.backend_calls =
                            started_with.saturating_sub(runtime.admin_remaining_calls());
                        return Ok(report);
                    }
                    Some(current)
                        if purge_marked_this_run
                            && (current.value.get("purge_pending").and_then(Value::as_u64)
                                != marked_since
                                || last_sweep_of(&current.value) != doc.last_sweep) =>
                    {
                        return Err("retention_state_conflict".into());
                    }
                    Some(current) => state_gen = Some(current.generation),
                }
            }
            if record_last_sweep {
                doc.last_sweep = Some(LastSweep {
                    at: runtime.now(),
                    complete: !report.more_pending,
                    next: report.resume_from,
                });
            }
            let value =
                serde_json::to_value(&doc).map_err(|_| "state_encoding_failed".to_string())?;
            if !runtime
                .admin_cas_gen(STATE_KEY, state_gen.as_deref(), &value)?
                .0
            {
                return Err("retention_state_conflict".into());
            }
        }
    }
    report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
    Ok(report)
}

/// Hard-purges every edge copy of this service's FOS objects from the front service, so nothing
/// deleted by retention is served afterwards. A missing front or token is an install fault, not
/// worth a retry every tick; the pending marker still makes the next scheduled sweep try again.
pub(crate) fn purge_edge<R: Runtime>(store: &Store<'_, R>) -> Result<(), (String, bool)> {
    let runtime = store.runtime;
    let fault = |error: String| (error, false);
    let front = runtime
        .config("front_service_id")
        .map_err(fault)?
        .filter(|id| !id.is_empty())
        .ok_or_else(|| fault("front_service_id_missing".into()))?;
    let token = runtime
        .secret(&store.service.fastly_token_ref)
        .map_err(fault)?
        .ok_or_else(|| fault("fastly_token_missing".into()))?;
    let path = format!(
        "/service/{}/purge/fla-fos-{}",
        transport::encode(&front),
        transport::encode(&store.service.service_id)
    );
    let response = runtime
        .admin_api(ApiRequest {
            method: "POST",
            path: &path,
            query: "",
            token: &token,
            body: None,
            timeout: transport::request_timeout(
                transport::FASTLY_API_TIMEOUT,
                runtime.admin_elapsed(store.started),
            ),
        })
        .map_err(|error| (error, true))?;
    if (200..300).contains(&response.status) {
        Ok(())
    } else {
        Err((format!("purge_status_{}", response.status), true))
    }
}

struct Target<'a> {
    name: &'a str,
    prefix: &'a str,
    /// Fixed cutoff for delete-history; `None` derives it from `days` and the clock.
    cutoff: Option<i64>,
    days: u32,
    /// Set once this sweep recorded `purge_pending` in `STATE_KEY` ahead of its first delete.
    purge: Option<&'a Cell<bool>>,
}

/// Deletes every hour folder of one operational kind that ended before `cutoff_ts`. The cutoff is
/// fixed by the caller so a resumed job keeps its generation.
pub fn history_sweep<R: Runtime>(
    store: &Store<'_, R>,
    kind: LogKind,
    cutoff_ts: i64,
    settings: &OperationalLogSettings,
    reserve: u32,
) -> Result<SweepReport, String> {
    let runtime = store.runtime;
    let started_with = runtime.admin_remaining_calls();
    let mut report = SweepReport::default();
    let room = |need: u32| store.within_wall() && runtime.admin_remaining_calls() >= reserve + need;
    let prefix = format!("{}processed/ops/{}/", scope(store.service), kind.as_str());
    let name = format!("history:{}", kind.as_str());
    if !room(1) {
        report.more_pending = true;
        report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
        return Ok(report);
    }
    let record = runtime.admin_get(&name)?;
    let stored: Option<SweepState> = record
        .as_ref()
        .and_then(|r| Deserialize::deserialize(&r.value).ok());
    let (finished, save) = sweep_target(
        store,
        &Target {
            name: &name,
            prefix: &prefix,
            cutoff: Some(cutoff_ts),
            days: 0,
            purge: None,
        },
        stored.as_ref(),
        None,
        settings,
        &room,
        &mut report,
    )?;
    if let Some(save) = save {
        if !room(1) {
            report.more_pending = true;
            report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
            return Ok(report);
        }
        if !runtime.admin_cas(
            &name,
            record.as_ref().map(|r| r.generation.as_str()),
            &state_value(&save),
        )? {
            return Err("retention_state_conflict".into());
        }
    }
    report.more_pending = !finished;
    report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
    Ok(report)
}

type MarkPurgeFn<'a> = dyn FnMut() -> Result<(), String> + 'a;

fn sweep_target<R: Runtime>(
    store: &Store<'_, R>,
    target: &Target<'_>,
    stored: Option<&SweepState>,
    mut mark_purge: Option<&mut MarkPurgeFn<'_>>,
    settings: &OperationalLogSettings,
    room: &dyn Fn(u32) -> bool,
    report: &mut SweepReport,
) -> Result<(bool, Option<SweepState>), String> {
    let runtime = store.runtime;
    if target.cutoff.is_none() && !room(2) {
        return Ok((false, None));
    }
    let (name, prefix) = (target.name, target.prefix);
    let now = runtime.now() as i64;
    let cutoff_ts = target
        .cutoff
        .unwrap_or_else(|| (now - target.days as i64 * DAY_S).div_euclid(3600) * 3600);
    let wanted = match target.cutoff {
        Some(fixed) => format!("{name}@{fixed}"),
        None => format!("{name}@{}", day_name(cutoff_ts)),
    };
    let mut state = match stored {
        Some(state) if state.generation == wanted => state.clone(),
        previous => SweepState {
            generation: wanted,
            cutoff_ts,
            pending: previous.map(|p| p.pending.clone()).unwrap_or_default(),
            pending_sizes: previous
                .map(|p| p.pending_sizes.clone())
                .unwrap_or_default(),
            ..Default::default()
        },
    };
    // A KV read right after a write can still return the old generation, so a second CAS in
    // the same execution could lose to its own first write. Progress is kept in memory and
    // written once on the way out; a lost step only re-LISTs from the stored cursor, and
    // keys it already deleted are gone from that LIST.
    let mut save: Option<SweepState> = None;
    let mut cursor_dirty = false;
    let mut persist = |state: &mut SweepState| -> Result<bool, String> {
        state.updated = runtime.now();
        if !room(1) {
            return Ok(false);
        }
        save = Some(state.clone());
        Ok(true)
    };
    let result: Result<bool, String> = (|| loop {
        if !state.pending.is_empty() {
            let mark = target.purge.filter(|marked| !marked.get());
            if !room(2 + u32::from(mark.is_some())) {
                return Ok(false);
            }
            if let Some(marked) = mark {
                // Recorded before deleting so a crash between delete and purge still purges.
                if let Some(mark_fn) = mark_purge.as_deref_mut() {
                    mark_fn()?;
                }
                marked.set(true);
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
            let outcome = match delete_keys_with_budget(
                store,
                &state.pending,
                settings,
                &mut report.logs,
                || room(2),
            ) {
                Ok(outcome) => outcome,
                Err(error) => {
                    report
                        .logs
                        .push(json!({"event": "retention.delete_failed", "error": error}));
                    return Ok(false);
                }
            };
            report.deleted += outcome.deleted.len() as u64;
            report.failed += outcome.failed.len() as u64;
            report.deleted_keys.extend(outcome.deleted.iter().cloned());
            state.retain_pending(outcome.failed);
            if !persist(&mut state)? {
                return Ok(false);
            }
            cursor_dirty = false;
            if !state.pending.is_empty() {
                return Ok(false);
            }
        }
        if state.done {
            return Ok(true);
        }
        if !room(2) {
            if cursor_dirty && !persist(&mut state)? {
                return Ok(false);
            }
            return Ok(false);
        }
        let initial_skip;
        let start_after = match state.cursor.as_deref() {
            Some(cursor) => Some(cursor),
            None if prefix == super::processed_prefix(store.service) => {
                initial_skip = format!("{prefix}cmcd_summary0");
                Some(initial_skip.as_str())
            }
            None => None,
        };
        let page = store.list(prefix, start_after, None, 1000, None)?;
        let mut expired = Vec::new();
        let mut expired_sizes = Vec::new();
        let mut reached_live = false;
        let cursor_dataset = is_catalog_cursor_dataset(name);
        for object in &page.objects {
            if cursor_dataset {
                match mtime(object) {
                    Some(at) if (at as i64) <= state.cutoff_ts => {
                        expired.push(object.key.clone());
                        expired_sizes.push(object.size);
                        report.bytes += object.size;
                    }
                    Some(_) => reached_live = true,
                    None => {}
                }
                continue;
            }
            match folder_end(&object.key, prefix) {
                Some(end) if end <= state.cutoff_ts => {
                    expired.push(object.key.clone());
                    expired_sizes.push(object.size);
                    report.bytes += object.size;
                }
                Some(_) => reached_live = true,
                None => {}
            }
        }
        let next_cursor = page.objects.last().map(|o| o.key.clone());
        cursor_dirty |= next_cursor != state.cursor;
        state.cursor = next_cursor;
        state.done = page.next_token.is_none()
            || (reached_live
                && !cursor_dataset
                && !prefix.contains("/summary_bundle/")
                && !prefix.ends_with("processed/bloom/rum/")
                && !prefix.ends_with("processed/rum/"));
        if expired.is_empty() {
            if state.done {
                return Ok(true);
            }
            continue;
        }
        state.pending = expired;
        state.pending_sizes = expired_sizes;
        if !persist(&mut state)? {
            return Ok(false);
        }
        cursor_dirty = false;
    })();
    Ok((result?, save))
}

/// The running reconcile's cursor, or, once it finishes, the completed record (`completed_at`) the
/// scheduler reads to take the next snapshot `RECONCILE_INTERVAL_S` later without an admin asking.
pub(crate) const RECONCILE_KEY: &str = "storage:reconcile";
/// Usage reads the live inventory from the newest complete snapshot and adds the Parquet files
/// ingest wrote since, so a full listing on the retention sweep's 6-hour cadence keeps it current.
pub const RECONCILE_INTERVAL_S: u64 = SWEEP_INTERVAL_S;
/// Distinct `by_kind` keys kept in reconcile state; further folders fold into `other`.
pub const MAX_RECONCILE_KINDS: usize = 32;
/// A reconcile turn lists no further page once the execution has spent this much vCPU, which
/// leaves headroom under the 1,000 ms limit for that page and the outbox writes.
pub const RECONCILE_VCPU_STOP_MS: u64 = 500;
const RECONCILE_LIST: &[(&str, &str)] = &[
    ("raw_request", "raw/request/"),
    ("raw_rum", "raw/rum/"),
    ("pq_request", "processed/request/"),
    ("pq_rum", "processed/rum/"),
    ("pq_ops", "processed/ops/"),
    // Window summaries count as request Parquet, as in `telemetry::usage`. Appended so an
    // in-flight reconcile's index keeps naming the same folders.
    ("pq_request", "processed/summary/"),
    ("pq_request", "processed/summary_bundle/"),
    ("pq_request", "processed/bloom/"),
    // Index and working state, summed per day (see `summed_by_day`). `processed/_` is every
    // `_`-prefixed folder (catalog, sources, in-flight and compaction work) in one LIST.
    ("internal", "processed/_"),
    ("internal", "processed/scoring/"),
    ("internal", "processed/ngwaf_bots/"),
    // DR state and cron records, which the operation ledger also counts as pq_ops.
    ("pq_ops", "meta/"),
];

/// Summed folders give files older than this one shared row.
const SUMMED_DAYS: u64 = 62;
/// The most rows a summed folder adds: one per day, one for older files and one for a listing
/// that crosses midnight.
const SUMMED_ROWS: usize = SUMMED_DAYS as usize + 2;

/// Folders that can hold tens of thousands of small files get one row per day, not per file.
fn summed_by_day(dataset: &str, folder: &str) -> bool {
    dataset == "internal"
        || matches!(
            folder,
            "meta/" | "processed/summary/" | "processed/summary_bundle/" | "processed/bloom/"
        )
}

/// High-volume derived subfolder inside a non-summed `RECONCILE_LIST` folder, summed per day
/// separately so `RECONCILE_LIST` indices stay stable for in-flight snapshots.
fn summed_subfolder(folder: &str) -> Option<&'static str> {
    match folder {
        "processed/request/" => Some("cmcd_summary/"),
        "processed/rum/" => Some("summary/"),
        _ => None,
    }
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct ReconcileReport {
    pub snapshot: Option<Value>,
    pub inventory_rows: Vec<Value>,
    pub backend_calls: u32,
}

#[derive(Serialize, Deserialize, Default)]
struct ReconcileState {
    #[serde(default)]
    snapshot_id: String,
    requested_at: u64,
    actor: String,
    index: usize,
    token: Option<String>,
    totals: Vec<(u64, u64)>,
    by_kind: std::collections::BTreeMap<String, (u64, u64)>,
    /// Bytes, files and Σ bytes × `LastModified` per day of the summed folder being listed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    days: BTreeMap<u64, (u64, u64, f64)>,
    /// Same per-day sums for a `summed_subfolder` inside a non-summed folder.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    sub_days: BTreeMap<u64, (u64, u64, f64)>,
    /// Files counted in `totals` that share a summed row with another.
    #[serde(default)]
    merged: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_completion_at: Option<u64>,
    #[serde(default)]
    completed_at: Option<u64>,
}

fn new_snapshot_id(runtime: &impl Runtime, requested_at: u64) -> String {
    match runtime.random() {
        Ok(bytes) => format!("snap-{requested_at}-{}", hex::encode(&bytes[..8])),
        Err(_) => format!("snap-{requested_at}"),
    }
}

fn completed_at(value: &Value) -> Option<u64> {
    value["completed_at"].as_u64()
}

/// Starts a storage reconcile unless one is already running. Returns whether it started.
pub fn request_storage_reconcile(runtime: &impl Runtime, actor: &str) -> Result<bool, String> {
    let record = runtime.admin_get(RECONCILE_KEY)?;
    if record
        .as_ref()
        .is_some_and(|r| completed_at(&r.value).is_none())
    {
        return Ok(false);
    }
    start_reconcile(runtime, actor, record.map(|r| r.generation).as_deref())
}

/// Starts a storage reconcile, replacing a running one. `false` on a concurrent write.
pub fn restart_storage_reconcile(runtime: &impl Runtime, actor: &str) -> Result<bool, String> {
    let record = runtime.admin_get(RECONCILE_KEY)?;
    start_reconcile(runtime, actor, record.map(|r| r.generation).as_deref())
}

fn new_reconcile_state(runtime: &impl Runtime, actor: &str) -> ReconcileState {
    let requested_at = runtime.now();
    ReconcileState {
        snapshot_id: new_snapshot_id(runtime, requested_at),
        requested_at,
        actor: actor.into(),
        totals: vec![(0, 0); RECONCILE_LIST.len()],
        ..Default::default()
    }
}

fn start_reconcile(
    runtime: &impl Runtime,
    actor: &str,
    generation: Option<&str>,
) -> Result<bool, String> {
    let state = new_reconcile_state(runtime, actor);
    let value = serde_json::to_value(&state).map_err(|_| "state_encoding_failed".to_string())?;
    runtime.admin_cas(RECONCILE_KEY, generation, &value)
}

/// Starts a reconcile when none is running and the last snapshot completed at least
/// `RECONCILE_INTERVAL_S` ago (or never). Returns whether it started.
pub fn request_scheduled_reconcile(runtime: &impl Runtime) -> Result<bool, String> {
    let record = runtime.admin_get(RECONCILE_KEY)?;
    let due = match record.as_ref().map(|r| completed_at(&r.value)) {
        None => true,
        Some(None) => false,
        Some(Some(at)) => runtime.now().saturating_sub(at) >= RECONCILE_INTERVAL_S,
    };
    if !due {
        return Ok(false);
    }
    start_reconcile(
        runtime,
        "system:schedule",
        record.map(|r| r.generation).as_deref(),
    )
}

#[derive(Debug, PartialEq, Eq)]
pub enum StorageReconcileError {
    Conflict,
    Other(String),
}

impl From<&str> for StorageReconcileError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

impl From<String> for StorageReconcileError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl std::fmt::Display for StorageReconcileError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict => formatter.write_str("reconcile_state_conflict"),
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for StorageReconcileError {}

/// Reads `storage:reconcile` once for the scheduled maintenance stage: skips when not due,
/// initializes a new snapshot in memory when due (persisting it once listing starts), or
/// resumes an active snapshot without a second KV read.
pub fn scheduled_storage_reconcile_step<R: Runtime>(
    store: &Store<'_, R>,
    reserve: u32,
) -> Result<Option<ReconcileReport>, StorageReconcileError> {
    scheduled_storage_reconcile_step_checked(store, reserve).map(|(report, _)| report)
}

/// Like [`scheduled_storage_reconcile_step`], also returning the next Unix second to check
/// `storage:reconcile` (`0` while a reconcile is running, or `completed_at + RECONCILE_INTERVAL_S`).
pub fn scheduled_storage_reconcile_step_checked<R: Runtime>(
    store: &Store<'_, R>,
    reserve: u32,
) -> Result<(Option<ReconcileReport>, Option<u64>), StorageReconcileError> {
    let runtime = store.runtime;
    let record = runtime.admin_get(RECONCILE_KEY)?;
    let (state, generation, fresh_snapshot) = match record.as_ref().map(|r| completed_at(&r.value))
    {
        None => (new_reconcile_state(runtime, "system:schedule"), None, true),
        Some(Some(at)) => {
            let next_at = at.saturating_add(RECONCILE_INTERVAL_S);
            if runtime.now() < next_at {
                return Ok((None, Some(next_at)));
            }
            (
                new_reconcile_state(runtime, "system:schedule"),
                record.map(|r| r.generation),
                true,
            )
        }
        Some(None) => {
            let record = record.expect("Some checked above");
            let state: ReconcileState = serde_json::from_value(record.value)
                .map_err(|_| "reconcile_state_invalid".to_string())?;
            (state, Some(record.generation), false)
        }
    };
    let report = storage_reconcile_step_state(store, reserve, state, generation, fresh_snapshot)?;
    let next_at = report.as_ref().map(|r| {
        r.snapshot
            .as_ref()
            .and_then(|s| s["completed_at"].as_u64())
            .map_or(0, |at| at.saturating_add(RECONCILE_INTERVAL_S))
    });
    Ok((report, next_at))
}

/// Advances a requested reconcile by as many LIST pages as the budget allows. Resumed and
/// manually requested reconciles pin the completion time before the terminal outbox write,
/// so a lost final CAS replays exactly the same marker without repeating the last LISTs.
pub fn storage_reconcile_step<R: Runtime>(
    store: &Store<'_, R>,
    reserve: u32,
) -> Result<Option<ReconcileReport>, StorageReconcileError> {
    let Some(record) = store.runtime.admin_get(RECONCILE_KEY)? else {
        return Ok(None);
    };
    let state: ReconcileState =
        serde_json::from_value(record.value).map_err(|_| "reconcile_state_invalid".to_string())?;
    storage_reconcile_step_state(store, reserve, state, Some(record.generation), false)
}

fn build_completion_marker(state: &ReconcileState, completed: u64) -> Value {
    json!({
        "snapshot_id": state.snapshot_id,
        "completed_at": completed.saturating_mul(1000),
        "expected_objects": state.totals.iter().map(|t| t.1).sum::<u64>() - state.merged,
        "expected_bytes": state.totals.iter().map(|t| t.0).sum::<u64>(),
        "dataset": Value::Null,
        "key": Value::Null,
        "size": 0,
        "last_modified": Value::Null,
        "complete": true,
    })
}

fn build_snapshot(state: &ReconcileState, completed: u64) -> Value {
    let mut datasets = serde_json::Map::new();
    for (index, (name, _)) in RECONCILE_LIST.iter().enumerate() {
        let (mut bytes, mut objects) = state.totals[index];
        if let Some(seen) = datasets.get(*name) {
            bytes += seen["bytes"].as_u64().unwrap_or(0);
            objects += seen["objects"].as_u64().unwrap_or(0);
        }
        let mut entry = json!({"bytes": bytes, "objects": objects});
        if *name == "pq_ops" {
            entry["by_kind"] = state
                .by_kind
                .iter()
                .map(|(kind, (bytes, objects))| {
                    (kind.clone(), json!({"bytes": bytes, "objects": objects}))
                })
                .collect::<serde_json::Map<_, _>>()
                .into();
        }
        datasets.insert((*name).into(), entry);
    }
    json!({
        "snapshot_id": state.snapshot_id,
        "datasets": datasets,
        "requested_at": state.requested_at,
        "completed_at": completed,
    })
}

/// Empties the per-day sums into rows, each dated at its bytes' mean `LastModified` so the page
/// bills them as it would the files themselves.
fn summed_rows_from(
    days: &mut BTreeMap<u64, (u64, u64, f64)>,
    merged: &mut u64,
    snapshot_id: &str,
    dataset: &str,
    prefix: &str,
) -> Vec<Value> {
    std::mem::take(days)
        .into_iter()
        .map(|(day, (bytes, files, weighted))| {
            let start = day * DAY_S as u64;
            let at = if bytes > 0 {
                (weighted / bytes as f64) as u64
            } else {
                start
            };
            *merged += files - 1;
            json!({
                "snapshot_id": snapshot_id,
                "dataset": dataset,
                "key": format!("{prefix}*/{}", &super::rfc3339(start as i64)[..10]),
                "size": bytes,
                "last_modified": super::rfc3339(at as i64),
                "complete": false,
            })
        })
        .collect()
}

fn storage_reconcile_step_state<R: Runtime>(
    store: &Store<'_, R>,
    reserve: u32,
    mut state: ReconcileState,
    mut generation: Option<String>,
    fresh_snapshot: bool,
) -> Result<Option<ReconcileReport>, StorageReconcileError> {
    let runtime = store.runtime;
    let started_with = runtime.admin_remaining_calls();
    if state.completed_at.is_some() {
        return Ok(None);
    }
    if state.snapshot_id.is_empty() {
        state.snapshot_id = format!("snap-{}", state.requested_at);
    }
    state.totals.resize(RECONCILE_LIST.len(), (0, 0));
    let scope = scope(store.service);
    let room = |need: u32| store.within_wall() && runtime.admin_remaining_calls() >= reserve + need;
    let mut listed = false;
    let mut inventory_rows = Vec::new();
    let mut rows_ndjson = String::new();
    // Reserve one LIST, one cursor CAS, and one create per immutable outbox chunk. Every chunk
    // but the last holds at least this many bytes, so sizing each page by the rows encoded so
    // far plus a worst-case page never needs more chunks than are reserved.
    const CHUNK_BYTES: usize = telemetry::OUTBOX_VALUE_CAP - telemetry::MAX_ROW_BYTES - 1;
    while state.index < RECONCILE_LIST.len() {
        if !room(2) || (listed && store.vcpu_ms() >= RECONCILE_VCPU_STOP_MS) {
            break;
        }
        let chunks = (runtime.admin_remaining_calls() - reserve - 2) as usize;
        let (dataset, folder) = RECONCILE_LIST[state.index];
        let summed = summed_by_day(dataset, folder);
        let sub = summed_subfolder(folder);
        let sub_reserve = if sub.is_some() {
            SUMMED_ROWS * (telemetry::MAX_ROW_BYTES + 1)
        } else {
            0
        };
        let space =
            (chunks * CHUNK_BYTES).saturating_sub(rows_ndjson.len().saturating_add(sub_reserve));
        // A summed folder writes rows only once it completes, at most `SUMMED_ROWS` of them.
        let limit = match summed {
            true if space >= SUMMED_ROWS * (telemetry::MAX_ROW_BYTES + 1) => 1000,
            true => 0,
            false => space / (telemetry::MAX_ROW_BYTES + 1),
        };
        // With only a LIST and the cursor CAS left, we can still advance past an
        // empty folder. Never consume an object without room for its outbox row.
        let empty_only = limit == 0
            && listed
            && inventory_rows.is_empty()
            && state.token.is_none()
            && state.sub_days.is_empty();
        if limit == 0 && !empty_only {
            break;
        }
        let prefix = format!("{scope}{folder}");
        let sub_prefix = sub.map(|s| format!("{prefix}{s}"));
        let page = store.list(
            &prefix,
            None,
            state.token.as_deref(),
            limit.clamp(1, 1000),
            None,
        )?;
        if empty_only && !page.objects.is_empty() {
            break;
        }
        listed = true;
        let first = inventory_rows.len();
        for object in &page.objects {
            let total = &mut state.totals[state.index];
            total.0 += object.size;
            total.1 += 1;
            let in_sub = sub_prefix
                .as_deref()
                .is_some_and(|p| object.key.starts_with(p));
            if summed || in_sub {
                let at = mtime(object).unwrap_or(state.requested_at);
                let oldest = (state.requested_at / DAY_S as u64).saturating_sub(SUMMED_DAYS);
                let target = if summed {
                    &mut state.days
                } else {
                    &mut state.sub_days
                };
                let day = target.entry((at / DAY_S as u64).max(oldest)).or_default();
                day.0 += object.size;
                day.1 += 1;
                day.2 += object.size as f64 * at as f64;
                continue;
            }
            inventory_rows.push(json!({
                "snapshot_id": state.snapshot_id,
                "dataset": dataset,
                "key": object.key,
                "size": object.size,
                "last_modified": object.last_modified,
                "complete": false,
            }));
            if dataset == "pq_ops" {
                if let Some(kind) = object
                    .key
                    .strip_prefix(&prefix)
                    .and_then(|k| k.split('/').next())
                {
                    let kind = if state.by_kind.contains_key(kind)
                        || state.by_kind.len() < MAX_RECONCILE_KINDS
                    {
                        kind
                    } else {
                        "other"
                    };
                    let entry = state.by_kind.entry(kind.to_owned()).or_default();
                    entry.0 += object.size;
                    entry.1 += 1;
                }
            }
        }
        match page.next_token {
            Some(token) => state.token = Some(token),
            None => {
                inventory_rows.extend(summed_rows_from(
                    &mut state.days,
                    &mut state.merged,
                    &state.snapshot_id,
                    dataset,
                    &prefix,
                ));
                if let Some(p) = sub_prefix.as_deref() {
                    inventory_rows.extend(summed_rows_from(
                        &mut state.sub_days,
                        &mut state.merged,
                        &state.snapshot_id,
                        dataset,
                        p,
                    ));
                }
                state.index += 1;
                state.token = None;
            }
        }
        // Encoded page by page, so the next page and the vCPU stop count the encoding.
        if inventory_rows.len() > first {
            if !rows_ndjson.is_empty() {
                rows_ndjson.push('\n');
            }
            rows_ndjson.push_str(&telemetry::encode_inventory(
                runtime,
                &store.service.service_id,
                &state.snapshot_id,
                state.requested_at,
                &inventory_rows[first..],
            ));
        }
    }
    let mut report = ReconcileReport {
        inventory_rows,
        ..Default::default()
    };
    if listed {
        // Only a fresh in-memory snapshot has no persisted snapshot_id to pin across a lost
        // final CAS; a failed CAS leaves KV on None or the prior completed record, so the
        // next scheduled tick starts a new snapshot_id rather than emitting a duplicate marker.
        if fresh_snapshot && state.index >= RECONCILE_LIST.len() && room(2) {
            let completed = runtime.now();
            let marker = build_completion_marker(&state, completed);
            let marker_ndjson = telemetry::encode_inventory(
                runtime,
                &store.service.service_id,
                &state.snapshot_id,
                state.requested_at,
                std::slice::from_ref(&marker),
            );
            let combined_len = if rows_ndjson.is_empty() {
                marker_ndjson.len()
            } else {
                rows_ndjson.len() + 1 + marker_ndjson.len()
            };
            if combined_len <= telemetry::OUTBOX_VALUE_CAP {
                let mut combined = rows_ndjson;
                if !combined.is_empty() {
                    combined.push('\n');
                }
                combined.push_str(&marker_ndjson);
                telemetry::publish_inventory_ndjson(store, state.requested_at, &combined)?;
                state.completed_at = Some(completed);
                let value = serde_json::to_value(&state)
                    .map_err(|_| "state_encoding_failed".to_string())?;
                if !runtime.admin_cas(RECONCILE_KEY, generation.as_deref(), &value)? {
                    return Err(StorageReconcileError::Conflict);
                }
                report.inventory_rows.push(marker);
                report.snapshot = Some(build_snapshot(&state, completed));
                report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
                return Ok(Some(report));
            }
        }
        if !rows_ndjson.is_empty() {
            telemetry::publish_inventory_ndjson(store, state.requested_at, &rows_ndjson)?;
        }
        if state.index >= RECONCILE_LIST.len() {
            state.pending_completion_at = Some(runtime.now());
        }
        let value =
            serde_json::to_value(&state).map_err(|_| "state_encoding_failed".to_string())?;
        let (committed, new_gen) =
            runtime.admin_cas_gen(RECONCILE_KEY, generation.as_deref(), &value)?;
        if !committed {
            return Err(StorageReconcileError::Conflict);
        }
        if state.pending_completion_at.is_some() && room(2) {
            if let Some(new_gen) = new_gen {
                generation = Some(new_gen);
            } else if room(3) {
                let current = runtime
                    .admin_get(RECONCILE_KEY)?
                    .ok_or(StorageReconcileError::Conflict)?;
                if current.value["snapshot_id"] != state.snapshot_id
                    || current.value["pending_completion_at"] != value["pending_completion_at"]
                    || completed_at(&current.value).is_some()
                {
                    return Err(StorageReconcileError::Conflict);
                }
                generation = Some(current.generation);
            } else {
                report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
                return Ok(Some(report));
            }
        } else {
            report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
            return Ok(Some(report));
        }
    }
    if state.index >= RECONCILE_LIST.len() && room(2) {
        let completed = state
            .pending_completion_at
            .take()
            .unwrap_or_else(|| runtime.now());
        state.completed_at = Some(completed);
        let marker = build_completion_marker(&state, completed);
        telemetry::publish_inventory(
            store,
            &state.snapshot_id,
            state.requested_at,
            std::slice::from_ref(&marker),
        )?;
        report.inventory_rows.push(marker);
        report.snapshot = Some(build_snapshot(&state, completed));
        let value =
            serde_json::to_value(&state).map_err(|_| "state_encoding_failed".to_string())?;
        if !runtime.admin_cas(RECONCILE_KEY, generation.as_deref(), &value)? {
            return Err(StorageReconcileError::Conflict);
        }
    }
    report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
    Ok(Some(report))
}

#[cfg(test)]
mod tests {
    use super::StorageReconcileError;
    use serde_json::json;

    #[test]
    fn bloom_sidecars_expire_with_their_own_tables_and_are_reset() {
        let mut service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "pq/").unwrap();
        service.log_retention_days = 9;
        service.rum_retention_days = 3;
        let datasets = super::datasets(&service, &Default::default());
        for (table, days) in [
            ("request", 9),
            ("rum/client_vitals", 3),
            ("rum/client_errors", 3),
        ] {
            let key = format!("pq/processed/bloom/{table}/year=1970/month=01/day=01/compact=a.bf");
            let applicable = datasets
                .iter()
                .filter(|(name, ..)| name.starts_with("bloom:"))
                .filter_map(|(_, prefix, days)| {
                    super::folder_end(&key, prefix).map(|end| (*days, end))
                })
                .collect::<Vec<_>>();
            assert_eq!(applicable, [(days, 86400)]);
        }
        assert!(crate::admin::reset::CLEANUP_PREFIXES.contains(&"processed/bloom/"));
    }

    #[test]
    fn decode_queue_reads_arrays_and_falls_back_per_field() {
        let value = json!({
            "run_id": "r1",
            "stream": "rum",
            "keys": ["a", "b"],
            "sizes": [1, 2],
            "inflight_keys": ["m"],
            "held": [{"key": "q"}],
            "at": 9,
        });
        let queue = super::decode_queue("k".into(), "g".into(), &value).unwrap();
        assert_eq!(
            (
                queue.key.as_str(),
                queue.generation.as_str(),
                queue.run_id.as_str()
            ),
            ("k", "g", "r1")
        );
        assert_eq!(queue.stream.as_deref(), Some("rum"));
        assert_eq!(queue.keys, ["a", "b"]);
        assert_eq!(queue.sizes, [1, 2]);
        assert_eq!(queue.inflight, ["m"]);
        assert_eq!(queue.held, [json!({"key": "q"})]);
        assert_eq!(queue.planned_at, 9);

        let fallback = json!({"keys": [], "sizes": "x", "inflight_keys": [1], "held": 3});
        let queue = super::decode_queue(String::new(), String::new(), &fallback).unwrap();
        assert!(queue.keys.is_empty() && queue.sizes.is_empty());
        assert!(queue.inflight.is_empty() && queue.held.is_empty());

        for keys in [json!(null), json!("a"), json!([1])] {
            let result = super::decode_queue(String::new(), String::new(), &json!({"keys": keys}));
            assert_eq!(result.err().as_deref(), Some("deleteq_invalid"));
        }
    }

    #[test]
    fn storage_reconcile_error_preserves_wire_strings() {
        assert_eq!(
            StorageReconcileError::Conflict.to_string(),
            "reconcile_state_conflict"
        );
        assert_eq!(
            StorageReconcileError::from("state_encoding_failed").to_string(),
            "state_encoding_failed"
        );
    }

    #[test]
    fn storage_reconcile_skips_reread_when_admin_cas_gen_returns_generation() {
        use crate::{
            admin::{FosRequest, FosResponse, Record},
            ingest::storage::Store,
            setup::SetupStores,
            shell::Runtime,
        };
        use std::{cell::RefCell, collections::BTreeMap, time::Instant};

        struct CasGenRt {
            kv: RefCell<BTreeMap<String, Record>>,
            return_gen: bool,
            get_keys: RefCell<Vec<String>>,
            cas_gens: RefCell<Vec<(String, Option<String>)>>,
        }
        impl SetupStores for CasGenRt {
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
        impl Runtime for CasGenRt {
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
                1_800_000_000
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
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
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.get_keys.borrow_mut().push(key.to_owned());
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                self.admin_cas_gen(key, generation, value)
                    .map(|(committed, _)| committed)
            }
            fn admin_cas_gen(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<(bool, Option<String>), String> {
                self.cas_gens
                    .borrow_mut()
                    .push((key.to_owned(), generation.map(str::to_owned)));
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|r| r.generation.as_str()) != generation {
                    return Ok((false, None));
                }
                let next = kv
                    .get(key)
                    .and_then(|r| r.generation.parse::<u64>().ok())
                    .map_or(1, |g| g + 1)
                    .to_string();
                kv.insert(
                    key.to_owned(),
                    Record {
                        generation: next.clone(),
                        value: value.clone(),
                    },
                );
                Ok((true, self.return_gen.then_some(next)))
            }
            fn admin_fos(&self, _request: FosRequest<'_>) -> Result<FosResponse, String> {
                let body = "<ListBucketResult><Contents><Key>processed/bloom/request/a.bf</Key><Size>42</Size></Contents><IsTruncated>false</IsTruncated></ListBucketResult>";
                Ok(FosResponse {
                    status: 200,
                    body: body.as_bytes().to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let service = crate::ingest::worker::worker_service(
            "svc1",
            "us-east-1",
            "fos-abcdefghijklmnopqrst12-logs",
            "",
        )
        .unwrap();
        let initial = json!({
            "snapshot_id": "snap-1",
            "requested_at": 1_799_999_900,
            "actor": "admin",
            "index": super::RECONCILE_LIST.len() - 1,
            "token": null,
            "totals": vec![[0u64, 0u64]; super::RECONCILE_LIST.len()],
            "by_kind": {},
        });

        let rt_gen = CasGenRt {
            kv: RefCell::new(BTreeMap::from([(
                super::RECONCILE_KEY.to_owned(),
                Record {
                    generation: "1".into(),
                    value: initial.clone(),
                },
            )])),
            return_gen: true,
            get_keys: RefCell::new(Vec::new()),
            cas_gens: RefCell::new(Vec::new()),
        };
        let store = Store {
            runtime: &rt_gen,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let report = super::storage_reconcile_step(&store, 0).unwrap().unwrap();
        assert!(report.snapshot.is_some());
        assert_eq!(
            *rt_gen.get_keys.borrow(),
            vec![super::RECONCILE_KEY.to_owned()]
        );
        let reconcile_cases: Vec<Option<String>> = rt_gen
            .cas_gens
            .borrow()
            .iter()
            .filter(|(k, _)| k == super::RECONCILE_KEY)
            .map(|(_, g)| g.clone())
            .collect();
        assert_eq!(reconcile_cases, vec![Some("1".into()), Some("2".into())]);

        let rt_fallback = CasGenRt {
            kv: RefCell::new(BTreeMap::from([(
                super::RECONCILE_KEY.to_owned(),
                Record {
                    generation: "1".into(),
                    value: initial,
                },
            )])),
            return_gen: false,
            get_keys: RefCell::new(Vec::new()),
            cas_gens: RefCell::new(Vec::new()),
        };
        let store_fallback = Store {
            runtime: &rt_fallback,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let report_fallback = super::storage_reconcile_step(&store_fallback, 0)
            .unwrap()
            .unwrap();
        assert!(report_fallback.snapshot.is_some());
        assert_eq!(
            *rt_fallback.get_keys.borrow(),
            vec![
                super::RECONCILE_KEY.to_owned(),
                super::RECONCILE_KEY.to_owned(),
            ]
        );
    }

    #[test]
    fn storage_reconcile_sums_derived_summary_and_bloom_prefixes() {
        use crate::{
            admin::{FosRequest, FosResponse, Record},
            ingest::storage::Store,
            setup::SetupStores,
            shell::Runtime,
        };
        use std::{cell::RefCell, collections::BTreeMap, time::Instant};

        struct ListRt {
            objects: Vec<(String, u64, String)>,
            kv: RefCell<BTreeMap<String, Record>>,
        }

        impl SetupStores for ListRt {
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

        impl Runtime for ListRt {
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
                1_800_000_000
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_remaining_calls(&self) -> u32 {
                28
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|r| r.generation.as_str()) != expected {
                    return Ok(false);
                }
                let next_gen = kv
                    .get(key)
                    .and_then(|r| r.generation.parse::<u64>().ok())
                    .unwrap_or(0)
                    + 1;
                kv.insert(
                    key.to_owned(),
                    Record {
                        generation: next_gen.to_string(),
                        value: value.clone(),
                    },
                );
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let mut prefix = String::new();
                for (k, v) in url::form_urlencoded::parse(request.query.as_bytes()) {
                    if k == "prefix" {
                        prefix = v.into_owned();
                    }
                }
                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                for (key, size, lm) in &self.objects {
                    if key.starts_with(&prefix) {
                        xml.push_str(&format!(
                            "<Contents><Key>{key}</Key><Size>{size}</Size><LastModified>{lm}</LastModified></Contents>"
                        ));
                    }
                }
                xml.push_str("</ListBucketResult>");
                Ok(FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    retry_after: None,
                    cdn_cache: None,
                })
            }
        }

        let service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let lm = "2027-01-15T08:00:00Z".to_owned();
        let objects = vec![
            (
                "processed/request/year=2027/month=01/day=15/hour=08/window=1.parquet".into(),
                100,
                lm.clone(),
            ),
            (
                "processed/request/cmcd_summary/year=2027/month=01/day=15/hour=08/w1.parquet"
                    .into(),
                10,
                lm.clone(),
            ),
            (
                "processed/request/cmcd_summary/year=2027/month=01/day=15/hour=08/w2.parquet"
                    .into(),
                20,
                lm.clone(),
            ),
            (
                "processed/rum/client_vitals/year=2027/month=01/day=15/hour=08/v1.parquet".into(),
                50,
                lm.clone(),
            ),
            (
                "processed/rum/summary/year=2027/month=01/day=15/hour=08/s1.parquet".into(),
                15,
                lm.clone(),
            ),
            (
                "processed/rum/summary/year=2027/month=01/day=15/hour=08/s2.parquet".into(),
                25,
                lm.clone(),
            ),
            (
                "processed/summary/request/year=2027/month=01/day=15/hour=08/a.parquet".into(),
                30,
                lm.clone(),
            ),
            (
                "processed/summary/request/year=2027/month=01/day=15/hour=08/b.parquet".into(),
                40,
                lm.clone(),
            ),
            (
                "processed/summary_bundle/request/year=2027/month=01/day=15/day_bundle=1.parquet"
                    .into(),
                60,
                lm.clone(),
            ),
            (
                "processed/summary_bundle/rum/year=2027/month=01/day=15/day_bundle=1.parquet"
                    .into(),
                70,
                lm.clone(),
            ),
            (
                "processed/bloom/request/year=2027/month=01/day=15/hour=08/a.bf".into(),
                5,
                lm.clone(),
            ),
            (
                "processed/bloom/request/year=2027/month=01/day=15/hour=08/b.bf".into(),
                7,
                lm,
            ),
        ];
        let rt = ListRt {
            objects,
            kv: RefCell::new(BTreeMap::new()),
        };
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let report = super::scheduled_storage_reconcile_step(&store, 0)
            .unwrap()
            .unwrap();
        assert!(report.snapshot.is_some());
        let data_rows: Vec<&serde_json::Value> = report
            .inventory_rows
            .iter()
            .filter(|r| r["complete"] == false)
            .collect();
        let marker = report
            .inventory_rows
            .iter()
            .find(|r| r["complete"] == true)
            .unwrap();
        // 2 per-file rows + 5 summed daily rows (cmcd_summary, rum/summary, summary, summary_bundle, bloom).
        assert_eq!(data_rows.len(), 7, "{data_rows:#?}");
        assert_eq!(marker["expected_objects"].as_u64(), Some(7));
        assert_eq!(
            marker["expected_bytes"].as_u64(),
            Some(100 + 10 + 20 + 50 + 15 + 25 + 30 + 40 + 60 + 70 + 5 + 7)
        );
        let by_key: BTreeMap<&str, (&str, u64)> = data_rows
            .iter()
            .map(|r| {
                (
                    r["key"].as_str().unwrap(),
                    (r["dataset"].as_str().unwrap(), r["size"].as_u64().unwrap()),
                )
            })
            .collect();
        assert_eq!(
            by_key["processed/request/year=2027/month=01/day=15/hour=08/window=1.parquet"],
            ("pq_request", 100)
        );
        assert_eq!(
            by_key["processed/rum/client_vitals/year=2027/month=01/day=15/hour=08/v1.parquet"],
            ("pq_rum", 50)
        );
        assert_eq!(
            by_key["processed/request/cmcd_summary/*/2027-01-15"],
            ("pq_request", 30)
        );
        assert_eq!(by_key["processed/rum/summary/*/2027-01-15"], ("pq_rum", 40));
        assert_eq!(by_key["processed/summary/*/2027-01-15"], ("pq_request", 70));
        assert_eq!(
            by_key["processed/summary_bundle/*/2027-01-15"],
            ("pq_request", 130)
        );
        assert_eq!(by_key["processed/bloom/*/2027-01-15"], ("pq_request", 12));
    }

    #[test]
    fn sweep_deletes_only_expired_catalog_cursors_without_edge_purge() {
        use crate::{
            admin::{FosRequest, FosResponse, Record},
            ingest::storage::Store,
            setup::SetupStores,
            shell::Runtime,
        };
        use std::{cell::RefCell, collections::BTreeMap, time::Instant};

        struct SweepRt {
            now: u64,
            objects: RefCell<Vec<(String, u64, Option<String>)>>,
            kv: RefCell<BTreeMap<String, Record>>,
            deleted: RefCell<Vec<String>>,
        }
        impl SetupStores for SweepRt {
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
        impl Runtime for SweepRt {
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
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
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
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|r| r.generation.as_str()) != expected {
                    return Ok(false);
                }
                let next_gen = kv
                    .get(key)
                    .and_then(|r| r.generation.parse::<u64>().ok())
                    .unwrap_or(0)
                    + 1;
                kv.insert(
                    key.to_owned(),
                    Record {
                        generation: next_gen.to_string(),
                        value: value.clone(),
                    },
                );
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                if request.method == "POST" && request.query.contains("delete") {
                    let body = String::from_utf8_lossy(&request.body);
                    let mut keys = Vec::new();
                    for chunk in body.split("<Key>").skip(1) {
                        if let Some((k, _)) = chunk.split_once("</Key>") {
                            keys.push(k.to_owned());
                        }
                    }
                    self.objects
                        .borrow_mut()
                        .retain(|(k, _, _)| !keys.contains(k));
                    let mut xml = String::from("<DeleteResult>");
                    for k in &keys {
                        self.deleted.borrow_mut().push(k.clone());
                        xml.push_str(&format!("<Deleted><Key>{k}</Key></Deleted>"));
                    }
                    xml.push_str("</DeleteResult>");
                    return Ok(FosResponse {
                        status: 200,
                        body: xml.into_bytes(),
                        retry_after: None,
                        cdn_cache: None,
                    });
                }
                let mut prefix = String::new();
                for (k, v) in url::form_urlencoded::parse(request.query.as_bytes()) {
                    if k == "prefix" {
                        prefix = v.into_owned();
                    }
                }
                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                for (key, size, lm) in self.objects.borrow().iter() {
                    if key.starts_with(&prefix) {
                        let lm_tag = lm
                            .as_deref()
                            .map(|t| format!("<LastModified>{t}</LastModified>"))
                            .unwrap_or_default();
                        xml.push_str(&format!(
                            "<Contents><Key>{key}</Key><Size>{size}</Size>{lm_tag}</Contents>"
                        ));
                    }
                }
                xml.push_str("</ListBucketResult>");
                Ok(FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    retry_after: None,
                    cdn_cache: None,
                })
            }
        }

        let now = 1_800_000_000u64;
        let old = super::super::rfc3339((now - 2 * 86_400) as i64);
        let fresh = super::super::rfc3339((now - 3600) as i64);
        let service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let rt = SweepRt {
            now,
            objects: RefCell::new(vec![
                (
                    "processed/_catalog/cursor-000fresh.json".into(),
                    10,
                    Some(fresh),
                ),
                ("processed/_catalog/cursor-111missing.json".into(), 10, None),
                (
                    "processed/_catalog/cursor-222old.json".into(),
                    10,
                    Some(old.clone()),
                ),
                (
                    "processed/_catalog/forks-old.json".into(),
                    20,
                    Some(old.clone()),
                ),
                (
                    "processed/_catalog/delta-old.json".into(),
                    30,
                    Some(old.clone()),
                ),
                (
                    "processed/_catalog/manifest-keep.json".into(),
                    40,
                    Some(old.clone()),
                ),
                (
                    "processed/_catalog/gc-keep-1799827200.txt".into(),
                    50,
                    Some(old),
                ),
            ]),
            kv: RefCell::new(BTreeMap::new()),
            deleted: RefCell::new(Vec::new()),
        };
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        for name in ["catalog_cursor", "catalog_forks", "catalog_delta"] {
            let report =
                super::retention_sweep(&store, &Default::default(), 0, Some(name)).unwrap();
            assert!(!report.more_pending, "{name}: {report:?}");
        }
        let mut deleted = rt.deleted.borrow().clone();
        deleted.sort();
        assert_eq!(
            deleted,
            vec![
                "processed/_catalog/cursor-222old.json",
                "processed/_catalog/delta-old.json",
                "processed/_catalog/forks-old.json",
            ]
        );
        let state = &rt.kv.borrow()[super::STATE_KEY].value;
        assert!(state.get("purge_pending").is_none() || state["purge_pending"].is_null());
    }

    #[test]
    fn ngwaf_bots_and_meta_cron_runs_have_retention_and_folder_end() {
        let mut service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "pq/").unwrap();
        service.log_retention_days = 12;
        let mut settings = crate::telemetry::OperationalLogSettings::default();
        settings
            .retention_days_by_kind
            .insert("cron_runs".into(), 45);
        let datasets = super::datasets(&service, &settings);

        let ngwaf = datasets
            .iter()
            .find(|(name, ..)| name == "ngwaf_bots")
            .expect("ngwaf_bots dataset");
        assert_eq!(ngwaf.1, "pq/processed/ngwaf_bots/");
        assert_eq!(ngwaf.2, 12);
        assert_eq!(
            super::folder_end("pq/processed/ngwaf_bots/day=1970-01-01.json", &ngwaf.1),
            Some(86_400)
        );
        assert_eq!(
            super::folder_end("pq/processed/ngwaf_bots/day=1970-1-1.json", &ngwaf.1),
            None
        );
        assert_eq!(
            super::folder_end("pq/processed/ngwaf_bots/day=1970-01-01.txt", &ngwaf.1),
            None
        );

        let cron = datasets
            .iter()
            .find(|(name, ..)| name == "meta:cron_runs")
            .expect("meta:cron_runs dataset");
        assert_eq!(cron.1, "pq/meta/cron-runs/");
        assert_eq!(cron.2, 45);
        assert_eq!(
            super::folder_end("pq/meta/cron-runs/dt=1970-01-02/run1.json", &cron.1),
            Some(2 * 86_400)
        );
        assert_eq!(
            super::folder_end("pq/meta/cron-runs/dt=1970-01-02/sub/run1.json", &cron.1),
            None
        );
        assert_eq!(
            super::folder_end("pq/meta/cron-runs/dt=1970-01-02/run1.txt", &cron.1),
            None
        );
        assert!(super::safe_key(
            "pq/meta/cron-runs/dt=1970-01-02/run1.json",
            "pq/"
        ));
        assert!(!super::safe_key("pq/meta/cloud_dr_state.json", "pq/"));
        assert!(!super::safe_key(
            "pq/meta/cron-runs/../cloud_dr_state.json",
            "pq/"
        ));
    }

    #[test]
    fn fos_billing_is_appended_last_with_fos_usage_retention() {
        let service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "pq/").unwrap();
        let mut settings = crate::telemetry::OperationalLogSettings::default();
        settings
            .retention_days_by_kind
            .insert("fos_usage".into(), 19);
        let datasets = super::datasets(&service, &settings);
        let len = datasets.len();
        assert!(len >= 3);
        assert_eq!(datasets[len - 3].0, "meta:cron_runs");
        assert_eq!(datasets[len - 2].0, "ops:fos_billing");
        assert_eq!(datasets[len - 2].1, "pq/processed/ops/fos_billing/");
        assert_eq!(datasets[len - 2].2, 19);
        assert_eq!(datasets[len - 1].0, "session_segments");
        assert_eq!(
            datasets[len - 1].1,
            "pq/processed/request/session_segments/"
        );
        let key = "pq/processed/ops/fos_billing/year=2026/month=10/day=31/hour=23/window=100-200-billing0123456789abcdef-n3.parquet";
        assert!(super::safe_key(key, "pq/"));
        let expected_end = time::Date::from_calendar_date(2026, time::Month::November, 1)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp();
        assert_eq!(
            super::folder_end(key, &datasets[len - 2].1),
            Some(expected_end)
        );
    }
}
