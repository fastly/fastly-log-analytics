//! Size-aware compaction of request and RUM window files (the `compaction` service setting).
//!
//! Eligible small `window=` files are merged, in key order, into `compact=` files of up to
//! the size target inside the same hour folder, and closed days merge their hourly compacts and
//! windows into day-level `compact=` files up to `MAX_DAY_COMPACT_BYTES`. Column chunks are copied
//! without decoding, one source at a time, and a compact over [`PART_BYTES`] streams out as
//! multipart parts. Readers prefer a valid compact over the windows it covers (see
//! [`crate::telemetry::compact`]), so the sources are deleted only after [`DELETE_GRACE_S`], once
//! the watermark's `manifest_gen` bump has invalidated cached listings.
//!
//! RUM tables have no catalog: a pass lists each table folder itself, files the compact beside
//! its sources, queues them as soon as the compact exists and deletes them after the same grace.
//! A compact merged from compacts hides them by its name's tags, so each is deleted only after
//! its own sources are.
//!
//! Source identities, multipart progress, rebased footer and buffered bytes are checkpointed.
//! Neither a Parquet writer nor process memory needs to survive a request.

pub mod checkpoint;

use super::{
    bump_manifest_gen, day_dir, day_start, hour_dir, parse_processed, processed_prefix,
    storage::{Object, Store},
    watermark_key,
    worker::worker_reply,
    WATERMARK_KEY,
};
use crate::{shell::Runtime, telemetry::compact};
use bytes::Bytes;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub const STATE_EPOCH: u8 = 3;
pub const STATE_KEY: &str = "ingest:compact_state";
pub const RUM_TABLES: [&str; 2] = [super::rum::ERRORS, super::rum::VITALS];
/// Surrogate key tagging closed-hour Core Cache listings for one RUM table so compaction
/// publishes a new compact immediately without touching `ingest:rum:watermark`.
pub fn rum_raw_list_surrogate(service_id: &str, table: &str) -> String {
    format!("fla-rum-raw-{service_id}-{table}")
}

/// The state record of each of [`RUM_TABLES`], in the same order.
pub const RUM_STATE_KEYS: [&str; 2] = [
    "ingest:compact_state:rum:client_errors",
    "ingest:compact_state:rum:client_vitals",
];
/// Field on `ingest:rum:watermark` tracking per-table commit sequences for targeted compaction wakes.
pub const RUM_TABLE_SEQS_FIELD: &str = "rum_table_seqs";
/// How long a RUM table with nothing left to merge waits before it is listed again.
pub const RUM_CHECK_S: u64 = 300;
/// A finished RUM scan starts its next one this far back, so windows written late into an hour
/// that was already merged still join it.
const RUM_REVISIT_S: i64 = 2 * 3600;
/// Sources stay readable this long after their compact is committed.
pub const DELETE_GRACE_S: u64 = 660;
/// A part is uploaded once this much output is buffered.
pub const PART_BYTES: usize = 8 * 1024 * 1024;
/// Larger windows are left alone; this bounds the bytes held at once.
pub const MAX_SOURCE_BYTES: u64 = 16 * 1024 * 1024;
/// Caps live worker compact output at the single-PUT part boundary (8 MiB) so busy days stay
/// bounded in file count without multipart overhead.
pub const MAX_COMPACT_BYTES: u64 = PART_BYTES as u64;
/// Caps closed day-level Parquet compact output to bound single-execution source reads.
pub const MAX_DAY_COMPACT_BYTES: u64 = PART_BYTES as u64;
/// Keeps a compact's sources within the `/api/file` key limit (`api::MAX_KEY_BYTES`).
pub const MAX_SOURCES: usize = 32;
/// A window this recently written may belong to a plan that is later abandoned.
pub const MIN_AGE_S: u64 = 15 * 60;
/// Minimum age before `rum_hour` considers an uncovered window for compaction.
/// `RumPublication::uncommitted()` guards active/abandoned plans of any age; this exceeds
/// `3 * LEASE_S + WALL_STOP + UPLOAD_SKEW_S` (280 s) and `RumBatchContext` cache staleness
/// (`WALL_STOP + UPLOAD_SKEW_S`, 70 s).
const RUM_MIN_AGE_S: u64 = 5 * 60;
pub const FILE_TRIGGER: usize = 8;
/// Request compaction reads only committed catalog manifests, so windows cannot vanish under it.
pub const REQUEST_MIN_AGE_S: u64 = 60;
pub const REQUEST_CLOSE_AGE_S: u64 = 180;
pub const REQUEST_FILE_TRIGGER: usize = 8;
/// How long an idle request compaction pass waits before checking again when nothing is due.
pub const REQUEST_IDLE_CHECK_S: u64 = 1_800;
/// An open hour's compacts merge together once this many have piled up, so an hour that is
/// still receiving windows keeps a bounded file count instead of one compact per trigger.
pub const COMPACT_TRIGGER: usize = 8;
pub const VCPU_STOP_MS: u64 = 300;
pub const MAX_EXECUTION_SOURCE_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_EXECUTION_ROWS: u64 = 500_000;
pub const HEAP_STOP_MIB: u32 = 76;
pub const LINEAR_MEMORY_STOP_BYTES: u64 = 92 * 1024 * 1024;
/// Window files of at most this many rows are decoded and rewritten together. Copied as they
/// are, each keeps its own row group, and those groups' footer entries fill a compact's
/// footer limit long before its byte target.
pub const MERGE_SOURCE_ROWS: u64 = 2048;
/// Rows rewritten into one row group, which bounds the encode work a pass adds.
pub const MERGE_GROUP_ROWS: u64 = 4096;
/// Calls held back for the watermark bump (with one retry) and the state write.
const COMMIT_RESERVE: u32 = 10;
/// Calls that persist a pass's progress after its last source read: the checkpoint PUT and the
/// final state write, which records it. A job that can't also complete in the same pass commits
/// in a later one, so source reads need not hold [`COMMIT_RESERVE`].
const CHECKPOINT_CALLS: u32 = 2;
/// How long a handed-on lease outlasts the wall time its turn's next pass may still use.
const HANDOFF_MARGIN_S: u64 = 5;
/// The wall time the maintenance stage needs left to chain another pass
/// (`MIN_COMPACT_PASS_WALL`); with less, a pass releases its lease instead of handing it on.
const HANDOFF_MIN_WALL_S: u64 = 5;
const MAX_DELETES: usize = 1000;
const MAX_STATE_BYTES: usize = 512 * 1024;
/// Fresh reads a read-back makes at most while the KV API still shows the value its write
/// replaced, and the pause before each read past the first two.
const READ_BACK_READS: u32 = 4;
const READ_BACK_WAIT_MS: u64 = 400;
/// What a read-back read can cost beyond the pass's tail: a fresh read that retries once, and the
/// write it recovers.
const READ_BACK_CALLS: u32 = 3;
/// A state write the pass's calls could not confirm: nothing was written over another writer,
/// and the next pass reads the state afresh.
const STATE_BUDGET: &str = "compact_state_budget";
/// A state write that lost its CAS while every read still showed the value the pass's own last
/// landed write replaced: the KV API lagging past the read-back, not another writer. Nothing was
/// written over the landed state, so the pass stops with more pending and a later pass, once the
/// landed lease lapses, redoes whatever this write would have recorded.
const STATE_LAG: &str = "compact_state_lag";
const LEASE_ABORT: &str = "compact_lease_abort";
const STALE_CONFIRMATION: &str = "admin_state_confirmation_stale";

/// The window files a pass merges. Each has its own state record, so a lease or job held on one
/// never stalls another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dataset {
    Request,
    /// One of [`RUM_TABLES`].
    Rum(&'static str),
}

impl Dataset {
    pub fn rum(table: &str) -> Option<Self> {
        RUM_TABLES
            .into_iter()
            .find(|t| *t == table)
            .map(Dataset::Rum)
    }

    pub fn state_key(self) -> &'static str {
        match self {
            Dataset::Request => STATE_KEY,
            Dataset::Rum(table) => {
                let at = RUM_TABLES.iter().position(|t| *t == table).unwrap_or(1);
                RUM_STATE_KEYS[at]
            }
        }
    }

    fn root(self, service: &crate::admin::Service) -> String {
        match self {
            Dataset::Request => processed_prefix(service),
            Dataset::Rum(table) => format!("{}processed/rum/{table}/", super::scope(service)),
        }
    }

    fn caller(self) -> &'static str {
        match self {
            Dataset::Request => "worker:request_compact",
            Dataset::Rum(_) => "worker:rum_compact",
        }
    }
}

/// Per-table sequence map for `ingest:rum:watermark` after committing `outputs`.
pub(crate) fn next_rum_table_seqs(
    prev: Option<&Value>,
    outputs: &[super::worker::Output],
) -> Value {
    let mut seqs = serde_json::Map::new();
    for table in RUM_TABLES {
        let prev_seq = prev
            .and_then(|v| v[RUM_TABLE_SEQS_FIELD][table].as_u64())
            .unwrap_or(0);
        let prefix = format!("processed/rum/{table}/");
        let nested = format!("/{prefix}");
        let touched = outputs
            .iter()
            .any(|o| o.key.starts_with(&prefix) || o.key.contains(&nested));
        seqs.insert(table.to_owned(), (prev_seq + u64::from(touched)).into());
    }
    Value::Object(seqs)
}

/// Table-specific wake marker read from `ingest:rum:watermark`'s [`RUM_TABLE_SEQS_FIELD`].
/// Returns `None` when the field is absent or the table sequence is `0`.
pub fn rum_table_marker(table: &str, watermark: Option<&crate::admin::Record>) -> Option<String> {
    let seq = watermark?.value[RUM_TABLE_SEQS_FIELD][table].as_u64()?;
    (seq > 0).then(|| format!("seq:{seq}"))
}

/// Whether a RUM table's state (`None` when it has none yet) asks for a pass at `now`.
pub fn rum_due(state: Option<&Value>, rum_watermark_gen: Option<&str>, now: u64) -> bool {
    let Some(value) = state else { return true };
    State::deserialize(value).map_or(true, |state| {
        let grace_due = state
            .queue
            .iter()
            .any(|queued| queued.at.saturating_add(DELETE_GRACE_S) <= now);
        state.job.is_some()
            || state.upload.is_some()
            || state.list_after.is_some()
            || grace_due
            || !state.rum_scanned
            || state.rum_watermark_gen.as_deref() != rum_watermark_gen
            || state.rum_recheck_at.is_some_and(|at| at <= now)
    })
}

/// Effective byte target for live worker passes, capping configured sizes at [`MAX_COMPACT_BYTES`].
fn worker_target_bytes(configured: Option<u64>) -> Option<u64> {
    configured.map(|target| target.min(MAX_COMPACT_BYTES))
}

/// Effective byte target for day-level compaction, capping configured sizes at [`MAX_DAY_COMPACT_BYTES`].
fn worker_day_target_bytes(configured: Option<u64>) -> Option<u64> {
    configured.map(|target| target.min(MAX_DAY_COMPACT_BYTES))
}

pub(super) fn handle_authorized_worker<R: Runtime>(
    runtime: &R,
    request: &crate::http::Request,
    started: std::time::Instant,
) -> crate::http::Response {
    let calls_at_start = runtime.admin_remaining_calls();
    let response = |value: Value| worker_reply(runtime, calls_at_start, started, value);
    let body: Value = match request.json() {
        Ok(body) => body,
        Err(_) => return crate::http::Response::new(400, "Invalid request").private(),
    };
    let service: crate::admin::Service = match Deserialize::deserialize(&body["service"]) {
        Ok(service) => service,
        Err(_) => return crate::http::Response::new(400, "Invalid service").private(),
    };
    if !super::retention::safe_scope(&super::scope(&service))
        || !crate::admin::valid_bucket(&service.fos_bucket)
        || !crate::catalog::is_valid_fos_region(service.fos_region.as_str())
        || !service.compaction.valid()
    {
        return crate::http::Response::new(400, "Invalid service").private();
    }
    let configured = service.compaction.target_bytes();
    let maintenance = body["maintenance"].as_str();
    let rum_tables = if maintenance == Some("rum_compact") {
        if let Some(tables_value) = body.get("tables") {
            match parse_rum_tables(tables_value) {
                Some(tables) => Some(tables),
                None => return crate::http::Response::new(400, "Invalid table").private(),
            }
        } else {
            None
        }
    } else {
        None
    };
    let Some(target) = worker_target_bytes(configured) else {
        if let Some(tables) = rum_tables {
            let batch = BatchReport {
                reports: tables
                    .into_iter()
                    .map(|table| TableReport::ok(table, Report::default()))
                    .collect(),
                ..BatchReport::default()
            };
            return batch_response(&batch, response);
        }
        return response(serde_json::json!({"status":"ok","report":Report::default()}));
    };
    let day_target = worker_day_target_bytes(configured).unwrap_or(MAX_DAY_COMPACT_BYTES);
    let Some((access_key, secret_key)) = crate::admin::fos_credentials(runtime, &service) else {
        return response(serde_json::json!({"status":"error","error":"credentials_unavailable"}));
    };
    let cdn_key = match runtime.secret("cdn_key") {
        Ok(Some(key)) if !key.is_empty() => key,
        _ => return response(serde_json::json!({"status":"error","error":"cdn_key_unavailable"})),
    };
    // A chained pass stops within the maintenance stage's remaining `wall_ms`: the storage helpers
    // stop at `WALL_STOP` after `started`, so backdating it shortens (never extends) the pass.
    let wall_stop = super::storage::WALL_STOP;
    let pass_started = body["wall_ms"].as_u64().map_or(started, |ms| {
        let wall = std::time::Duration::from_millis(ms).min(wall_stop);
        started.checked_sub(wall_stop - wall).unwrap_or(started)
    });
    let store = Store {
        runtime,
        service: &service,
        access_key,
        secret_key,
        started: pass_started,
        vcpu_start: 0,
    };
    let turn = body["turn"].as_str().zip(body["pass"].as_u64());
    let turn = turn.map(|(id, pass)| Turn {
        id,
        pass: pass as u32,
        last: body["last"].as_bool().unwrap_or(true),
    });
    if let Some(tables) = rum_tables {
        if let Some(usage) = runtime.usage_agg() {
            usage.set_caller(Dataset::Rum(tables[0]).caller());
        }
        return match compact_rum_batch(&store, &cdn_key, target, day_target, 1, turn, &tables) {
            Ok(batch) => batch_response(&batch, response),
            Err(error) => response(serde_json::json!({"status":"error","error":error})),
        };
    }
    let dataset = match maintenance {
        Some("rum_compact") => match body["table"].as_str().and_then(Dataset::rum) {
            Some(dataset) => dataset,
            None => return crate::http::Response::new(400, "Invalid table").private(),
        },
        _ => Dataset::Request,
    };
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller(dataset.caller());
    }
    match compact_pass_inner(&store, &cdn_key, target, day_target, 1, turn, dataset) {
        Ok(report) => response(serde_json::json!({"status":"ok","report":report})),
        Err(error) => response(serde_json::json!({"status":"error","error":error})),
    }
}

fn parse_rum_tables(value: &Value) -> Option<Vec<&'static str>> {
    let entries = value.as_array()?;
    if entries.is_empty() {
        return None;
    }
    let mut tables = Vec::with_capacity(entries.len());
    for entry in entries {
        let name = entry.as_str()?;
        let Some(Dataset::Rum(canonical)) = Dataset::rum(name) else {
            return None;
        };
        if !tables.contains(&canonical) {
            tables.push(canonical);
        }
    }
    Some(tables)
}

fn batch_response(
    batch: &BatchReport,
    response: impl FnOnce(Value) -> crate::http::Response,
) -> crate::http::Response {
    match serde_json::to_value(batch) {
        Ok(mut value) => {
            value["status"] = "ok".into();
            response(value)
        }
        Err(error) => response(serde_json::json!({"status":"error","error":error.to_string()})),
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompactedFile {
    pub key: String,
    pub bytes: u64,
    pub at: u64,
}

fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Report {
    pub compacts: u32,
    pub sources: u64,
    pub rows: u64,
    pub bytes_written: u64,
    pub deleted: u64,
    pub failed: u64,
    pub more_pending: bool,
    pub errors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_files: Vec<CompactedFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted_files: Vec<compact::DeletedOpsFile>,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub read_backs: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub read_back_retries: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub state_lag_events: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub cas_conflicts: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub bloom_written: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub sources_skipped: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub session_seg_built: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub session_seg_already_built: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub session_seg_skipped: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub session_seg_deferred: u32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub session_seg_skip_reasons: BTreeMap<String, u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub session_seg_defer_reasons: BTreeMap<String, u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_at: Option<u64>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct TableReport {
    pub table: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<Report>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl TableReport {
    pub fn ok(table: &str, report: Report) -> Self {
        Self {
            table: table.to_owned(),
            status: "ok".into(),
            report: Some(report),
            error: None,
        }
    }

    fn err(table: &str, error: String) -> Self {
        Self {
            table: table.to_owned(),
            status: "error".into(),
            report: None,
            error: Some(error),
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct BatchReport {
    pub reports: Vec<TableReport>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub remaining_tables: Vec<String>,
    pub more_pending: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopClassification<'a> {
    LeaseHeld,
    LeaseConflict,
    StateLag,
    Other(&'a str),
}

impl StopClassification<'_> {
    pub fn blocks_pass_chain(self) -> bool {
        matches!(self, Self::LeaseHeld | Self::LeaseConflict | Self::StateLag)
    }
}

impl Report {
    pub fn stop_classification(&self) -> Option<StopClassification<'_>> {
        self.stopped.as_deref().map(|stopped| match stopped {
            "lease_held" => StopClassification::LeaseHeld,
            "lease_conflict" => StopClassification::LeaseConflict,
            "state_lag" => StopClassification::StateLag,
            other => StopClassification::Other(other),
        })
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Queued {
    pub compact: String,
    pub keys: Vec<String>,
    pub at: u64,
    #[serde(default)]
    pub bytes: u64,
    #[serde(default)]
    pub sizes: Vec<u64>,
    #[serde(default)]
    pub compact_bytes: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub etag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<super::file_metadata::Metadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footer_len: Option<u64>,
}

impl Queued {
    fn output_bytes(&self) -> u64 {
        if self.compact_bytes == 0 {
            self.bytes
        } else {
            self.compact_bytes
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Upload {
    pub key: String,
    pub id: String,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct State {
    #[serde(default)]
    pub state_epoch: u8,
    /// RUM: the hour a scan starting afresh lists from (all retained hours when unset).
    pub next_hour: Option<i64>,
    #[serde(default)]
    pub queue: Vec<Queued>,
    #[serde(default)]
    pub upload: Option<Upload>,
    /// Windows that can't join their neighbours (schema or row-count mismatch).
    #[serde(default)]
    pub skip: Vec<String>,
    #[serde(default)]
    pub job: Option<Job>,
    #[serde(default)]
    pub lease_until: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    /// RUM: where the scan in progress resumes its listing.
    #[serde(default)]
    pub list_after: Option<String>,
    #[serde(default)]
    pub context: Vec<String>,
    #[serde(default)]
    pub work_cleanup: Vec<String>,
    #[serde(default)]
    pub catalog_cursor: Option<String>,
    #[serde(default)]
    pub catalog_to: Option<i64>,
    #[serde(default)]
    pub catalog_objects: Vec<Object>,
    #[serde(default)]
    pub catalog_generation: Option<u64>,
    #[serde(default)]
    pub catalog_carry: Vec<Object>,
    #[serde(default)]
    pub catalog_open_hour: Option<i64>,
    #[serde(default)]
    pub catalog_open_day: Option<i64>,
    /// Request compaction: closed days whose every hour is clean at this day-index key.
    #[serde(default)]
    pub clean_days: BTreeMap<i64, String>,
    /// Request compaction: closed hours with no remaining compaction work at this head generation.
    #[serde(default)]
    pub clean_hours: BTreeMap<i64, u64>,
    /// Request compaction: `target` byte size for which `clean_days` / `clean_hours` were recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clean_target: Option<u64>,
    /// Request compaction: hours completed by the current catalog page awaiting processing.
    #[serde(default)]
    pub catalog_completed_hours: BTreeMap<i64, u64>,
    /// Request compaction: `(day, day_index_key)` visited by the current catalog walk.
    #[serde(default)]
    pub catalog_day_keys: BTreeMap<i64, String>,
    #[serde(default)]
    pub group_limit: usize,
    /// The maintenance turn pass the lease was handed on to, as `turn:pass`. That pass takes
    /// over the lease without writing it again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<String>,
    /// RUM: when the table next needs a pass (see [`rum_due`]).
    #[serde(default)]
    pub next_check: u64,
    /// RUM: whether at least one full scan has completed.
    #[serde(default)]
    pub rum_scanned: bool,
    /// RUM: per-table wake marker observed at the start of the last completed scan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rum_watermark_gen: Option<String>,
    /// RUM: per-table wake marker observed when the in-progress scan started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rum_scan_watermark_gen: Option<String>,
    /// RUM: earliest timestamp at which skipped/open-hour files seen during scanning may become eligible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rum_recheck_at: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub heap_byte_limit: u64,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub split_sources_once: usize,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub catalog_from: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub backfill_scan: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub last_compaction_gen: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_compaction_id: Option<String>,
    /// Request compaction: closed hours with a matching or deterministically skipped `session_segments` digest16.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub session_seg_built: BTreeMap<i64, String>,
    /// Request compaction: closed hours awaiting `session_segments` build or retry, decoupled from
    /// `clean_days` / `clean_hours` so budget or transient I/O defers never wipe clean-scan caches.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub session_seg_pending: BTreeSet<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    version: u32,
    sources: Vec<Candidate>,
    upload: Upload,
    next: usize,
    etags: Vec<String>,
    checkpoint: Option<String>,
    complete: bool,
    bytes: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    etag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<super::file_metadata::Metadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    footer_len: Option<u64>,
    #[serde(default)]
    aborting: bool,
    #[serde(default)]
    copying: Option<SourceCopy>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct SourceCopy {
    footer: String,
    data_end: u64,
    group: usize,
    copied: u64,
    start: u64,
    length: u64,
    started: bool,
}

struct Run<'s, 'a, R: Runtime> {
    store: &'s Store<'a, R>,
    cdn_key: &'s str,
    dataset: Dataset,
    root: String,
    /// RUM: every key listed in the hour being merged, which a new compact's tags must not name
    /// unless it is one of its sources.
    hour_keys: Vec<String>,
    target: u64,
    day_target: u64,
    tail: u32,
    now: u64,
    state: State,
    generation: Option<String>,
    /// The state this pass last wrote, to recognise its own write behind a lagging read.
    saved: Option<Value>,
    /// The value `saved` replaced (at first, the value the pass read), which a lagging read
    /// still shows; any other value is another writer's.
    replaced: Option<Value>,
    /// Whether the last read-back's last read still showed `replaced`.
    lag_seen: bool,
    report: Report,
    changed: bool,
    bump: bool,
    /// vCPU spent restoring a resumed job's checkpoint, exempt from [`VCPU_STOP_MS`].
    restore_vcpu: u64,
    /// RUM: per-table wake marker derived from `ingest:rum:watermark` at the start of this pass.
    rum_watermark_gen: Option<String>,
    /// RUM: initial `ingest:rum:watermark` record reused by `RumPublication::read_with_watermark`.
    rum_watermark: Option<Option<crate::admin::Record>>,
    /// RUM: cached `RumPublication::uncommitted()` reused across hours and batched tables.
    rum_uncommitted: Option<Option<String>>,
    /// RUM: earliest hour pushed into closing with >= 2 compacts during this pass.
    rum_revisit_hour: Option<i64>,
    /// Request: `ingest:watermark` catalog generation read at the start of this pass.
    watermark_gen: Option<u64>,
    /// Request: day epochs present in `ingest:watermark` at the start of this pass.
    watermark_days: BTreeSet<i64>,
    /// Request: earliest timestamp at which open-hour files seen during scanning may become eligible.
    request_recheck_at: Option<u64>,
    /// Transient closed-hour candidates gathered during `scan()` for non-blocking `session_segments` builds.
    session_seg_candidates: Vec<(i64, Vec<Object>)>,
    lease_held: bool,
    lease_secs: u64,
}

/// One bounded compaction pass: abort a stale upload, delete sources past the grace, then merge
/// closed hours from the cursor while calls, wall time and vCPU allow.
pub fn request_compact<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    target: u64,
    tail: u32,
) -> Result<Report, String> {
    request_compact_pass(store, cdn_key, target, tail, None)
}

/// A pass's place in a maintenance turn's chain of passes.
#[derive(Debug, Clone, Copy)]
pub struct Turn<'a> {
    pub id: &'a str,
    /// Numbered from 1.
    pub pass: u32,
    /// Whether the turn chains no pass after this one.
    pub last: bool,
}

/// Reads `key` past the edge cache. The KV API now and then answers 200 with a body cut short;
/// one more read clears that before the pass gives up.
fn read_fresh<R: Runtime>(
    runtime: &R,
    key: &str,
    token: &str,
) -> Result<Option<crate::admin::Record>, String> {
    match runtime.admin_get_fresh(key, token) {
        Err(error)
            if matches!(
                error.as_str(),
                "backend_json_invalid" | "backend_body_unavailable"
            ) =>
        {
            runtime.admin_get_fresh(key, token)
        }
        result => result,
    }
}

fn is_transient_state_write_error(error: &str) -> bool {
    matches!(
        error,
        "admin_state_write_failed" | "backend_deadline" | "admin_state_cas_rate_limited"
    )
}

fn read_state<R: Runtime>(
    runtime: &R,
    key: &str,
    token: &str,
) -> Result<(Option<crate::admin::Record>, State), String> {
    let parse = |record: &Option<crate::admin::Record>| {
        record
            .as_ref()
            .map(|r| State::deserialize(&r.value))
            .transpose()
            .map(Option::unwrap_or_default)
    };
    let record = read_fresh(runtime, key, token)?;
    if let Ok(state) = parse(&record) {
        return Ok((record, state));
    }
    let record = read_fresh(runtime, key, token)?;
    let state = parse(&record).map_err(|_| "compact_state_invalid".to_owned())?;
    Ok((record, state))
}

/// [`request_compact`] as one of a maintenance turn's passes.
pub fn request_compact_pass<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    target: u64,
    tail: u32,
    turn: Option<Turn<'_>>,
) -> Result<Report, String> {
    compact_pass(store, cdn_key, target, tail, turn, Dataset::Request)
}

/// One bounded pass over `dataset`. A pass that leaves work for the turn's next pass hands it
/// the lease in its final state write, so the next pass needn't write the state just to take the
/// lease (a paced KV write, ~1 s live).
pub fn compact_pass<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    target: u64,
    tail: u32,
    turn: Option<Turn<'_>>,
    dataset: Dataset,
) -> Result<Report, String> {
    compact_pass_inner(
        store,
        cdn_key,
        target,
        target.min(MAX_DAY_COMPACT_BYTES),
        tail,
        turn,
        dataset,
    )
}

struct RumBatchContext {
    token: String,
    watermark: Option<crate::admin::Record>,
    uncommitted: Option<Option<String>>,
}

fn execution_limit_stop<R: Runtime>(
    store: &Store<'_, R>,
    tail: u32,
    calls: u32,
) -> Option<&'static str> {
    if store.runtime.admin_remaining_calls() < tail + COMMIT_RESERVE + calls {
        Some("call_budget")
    } else if !store.within_wall() {
        Some("wall_limit")
    } else if store.vcpu_ms() >= VCPU_STOP_MS {
        Some("vcpu_limit")
    } else if store
        .runtime
        .heap_mib()
        .is_some_and(|heap| heap >= HEAP_STOP_MIB)
        || store
            .runtime
            .linear_memory_high_water_bytes()
            .is_some_and(|bytes| bytes >= LINEAR_MEMORY_STOP_BYTES)
    {
        Some("heap_limit")
    } else {
        None
    }
}

fn is_execution_resource_stop(stopped: Option<&str>) -> bool {
    matches!(
        stopped,
        Some("call_budget" | "wall_limit" | "vcpu_limit" | "heap_limit")
    )
}

/// Runs multiple due RUM tables inside one worker execution, sharing the execution's token,
/// `ingest:rum:watermark` read, cached `RumPublication::uncommitted()`, and `VCPU_STOP_MS` budget.
/// Stops cleanly between tables whenever remaining calls, wall time, vCPU, or memory cannot
/// safely admit the next table, returning unattempted tables in `remaining_tables`.
pub fn compact_rum_batch<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    target: u64,
    day_target: u64,
    tail: u32,
    turn: Option<Turn<'_>>,
    tables: &[&str],
) -> Result<BatchReport, String> {
    if tables.is_empty() {
        return Err("compact_dataset_invalid".into());
    }
    let mut canonical = Vec::with_capacity(tables.len());
    for table in tables {
        let Some(Dataset::Rum(name)) = Dataset::rum(table) else {
            return Err("compact_dataset_invalid".into());
        };
        if !canonical.contains(&name) {
            canonical.push(name);
        }
    }
    let mut batch = BatchReport {
        reports: Vec::with_capacity(canonical.len()),
        ..BatchReport::default()
    };
    if store.service.data_reset.is_some() {
        batch.reports = canonical
            .into_iter()
            .map(|table| {
                TableReport::ok(
                    table,
                    Report {
                        stopped: Some("data_reset".into()),
                        ..Report::default()
                    },
                )
            })
            .collect();
        return Ok(batch);
    }
    let runtime = store.runtime;
    let token = runtime
        .secret(&store.service.fastly_token_ref)?
        .filter(|token| !token.is_empty())
        .ok_or("fastly_token_missing")?;
    let watermark = runtime.admin_get(&watermark_key(super::rum::STREAM))?;
    // All tables in this batch share a single VCPU_STOP_MS budget captured after startup reads.
    let batch_store = Store {
        runtime,
        service: store.service,
        access_key: store.access_key.clone(),
        secret_key: store.secret_key.clone(),
        started: store.started,
        vcpu_start: runtime.vcpu_ms(),
    };
    let mut ctx = RumBatchContext {
        token,
        watermark,
        uncommitted: None,
    };
    for (i, table) in canonical.iter().enumerate() {
        let wall_left =
            super::storage::WALL_STOP.saturating_sub(runtime.admin_elapsed(batch_store.started));
        let stop = if i > 0 && wall_left < std::time::Duration::from_secs(HANDOFF_MIN_WALL_S) {
            Some("wall_limit")
        } else {
            execution_limit_stop(&batch_store, tail, 4)
        };
        if let Some(stop) = stop {
            batch.remaining_tables = canonical[i..].iter().map(|t| (*t).to_owned()).collect();
            batch.more_pending = true;
            batch.stopped = Some(stop.into());
            break;
        }
        let turn_id = turn.map(|t| format!("{}:{table}", t.id));
        let table_turn = turn.zip(turn_id.as_deref()).map(|(t, id)| Turn {
            id,
            pass: t.pass,
            // Later tables in this batch may rotate ahead on the next pass, so only the final
            // table can safely keep a pass-pinned lease handoff.
            last: t.last || i + 1 < canonical.len(),
        });
        match compact_dataset_pass(
            &batch_store,
            cdn_key,
            target,
            day_target,
            tail,
            table_turn,
            Dataset::Rum(table),
            Some(&mut ctx),
        ) {
            Ok(report) => {
                let resource_stop = is_execution_resource_stop(report.stopped.as_deref())
                    .then(|| report.stopped.clone())
                    .flatten();
                batch.more_pending |= report.more_pending;
                batch.reports.push(TableReport::ok(table, report));
                if let Some(stop) = resource_stop {
                    if i + 1 < canonical.len() {
                        batch.remaining_tables =
                            canonical[i + 1..].iter().map(|t| (*t).to_owned()).collect();
                        batch.more_pending = true;
                        batch.stopped = Some(stop);
                        break;
                    }
                }
            }
            Err(error) => {
                batch.reports.push(TableReport::err(table, error));
            }
        }
    }
    Ok(batch)
}

fn compact_pass_inner<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    target: u64,
    day_target: u64,
    tail: u32,
    turn: Option<Turn<'_>>,
    dataset: Dataset,
) -> Result<Report, String> {
    compact_dataset_pass(
        store, cdn_key, target, day_target, tail, turn, dataset, None,
    )
}

#[allow(clippy::too_many_arguments)]
fn compact_dataset_pass<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    target: u64,
    day_target: u64,
    tail: u32,
    turn: Option<Turn<'_>>,
    dataset: Dataset,
    rum_ctx: Option<&mut RumBatchContext>,
) -> Result<Report, String> {
    let runtime = store.runtime;
    let now = runtime.now();
    let rum = matches!(dataset, Dataset::Rum(_));
    if let Dataset::Rum(table) = dataset {
        if Dataset::rum(table).is_none() {
            return Err("compact_dataset_invalid".into());
        }
        // Delete Data removes RUM files written before its reset; a compact of them written
        // meanwhile would bring their rows back.
        if store.service.data_reset.is_some() {
            return Ok(Report {
                stopped: Some("data_reset".into()),
                ..Report::default()
            });
        }
    }
    let token = match rum_ctx.as_deref() {
        Some(ctx) => ctx.token.clone(),
        None => runtime
            .secret(&store.service.fastly_token_ref)?
            .filter(|token| !token.is_empty())
            .ok_or("fastly_token_missing")?,
    };
    let state_key = dataset.state_key();
    let mut initial = read_state(runtime, state_key, &token);
    if initial.as_ref().is_err_and(|e| e == STALE_CONFIRMATION) {
        if runtime.admin_remaining_calls() >= tail + READ_BACK_CALLS {
            runtime.admin_wait(READ_BACK_WAIT_MS);
            initial = read_state(runtime, state_key, &token);
        }
        if initial.as_ref().is_err_and(|e| e == STALE_CONFIRMATION) {
            return Ok(Report {
                more_pending: true,
                stopped: Some("state_lag".into()),
                ..Report::default()
            });
        }
    }
    let (record, state) = initial?;
    let (watermark, rum_watermark, rum_watermark_gen) = if let Dataset::Rum(table) = dataset {
        let wm = match rum_ctx.as_deref() {
            Some(ctx) => ctx.watermark.clone(),
            None => runtime.admin_get(&watermark_key(super::rum::STREAM))?,
        };
        let marker = rum_table_marker(table, wm.as_ref());
        (None, Some(wm), marker)
    } else {
        (runtime.admin_get(WATERMARK_KEY)?, None, None)
    };
    // [`VCPU_STOP_MS`] bounds the pass's own work. Live workers have spent 45-60 ms on startup
    // and these state reads by now, so counting from the execution start admits nothing.
    let watermark_head = watermark
        .as_ref()
        .and_then(|r| super::catalog::head(&r.value).ok());
    let watermark_gen = watermark_head.as_ref().map(|h| h.generation);
    let watermark_compaction_due = watermark_head.as_ref().map(|h| h.compaction_due);
    let watermark_days = watermark_head
        .as_ref()
        .map(|h| h.days.keys().copied().collect())
        .unwrap_or_default();
    let vcpu_start = if rum_ctx.is_some() {
        store.vcpu_start
    } else {
        runtime.vcpu_ms()
    };
    let store = &Store {
        runtime,
        service: store.service,
        access_key: store.access_key.clone(),
        secret_key: store.secret_key.clone(),
        started: store.started,
        vcpu_start,
    };
    let rum_uncommitted = rum_ctx.as_deref().and_then(|ctx| ctx.uncommitted.clone());
    let mut run = Run {
        store,
        cdn_key,
        dataset,
        root: dataset.root(store.service),
        hour_keys: Vec::new(),
        target,
        day_target,
        tail,
        now,
        state,
        replaced: record.as_ref().map(|r| without_written_ms(r.value.clone())),
        generation: record.map(|r| r.generation),
        saved: None,
        lag_seen: false,
        report: Report::default(),
        changed: false,
        bump: false,
        restore_vcpu: 0,
        rum_watermark_gen,
        rum_watermark,
        rum_uncommitted,
        rum_revisit_hour: None,
        watermark_gen,
        watermark_days,
        request_recheck_at: None,
        session_seg_candidates: Vec::new(),
        lease_held: false,
        lease_secs: if turn.is_some() { 35 } else { 70 },
    };
    let result = execute_compact_run(
        &mut run,
        watermark,
        watermark_head.as_ref(),
        watermark_gen,
        watermark_compaction_due,
        turn,
        rum,
    );
    if let Some(ctx) = rum_ctx {
        if ctx.uncommitted.is_none() {
            ctx.uncommitted = run.rum_uncommitted.take();
        }
    }
    result
}

fn execute_compact_run<R: Runtime>(
    run: &mut Run<'_, '_, R>,
    mut watermark: Option<crate::admin::Record>,
    watermark_head: Option<&super::catalog::Head>,
    watermark_gen: Option<u64>,
    watermark_compaction_due: Option<bool>,
    turn: Option<Turn<'_>>,
    rum: bool,
) -> Result<Report, String> {
    let store = run.store;
    let runtime = store.runtime;
    let now = run.now;
    let tail = run.tail;
    // Only the final state write sets a handoff, so a stale read can't show one meant for this
    // pass: an earlier pass's handoff names an earlier pass.
    let handed = run.state.lease_until > now
        && turn.is_some_and(|turn| {
            run.state.handoff.as_deref() == Some(&format!("{}:{}", turn.id, turn.pass))
        });
    if run.state.lease_until > now && !handed {
        run.report.more_pending = true;
        run.report.stopped = Some("lease_held".into());
        return Ok(std::mem::take(&mut run.report));
    }
    if let Some(stop) = run.limit_stop(4) {
        run.report.more_pending = true;
        run.report.stopped = Some(stop.into());
        return Ok(std::mem::take(&mut run.report));
    }
    if rum
        && !handed
        && run.state.job.is_none()
        && run.state.upload.is_none()
        && run.state.work_cleanup.is_empty()
        && run.state.queue.is_empty()
        && !run.rum_scan_due()
    {
        return Ok(std::mem::take(&mut run.report));
    }
    let had_state_record = run.replaced.is_some();
    let initial_state = had_state_record
        .then(|| serde_json::to_value(&run.state))
        .transpose()
        .map_err(|e| e.to_string())?;
    run.lease_held = handed;
    if handed {
        run.state.handoff = None;
    }
    if let (false, Some(head)) = (rum, watermark_head) {
        run.recover_last_compaction(head);
    }
    if run.state.upload.is_some() {
        match run.ensure_lease() {
            Err(error) if error == LEASE_ABORT => return Ok(std::mem::take(&mut run.report)),
            result => result?,
        }
        if let Some(upload) = run.state.upload.take() {
            run.changed = true;
            if let Err(error) = store.multipart_abort(&upload.key, &upload.id) {
                run.report.errors.push(error);
                run.state.upload = Some(upload);
            }
        }
    }
    match run.drain() {
        Err(error) if error == LEASE_ABORT => return Ok(std::mem::take(&mut run.report)),
        result => result?,
    }
    if !rum && run.state.state_epoch < STATE_EPOCH {
        match run.ensure_lease() {
            Err(error) if error == LEASE_ABORT => return Ok(std::mem::take(&mut run.report)),
            result => result?,
        }
        if run.state.state_epoch == 0 && run.state.clean_target == Some(MAX_COMPACT_BYTES) {
            run.state.group_limit = 0;
            run.state.skip.retain(|key| !key.contains("/window="));
        }
        // Clear scan-skip caches once so installs that marked days/hours clean before
        // multi-hour session_segments building backfill missing closed hours.
        run.state.clean_days.clear();
        run.state.clean_hours.clear();
        if run.state.job.is_none() {
            run.state.catalog_objects.clear();
            run.state.catalog_carry.clear();
            run.state.catalog_cursor = None;
            run.state.catalog_to = None;
            run.state.catalog_from = 0;
            run.state.catalog_completed_hours.clear();
            run.state.catalog_open_hour = None;
            run.state.catalog_open_day = None;
            run.state.catalog_day_keys.clear();
            run.state.catalog_generation = None;
            run.state.backfill_scan = false;
        }
        run.state.state_epoch = STATE_EPOCH;
        run.changed = true;
    }
    // An in-flight ingest plan does not block a new job: compaction reads only committed
    // catalog files and publishes by watermark CAS, and the plan's commit re-reads the watermark
    // (or retries on `source_index_base_mismatch`), so both publications land.
    let mut pending = Vec::new();
    let mut rum_did_scan = false;
    let scanned = if run.state.job.is_some() {
        run.ensure_lease()
            .and_then(|()| run.resume_job(&mut pending))
    } else if rum && !run.rum_scan_due() {
        Ok(())
    } else {
        run.scan(watermark.as_ref()).map(|found| {
            pending = found;
            rum_did_scan = rum;
        })
    };
    match scanned {
        Err(error) if error == LEASE_ABORT => return Ok(std::mem::take(&mut run.report)),
        Err(error) if error == STATE_LAG => {
            // Nothing this pass merged is published yet; the next pass resumes the landed job.
            run.report.compacts = 0;
            run.report.sources = 0;
            run.report.rows = 0;
            run.report.more_pending = true;
            run.report.stopped = Some("state_lag".into());
            return Ok(std::mem::take(&mut run.report));
        }
        result => result?,
    }
    if run.bump && rum {
        // RUM readers list the folder itself, so the compact is published once it exists.
        if let Dataset::Rum(table) = run.dataset {
            let _ = store
                .runtime
                .core_cache_purge(&rum_raw_list_surrogate(&store.service.service_id, table));
        }
        run.report
            .created_files
            .extend(pending.iter().map(|q| CompactedFile {
                key: q.compact.clone(),
                bytes: q.output_bytes(),
                at: q.at,
            }));
        run.state.queue.extend(pending);
        run.finish_job();
        run.changed = true;
    } else if run.bump {
        let (committed, new_catalog_gen, new_commit_id) =
            match commit_watermark(store, watermark.take(), &mut pending, tail + 2) {
                Ok((new, committed_gen, committed_id)) => {
                    if new {
                        run.report
                            .created_files
                            .extend(pending.iter().map(|q| CompactedFile {
                                key: q.compact.clone(),
                                bytes: q.output_bytes(),
                                at: q.at,
                            }));
                    } else {
                        run.report.compacts = 0;
                        run.report.sources = 0;
                        run.report.rows = 0;
                    }
                    (true, committed_gen, committed_id)
                }
                Err(error) if error == "catalog_prepare_pending" => {
                    run.report.more_pending = true;
                    run.report.compacts = 0;
                    run.report.sources = 0;
                    run.report.rows = 0;
                    (false, None, None)
                }
                Err(error) if error == "catalog_replacement_not_active" => {
                    run.report.errors.push(error);
                    run.report.compacts = 0;
                    run.report.sources = 0;
                    run.report.rows = 0;
                    if let Some(job) = run.state.job.take() {
                        if let Some(key) = job.checkpoint {
                            run.state.work_cleanup.push(key);
                        }
                        if let Some(copying) = job.copying {
                            run.state.work_cleanup.push(copying.footer);
                        }
                    }
                    // Fail closed: only queue uncommitted `pending` compacts when proven absent from the active catalog.
                    if run.remaining() > run.tail + 1 {
                        if let Ok(Some(current)) = runtime.admin_get(WATERMARK_KEY) {
                            for queued in &pending {
                                if matches!(
                                    super::catalog::is_file_published(
                                        store,
                                        &current.value,
                                        &queued.compact,
                                        run.tail,
                                    ),
                                    Ok(false)
                                ) {
                                    run.state.work_cleanup.push(queued.compact.clone());
                                }
                            }
                        }
                    }
                    run.state.catalog_objects.clear();
                    run.state.catalog_carry.clear();
                    run.state.catalog_cursor = None;
                    run.state.catalog_to = None;
                    run.state.catalog_from = 0;
                    run.state.catalog_completed_hours.clear();
                    run.state.catalog_open_hour = None;
                    run.state.catalog_open_day = None;
                    run.state.catalog_day_keys.clear();
                    run.state.backfill_scan = false;
                    run.report.more_pending = true;
                    (false, None, None)
                }
                // Ingest publishes to the same watermark several times a second, so losing both
                // CAS attempts is contention: save the finished job and let the next pass commit it.
                Err(error) if error == "compact_watermark_conflict" => {
                    run.state.lease_until = 0;
                    run.state.lease_id = None;
                    run.state.handoff = None;
                    if run.changed && run.remaining() > run.tail {
                        let value = serde_json::to_value(&run.state).map_err(|e| e.to_string())?;
                        if super::coordinator::try_json_len_bytes(&value)? > MAX_STATE_BYTES {
                            return Err("compact_state_limit".into());
                        }
                        match run.write(&value, false) {
                            Err(error) if error == STATE_BUDGET || error == STATE_LAG => {}
                            result => result?,
                        }
                    }
                    run.report.compacts = 0;
                    run.report.sources = 0;
                    run.report.rows = 0;
                    run.report.more_pending = true;
                    run.report.stopped = Some("watermark_conflict".into());
                    return Ok(std::mem::take(&mut run.report));
                }
                Err(error) => return Err(error),
            };
        if committed {
            if let Some(committed_gen) = new_catalog_gen {
                run.state.last_compaction_gen = run.state.last_compaction_gen.max(committed_gen);
            }
            if let Some(commit_id) = new_commit_id {
                run.state.last_compaction_id = Some(commit_id);
            }
            let replaced_keys: BTreeSet<&str> = pending
                .iter()
                .flat_map(|q| q.keys.iter().map(String::as_str))
                .collect();
            run.state
                .catalog_objects
                .retain(|object| !replaced_keys.contains(object.key.as_str()));
            run.state
                .catalog_carry
                .retain(|object| !replaced_keys.contains(object.key.as_str()));
            for queued in &pending {
                if super::catalog::is_day_compact(&queued.compact) {
                    if let Some((start, _)) = super::catalog::file_bounds(&queued.compact) {
                        let day = day_start(start);
                        run.state.catalog_day_keys.remove(&day);
                        run.state.clean_days.remove(&day);
                        run.state
                            .session_seg_built
                            .retain(|h, _| day_start(*h) != day);
                        run.state
                            .session_seg_pending
                            .retain(|h| day_start(*h) != day);
                    }
                } else if let Some(hour) = file_hour(&queued.compact) {
                    run.state.catalog_completed_hours.remove(&hour);
                    run.state.clean_hours.remove(&hour);
                    run.state.session_seg_built.remove(&hour);
                    run.state.session_seg_pending.remove(&hour);
                    let day = day_start(hour);
                    run.state.catalog_day_keys.remove(&day);
                    run.state.clean_days.remove(&day);
                }
            }
            let head_unchanged =
                run.watermark_gen.is_some() && run.state.catalog_generation == run.watermark_gen;
            let more_in_walk =
                !run.state.catalog_objects.is_empty() || run.state.catalog_cursor.is_some();
            if head_unchanged && more_in_walk {
                for queued in &pending {
                    run.state.catalog_objects.push(Object {
                        key: queued.compact.clone(),
                        size: queued.output_bytes(),
                        last_modified: Some(super::rfc3339(queued.at as i64)),
                    });
                }
                run.state.catalog_generation = new_catalog_gen;
            } else {
                run.state.catalog_objects.clear();
                run.state.catalog_carry.clear();
                run.state.catalog_cursor = None;
                run.state.catalog_to = None;
                run.state.catalog_from = 0;
                run.state.catalog_completed_hours.clear();
                run.state.catalog_open_hour = None;
                run.state.catalog_open_day = None;
                run.state.catalog_day_keys.clear();
                run.state.catalog_generation = None;
                run.state.backfill_scan = false;
            }
            run.state.queue.extend(pending);
            run.finish_job();
        }
        run.changed = true;
    }
    let can_build_session_segs = !rum
        && run.state.job.is_none()
        && run.report.errors.is_empty()
        && run.report.stopped.is_none()
        && run.within_limits()
        && run.remaining() > run.tail + 8;
    if can_build_session_segs {
        let mut cleared_pending = false;
        if !run.state.session_seg_pending.is_empty() {
            cleared_pending =
                hydrate_pending_session_segments(run, watermark.as_ref(), watermark_head);
        }
        if !run.session_seg_candidates.is_empty() {
            if run.report.stopped.is_none() && run.within_limits() && run.remaining() > run.tail + 8
            {
                build_session_segments(run);
            } else {
                defer_session_seg_candidates(run);
            }
        } else if !run.state.session_seg_pending.is_empty() {
            if cleared_pending
                && run.report.stopped.is_none()
                && run.within_limits()
                && run.store.vcpu_ms().saturating_sub(run.restore_vcpu)
                    < super::session_segments::build_vcpu_stop_ms()
                && run.remaining() > run.tail + 9
            {
                run.report.more_pending = true;
            } else {
                run.note_request_recheck(run.now.saturating_add(REQUEST_MIN_AGE_S));
            }
        }
    } else if !rum && !run.session_seg_candidates.is_empty() {
        defer_session_seg_candidates(run);
    }
    run.state.lease_until = 0;
    run.state.lease_id = None;
    run.state.handoff = None;
    let request_idle_next_check = if rum {
        u64::MAX
    } else {
        let grace_end = run
            .state
            .queue
            .iter()
            .map(|queued| queued.at.saturating_add(DELETE_GRACE_S))
            .min()
            .unwrap_or(u64::MAX);
        let open_day_end = run
            .watermark_days
            .iter()
            .filter(|&day| !run.state.clean_days.contains_key(day))
            .map(|&day| {
                (day.saturating_add(86_400).max(0) as u64).saturating_add(REQUEST_CLOSE_AGE_S)
            })
            .filter(|&at| at > now)
            .min()
            .unwrap_or(u64::MAX);
        grace_end
            .min(open_day_end)
            .min(run.request_recheck_at.unwrap_or(u64::MAX))
            .min(now.saturating_add(REQUEST_IDLE_CHECK_S))
    };
    if !rum
        && !run.bump
        && !run.report.more_pending
        && run.state.job.is_none()
        && run.state.catalog_to.is_none()
        && run.state.catalog_objects.is_empty()
        && run.state.catalog_cursor.is_none()
    {
        if run.state.catalog_generation == watermark_gen && watermark_gen.is_some() {
            if watermark_compaction_due == Some(true) && run.remaining() >= run.tail + 2 {
                if let Some(record) = watermark.take() {
                    let mut value = record.value;
                    let mut catalog = super::catalog::head(&value)?;
                    if run.state.catalog_generation == Some(catalog.generation)
                        && catalog.compaction_due
                    {
                        catalog.compaction_due = false;
                        catalog.next_compaction_check = request_idle_next_check;
                        value["catalog"] =
                            serde_json::to_value(catalog).map_err(|e| e.to_string())?;
                        if !runtime.admin_cas(WATERMARK_KEY, Some(&record.generation), &value)? {
                            run.report.more_pending = true;
                        }
                    }
                }
            }
        } else if run
            .state
            .catalog_generation
            .is_some_and(|s| watermark_gen.is_none_or(|w| s > w))
            && run.remaining() >= run.tail + 3
        {
            let current = runtime.admin_get(WATERMARK_KEY)?;
            if let Some(record) = current {
                let mut value = record.value;
                let mut catalog = super::catalog::head(&value)?;
                if run.state.catalog_generation == Some(catalog.generation)
                    && catalog.compaction_due
                {
                    catalog.compaction_due = false;
                    catalog.next_compaction_check = request_idle_next_check;
                    value["catalog"] = serde_json::to_value(catalog).map_err(|e| e.to_string())?;
                    if !runtime.admin_cas(WATERMARK_KEY, Some(&record.generation), &value)? {
                        run.report.more_pending = true;
                    }
                }
            }
        }
    }
    let rum_clean_scan = rum_did_scan
        && run.state.list_after.is_none()
        && run.state.job.is_none()
        && run.state.upload.is_none()
        && run.report.stopped.is_none()
        && run.report.errors.is_empty();
    if !rum_clean_scan {
        run.report.more_pending |= run.report.compacts > 0;
    }
    if rum {
        let busy = run.report.more_pending
            || run.state.job.is_some()
            || run.state.upload.is_some()
            || run.state.list_after.is_some();
        let grace_end = run
            .state
            .queue
            .iter()
            .map(|queued| queued.at.saturating_add(DELETE_GRACE_S))
            .min()
            .unwrap_or(u64::MAX);
        run.state.next_check = if busy {
            now
        } else {
            grace_end.min(run.state.rum_recheck_at.unwrap_or(u64::MAX))
        };
    } else {
        let busy = run.bump
            || run.report.more_pending
            || !run.report.errors.is_empty()
            || run.state.job.is_some()
            || run.state.upload.is_some()
            || !run.state.work_cleanup.is_empty()
            || run.state.catalog_to.is_some()
            || !run.state.catalog_objects.is_empty()
            || run.state.catalog_cursor.is_some();
        if busy {
            run.state.next_check = now;
            run.report.next_check_at = None;
        } else {
            run.state.next_check = request_idle_next_check;
            run.report.next_check_at = Some(request_idle_next_check);
        }
    }
    // The turn's next pass gets at most this pass's remaining wall time, so a handed-on lease
    // lapses soon after it, or soon after this pass if no next pass comes. Counted from this
    // pass's start instead, it could lapse mid-pass and let an overlapping turn take it.
    let left = super::storage::WALL_STOP
        .saturating_sub(runtime.admin_elapsed(store.started))
        .as_secs();
    if let Some(turn) = turn.filter(|turn| {
        run.lease_held
            && !turn.last
            && run.report.more_pending
            && run.report.errors.is_empty()
            && left >= HANDOFF_MIN_WALL_S
    }) {
        run.state.lease_until = runtime.now().saturating_add(left + HANDOFF_MARGIN_S);
        run.state.handoff = Some(format!("{}:{}", turn.id, turn.pass + 1));
    }
    let value = serde_json::to_value(&run.state).map_err(|e| e.to_string())?;
    let should_write = if !had_state_record || run.lease_held {
        true
    } else if let Some(before) = initial_state.as_ref() {
        let rum_needs_idle_next_check =
            rum && before["next_check"].as_u64().unwrap_or(0) <= now && run.state.next_check > now;
        rum_needs_idle_next_check || durable_state_differs(before, &value)
    } else {
        true
    };
    if should_write {
        if super::coordinator::try_json_len_bytes(&value)? > MAX_STATE_BYTES {
            return Err("compact_state_limit".into());
        }
        let written = if run.remaining() > run.tail {
            run.write(&value, false)
        } else {
            Err(STATE_BUDGET.into())
        };
        match written {
            Err(error) if error == STATE_BUDGET => {
                run.report.more_pending = true;
                run.report.stopped = Some("call_budget".into());
            }
            Err(error) if error == STATE_LAG || is_transient_state_write_error(&error) => {
                run.report.more_pending = true;
                run.report.stopped = Some("state_lag".into());
            }
            Err(error) if !run.lease_held && error == "compact_state_conflict" => {
                run.report.more_pending = true;
                run.report.stopped = Some("lease_conflict".into());
                run.report.lease_generation = run.generation.clone();
            }
            result => result?,
        }
    }
    Ok(std::mem::take(&mut run.report))
}

const MAX_CONSECUTIVE_SEG_IO_DEFERS: u32 = 2;
// Bound pending-hour hydration per pass so `maybe_build_hour` keeps vCPU headroom under 180 ms.
const MAX_HYDRATE_SEG_HOURS: usize = 4;
const MAX_HYDRATE_SEG_INSPECTED: usize = 24;

#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingHydration {
    Added,
    Cleared,
    Kept,
}

fn enqueue_pending_seg_hour<R: Runtime>(run: &mut Run<'_, '_, R>, hour_s: i64) -> bool {
    if run.state.session_seg_pending.insert(hour_s) {
        while run.state.session_seg_pending.len() > super::session_segments::MAX_BUILT_HOURS {
            run.state.session_seg_pending.pop_first();
        }
        run.changed = true;
        true
    } else {
        false
    }
}

fn defer_session_seg_candidates<R: Runtime>(run: &mut Run<'_, '_, R>) {
    let candidates = std::mem::take(&mut run.session_seg_candidates);
    if candidates.is_empty() {
        return;
    }
    let mut inserted_any = false;
    for (hour_s, _) in candidates {
        inserted_any |= enqueue_pending_seg_hour(run, hour_s);
    }
    if run.report.errors.is_empty() {
        if inserted_any {
            run.report.more_pending = true;
        } else {
            run.note_request_recheck(run.now.saturating_add(REQUEST_MIN_AGE_S));
        }
    }
}

fn enqueue_or_clear_pending_hour<R: Runtime>(
    run: &mut Run<'_, '_, R>,
    hour: i64,
    day_objects: &[Object],
) -> PendingHydration {
    let hour_objs = super::session_segments::hour_objects(day_objects, hour);
    if hour_objs.is_empty() {
        return if run.state.session_seg_pending.remove(&hour) {
            run.changed = true;
            PendingHydration::Cleared
        } else {
            PendingHydration::Kept
        };
    }
    let full_digest = super::session_segments::source_digest(&hour_objs);
    let d16 = super::session_segments::digest16(&full_digest);
    let skip_tag = format!("skip:{d16}");
    if matches!(
        run.state.session_seg_built.get(&hour).map(String::as_str),
        Some(existing) if existing == d16 || existing == skip_tag
    ) {
        return if run.state.session_seg_pending.remove(&hour) {
            run.changed = true;
            PendingHydration::Cleared
        } else {
            PendingHydration::Kept
        };
    }
    run.session_seg_candidates.push((hour, hour_objs));
    PendingHydration::Added
}

fn hydrate_pending_session_segments<R: Runtime>(
    run: &mut Run<'_, '_, R>,
    watermark: Option<&crate::admin::Record>,
    watermark_head: Option<&super::catalog::Head>,
) -> bool {
    let Some(head) = watermark_head else {
        return false;
    };
    let before_len = run.state.session_seg_pending.len();
    run.state
        .session_seg_pending
        .retain(|hour| head.days.contains_key(&day_start(*hour)));
    let mut cleared_any = run.state.session_seg_pending.len() != before_len;
    if cleared_any {
        run.changed = true;
    }
    let existing: BTreeSet<i64> = run.session_seg_candidates.iter().map(|(h, _)| *h).collect();
    let mut by_day: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for &hour in &run.state.session_seg_pending {
        if !existing.contains(&hour) {
            by_day.entry(day_start(hour)).or_default().push(hour);
        }
    }
    let watermark_arg = watermark.map(Some);
    // Reserve one extra call beyond `execute_compact_run`'s `tail + 8` guard so hydration doesn't
    // consume the exact call that gates `build_session_segments`.
    let reserve = run.tail + 9;
    let build_vcpu_stop_ms = super::session_segments::build_vcpu_stop_ms();
    let mut added = 0usize;
    let mut inspected = 0usize;
    let hydrate_stopped = |run: &Run<'_, '_, R>, added: usize, inspected: usize| {
        added >= MAX_HYDRATE_SEG_HOURS
            || inspected >= MAX_HYDRATE_SEG_INSPECTED
            || run.store.vcpu_ms().saturating_sub(run.restore_vcpu) >= build_vcpu_stop_ms
            || !run.within_limits()
    };
    let discovery_store = Store {
        runtime: run.store.runtime,
        service: run.store.service,
        access_key: run.store.access_key.clone(),
        secret_key: run.store.secret_key.clone(),
        started: run.store.started,
        vcpu_start: run.store.vcpu_start.saturating_add(run.restore_vcpu),
    };
    'days: for (day, hours) in by_day.into_iter().rev() {
        if run.remaining() <= reserve || hydrate_stopped(run, added, inspected) {
            break;
        }
        let fetched = if hours.len() > 1 {
            match super::catalog::discovery::page_reserving_with_watermark(
                &discovery_store,
                day,
                day + 86_400,
                false,
                false,
                None,
                reserve,
                &BTreeMap::new(),
                &BTreeMap::new(),
                watermark_arg,
            ) {
                Ok(page) if page.next.is_none() => Some(page),
                Ok(_) => None,
                Err(_) => {
                    if let Some(&newest) = hours.last() {
                        record_seg_defer(run, newest, super::session_segments::DeferReason::Io);
                    }
                    run.note_request_recheck(run.now.saturating_add(REQUEST_MIN_AGE_S));
                    break;
                }
            }
        } else {
            None
        };
        if let Some(page) = fetched {
            let day_objects: Vec<Object> = page
                .files
                .into_iter()
                .map(|file| Object {
                    key: file["key"].as_str().unwrap_or_default().to_owned(),
                    size: file["size"].as_u64().unwrap_or(0),
                    last_modified: file["committed_at"].as_str().map(str::to_owned),
                })
                .collect();
            for hour in hours.into_iter().rev() {
                if hydrate_stopped(run, added, inspected) {
                    break 'days;
                }
                inspected += 1;
                match enqueue_or_clear_pending_hour(run, hour, &day_objects) {
                    PendingHydration::Added => added += 1,
                    PendingHydration::Cleared => cleared_any = true,
                    PendingHydration::Kept => {}
                }
            }
        } else {
            for hour in hours.into_iter().rev() {
                if run.remaining() <= reserve || hydrate_stopped(run, added, inspected) {
                    break 'days;
                }
                let page = match super::catalog::discovery::page_reserving_with_watermark(
                    &discovery_store,
                    hour,
                    hour + 3600,
                    false,
                    false,
                    None,
                    reserve,
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    watermark_arg,
                ) {
                    Ok(page) => page,
                    Err(_) => {
                        record_seg_defer(run, hour, super::session_segments::DeferReason::Io);
                        run.note_request_recheck(run.now.saturating_add(REQUEST_MIN_AGE_S));
                        return cleared_any;
                    }
                };
                if page.next.is_some() {
                    if page.files.len() < super::api::FILES_PAGE {
                        run.note_request_recheck(run.now.saturating_add(REQUEST_MIN_AGE_S));
                        return cleared_any;
                    }
                    continue;
                }
                let hour_day_objects: Vec<Object> = page
                    .files
                    .into_iter()
                    .map(|file| Object {
                        key: file["key"].as_str().unwrap_or_default().to_owned(),
                        size: file["size"].as_u64().unwrap_or(0),
                        last_modified: file["committed_at"].as_str().map(str::to_owned),
                    })
                    .collect();
                inspected += 1;
                match enqueue_or_clear_pending_hour(run, hour, &hour_day_objects) {
                    PendingHydration::Added => added += 1,
                    PendingHydration::Cleared => cleared_any = true,
                    PendingHydration::Kept => {}
                }
            }
        }
    }
    cleared_any
}

fn record_seg_defer<R: Runtime>(
    run: &mut Run<'_, '_, R>,
    hour_s: i64,
    reason: super::session_segments::DeferReason,
) {
    run.report.session_seg_deferred += 1;
    *run.report
        .session_seg_defer_reasons
        .entry(reason.as_str().to_owned())
        .or_insert(0) += 1;
    enqueue_pending_seg_hour(run, hour_s);
}

fn build_session_segments<R: Runtime>(run: &mut Run<'_, '_, R>) {
    let mut candidates = std::mem::take(&mut run.session_seg_candidates);
    if candidates.is_empty() {
        return;
    }
    candidates.sort_unstable_by_key(|(h, _)| std::cmp::Reverse(*h));
    let mut settled_progress = false;
    let mut deferred_any = false;
    let mut consecutive_io_defers = 0u32;
    let mut stop_reason: Option<super::session_segments::DeferReason> = None;

    for (hour_s, hour_objs) in candidates {
        if let Some(reason) = stop_reason {
            record_seg_defer(run, hour_s, reason);
            deferred_any = true;
            continue;
        }
        if run.remaining() <= run.tail + 8 {
            let reason = super::session_segments::DeferReason::Calls;
            stop_reason = Some(reason);
            record_seg_defer(run, hour_s, reason);
            deferred_any = true;
            continue;
        }
        if let Some(limit) = run.exceeded() {
            let reason = match limit {
                "wall_limit" => super::session_segments::DeferReason::Wall,
                "vcpu_limit" => super::session_segments::DeferReason::Vcpu,
                _ => super::session_segments::DeferReason::Heap,
            };
            stop_reason = Some(reason);
            record_seg_defer(run, hour_s, reason);
            deferred_any = true;
            continue;
        }
        match super::session_segments::maybe_build_hour(
            run.store,
            run.cdn_key,
            hour_s,
            &hour_objs,
            run.tail + 2,
            run.restore_vcpu,
        ) {
            super::session_segments::HourBuildResult::Built { digest16 } => {
                run.state.session_seg_built.insert(hour_s, digest16);
                run.state.session_seg_pending.remove(&hour_s);
                run.report.session_seg_built += 1;
                run.changed = true;
                settled_progress = true;
                consecutive_io_defers = 0;
            }
            super::session_segments::HourBuildResult::AlreadyBuilt { digest16 } => {
                run.state.session_seg_built.insert(hour_s, digest16);
                run.state.session_seg_pending.remove(&hour_s);
                run.report.session_seg_already_built += 1;
                run.changed = true;
                settled_progress = true;
                consecutive_io_defers = 0;
            }
            super::session_segments::HourBuildResult::Skipped { digest16, reason } => {
                run.state
                    .session_seg_built
                    .insert(hour_s, format!("skip:{digest16}"));
                run.state.session_seg_pending.remove(&hour_s);
                run.report.session_seg_skipped += 1;
                *run.report
                    .session_seg_skip_reasons
                    .entry(reason.as_str().to_owned())
                    .or_insert(0) += 1;
                run.changed = true;
                settled_progress = true;
                consecutive_io_defers = 0;
            }
            super::session_segments::HourBuildResult::Deferred { reason } => {
                record_seg_defer(run, hour_s, reason);
                deferred_any = true;
                if reason == super::session_segments::DeferReason::Calls {
                    // One large hour exceeding remaining calls shouldn't block smaller hours.
                    consecutive_io_defers = 0;
                } else if reason.is_resource_limit() {
                    stop_reason = Some(reason);
                } else {
                    consecutive_io_defers += 1;
                    if consecutive_io_defers >= MAX_CONSECUTIVE_SEG_IO_DEFERS {
                        stop_reason = Some(reason);
                    }
                }
            }
        }
        while run.state.session_seg_built.len() > super::session_segments::MAX_BUILT_HOURS {
            run.state.session_seg_built.pop_first();
        }
    }
    if settled_progress && (deferred_any || !run.state.session_seg_pending.is_empty()) {
        run.report.more_pending = true;
    } else if deferred_any {
        run.note_request_recheck(run.now.saturating_add(REQUEST_MIN_AGE_S));
    }
}

fn without_written_ms(mut value: Value) -> Value {
    if let Some(map) = value.as_object_mut() {
        map.remove("_kv_written_ms");
    }
    value
}

fn durable_state_differs(before: &Value, after: &Value) -> bool {
    let (Some(a), Some(b)) = (before.as_object(), after.as_object()) else {
        return before != after;
    };
    a.iter()
        .filter(|(k, _)| k.as_str() != "next_check")
        .any(|(k, v)| b.get(k) != Some(v))
        || b.keys()
            .any(|k| k.as_str() != "next_check" && !a.contains_key(k))
}

fn compaction_commit_id<'a>(
    at: u64,
    file_keys: impl IntoIterator<Item = &'a str>,
    replaces: &BTreeSet<String>,
) -> String {
    let mut keys: Vec<&str> = file_keys.into_iter().collect();
    keys.sort_unstable();
    let payload = serde_json::json!({
        "at": at,
        "files": keys,
        "replaces": replaces,
    });
    compute_common::crypto::sha256_hex(&serde_json::to_vec(&payload).unwrap_or_default())
}

fn commit_watermark<R: Runtime>(
    store: &Store<'_, R>,
    mut watermark: Option<crate::admin::Record>,
    pending: &mut [Queued],
    reserve: u32,
) -> Result<(bool, Option<u64>, Option<String>), String> {
    let runtime = store.runtime;
    for _ in 0..2 {
        let prev = watermark.as_ref().map(|r| &r.value);
        let catalog = super::catalog::head(prev.unwrap_or(&Value::Null))?;
        if let Some(receipt) = &catalog.last_compaction {
            let sources = pending
                .iter()
                .flat_map(|queued| queued.keys.iter().cloned())
                .collect::<BTreeSet<_>>();
            if receipt.replaces == sources
                && receipt.files.len() == pending.len()
                && pending.iter().all(|queued| {
                    receipt.files.iter().any(|file| {
                        file.key == queued.compact && file.bytes == queued.output_bytes()
                    })
                })
            {
                let commit_id = compaction_commit_id(
                    receipt.at,
                    receipt.files.iter().map(|file| file.key.as_str()),
                    &receipt.replaces,
                );
                for queued in pending.iter_mut() {
                    queued.at = receipt.at;
                }
                return Ok((false, Some(catalog.generation), Some(commit_id)));
            }
        }
        let value = bump_manifest_gen(
            prev,
            prev.cloned().unwrap_or(Value::Object(Default::default())),
        );
        let files = pending
            .iter()
            .map(|queued| {
                let name = compact::parse_compact_name(&queued.compact);
                super::worker::Output {
                    key: queued.compact.clone(),
                    rows: name.map_or(0, |name| name.rows),
                    bytes: queued.output_bytes(),
                    md5: queued.etag.clone(),
                    metadata: queued.metadata.clone(),
                    footer_len: queued.footer_len,
                }
            })
            .collect::<Vec<_>>();
        let replaces = pending
            .iter()
            .flat_map(|q| q.keys.iter().cloned())
            .collect::<Vec<_>>();
        let value = super::catalog::prepare_reserving(
            store,
            &value,
            "compaction",
            "",
            &files,
            &[],
            &[],
            &replaces,
            reserve,
        )?;
        let committed_gen = value["catalog"]["generation"].as_u64();
        let generation = watermark.as_ref().map(|r| r.generation.as_str());
        if runtime.admin_cas(WATERMARK_KEY, generation, &value)? {
            let at = value["catalog"]["last_compaction"]["at"]
                .as_u64()
                .ok_or("compact_publication_receipt_invalid")?;
            let replaces_set: BTreeSet<String> = replaces.into_iter().collect();
            let commit_id =
                compaction_commit_id(at, files.iter().map(|f| f.key.as_str()), &replaces_set);
            for queued in pending.iter_mut() {
                queued.at = at;
            }
            return Ok((true, committed_gen, Some(commit_id)));
        }
        watermark = runtime.admin_get(WATERMARK_KEY)?;
    }
    Err("compact_watermark_conflict".into())
}

pub(super) fn mtime(object: &Object) -> Option<u64> {
    let at = object.last_modified.as_deref()?;
    let at =
        time::OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339).ok()?;
    u64::try_from(at.unix_timestamp()).ok()
}

/// The hour a window or compact file's name places it in.
fn file_hour(key: &str) -> Option<i64> {
    let start = match parse_processed(key) {
        Some(name) => name.start,
        None => i64::try_from(compact::parse_compact_name(key)?.a).ok()?,
    };
    Some(start - start.rem_euclid(3600))
}

fn remaining_bloom_hashes(writer: &checkpoint::Writer) -> usize {
    let used: usize = writer
        .bloom_hashes
        .iter()
        .map(|rg| rg.values().map(Vec::len).sum::<usize>())
        .sum();
    checkpoint::MAX_TOTAL_BLOOM_HASHES.saturating_sub(used)
}

fn extract_source_bloom_hashes(
    writer: &checkpoint::Writer,
    bytes: &Bytes,
    metadata: &ParquetMetaData,
    extract_bloom: bool,
) -> Vec<BTreeMap<String, Vec<u64>>> {
    let rgs = metadata.num_row_groups();
    if !extract_bloom
        || rgs == 0
        || rgs > crate::ingest::bloom_sidecar::MAX_O2BF_ROW_GROUPS
        || writer.metadata().num_row_groups() + rgs
            > crate::ingest::bloom_sidecar::MAX_O2BF_ROW_GROUPS
    {
        return Vec::new();
    }
    let remaining = remaining_bloom_hashes(writer);
    if remaining == 0 {
        return Vec::new();
    }
    crate::ingest::bloom_sidecar::extract_bf_hashes_with_metadata_capped(
        bytes.clone(),
        metadata,
        remaining,
    )
}

/// Appends merged window files as one sorted row group, or each as it is when they are a lone
/// single group or don't rewrite to the same schema, row count and at most their bytes. An
/// error carries how many of them were appended before it.
fn append_merged(
    writer: &mut checkpoint::Writer,
    merge: &[(Bytes, Arc<ParquetMetaData>)],
    extract_bloom: bool,
) -> Result<(), (usize, String)> {
    let single = merge.len() == 1 && merge[0].1.num_row_groups() <= 1;
    let can_rewrite_bloom = extract_bloom
        && writer.metadata().num_row_groups() < crate::ingest::bloom_sidecar::MAX_O2BF_ROW_GROUPS;
    let remaining = if can_rewrite_bloom {
        remaining_bloom_hashes(writer)
    } else {
        0
    };
    if let Some((bytes, metadata, bf_hashes)) = (!single)
        .then(|| rewrite(merge, can_rewrite_bloom && remaining > 0, remaining))
        .flatten()
    {
        if writer.accepts(&metadata) {
            return writer
                .append(&bytes, &metadata, bf_hashes)
                .map_err(|error| (0, error));
        }
    }
    for (appended, (bytes, metadata)) in merge.iter().enumerate() {
        let bf_hashes = extract_source_bloom_hashes(writer, bytes, metadata, extract_bloom);
        writer
            .append(bytes, metadata, bf_hashes)
            .map_err(|error| (appended, error))?;
    }
    Ok(())
}

#[allow(clippy::type_complexity)]
fn rewrite(
    merge: &[(Bytes, Arc<ParquetMetaData>)],
    extract_bloom: bool,
    max_bloom_hashes: usize,
) -> Option<(Bytes, ParquetMetaData, Vec<BTreeMap<String, Vec<u64>>>)> {
    use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
    let mut batches = Vec::new();
    for (bytes, metadata) in merge {
        let arrow_meta = ArrowReaderMetadata::try_new(metadata.clone(), Default::default()).ok()?;
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(bytes.clone(), arrow_meta)
            .build()
            .ok()?;
        for batch in reader {
            batches.push(batch.ok()?);
        }
    }
    // The window writer's sort handles only the types window files are written with.
    let supported = |field: &arrow_schema::FieldRef| {
        use arrow_schema::{DataType, TimeUnit};
        matches!(
            field.data_type(),
            DataType::Utf8
                | DataType::Int64
                | DataType::Int32
                | DataType::Float64
                | DataType::Boolean
                | DataType::Timestamp(TimeUnit::Millisecond, _)
        )
    };
    if !batches.first()?.schema().fields().iter().all(supported) {
        return None;
    }
    let kv_metadata = merge[0]
        .1
        .file_metadata()
        .key_value_metadata()
        .map(|kv| {
            kv.iter()
                .filter(|kv| kv.key != parquet::arrow::ARROW_SCHEMA_META_KEY)
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let batch_refs: Vec<_> = batches.iter().collect();
    let (bytes, metadata) =
        super::convert::write_sorted_with_metadata(&batch_refs, kv_metadata).ok()?;
    drop(batch_refs);
    let bytes = Bytes::from(bytes);
    let rows: u64 = merge
        .iter()
        .map(|(_, m)| m.file_metadata().num_rows() as u64)
        .sum();
    let input: usize = merge.iter().map(|(b, _)| b.len()).sum();
    if metadata.file_metadata().num_rows() as u64 == rows
        && metadata.num_row_groups() == 1
        && bytes.len() <= input
    {
        let bf_hashes = if extract_bloom && max_bloom_hashes > 0 {
            vec![
                crate::ingest::bloom_sidecar::extract_bf_hashes_from_batches_capped(
                    &batches,
                    max_bloom_hashes,
                ),
            ]
        } else {
            Vec::new()
        };
        Some((bytes, metadata, bf_hashes))
    } else {
        None
    }
}

/// The footer share of a group's input: a compact carries one row group per merged input.
fn source_weight(key: &str) -> usize {
    compact::parse_compact_name(key).map_or(1, |name| name.sources.max(1) as usize)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Candidate {
    key: String,
    start: i64,
    end: i64,
    rows: u64,
    size: u64,
}

enum Outcome {
    /// The first `n` sources were merged, or the first was skipped (`n` = 1, nothing written).
    Consumed(usize),
    /// The hour can't continue in this run.
    Stop,
}

impl<R: Runtime> Run<'_, '_, R> {
    fn save(&mut self) -> Result<(), String> {
        let value = serde_json::to_value(&self.state).map_err(|e| e.to_string())?;
        if super::coordinator::try_json_len_bytes(&value)? > MAX_STATE_BYTES {
            return Err("compact_state_limit".into());
        }
        self.write(&value, true)
    }

    /// Writes the state over the pass's generation. KV has no write that returns the new
    /// generation, and a fresh read can still show the value this write replaced; a generation
    /// taken from that read would fail the pass's next write against its own state. So a write
    /// is read back until it shows, and a conflict whose current value is the pass's own last
    /// write takes that generation and retries once. A lost CAS whose current value is this very
    /// write landed anyway: a KV insert whose first attempt errors after landing is retried
    /// against the generation it replaced. Any other value is another writer's.
    fn write(&mut self, value: &Value, read_back: bool) -> Result<(), String> {
        let runtime = self.store.runtime;
        let key = self.dataset.state_key();
        let mut confirmed = false;
        let (written, mut known_gen) =
            runtime.admin_cas_gen(key, self.generation.as_deref(), value)?;
        if !written {
            self.report.cas_conflicts += 1;
            let recovered = match self.saved.clone() {
                Some(own) => {
                    if !self.read_back(&own)? {
                        false
                    } else {
                        let (retried, retry_gen) =
                            runtime.admin_cas_gen(key, self.generation.as_deref(), value)?;
                        if retried {
                            known_gen = retry_gen;
                            true
                        } else {
                            self.report.cas_conflicts += 1;
                            false
                        }
                    }
                }
                None => false,
            };
            if !recovered {
                let tried = self.generation.clone();
                confirmed = match self.read_back(value) {
                    Err(error) if error == STATE_BUDGET => false,
                    result => result?,
                };
                if !confirmed {
                    self.generation = tried;
                    if self.saved.is_some() && self.lag_seen {
                        return Err(STATE_LAG.into());
                    }
                    return Err("compact_state_conflict".into());
                }
            }
        }
        if let Some(new_gen) = known_gen {
            self.generation = Some(new_gen);
            confirmed = true;
        }
        self.replaced = self.saved.replace(value.clone()).or(self.replaced.take());
        if read_back && !confirmed {
            // The write landed; a later write that finds its generation stale recovers it.
            match self.read_back(value) {
                Err(error) if error == STATE_BUDGET => {}
                result => {
                    result?;
                }
            }
        }
        Ok(())
    }

    /// Reads the state until it shows `expected` (twice), taking the generation read. A read that
    /// still shows the value `expected` replaced means the KV API lags the write, which can last
    /// past a second, so reading goes on after a pause, up to [`READ_BACK_READS`] reads while
    /// the commit reserve stays affordable. A read the pass can't afford ends it with
    /// [`STATE_BUDGET`].
    fn read_back(&mut self, expected: &Value) -> Result<bool, String> {
        self.report.read_backs += 1;
        let runtime = self.store.runtime;
        let token = runtime
            .secret(&self.store.service.fastly_token_ref)?
            .filter(|token| !token.is_empty())
            .ok_or("fastly_token_missing")?;
        let mut lagging = false;
        self.lag_seen = false;
        for read in 0..READ_BACK_READS {
            if read >= 2 {
                if !lagging || !self.affordable(1) {
                    break;
                }
                self.report.read_back_retries += 1;
                runtime.admin_wait(READ_BACK_WAIT_MS);
            }
            if self.remaining() < self.tail + READ_BACK_CALLS {
                return Err(STATE_BUDGET.into());
            }
            let record = match read_fresh(runtime, self.dataset.state_key(), &token) {
                Err(error) if error == STALE_CONFIRMATION => {
                    // Never adopt the rejected generation, even for the next CAS.
                    lagging = true;
                    self.lag_seen = true;
                    self.report.state_lag_events += 1;
                    continue;
                }
                result => result?,
            };
            self.generation = record.as_ref().map(|r| r.generation.clone());
            let Some(value) = record.map(|r| without_written_ms(r.value)) else {
                return Ok(false);
            };
            if &value == expected {
                return Ok(true);
            }
            lagging = self.replaced.as_ref() == Some(&value);
            self.lag_seen = lagging;
            if lagging {
                self.report.state_lag_events += 1;
            }
        }
        Ok(false)
    }
    fn remaining(&self) -> u32 {
        self.store.runtime.admin_remaining_calls()
    }

    fn affordable(&self, calls: u32) -> bool {
        self.remaining() >= self.tail + COMMIT_RESERVE + calls
    }

    /// Whether `calls` more still leave room to checkpoint the job and save the state.
    fn checkpointable(&self, calls: u32) -> bool {
        self.remaining() >= self.tail + CHECKPOINT_CALLS + calls
    }

    /// Clears a job whose compact is published, leaving its checkpoint to be cleaned up.
    fn finish_job(&mut self) {
        if self.state.job.as_ref().is_some_and(|job| job.complete) {
            if let Some(key) = self.state.job.take().and_then(|job| job.checkpoint) {
                self.state.work_cleanup.push(key);
            }
        }
    }

    fn ensure_lease(&mut self) -> Result<(), String> {
        if self.lease_held {
            return Ok(());
        }
        let runtime = self.store.runtime;
        let prev_lease_id = self.state.lease_id.take();
        let prev_lease_until = self.state.lease_until;
        let prev_handoff = self.state.handoff.take();
        // Two contenders can compute the same expiry. Only our own landed CAS
        // may be recovered by value after an ambiguous write.
        self.state.lease_id = Some(hex::encode(&runtime.random()?[..16]));
        self.state.lease_until = runtime.now().saturating_add(self.lease_secs);
        match self.save() {
            Ok(()) => {
                self.lease_held = true;
                Ok(())
            }
            Err(error)
                if error == "compact_state_conflict"
                    || error == STATE_LAG
                    || error == STATE_BUDGET
                    || is_transient_state_write_error(&error) =>
            {
                self.state.lease_id = prev_lease_id;
                self.state.lease_until = prev_lease_until;
                self.state.handoff = prev_handoff;
                self.report.more_pending = true;
                self.report.stopped = Some(
                    if error == "compact_state_conflict" {
                        "lease_conflict"
                    } else if error == STATE_BUDGET {
                        "call_budget"
                    } else {
                        "state_lag"
                    }
                    .into(),
                );
                self.report.lease_generation = self.generation.clone();
                Err(LEASE_ABORT.into())
            }
            Err(error) => {
                self.state.lease_id = prev_lease_id;
                self.state.lease_until = prev_lease_until;
                self.state.handoff = prev_handoff;
                Err(error)
            }
        }
    }

    fn recover_last_compaction(&mut self, head: &super::catalog::Head) {
        let Some(receipt) = head.last_compaction.as_ref() else {
            return;
        };
        if head.generation <= self.state.last_compaction_gen || receipt.replaces.is_empty() {
            return;
        }
        let Some(file) = receipt.files.first() else {
            return;
        };
        let commit_id = compaction_commit_id(
            receipt.at,
            receipt.files.iter().map(|file| file.key.as_str()),
            &receipt.replaces,
        );
        if self.state.last_compaction_id.as_deref() == Some(commit_id.as_str()) {
            return;
        }
        let mut recovered = false;
        if !self
            .state
            .queue
            .iter()
            .any(|queued| queued.compact == file.key)
        {
            let job_matches = self.state.job.as_ref().is_some_and(|job| {
                receipt.files.len() == 1
                    && job.upload.key == file.key
                    && job
                        .sources
                        .iter()
                        .map(|c| c.key.as_str())
                        .collect::<BTreeSet<&str>>()
                        == receipt
                            .replaces
                            .iter()
                            .map(String::as_str)
                            .collect::<BTreeSet<&str>>()
            });
            let matched_job = if job_matches {
                self.state.job.take()
            } else {
                None
            };
            let queued = if let Some(job) = matched_job {
                if let Some(cp) = job.checkpoint {
                    self.state.work_cleanup.push(cp);
                }
                if let Some(copying) = job.copying {
                    self.state.work_cleanup.push(copying.footer);
                }
                let bytes = job.sources.iter().map(|c| c.size).sum();
                let sizes = job.sources.iter().map(|c| c.size).collect();
                let keys = job.sources.into_iter().map(|c| c.key).collect();
                Queued {
                    compact: file.key.clone(),
                    keys,
                    at: receipt.at,
                    bytes,
                    sizes,
                    compact_bytes: if job.bytes > 0 { job.bytes } else { file.bytes },
                    etag: if !job.etag.is_empty() {
                        job.etag
                    } else {
                        file.md5.clone()
                    },
                    metadata: job.metadata,
                    footer_len: job.footer_len.or(file.footer_len),
                }
            } else {
                Queued {
                    compact: file.key.clone(),
                    keys: receipt.replaces.iter().cloned().collect(),
                    at: receipt.at,
                    bytes: 0,
                    sizes: Vec::new(),
                    compact_bytes: file.bytes,
                    etag: file.md5.clone(),
                    metadata: None,
                    footer_len: file.footer_len,
                }
            };
            self.state.queue.push(queued);
            recovered = true;
        }
        if recovered {
            self.state.catalog_objects.clear();
            self.state.catalog_carry.clear();
            self.state.catalog_cursor = None;
            self.state.catalog_to = None;
            self.state.catalog_from = 0;
            self.state.catalog_completed_hours.clear();
            self.state.catalog_open_hour = None;
            self.state.catalog_open_day = None;
            self.state.catalog_day_keys.clear();
            self.state.catalog_generation = None;
            self.state.backfill_scan = false;
        }
        self.state.last_compaction_gen = self.state.last_compaction_gen.max(head.generation);
        self.state.last_compaction_id = Some(commit_id);
        self.changed = true;
    }

    fn drain(&mut self) -> Result<(), String> {
        if !self.state.work_cleanup.is_empty() && self.affordable(1) && self.within_limits() {
            self.ensure_lease()?;
            let start = self.state.work_cleanup.len().saturating_sub(4);
            let keys: Vec<String> = self.state.work_cleanup[start..].to_vec();
            match self.store.delete_objects(&keys) {
                Ok(result) => {
                    let deleted: BTreeSet<&String> = result.deleted.iter().collect();
                    if !deleted.is_empty() {
                        self.state.work_cleanup.retain(|k| !deleted.contains(k));
                        self.changed = true;
                    }
                }
                Err(error) => self.report.errors.push(error),
            }
        }
        // A RUM compact merged from compacts hides them, not their sources: each of them goes
        // only once its own queued sources are gone.
        let compacts: BTreeSet<&String> = match self.dataset {
            Dataset::Rum(_) => self.state.queue.iter().map(|q| &q.compact).collect(),
            Dataset::Request => BTreeSet::new(),
        };
        let mut due = Vec::new();
        let mut keys = Vec::new();
        for (index, queued) in self.state.queue.iter().enumerate() {
            if queued.at + DELETE_GRACE_S <= self.now
                && keys.len() + queued.keys.len() <= MAX_DELETES
                && !queued.keys.iter().any(|key| compacts.contains(key))
            {
                due.push(index);
                keys.extend(queued.keys.iter().cloned());
            }
        }
        if due.is_empty() || !self.affordable(1) {
            return Ok(());
        }
        self.ensure_lease()?;
        if let Some(usage) = self.store.runtime.usage_agg() {
            usage.forget_sizes(&keys);
        }
        let exact: BTreeMap<String, u64> = due
            .iter()
            .flat_map(|&index| {
                let queued = &self.state.queue[index];
                queued
                    .keys
                    .iter()
                    .cloned()
                    .zip(queued.sizes.iter().copied())
            })
            .collect();
        let result = match self.store.delete_objects(&keys) {
            Ok(result) => result,
            Err(error) => {
                self.report.errors.push(error);
                return Ok(());
            }
        };
        let exact_at: BTreeMap<String, u64> = due
            .iter()
            .flat_map(|&index| {
                let queued = &self.state.queue[index];
                queued.keys.iter().cloned().map(|k| (k, queued.at))
            })
            .collect();
        self.report.deleted += result.deleted.len() as u64;
        self.report.failed += result.failed.len() as u64;
        self.report
            .deleted_keys
            .extend(result.deleted.iter().cloned());
        for key in &result.deleted {
            if let Some(&bytes) = exact.get(key) {
                let fallback = exact_at.get(key).copied().unwrap_or(self.now);
                let created_at = compact::parse_compact_name(key)
                    .map(|c| c.a)
                    .or_else(|| {
                        parse_processed(key).and_then(|name| u64::try_from(name.start).ok())
                    })
                    .unwrap_or(fallback);
                self.report.deleted_files.push(compact::DeletedOpsFile {
                    key: key.clone(),
                    bytes,
                    created_at,
                });
            }
        }
        if let (Some(usage), Some(first)) = (self.store.runtime.usage_agg(), result.deleted.first())
        {
            if result.failed.is_empty()
                && due.iter().all(|&index| {
                    let queued = &self.state.queue[index];
                    queued.sizes.len() == queued.keys.len()
                })
            {
                usage.record_deleted_bytes(
                    first,
                    due.iter().map(|&index| self.state.queue[index].bytes).sum(),
                );
            } else if result.deleted.iter().all(|key| exact.contains_key(key)) {
                usage
                    .record_deleted_bytes(first, result.deleted.iter().map(|key| exact[key]).sum());
            } else {
                usage.note_sizes(
                    result
                        .deleted
                        .iter()
                        .filter_map(|key| exact.get(key).map(|bytes| (key.as_str(), *bytes))),
                );
                usage.record_deleted(&result.deleted);
            }
        }
        let failed: BTreeSet<&String> = result.failed.iter().collect();
        for index in due.into_iter().rev() {
            let queued = &mut self.state.queue[index];
            let mut retained_sizes = Vec::new();
            queued.keys = queued
                .keys
                .drain(..)
                .enumerate()
                .filter_map(|(position, key)| {
                    if !failed.contains(&key) {
                        return None;
                    }
                    if let Some(size) = queued.sizes.get(position) {
                        retained_sizes.push(*size);
                    }
                    Some(key)
                })
                .collect();
            if retained_sizes.len() != queued.keys.len() {
                retained_sizes.clear();
            }
            queued.sizes = retained_sizes;
            queued.bytes = queued.sizes.iter().sum();
            if queued.keys.is_empty() {
                self.state.queue.remove(index);
            }
        }
        self.changed = true;
        Ok(())
    }

    fn within_limits(&self) -> bool {
        self.exceeded().is_none()
    }

    fn exceeded(&self) -> Option<&'static str> {
        if !self.store.within_wall() {
            Some("wall_limit")
        } else if self.store.vcpu_ms().saturating_sub(self.restore_vcpu) >= VCPU_STOP_MS {
            Some("vcpu_limit")
        } else if self
            .store
            .runtime
            .heap_mib()
            .is_some_and(|heap| heap >= HEAP_STOP_MIB)
            || self
                .store
                .runtime
                .linear_memory_high_water_bytes()
                .is_some_and(|bytes| bytes >= LINEAR_MEMORY_STOP_BYTES)
        {
            Some("heap_limit")
        } else {
            None
        }
    }

    /// Why the pass can't start more work needing `calls`, if it can't.
    fn limit_stop(&self, calls: u32) -> Option<&'static str> {
        if self.affordable(calls) {
            self.exceeded()
        } else {
            Some("call_budget")
        }
    }

    /// Only the pinned committed catalog may supply request compaction inputs.
    fn scan(&mut self, watermark: Option<&crate::admin::Record>) -> Result<Vec<Queued>, String> {
        if let Dataset::Rum(_) = self.dataset {
            return self.rum_scan();
        }
        if self.state.clean_target != Some(self.target) {
            self.state.clean_days.clear();
            self.state.clean_hours.clear();
            self.state.clean_target = Some(self.target);
            self.changed = true;
        }
        let mut reuse_watermark = self.state.catalog_cursor.is_none();
        let mut pending = Vec::new();
        loop {
            if let Some(stop) = self.limit_stop(4) {
                self.report.more_pending = true;
                self.report.stopped.get_or_insert_with(|| stop.into());
                break;
            }
            let mut page_stop: Option<&'static str> = None;
            if self.state.catalog_objects.is_empty() {
                if self.state.catalog_cursor.is_none() {
                    let recent_from = day_start((self.now as i64).saturating_sub(86_400)).max(0);
                    let has_recent_days = self
                        .watermark_days
                        .iter()
                        .any(|&d| d >= recent_from && !self.state.clean_days.contains_key(&d));
                    let has_older_unclean_days = self
                        .watermark_days
                        .iter()
                        .any(|&d| d < recent_from && !self.state.clean_days.contains_key(&d));
                    self.state.catalog_from = if !self.state.backfill_scan
                        && recent_from > 0
                        && has_recent_days
                        && has_older_unclean_days
                    {
                        recent_from
                    } else {
                        0
                    };
                }
                let to = *self.state.catalog_to.get_or_insert(i64::MAX);
                let skip_hours: BTreeMap<i64, u64> = self
                    .state
                    .clean_hours
                    .iter()
                    .filter(|(&hour, _)| {
                        let day = day_start(hour);
                        let closed = (day + 86_400).saturating_add(REQUEST_CLOSE_AGE_S as i64)
                            <= self.now as i64;
                        !closed || self.state.clean_days.contains_key(&day)
                    })
                    .map(|(&h, &g)| (h, g))
                    .collect();
                let prev_cursor = self.state.catalog_cursor.clone();
                let scan_watermark = if self.state.catalog_cursor.is_none()
                    && std::mem::take(&mut reuse_watermark)
                {
                    Some(watermark)
                } else {
                    None
                };
                let page = match super::catalog::discovery::page_reserving_with_watermark(
                    self.store,
                    self.state.catalog_from,
                    to,
                    false,
                    false,
                    self.state.catalog_cursor.as_deref(),
                    self.tail + COMMIT_RESERVE,
                    &self.state.clean_days,
                    &skip_hours,
                    scan_watermark,
                ) {
                    Ok(page) => page,
                    Err(error) if error == "catalog_cursor_expired" => {
                        self.state.catalog_cursor = None;
                        self.state.catalog_to = None;
                        self.state.catalog_from = 0;
                        self.state.catalog_carry.clear();
                        self.state.catalog_open_hour = None;
                        self.state.catalog_open_day = None;
                        self.state.catalog_completed_hours.clear();
                        self.state.catalog_day_keys.clear();
                        self.state.backfill_scan = false;
                        self.changed = true;
                        self.report.more_pending = true;
                        break;
                    }
                    Err(error) => return Err(error),
                };
                page_stop = match page.stats.stop {
                    super::catalog::discovery::StopReason::Vcpu => Some("vcpu_limit"),
                    super::catalog::discovery::StopReason::Budget => Some("call_budget"),
                    _ => None,
                };
                if page_stop.is_some()
                    && prev_cursor.is_some()
                    && page.next == prev_cursor
                    && page.files.is_empty()
                    && page.clean_days.is_empty()
                    && page.completed_hours.is_empty()
                    && page.day_keys.is_empty()
                {
                    self.note_request_recheck(self.now.saturating_add(REQUEST_MIN_AGE_S));
                    break;
                }
                for (day, key) in page.clean_days {
                    if (day + 86_400).saturating_add(REQUEST_CLOSE_AGE_S as i64) <= self.now as i64
                    {
                        self.state.clean_days.insert(day, key);
                        self.state
                            .clean_hours
                            .retain(|hour, _| *hour < day || *hour >= day + 86_400);
                    }
                }
                while self.state.clean_days.len() > 400 {
                    self.state.clean_days.pop_first();
                }
                self.state.catalog_cursor = page.next;
                self.state.catalog_open_hour = page.open_hour;
                self.state.catalog_open_day = page.open_day;
                self.state.catalog_generation = Some(page.generation);
                self.state.catalog_completed_hours = page.completed_hours;
                self.state.catalog_day_keys.extend(page.day_keys);
                self.state.catalog_objects = page
                    .files
                    .into_iter()
                    .map(|file| Object {
                        key: file["key"].as_str().unwrap_or_default().to_owned(),
                        size: file["size"].as_u64().unwrap_or(0),
                        last_modified: file["committed_at"].as_str().map(str::to_owned),
                    })
                    .collect();
                self.state
                    .catalog_objects
                    .append(&mut self.state.catalog_carry);
            }
            let object_day =
                |key: &str| super::catalog::file_bounds(key).map(|(start, _)| day_start(start));
            let mut days: BTreeMap<i64, Vec<Object>> = BTreeMap::new();
            for object in &self.state.catalog_objects {
                if let Some(day) = object_day(&object.key) {
                    days.entry(day).or_default().push(object.clone());
                }
            }
            for (day, day_objects) in days {
                let closed_day =
                    (day + 86_400).saturating_add(REQUEST_CLOSE_AGE_S as i64) <= self.now as i64;
                let mut hours: BTreeMap<i64, Vec<Object>> = BTreeMap::new();
                for object in &day_objects {
                    if !super::catalog::is_day_compact(&object.key) {
                        if let Some(hour) = file_hour(&object.key) {
                            hours.entry(hour).or_default().push(object.clone());
                        }
                    }
                }
                let mut hourly_compacted = false;
                for (hour, objects) in hours {
                    let pending_before = pending.len();
                    if !self.hour(hour, &objects, &mut pending)? {
                        self.changed = true;
                        self.report.more_pending = true;
                        return Ok(pending);
                    }
                    let compacted = pending.len() > pending_before || self.state.job.is_some();
                    hourly_compacted |= compacted;
                    if !compacted
                        && self.state.group_limit == 0
                        && self.state.heap_byte_limit == 0
                        && self.state.split_sources_once == 0
                        && self.state.catalog_open_hour != Some(hour)
                    {
                        if (hour + 3600).saturating_add(REQUEST_CLOSE_AGE_S as i64)
                            <= self.now as i64
                            && (self.state.catalog_cursor.is_none()
                                || self.state.catalog_open_day != Some(day))
                        {
                            let hour_objs =
                                super::session_segments::hour_objects(&day_objects, hour);
                            if !hour_objs.is_empty() {
                                let full_digest =
                                    super::session_segments::source_digest(&hour_objs);
                                let d16 = super::session_segments::digest16(&full_digest);
                                let skip_tag = format!("skip:{d16}");
                                if !matches!(
                                    self.state.session_seg_built.get(&hour).map(String::as_str),
                                    Some(existing) if existing == d16 || existing == skip_tag
                                ) {
                                    self.session_seg_candidates.push((hour, hour_objs));
                                }
                            }
                        }
                        if let Some(generation) = self.state.catalog_completed_hours.remove(&hour) {
                            if !closed_day
                                && (hour + 3600).saturating_add(REQUEST_CLOSE_AGE_S as i64)
                                    <= self.now as i64
                            {
                                self.state.clean_hours.insert(hour, generation);
                            }
                        }
                    } else {
                        self.state.catalog_completed_hours.remove(&hour);
                    }
                    if self.state.catalog_open_hour == Some(hour) {
                        let mut carry = objects
                            .into_iter()
                            .filter(|object| {
                                object.size < self.target
                                    && !self.state.skip.contains(&object.key)
                                    && !self
                                        .state
                                        .queue
                                        .iter()
                                        .any(|queued| queued.keys.contains(&object.key))
                                    && super::catalog::file_bounds(&object.key).is_some()
                            })
                            .collect::<Vec<_>>();
                        carry.sort_by(|a, b| a.size.cmp(&b.size).then_with(|| a.key.cmp(&b.key)));
                        carry.truncate(MAX_SOURCES);
                        self.state.catalog_carry = carry;
                    }
                    if !closed_day {
                        self.state
                            .catalog_objects
                            .retain(|object| file_hour(&object.key) != Some(hour));
                    }
                }
                if closed_day {
                    if self.state.catalog_open_day == Some(day) {
                        let mut carry = day_objects
                            .into_iter()
                            .filter(|object| {
                                object.size < self.day_target
                                    && !self.state.skip.contains(&object.key)
                                    && !self
                                        .state
                                        .queue
                                        .iter()
                                        .any(|queued| queued.keys.contains(&object.key))
                                    && super::catalog::file_bounds(&object.key).is_some()
                            })
                            .collect::<Vec<_>>();
                        carry.sort_by(|a, b| a.key.cmp(&b.key));
                        carry.truncate(500);
                        self.state.catalog_carry = carry;
                    } else if !hourly_compacted {
                        let pending_before = pending.len();
                        if !self.day(day, &day_objects, &mut pending)? {
                            self.changed = true;
                            self.report.more_pending = true;
                            return Ok(pending);
                        }
                        let day_compacted =
                            pending.len() > pending_before || self.state.job.is_some();
                        if !day_compacted
                            && self.state.group_limit == 0
                            && self.state.heap_byte_limit == 0
                            && self.state.split_sources_once == 0
                        {
                            for h_idx in 0..24i64 {
                                let hr = day + h_idx * 3600;
                                if (hr + 3600).saturating_add(REQUEST_CLOSE_AGE_S as i64)
                                    > self.now as i64
                                    || self
                                        .session_seg_candidates
                                        .iter()
                                        .any(|(seen, _)| *seen == hr)
                                {
                                    continue;
                                }
                                let hour_objs =
                                    super::session_segments::hour_objects(&day_objects, hr);
                                if !hour_objs.is_empty() {
                                    let full_digest =
                                        super::session_segments::source_digest(&hour_objs);
                                    let d16 = super::session_segments::digest16(&full_digest);
                                    let skip_tag = format!("skip:{d16}");
                                    if !matches!(
                                        self.state
                                            .session_seg_built
                                            .get(&hr)
                                            .map(String::as_str),
                                        Some(existing)
                                            if existing == d16 || existing == skip_tag
                                    ) {
                                        self.session_seg_candidates.push((hr, hour_objs));
                                    }
                                }
                            }
                            if let Some(day_key) = self.state.catalog_day_keys.remove(&day) {
                                self.state.clean_days.insert(day, day_key);
                                self.state.clean_hours.retain(|h, _| day_start(*h) != day);
                            }
                        }
                    }
                }
                self.state
                    .catalog_objects
                    .retain(|object| object_day(&object.key) != Some(day));
            }
            for (hour, generation) in std::mem::take(&mut self.state.catalog_completed_hours) {
                let day = day_start(hour);
                let closed_day =
                    (day + 86_400).saturating_add(REQUEST_CLOSE_AGE_S as i64) <= self.now as i64;
                if !closed_day
                    && self.state.catalog_open_hour != Some(hour)
                    && (hour + 3600).saturating_add(REQUEST_CLOSE_AGE_S as i64) <= self.now as i64
                {
                    self.state.clean_hours.insert(hour, generation);
                }
            }
            while self.state.clean_hours.len() > 2000 {
                self.state.clean_hours.pop_first();
            }
            self.changed = true;
            if let Some(stop) = page_stop.filter(|_| self.state.catalog_cursor.is_some()) {
                self.report.more_pending = true;
                self.report.stopped.get_or_insert_with(|| stop.into());
                break;
            }
            if self.state.catalog_cursor.is_none() {
                let finished_from = std::mem::replace(&mut self.state.catalog_from, 0);
                self.state.catalog_to = None;
                self.state.catalog_day_keys.clear();
                if pending.is_empty() && self.state.job.is_none() {
                    self.state.heap_byte_limit = 0;
                    self.state.split_sources_once = 0;
                    if self.watermark_gen.is_some()
                        && self.state.catalog_generation != self.watermark_gen
                    {
                        self.state.catalog_carry.clear();
                        self.state.catalog_completed_hours.clear();
                        self.state.catalog_open_hour = None;
                        self.state.catalog_open_day = None;
                        self.state.catalog_generation = None;
                        continue;
                    }
                    if finished_from > 0 {
                        self.state.backfill_scan = true;
                        self.state.catalog_carry.clear();
                        self.state.catalog_completed_hours.clear();
                        self.state.catalog_open_hour = None;
                        self.state.catalog_open_day = None;
                        self.state.catalog_generation = None;
                        continue;
                    }
                    self.state.backfill_scan = false;
                }
                break;
            }
        }
        Ok(pending)
    }

    fn rum_scan_due(&self) -> bool {
        self.state.list_after.is_some()
            || !self.state.rum_scanned
            || self.state.rum_watermark_gen != self.rum_watermark_gen
            || self.state.rum_recheck_at.is_some_and(|at| at <= self.now)
    }

    fn note_rum_recheck(&mut self, at: u64) {
        if self.state.rum_recheck_at.is_none_or(|prev| at < prev) {
            self.state.rum_recheck_at = Some(at);
            self.changed = true;
        }
    }

    fn note_rum_revisit_hour(&mut self, hour: i64) {
        if self.rum_revisit_hour.is_none_or(|prev| hour < prev) {
            self.rum_revisit_hour = Some(hour);
        }
    }

    fn note_request_recheck(&mut self, at: u64) {
        if self.request_recheck_at.is_none_or(|prev| at < prev) {
            self.request_recheck_at = Some(at);
        }
    }

    /// Lists the RUM table folder from the scan's cursor and merges it hour by hour.
    fn rum_scan(&mut self) -> Result<Vec<Queued>, String> {
        let mut pending = Vec::new();
        if let Some(stop) = self.limit_stop(6) {
            self.report.more_pending = true;
            self.report.stopped.get_or_insert_with(|| stop.into());
            return Ok(pending);
        }
        if self.state.list_after.is_none() {
            if self.state.rum_recheck_at.take().is_some() {
                self.changed = true;
            }
            if self.state.rum_scan_watermark_gen != self.rum_watermark_gen {
                self.state.rum_scan_watermark_gen = self.rum_watermark_gen.clone();
                self.changed = true;
            }
        }
        loop {
            if let Some(stop) = self.limit_stop(4) {
                self.report.more_pending = true;
                self.report.stopped.get_or_insert_with(|| stop.into());
                return Ok(pending);
            }
            let start_after = self.state.list_after.clone().or_else(|| {
                self.state
                    .next_hour
                    .map(|hour| format!("{}{}", self.root, hour_dir(hour)))
            });
            let page = self
                .store
                .list(&self.root, start_after.as_deref(), None, 1000, None)?;
            let last = page.objects.last().map(|object| object.key.clone());
            let mut objects = page.objects;
            // A listing resumed inside an hour has passed that hour's compacts, which sort first.
            if let Some((folder, _)) = start_after
                .as_deref()
                .filter(|after| !after.ends_with('/'))
                .and_then(|after| after.rsplit_once('/'))
            {
                let compacts =
                    self.store
                        .list(&format!("{folder}/compact="), None, None, 1000, None)?;
                objects.extend(compacts.objects);
            }
            let mut hours: std::collections::BTreeMap<i64, Vec<Object>> = Default::default();
            for object in objects {
                if let Some(hour) = file_hour(&object.key) {
                    hours.entry(hour).or_default().push(object);
                }
            }
            let next = match page.next_token {
                None => None,
                // The last hour may continue on the next page: list it again whole.
                Some(_) if hours.len() > 1 => hours
                    .pop_last()
                    .map(|(hour, _)| format!("{}{}", self.root, hour_dir(hour))),
                Some(_) => last,
            };
            let first = hours.keys().next().copied();
            for (hour, objects) in hours {
                if !self.rum_hour(hour, &objects, &mut pending)? {
                    let resume_hour = self.rum_revisit_hour.map_or(hour, |rh| rh.min(hour));
                    if Some(resume_hour) != first {
                        self.state.list_after =
                            Some(format!("{}{}", self.root, hour_dir(resume_hour)));
                    }
                    self.changed = true;
                    self.report.more_pending = true;
                    return Ok(pending);
                }
            }
            self.changed = true;
            if next.is_none() || next == start_after {
                let now = self.now as i64;
                let mut floor = now - now.rem_euclid(3600) - RUM_REVISIT_S;
                if let Some(revisit) = self.rum_revisit_hour.take() {
                    floor = floor.min(revisit);
                }
                self.state.list_after = None;
                self.state.next_hour = Some(floor);
                self.state.rum_scanned = true;
                self.state.rum_watermark_gen = self.state.rum_scan_watermark_gen.take();
                self.state
                    .skip
                    .retain(|key| file_hour(key).is_some_and(|hour| hour >= floor));
                return Ok(pending);
            }
            self.state.list_after = next;
        }
    }

    /// Re-queues the sources of a RUM hour's compacts whose queue record was lost, then merges
    /// its windows that no compact covers, are old enough and belong to a committed plan, and
    /// its compacts no other compact replaced. False when it stopped before finishing.
    fn rum_hour(
        &mut self,
        hour: i64,
        objects: &[Object],
        pending: &mut Vec<Queued>,
    ) -> Result<bool, String> {
        let (valid, uncovered) = compact::covering(objects);
        let queued: BTreeSet<String> = self
            .state
            .queue
            .iter()
            .chain(pending.iter())
            .flat_map(|q| q.keys.iter())
            .cloned()
            .collect();
        let mut superseded = BTreeSet::new();
        for (compact_key, covered) in &valid {
            superseded.extend(
                covered
                    .iter()
                    .filter(|key| compact::parse_compact_name(key).is_some())
                    .cloned(),
            );
            let lost: Vec<String> = covered
                .iter()
                .filter(|key| !queued.contains(*key))
                .cloned()
                .collect();
            if !lost.is_empty() {
                let sizes = lost
                    .iter()
                    .filter_map(|key| objects.iter().find(|object| &object.key == key))
                    .map(|object| object.size)
                    .collect::<Vec<_>>();
                self.state.queue.push(Queued {
                    compact: compact_key.clone(),
                    bytes: sizes.iter().sum(),
                    keys: lost,
                    at: self.now,
                    sizes,
                    ..Queued::default()
                });
                self.changed = true;
            }
        }
        let uncovered: BTreeSet<String> = uncovered.into_iter().collect();
        let mut candidates = Vec::with_capacity(objects.len());
        for object in objects {
            if parse_processed(&object.key).is_some() {
                if !uncovered.contains(&object.key) {
                    continue;
                }
                let Some(at) = mtime(object) else {
                    continue;
                };
                if at.saturating_add(RUM_MIN_AGE_S) > self.now {
                    self.note_rum_recheck(at.saturating_add(RUM_MIN_AGE_S));
                    continue;
                }
                if self.rum_uncommitted.is_none() {
                    let loaded = super::RumPublication::read_with_watermark(
                        self.store,
                        self.rum_watermark.take(),
                    )?
                    .uncommitted();
                    self.rum_uncommitted = Some(loaded);
                }
                let plan = self.rum_uncommitted.as_ref().and_then(Option::as_deref);
                if super::uncommitted_rum_output(&object.key, plan) {
                    self.note_rum_recheck(self.now.saturating_add(RUM_CHECK_S));
                    continue;
                }
                candidates.push(object.clone());
            } else if valid.iter().any(|(key, _)| *key == object.key)
                && !superseded.contains(&object.key)
            {
                candidates.push(object.clone());
            }
        }
        self.hour_keys = objects.iter().map(|object| object.key.clone()).collect();
        self.hour(hour, &candidates, pending)
    }

    /// Repairs and merges one closed hour; false when it stopped before finishing.
    fn hour(
        &mut self,
        hour: i64,
        objects: &[Object],
        pending: &mut Vec<Queued>,
    ) -> Result<bool, String> {
        let queued: BTreeSet<String> = self
            .state
            .queue
            .iter()
            .chain(pending.iter())
            .flat_map(|q| q.keys.iter())
            .cloned()
            .collect();
        let mut candidates = Vec::new();
        for object in objects {
            let Some((start, end)) = super::catalog::file_bounds(&object.key) else {
                continue;
            };
            let rows = parse_processed(&object.key)
                .and_then(|name| name.rows)
                .or_else(|| compact::parse_compact_name(&object.key).map(|name| name.rows));
            let Some(rows) = rows else { continue };
            if object.size >= self.target
                || self.state.skip.contains(&object.key)
                || queued.contains(&object.key)
            {
                continue;
            }
            let candidate = Candidate {
                key: object.key.clone(),
                start,
                end,
                rows,
                size: object.size,
            };
            candidates.push((candidate, mtime(object).unwrap_or(self.now)));
        }
        // Window files merge first, so an hour still receiving them grows by new compacts rather
        // than rewriting its earlier ones each time. Its compacts merge together once no more
        // than one window file is left and either the hour is closed, however young the
        // compacts are, or [`COMPACT_TRIGGER`] of them have piled up in the open hour.
        let min_age_s = match self.dataset {
            Dataset::Request => REQUEST_MIN_AGE_S,
            Dataset::Rum(_) => MIN_AGE_S,
        };
        let close_age_s = match self.dataset {
            Dataset::Request => REQUEST_CLOSE_AGE_S,
            Dataset::Rum(_) => MIN_AGE_S,
        };
        let file_trigger = match self.dataset {
            Dataset::Request => REQUEST_FILE_TRIGGER,
            Dataset::Rum(_) => FILE_TRIGGER,
        };
        let windows = candidates
            .iter()
            .filter(|(c, _)| compact::parse_compact_name(&c.key).is_none())
            .count();
        let compacts = candidates.len() - windows;
        let closed = (hour + 3600).saturating_add(close_age_s as i64) <= self.now as i64;
        let closing = windows < 2 && (closed || compacts >= COMPACT_TRIGGER);
        if !closing {
            if compacts >= 2 {
                let closes_at = (hour + 3600).max(0) as u64;
                match self.dataset {
                    Dataset::Rum(_) => self.note_rum_recheck(closes_at.saturating_add(min_age_s)),
                    Dataset::Request => {
                        self.note_request_recheck(closes_at.saturating_add(close_age_s))
                    }
                }
            }
            candidates.retain(|(c, _)| compact::parse_compact_name(&c.key).is_none());
        }
        let oldest = candidates
            .iter()
            .map(|(_, at)| *at)
            .min()
            .unwrap_or(self.now);
        let candidates: Vec<Candidate> = candidates.into_iter().map(|(c, _)| c).collect();
        let bytes: u64 = candidates.iter().map(|c| c.size).sum();
        if candidates.len() < 2
            || (!closing
                && bytes < self.target
                && candidates.len() < file_trigger
                && oldest.saturating_add(min_age_s) > self.now)
        {
            if candidates.len() >= 2 && !closing && oldest.saturating_add(min_age_s) > self.now {
                match self.dataset {
                    Dataset::Rum(_) => self.note_rum_recheck(oldest.saturating_add(min_age_s)),
                    Dataset::Request => self.note_request_recheck(oldest.saturating_add(min_age_s)),
                }
            }
            return Ok(true);
        }
        let prefix = format!("{}{}", self.root, hour_dir(hour));
        let mut index = 0;
        let mut rum_windows_consumed = 0usize;
        let mut rum_compacts_consumed = 0usize;
        let mut rum_compacts_created = 0usize;
        while candidates.len() - index >= 2 {
            if !self.within_limits() {
                return Ok(false);
            }
            let rest = &candidates[index..];
            let (mut take, mut total, mut weight) = (0, 0, 0);
            let limit = match self.state.group_limit {
                0 => usize::MAX,
                limit => limit,
            };
            let max_sources = if self.state.split_sources_once >= 2 {
                self.state.split_sources_once.min(MAX_SOURCES)
            } else {
                MAX_SOURCES
            };
            let byte_cap = if self.state.heap_byte_limit > 0 {
                self.target.min(self.state.heap_byte_limit)
            } else {
                self.target
            };
            // Two sources each under the limit still probe a pair when their sum is over it:
            // the limit is a sum of source counts learned from other files, a rough model that
            // undercounts compacts, and without the probe a closed hour of such compacts would
            // stay in pieces for good. `reject_input` settles a failed probe; `completed_job`
            // forgets the limit after a successful one.
            while take < rest.len() && take < max_sources {
                let next = source_weight(&rest[take].key);
                let fits = weight + next <= limit || (take == 1 && weight < limit && next < limit);
                if !fits || total + rest[take].size > byte_cap {
                    break;
                }
                total += rest[take].size;
                weight += next;
                take += 1;
            }
            if take < 2 {
                index += 1;
                continue;
            }
            self.state.split_sources_once = 0;
            let queue_len_before = self.state.queue.len();
            match self.merge(&prefix, &candidates[index..index + take], pending)? {
                Outcome::Consumed(n) => {
                    if matches!(self.dataset, Dataset::Rum(_))
                        && self.state.queue.len() > queue_len_before
                    {
                        for candidate in &candidates[index..index + n] {
                            if compact::parse_compact_name(&candidate.key).is_some() {
                                rum_compacts_consumed += 1;
                            } else {
                                rum_windows_consumed += 1;
                            }
                        }
                        rum_compacts_created += self.state.queue[queue_len_before..]
                            .iter()
                            .filter(|queued| queued.output_bytes() < self.target)
                            .count();
                    }
                    index += n;
                }
                Outcome::Stop => return Ok(false),
            }
            if self.state.job.is_some() {
                return Ok(false);
            }
        }
        if matches!(self.dataset, Dataset::Rum(_)) && rum_compacts_created > 0 {
            let remaining_windows = windows.saturating_sub(rum_windows_consumed);
            let total_compacts = compacts
                .saturating_sub(rum_compacts_consumed)
                .saturating_add(rum_compacts_created);
            if remaining_windows < 2
                && total_compacts >= 2
                && (closed || total_compacts >= COMPACT_TRIGGER)
            {
                self.note_rum_revisit_hour(hour);
                self.note_rum_recheck(self.now);
                self.report.more_pending = true;
            } else if !closing && total_compacts >= 2 {
                let closes_at = (hour + 3600).max(0) as u64;
                self.note_rum_recheck(closes_at.saturating_add(min_age_s));
            }
        }
        Ok(true)
    }

    /// Merges closed hourly compacts (and lone closed windows) into bounded day-level Parquet files
    /// under `day_dir(day)`; false when it stopped before finishing.
    fn day(
        &mut self,
        day: i64,
        objects: &[Object],
        pending: &mut Vec<Queued>,
    ) -> Result<bool, String> {
        let queued: BTreeSet<String> = self
            .state
            .queue
            .iter()
            .chain(pending.iter())
            .flat_map(|q| q.keys.iter())
            .cloned()
            .collect();
        let mut candidates = Vec::new();
        for object in objects {
            let Some((start, end)) = super::catalog::file_bounds(&object.key) else {
                continue;
            };
            let rows = parse_processed(&object.key)
                .and_then(|name| name.rows)
                .or_else(|| compact::parse_compact_name(&object.key).map(|name| name.rows));
            let Some(rows) = rows else { continue };
            if object.size >= self.day_target
                || self.state.skip.contains(&object.key)
                || queued.contains(&object.key)
            {
                continue;
            }
            candidates.push(Candidate {
                key: object.key.clone(),
                start,
                end,
                rows,
                size: object.size,
            });
        }
        candidates.sort_by(|a, b| {
            a.start
                .cmp(&b.start)
                .then_with(|| a.end.cmp(&b.end))
                .then_with(|| a.key.cmp(&b.key))
        });
        if candidates.len() < 2 {
            return Ok(true);
        }
        let prefix = format!("{}{}", self.root, day_dir(day));
        let mut index = 0;
        while candidates.len() - index >= 2 {
            if !self.within_limits() {
                return Ok(false);
            }
            let rest = &candidates[index..];
            let (mut take, mut total, mut weight) = (0, 0, 0);
            let limit = match self.state.group_limit {
                0 => usize::MAX,
                limit => limit,
            };
            let max_sources = if self.state.split_sources_once >= 2 {
                self.state.split_sources_once.min(MAX_SOURCES)
            } else {
                MAX_SOURCES
            };
            let byte_cap = if self.state.heap_byte_limit > 0 {
                self.day_target.min(self.state.heap_byte_limit)
            } else {
                self.day_target
            };
            while take < rest.len() && take < max_sources {
                let next = source_weight(&rest[take].key);
                let fits = weight + next <= limit || (take == 1 && weight < limit && next < limit);
                if !fits || total + rest[take].size > byte_cap {
                    break;
                }
                total += rest[take].size;
                weight += next;
                take += 1;
            }
            if take < 2 {
                index += 1;
                continue;
            }
            self.state.split_sources_once = 0;
            match self.merge(&prefix, &candidates[index..index + take], pending)? {
                Outcome::Consumed(n) => index += n,
                Outcome::Stop => return Ok(false),
            }
            if self.state.job.is_some() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn merge(
        &mut self,
        prefix: &str,
        group: &[Candidate],
        pending: &mut Vec<Queued>,
    ) -> Result<Outcome, String> {
        let names = group.iter().map(|c| c.key.clone()).collect::<Vec<_>>();
        let digest = compute_common::crypto::sha256_hex(
            &serde_json::to_vec(&names).map_err(|e| e.to_string())?,
        );
        let is_hour_dir = prefix
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .is_some_and(|segment| segment.starts_with("hour="));
        let output_prefix = match self.dataset {
            Dataset::Request if is_hour_dir => format!("{prefix}catalog1/{digest}/"),
            Dataset::Request | Dataset::Rum(_) => prefix.to_owned(),
        };
        let key = compact::compact_key(
            &output_prefix,
            group.iter().map(|c| c.start).min().unwrap_or(0) as u64,
            group.iter().map(|c| c.end).max().unwrap_or(0) as u64,
            &names,
            group.iter().map(|c| c.rows).sum(),
        );
        if key.len() > super::api::MAX_KEY_BYTES {
            if group.len() > 2 {
                return self.merge(prefix, &group[..group.len() - 1], pending);
            }
            return Err("compact_key_admission".into());
        }
        // A RUM compact hides whatever its tags name, so they must name its sources and nothing
        // else listed beside it.
        if matches!(self.dataset, Dataset::Rum(_)) {
            let collides = compact::parse_compact_name(&key).is_none()
                || self
                    .hour_keys
                    .iter()
                    .any(|other| !names.contains(other) && compact::names_source(&key, other));
            if collides {
                if group.len() > 2 {
                    return self.merge(prefix, &group[..group.len() - 1], pending);
                }
                return Ok(Outcome::Consumed(1));
            }
        }
        let total_size: u64 = group.iter().map(|c| c.size).sum();
        let total_rows: u64 = group.iter().map(|c| c.rows).sum();
        let fast_eligible = total_size <= PART_BYTES as u64
            && total_size <= MAX_EXECUTION_SOURCE_BYTES
            && total_rows <= MAX_EXECUTION_ROWS
            && group
                .iter()
                .all(|c| c.size <= MAX_SOURCE_BYTES && c.rows <= MAX_EXECUTION_ROWS);
        if fast_eligible {
            if !self.checkpointable(if self.lease_held { 3 } else { 4 }) {
                return Ok(Outcome::Stop);
            }
            self.ensure_lease()?;
            return self.merge_single_put(key, group, pending);
        }
        // The upload, the job's save and a first source read with its checkpoint.
        if !self.checkpointable(if self.lease_held { 5 } else { 6 }) {
            return Ok(Outcome::Stop);
        }
        self.ensure_lease()?;
        let id = self.store.multipart_create(&key)?;
        self.state.job = Some(Job {
            version: 1,
            sources: group.to_vec(),
            upload: Upload {
                key: key.clone(),
                id: id.clone(),
            },
            next: 0,
            etags: Vec::new(),
            checkpoint: None,
            complete: false,
            bytes: 0,
            etag: String::new(),
            metadata: None,
            footer_len: None,
            aborting: false,
            copying: None,
        });
        if let Err(error) = self.save() {
            if let Err(abort) = self.store.multipart_abort(&key, &id) {
                self.report.errors.push(abort);
            }
            return Err(error);
        }
        self.resume_job(pending)?;
        if self.state.job.as_ref().is_some_and(|job| job.complete) {
            Ok(Outcome::Consumed(group.len()))
        } else {
            Ok(Outcome::Stop)
        }
    }

    fn merge_single_put(
        &mut self,
        key: String,
        group: &[Candidate],
        pending: &mut Vec<Queued>,
    ) -> Result<Outcome, String> {
        if !self.within_limits() {
            self.report.more_pending = true;
            if let Some(reason) = self.exceeded() {
                self.report.stopped.get_or_insert_with(|| reason.into());
            }
            return Ok(Outcome::Stop);
        }
        let mut writer: Option<checkpoint::Writer> = None;
        let mut next = 0usize;
        let mut bytes_read = 0u64;
        let mut rows_read = 0u64;
        let mut merge: Vec<(Bytes, Arc<ParquetMetaData>)> = Vec::new();
        let mut merge_rows = 0u64;
        while next + merge.len() < group.len() {
            if writer
                .as_ref()
                .is_some_and(|w| w.buffer.len() >= PART_BYTES)
            {
                break;
            }
            let source = &group[next + merge.len()];
            let mergeable = source.rows <= MERGE_SOURCE_ROWS;
            if !merge.is_empty() && (!mergeable || merge_rows + source.rows > MERGE_GROUP_ROWS) {
                let extract_bloom = self.affordable(12);
                let w = writer.as_mut().ok_or("compact_writer_missing")?;
                if let Err((appended, error)) = append_merged(w, &merge, extract_bloom) {
                    next += appended;
                    let key = group[next].key.clone();
                    self.record_rejected_input(group, next, next, &key, error);
                    return Ok(Outcome::Stop);
                }
                next += std::mem::take(&mut merge).len();
                merge_rows = 0;
                continue;
            }
            if !self.checkpointable(2)
                || !self.within_limits()
                || bytes_read.saturating_add(source.size) > MAX_EXECUTION_SOURCE_BYTES
                || rows_read.saturating_add(source.rows) > MAX_EXECUTION_ROWS
            {
                break;
            }
            let bytes = self
                .store
                .get(self.cdn_key, &source.key, MAX_SOURCE_BYTES as usize)?;
            let Some(bytes) = bytes else {
                self.report.errors.push("compact_source_missing".into());
                self.report.more_pending = true;
                return Ok(Outcome::Stop);
            };
            if bytes.len() as u64 != source.size {
                self.report
                    .errors
                    .push("compact_source_identity_changed".into());
                self.report.more_pending = true;
                return Ok(Outcome::Stop);
            }
            let bytes = Bytes::from(bytes);
            let reader = SerializedFileReader::new(bytes.clone()).map_err(|e| e.to_string())?;
            let metadata = Arc::new(reader.metadata().clone());
            drop(reader);
            if metadata.file_metadata().num_rows() as u64 != source.rows {
                self.report
                    .errors
                    .push("compact_source_row_count_mismatch".into());
                self.report.more_pending = true;
                return Ok(Outcome::Stop);
            }
            let w = writer.get_or_insert_with(|| checkpoint::Writer::new(&metadata));
            if mergeable {
                if !w.accepts(&metadata) {
                    let matched = next + merge.len();
                    self.record_rejected_input(
                        group,
                        next,
                        matched,
                        &source.key,
                        "compact_schema_mismatch".into(),
                    );
                    return Ok(Outcome::Stop);
                }
                bytes_read += source.size;
                rows_read += source.rows;
                merge_rows += source.rows;
                merge.push((bytes, metadata));
                continue;
            }
            let extract_bloom = self.affordable(12);
            let bf_hashes = extract_source_bloom_hashes(w, &bytes, &metadata, extract_bloom);
            if let Err(error) = w.append(&bytes, &metadata, bf_hashes) {
                self.record_rejected_input(group, next, next, &source.key, error);
                return Ok(Outcome::Stop);
            }
            bytes_read += source.size;
            rows_read += source.rows;
            next += 1;
        }
        let mut stop = self.exceeded();
        if !merge.is_empty() && stop != Some("heap_limit") {
            let extract_bloom = self.affordable(12);
            let w = writer.as_mut().ok_or("compact_writer_missing")?;
            if let Err((appended, error)) = append_merged(w, &merge, extract_bloom) {
                next += appended;
                let key = group[next].key.clone();
                self.record_rejected_input(group, next, next, &key, error);
                return Ok(Outcome::Stop);
            }
            next += merge.len();
        }
        drop(merge);
        let Some(mut writer) = writer else {
            self.report.more_pending = true;
            if let Some(reason) = stop {
                self.report.stopped.get_or_insert_with(|| reason.into());
            }
            return Ok(Outcome::Stop);
        };
        if stop.is_none() {
            stop = self.exceeded();
        }
        let at_end = next == group.len();
        let mut output_too_large = false;
        let put_need = if matches!(self.dataset, Dataset::Rum(_)) {
            2
        } else {
            3
        };
        if at_end
            && stop.is_none()
            && self.remaining() >= self.tail + put_need
            && writer.flushed == 0
            && writer.buffer.len() < PART_BYTES
        {
            let footer = writer.footer()?;
            let total_out = writer.buffer.len() as u64 + footer.len() as u64;
            if total_out <= PART_BYTES as u64 {
                let metadata = super::file_metadata::from_metadata(writer.metadata());
                let footer_len = super::file_metadata::encoded_footer_len(&footer);
                let bloom_hashes = std::mem::take(&mut writer.bloom_hashes);
                writer.buffer.extend_from_slice(&footer);
                let etag = self.store.put_verified(&key, writer.buffer)?;
                let job = Job {
                    version: 1,
                    sources: group.to_vec(),
                    upload: Upload {
                        key: key.clone(),
                        id: String::new(),
                    },
                    next: group.len(),
                    etags: Vec::new(),
                    checkpoint: None,
                    complete: true,
                    bytes: total_out,
                    etag,
                    metadata,
                    footer_len,
                    aborting: false,
                    copying: None,
                };
                self.completed_job(&job, pending);
                if matches!(self.dataset, Dataset::Rum(_)) {
                    // RUM compacts are self-describing by filename tags (rum_hour re-queues any
                    // lost sources if the final state write fails), so queue immediately and keep
                    // compacting remaining due groups in this pass.
                    if let Some(queued) = pending.pop() {
                        self.report.created_files.push(CompactedFile {
                            key: queued.compact.clone(),
                            bytes: queued.output_bytes(),
                            at: queued.at,
                        });
                        self.state.queue.push(queued);
                    }
                    self.state.job = None;
                }
                // Request compacts recover post-CAS crashes from `catalog.last_compaction`.
                self.write_bloom_sidecar(&key, job.metadata.as_ref(), bloom_hashes);
                return Ok(Outcome::Consumed(group.len()));
            }
            output_too_large = true;
        }
        if stop == Some("heap_limit") {
            self.report.more_pending = true;
            self.report
                .stopped
                .get_or_insert_with(|| "heap_limit".into());
            if next >= 1 {
                self.apply_heap_limit_split(group, next);
                self.changed = true;
            }
            return Ok(Outcome::Stop);
        }
        if next == 0 || !self.checkpointable(1) {
            self.report.more_pending = true;
            if let Some(reason) = stop {
                self.report.stopped.get_or_insert_with(|| reason.into());
            } else if at_end && !output_too_large {
                self.report
                    .stopped
                    .get_or_insert_with(|| "call_budget".into());
            }
            return Ok(Outcome::Stop);
        }
        if let Some(reason) = stop {
            self.report.stopped.get_or_insert_with(|| reason.into());
        } else if at_end && !output_too_large {
            self.report
                .stopped
                .get_or_insert_with(|| "call_budget".into());
        }
        self.fallback_to_multipart(key, group, next, writer)?;
        Ok(Outcome::Stop)
    }

    fn fallback_to_multipart(
        &mut self,
        key: String,
        group: &[Candidate],
        next: usize,
        writer: checkpoint::Writer,
    ) -> Result<(), String> {
        let id = self.store.multipart_create(&key)?;
        let mut job = Job {
            version: 1,
            sources: group.to_vec(),
            upload: Upload {
                key: key.clone(),
                id: id.clone(),
            },
            next,
            etags: Vec::new(),
            checkpoint: None,
            complete: false,
            bytes: 0,
            etag: String::new(),
            metadata: None,
            footer_len: None,
            aborting: false,
            copying: None,
        };
        if let Err(error) = self.checkpoint_job_owned(&mut job, writer, false) {
            if let Err(abort) = self.store.multipart_abort(&key, &id) {
                self.report.errors.push(abort);
            }
            return Err(error);
        }
        self.report.more_pending = true;
        Ok(())
    }

    /// Stores the job's writer and records it in the state, saving the state when `save` (the
    /// pass's final state write records it otherwise).
    fn checkpoint_job(
        &mut self,
        job: &mut Job,
        writer: &checkpoint::Writer,
        save: bool,
    ) -> Result<(), String> {
        let body = writer.checkpoint()?;
        self.store_checkpoint(job, body, save)
    }

    fn checkpoint_job_owned(
        &mut self,
        job: &mut Job,
        writer: checkpoint::Writer,
        save: bool,
    ) -> Result<(), String> {
        let body = writer.checkpoint_owned()?;
        self.store_checkpoint(job, body, save)
    }

    fn store_checkpoint(&mut self, job: &mut Job, body: Vec<u8>, save: bool) -> Result<(), String> {
        let key = format!(
            "{}processed/_compact_work/{}.bin",
            super::scope(self.store.service),
            compute_common::crypto::sha256_hex(&body),
        );
        self.store.put_verified(&key, body)?;
        let previous = job.checkpoint.replace(key.clone());
        self.state.job = Some(job.clone());
        if let Some(previous) = previous.filter(|previous| previous != &key) {
            self.state.work_cleanup.push(previous);
        }
        self.changed = true;
        if save {
            self.save()?;
        }
        Ok(())
    }

    fn completed_job(&mut self, job: &Job, pending: &mut Vec<Queued>) {
        let weight = job
            .sources
            .iter()
            .map(|c| source_weight(&c.key))
            .sum::<usize>();
        if self.state.group_limit != 0 && weight > self.state.group_limit {
            // A probe past the learned limit fit, so the limit was wrong for these sources.
            // Group freely again; a real overflow relearns it.
            self.state.group_limit = 0;
        }
        self.state.heap_byte_limit = 0;
        self.state.split_sources_once = 0;
        self.report.compacts += 1;
        self.report.sources += job.sources.len() as u64;
        self.report.rows += job.sources.iter().map(|c| c.rows).sum::<u64>();
        self.report.bytes_written += job.bytes;
        self.bump = true;
        pending.push(Queued {
            compact: job.upload.key.clone(),
            keys: job.sources.iter().map(|c| c.key.clone()).collect(),
            at: self.now,
            bytes: job.sources.iter().map(|c| c.size).sum(),
            sizes: job.sources.iter().map(|c| c.size).collect(),
            compact_bytes: job.bytes,
            etag: job.etag.clone(),
            metadata: job.metadata.clone(),
            footer_len: job.footer_len,
        });
        self.state.job = Some(job.clone());
        self.changed = true;
    }

    fn abort_job(&mut self, job: Job, error: String) {
        self.report.errors.push(error);
        self.discard_job(job);
    }

    fn discard_job(&mut self, mut job: Job) {
        job.aborting = true;
        match self.store.multipart_abort(&job.upload.key, &job.upload.id) {
            Ok(()) => {
                if let Some(key) = job.checkpoint {
                    self.state.work_cleanup.push(key);
                }
                self.state.job = None;
            }
            Err(error) => {
                self.report.errors.push(error);
                self.state.job = Some(job);
            }
        }
        self.changed = true;
        self.report.more_pending = true;
    }

    fn record_rejected_input(
        &mut self,
        sources: &[Candidate],
        next: usize,
        matched_count: usize,
        source: &str,
        error: String,
    ) {
        if error == "compact_schema_mismatch" {
            if matched_count <= 1 {
                let first_key = &sources[0].key;
                if !self.state.skip.contains(first_key) {
                    self.state.skip.push(first_key.clone());
                    self.report.sources_skipped += 1;
                }
            } else {
                self.state.split_sources_once = matched_count;
            }
            self.report
                .stopped
                .get_or_insert_with(|| "schema_mismatch".to_owned());
            self.changed = true;
            self.report.more_pending = true;
            return;
        }
        if !matches!(
            error.as_str(),
            "compact_footer_limit" | "compact_row_group_limit"
        ) {
            self.state.skip.push(source.to_owned());
            self.report.sources_skipped += 1;
            self.report.errors.push(error);
            self.changed = true;
            self.report.more_pending = true;
            return;
        }
        let weights = sources
            .iter()
            .map(|source| source_weight(&source.key))
            .collect::<Vec<_>>();
        let probe = weights.len() == 2
            && self.state.group_limit != 0
            && weights.iter().all(|w| *w < self.state.group_limit)
            && weights.iter().sum::<usize>() > self.state.group_limit;
        let stopped = if next > 1 {
            self.state.group_limit = weights[..next].iter().sum();
            error.trim_start_matches("compact_")
        } else if probe {
            self.state.group_limit = weights.iter().copied().max().unwrap_or(1);
            error.trim_start_matches("compact_")
        } else {
            self.state.skip.push(sources[0].key.clone());
            self.report.sources_skipped += 1;
            "source_full"
        };
        self.report
            .stopped
            .get_or_insert_with(|| stopped.to_owned());
        self.changed = true;
        self.report.more_pending = true;
    }

    fn reject_input(&mut self, job: Job, matched_count: usize, source: &str, error: String) {
        self.record_rejected_input(&job.sources, job.next, matched_count, source, error);
        self.discard_job(job);
    }

    fn apply_heap_limit_split(&mut self, sources: &[Candidate], next: usize) {
        let at_end = next == sources.len();
        if sources.len() <= 2 {
            let largest = sources
                .iter()
                .max_by_key(|source| source.size)
                .map_or_else(|| sources[0].key.clone(), |source| source.key.clone());
            if !self.state.skip.contains(&largest) {
                self.state.skip.push(largest);
                self.report.sources_skipped += 1;
            }
        } else {
            let fit_len = if !at_end && next >= 2 {
                next
            } else {
                (sources.len() / 2).max(2)
            };
            let fit_bytes: u64 = sources[..fit_len].iter().map(|source| source.size).sum();
            let next_limit = if self.state.heap_byte_limit > 0 {
                fit_bytes.min(self.state.heap_byte_limit.saturating_sub(1))
            } else {
                fit_bytes
            };
            self.state.heap_byte_limit = next_limit.max(1);
            self.state.split_sources_once = fit_len;
        }
    }

    fn write_bloom_sidecar(
        &mut self,
        key: &str,
        metadata: Option<&super::file_metadata::Metadata>,
        bloom_hashes: Vec<BTreeMap<String, Vec<u64>>>,
    ) {
        let num_rgs = metadata.map(|m| m.row_groups.len()).unwrap_or(0);
        let has_bf_hashes = bloom_hashes.iter().any(|m| !m.is_empty());
        if num_rgs == 0 || !has_bf_hashes || bloom_hashes.len() != num_rgs || !self.affordable(12) {
            return;
        }
        let Some(bf_key) = key
            .strip_suffix(".parquet")
            .and_then(|stem| stem.replacen("processed/", "processed/bloom/", 1).into())
            .filter(|k| k.contains("processed/bloom/"))
            .map(|s| format!("{s}.bf"))
        else {
            return;
        };
        let mut encoder = super::bloom_sidecar::O2bfEncoder::new(num_rgs as u32);
        let mut column_hashes: BTreeMap<String, Vec<Vec<u64>>> = BTreeMap::new();
        for (rg_idx, hashes_in_rg) in bloom_hashes.into_iter().enumerate() {
            for (col, hashes) in hashes_in_rg {
                let per_rg = column_hashes
                    .entry(col)
                    .or_insert_with(|| vec![Vec::new(); num_rgs]);
                per_rg[rg_idx] = hashes;
            }
        }
        for (col, hashes_by_rg) in column_hashes {
            let max_rg = hashes_by_rg
                .iter()
                .filter(|v| !super::bloom_sidecar::is_unbounded_rg(v))
                .map(|v| v.len())
                .max()
                .unwrap_or(0);
            if max_rg == 0 {
                continue;
            }
            let m = max_rg
                .saturating_mul(10)
                .clamp(64, super::bloom_sidecar::MAX_O2BF_BITS as usize) as u32;
            encoder.add_column(&col, 2, m, &hashes_by_rg);
        }
        let mut bf_bytes = Vec::new();
        if encoder.write(&mut bf_bytes).is_ok()
            && self.store.put_verified(&bf_key, bf_bytes).is_ok()
        {
            self.report.bloom_written += 1;
        }
    }

    fn upload_parts(
        &mut self,
        job: &mut Job,
        writer: &mut checkpoint::Writer,
    ) -> Result<(), String> {
        while writer.buffer.len() >= PART_BYTES && self.affordable(9) && self.within_limits() {
            let etag = match self.store.multipart_part(
                &job.upload.key,
                &job.upload.id,
                job.etags.len() as u32 + 1,
                writer.buffer[..PART_BYTES].to_vec(),
            ) {
                Err(error) if error == "multipart_upload_missing" => {
                    self.state.job = Some(job.clone());
                    return Err(error);
                }
                result => result?,
            };
            writer.buffer.drain(..PART_BYTES);
            job.etags.push(etag);
            writer.flushed += PART_BYTES as u64;
        }
        Ok(())
    }

    fn resume_job(&mut self, pending: &mut Vec<Queued>) -> Result<(), String> {
        match self.resume_upload(pending) {
            Err(error) if error == "multipart_upload_missing" => {
                // A vanished upload has lost its acknowledged parts, not its immutable inputs.
                // Rediscover active sources next tick rather than reusing offsets or stale inputs.
                if let Some(job) = self.state.job.take() {
                    if let Some(key) = job.checkpoint {
                        self.state.work_cleanup.push(key);
                    }
                    if let Some(copying) = job.copying {
                        self.state.work_cleanup.push(copying.footer);
                    }
                }
                self.state.catalog_cursor = None;
                self.state.catalog_to = None;
                self.state.catalog_from = 0;
                self.state.catalog_objects.clear();
                self.state.catalog_carry.clear();
                self.state.catalog_generation = None;
                self.state.catalog_open_hour = None;
                self.state.catalog_open_day = None;
                self.state.catalog_day_keys.clear();
                self.state.backfill_scan = false;
                self.changed = true;
                self.report.more_pending = true;
                Ok(())
            }
            result => result,
        }
    }

    fn resume_upload(&mut self, pending: &mut Vec<Queued>) -> Result<(), String> {
        let Some(mut job) = self.state.job.clone() else {
            return Ok(());
        };
        if job.version != 1 || job.aborting {
            self.abort_job(job, "compact_checkpoint_unrecoverable".into());
            return Ok(());
        }
        if job.complete {
            self.completed_job(&job, pending);
            return Ok(());
        }
        if !self.checkpointable(2) || !self.within_limits() {
            self.report.more_pending = true;
            let stop = self.exceeded().unwrap_or("call_budget");
            self.report.stopped.get_or_insert_with(|| stop.into());
            return Ok(());
        }
        // Restoring is the fixed cost of resuming, like worker startup: a checkpoint of several
        // MB can spend the whole stop on its own, and counted against it the job never finishes.
        let restore_start = self.store.vcpu_ms();
        let mut writer = match job.checkpoint.as_deref() {
            Some(key) => {
                let bytes = self.store.get_direct(
                    key,
                    PART_BYTES + MAX_SOURCE_BYTES as usize + checkpoint::MAX_FOOTER_BYTES + 16,
                )?;
                let restored = bytes
                    .ok_or("compact_checkpoint_missing".to_owned())
                    .and_then(checkpoint::Writer::restore_owned);
                match restored {
                    Ok(writer) => Some(writer),
                    Err(error) => {
                        self.abort_job(job, error);
                        return Ok(());
                    }
                }
            }
            None => None,
        };
        self.restore_vcpu += self.store.vcpu_ms().saturating_sub(restore_start);
        let (mut bytes_read, mut rows_read) = (0u64, 0u64);
        let mut touched_groups = BTreeSet::new();
        let initial_next = job.next;
        let initial_parts = job.etags.len();
        let initial_copy = job.copying.clone();
        let mut merge: Vec<(Bytes, Arc<ParquetMetaData>)> = Vec::new();
        let mut merge_rows = 0u64;
        while job.next + merge.len() < job.sources.len() {
            if let (true, Some(writer)) = (merge.is_empty(), writer.as_mut()) {
                self.upload_parts(&mut job, writer)?;
                if writer.buffer.len() >= PART_BYTES {
                    break;
                }
            }
            let source = job.sources[job.next + merge.len()].clone();
            let large = source.size > MAX_SOURCE_BYTES || source.rows > MAX_EXECUTION_ROWS;
            let mergeable = source.rows <= MERGE_SOURCE_ROWS;
            if !merge.is_empty()
                && (large || !mergeable || merge_rows + source.rows > MERGE_GROUP_ROWS)
            {
                let extract_bloom = self.affordable(12);
                let w = writer.as_mut().ok_or("compact_writer_missing")?;
                if let Err((appended, error)) = append_merged(w, &merge, extract_bloom) {
                    job.next += appended;
                    let key = job.sources[job.next].key.clone();
                    let matched = job.next;
                    self.reject_input(job, matched, &key, error);
                    return Ok(());
                }
                job.next += std::mem::take(&mut merge).len();
                merge_rows = 0;
                continue;
            }
            if large {
                if !self.affordable(9) || !self.within_limits() {
                    break;
                }
                let before = bytes_read;
                match self.copy_group_slice(
                    &mut job,
                    &mut writer,
                    &mut bytes_read,
                    &mut rows_read,
                    &mut touched_groups,
                ) {
                    Ok(true) => job.next += 1,
                    Ok(false) if bytes_read > before => continue,
                    Ok(false) => break,
                    Err(error) if error == "multipart_upload_missing" => return Err(error),
                    Err(error) if super::storage::transient_error(&error) => {
                        if let Some(writer) = writer.take() {
                            self.checkpoint_job_owned(&mut job, writer, false)?;
                        }
                        self.report.errors.push(error);
                        self.report.more_pending = true;
                        return Ok(());
                    }
                    Err(error) => {
                        let matched = job.next;
                        self.reject_input(job, matched, &source.key, error);
                        return Ok(());
                    }
                }
                continue;
            }
            if !self.checkpointable(1)
                || !self.within_limits()
                || bytes_read.saturating_add(source.size) > MAX_EXECUTION_SOURCE_BYTES
                || rows_read.saturating_add(source.rows) > MAX_EXECUTION_ROWS
            {
                break;
            }
            let bytes = self
                .store
                .get(self.cdn_key, &source.key, MAX_SOURCE_BYTES as usize)?;
            let Some(bytes) = bytes else {
                self.abort_job(job, "compact_source_missing".into());
                return Ok(());
            };
            if bytes.len() as u64 != source.size {
                self.abort_job(job, "compact_source_identity_changed".into());
                return Ok(());
            }
            let bytes = Bytes::from(bytes);
            let reader = SerializedFileReader::new(bytes.clone()).map_err(|e| e.to_string())?;
            let metadata = Arc::new(reader.metadata().clone());
            drop(reader);
            if metadata.file_metadata().num_rows() as u64 != source.rows {
                self.abort_job(job, "compact_source_row_count_mismatch".into());
                return Ok(());
            }
            let w = writer.get_or_insert_with(|| checkpoint::Writer::new(&metadata));
            if mergeable {
                if !w.accepts(&metadata) {
                    let matched = job.next + merge.len();
                    self.reject_input(job, matched, &source.key, "compact_schema_mismatch".into());
                    return Ok(());
                }
                bytes_read += source.size;
                rows_read += source.rows;
                merge_rows += source.rows;
                merge.push((bytes, metadata));
                continue;
            }
            let extract_bloom = self.affordable(12);
            let bf_hashes = extract_source_bloom_hashes(w, &bytes, &metadata, extract_bloom);
            if let Err(error) = w.append(&bytes, &metadata, bf_hashes) {
                let matched = job.next;
                self.reject_input(job, matched, &source.key, error);
                return Ok(());
            }
            bytes_read += source.size;
            rows_read += source.rows;
            self.upload_parts(&mut job, w)?;
            job.next += 1;
        }
        if !merge.is_empty() {
            let extract_bloom = self.affordable(12);
            let w = writer.as_mut().ok_or("compact_writer_missing")?;
            if let Err((appended, error)) = append_merged(w, &merge, extract_bloom) {
                job.next += appended;
                let key = job.sources[job.next].key.clone();
                let matched = job.next;
                self.reject_input(job, matched, &key, error);
                return Ok(());
            }
            self.upload_parts(&mut job, w)?;
            job.next += merge.len();
        }
        let Some(writer) = writer else {
            self.report.more_pending = true;
            return Ok(());
        };
        let mut writer = Some(writer);
        let progressed = job.next != initial_next
            || job.etags.len() != initial_parts
            || job.copying != initial_copy;
        // Completing needs the last part, the completion and possibly a HEAD, and first the
        // checkpoint's save, so a pass that completes the upload but fails to record it finds
        // the finished job. A pass that can't complete leaves its checkpoint to the final state
        // write. The commit follows when its calls are left; otherwise the next pass commits.
        let finishing = job.next == job.sources.len()
            && self.checkpointable(3 + if progressed { 2 } else { 0 })
            && self.within_limits();
        if progressed {
            if finishing {
                self.checkpoint_job(&mut job, writer.as_ref().unwrap(), true)?;
            } else {
                self.checkpoint_job_owned(&mut job, writer.take().unwrap(), false)?;
            }
        }
        // A save the KV API lags costs more than its share, so the completion is afforded again
        // from what is actually left; spending past that leaves the final state write nothing.
        let finishing = finishing && self.checkpointable(3);
        if !finishing {
            self.report.more_pending = true;
            let stop = self.exceeded();
            let at_end = job.next == job.sources.len();
            if stop == Some("heap_limit") && !progressed && job.next >= 1 {
                self.apply_heap_limit_split(&job.sources, job.next);
                self.discard_job(job);
            }
            if let Some(reason) = stop {
                self.report.stopped.get_or_insert_with(|| reason.into());
            } else if at_end {
                self.report
                    .stopped
                    .get_or_insert_with(|| "call_budget".into());
            }
            return Ok(());
        }
        let mut writer = writer.ok_or("compact_writer_missing")?;
        let footer = writer.footer()?;
        job.bytes = writer.flushed + writer.buffer.len() as u64 + footer.len() as u64;
        job.footer_len = super::file_metadata::encoded_footer_len(&footer);
        job.metadata = super::file_metadata::from_metadata(writer.metadata());
        let existing_etag = if initial_next == job.sources.len() {
            let (exists, etag) = self.store.head_etag(&job.upload.key)?;
            exists.then(|| etag.unwrap_or_default())
        } else {
            None
        };
        if let Some(etag) = existing_etag {
            job.etag = etag;
        } else {
            writer.buffer.extend_from_slice(&footer);
            job.etags.push(self.store.multipart_part(
                &job.upload.key,
                &job.upload.id,
                job.etags.len() as u32 + 1,
                writer.buffer,
            )?);
            job.etag = self
                .store
                .multipart_complete(&job.upload.key, &job.upload.id, &job.etags)?
                .unwrap_or_default();
        }
        job.complete = true;
        self.completed_job(&job, pending);
        self.write_bloom_sidecar(
            &job.upload.key,
            job.metadata.as_ref(),
            std::mem::take(&mut writer.bloom_hashes),
        );

        Ok(())
    }

    fn copy_group_slice(
        &mut self,
        job: &mut Job,
        writer: &mut Option<checkpoint::Writer>,
        bytes_read: &mut u64,
        rows_read: &mut u64,
        touched: &mut BTreeSet<(usize, usize)>,
    ) -> Result<bool, String> {
        use parquet::file::metadata::ParquetMetaDataReader;
        let source = &job.sources[job.next];
        let (footer, metadata) = if let Some(copy) = &job.copying {
            let footer = self
                .store
                .get_direct(&copy.footer, checkpoint::MAX_FOOTER_BYTES)?
                .ok_or("compact_source_footer_missing")?;
            let metadata =
                ParquetMetaDataReader::decode_metadata(&footer).map_err(|e| e.to_string())?;
            (footer, metadata)
        } else {
            if source.size < 12 {
                return Err("compact_source_footer_invalid".into());
            }
            let tail = self
                .store
                .range(self.cdn_key, &source.key, source.size - 8, 8)?;
            *bytes_read = bytes_read.saturating_add(8);
            if &tail[4..] != b"PAR1" {
                return Err("compact_source_footer_invalid".into());
            }
            let length = u32::from_le_bytes(
                tail[..4]
                    .try_into()
                    .map_err(|_| "compact_source_footer_invalid")?,
            ) as usize;
            if length > checkpoint::MAX_FOOTER_BYTES || length as u64 + 12 > source.size {
                return Err("compact_source_footer_admission".into());
            }
            let end = source.size - 8 - length as u64;
            let bytes = self.store.range(self.cdn_key, &source.key, end, length)?;
            *bytes_read = bytes_read.saturating_add(length as u64);
            let metadata =
                ParquetMetaDataReader::decode_metadata(&bytes).map_err(|e| e.to_string())?;
            let key = format!(
                "{}processed/_compact_work/source-{}.footer",
                super::scope(self.store.service),
                compute_common::crypto::sha256_hex(source.key.as_bytes())
            );
            self.store.put_verified(&key, bytes)?;
            job.copying = Some(SourceCopy {
                footer: key,
                data_end: end,
                group: 0,
                copied: 0,
                start: 0,
                length: 0,
                started: false,
            });
            (Vec::new(), metadata)
        };
        let _ = footer;
        if metadata.file_metadata().num_rows() as u64 != source.rows {
            return Err("compact_source_row_count_mismatch".into());
        }
        let copy = job
            .copying
            .as_mut()
            .ok_or("compact_source_checkpoint_invalid")?;
        if copy.group == metadata.num_row_groups() {
            self.state.work_cleanup.push(copy.footer.clone());
            job.copying = None;
            return Ok(true);
        }
        let group = metadata
            .row_groups()
            .get(copy.group)
            .ok_or("compact_row_group_invalid")?;
        let rows = u64::try_from(group.num_rows()).map_err(|_| "compact_row_group_invalid")?;
        if rows > MAX_EXECUTION_ROWS {
            return Err("compact_row_group_admission".into());
        }
        if !touched.contains(&(job.next, copy.group)) {
            if rows_read.saturating_add(rows) > MAX_EXECUTION_ROWS {
                return Ok(false);
            }
            *rows_read += rows;
            touched.insert((job.next, copy.group));
        }
        let writer = writer.get_or_insert_with(|| checkpoint::Writer::new(&metadata));
        if !copy.started {
            let (start, length) = writer.append_group_metadata(&metadata, copy.group)?;
            if start < 4
                || start
                    .checked_add(length)
                    .is_none_or(|end| end > copy.data_end)
            {
                return Err("compact_column_out_of_bounds".into());
            }
            copy.start = start;
            copy.length = length;
            copy.started = true;
        }
        const SLICE: u64 = 4 * 1024 * 1024;
        let length = (copy.length - copy.copied)
            .min(SLICE)
            .min(MAX_EXECUTION_SOURCE_BYTES.saturating_sub(*bytes_read));
        if length == 0 {
            return Ok(false);
        }
        let bytes = self.store.range(
            self.cdn_key,
            &source.key,
            copy.start + copy.copied,
            length as usize,
        )?;
        writer.buffer.extend_from_slice(&bytes);
        *bytes_read += length;
        copy.copied += length;
        if copy.copied == copy.length {
            copy.group += 1;
            copy.copied = 0;
            copy.started = false;
        }
        self.upload_parts(job, writer)?;
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    struct TestRt {
        now: Cell<u64>,
        kv: RefCell<BTreeMap<String, (u64, Value)>>,
        fos_lists: Cell<u32>,
        cas_calls: Cell<u32>,
        fail_cas_on_call: Cell<Option<u32>>,
        cas_error: Cell<&'static str>,
        heap_mib: Cell<Option<u32>>,
        linear_memory_high_water_bytes: Cell<Option<u64>>,
        fos: RefCell<BTreeMap<String, Vec<u8>>>,
        fos_mtimes: RefCell<BTreeMap<String, i64>>,
        trip_linear_memory_on_get: Cell<Option<u64>>,
        watermark_gets: Cell<u32>,
        fresh_plan_gets: Cell<u32>,
        fresh_wm_gets: Cell<u32>,
        trip_wm_gen_zero_on_second_get: Cell<bool>,
        compact_state_cas_calls: Cell<u32>,
        watermark_cas_calls: Cell<u32>,
        saw_compact_lease_write: Cell<bool>,
    }

    impl TestRt {
        fn new(now: u64) -> Self {
            Self {
                now: Cell::new(now),
                kv: RefCell::new(BTreeMap::new()),
                fos_lists: Cell::new(0),
                cas_calls: Cell::new(0),
                fail_cas_on_call: Cell::new(None),
                cas_error: Cell::new("admin_state_write_failed"),
                heap_mib: Cell::new(None),
                linear_memory_high_water_bytes: Cell::new(None),
                fos: RefCell::new(BTreeMap::new()),
                fos_mtimes: RefCell::new(BTreeMap::new()),
                trip_linear_memory_on_get: Cell::new(None),
                watermark_gets: Cell::new(0),
                fresh_plan_gets: Cell::new(0),
                fresh_wm_gets: Cell::new(0),
                trip_wm_gen_zero_on_second_get: Cell::new(false),
                compact_state_cas_calls: Cell::new(0),
                watermark_cas_calls: Cell::new(0),
                saw_compact_lease_write: Cell::new(false),
            }
        }
    }

    fn pct_decode(input: &str) -> String {
        let bytes = input.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                    if let Ok(byte) = u8::from_str_radix(hex_str, 16) {
                        out.push(byte);
                        i += 3;
                        continue;
                    }
                }
            }
            out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn query_param(query: &str, name: &str) -> Option<String> {
        query.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k == name).then(|| pct_decode(v))
        })
    }

    fn test_parquet_bytes(rows: usize) -> Vec<u8> {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;
        let values: Vec<i64> = (0..rows as i64).collect();
        let batch =
            RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(values)) as ArrayRef)])
                .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    impl crate::setup::SetupStores for TestRt {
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

    impl Runtime for TestRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            self.now.get()
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(serde_json::json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(serde_json::json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            if key == WATERMARK_KEY {
                let count = self.watermark_gets.get() + 1;
                self.watermark_gets.set(count);
                if count == 2 && self.trip_wm_gen_zero_on_second_get.get() {
                    self.linear_memory_high_water_bytes
                        .set(Some(LINEAR_MEMORY_STOP_BYTES));
                    return Ok(Some(crate::admin::Record {
                        generation: "1".into(),
                        value: serde_json::json!({
                            "catalog": {
                                "version": super::super::catalog::VERSION,
                                "generation": 0,
                                "compaction_due": true,
                                "next_compaction_check": 0u64,
                            }
                        }),
                    }));
                }
            }
            Ok(self
                .kv
                .borrow()
                .get(key)
                .map(|(g, v)| crate::admin::Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
        }
        fn admin_get_fresh(
            &self,
            key: &str,
            _: &str,
        ) -> Result<Option<crate::admin::Record>, String> {
            if key == super::super::plan_key(super::super::rum::STREAM) {
                self.fresh_plan_gets.set(self.fresh_plan_gets.get() + 1);
            } else if key == watermark_key(super::super::rum::STREAM) {
                self.fresh_wm_gets.set(self.fresh_wm_gets.get() + 1);
            }
            self.admin_get(key)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            let call = self.cas_calls.get() + 1;
            self.cas_calls.set(call);
            if key == STATE_KEY {
                self.compact_state_cas_calls
                    .set(self.compact_state_cas_calls.get() + 1);
                if value["lease_until"].as_u64().unwrap_or(0) > 0 || !value["lease_id"].is_null() {
                    self.saw_compact_lease_write.set(true);
                }
            } else if key == WATERMARK_KEY {
                self.watermark_cas_calls
                    .set(self.watermark_cas_calls.get() + 1);
            }
            if self.fail_cas_on_call.get() == Some(call) {
                return Err(self.cas_error.get().into());
            }
            let mut kv = self.kv.borrow_mut();
            let current = kv.get(key).map(|(g, _)| *g);
            if current.map(|g| g.to_string()).as_deref() != generation {
                return Ok(false);
            }
            let next = current.unwrap_or(0) + 1;
            kv.insert(key.into(), (next, value.clone()));
            Ok(true)
        }
        fn admin_remaining_calls(&self) -> u32 {
            100
        }
        fn heap_mib(&self) -> Option<u32> {
            self.heap_mib.get()
        }
        fn linear_memory_high_water_bytes(&self) -> Option<u64> {
            self.linear_memory_high_water_bytes.get()
        }
        fn admin_fos(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<crate::admin::FosResponse, String> {
            if request.method == "GET" && request.query.contains("list-type=2") {
                self.fos_lists.set(self.fos_lists.get() + 1);
                let prefix = query_param(request.query, "prefix").unwrap_or_default();
                let start_after = query_param(request.query, "start-after");
                let mut xml = String::from("<ListBucketResult>");
                let default_mtime = self.now.get() as i64 - 3600;
                for (key, body) in self.fos.borrow().iter() {
                    if !key.starts_with(&prefix) {
                        continue;
                    }
                    if let Some(after) = start_after.as_deref() {
                        if key.as_str() <= after {
                            continue;
                        }
                    }
                    let mtime = self
                        .fos_mtimes
                        .borrow()
                        .get(key)
                        .copied()
                        .unwrap_or(default_mtime);
                    xml.push_str(&format!(
                        "<Contents><Key>{key}</Key><Size>{}</Size><LastModified>{}</LastModified></Contents>",
                        body.len(),
                        super::super::rfc3339(mtime),
                    ));
                }
                xml.push_str("<IsTruncated>false</IsTruncated></ListBucketResult>");
                return Ok(crate::admin::FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            if request.method == "GET" {
                let key = request.key.trim_start_matches('/');
                if let Some(body) = self.fos.borrow().get(key).cloned() {
                    if let Some(bytes) = self.trip_linear_memory_on_get.get() {
                        self.linear_memory_high_water_bytes.set(Some(bytes));
                    }
                    return Ok(crate::admin::FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                return Ok(crate::admin::FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            if request.method == "POST" && request.query == "delete" {
                let body = std::str::from_utf8(&request.body).unwrap_or_default();
                let mut xml = String::from("<DeleteResult>");
                let mut rest = body;
                while let Some((_, after)) = rest.split_once("<Key>") {
                    let Some((key, next)) = after.split_once("</Key>") else {
                        break;
                    };
                    self.fos.borrow_mut().remove(key);
                    xml.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                    rest = next;
                }
                xml.push_str("</DeleteResult>");
                return Ok(crate::admin::FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            if request.method == "DELETE" {
                return Ok(crate::admin::FosResponse {
                    status: 204,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            Err(format!(
                "unexpected fos call: {} {}",
                request.method, request.query
            ))
        }
        fn admin_cdn_get(
            &self,
            _service_id: &str,
            key: &str,
            _cdn_key: &str,
            _max_bytes: usize,
            _timeout: std::time::Duration,
        ) -> Result<crate::admin::FosResponse, String> {
            let key = key.trim_start_matches('/');
            if let Some(body) = self.fos.borrow().get(key).cloned() {
                if let Some(bytes) = self.trip_linear_memory_on_get.get() {
                    self.linear_memory_high_water_bytes.set(Some(bytes));
                }
                return Ok(crate::admin::FosResponse {
                    status: 200,
                    body,
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            Ok(crate::admin::FosResponse {
                status: 404,
                body: Vec::new(),
                cdn_cache: None,
                retry_after: None,
            })
        }
        fn admin_fos_etag(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
            if request.method == "PUT" {
                use md5::{Digest, Md5};
                let key = request.key.trim_start_matches('/').to_owned();
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                self.fos.borrow_mut().insert(key, request.body);
                return Ok((
                    crate::admin::FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    Some(etag),
                ));
            }
            self.admin_fos(request).map(|response| (response, None))
        }
    }

    fn test_service() -> crate::admin::Service {
        serde_json::from_value(serde_json::json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": true}
        }))
        .unwrap()
    }

    #[test]
    fn rum_compact_performs_zero_fos_lists_when_idle() {
        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };

        // First pass performs the initial scan (1 LIST) and records rum_scanned = true.
        compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.fos_lists.get(), 1);

        // Even after RUM_CHECK_S (and much longer) elapses, idle state must be not due and
        // subsequent passes must perform 0 FOS LISTs when ingest:rum:watermark has not changed.
        rt.now.set(rt.now.get() + RUM_CHECK_S * 10);
        let state = rt
            .admin_get(Dataset::Rum(super::super::rum::ERRORS).state_key())
            .unwrap()
            .unwrap();
        assert!(!rum_due(Some(&state.value), None, rt.now()));

        rt.fos_lists.set(0);
        compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.fos_lists.get(), 0, "idle rum_compact must not LIST FOS");

        // When ingest:rum:watermark advances only client_vitals, client_errors stays asleep;
        // when client_errors advances, only client_errors wakes and scans once.
        let vitals_only = serde_json::json!({
            "run_id": "r0",
            RUM_TABLE_SEQS_FIELD: {
                super::super::rum::ERRORS: 0,
                super::super::rum::VITALS: 1,
            },
        });
        rt.admin_cas(
            &watermark_key(super::super::rum::STREAM),
            None,
            &vitals_only,
        )
        .unwrap();
        let wm = rt
            .admin_get(&watermark_key(super::super::rum::STREAM))
            .unwrap()
            .unwrap();
        assert!(!rum_due(
            Some(&state.value),
            rum_table_marker(super::super::rum::ERRORS, Some(&wm)).as_deref(),
            rt.now()
        ));
        assert!(rum_due(
            None,
            rum_table_marker(super::super::rum::VITALS, Some(&wm)).as_deref(),
            rt.now()
        ));
        rt.fos_lists.set(0);
        compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.fos_lists.get(), 0, "unrelated table bump must not scan");

        let with_errors = serde_json::json!({
            "run_id": "r1",
            RUM_TABLE_SEQS_FIELD: {
                super::super::rum::ERRORS: 1,
                super::super::rum::VITALS: 1,
            },
        });
        rt.admin_cas(
            &watermark_key(super::super::rum::STREAM),
            Some(&wm.generation),
            &with_errors,
        )
        .unwrap();
        let wm = rt
            .admin_get(&watermark_key(super::super::rum::STREAM))
            .unwrap()
            .unwrap();
        let errors_marker = rum_table_marker(super::super::rum::ERRORS, Some(&wm));
        assert!(rum_due(
            Some(&state.value),
            errors_marker.as_deref(),
            rt.now()
        ));

        compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.fos_lists.get(), 1);

        // Once caught up at that table sequence, it goes back to 0 FOS LISTs.
        rt.now.set(rt.now.get() + RUM_CHECK_S * 10);
        let state = rt
            .admin_get(Dataset::Rum(super::super::rum::ERRORS).state_key())
            .unwrap()
            .unwrap();
        assert!(!rum_due(
            Some(&state.value),
            errors_marker.as_deref(),
            rt.now()
        ));
        rt.fos_lists.set(0);
        compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.fos_lists.get(), 0);
    }

    #[test]
    fn next_rum_table_seqs_and_marker_track_each_table_independently() {
        let out = |key: &str| super::super::worker::Output {
            key: key.to_owned(),
            ..Default::default()
        };
        let vitals = out(
            "processed/rum/client_vitals/year=2026/month=12/day=01/hour=00/window=1-2-a-n1.parquet",
        );
        let errors = out("tenant/processed/rum/client_errors/year=2026/month=12/day=01/hour=00/window=1-2-a-n1.parquet");
        let s1 = next_rum_table_seqs(None, std::slice::from_ref(&vitals));
        assert_eq!(s1[super::super::rum::VITALS], 1);
        assert_eq!(s1[super::super::rum::ERRORS], 0);
        let wm1 = crate::admin::Record {
            generation: "1".into(),
            value: serde_json::json!({ RUM_TABLE_SEQS_FIELD: s1 }),
        };
        assert_eq!(
            rum_table_marker(super::super::rum::VITALS, Some(&wm1)).as_deref(),
            Some("seq:1")
        );
        assert_eq!(
            rum_table_marker(super::super::rum::ERRORS, Some(&wm1)),
            None
        );

        let s2 = next_rum_table_seqs(Some(&wm1.value), &[errors]);
        assert_eq!(s2[super::super::rum::VITALS], 1);
        assert_eq!(s2[super::super::rum::ERRORS], 1);
        let wm2 = crate::admin::Record {
            generation: "2".into(),
            value: serde_json::json!({ RUM_TABLE_SEQS_FIELD: s2 }),
        };
        assert_eq!(
            rum_table_marker(super::super::rum::VITALS, Some(&wm2)).as_deref(),
            Some("seq:1")
        );
        assert_eq!(
            rum_table_marker(super::super::rum::ERRORS, Some(&wm2)).as_deref(),
            Some("seq:1")
        );

        // No outputs leaves both counters unchanged.
        let s3 = next_rum_table_seqs(Some(&wm2.value), &[]);
        assert_eq!(s3, wm2.value[RUM_TABLE_SEQS_FIELD]);

        // Missing rum_table_seqs returns None (no legacy generation fallback).
        let legacy = crate::admin::Record {
            generation: "9".into(),
            value: serde_json::json!({ "run_id": "legacy" }),
        };
        assert_eq!(
            rum_table_marker(super::super::rum::ERRORS, Some(&legacy)),
            None
        );
    }

    #[test]
    fn request_compact_skips_watermark_cas_when_compaction_due_is_already_false() {
        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let wm_value = serde_json::json!({
            "catalog": {
                "version": super::super::catalog::VERSION,
                "generation": 0,
                "compaction_due": false,
                "next_compaction_check": 1_699_999_000u64,
            }
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value.clone()));
        let state = State {
            state_epoch: STATE_EPOCH,
            catalog_generation: Some(0),
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            Dataset::Request.state_key().into(),
            (1, serde_json::to_value(&state).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(
            rt.kv.borrow()[WATERMARK_KEY],
            (1, wm_value),
            "WATERMARK_KEY generation must not bump when compaction_due is already false"
        );
        // Clean idle scan skips acquiring a lease, skips compact_state write, and skips WATERMARK_KEY CAS.
        assert_eq!(rt.cas_calls.get(), 0);
        assert_eq!(rt.compact_state_cas_calls.get(), 0);
        assert_eq!(rt.watermark_cas_calls.get(), 0);
        assert!(!rt.saw_compact_lease_write.get());
    }

    #[test]
    fn request_compact_clears_compaction_due_without_rereading_when_generation_matches() {
        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let wm_value = serde_json::json!({
            "catalog": {
                "version": super::super::catalog::VERSION,
                "generation": 0,
                "compaction_due": true,
                "next_compaction_check": 0u64,
            }
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value));
        let state = State {
            state_epoch: STATE_EPOCH,
            catalog_generation: Some(0),
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            Dataset::Request.state_key().into(),
            (1, serde_json::to_value(&state).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        let (wm_gen, wm_after) = &rt.kv.borrow()[WATERMARK_KEY];
        assert_eq!(*wm_gen, 2);
        assert_eq!(wm_after["catalog"]["compaction_due"], false);
        assert_eq!(
            wm_after["catalog"]["next_compaction_check"],
            rt.now.get() + REQUEST_IDLE_CHECK_S
        );
        assert_eq!(rt.cas_calls.get(), 1);
        assert_eq!(rt.compact_state_cas_calls.get(), 0);
        assert_eq!(rt.watermark_cas_calls.get(), 1);
        assert!(!rt.saw_compact_lease_write.get());
    }

    #[test]
    fn request_compact_skips_watermark_reread_when_catalog_generation_is_none() {
        let rt = TestRt::new(1_700_000_000);
        rt.trip_wm_gen_zero_on_second_get.set(true);
        let svc = test_service();
        let wm_value = serde_json::json!({
            "catalog": {
                "version": super::super::catalog::VERSION,
                "generation": 1,
                "recent": [{
                    "cursor": "svc:1",
                    "generation": 1,
                    "committed_at": null,
                    "manifest": "processed/_catalog/m.json",
                }],
                "compaction_due": true,
                "next_compaction_check": 0u64,
            }
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value.clone()));
        let cursor_key = "processed/_catalog/cur.json".to_owned();
        rt.fos.borrow_mut().insert(
            cursor_key.clone(),
            serde_json::to_vec(&serde_json::json!({
                "version": super::super::catalog::VERSION,
                "service": "svc",
                "from": 0,
                "to": i64::MAX,
                "summary": false,
                "generation": 0,
                "created": 1_700_000_000u64,
                "days": [],
                "day": 0,
                "hours": [],
                "hour": 0,
                "current": null,
                "offset": 0,
                "summary_offset": 0,
                "retired": [],
                "seen": [],
                "summaries_seen": [],
                "summary_bounds": [0, i64::MAX],
            }))
            .unwrap(),
        );
        let state = State {
            state_epoch: STATE_EPOCH,
            catalog_generation: Some(0),
            catalog_cursor: Some(cursor_key),
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            Dataset::Request.state_key().into(),
            (1, serde_json::to_value(&state).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.more_pending);
        assert_eq!(report.next_check_at, None);
        assert_eq!(
            rt.watermark_gets.get(),
            2,
            "must not re-read WATERMARK_KEY at end of pass when catalog_generation is None"
        );
        assert_eq!(rt.kv.borrow()[WATERMARK_KEY], (1, wm_value));
    }

    #[test]
    fn idle_request_compact_sets_bounded_next_check_at_and_respects_queue_grace() {
        let now = 1_700_000_000u64;
        let rt = TestRt::new(now);
        let svc = test_service();
        let wm_value = serde_json::json!({
            "catalog": {
                "version": super::super::catalog::VERSION,
                "generation": 0,
                "compaction_due": false,
                "next_compaction_check": now - 60,
            }
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value));
        let empty_state = State {
            state_epoch: STATE_EPOCH,
            catalog_generation: Some(0),
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            Dataset::Request.state_key().into(),
            (1, serde_json::to_value(&empty_state).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert_eq!(report.next_check_at, Some(now + REQUEST_IDLE_CHECK_S));
        assert_eq!(
            rt.compact_state_cas_calls.get(),
            0,
            "idle request pass must skip KV write when only next_check changed"
        );

        let queued_at = now - 400;
        let queued_state = State {
            state_epoch: STATE_EPOCH,
            catalog_generation: Some(0),
            clean_target: Some(MAX_COMPACT_BYTES),
            queue: vec![Queued {
                compact: "processed/request/compact=a.parquet".into(),
                keys: vec!["processed/request/window=a.parquet".into()],
                at: queued_at,
                ..Queued::default()
            }],
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            Dataset::Request.state_key().into(),
            (1, serde_json::to_value(&queued_state).unwrap()),
        );
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert_eq!(report.next_check_at, Some(queued_at + DELETE_GRACE_S));
        assert_eq!(
            rt.compact_state_cas_calls.get(),
            0,
            "idle queued request pass must skip KV write when only next_check changed"
        );
    }

    #[test]
    fn worker_target_bytes_caps_large_targets_and_preserves_smaller_ones() {
        assert_eq!(worker_target_bytes(None), None);
        assert_eq!(
            worker_target_bytes(Some(128 << 20)),
            Some(MAX_COMPACT_BYTES)
        );
        assert_eq!(worker_target_bytes(Some(2 << 20)), Some(2 << 20));
        assert_eq!(worker_day_target_bytes(None), None);
        assert_eq!(
            worker_day_target_bytes(Some(128 << 20)),
            Some(MAX_DAY_COMPACT_BYTES)
        );
        assert_eq!(
            MAX_DAY_COMPACT_BYTES, PART_BYTES as u64,
            "day compact cap matches streaming part size (8 MiB)"
        );
        assert_eq!(worker_day_target_bytes(Some(8 << 20)), Some(8 << 20));
        assert_eq!(worker_day_target_bytes(Some(4 << 20)), Some(4 << 20));
    }

    #[test]
    fn compact_pass_treats_lease_acquire_admin_state_write_failed_as_state_lag() {
        let rt = TestRt::new(1_700_000_000);
        rt.fail_cas_on_call.set(Some(1));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.cas_calls.get(), 1);
        assert!(report.more_pending);
        assert_eq!(report.stopped.as_deref(), Some("state_lag"));
        assert!(report.errors.is_empty());
    }

    #[test]
    fn compact_pass_treats_final_save_admin_state_write_failed_as_state_lag() {
        let rt = TestRt::new(1_700_000_000);
        rt.fail_cas_on_call.set(Some(2));
        let svc = test_service();
        let table = super::super::rum::ERRORS;
        let root = Dataset::Rum(table).root(&svc);
        let hour = 1_699_999_200i64 - 4 * 3600;
        let body = test_parquet_bytes(2);
        rt.fos.borrow_mut().insert(
            super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2),
            body.clone(),
        );
        rt.fos.borrow_mut().insert(
            super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2),
            body,
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(&store, "ck", 64 << 20, 0, None, Dataset::Rum(table)).unwrap();
        assert_eq!(rt.cas_calls.get(), 2);
        assert!(report.more_pending);
        assert_eq!(report.stopped.as_deref(), Some("state_lag"));
        assert!(report.errors.is_empty());
    }

    #[test]
    fn compact_pass_treats_lease_acquire_backend_deadline_as_state_lag() {
        let rt = TestRt::new(1_700_000_000);
        rt.cas_error.set("backend_deadline");
        rt.fail_cas_on_call.set(Some(1));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.cas_calls.get(), 1);
        assert!(report.more_pending);
        assert_eq!(report.stopped.as_deref(), Some("state_lag"));
        assert!(report.errors.is_empty());
    }

    #[test]
    fn compact_pass_treats_final_save_backend_deadline_as_state_lag() {
        let rt = TestRt::new(1_700_000_000);
        rt.cas_error.set("backend_deadline");
        rt.fail_cas_on_call.set(Some(2));
        let svc = test_service();
        let table = super::super::rum::ERRORS;
        let root = Dataset::Rum(table).root(&svc);
        let hour = 1_699_999_200i64 - 4 * 3600;
        let body = test_parquet_bytes(2);
        rt.fos.borrow_mut().insert(
            super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2),
            body.clone(),
        );
        rt.fos.borrow_mut().insert(
            super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2),
            body,
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(&store, "ck", 64 << 20, 0, None, Dataset::Rum(table)).unwrap();
        assert_eq!(rt.cas_calls.get(), 2);
        assert!(report.more_pending);
        assert_eq!(report.stopped.as_deref(), Some("state_lag"));
        assert!(report.errors.is_empty());
    }

    #[test]
    fn compact_pass_stops_with_heap_limit_under_high_linear_memory() {
        let rt = TestRt::new(1_700_000_000);
        rt.heap_mib.set(Some(60));
        rt.linear_memory_high_water_bytes
            .set(Some(LINEAR_MEMORY_STOP_BYTES));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            64 << 20,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(report.stopped.as_deref(), Some("heap_limit"));
        assert!(report.more_pending);
    }

    #[test]
    fn resume_upload_splits_job_instead_of_looping_when_restore_trips_heap_limit() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use parquet::arrow::ArrowWriter;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use std::sync::Arc;

        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let batch = RecordBatch::try_from_iter([(
            "v",
            Arc::new(Int64Array::from(vec![1i64, 2])) as ArrayRef,
        )])
        .unwrap();
        let mut pw = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        pw.write(&batch).unwrap();
        let pq = pw.into_inner().unwrap();
        let meta = SerializedFileReader::new(Bytes::from(pq))
            .unwrap()
            .metadata()
            .clone();
        let cp = checkpoint::Writer::new(&meta).checkpoint().unwrap();
        let cp_key = "processed/_compact_work/test.bin".to_owned();
        rt.fos.borrow_mut().insert(cp_key.clone(), cp);
        rt.trip_linear_memory_on_get
            .set(Some(LINEAR_MEMORY_STOP_BYTES));

        let sources: Vec<Candidate> = (0..4)
            .map(|i| Candidate {
                key: format!(
                    "processed/request/year=2026/month=12/day=02/hour={i:02}/compact=1796169600-1796173200-c3-n10.parquet"
                ),
                start: 1_700_000_000 + i * 3600,
                end: 1_700_003_600 + i * 3600,
                rows: 10,
                size: 1000,
            })
            .collect();
        let state = State {
            job: Some(Job {
                version: 1,
                sources,
                upload: Upload {
                    key: "processed/request/year=2026/month=12/day=02/compact=1-2-c12-n40-abc.parquet"
                        .into(),
                    id: "upload-1".into(),
                },
                next: 2,
                etags: Vec::new(),
                checkpoint: Some(cp_key),
                complete: false,
                bytes: 0,
                etag: String::new(),
                metadata: None,
                footer_len: None,
                aborting: false,
                copying: None,
            }),
            ..State::default()
        };
        let state_key = Dataset::Request.state_key();
        rt.kv
            .borrow_mut()
            .insert(state_key.into(), (1, serde_json::to_value(&state).unwrap()));

        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(&store, "ck", 64 << 20, 0, None, Dataset::Request).unwrap();
        assert_eq!(report.stopped.as_deref(), Some("heap_limit"));
        assert!(report.more_pending);
        let saved: State = serde_json::from_value(rt.kv.borrow()[state_key].1.clone()).unwrap();
        assert!(
            saved.job.is_none(),
            "stuck job should be discarded instead of looping forever"
        );
        assert_eq!(
            saved.group_limit, 0,
            "heap_limit must never poison group_limit for future c2+ merges"
        );
        assert_eq!(saved.heap_byte_limit, 2000);
        assert_eq!(saved.split_sources_once, 2);
        assert!(saved.skip.is_empty());
    }

    #[test]
    fn resume_upload_caps_group_limit_when_single_compacted_source_trips_heap_limit() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use parquet::arrow::ArrowWriter;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use std::sync::Arc;

        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let batch = RecordBatch::try_from_iter([(
            "v",
            Arc::new(Int64Array::from(vec![1i64, 2])) as ArrayRef,
        )])
        .unwrap();
        let mut pw = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        pw.write(&batch).unwrap();
        let pq = pw.into_inner().unwrap();
        let meta = SerializedFileReader::new(Bytes::from(pq))
            .unwrap()
            .metadata()
            .clone();
        let cp = checkpoint::Writer::new(&meta).checkpoint().unwrap();
        let cp_key = "processed/_compact_work/test-next1.bin".to_owned();
        rt.fos.borrow_mut().insert(cp_key.clone(), cp);
        rt.trip_linear_memory_on_get
            .set(Some(LINEAR_MEMORY_STOP_BYTES));

        let sources = vec![
            Candidate {
                key: "processed/request/year=2026/month=12/day=02/hour=00/compact=1796169600-1796173200-c6-n85219.parquet".into(),
                start: 1_700_000_000,
                end: 1_700_003_600,
                rows: 85219,
                size: 8_418_506,
            },
            Candidate {
                key: "processed/request/year=2026/month=12/day=02/hour=01/compact=1796173200-1796176800-c2-n18375.parquet".into(),
                start: 1_700_003_600,
                end: 1_700_007_200,
                rows: 18375,
                size: 1_800_000,
            },
        ];
        let state = State {
            job: Some(Job {
                version: 1,
                sources,
                upload: Upload {
                    key: "processed/request/year=2026/month=12/day=02/compact=1-2-c8-n103594-xyz.parquet".into(),
                    id: "upload-next1".into(),
                },
                next: 1,
                etags: Vec::new(),
                checkpoint: Some(cp_key),
                complete: false,
                bytes: 0,
                etag: String::new(),
                metadata: None,
                footer_len: None,
                aborting: false,
                copying: None,
            }),
            ..State::default()
        };
        let state_key = Dataset::Request.state_key();
        rt.kv
            .borrow_mut()
            .insert(state_key.into(), (1, serde_json::to_value(&state).unwrap()));

        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(&store, "ck", 64 << 20, 0, None, Dataset::Request).unwrap();
        assert_eq!(report.stopped.as_deref(), Some("heap_limit"));
        assert!(report.more_pending);
        let saved: State = serde_json::from_value(rt.kv.borrow()[state_key].1.clone()).unwrap();
        assert!(
            saved.job.is_none(),
            "job stuck at next == 1 should be discarded instead of staying wedged"
        );
        assert_eq!(
            saved.group_limit, 0,
            "heap_limit on 2-source job must never set group_limit"
        );
        assert_eq!(
            saved.skip,
            vec!["processed/request/year=2026/month=12/day=02/hour=00/compact=1796169600-1796173200-c6-n85219.parquet".to_owned()],
            "2-source heap_limit should skip only the oversized source"
        );
    }

    #[test]
    fn resume_upload_caps_group_limit_when_completed_sources_job_trips_heap_limit_on_finish() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use parquet::arrow::ArrowWriter;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use std::sync::Arc;

        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let batch = RecordBatch::try_from_iter([(
            "v",
            Arc::new(Int64Array::from(vec![1i64, 2])) as ArrayRef,
        )])
        .unwrap();
        let mut pw = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        pw.write(&batch).unwrap();
        let pq = pw.into_inner().unwrap();
        let meta = SerializedFileReader::new(Bytes::from(pq))
            .unwrap()
            .metadata()
            .clone();
        let cp = checkpoint::Writer::new(&meta).checkpoint().unwrap();
        let cp_key = "processed/_compact_work/test-next-len.bin".to_owned();
        rt.fos.borrow_mut().insert(cp_key.clone(), cp);
        rt.trip_linear_memory_on_get
            .set(Some(LINEAR_MEMORY_STOP_BYTES));

        let sources = vec![
            Candidate {
                key: "processed/request/year=2026/month=12/day=02/hour=00/compact=1796191200-1796209200-c2-n76584.parquet".into(),
                start: 1_700_000_000,
                end: 1_700_003_600,
                rows: 76584,
                size: 7_161_033,
            },
            Candidate {
                key: "processed/request/year=2026/month=12/day=02/hour=11/compact=1796209200-1796212800-c3-n20924.parquet".into(),
                start: 1_700_003_600,
                end: 1_700_007_200,
                rows: 20924,
                size: 2_044_168,
            },
        ];
        let state = State {
            group_limit: 0,
            job: Some(Job {
                version: 1,
                sources,
                upload: Upload {
                    key:
                        "processed/request/year=2026/month=12/day=02/compact=1-2-c5-n97508.parquet"
                            .into(),
                    id: "upload-next-len".into(),
                },
                next: 2,
                etags: Vec::new(),
                checkpoint: Some(cp_key),
                complete: false,
                bytes: 0,
                etag: String::new(),
                metadata: None,
                footer_len: None,
                aborting: false,
                copying: None,
            }),
            ..State::default()
        };
        let state_key = Dataset::Request.state_key();
        rt.kv
            .borrow_mut()
            .insert(state_key.into(), (1, serde_json::to_value(&state).unwrap()));

        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(&store, "ck", 64 << 20, 0, None, Dataset::Request).unwrap();
        assert_eq!(report.stopped.as_deref(), Some("heap_limit"));
        assert!(report.more_pending);
        let saved: State = serde_json::from_value(rt.kv.borrow()[state_key].1.clone()).unwrap();
        assert!(
            saved.job.is_none(),
            "job stuck at next == sources.len() under heap_limit should be discarded"
        );
        assert_eq!(
            saved.group_limit, 0,
            "heap_limit at end of 2-source job must not poison group_limit"
        );
        assert_eq!(
            saved.skip,
            vec!["processed/request/year=2026/month=12/day=02/hour=00/compact=1796191200-1796209200-c2-n76584.parquet".to_owned()],
            "2-source heap_limit should skip only the larger source while keeping the smaller compact eligible"
        );
    }

    #[test]
    fn legacy_state_epoch_zero_heals_poisoned_group_limit_and_window_skips() {
        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let state = State {
            state_epoch: 0,
            clean_target: Some(MAX_COMPACT_BYTES),
            group_limit: 2,
            skip: vec![
                "processed/request/year=2026/month=12/day=03/hour=00/window=1796256000-1796256120-a-n5.parquet".into(),
                "processed/request/year=2026/month=12/day=01/hour=07/compact=1796108400-1796108520-c6-n867-abc.parquet".into(),
            ],
            clean_days: [(1_700_000_000, "day-key".into())].into_iter().collect(),
            clean_hours: [(1_700_000_000, 10)].into_iter().collect(),
            ..State::default()
        };
        let state_key = Dataset::Request.state_key();
        rt.kv
            .borrow_mut()
            .insert(state_key.into(), (1, serde_json::to_value(&state).unwrap()));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        let saved: State = serde_json::from_value(rt.kv.borrow()[state_key].1.clone()).unwrap();
        assert_eq!(saved.state_epoch, STATE_EPOCH);
        assert_eq!(saved.group_limit, 0);
        assert_eq!(
            saved.skip,
            vec!["processed/request/year=2026/month=12/day=01/hour=07/compact=1796108400-1796108520-c6-n867-abc.parquet".to_owned()]
        );
        assert!(saved.clean_days.is_empty());
        assert!(saved.clean_hours.is_empty());
    }

    #[test]
    fn report_classifies_chain_blocking_stops_without_collapsing_other_reasons() {
        for (stopped, expected) in [
            ("lease_held", StopClassification::LeaseHeld),
            ("lease_conflict", StopClassification::LeaseConflict),
            ("state_lag", StopClassification::StateLag),
            (
                "future_dynamic_reason:é🎉",
                StopClassification::Other("future_dynamic_reason:é🎉"),
            ),
        ] {
            let report = Report {
                stopped: Some(stopped.into()),
                ..Report::default()
            };
            assert_eq!(report.stop_classification(), Some(expected));
        }
        assert_eq!(Report::default().stop_classification(), None);
    }

    #[test]
    fn stop_classification_only_blocks_lease_and_state_stops() {
        for (classification, expected) in [
            (StopClassification::LeaseHeld, true),
            (StopClassification::LeaseConflict, true),
            (StopClassification::StateLag, true),
            (StopClassification::Other("call_budget"), false),
        ] {
            assert_eq!(classification.blocks_pass_chain(), expected);
        }
    }

    #[test]
    fn report_serializes_every_existing_and_dynamic_stopped_reason_verbatim() {
        for stopped in [
            "data_reset",
            "lease_held",
            "lease_conflict",
            "state_lag",
            "call_budget",
            "watermark_conflict",
            "wall_limit",
            "vcpu_limit",
            "heap_limit",
            "future_dynamic_reason:é🎉",
        ] {
            let report = Report {
                stopped: Some(stopped.into()),
                ..Report::default()
            };
            let value = serde_json::to_value(report).unwrap();
            assert_eq!(
                value,
                serde_json::json!({
                    "compacts": 0,
                    "sources": 0,
                    "rows": 0,
                    "bytes_written": 0,
                    "deleted": 0,
                    "failed": 0,
                    "more_pending": false,
                    "errors": [],
                    "stopped": stopped,
                })
            );
        }
    }

    #[test]
    fn report_round_trips_cas_read_back_and_skip_counters() {
        let report = Report {
            read_backs: 3,
            read_back_retries: 2,
            state_lag_events: 1,
            cas_conflicts: 2,
            bloom_written: 1,
            sources_skipped: 4,
            ..Report::default()
        };
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["read_backs"], 3);
        assert_eq!(value["read_back_retries"], 2);
        assert_eq!(value["state_lag_events"], 1);
        assert_eq!(value["cas_conflicts"], 2);
        assert_eq!(value["bloom_written"], 1);
        assert_eq!(value["sources_skipped"], 4);
        let decoded: Report = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.read_backs, 3);
        assert_eq!(decoded.read_back_retries, 2);
        assert_eq!(decoded.state_lag_events, 1);
        assert_eq!(decoded.cas_conflicts, 2);
        assert_eq!(decoded.bloom_written, 1);
        assert_eq!(decoded.sources_skipped, 4);
        let empty: Report = serde_json::from_value(serde_json::json!({
            "compacts": 0,
            "sources": 0,
            "rows": 0,
            "bytes_written": 0,
            "deleted": 0,
            "failed": 0,
            "more_pending": false,
            "errors": [],
        }))
        .unwrap();
        assert_eq!(empty.read_backs, 0);
        assert_eq!(empty.cas_conflicts, 0);
        assert_eq!(empty.bloom_written, 0);
        assert_eq!(empty.sources_skipped, 0);
    }

    #[test]
    fn extract_source_bloom_hashes_skips_when_unaffordable_or_exhausted() {
        let bytes = Bytes::from(test_parquet_bytes(2));
        let reader = SerializedFileReader::new(bytes.clone()).unwrap();
        let meta = Arc::new(reader.metadata().clone());
        let writer = checkpoint::Writer::new(&meta);

        assert!(extract_source_bloom_hashes(&writer, &bytes, &meta, false).is_empty());
        let extracted = extract_source_bloom_hashes(&writer, &bytes, &meta, true);
        assert_eq!(
            extracted,
            crate::ingest::bloom_sidecar::extract_bf_hashes(bytes.clone())
        );

        let mut full_writer = checkpoint::Writer::new(&meta);
        let mut filler = BTreeMap::new();
        filler.insert(
            "ip".to_string(),
            (0..checkpoint::MAX_TOTAL_BLOOM_HASHES as u64).collect(),
        );
        full_writer.bloom_hashes.push(filler);
        assert!(extract_source_bloom_hashes(&full_writer, &bytes, &meta, true).is_empty());

        let m1 = (bytes.clone(), meta.clone());
        let m2 = (bytes, meta);
        let (rewritten, rewritten_meta, bf_skipped) = rewrite(&[m1, m2], false, 100).unwrap();
        assert!(bf_skipped.is_empty());
        let reparsed = SerializedFileReader::new(rewritten).unwrap();
        assert_eq!(
            rewritten_meta.file_metadata().num_rows(),
            reparsed.metadata().file_metadata().num_rows()
        );
        assert_eq!(
            rewritten_meta.num_row_groups(),
            reparsed.metadata().num_row_groups()
        );
    }

    #[test]
    fn rum_single_put_compacts_multiple_groups_in_one_pass_and_skips_empty_confirmation() {
        let hour = 1_699_999_200i64;
        let now = (hour + 4 * 3600) as u64;
        let svc = test_service();
        let root = Dataset::Rum(super::super::rum::ERRORS).root(&svc);
        let body = test_parquet_bytes(2);

        // Two closed hours each with 3 windows compact into 2 compacts in a single pass with
        // more_pending == false and zero extra confirmation passes.
        let rt = TestRt::new(now);
        for h in [hour, hour + 3600] {
            for i in 0..3 {
                let start = h + i * 60;
                let key =
                    super::super::processed_key(&root, start, start + 60, "abcdef012345s0", 2);
                rt.fos.borrow_mut().insert(key, body.clone());
            }
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(report.compacts, 2);
        assert_eq!(report.sources, 6);
        assert_eq!(report.rows, 12);
        assert_eq!(report.created_files.len(), 2);
        assert!(!report.more_pending);
        assert_eq!(rt.cas_calls.get(), 2, "only lease acquire and final save");
        let saved: State = serde_json::from_value(
            rt.kv.borrow()[Dataset::Rum(super::super::rum::ERRORS).state_key()]
                .1
                .clone(),
        )
        .unwrap();
        assert!(saved.job.is_none());
        assert_eq!(saved.queue.len(), 2);
        assert!(saved.rum_scanned);
        assert!(!rum_due(
            Some(&serde_json::to_value(&saved).unwrap()),
            None,
            now
        ));

        // One closed hour with 34 windows compacts into 2 compacts (32 + 2) in pass 1, keeps
        // more_pending == true with next_hour pinned back to `hour` so pass 2 merges them into
        // one compact and finishes with more_pending == false (no pass 3).
        let rt = TestRt::new(now);
        for i in 0..34 {
            let start = hour + i * 60;
            let key = super::super::processed_key(&root, start, start + 60, "abcdef012345s0", 2);
            rt.fos.borrow_mut().insert(key, body.clone());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let first = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert!(first.errors.is_empty(), "{:?}", first.errors);
        assert_eq!(first.compacts, 2);
        assert_eq!(first.sources, 34);
        assert!(first.more_pending);
        let saved_first: State = serde_json::from_value(
            rt.kv.borrow()[Dataset::Rum(super::super::rum::ERRORS).state_key()]
                .1
                .clone(),
        )
        .unwrap();
        assert!(saved_first.job.is_none());
        assert_eq!(saved_first.next_hour, Some(hour));
        assert_eq!(saved_first.rum_recheck_at, Some(now));

        let second = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert!(second.errors.is_empty(), "{:?}", second.errors);
        assert_eq!(second.compacts, 1);
        assert_eq!(second.sources, 2);
        assert!(!second.more_pending);
    }

    #[test]
    fn rum_scan_loads_publication_lazily_only_for_uncovered_aged_windows() {
        let hour = 1_699_999_200i64;
        let now = (hour + 4 * 3600) as u64;
        let svc = test_service();
        let root = Dataset::Rum(super::super::rum::ERRORS).root(&svc);
        let body = test_parquet_bytes(2);

        // Empty folder: 0 fresh publication reads.
        let rt = TestRt::new(now);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(rt.fresh_plan_gets.get(), 0);
        assert_eq!(rt.fresh_wm_gets.get(), 0);

        // Compact-only folder: 0 fresh publication reads.
        let rt = TestRt::new(now);
        let w0 = super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2);
        let w1 = super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2);
        let folder = format!("{root}{}", hour_dir(hour));
        let compact_file = compact::compact_key(
            &folder,
            hour as u64,
            (hour + 120) as u64,
            &[w0.clone(), w1.clone()],
            4,
        );
        rt.fos.borrow_mut().insert(compact_file, body.clone());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.fresh_plan_gets.get(), 0);
        assert_eq!(rt.fresh_wm_gets.get(), 0);

        // Young uncovered windows (< RUM_MIN_AGE_S): 0 fresh publication reads.
        let rt = TestRt::new(now);
        rt.fos.borrow_mut().insert(w0.clone(), body.clone());
        rt.fos_mtimes
            .borrow_mut()
            .insert(w0.clone(), now as i64 - 60);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert_eq!(rt.fresh_plan_gets.get(), 0);
        assert_eq!(rt.fresh_wm_gets.get(), 0);

        // Multiple uncovered aged windows across 2 hours: loaded exactly once.
        let rt = TestRt::new(now);
        let w2 = super::super::processed_key(&root, hour + 3600, hour + 3660, "abcdef012345s0", 2);
        rt.fos.borrow_mut().insert(w0, body.clone());
        rt.fos.borrow_mut().insert(w1, body.clone());
        rt.fos.borrow_mut().insert(w2, body);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(rt.fresh_plan_gets.get(), 1);
        assert_eq!(rt.fresh_wm_gets.get(), 1);
    }

    #[test]
    fn rum_lazy_lease_skips_lease_on_clean_scan_and_idle_queued_item() {
        let hour = 1_699_999_200i64;
        let now = (hour + 4 * 3600) as u64;
        let svc = test_service();
        let table = super::super::rum::ERRORS;
        let state_key = Dataset::Rum(table).state_key();
        let wm_key = watermark_key(super::super::rum::STREAM);
        let root = Dataset::Rum(table).root(&svc);

        // Clean RUM scan triggered by a new watermark sequence writes once without acquiring a lease.
        let rt = TestRt::new(now);
        rt.kv.borrow_mut().insert(
            wm_key.clone(),
            (
                2,
                serde_json::json!({ RUM_TABLE_SEQS_FIELD: { table: 2u64 } }),
            ),
        );
        let initial = State {
            rum_scanned: true,
            rum_watermark_gen: Some("seq:1".into()),
            next_hour: Some(hour - RUM_REVISIT_S + 4 * 3600),
            next_check: u64::MAX,
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            state_key.into(),
            (1, serde_json::to_value(&initial).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(table),
        )
        .unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(rt.cas_calls.get(), 1);
        assert!(!rt.saw_compact_lease_write.get());
        let saved = &rt.kv.borrow()[state_key].1;
        assert_eq!(saved["rum_watermark_gen"], "seq:2");
        assert_eq!(saved["rum_scanned"], true);
        assert!(saved["next_check"].as_u64().unwrap() > now);

        // Idle RUM pass with only a non-due queued item writes 0 times and acquires 0 leases.
        let rt = TestRt::new(now);
        let queued_at = now - 60;
        rt.kv.borrow_mut().insert(
            wm_key.clone(),
            (
                2,
                serde_json::json!({ RUM_TABLE_SEQS_FIELD: { table: 2u64 } }),
            ),
        );
        let queued = State {
            rum_scanned: true,
            rum_watermark_gen: Some("seq:2".into()),
            next_hour: Some(hour),
            next_check: queued_at + DELETE_GRACE_S,
            queue: vec![Queued {
                compact: format!("{root}compact=a.parquet"),
                keys: vec![format!("{root}window=a.parquet")],
                at: queued_at,
                ..Queued::default()
            }],
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            state_key.into(),
            (1, serde_json::to_value(&queued).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(table),
        )
        .unwrap();
        assert_eq!(rt.cas_calls.get(), 0);
        assert!(!rt.saw_compact_lease_write.get());

        // Real RUM merge work still acquires a lease lazily before mutating FOS and releases it.
        let rt = TestRt::new(now);
        let body = test_parquet_bytes(2);
        let w0 = super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2);
        let w1 = super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2);
        rt.fos.borrow_mut().insert(w0, body.clone());
        rt.fos.borrow_mut().insert(w1, body);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(table),
        )
        .unwrap();
        assert_eq!(report.compacts, 1);
        assert_eq!(rt.cas_calls.get(), 2);
        assert_eq!(rt.kv.borrow()[state_key].1["lease_until"], 0);
    }

    #[test]
    fn write_uses_authoritative_cas_gen_and_falls_back_cleanly() {
        use std::collections::VecDeque;

        struct CasTestRt {
            kv: RefCell<BTreeMap<String, (String, Value)>>,
            responses: RefCell<VecDeque<(bool, Option<String>)>>,
            seen_gens: RefCell<Vec<Option<String>>>,
            fresh_gets: Cell<u32>,
            land_on_false: Cell<bool>,
        }
        impl crate::setup::SetupStores for CasTestRt {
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
        impl Runtime for CasTestRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(serde_json::json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(serde_json::json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                Ok(self
                    .kv
                    .borrow()
                    .get(key)
                    .map(|(g, v)| crate::admin::Record {
                        generation: g.clone(),
                        value: v.clone(),
                    }))
            }
            fn admin_get_fresh(
                &self,
                key: &str,
                _: &str,
            ) -> Result<Option<crate::admin::Record>, String> {
                self.fresh_gets.set(self.fresh_gets.get() + 1);
                self.admin_get(key)
            }
            fn admin_cas_gen(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<(bool, Option<String>), String> {
                self.seen_gens
                    .borrow_mut()
                    .push(generation.map(str::to_owned));
                let (ok, ret_gen) = self.responses.borrow_mut().pop_front().unwrap();
                if ok {
                    let stored_gen = ret_gen.clone().unwrap_or_else(|| "7".into());
                    self.kv
                        .borrow_mut()
                        .insert(key.into(), (stored_gen, value.clone()));
                } else if self.land_on_false.get() {
                    self.kv
                        .borrow_mut()
                        .insert(key.into(), ("9".into(), value.clone()));
                }
                Ok((ok, ret_gen))
            }
            fn admin_remaining_calls(&self) -> u32 {
                100
            }
            fn admin_fos(
                &self,
                _: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                Err("unexpected fos call".into())
            }
        }

        let svc = test_service();
        let state_key = Dataset::Rum(super::super::rum::ERRORS).state_key();

        // (true, Some("42")): zero read-backs, zero fresh reads, next CAS receives Some("42").
        let rt = CasTestRt {
            kv: RefCell::new(BTreeMap::new()),
            responses: RefCell::new(VecDeque::from([
                (true, Some("42".into())),
                (true, Some("43".into())),
            ])),
            seen_gens: RefCell::new(Vec::new()),
            fresh_gets: Cell::new(0),
            land_on_false: Cell::new(false),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Rum(super::super::rum::ERRORS),
            root: Dataset::Rum(super::super::rum::ERRORS).root(&svc),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now: 1_700_000_000,
            state: State::default(),
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: true,
            lease_secs: 70,
        };
        run.save().unwrap();
        assert_eq!(run.report.read_backs, 0);
        assert_eq!(run.report.read_back_retries, 0);
        assert_eq!(rt.fresh_gets.get(), 0);
        assert_eq!(run.generation.as_deref(), Some("42"));
        run.state.next_check = 1_700_000_100;
        run.save().unwrap();
        assert_eq!(*rt.seen_gens.borrow(), vec![None, Some("42".to_owned())]);
        assert_eq!(rt.fresh_gets.get(), 0);
        assert_eq!(run.generation.as_deref(), Some("43"));

        // (true, None): falls back to read_back (read_backs == 1).
        let rt = CasTestRt {
            kv: RefCell::new(BTreeMap::new()),
            responses: RefCell::new(VecDeque::from([(true, None)])),
            seen_gens: RefCell::new(Vec::new()),
            fresh_gets: Cell::new(0),
            land_on_false: Cell::new(false),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Rum(super::super::rum::ERRORS),
            root: Dataset::Rum(super::super::rum::ERRORS).root(&svc),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now: 1_700_000_000,
            state: State::default(),
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: true,
            lease_secs: 70,
        };
        run.save().unwrap();
        assert_eq!(run.report.cas_conflicts, 0);
        assert_eq!(run.report.read_backs, 1);
        assert_eq!(rt.fresh_gets.get(), 1);
        assert_eq!(run.generation.as_deref(), Some("7"));

        // (false, None) with landed write: increments cas_conflicts and recovers via read_back.
        let rt = CasTestRt {
            kv: RefCell::new(BTreeMap::new()),
            responses: RefCell::new(VecDeque::from([(false, None)])),
            seen_gens: RefCell::new(Vec::new()),
            fresh_gets: Cell::new(0),
            land_on_false: Cell::new(true),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Rum(super::super::rum::ERRORS),
            root: Dataset::Rum(super::super::rum::ERRORS).root(&svc),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now: 1_700_000_000,
            state: State::default(),
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: true,
            lease_secs: 70,
        };
        run.save().unwrap();
        assert_eq!(run.report.cas_conflicts, 1);
        assert_eq!(run.report.read_backs, 1);
        assert_eq!(rt.fresh_gets.get(), 1);
        assert_eq!(run.generation.as_deref(), Some("9"));
        assert!(rt.kv.borrow().contains_key(state_key));
    }

    #[test]
    fn request_compact_reuses_initial_watermark_in_discovery() {
        let now = 1_700_000_000u64;
        let rt = TestRt::new(now);
        let svc = test_service();
        let wm_value = serde_json::json!({
            "catalog": {
                "version": super::super::catalog::VERSION,
                "generation": 0,
                "compaction_due": false,
                "next_compaction_check": now - 60,
            }
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value));
        let state = State {
            state_epoch: STATE_EPOCH,
            catalog_generation: Some(0),
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            Dataset::Request.state_key().into(),
            (1, serde_json::to_value(&state).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(
            rt.watermark_gets.get(),
            1,
            "discovery::page_reserving_with_watermark must reuse the pass-start WATERMARK_KEY read"
        );
    }

    #[test]
    fn request_single_put_normal_path_uses_two_state_writes_and_three_total_cas() {
        let hour = 1_699_999_200i64;
        let now = (hour + 7200) as u64;
        let rt = TestRt::new((hour + 120) as u64);
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let body = test_parquet_bytes(2);
        let w0 = super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2);
        let w1 = super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2);
        rt.fos.borrow_mut().insert(w0.clone(), body.clone());
        rt.fos.borrow_mut().insert(w1.clone(), body.clone());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let wm_value = super::super::catalog::prepare_reserving(
            &store,
            &Value::Object(Default::default()),
            "ingest",
            "",
            &[
                super::super::worker::Output {
                    key: w0,
                    rows: 2,
                    bytes: body.len() as u64,
                    ..Default::default()
                },
                super::super::worker::Output {
                    key: w1,
                    rows: 2,
                    bytes: body.len() as u64,
                    ..Default::default()
                },
            ],
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        rt.now.set(now);
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value));
        let init = State {
            state_epoch: STATE_EPOCH,
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv
            .borrow_mut()
            .insert(STATE_KEY.into(), (1, serde_json::to_value(&init).unwrap()));
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(report.compacts, 1);
        assert_eq!(rt.cas_calls.get(), 3, "lease + watermark + final save");
        assert_eq!(rt.compact_state_cas_calls.get(), 2);
        assert_eq!(rt.watermark_cas_calls.get(), 1);
        assert!(rt.saw_compact_lease_write.get());
        let saved: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(saved.job.is_none());
        assert_eq!(saved.queue.len(), 1);
        assert_eq!(saved.last_compaction_gen, 2);
        assert!(saved.last_compaction_id.is_some());
        let wm_after = rt.kv.borrow()[WATERMARK_KEY].1.clone();
        let compact_key = wm_after["catalog"]["last_compaction"]["files"][0]["key"]
            .as_str()
            .unwrap();
        let compact_bytes = rt.fos.borrow()[compact_key].clone();
        let expected_md5 = {
            use md5::{Digest, Md5};
            hex::encode(Md5::digest(&compact_bytes))
        };
        let expected_footer_len =
            super::super::file_metadata::parquet_footer_len(&compact_bytes).expect("footer_len");
        assert_eq!(saved.queue[0].etag, expected_md5);
        assert_eq!(saved.queue[0].footer_len, Some(expected_footer_len));
        assert_eq!(
            wm_after["catalog"]["last_compaction"]["files"][0]["md5"],
            expected_md5
        );
        assert_eq!(
            wm_after["catalog"]["last_compaction"]["files"][0]["footer_len"],
            expected_footer_len
        );
        let manifest_key = wm_after["catalog"]["manifest"].as_str().unwrap();
        let manifest: super::super::catalog::Manifest =
            serde_json::from_slice(&rt.fos.borrow()[manifest_key]).unwrap();
        assert_eq!(manifest.files[0].footer_len, Some(expected_footer_len));
        let manifest_key = wm_after["catalog"]["manifest"].as_str().unwrap();
        let manifest: super::super::catalog::Manifest =
            serde_json::from_slice(&rt.fos.borrow()[manifest_key]).unwrap();
        assert_eq!(manifest.files[0].md5, expected_md5);
    }

    #[test]
    fn request_single_put_skips_pre_commit_save_and_recovers_from_last_compaction() {
        let hour = 1_699_999_200i64;
        let first_now = (hour + 7200) as u64;
        let rt = TestRt::new((hour + 120) as u64);
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let body = test_parquet_bytes(2);
        let w0 = super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2);
        let w1 = super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2);
        rt.fos.borrow_mut().insert(w0.clone(), body.clone());
        rt.fos.borrow_mut().insert(w1.clone(), body.clone());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let wm_value = super::super::catalog::prepare_reserving(
            &store,
            &Value::Object(Default::default()),
            "ingest",
            "",
            &[
                super::super::worker::Output {
                    key: w0.clone(),
                    rows: 2,
                    bytes: body.len() as u64,
                    ..Default::default()
                },
                super::super::worker::Output {
                    key: w1.clone(),
                    rows: 2,
                    bytes: body.len() as u64,
                    ..Default::default()
                },
            ],
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        rt.now.set(first_now);
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value));
        let init = State {
            state_epoch: STATE_EPOCH,
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv
            .borrow_mut()
            .insert(STATE_KEY.into(), (1, serde_json::to_value(&init).unwrap()));

        // Call 1: lease, Call 2: watermark commit, Call 3: final save fails.
        rt.fail_cas_on_call.set(Some(3));
        let first =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert_eq!(first.stopped.as_deref(), Some("state_lag"));
        assert_eq!(rt.cas_calls.get(), 3, "no pre-commit state save before CAS");
        assert_eq!(rt.compact_state_cas_calls.get(), 2);
        assert_eq!(rt.watermark_cas_calls.get(), 1);
        let after_crash: State =
            serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(after_crash.job.is_none());
        assert!(after_crash.queue.is_empty());
        assert_eq!(after_crash.last_compaction_gen, 0);
        let wm_after = rt.kv.borrow()[WATERMARK_KEY].1.clone();
        let compact_key = wm_after["catalog"]["last_compaction"]["files"][0]["key"]
            .as_str()
            .unwrap()
            .to_owned();
        let compact_bytes = rt.fos.borrow()[&compact_key].clone();
        let expected_md5 = {
            use md5::{Digest, Md5};
            hex::encode(Md5::digest(&compact_bytes))
        };
        let expected_footer_len =
            super::super::file_metadata::parquet_footer_len(&compact_bytes).expect("footer_len");
        assert_eq!(
            wm_after["catalog"]["last_compaction"]["files"][0]["md5"],
            expected_md5
        );
        assert_eq!(
            wm_after["catalog"]["last_compaction"]["files"][0]["footer_len"],
            expected_footer_len
        );
        assert_eq!(wm_after["catalog"]["last_compaction"]["at"], first_now);

        // Next pass after lease expiry recovers queue entry from catalog.last_compaction without a lease.
        rt.fail_cas_on_call.set(None);
        rt.saw_compact_lease_write.set(false);
        rt.now.set(first_now + 120);
        let recovered =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(recovered.errors.is_empty(), "{:?}", recovered.errors);
        assert_eq!(recovered.compacts, 0);
        assert!(!rt.saw_compact_lease_write.get());
        let saved: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert_eq!(saved.queue.len(), 1);
        assert_eq!(saved.queue[0].compact, compact_key);
        assert_eq!(saved.queue[0].etag, expected_md5);
        assert_eq!(saved.queue[0].footer_len, Some(expected_footer_len));
        assert_eq!(saved.queue[0].at, first_now);
        assert!(saved.queue[0].sizes.is_empty());
        assert_eq!(
            saved.queue[0].keys.iter().cloned().collect::<BTreeSet<_>>(),
            [w0.clone(), w1.clone()]
                .into_iter()
                .collect::<BTreeSet<_>>()
        );
        assert_eq!(saved.last_compaction_gen, 2);
        assert!(saved.last_compaction_id.is_some());

        // Drain after grace deletes both sources safely without per-source sizes.
        rt.now.set(first_now + DELETE_GRACE_S);
        let drained =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(drained.errors.is_empty(), "{:?}", drained.errors);
        assert_eq!(drained.deleted, 2);
        assert!(!rt.fos.borrow().contains_key(&w0));
        assert!(!rt.fos.borrow().contains_key(&w1));
        let after_drain: State =
            serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(after_drain.queue.is_empty());

        // A later ingest generation bump keeping last_compaction must not re-queue drained sources.
        {
            let mut kv = rt.kv.borrow_mut();
            let (wm_gen, wm) = kv.get_mut(WATERMARK_KEY).unwrap();
            *wm_gen += 1;
            wm["catalog"]["generation"] = serde_json::json!(3);
            wm["catalog"]["recent"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "cursor": "svc:3",
                    "generation": 3,
                    "committed_at": null,
                    "manifest": "processed/_catalog/m3.json",
                }));
        }
        let after_ingest =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(after_ingest.errors.is_empty(), "{:?}", after_ingest.errors);
        let final_state: State =
            serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(final_state.queue.is_empty());
        assert_eq!(final_state.last_compaction_gen, 2);
    }

    #[test]
    fn request_compact_skips_watermark_reread_when_catalog_generation_is_behind_watermark() {
        let rt = TestRt::new(1_700_000_000);
        let svc = test_service();
        let wm_value = serde_json::json!({
            "catalog": {
                "version": super::super::catalog::VERSION,
                "generation": 1,
                "recent": [{
                    "cursor": "svc:1",
                    "generation": 1,
                    "committed_at": null,
                    "manifest": "processed/_catalog/m.json",
                }],
                "compaction_due": true,
                "next_compaction_check": 0u64,
            }
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value.clone()));
        let state = State {
            state_epoch: STATE_EPOCH,
            catalog_generation: Some(0),
            catalog_cursor: Some("processed/_catalog/missing.json".into()),
            clean_target: Some(MAX_COMPACT_BYTES),
            ..State::default()
        };
        rt.kv
            .borrow_mut()
            .insert(STATE_KEY.into(), (1, serde_json::to_value(&state).unwrap()));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert!(report.more_pending);
        assert_eq!(
            rt.watermark_gets.get(),
            1,
            "catalog_generation < watermark_gen must skip WATERMARK_KEY re-read"
        );
        assert!(!rt.saw_compact_lease_write.get());
        assert_eq!(rt.watermark_cas_calls.get(), 0);
        assert_eq!(rt.compact_state_cas_calls.get(), 1);
        assert_eq!(rt.kv.borrow()[WATERMARK_KEY], (1, wm_value));
    }

    struct RumBatchTestRt {
        base: TestRt,
        rum_wm_gets: Cell<u32>,
        remaining_calls: Cell<u32>,
        vcpu_ms: Cell<u64>,
        elapsed_secs: Cell<u64>,
        stale_fresh_key: RefCell<Option<String>>,
        error_fresh_key: RefCell<Option<String>>,
        call_drop_on_cas_key: RefCell<Option<(String, u32)>>,
        vcpu_bump_on_cas_key: RefCell<Option<(String, u64)>>,
        elapsed_bump_on_cas_key: RefCell<Option<(String, u64)>>,
        heap_bump_on_cas_key: RefCell<Option<(String, u32)>>,
        linear_bump_on_cas_key: RefCell<Option<(String, u64)>>,
        secret_reads: Cell<u32>,
    }

    impl RumBatchTestRt {
        fn new(now: u64) -> Self {
            Self {
                base: TestRt::new(now),
                rum_wm_gets: Cell::new(0),
                remaining_calls: Cell::new(32),
                vcpu_ms: Cell::new(55),
                elapsed_secs: Cell::new(0),
                stale_fresh_key: RefCell::new(None),
                error_fresh_key: RefCell::new(None),
                call_drop_on_cas_key: RefCell::new(None),
                vcpu_bump_on_cas_key: RefCell::new(None),
                elapsed_bump_on_cas_key: RefCell::new(None),
                heap_bump_on_cas_key: RefCell::new(None),
                linear_bump_on_cas_key: RefCell::new(None),
                secret_reads: Cell::new(0),
            }
        }
    }

    impl crate::setup::SetupStores for RumBatchTestRt {
        fn config_present(&self, k: &str) -> Result<bool, String> {
            self.base.config_present(k)
        }
        fn secret_present(&self, k: &str) -> Result<bool, String> {
            self.base.secret_present(k)
        }
        fn state_linked(&self) -> Result<bool, String> {
            self.base.state_linked()
        }
    }

    impl Runtime for RumBatchTestRt {
        fn config(&self, k: &str) -> Result<Option<String>, String> {
            self.base.config(k)
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            self.secret_reads.set(self.secret_reads.get() + 1);
            match name {
                "ak" => Ok(Some("ak".into())),
                "sk" => Ok(Some("sk".into())),
                _ => self.base.secret(name),
            }
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.base.random()
        }
        fn now(&self) -> u64 {
            self.base.now()
        }
        fn checks(&self, live: bool) -> Result<Value, String> {
            self.base.checks(live)
        }
        fn versions(&self) -> Result<Value, String> {
            self.base.versions()
        }
        fn compute_service_id(&self) -> Option<String> {
            self.base.compute_service_id()
        }
        fn compute_service_version(&self) -> Option<String> {
            self.base.compute_service_version()
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            if key == watermark_key(super::super::rum::STREAM) {
                self.rum_wm_gets.set(self.rum_wm_gets.get() + 1);
            }
            self.base.admin_get(key)
        }
        fn admin_get_fresh(
            &self,
            key: &str,
            token: &str,
        ) -> Result<Option<crate::admin::Record>, String> {
            if self.stale_fresh_key.borrow().as_deref() == Some(key) {
                return Err(STALE_CONFIRMATION.into());
            }
            if self.error_fresh_key.borrow().as_deref() == Some(key) {
                return Err("state_read_boom".into());
            }
            self.base.admin_get_fresh(key, token)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            let res = self.base.admin_cas(key, generation, value);
            if let Some((target, calls)) = self.call_drop_on_cas_key.borrow().as_ref() {
                if key == target {
                    self.remaining_calls.set(*calls);
                }
            }
            if let Some((target, vcpu)) = self.vcpu_bump_on_cas_key.borrow().as_ref() {
                if key == target {
                    self.vcpu_ms.set(*vcpu);
                }
            }
            if let Some((target, elapsed)) = self.elapsed_bump_on_cas_key.borrow().as_ref() {
                if key == target {
                    self.elapsed_secs.set(*elapsed);
                }
            }
            if let Some((target, heap)) = self.heap_bump_on_cas_key.borrow().as_ref() {
                if key == target {
                    self.base.heap_mib.set(Some(*heap));
                }
            }
            if let Some((target, bytes)) = self.linear_bump_on_cas_key.borrow().as_ref() {
                if key == target {
                    self.base.linear_memory_high_water_bytes.set(Some(*bytes));
                }
            }
            res
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining_calls.get()
        }
        fn admin_wait(&self, _: u64) {}
        fn vcpu_ms(&self) -> u64 {
            self.vcpu_ms.get()
        }
        fn admin_elapsed(&self, _: std::time::Instant) -> std::time::Duration {
            std::time::Duration::from_secs(self.elapsed_secs.get())
        }
        fn heap_mib(&self) -> Option<u32> {
            self.base.heap_mib()
        }
        fn linear_memory_high_water_bytes(&self) -> Option<u64> {
            self.base.linear_memory_high_water_bytes()
        }
        fn admin_fos(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<crate::admin::FosResponse, String> {
            self.base.admin_fos(request)
        }
        fn admin_cdn_get(
            &self,
            service_id: &str,
            key: &str,
            cdn_key: &str,
            max_bytes: usize,
            timeout: std::time::Duration,
        ) -> Result<crate::admin::FosResponse, String> {
            self.base
                .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
        }
        fn admin_fos_etag(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
            self.base.admin_fos_etag(request)
        }
    }

    fn seed_rum_hour_pair(rt: &RumBatchTestRt, svc: &crate::admin::Service, hour: i64) {
        let body = test_parquet_bytes(2);
        for table in RUM_TABLES {
            let root = Dataset::Rum(table).root(svc);
            let w0 = super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2);
            let w1 = super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2);
            rt.base.fos.borrow_mut().insert(w0, body.clone());
            rt.base.fos.borrow_mut().insert(w1, body.clone());
        }
    }

    #[test]
    fn rum_batch_compacts_multiple_tables_and_reuses_shared_reads() {
        let now = 1_700_000_000u64;
        let hour = (now as i64) - (now as i64).rem_euclid(3600) - 7200;
        let svc = test_service();
        let rt = RumBatchTestRt::new(now);
        seed_rum_hour_pair(&rt, &svc, hour);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let batch = compact_rum_batch(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            Some(Turn {
                id: "r1",
                pass: 1,
                last: true,
            }),
            &RUM_TABLES,
        )
        .unwrap();
        assert!(batch.remaining_tables.is_empty());
        assert_eq!(batch.stopped, None);
        assert_eq!(batch.reports.len(), 2);
        for (entry, table) in batch.reports.iter().zip(RUM_TABLES) {
            assert_eq!(entry.table, table);
            assert_eq!(entry.status, "ok", "{table}: {:?}", entry.error);
            let report = entry.report.as_ref().unwrap();
            assert!(report.errors.is_empty(), "{:?}", report.errors);
            assert_eq!(report.compacts, 1);
            assert_eq!(report.created_files.len(), 1);
            assert!(report.created_files[0]
                .key
                .starts_with(&Dataset::Rum(table).root(&svc)));
            assert!(rt
                .base
                .kv
                .borrow()
                .contains_key(Dataset::Rum(table).state_key()));
        }
        assert_eq!(
            rt.rum_wm_gets.get(),
            1,
            "batched RUM pass must read ingest:rum:watermark once (saves 1 KV B)"
        );
        assert_eq!(
            rt.base.fresh_plan_gets.get(),
            1,
            "batched RUM pass must reuse RumPublication plan read (saves 1 KV B)"
        );
        assert_eq!(
            rt.base.fresh_wm_gets.get(),
            1,
            "batched RUM pass must reuse RumPublication watermark read (saves 1 KV B)"
        );

        let make_req = |payload: Value| crate::http::Request {
            method: "POST".into(),
            path: super::super::worker::PATH.into(),
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&payload).unwrap(),
        };
        let invalid_req = make_req(serde_json::json!({
            "maintenance": "rum_compact",
            "service": svc,
            "tables": [],
        }));
        assert_eq!(
            handle_authorized_worker(&rt, &invalid_req, std::time::Instant::now()).status,
            400
        );

        let bad_name_req = make_req(serde_json::json!({
            "maintenance": "rum_compact",
            "service": svc,
            "tables": ["client_errors", "not_a_table"],
        }));
        assert_eq!(
            handle_authorized_worker(&rt, &bad_name_req, std::time::Instant::now()).status,
            400
        );

        // Single-table wire schema stays backward-compatible.
        let single_req = make_req(serde_json::json!({
            "maintenance": "rum_compact",
            "service": svc,
            "table": super::super::rum::ERRORS,
        }));
        let single_resp = handle_authorized_worker(&rt, &single_req, std::time::Instant::now());
        assert_eq!(single_resp.status, 200);
        let single_json: Value = serde_json::from_slice(&single_resp.body).unwrap();
        assert_eq!(single_json["status"], "ok");
        assert!(single_json.get("report").is_some());
        assert!(single_json.get("reports").is_none());

        // Multi-table wire schema returns per-table reports with deduplicated table names.
        let multi_req = make_req(serde_json::json!({
            "maintenance": "rum_compact",
            "service": svc,
            "tables": [
                super::super::rum::ERRORS,
                super::super::rum::VITALS,
                super::super::rum::ERRORS,
            ],
        }));
        let multi_resp = handle_authorized_worker(&rt, &multi_req, std::time::Instant::now());
        assert_eq!(multi_resp.status, 200);
        let multi_json: Value = serde_json::from_slice(&multi_resp.body).unwrap();
        assert_eq!(multi_json["status"], "ok");
        assert_eq!(multi_json["reports"].as_array().unwrap().len(), 2);
        assert!(multi_json.get("report").is_none());
    }

    #[test]
    fn rum_batch_stops_between_tables_on_budget_vcpu_wall_or_heap() {
        let now = 1_700_000_000u64;
        let svc = test_service();
        fn make_store<'a>(
            rt: &'a RumBatchTestRt,
            svc: &'a crate::admin::Service,
        ) -> Store<'a, RumBatchTestRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: std::time::Instant::now(),
                vcpu_start: 0,
            }
        }

        // Below tail(1) + COMMIT_RESERVE(10) + 4 = 15 before even table 1.
        let rt = RumBatchTestRt::new(now);
        rt.remaining_calls.set(14);
        let batch = compact_rum_batch(
            &make_store(&rt, &svc),
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            None,
            &RUM_TABLES,
        )
        .unwrap();
        assert!(batch.reports.is_empty());
        assert_eq!(batch.remaining_tables, RUM_TABLES);
        assert!(batch.more_pending);
        assert_eq!(batch.stopped.as_deref(), Some("call_budget"));

        let err_key = Dataset::Rum(super::super::rum::ERRORS)
            .state_key()
            .to_owned();
        type Arm = (&'static str, Box<dyn Fn(&RumBatchTestRt)>);
        let cases: Vec<Arm> = vec![
            (
                "call_budget",
                Box::new({
                    let err_key = err_key.clone();
                    move |rt| {
                        *rt.call_drop_on_cas_key.borrow_mut() = Some((err_key.clone(), 14));
                    }
                }),
            ),
            (
                "vcpu_limit",
                Box::new({
                    let err_key = err_key.clone();
                    move |rt| {
                        // Startup was 55 ms; 55 + VCPU_STOP_MS proves vcpu_start isn't reset.
                        *rt.vcpu_bump_on_cas_key.borrow_mut() =
                            Some((err_key.clone(), 55 + VCPU_STOP_MS));
                    }
                }),
            ),
            (
                "wall_limit",
                Box::new({
                    let err_key = err_key.clone();
                    move |rt| {
                        let elapsed =
                            super::super::storage::WALL_STOP.as_secs() - HANDOFF_MIN_WALL_S + 1;
                        *rt.elapsed_bump_on_cas_key.borrow_mut() = Some((err_key.clone(), elapsed));
                    }
                }),
            ),
            (
                "heap_limit",
                Box::new({
                    let err_key = err_key.clone();
                    move |rt| {
                        *rt.heap_bump_on_cas_key.borrow_mut() =
                            Some((err_key.clone(), HEAP_STOP_MIB));
                    }
                }),
            ),
            (
                "heap_limit",
                Box::new(move |rt| {
                    *rt.linear_bump_on_cas_key.borrow_mut() =
                        Some((err_key.clone(), LINEAR_MEMORY_STOP_BYTES));
                }),
            ),
        ];

        for (expected_stop, arm) in cases {
            let rt = RumBatchTestRt::new(now);
            arm(&rt);
            let batch = compact_rum_batch(
                &make_store(&rt, &svc),
                "ck",
                MAX_COMPACT_BYTES,
                MAX_DAY_COMPACT_BYTES,
                1,
                None,
                &RUM_TABLES,
            )
            .unwrap();
            assert_eq!(batch.reports.len(), 1, "expected stop on {expected_stop}");
            assert_eq!(batch.reports[0].table, super::super::rum::ERRORS);
            assert_eq!(
                batch.remaining_tables,
                vec![super::super::rum::VITALS.to_owned()],
                "expected stop on {expected_stop}"
            );
            assert!(batch.more_pending, "expected stop on {expected_stop}");
            assert_eq!(batch.stopped.as_deref(), Some(expected_stop));
            assert!(
                !rt.base
                    .kv
                    .borrow()
                    .contains_key(Dataset::Rum(super::super::rum::VITALS).state_key()),
                "table 2 must not be started after {expected_stop}"
            );
        }
    }

    #[test]
    fn rum_batch_isolates_per_table_errors_state_lag_and_leases() {
        let now = 1_700_000_000u64;
        let hour = (now as i64) - (now as i64).rem_euclid(3600) - 7200;
        let svc = test_service();
        let err_key = Dataset::Rum(super::super::rum::ERRORS).state_key();
        let vit_key = Dataset::Rum(super::super::rum::VITALS).state_key();

        // state_lag on table 1 does not block table 2.
        let rt = RumBatchTestRt::new(now);
        seed_rum_hour_pair(&rt, &svc, hour);
        *rt.stale_fresh_key.borrow_mut() = Some(err_key.into());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let batch = compact_rum_batch(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            None,
            &RUM_TABLES,
        )
        .unwrap();
        assert!(batch.remaining_tables.is_empty());
        assert!(batch.more_pending);
        assert_eq!(batch.reports.len(), 2);
        assert_eq!(
            batch.reports[0].report.as_ref().unwrap().stopped.as_deref(),
            Some("state_lag")
        );
        assert_eq!(batch.reports[1].status, "ok");
        assert_eq!(batch.reports[1].report.as_ref().unwrap().compacts, 1);

        // Hard error on table 1 does not swallow table 2's success.
        let rt = RumBatchTestRt::new(now);
        seed_rum_hour_pair(&rt, &svc, hour);
        *rt.error_fresh_key.borrow_mut() = Some(err_key.into());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let batch = compact_rum_batch(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            None,
            &RUM_TABLES,
        )
        .unwrap();
        assert_eq!(batch.reports[0].status, "error");
        assert_eq!(batch.reports[0].error.as_deref(), Some("state_read_boom"));
        assert_eq!(batch.reports[1].status, "ok");
        assert_eq!(batch.reports[1].report.as_ref().unwrap().compacts, 1);

        // Active lease on table 1 does not block table 2.
        let rt = RumBatchTestRt::new(now);
        seed_rum_hour_pair(&rt, &svc, hour);
        rt.base.kv.borrow_mut().insert(
            err_key.into(),
            (
                1,
                serde_json::json!({"lease_until": now + 60, "lease_id": "other"}),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let batch = compact_rum_batch(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            None,
            &RUM_TABLES,
        )
        .unwrap();
        assert_eq!(
            batch.reports[0].report.as_ref().unwrap().stopped.as_deref(),
            Some("lease_held")
        );
        assert_eq!(batch.reports[1].status, "ok");
        assert_eq!(batch.reports[1].report.as_ref().unwrap().compacts, 1);
        assert!(rt.base.kv.borrow().contains_key(vit_key));
    }

    #[test]
    fn rum_batch_handoff_matches_single_table_next_pass() {
        let now = 1_700_000_000u64;
        let hour = (now as i64) - (now as i64).rem_euclid(3600) - 7200;
        let svc = test_service();
        let rt = RumBatchTestRt::new(now);
        seed_rum_hour_pair(&rt, &svc, hour);
        let err_key = Dataset::Rum(super::super::rum::ERRORS)
            .state_key()
            .to_owned();
        *rt.vcpu_bump_on_cas_key.borrow_mut() = Some((err_key.clone(), 55 + VCPU_STOP_MS));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let batch = compact_rum_batch(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            Some(Turn {
                id: "r1",
                pass: 1,
                last: false,
            }),
            &RUM_TABLES,
        )
        .unwrap();
        let err_report = batch.reports[0].report.as_ref().unwrap();
        assert!(err_report.more_pending);
        assert_eq!(err_report.stopped.as_deref(), Some("vcpu_limit"));
        assert_eq!(
            batch.remaining_tables,
            vec![super::super::rum::VITALS.to_owned()]
        );
        // Non-final tables release their lease because `remaining_tables` rotate ahead on pass 2.
        assert_eq!(
            rt.base.kv.borrow()[err_key.as_str()].1["handoff"],
            Value::Null
        );
        assert_eq!(rt.base.kv.borrow()[err_key.as_str()].1["lease_until"], 0);

        // The final table in a batch keeps the single-table `turn:table:next_pass` handoff format.
        let rt2 = RumBatchTestRt::new(now);
        seed_rum_hour_pair(&rt2, &svc, hour);
        *rt2.vcpu_bump_on_cas_key.borrow_mut() = Some((err_key.clone(), 55 + VCPU_STOP_MS));
        let store2 = Store {
            runtime: &rt2,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let final_batch = compact_rum_batch(
            &store2,
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            Some(Turn {
                id: "r1",
                pass: 1,
                last: false,
            }),
            &[super::super::rum::ERRORS],
        )
        .unwrap();
        assert!(final_batch.remaining_tables.is_empty());
        let handoff = rt2.base.kv.borrow()[err_key.as_str()].1["handoff"]
            .as_str()
            .map(str::to_owned);
        assert_eq!(
            handoff.as_deref(),
            Some("r1:client_errors:2"),
            "final-table batch handoff must match the single-table turn id format"
        );
        *rt2.vcpu_bump_on_cas_key.borrow_mut() = None;
        rt2.vcpu_ms.set(55);
        let cas_before = rt2.base.cas_calls.get();
        let follow = compact_pass(
            &store2,
            "ck",
            MAX_COMPACT_BYTES,
            1,
            Some(Turn {
                id: "r1:client_errors",
                pass: 2,
                last: true,
            }),
            Dataset::Rum(super::super::rum::ERRORS),
        )
        .unwrap();
        assert!(follow.errors.is_empty());
        assert_eq!(
            rt2.base.cas_calls.get() - cas_before,
            1,
            "handed-off pass must skip writing a fresh lease CAS"
        );
    }

    #[test]
    fn rum_batch_respects_data_reset_with_zero_kv_reads() {
        let now = 1_700_000_000u64;
        let mut svc = test_service();
        svc.data_reset = Some(
            serde_json::from_value(serde_json::json!({
                "job_id": "rst1",
                "reset_at": now,
                "phase": "fencing",
                "started_at": now,
                "actor": "admin",
            }))
            .unwrap(),
        );
        let rt = RumBatchTestRt::new(now);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let batch = compact_rum_batch(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            MAX_DAY_COMPACT_BYTES,
            1,
            None,
            &RUM_TABLES,
        )
        .unwrap();
        assert!(!batch.more_pending);
        assert_eq!(batch.reports.len(), 2);
        for entry in &batch.reports {
            assert_eq!(
                entry.report.as_ref().unwrap().stopped.as_deref(),
                Some("data_reset")
            );
        }
        assert_eq!(rt.rum_wm_gets.get(), 0);
        assert_eq!(rt.base.fresh_plan_gets.get(), 0);
        assert_eq!(rt.base.fresh_wm_gets.get(), 0);
        assert_eq!(rt.secret_reads.get(), 0);
    }

    #[test]
    fn rum_open_hour_compacts_at_eight_young_windows() {
        assert_eq!(FILE_TRIGGER, 8);
        let hour = 1_699_999_200i64;
        let now = (hour + 30 * 60) as u64;
        let svc = test_service();
        let table = super::super::rum::ERRORS;
        let state_key = Dataset::Rum(table).state_key();
        let root = Dataset::Rum(table).root(&svc);
        let body = test_parquet_bytes(2);

        let rt = TestRt::new(now);
        for i in 0..FILE_TRIGGER as i64 {
            let start = hour + i * 60;
            let key = super::super::processed_key(&root, start, start + 60, "abcdef012345s0", 2);
            rt.fos.borrow_mut().insert(key.clone(), body.clone());
            rt.fos_mtimes
                .borrow_mut()
                .insert(key, now as i64 - RUM_MIN_AGE_S as i64 + 1);
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let too_young = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(table),
        )
        .unwrap();
        assert!(too_young.errors.is_empty(), "{:?}", too_young.errors);
        assert_eq!(too_young.compacts, 0);

        for i in 0..FILE_TRIGGER as i64 {
            let start = hour + i * 60;
            let key = super::super::processed_key(&root, start, start + 60, "abcdef012345s0", 2);
            rt.fos_mtimes
                .borrow_mut()
                .insert(key, now as i64 - RUM_MIN_AGE_S as i64);
        }
        rt.kv.borrow_mut().remove(state_key);
        let at_trigger = compact_pass(
            &store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Rum(table),
        )
        .unwrap();
        assert!(at_trigger.errors.is_empty(), "{:?}", at_trigger.errors);
        assert_eq!(at_trigger.compacts, 1);
        assert_eq!(at_trigger.sources, FILE_TRIGGER as u64);
    }

    #[test]
    fn request_multipart_compaction_records_returned_strong_etag_or_empty() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use md5::{Digest, Md5};
        use parquet::arrow::ArrowWriter;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use std::sync::Arc;

        struct MultipartCompactRt {
            base: TestRt,
            complete_body: RefCell<String>,
            head_exists: Cell<bool>,
            head_etag: RefCell<Option<String>>,
            part_puts: Cell<u32>,
            completes: Cell<u32>,
        }
        impl crate::setup::SetupStores for MultipartCompactRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.base.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.base.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for MultipartCompactRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.base.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, detail: bool) -> Result<Value, String> {
                self.base.checks(detail)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.base.admin_get(key)
            }
            fn admin_get_fresh(
                &self,
                key: &str,
                token: &str,
            ) -> Result<Option<crate::admin::Record>, String> {
                self.base.admin_get_fresh(key, token)
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.base.admin_cas(key, generation, value)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.base.admin_remaining_calls()
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                if request.method == "POST" && request.query.starts_with("uploadId=") {
                    self.completes.set(self.completes.get() + 1);
                    return Ok(crate::admin::FosResponse {
                        status: 200,
                        body: self.complete_body.borrow().as_bytes().to_vec(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                self.base.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
                if request.method == "HEAD" {
                    return Ok((
                        crate::admin::FosResponse {
                            status: if self.head_exists.get() { 200 } else { 404 },
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                        self.head_etag.borrow().clone(),
                    ));
                }
                if request.method == "PUT" && request.query.contains("partNumber=") {
                    self.part_puts.set(self.part_puts.get() + 1);
                    let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                    return Ok((
                        crate::admin::FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                        Some(etag),
                    ));
                }
                self.base.admin_fos_etag(request)
            }
            fn admin_cdn_get(
                &self,
                service_id: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<crate::admin::FosResponse, String> {
                self.base
                    .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
            }
        }

        let hour = 1_699_999_200i64;
        let now = (hour + 7200) as u64;
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let batch = RecordBatch::try_from_iter([(
            "v",
            Arc::new(Int64Array::from(vec![1i64, 2])) as ArrayRef,
        )])
        .unwrap();
        let mut pw = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        pw.write(&batch).unwrap();
        let pq = pw.into_inner().unwrap();
        let meta = SerializedFileReader::new(Bytes::from(pq.clone()))
            .unwrap()
            .metadata()
            .clone();
        let w0 = super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 2);
        let w1 = super::super::processed_key(&root, hour + 60, hour + 120, "abcdef012345s0", 2);
        let compact_key = format!(
            "{root}year=2023/month=11/day=14/hour=22/compact={}-{}-c2-n4.parquet",
            hour,
            hour + 120
        );
        let mp_hex = "0123456789abcdef0123456789abcdef";
        let mp_etag = format!("{mp_hex}-2");

        for (label, next, head_exists, head_etag, complete_body, expected_etag, expect_upload) in [
            (
                "complete_upper_quoted",
                1usize,
                false,
                None,
                format!(
                    "<CompleteMultipartUploadResult><ETag>&quot;{}-2&quot;</ETag></CompleteMultipartUploadResult>",
                    mp_hex.to_ascii_uppercase()
                ),
                mp_etag.as_str(),
                true,
            ),
            (
                "complete_weak",
                1usize,
                false,
                None,
                format!(
                    "<CompleteMultipartUploadResult><ETag>W/\"{mp_etag}\"</ETag></CompleteMultipartUploadResult>"
                ),
                "",
                true,
            ),
            (
                "complete_absent",
                1usize,
                false,
                None,
                "<CompleteMultipartUploadResult/>".to_owned(),
                "",
                true,
            ),
            (
                "head_recovery_strong",
                2usize,
                true,
                Some(format!("\"{}-2\"", mp_hex.to_ascii_uppercase())),
                String::new(),
                mp_etag.as_str(),
                false,
            ),
            (
                "head_recovery_weak",
                2usize,
                true,
                Some(format!("W/\"{mp_etag}\"")),
                String::new(),
                "",
                false,
            ),
        ] {
            let rt = MultipartCompactRt {
                base: TestRt::new(now),
                complete_body: RefCell::new(complete_body),
                head_exists: Cell::new(head_exists),
                head_etag: RefCell::new(head_etag),
                part_puts: Cell::new(0),
                completes: Cell::new(0),
            };
            let cp = checkpoint::Writer::new(&meta).checkpoint().unwrap();
            let cp_key = format!("processed/_compact_work/cp-{label}.bin");
            rt.base.fos.borrow_mut().insert(cp_key.clone(), cp);
            rt.base.fos.borrow_mut().insert(w0.clone(), pq.clone());
            rt.base.fos.borrow_mut().insert(w1.clone(), pq.clone());
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: std::time::Instant::now(),
                vcpu_start: 0,
            };
            let wm_value = super::super::catalog::prepare_reserving(
                &store,
                &Value::Object(Default::default()),
                "ingest",
                "",
                &[
                    super::super::worker::Output {
                        key: w0.clone(),
                        rows: 2,
                        bytes: pq.len() as u64,
                        ..Default::default()
                    },
                    super::super::worker::Output {
                        key: w1.clone(),
                        rows: 2,
                        bytes: pq.len() as u64,
                        ..Default::default()
                    },
                ],
                &[],
                &[],
                &[],
                0,
            )
            .unwrap();
            rt.base
                .kv
                .borrow_mut()
                .insert(WATERMARK_KEY.into(), (1, wm_value));
            let state = State {
                state_epoch: STATE_EPOCH,
                job: Some(Job {
                    version: 1,
                    sources: vec![
                        Candidate {
                            key: w0.clone(),
                            start: hour,
                            end: hour + 60,
                            rows: 2,
                            size: pq.len() as u64,
                        },
                        Candidate {
                            key: w1.clone(),
                            start: hour + 60,
                            end: hour + 120,
                            rows: 2,
                            size: pq.len() as u64,
                        },
                    ],
                    upload: Upload {
                        key: compact_key.clone(),
                        id: "up-mp".into(),
                    },
                    next,
                    etags: if next == 2 {
                        vec!["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()]
                    } else {
                        Vec::new()
                    },
                    checkpoint: Some(cp_key),
                    complete: false,
                    bytes: 0,
                    etag: String::new(),
                    metadata: None,
                    footer_len: None,
                    aborting: false,
                    copying: None,
                }),
                ..State::default()
            };
            rt.base.kv.borrow_mut().insert(
                Dataset::Request.state_key().into(),
                (1, serde_json::to_value(&state).unwrap()),
            );

            let report =
                compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
            assert!(report.errors.is_empty(), "{label}: {:?}", report.errors);
            assert_eq!(report.compacts, 1, "{label}");
            assert_eq!(
                rt.completes.get(),
                u32::from(expect_upload),
                "completes mismatch on {label}"
            );
            assert_eq!(
                rt.part_puts.get(),
                u32::from(expect_upload),
                "part_puts mismatch on {label}"
            );
            let saved: State =
                serde_json::from_value(rt.base.kv.borrow()[Dataset::Request.state_key()].1.clone())
                    .unwrap();
            assert_eq!(saved.queue[0].etag, expected_etag, "queue etag on {label}");
            let wm_after = rt.base.kv.borrow()[WATERMARK_KEY].1.clone();
            assert_eq!(
                wm_after["catalog"]["last_compaction"]["files"][0]["md5"], expected_etag,
                "receipt md5 on {label}"
            );
            let manifest_key = wm_after["catalog"]["manifest"].as_str().unwrap();
            let manifest: super::super::catalog::Manifest =
                serde_json::from_slice(&rt.base.fos.borrow()[manifest_key]).unwrap();
            assert_eq!(
                manifest.files[0].md5, expected_etag,
                "manifest md5 on {label}"
            );
            let footer_len = saved.queue[0].footer_len.expect("multipart footer_len");
            assert!(
                footer_len > 0 && footer_len + 12 <= manifest.files[0].bytes,
                "invalid multipart footer_len={footer_len} for bytes={} on {label}",
                manifest.files[0].bytes
            );
            assert_eq!(
                wm_after["catalog"]["last_compaction"]["files"][0]["footer_len"], footer_len,
                "receipt footer_len on {label}"
            );
            assert_eq!(
                manifest.files[0].footer_len,
                Some(footer_len),
                "manifest footer_len on {label}"
            );
        }
    }

    #[test]
    fn report_round_trips_session_segment_telemetry() {
        let empty = serde_json::to_value(Report::default()).unwrap();
        assert!(empty.get("session_seg_built").is_none());
        assert!(empty.get("session_seg_skip_reasons").is_none());
        assert!(empty.get("session_seg_defer_reasons").is_none());

        let report = Report {
            session_seg_built: 4,
            session_seg_already_built: 1,
            session_seg_skipped: 2,
            session_seg_deferred: 3,
            session_seg_skip_reasons: [("files".into(), 1), ("memory".into(), 1)]
                .into_iter()
                .collect(),
            session_seg_defer_reasons: [("vcpu".into(), 2), ("calls".into(), 1)]
                .into_iter()
                .collect(),
            ..Report::default()
        };
        let value = serde_json::to_value(&report).unwrap();
        let decoded: Report = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.session_seg_built, 4);
        assert_eq!(decoded.session_seg_already_built, 1);
        assert_eq!(decoded.session_seg_skipped, 2);
        assert_eq!(decoded.session_seg_deferred, 3);
        assert_eq!(decoded.session_seg_skip_reasons.get("files"), Some(&1));
        assert_eq!(decoded.session_seg_defer_reasons.get("vcpu"), Some(&2));
    }

    fn test_session_parquet(hour_s: i64, ip_addr: &str) -> Vec<u8> {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;
        let batch = RecordBatch::try_from_iter([
            (
                "ts_ms",
                Arc::new(Int64Array::from(vec![hour_s * 1_000])) as ArrayRef,
            ),
            ("ip", Arc::new(StringArray::from(vec![ip_addr])) as ArrayRef),
        ])
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    struct SegCompactRt {
        base: TestRt,
        remaining_calls: Cell<u32>,
        vcpu_ms: Cell<u64>,
        puts: Cell<u32>,
        bump_vcpu_after_puts: Cell<Option<(u32, u64)>>,
    }

    impl SegCompactRt {
        fn new(now: u64) -> Self {
            Self {
                base: TestRt::new(now),
                remaining_calls: Cell::new(100),
                vcpu_ms: Cell::new(0),
                puts: Cell::new(0),
                bump_vcpu_after_puts: Cell::new(None),
            }
        }
    }

    impl crate::setup::SetupStores for SegCompactRt {
        fn config_present(&self, name: &str) -> Result<bool, String> {
            self.base.config_present(name)
        }
        fn secret_present(&self, name: &str) -> Result<bool, String> {
            self.base.secret_present(name)
        }
        fn state_linked(&self) -> Result<bool, String> {
            self.base.state_linked()
        }
    }

    impl Runtime for SegCompactRt {
        fn config(&self, name: &str) -> Result<Option<String>, String> {
            self.base.config(name)
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            self.base.secret(name)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.base.random()
        }
        fn now(&self) -> u64 {
            self.base.now()
        }
        fn checks(&self, detail: bool) -> Result<Value, String> {
            self.base.checks(detail)
        }
        fn versions(&self) -> Result<Value, String> {
            self.base.versions()
        }
        fn compute_service_id(&self) -> Option<String> {
            self.base.compute_service_id()
        }
        fn compute_service_version(&self) -> Option<String> {
            self.base.compute_service_version()
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            self.base.admin_get(key)
        }
        fn admin_get_fresh(
            &self,
            key: &str,
            token: &str,
        ) -> Result<Option<crate::admin::Record>, String> {
            self.base.admin_get_fresh(key, token)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.base.admin_cas(key, generation, value)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining_calls.get()
        }
        fn vcpu_ms(&self) -> u64 {
            self.vcpu_ms.get()
        }
        fn admin_fos(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<crate::admin::FosResponse, String> {
            self.base.admin_fos(request)
        }
        fn admin_fos_etag(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
            if request.method == "PUT" {
                let key = request.key.trim_start_matches('/').to_owned();
                let etag = {
                    use md5::{Digest, Md5};
                    hex::encode(Md5::digest(&request.body))
                };
                self.base.fos.borrow_mut().insert(key, request.body);
                let puts = self.puts.get() + 1;
                self.puts.set(puts);
                if let Some((after, next_vcpu)) = self.bump_vcpu_after_puts.get() {
                    if puts >= after {
                        self.vcpu_ms.set(next_vcpu);
                    }
                }
                return Ok((
                    crate::admin::FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    Some(etag),
                ));
            }
            self.base.admin_fos_etag(request)
        }
        fn admin_cdn_get(
            &self,
            service_id: &str,
            key: &str,
            cdn_key: &str,
            max_bytes: usize,
            timeout: std::time::Duration,
        ) -> Result<crate::admin::FosResponse, String> {
            self.base
                .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
        }
    }

    #[test]
    fn build_session_segments_builds_multiple_hours_and_defers_on_budget() {
        let day = 1_767_225_600i64; // 2026-01-01T00:00:00Z
        let (h0, h1, h2) = (day, day + 3600, day + 7200);
        let now = (day + 86_400 + 3600) as u64;
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let make_run_state = |hours: &[i64]| State {
            state_epoch: STATE_EPOCH,
            clean_days: [(day, "day-key".into())].into_iter().collect(),
            clean_hours: hours.iter().map(|&h| (h, 1u64)).collect(),
            ..State::default()
        };
        let seed_hour = |rt: &SegCompactRt, h: i64, ip: &str| {
            let body = test_session_parquet(h, ip);
            let key = super::super::processed_key(&root, h, h + 60, "abcdef012345s0", 1);
            rt.base.fos.borrow_mut().insert(key.clone(), body.clone());
            Object {
                key,
                size: body.len() as u64,
                last_modified: None,
            }
        };

        // Case A: plenty of budget builds all 3 closed hours in one pass.
        let rt = SegCompactRt::new(now);
        let candidates = vec![
            (h0, vec![seed_hour(&rt, h0, "192.0.2.1")]),
            (h1, vec![seed_hour(&rt, h1, "192.0.2.2")]),
            (h2, vec![seed_hour(&rt, h2, "192.0.2.3")]),
        ];
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root: root.clone(),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now,
            state: make_run_state(&[h0, h1, h2]),
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: candidates,
            lease_held: false,
            lease_secs: 70,
        };
        build_session_segments(&mut run);
        assert_eq!(run.report.session_seg_built, 3);
        assert_eq!(run.report.session_seg_skipped, 0);
        assert_eq!(run.report.session_seg_deferred, 0);
        assert!(!run.report.more_pending);
        assert_eq!(run.state.session_seg_built.len(), 3);
        assert!(run.state.clean_days.contains_key(&day));

        // Case B: vCPU limit trips after 1 built hour -> defers remaining and drops clean caches.
        let rt = SegCompactRt::new(now);
        rt.bump_vcpu_after_puts.set(Some((1, VCPU_STOP_MS - 100)));
        let candidates = vec![
            (h0, vec![seed_hour(&rt, h0, "192.0.2.1")]),
            (h1, vec![seed_hour(&rt, h1, "192.0.2.2")]),
            (h2, vec![seed_hour(&rt, h2, "192.0.2.3")]),
        ];
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root: root.clone(),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now,
            state: make_run_state(&[h0, h1, h2]),
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: candidates,
            lease_held: false,
            lease_secs: 70,
        };
        build_session_segments(&mut run);
        assert_eq!(run.report.session_seg_built, 1);
        assert_eq!(run.report.session_seg_deferred, 2);
        assert_eq!(run.report.session_seg_defer_reasons.get("vcpu"), Some(&2));
        assert!(run.report.more_pending);
        assert!(run.state.session_seg_built.contains_key(&h2));
        assert!(!run.state.session_seg_built.contains_key(&h1));
        assert!(!run.state.session_seg_built.contains_key(&h0));
        assert!(run.state.clean_hours.contains_key(&h2));
        assert!(run.state.clean_hours.contains_key(&h1));
        assert!(run.state.clean_hours.contains_key(&h0));
        assert!(run.state.clean_days.contains_key(&day));
        assert_eq!(
            run.state.session_seg_pending,
            [h0, h1].into_iter().collect()
        );

        // Case C: one hour skipped (files) and one large hour deferred (calls) don't block a small hour.
        let rt = SegCompactRt::new(now);
        rt.remaining_calls.set(15);
        let h3 = day + 3 * 3600;
        let too_many: Vec<Object> = (0..65)
            .map(|i| Object {
                key: format!("{root}f-{i}.parquet"),
                size: 16,
                last_modified: None,
            })
            .collect();
        let big_calls: Vec<Object> = (0..20)
            .map(|i| Object {
                key: format!("{root}c-{i}.parquet"),
                size: 16,
                last_modified: None,
            })
            .collect();
        let candidates = vec![
            (h0, vec![seed_hour(&rt, h0, "192.0.2.1")]),
            (h1, big_calls),
            (h2, too_many),
            (h3, vec![seed_hour(&rt, h3, "192.0.2.4")]),
        ];
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root,
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now,
            state: make_run_state(&[h0, h1, h2, h3]),
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: candidates,
            lease_held: false,
            lease_secs: 70,
        };
        build_session_segments(&mut run);
        assert_eq!(run.report.session_seg_built, 2);
        assert_eq!(run.report.session_seg_skipped, 1);
        assert_eq!(run.report.session_seg_skip_reasons.get("files"), Some(&1));
        assert_eq!(run.report.session_seg_deferred, 1);
        assert_eq!(run.report.session_seg_defer_reasons.get("calls"), Some(&1));
        assert!(run.report.more_pending);
        assert!(run.state.session_seg_built[&h2].starts_with("skip:"));
        assert!(run.state.session_seg_built.contains_key(&h3));
        assert!(run.state.session_seg_built.contains_key(&h0));
        assert!(!run.state.session_seg_built.contains_key(&h1));
        assert!(run.state.clean_days.contains_key(&day));
        assert_eq!(run.state.session_seg_pending, [h1].into_iter().collect());
    }

    #[test]
    fn execute_compact_run_skips_session_segments_when_stopped_and_retries_without_wiping_clean_days(
    ) {
        let day = 1_767_225_600i64; // 2026-01-01T00:00:00Z
        let h0 = day;
        let stale_day = day - 86_400;
        let now = (day + 86_400 + 3600) as u64;
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let pq = test_session_parquet(h0, "192.0.2.1");
        let w0 = super::super::processed_key(&root, h0, h0 + 60, "abcdef012345s0", 1);

        // Seed a real v2 catalog watermark + day index containing h0.
        let rt = SegCompactRt::new(now);
        rt.base.fos.borrow_mut().insert(w0.clone(), pq.clone());
        let seed_store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_value = super::super::catalog::prepare_reserving(
            &seed_store,
            &Value::Object(Default::default()),
            "ingest",
            "",
            &[super::super::worker::Output {
                key: w0.clone(),
                rows: 1,
                bytes: pq.len() as u64,
                ..Default::default()
            }],
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        wm_value["catalog"]["compaction_due"] = Value::Bool(true);
        let wm_head = super::super::catalog::head(&wm_value).unwrap();
        let day_key = wm_head.days[&day].clone();
        rt.base
            .kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value.clone()));
        let wm_record = crate::admin::Record {
            generation: "1".into(),
            value: wm_value.clone(),
        };
        let hour_obj = Object {
            key: w0.clone(),
            size: pq.len() as u64,
            last_modified: None,
        };

        // Case 1: stopped = Some("call_budget") skips build_session_segments, preserves clean_days,
        // records candidate in session_seg_pending, and leaves catalog.compaction_due true.
        let puts_before = rt.puts.get();
        let mut run = Run {
            store: &seed_store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root: root.clone(),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now,
            state: State {
                state_epoch: STATE_EPOCH,
                clean_target: Some(MAX_COMPACT_BYTES),
                clean_days: [(day, day_key.clone())].into_iter().collect(),
                clean_hours: [(h0, 1u64)].into_iter().collect(),
                ..State::default()
            },
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report {
                more_pending: true,
                stopped: Some("call_budget".into()),
                ..Report::default()
            },
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: [day].into_iter().collect(),
            request_recheck_at: None,
            session_seg_candidates: vec![(h0, vec![hour_obj.clone()])],
            lease_held: false,
            lease_secs: 70,
        };
        let report1 = execute_compact_run(
            &mut run,
            Some(wm_record.clone()),
            Some(&wm_head),
            Some(wm_head.generation),
            Some(true),
            None,
            false,
        )
        .unwrap();
        assert_eq!(report1.session_seg_built, 0);
        assert_eq!(report1.session_seg_deferred, 0);
        assert!(report1.more_pending);
        assert_eq!(rt.puts.get(), puts_before);
        let saved1: State =
            serde_json::from_value(rt.base.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert_eq!(saved1.clean_days.get(&day), Some(&day_key));
        assert_eq!(saved1.clean_hours.get(&h0), Some(&1));
        assert_eq!(saved1.session_seg_pending, [h0].into_iter().collect());
        assert_eq!(
            rt.base.kv.borrow()[WATERMARK_KEY].1["catalog"]["compaction_due"],
            Value::Bool(true)
        );

        // Case 2: remaining() <= tail + 8 after scan() skips build_session_segments and preserves clean_days.
        struct DropCallsAfterRt {
            inner: SegCompactRt,
            checks: std::cell::Cell<u32>,
        }
        impl crate::setup::SetupStores for DropCallsAfterRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for DropCallsAfterRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.config(k)
            }
            fn secret(&self, n: &str) -> Result<Option<String>, String> {
                self.inner.secret(n)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.inner.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(
                &self,
                key: &str,
                token: &str,
            ) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.inner.admin_cas(key, generation, value)
            }
            fn admin_remaining_calls(&self) -> u32 {
                let n = self.checks.get() + 1;
                self.checks.set(n);
                if n >= 3 {
                    8
                } else {
                    32
                }
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
                self.inner.admin_fos_etag(request)
            }
            fn admin_cdn_get(
                &self,
                service_id: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<crate::admin::FosResponse, String> {
                self.inner
                    .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
            }
        }
        let rt_low = DropCallsAfterRt {
            inner: SegCompactRt::new(now),
            checks: std::cell::Cell::new(0),
        };
        rt_low.inner.base.fos.borrow_mut().insert(w0.clone(), pq);
        rt_low
            .inner
            .base
            .kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value));
        let low_store = Store {
            runtime: &rt_low,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run_low = Run {
            store: &low_store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root,
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now,
            state: State {
                state_epoch: STATE_EPOCH,
                clean_target: Some(MAX_COMPACT_BYTES),
                clean_days: [(day, day_key.clone())].into_iter().collect(),
                ..State::default()
            },
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: [day].into_iter().collect(),
            request_recheck_at: None,
            session_seg_candidates: vec![(h0, vec![hour_obj])],
            lease_held: false,
            lease_secs: 70,
        };
        let report_low = execute_compact_run(
            &mut run_low,
            Some(wm_record),
            Some(&wm_head),
            Some(wm_head.generation),
            Some(true),
            None,
            false,
        )
        .unwrap();
        assert_eq!(report_low.session_seg_built, 0);
        assert_eq!(report_low.session_seg_deferred, 0);
        assert!(report_low.more_pending);
        assert_eq!(rt_low.inner.puts.get(), 0);
        assert!(run_low.state.clean_days.contains_key(&day));
        assert_eq!(
            run_low.state.session_seg_pending,
            [h0].into_iter().collect()
        );

        // Case 3: follow-up pass with fresh budget and clean_days intact hydrates session_seg_pending,
        // prunes deleted days, builds h0, clears session_seg_pending, and keeps clean_days.
        let mut retry_state = saved1;
        retry_state.session_seg_pending.insert(stale_day);
        rt.base.kv.borrow_mut().insert(
            STATE_KEY.into(),
            (2, serde_json::to_value(&retry_state).unwrap()),
        );
        let report3 = compact_pass(
            &seed_store,
            "ck",
            MAX_COMPACT_BYTES,
            0,
            None,
            Dataset::Request,
        )
        .unwrap();
        assert!(report3.errors.is_empty(), "{:?}", report3.errors);
        assert_eq!(report3.session_seg_built, 1);
        assert!(!report3.more_pending);
        let saved3: State =
            serde_json::from_value(rt.base.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(saved3.session_seg_pending.is_empty());
        assert!(saved3.session_seg_built.contains_key(&h0));
        assert_eq!(saved3.clean_days.get(&day), Some(&day_key));
    }

    #[test]
    fn scan_queues_closed_day_hours_with_active_catalog_cursor() {
        let day = 1_767_225_600i64; // 2026-01-01T00:00:00Z
        let now = (day + 86_400 + 3600) as u64;
        let rt = TestRt::new(now);
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let day_sources = vec![
            super::super::processed_key(&root, day, day + 60, "abcdef012345s0", 5),
            super::super::processed_key(&root, day + 2 * 3600, day + 3 * 3600, "abcdef012345s0", 5),
        ];
        let day_compact_key = compact::compact_key(
            &format!("{root}{}", day_dir(day)),
            day as u64,
            (day + 3 * 3600) as u64,
            &day_sources,
            10,
        );
        let day_obj = Object {
            key: day_compact_key,
            size: 1024,
            last_modified: None,
        };
        let already_digest = super::super::session_segments::digest16(
            &super::super::session_segments::source_digest(std::slice::from_ref(&day_obj)),
        )
        .to_owned();
        let cursor_key = format!(
            "{}processed/_catalog/cursor-{}.json",
            super::super::scope(&svc),
            "0".repeat(64)
        );
        let state = State {
            state_epoch: STATE_EPOCH,
            clean_target: Some(MAX_COMPACT_BYTES),
            catalog_cursor: Some(cursor_key),
            catalog_open_day: None,
            catalog_objects: vec![day_obj],
            catalog_day_keys: [(day, "day-key".into())].into_iter().collect(),
            session_seg_built: [(day + 3600, already_digest)].into_iter().collect(),
            ..State::default()
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root,
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 0,
            now,
            state,
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: false,
            lease_secs: 70,
        };
        let pending = run.scan(None).unwrap();
        assert!(pending.is_empty());
        let queued_hours: Vec<i64> = run.session_seg_candidates.iter().map(|(h, _)| *h).collect();
        assert_eq!(queued_hours, vec![day, day + 2 * 3600]);
    }

    #[test]
    fn state_epoch_upgrade_clears_stale_clean_caches_preserving_session_seg_built() {
        let day = 1_767_225_600i64;
        let now = (day + 86_400 + 3600) as u64;
        let rt = TestRt::new(now);
        let svc = test_service();
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.into(),
            (
                1,
                serde_json::json!({
                    "catalog": {
                        "version": super::super::catalog::VERSION,
                        "generation": 0,
                        "compaction_due": false,
                        "next_compaction_check": now - 60,
                    }
                }),
            ),
        );
        let state = State {
            state_epoch: 2,
            clean_target: Some(MAX_COMPACT_BYTES),
            clean_days: [(day, "day-key".into())].into_iter().collect(),
            clean_hours: [(day, 1u64)].into_iter().collect(),
            session_seg_built: [(day, "0123456789abcdef".into())].into_iter().collect(),
            ..State::default()
        };
        rt.kv
            .borrow_mut()
            .insert(STATE_KEY.into(), (1, serde_json::to_value(&state).unwrap()));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let report =
            compact_pass(&store, "ck", MAX_COMPACT_BYTES, 0, None, Dataset::Request).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        let saved: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert_eq!(saved.state_epoch, STATE_EPOCH);
        assert!(saved.clean_days.is_empty());
        assert!(saved.clean_hours.is_empty());
        assert_eq!(
            saved.session_seg_built.get(&day).map(String::as_str),
            Some("0123456789abcdef")
        );
    }

    #[test]
    fn hydrate_pending_session_segments_bounds_batch_newest_first_and_leaves_vcpu_headroom() {
        let day0 = 1_767_225_600i64; // 2026-01-01T00:00:00Z
        let day1 = day0 + 86_400;
        let now = (day1 + 86_400 + 3600) as u64;
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let rt = SegCompactRt::new(now);
        let seed_store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        // 28 closed hours spanning two days: 24 on day0 and 4 more plus 2 already-built? Keep 26 unbuilt + 2 already-built on top.
        let mut all_hours = Vec::new();
        let mut outputs = Vec::new();
        for idx in 0..24i64 {
            all_hours.push(day0 + idx * 3600);
        }
        for idx in 0..6i64 {
            all_hours.push(day1 + idx * 3600);
        }
        let mut prebuilt = BTreeMap::new();
        let already_built_hours = &all_hours[28..30];
        let expected_newest_four: BTreeSet<i64> = all_hours[24..28].iter().copied().collect();
        for (idx, &hour) in all_hours.iter().enumerate() {
            let ip = format!("192.0.2.{}", (idx % 200) + 1);
            let pq = test_session_parquet(hour, &ip);
            let key = super::super::processed_key(&root, hour, hour + 60, "abcdef012345s0", 1);
            rt.base.fos.borrow_mut().insert(key.clone(), pq.clone());
            if already_built_hours.contains(&hour) {
                let d16 = super::super::session_segments::digest16(
                    &super::super::session_segments::source_digest(&[Object {
                        key: key.clone(),
                        size: pq.len() as u64,
                        last_modified: None,
                    }]),
                )
                .to_owned();
                prebuilt.insert(hour, d16);
            }
            outputs.push(super::super::worker::Output {
                key,
                rows: 1,
                bytes: pq.len() as u64,
                ..Default::default()
            });
        }
        let wm_value = super::super::catalog::prepare_reserving(
            &seed_store,
            &Value::Object(Default::default()),
            "ingest",
            "",
            &outputs,
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        let wm_head = super::super::catalog::head(&wm_value).unwrap();
        rt.base
            .kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value.clone()));
        let wm_record = crate::admin::Record {
            generation: "1".into(),
            value: wm_value,
        };
        let mut run = Run {
            store: &seed_store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root: root.clone(),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state: State {
                state_epoch: STATE_EPOCH,
                clean_target: Some(MAX_COMPACT_BYTES),
                session_seg_built: prebuilt,
                session_seg_pending: all_hours.iter().copied().collect(),
                ..State::default()
            },
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: wm_head.days.keys().copied().collect(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: false,
            lease_secs: 70,
        };
        // Case 1: Hydrates only the 4 newest unbuilt hours and prunes the 2 already-built hours.
        hydrate_pending_session_segments(&mut run, Some(&wm_record), Some(&wm_head));
        let hydrated: BTreeSet<i64> = run.session_seg_candidates.iter().map(|(h, _)| *h).collect();
        assert_eq!(hydrated, expected_newest_four);
        for &h in already_built_hours {
            assert!(!run.state.session_seg_pending.contains(&h));
        }
        assert_eq!(run.state.session_seg_pending.len(), 28);

        // Building those 4 leaves older 24 pending and marks more_pending so the next pass drains them.
        build_session_segments(&mut run);
        assert_eq!(run.report.session_seg_built, 4);
        assert_eq!(run.report.session_seg_deferred, 0);
        assert!(run.report.more_pending);
        assert_eq!(run.state.session_seg_pending.len(), 24);

        // Case 2: At the build vCPU stop threshold (180 ms), hydration stops immediately with 0 candidates.
        rt.vcpu_ms.set(VCPU_STOP_MS - 120);
        run.report = Report::default();
        run.request_recheck_at = None;
        hydrate_pending_session_segments(&mut run, Some(&wm_record), Some(&wm_head));
        assert!(run.session_seg_candidates.is_empty());
        assert_eq!(run.state.session_seg_pending.len(), 24);
    }

    #[test]
    fn zero_progress_session_seg_defer_does_not_spin_more_pending() {
        let day = 1_767_225_600i64;
        let h0 = day;
        let h1 = day + 3600;
        let now = (day + 86_400 + 3600) as u64;
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let pq0 = test_session_parquet(h0, "192.0.2.1");
        let pq1 = test_session_parquet(h1, "192.0.2.2");
        let w0 = super::super::processed_key(&root, h0, h0 + 60, "abcdef012345s0", 1);
        let w1 = super::super::processed_key(&root, h1, h1 + 60, "abcdef012345s0", 1);
        let rt = SegCompactRt::new(now);
        rt.base.fos.borrow_mut().insert(w0.clone(), pq0.clone());
        rt.base.fos.borrow_mut().insert(w1.clone(), pq1.clone());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_value = super::super::catalog::prepare_reserving(
            &store,
            &Value::Object(Default::default()),
            "ingest",
            "",
            &[
                super::super::worker::Output {
                    key: w0.clone(),
                    rows: 1,
                    bytes: pq0.len() as u64,
                    ..Default::default()
                },
                super::super::worker::Output {
                    key: w1.clone(),
                    rows: 1,
                    bytes: pq1.len() as u64,
                    ..Default::default()
                },
            ],
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        wm_value["catalog"]["compaction_due"] = Value::Bool(true);
        let wm_head = super::super::catalog::head(&wm_value).unwrap();
        let day_key = wm_head.days[&day].clone();
        rt.base
            .kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value.clone()));
        let state = State {
            state_epoch: STATE_EPOCH,
            clean_target: Some(MAX_COMPACT_BYTES),
            catalog_generation: Some(wm_head.generation),
            clean_days: [(day, day_key)].into_iter().collect(),
            session_seg_pending: [h0, h1].into_iter().collect(),
            ..State::default()
        };
        rt.base
            .kv
            .borrow_mut()
            .insert(STATE_KEY.into(), (1, serde_json::to_value(&state).unwrap()));
        let state_before = rt.base.kv.borrow()[STATE_KEY].1.clone();
        let obj0 = Object {
            key: w0,
            size: pq0.len() as u64,
            last_modified: None,
        };
        let obj1 = Object {
            key: w1,
            size: pq1.len() as u64,
            last_modified: None,
        };

        // Case 1: build_session_segments hitting DeferReason::Vcpu with 0 settled progress backs off.
        rt.vcpu_ms.set(VCPU_STOP_MS - 120);
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root: root.clone(),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state: state.clone(),
            replaced: Some(state_before.clone()),
            generation: Some("1".into()),
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: [day].into_iter().collect(),
            request_recheck_at: None,
            session_seg_candidates: vec![(h0, vec![obj0.clone()]), (h1, vec![obj1.clone()])],
            lease_held: false,
            lease_secs: 70,
        };
        let report = execute_compact_run(
            &mut run,
            Some(crate::admin::Record {
                generation: "1".into(),
                value: wm_value,
            }),
            Some(&wm_head),
            Some(wm_head.generation),
            Some(true),
            None,
            false,
        )
        .unwrap();
        assert_eq!(report.session_seg_built, 0);
        assert_eq!(report.session_seg_deferred, 2);
        assert_eq!(report.session_seg_defer_reasons.get("vcpu"), Some(&2));
        assert!(!report.more_pending);
        assert_eq!(
            rt.base.kv.borrow()[WATERMARK_KEY].1["catalog"]["compaction_due"],
            Value::Bool(false)
        );
        assert_eq!(
            rt.base.kv.borrow()[WATERMARK_KEY].1["catalog"]["next_compaction_check"],
            serde_json::json!(now + REQUEST_MIN_AGE_S)
        );
        assert_eq!(rt.base.kv.borrow()[STATE_KEY].0, 1);

        // Case 2: defer_session_seg_candidates with hours already pending does not set more_pending.
        let mut run_defer = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root,
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state,
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: [day].into_iter().collect(),
            request_recheck_at: None,
            session_seg_candidates: vec![(h0, vec![obj0]), (h1, vec![obj1])],
            lease_held: false,
            lease_secs: 70,
        };
        defer_session_seg_candidates(&mut run_defer);
        assert!(!run_defer.report.more_pending);
        assert!(!run_defer.changed);
        assert_eq!(run_defer.request_recheck_at, Some(now + REQUEST_MIN_AGE_S));
    }

    #[test]
    fn session_segments_vcpu_checks_subtract_restore_vcpu() {
        let day = 1_767_225_600i64;
        let (h0, h1) = (day, day + 3600);
        let now = (day + 86_400 + 3600) as u64;
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let pq0 = test_session_parquet(h0, "192.0.2.1");
        let pq1 = test_session_parquet(h1, "192.0.2.2");
        let w0 = super::super::processed_key(&root, h0, h0 + 60, "abcdef012345s0", 1);
        let w1 = super::super::processed_key(&root, h1, h1 + 60, "abcdef012345s0", 1);
        let rt = SegCompactRt::new(now);
        rt.base.fos.borrow_mut().insert(w0.clone(), pq0.clone());
        rt.base.fos.borrow_mut().insert(w1.clone(), pq1.clone());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_value = super::super::catalog::prepare_reserving(
            &store,
            &Value::Object(Default::default()),
            "ingest",
            "",
            &[
                super::super::worker::Output {
                    key: w0.clone(),
                    rows: 1,
                    bytes: pq0.len() as u64,
                    ..Default::default()
                },
                super::super::worker::Output {
                    key: w1.clone(),
                    rows: 1,
                    bytes: pq1.len() as u64,
                    ..Default::default()
                },
            ],
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        wm_value["catalog"]["compaction_due"] = Value::Bool(true);
        let wm_head = super::super::catalog::head(&wm_value).unwrap();
        let wm_record = crate::admin::Record {
            generation: "1".into(),
            value: wm_value.clone(),
        };
        let day_key = wm_head.days[&day].clone();
        rt.base
            .kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value.clone()));
        let state = State {
            state_epoch: STATE_EPOCH,
            clean_target: Some(MAX_COMPACT_BYTES),
            catalog_generation: Some(wm_head.generation),
            clean_days: [(day, day_key)].into_iter().collect(),
            session_seg_pending: [h0, h1].into_iter().collect(),
            ..State::default()
        };
        rt.base
            .kv
            .borrow_mut()
            .insert(STATE_KEY.into(), (1, serde_json::to_value(&state).unwrap()));
        let state_before = rt.base.kv.borrow()[STATE_KEY].1.clone();
        let build_stop = super::super::session_segments::build_vcpu_stop_ms();

        // Raw vCPU >= build_stop (200 >= 180) still hydrates and builds when restore_vcpu (120)
        // puts effective vCPU below build_stop (80 < 180).
        rt.vcpu_ms.set(build_stop + 20);
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root: root.clone(),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state: state.clone(),
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 120,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: [day].into_iter().collect(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: false,
            lease_secs: 70,
        };
        hydrate_pending_session_segments(&mut run, Some(&wm_record), Some(&wm_head));
        assert_eq!(run.session_seg_candidates.len(), 2);
        build_session_segments(&mut run);
        assert_eq!(run.report.session_seg_built, 2);
        assert_eq!(run.report.session_seg_deferred, 0);

        // Once effective vCPU hits build_stop (300 - 120 == 180), hydration stops and execute
        // does not spin more_pending after clearing a stale pending hour.
        let h_empty = day + 7200;
        let mut pending_state = state;
        pending_state.session_seg_pending.insert(h_empty);
        rt.vcpu_ms.set(build_stop + 120);
        let mut run_stop = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root,
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state: pending_state,
            replaced: Some(state_before),
            generation: Some("1".into()),
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 120,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: [day].into_iter().collect(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: false,
            lease_secs: 70,
        };
        let report_stop = execute_compact_run(
            &mut run_stop,
            Some(wm_record.clone()),
            Some(&wm_head),
            Some(wm_head.generation),
            Some(true),
            None,
            false,
        )
        .unwrap();
        assert_eq!(report_stop.session_seg_built, 0);
        assert!(!report_stop.more_pending);

        // With raw vCPU = build_stop + 20 and restore_vcpu = 120 (effective 80 < 180), clearing a
        // stale empty pending hour while remaining unbuilt hours stay pending sets more_pending.
        let mut run_clear = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root: Dataset::Request.root(&svc),
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state: State {
                state_epoch: STATE_EPOCH,
                clean_target: Some(MAX_COMPACT_BYTES),
                catalog_generation: Some(wm_head.generation),
                clean_days: [(day, wm_head.days[&day].clone())].into_iter().collect(),
                session_seg_pending: [h0, h_empty].into_iter().collect(),
                ..State::default()
            },
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 120,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: [day].into_iter().collect(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: false,
            lease_secs: 70,
        };
        rt.vcpu_ms.set(build_stop + 20);
        let cleared =
            hydrate_pending_session_segments(&mut run_clear, Some(&wm_record), Some(&wm_head));
        assert!(cleared);
        assert!(!run_clear.state.session_seg_pending.contains(&h_empty));
        assert_eq!(run_clear.session_seg_candidates.len(), 1);
    }

    #[test]
    fn scan_backs_off_instead_of_spinning_on_zero_progress_cursor() {
        let day = 1_767_225_600i64;
        let now = (day + 86_400 + 3600) as u64;
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let pq = test_session_parquet(day, "192.0.2.1");
        let w0 = super::super::processed_key(&root, day, day + 60, "abcdef012345s0", 1);
        let rt = SegCompactRt::new(now);
        rt.base.fos.borrow_mut().insert(w0.clone(), pq.clone());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let wm_value = super::super::catalog::prepare_reserving(
            &store,
            &Value::Object(Default::default()),
            "ingest",
            "",
            &[super::super::worker::Output {
                key: w0,
                rows: 1,
                bytes: pq.len() as u64,
                ..Default::default()
            }],
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        let wm_head = super::super::catalog::head(&wm_value).unwrap();
        let wm_record = crate::admin::Record {
            generation: "1".into(),
            value: wm_value.clone(),
        };
        rt.base
            .kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, wm_value));
        // Produce a valid cursor by running page_reserving_with_watermark at catalog::VCPU_STOP_MS.
        rt.vcpu_ms.set(super::super::catalog::VCPU_STOP_MS);
        let first_page = super::super::catalog::discovery::page_reserving_with_watermark(
            &store,
            0,
            i64::MAX,
            false,
            false,
            None,
            11,
            &BTreeMap::new(),
            &BTreeMap::new(),
            Some(Some(&wm_record)),
        )
        .unwrap();
        let cursor = first_page.next.expect("expected stalled cursor");
        let puts_before = rt.puts.get();
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root,
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state: State {
                state_epoch: STATE_EPOCH,
                clean_target: Some(MAX_COMPACT_BYTES),
                catalog_cursor: Some(cursor.clone()),
                catalog_to: Some(i64::MAX),
                ..State::default()
            },
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: Some(wm_head.generation),
            watermark_days: wm_head.days.keys().copied().collect(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: false,
            lease_secs: 70,
        };
        let pending = run.scan(Some(&wm_record)).unwrap();
        assert!(pending.is_empty());
        assert!(!run.report.more_pending);
        assert!(!run.changed);
        assert_eq!(run.state.catalog_cursor.as_deref(), Some(cursor.as_str()));
        assert_eq!(run.request_recheck_at, Some(now + REQUEST_MIN_AGE_S));
        assert_eq!(rt.puts.get() - puts_before, 1);
    }

    #[test]
    fn drain_records_deleted_files_with_sizes_and_created_at() {
        let now = 1_796_200_000u64;
        let rt = TestRt::new(now);
        let svc = test_service();
        let root = Dataset::Request.root(&svc);
        let window_key = format!(
            "{root}year=2026/month=12/day=01/hour=07/window=1796108400-1796108460-abc.parquet"
        );
        let compact_key = format!(
            "{root}year=2026/month=12/day=01/hour=07/compact=1796108500-1796108620-c2-n10.parquet"
        );
        let unsized_key = format!(
            "{root}year=2026/month=12/day=01/hour=07/window=1796108700-1796108760-ghi.parquet"
        );
        let target_compact = format!(
            "{root}year=2026/month=12/day=01/hour=07/compact=1796108400-1796108760-c3-n12-jkl.parquet"
        );
        for key in [&window_key, &compact_key, &unsized_key] {
            rt.fos.borrow_mut().insert(key.clone(), b"x".to_vec());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut run = Run {
            store: &store,
            cdn_key: "ck",
            dataset: Dataset::Request,
            root,
            hour_keys: Vec::new(),
            target: MAX_COMPACT_BYTES,
            day_target: MAX_DAY_COMPACT_BYTES,
            tail: 1,
            now,
            state: State {
                state_epoch: STATE_EPOCH,
                queue: vec![Queued {
                    compact: target_compact,
                    keys: vec![window_key.clone(), compact_key.clone(), unsized_key.clone()],
                    at: now - DELETE_GRACE_S - 10,
                    bytes: 345,
                    sizes: vec![123, 222],
                    compact_bytes: 300,
                    ..Queued::default()
                }],
                ..State::default()
            },
            replaced: None,
            generation: None,
            saved: None,
            lag_seen: false,
            report: Report::default(),
            changed: false,
            bump: false,
            restore_vcpu: 0,
            rum_watermark_gen: None,
            rum_watermark: None,
            rum_uncommitted: None,
            rum_revisit_hour: None,
            watermark_gen: None,
            watermark_days: BTreeSet::new(),
            request_recheck_at: None,
            session_seg_candidates: Vec::new(),
            lease_held: true,
            lease_secs: 70,
        };
        run.drain().unwrap();
        assert_eq!(
            run.report.deleted_keys,
            vec![window_key.clone(), compact_key.clone(), unsized_key]
        );
        assert_eq!(
            run.report.deleted_files,
            vec![
                compact::DeletedOpsFile {
                    key: window_key,
                    bytes: 123,
                    created_at: 1_796_108_400,
                },
                compact::DeletedOpsFile {
                    key: compact_key,
                    bytes: 222,
                    created_at: 1_796_108_500,
                },
            ]
        );
        assert!(run.state.queue.is_empty());
    }
}
