//! Operational logging core: `write_log`, durability tiers, the per-request buffer, live reads,
//! redaction, and settings.
//!
//! `write_log` takes a [`WritableLogKind`], which has no `AdminAudit` variant, so audit rows
//! cannot be written directly:
//!
//! ```compile_fail
//! use fastly_log_analytics::shell::Runtime;
//! use fastly_log_analytics::telemetry::{write_log, LogBuffer, LogKind};
//! fn audit(runtime: &impl Runtime, buffer: &LogBuffer) {
//!     write_log(runtime, buffer, LogKind::AdminAudit, serde_json::json!({}));
//! }
//! ```
//!
//! ```compile_fail
//! use fastly_log_analytics::telemetry::WritableLogKind;
//! let _ = WritableLogKind::AdminAudit;
//! ```

pub mod api;
pub mod billing_rollup;
pub mod compact;
pub mod execution;
pub mod flush;
pub mod fos_billing_rollup;
pub mod schema;
#[cfg(test)]
mod tests;
pub mod usage;

use crate::admin::Record;
use crate::shell::{CoreCacheEntry, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

pub const LOG_SHARDS: u32 = 4;
pub const MAX_ROWS_PER_KIND: usize = 256;
pub const MAX_BUCKET_BYTES: usize = 1 << 20;
pub const MAX_ROW_BYTES: usize = 4096;
pub const MAX_JSON_FIELD_BYTES: usize = 2048;
const MAX_CRON_DETAILS_BYTES: usize = 96 * 1024;
const MAX_CRON_ROW_BYTES: usize = 128 * 1024;
pub const BUCKET_TTL: Duration = Duration::from_secs(86_400);
pub const DEFAULT_PAGE: usize = 500;
pub const MAX_PAGE: usize = 2000;
/// Closed minutes `(scan_min, now_min − 2]` inspected at once; the guard and open minutes are
/// read separately.
pub const MAX_SCAN_MIN: u64 = 30;
const LIST_PAGE: u32 = 1000;
const MAX_LIST_PAGES: usize = 50;
/// Seconds per outbox batch key, matching `flush_min_interval_s` default so steady traffic
/// writes fewer KV keys to read and delete.
pub const OUTBOX_BUCKET_S: u64 = 300;
/// Most NDJSON bytes appended to one outbox key before writers roll to the next, well under
/// the 2 MiB a KV read accepts.
pub const OUTBOX_VALUE_CAP: usize = 512 * 1024;
/// Rollover keys `<bucket>_<n>` a writer walks past full ones before writing an overflow key.
const OUTBOX_MAX_ROLLS: u32 = 3;
/// Re-read-and-merge retries after a lost generation CAS.
const OUTBOX_RETRIES: u32 = 2;
/// Calls the batched append may spend before it falls back to a one-call overflow key.
const OUTBOX_APPEND_CALLS: u32 = 6;
const REDACTED: &str = "[redacted]";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogKind {
    CronRuns,
    CronTicks,
    IngestFiles,
    FosUsage,
    AdminAudit,
    ApiTelemetry,
    PlatformErrors,
    StorageInventory,
}

/// Kinds a caller may write. `AdminAudit` is absent on purpose: audit rows are archived from
/// the existing durable outboxes by the flush only. `CronTicks` is retired: the 1 s dispatcher
/// counts idle ticks on the `cron_runs` rows instead, and old files stay readable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WritableLogKind {
    CronRuns,
    IngestFiles,
    FosUsage,
    ApiTelemetry,
    PlatformErrors,
    StorageInventory,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    /// Archived from the existing audit outboxes.
    Audit,
    /// KV outbox batches, one `logq_<sid>_<bucket>` key per 2-minute bucket (see
    /// [`append_outbox`]).
    Outbox,
    /// Sharded Core Cache minute buckets.
    Cache,
}

impl WritableLogKind {
    pub fn parse(value: &str) -> Option<Self> {
        Some(match LogKind::parse(value)? {
            LogKind::CronRuns => Self::CronRuns,
            LogKind::IngestFiles => Self::IngestFiles,
            LogKind::FosUsage => Self::FosUsage,
            LogKind::ApiTelemetry => Self::ApiTelemetry,
            LogKind::PlatformErrors => Self::PlatformErrors,
            LogKind::StorageInventory => Self::StorageInventory,
            LogKind::AdminAudit | LogKind::CronTicks => return None,
        })
    }
}

impl From<WritableLogKind> for LogKind {
    fn from(kind: WritableLogKind) -> Self {
        match kind {
            WritableLogKind::CronRuns => Self::CronRuns,
            WritableLogKind::IngestFiles => Self::IngestFiles,
            WritableLogKind::FosUsage => Self::FosUsage,
            WritableLogKind::ApiTelemetry => Self::ApiTelemetry,
            WritableLogKind::PlatformErrors => Self::PlatformErrors,
            WritableLogKind::StorageInventory => Self::StorageInventory,
        }
    }
}

impl LogKind {
    pub const ALL: [LogKind; 8] = [
        Self::CronRuns,
        Self::CronTicks,
        Self::IngestFiles,
        Self::FosUsage,
        Self::AdminAudit,
        Self::ApiTelemetry,
        Self::PlatformErrors,
        Self::StorageInventory,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::CronRuns => "cron_runs",
            Self::CronTicks => "cron_ticks",
            Self::IngestFiles => "ingest_files",
            Self::FosUsage => "fos_usage",
            Self::AdminAudit => "admin_audit",
            Self::ApiTelemetry => "api_telemetry",
            Self::PlatformErrors => "platform_errors",
            Self::StorageInventory => "storage_inventory",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == value)
    }

    pub fn tier(self) -> Tier {
        match self {
            Self::AdminAudit => Tier::Audit,
            Self::CronRuns | Self::IngestFiles | Self::StorageInventory => Tier::Outbox,
            _ => Tier::Cache,
        }
    }

    pub fn surrogate_key(self) -> String {
        format!("fla-log-{}", self.as_str())
    }

    pub fn default_retention_days(self) -> u32 {
        match self {
            Self::AdminAudit => 365,
            Self::CronRuns
            | Self::IngestFiles
            | Self::PlatformErrors
            | Self::FosUsage
            | Self::StorageInventory => 30,
            Self::ApiTelemetry | Self::CronTicks => 14,
        }
    }
}

pub fn fnv1a(value: &str) -> u32 {
    compute_common::crypto::fnv1a32(value.bytes())
}

pub fn shard_of(request_id: &str) -> u32 {
    fnv1a(request_id) % LOG_SHARDS
}

pub fn bucket_key(kind: LogKind, sid: &str, epoch_min: u64, shard: u32) -> String {
    format!("fla:log:v1:{}:{sid}:{epoch_min}:{shard}", kind.as_str())
}

/// Stable per logical source event, so re-archiving or retries deduplicate.
pub fn audit_event_id(source: &str, source_seq: u64) -> String {
    compute_common::crypto::sha256_hex(format!("{source}:{source_seq}").as_bytes())[..32].to_owned()
}

#[derive(Default)]
struct Inner {
    cache: BTreeMap<LogKind, Vec<String>>,
    outbox: Vec<String>,
    outbox_first_id: Option<String>,
    cap_dropped: u64,
    shield_dropped: u64,
    extra_dropped: u64,
    seq: u64,
}

/// Rows written during one request; appended to Core Cache and KV once by
/// [`flush_request_buffer`].
pub struct LogBuffer {
    sid: String,
    request_id: String,
    inner: RefCell<Inner>,
}

impl LogBuffer {
    pub fn new(sid: &str, request_id: &str) -> Self {
        Self {
            sid: sid.into(),
            request_id: request_id.into(),
            inner: RefCell::default(),
        }
    }

    /// Counts a row intentionally not recorded, such as a rate-limited beacon.
    pub fn note_dropped(&self) {
        self.inner.borrow_mut().extra_dropped += 1;
    }
}

fn event_id(runtime: &impl Runtime, buffer: &LogBuffer, inner: &mut Inner) -> String {
    inner.seq += 1;
    match runtime.random() {
        Ok(bytes) => hex::encode(&bytes[..16]),
        Err(_) => compute_common::crypto::sha256_hex(
            format!("{}:{}:{}", buffer.request_id, runtime.now(), inner.seq).as_bytes(),
        )[..32]
            .to_owned(),
    }
}

fn truncate_str(value: &mut String, max: usize) {
    compute_common::str::truncate_string_utf8(value, max);
}

fn build_line(
    runtime: &impl Runtime,
    buffer: &LogBuffer,
    inner: &mut Inner,
    kind: LogKind,
    row: Value,
    outbox: bool,
    preset_id: Option<&str>,
) -> (String, String) {
    let Value::Object(mut map) = redact(row) else {
        return build_line(runtime, buffer, inner, kind, json!({}), outbox, preset_id);
    };
    let id = preset_id.map_or_else(|| event_id(runtime, buffer, inner), str::to_owned);
    map.insert("event_id".into(), id.clone().into());
    map.entry("timestamp")
        .or_insert_with(|| (runtime.now() * 1000).into());
    map.entry("service_id")
        .or_insert_with(|| buffer.sid.clone().into());
    map.entry("severity").or_insert_with(|| "info".into());
    if matches!(kind, LogKind::CronTicks | LogKind::ApiTelemetry) {
        if let Some(pop) = runtime.pop() {
            map.entry("pop").or_insert_with(|| pop.into());
        }
    }
    for field in ["details_json", "sample_json"] {
        if let Some(value) = map.get_mut(field) {
            let mut text = match &*value {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            let limit = if kind == LogKind::CronRuns && field == "details_json" {
                MAX_CRON_DETAILS_BYTES
            } else {
                MAX_JSON_FIELD_BYTES
            };
            if kind == LogKind::CronRuns && field == "details_json" && text.len() > limit {
                text = json!({"telemetry_incomplete": "cron_details_capacity"}).to_string();
            } else {
                truncate_str(&mut text, limit);
            }
            *value = text.into();
        }
    }
    if outbox {
        map.insert("kind".into(), kind.as_str().into());
    }
    let limit = match kind {
        LogKind::CronRuns => MAX_CRON_ROW_BYTES,
        LogKind::IngestFiles if map.contains_key("output_keys_json") => {
            // A converted object can span many windows. Bound the other fields as usual,
            // but never cut through the JSON array of output files.
            MAX_ROW_BYTES + map["output_keys_json"].to_string().len()
        }
        _ => MAX_ROW_BYTES,
    };
    (id, bounded_line(map, limit))
}

fn bounded_line(mut map: Map<String, Value>, limit: usize) -> String {
    loop {
        let line = serde_json::to_string(&map).unwrap_or_default();
        if line.len() <= limit {
            return line;
        }
        let over = line.len() - limit;
        let longest = map
            .iter()
            .filter(|(key, _)| key.as_str() != "output_keys_json")
            .filter_map(|(key, v)| v.as_str().map(|s| (s.len(), key.clone())))
            .max();
        match longest {
            Some((len, key)) if len > 0 => {
                let mut text = map[&key].as_str().unwrap_or_default().to_string();
                truncate_str(&mut text, len.saturating_sub(over));
                map.insert(key, text.into());
            }
            _ => return line,
        }
    }
}

/// Queues a row on the request buffer and returns its server-generated `event_id`.
pub fn write_log(
    runtime: &impl Runtime,
    buffer: &LogBuffer,
    kind: WritableLogKind,
    row: Value,
) -> String {
    write_log_inner(runtime, buffer, kind, row, None)
}

pub(crate) fn encode_inventory(
    runtime: &impl Runtime,
    sid: &str,
    snapshot_id: &str,
    requested_at: u64,
    rows: &[Value],
) -> String {
    let buffer = LogBuffer::new(sid, snapshot_id);
    for mut row in rows.iter().cloned() {
        row["timestamp"] = requested_at.saturating_mul(1000).into();
        let id = audit_event_id(
            &format!("inventory:{}:{}", row["snapshot_id"], row["key"]),
            0,
        );
        write_log_inner(
            runtime,
            &buffer,
            WritableLogKind::StorageInventory,
            row,
            Some(&id),
        );
    }
    buffer.inner.into_inner().outbox.join("\n")
}

pub(crate) fn inventory_parquet_key(
    scope: &str,
    requested_at: u64,
    digest: &str,
    rows: usize,
) -> String {
    let start_min = requested_at / 60;
    format!(
        "{scope}processed/ops/{}/{}window={start_min}-{start_min}-{digest}-n{rows}.parquet",
        LogKind::StorageInventory.as_str(),
        crate::ingest::hour_dir(requested_at as i64),
    )
}

pub(crate) fn publish_inventory_ndjson<R: Runtime>(
    store: &crate::ingest::storage::Store<'_, R>,
    requested_at: u64,
    ndjson: &str,
) -> Result<(), String> {
    let scope = crate::ingest::scope(store.service);
    // A lost cursor CAS replays these immutable chunks. Address them by content so retries
    // overwrite the same Parquet key idempotently without a GET or KV outbox round-trip.
    for chunk in split_ndjson_chunks(ndjson, OUTBOX_VALUE_CAP) {
        let mut rows = Vec::new();
        for line in chunk.lines() {
            let Ok(Value::Object(mut row)) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            row.remove("kind");
            rows.push(Value::Object(row));
        }
        if rows.is_empty() {
            continue;
        }
        let digest = compute_common::crypto::sha256_hex(chunk.as_bytes());
        let key = inventory_parquet_key(&scope, requested_at, &digest, rows.len());
        let body = schema::to_parquet(LogKind::StorageInventory, &rows)?;
        store.put(&key, body)?;
    }
    Ok(())
}

pub(crate) fn publish_inventory<R: Runtime>(
    store: &crate::ingest::storage::Store<'_, R>,
    snapshot_id: &str,
    requested_at: u64,
    rows: &[Value],
) -> Result<(), String> {
    let ndjson = encode_inventory(
        store.runtime,
        &store.service.service_id,
        snapshot_id,
        requested_at,
        rows,
    );
    publish_inventory_ndjson(store, requested_at, &ndjson)
}

/// Whether developer telemetry controls are unlocked in this deployment via `fla_config`
/// (`dev_telemetry = "1"` / `"true"`) or build-time `FLA_DEV_TELEMETRY=1`.
pub fn dev_telemetry_available(runtime: &impl Runtime) -> bool {
    if let Ok(Some(v)) = runtime.config("dev_telemetry") {
        let trimmed = v.trim();
        if matches!(trimmed, "1" | "true" | "TRUE") {
            return true;
        }
        if matches!(trimmed, "0" | "false" | "FALSE") {
            return false;
        }
    }
    if let Some(v) = option_env!("FLA_DEV_TELEMETRY") {
        return matches!(v.trim(), "1" | "true" | "TRUE");
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        true
    }
    #[cfg(target_arch = "wasm32")]
    {
        false
    }
}

thread_local! {
    static DEV_TELEMETRY_ENABLED: Cell<bool> = const { Cell::new(true) };
}

pub(crate) fn set_dev_telemetry_enabled(enabled: bool) {
    DEV_TELEMETRY_ENABLED.with(|cell| cell.set(enabled));
}

/// Whether developer-only telemetry datasets (`fos_usage`, `api_telemetry`) are currently
/// active.
pub fn effective_dev_telemetry(runtime: &impl Runtime) -> bool {
    dev_telemetry_available(runtime) && DEV_TELEMETRY_ENABLED.with(Cell::get)
}

fn write_log_inner(
    runtime: &impl Runtime,
    buffer: &LogBuffer,
    kind: WritableLogKind,
    row: Value,
    preset_id: Option<&str>,
) -> String {
    // `ingest_files` feeds the Logs page's Ingestion History on both deployments, so it is
    // always on; only the cost-auditing kinds are developer telemetry.
    if matches!(
        kind,
        WritableLogKind::FosUsage | WritableLogKind::ApiTelemetry
    ) && !effective_dev_telemetry(runtime)
    {
        return String::new();
    }
    let kind = LogKind::from(kind);
    let mut inner = buffer.inner.borrow_mut();
    match kind.tier() {
        Tier::Cache => {
            if !runtime.on_log_shield() {
                inner.shield_dropped += 1;
                return String::new();
            }
            if inner
                .cache
                .get(&kind)
                .is_some_and(|rows| rows.len() >= MAX_ROWS_PER_KIND)
            {
                inner.cap_dropped += 1;
                return String::new();
            }
            let (id, line) = build_line(runtime, buffer, &mut inner, kind, row, false, preset_id);
            inner.cache.entry(kind).or_default().push(line);
            id
        }
        _ => {
            let (id, line) = build_line(runtime, buffer, &mut inner, kind, row, true, preset_id);
            inner.outbox_first_id.get_or_insert_with(|| id.clone());
            inner.outbox.push(line);
            id
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct BucketMeta {
    count: u64,
    bytes: u64,
    dropped: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct FlushOutcome {
    pub dropped: u64,
    pub outbox_error: Option<String>,
}

impl FlushOutcome {
    pub fn header(&self) -> Option<(&'static str, String)> {
        (self.dropped > 0).then(|| ("x-fla-log-dropped", self.dropped.to_string()))
    }
}

/// `Ok(rejected_rows)`: rows refused because the bucket is full. `Err` means the replace failed.
fn append_bucket(
    runtime: &impl Runtime,
    kind: LogKind,
    sid: &str,
    epoch_min: u64,
    shard: u32,
    lines: &[String],
) -> Result<u64, ()> {
    let added: Vec<u8> = lines
        .iter()
        .flat_map(|line| line.bytes().chain(std::iter::once(b'\n')))
        .collect();
    let rows = lines.len() as u64;
    let rejected = Cell::new(false);
    let update = |existing: Option<CoreCacheEntry>| {
        let (mut body, meta) = existing.unwrap_or_default();
        let mut meta: BucketMeta = serde_json::from_slice(&meta).unwrap_or_default();
        if body.len() + added.len() > MAX_BUCKET_BYTES {
            rejected.set(true);
            meta.dropped += rows;
        } else {
            body.extend_from_slice(&added);
            meta.count += rows;
            meta.bytes = body.len() as u64;
        }
        let meta = serde_json::to_vec(&meta).unwrap_or_default();
        (body, meta)
    };
    let surrogate_kind = kind.surrogate_key();
    let surrogate_hour = format!("{surrogate_kind}-{sid}-h{}", epoch_min / 60);
    runtime
        .core_cache_replace(
            &bucket_key(kind, sid, epoch_min, shard),
            &["fla-logs-all", &surrogate_kind, &surrogate_hour],
            BUCKET_TTL,
            &update,
        )
        .map_err(|_| ())?;
    Ok(if rejected.get() { rows } else { 0 })
}

/// Stem of every outbox key of `sid`. Service ids have no `_`, so one sid's stem never
/// prefixes another's, and `_` is searchable in a KV list prefix where `:` is not.
pub fn outbox_stem(sid: &str) -> String {
    format!("logq_{sid}_")
}

/// `logq_<sid>_<bucket>` (zero-padded so keys sort by bucket), then `_<n>` for a rollover or
/// `_x<event id>` for an overflow key.
pub fn outbox_key(sid: &str, bucket: u64, suffix: Option<&str>) -> String {
    match suffix {
        Some(suffix) => format!("{}{bucket:010}_{suffix}", outbox_stem(sid)),
        None => format!("{}{bucket:010}", outbox_stem(sid)),
    }
}

/// Unix-second start of the outbox bucket containing `now`. Using Unix seconds rather than
/// `now / OUTBOX_BUCKET_S` keeps keys ordered and drainable if `OUTBOX_BUCKET_S` changes.
pub fn outbox_bucket_start(now: u64) -> u64 {
    (now / OUTBOX_BUCKET_S) * OUTBOX_BUCKET_S
}

/// The bucket start (Unix seconds, or legacy bucket index) encoded in an outbox key for `sid`.
pub fn outbox_bucket(key: &str, sid: &str) -> Option<u64> {
    key.strip_prefix(&outbox_stem(sid))?.get(..10)?.parse().ok()
}

/// Minimum value treated as a Unix-second epoch rather than a legacy bucket index (`now / 120`).
const UNIX_SECONDS_MIN: u64 = 1_000_000_000;
/// One full bucket of boundary slack kept before `since` when pruning Unix-second outbox keys.
const OUTBOX_PRUNE_MARGIN_S: u64 = OUTBOX_BUCKET_S;

fn outbox_bucket_may_match_since(bucket: u64, since_ms: Option<i64>) -> bool {
    let Some(since_ms) = since_ms.filter(|&since| since > 0) else {
        return true;
    };
    if bucket < UNIX_SECONDS_MIN {
        return true;
    }
    let since_s = (since_ms / 1000) as u64;
    if since_s < UNIX_SECONDS_MIN {
        return true;
    }
    bucket.saturating_add(OUTBOX_BUCKET_S + OUTBOX_PRUNE_MARGIN_S) > since_s
}

/// Appends NDJSON rows to the current bucket's outbox key with a generation CAS. A lost CAS
/// re-reads, merges and retries up to `OUTBOX_RETRIES` times; a full key rolls to `_<n>`. When
/// retries, rollovers or the call budget run out, the rows go to a create-only overflow key
/// named after their first event id, so nothing is lost and a short budget costs one call.
/// The bucket is recomputed on every attempt, so a write never lands in a bucket that closed
/// before it started (the flush relies on this; see `flush::closed_bucket`).
pub fn append_outbox(
    runtime: &impl Runtime,
    sid: &str,
    first_id: &str,
    ndjson: &str,
) -> Result<(), String> {
    append_outbox_reserving(runtime, sid, first_id, ndjson, 0)
}

/// Like [`append_outbox`], leaving `reserve` calls for the caller: the batched append runs only
/// while a GET, a CAS, the overflow write and the reserve still fit.
pub fn append_outbox_reserving(
    runtime: &impl Runtime,
    sid: &str,
    first_id: &str,
    ndjson: &str,
    reserve: u32,
) -> Result<(), String> {
    // Counted here: in a request's telemetry mode the remaining count may not move per call.
    let spent = Cell::new(0u32);
    let call = || spent.set(spent.get() + 1);
    let (mut roll, mut losses) = (0u32, 0u32);
    let mut bucket = outbox_bucket_start(runtime.now());
    // A GET and a CAS, leaving one call for the overflow key.
    while ndjson.len() < OUTBOX_VALUE_CAP
        && spent.get() + 2 <= OUTBOX_APPEND_CALLS
        && runtime.admin_remaining_calls() >= 3 + reserve
    {
        let now_bucket = outbox_bucket_start(runtime.now());
        if now_bucket != bucket {
            (bucket, roll) = (now_bucket, 0);
        }
        let suffix = (roll > 0).then(|| roll.to_string());
        let key = outbox_key(sid, bucket, suffix.as_deref());
        call();
        let Ok(current) = runtime.admin_get_raw(&key) else {
            break;
        };
        let existing = current
            .as_ref()
            .map(|record| record.body.as_str())
            .unwrap_or_default();
        if existing.len() + 1 + ndjson.len() > OUTBOX_VALUE_CAP {
            if roll >= OUTBOX_MAX_ROLLS {
                break;
            }
            roll += 1;
            continue;
        }
        let merged = if existing.is_empty() {
            ndjson.to_owned()
        } else {
            format!("{existing}\n{ndjson}")
        };
        let generation = current.as_ref().map(|record| record.generation.as_str());
        call();
        match runtime.admin_cas_raw(&key, generation, &merged) {
            Ok(true) => return Ok(()),
            Ok(false) if losses < OUTBOX_RETRIES => losses += 1,
            _ => break,
        }
    }
    let bucket = outbox_bucket_start(runtime.now());
    let chunks = split_ndjson_chunks(ndjson, OUTBOX_VALUE_CAP);
    for (idx, &chunk) in chunks.iter().enumerate() {
        let suffix = if idx == 0 {
            format!("x{first_id}")
        } else {
            format!("x{first_id}_{idx}")
        };
        let key = outbox_key(sid, bucket, Some(&suffix));
        match runtime.admin_cas_raw(&key, None, chunk) {
            Ok(true) => {}
            Ok(false) => {
                if runtime.admin_remaining_calls() < reserve + (chunks.len() - idx) as u32
                    || runtime
                        .admin_get_raw(&key)?
                        .is_none_or(|existing| existing.body != chunk)
                {
                    return Err("outbox_key_exists".into());
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn split_ndjson_chunks(ndjson: &str, cap: usize) -> Vec<&str> {
    if ndjson.len() <= cap {
        return vec![ndjson];
    }
    let mut chunks = Vec::new();
    let mut start = 0;
    while start < ndjson.len() {
        let remaining = ndjson.len() - start;
        if remaining <= cap {
            chunks.push(&ndjson[start..]);
            break;
        }
        let bytes = ndjson.as_bytes();
        let window = &bytes[start..start + cap];
        let split_at = match window.iter().rposition(|&b| b == b'\n') {
            Some(pos) => start + pos,
            None => match bytes[start + cap..].iter().position(|&b| b == b'\n') {
                Some(pos) => start + cap + pos,
                None => ndjson.len(),
            },
        };
        if split_at > start {
            chunks.push(&ndjson[start..split_at]);
        }
        start = if split_at < ndjson.len() && ndjson.as_bytes()[split_at] == b'\n' {
            split_at + 1
        } else {
            split_at
        };
    }
    chunks
}

/// Appends the request's rows once: one Core Cache replace per touched kind, and one batched
/// KV outbox append for all durable rows.
pub fn flush_request_buffer(runtime: &impl Runtime, buffer: &LogBuffer) -> FlushOutcome {
    flush_request_buffer_reserving(runtime, buffer, 0)
}

/// Like [`flush_request_buffer`], keeping `reserve` backend calls for the caller's own writes.
pub fn flush_request_buffer_reserving(
    runtime: &impl Runtime,
    buffer: &LogBuffer,
    reserve: u32,
) -> FlushOutcome {
    let mut inner = buffer.inner.take();
    let now_s = runtime.now();
    let epoch_min = now_s / 60;
    let mut outcome = FlushOutcome::default();
    let mut dropped = inner.cap_dropped + inner.shield_dropped + inner.extra_dropped;

    if !inner.outbox.is_empty() {
        let id = inner.outbox_first_id.clone().unwrap_or_default();
        let ndjson = inner.outbox.join("\n");
        let error = append_outbox_reserving(runtime, &buffer.sid, &id, &ndjson, reserve).err();
        if error.is_some() {
            let mut kept = buffer.inner.borrow_mut();
            kept.outbox = std::mem::take(&mut inner.outbox);
            kept.outbox_first_id = Some(id);
        }
        outcome.outbox_error = error;
    }

    let shard = shard_of(&buffer.request_id);
    let mut failed_rows = 0u64;
    for kind in [LogKind::ApiTelemetry, LogKind::FosUsage] {
        let Some(lines) = inner.cache.remove(&kind) else {
            continue;
        };
        match append_bucket(runtime, kind, &buffer.sid, epoch_min, shard, &lines) {
            Ok(rejected) => dropped += rejected,
            Err(()) => failed_rows += lines.len() as u64,
        }
    }
    dropped += failed_rows;

    if runtime.on_log_shield() {
        let mut errors = inner
            .cache
            .remove(&LogKind::PlatformErrors)
            .unwrap_or_default();
        let synthetic = |code: &str, message: String| {
            json!({"error_domain": "core_cache", "code": code, "severity": "warn",
                   "caller": "telemetry", "message": message})
        };
        let mut extra = Vec::new();
        if failed_rows > 0 {
            extra.push(synthetic(
                "core_cache_replace_failed",
                format!("{failed_rows} row(s) not written"),
            ));
        }
        if inner.cap_dropped > 0 {
            extra.push(synthetic(
                "log_buffer_full",
                format!("{} row(s) over the per-request cap", inner.cap_dropped),
            ));
        }
        for row in extra {
            let (_, line) = build_line(
                runtime,
                buffer,
                &mut inner,
                LogKind::PlatformErrors,
                row,
                false,
                None,
            );
            errors.push(line);
        }
        if !errors.is_empty() {
            match append_bucket(
                runtime,
                LogKind::PlatformErrors,
                &buffer.sid,
                epoch_min,
                shard,
                &errors,
            ) {
                Ok(rejected) => dropped += rejected,
                Err(()) => dropped += errors.len() as u64,
            }
        }
    }
    outcome.dropped = dropped;
    outcome
}

#[derive(Debug, Default, PartialEq)]
pub struct LivePage {
    pub rows: Vec<Value>,
    pub next_cursor: Option<String>,
    /// Sources were omitted, rather than represented by a continuation, at request limits.
    pub truncated: bool,
    pub truncation_reason: Option<&'static str>,
}

#[derive(Debug, Default, PartialEq)]
pub struct MultiLivePage {
    pub rows_by_kind: BTreeMap<String, Vec<Value>>,
    pub next_cursor: Option<String>,
    /// Sources were omitted, rather than represented by a continuation, at request limits.
    pub truncated: bool,
    pub truncation_reason: Option<&'static str>,
}

/// Backend calls left for the caller when a live read stops fetching sources.
const LIVE_CALL_RESERVE: u32 = 4;
/// Core Cache operations a live read leaves for the request's own telemetry.
const LIVE_CACHE_RESERVE: u32 = 6;
const LIVE_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Explicit opt-in to source-order pagination, not globally timestamp-sorted pagination.
pub const LIVE_SOURCE_CURSOR: &str = "source-v1";
/// Explicit opt-in to Core Cache bucket pagination so Tier::Cache live reads cover every
/// bucket across requests without hitting `CACHE_OP_BUDGET` and truncating.
pub const LIVE_CACHE_CURSOR: &str = "cache-v1";
const MAX_LIVE_CACHE_BUCKETS: usize = 400;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveCacheCursor {
    sid: String,
    kind: String,
    since: Option<i64>,
    /// Unread `(minute, shard)` buckets in ascending order; popped from the end (newest first).
    pending: Vec<(u64, u32)>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    overflow: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    cursor_unavailable: bool,
}

impl LiveCacheCursor {
    fn truncation_reason(&self) -> Option<&'static str> {
        if self.overflow {
            Some("bucket_limit")
        } else if self.cursor_unavailable {
            Some("cursor_unavailable")
        } else {
            None
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveSourceCursor {
    sid: String,
    kind: String,
    since: Option<i64>,
    list: Option<String>,
    done: bool,
    /// Listed outbox keys not yet read, in store order; one list call feeds many reads.
    /// Each is what follows `outbox_stem`: the cursor travels in a URL, which Fastly caps at 8 KiB.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<String>,
    /// Last suffix placed in `pending` when a `LIST_PAGE` scan yielded more than
    /// `LIVE_LIST_PAGE` matching keys, paired with `list` pointing before that scan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    key: Option<String>,
    offset: usize,
    hash: Option<String>,
}

const LIVE_MULTI_SOURCE_CURSOR_PREFIX: &str = "source-multi-v1:";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveMultiSourceCursor {
    sid: String,
    kinds: Vec<String>,
    since: Option<i64>,
    list: Option<String>,
    done: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    key: Option<String>,
    offset: usize,
    hash: Option<String>,
}

struct LiveSourceState {
    list: Option<String>,
    done: bool,
    pending: Vec<String>,
    after: Option<String>,
    key: Option<String>,
    offset: usize,
    hash: Option<String>,
}

impl LiveSourceState {
    fn empty() -> Self {
        Self {
            list: None,
            done: false,
            pending: Vec::new(),
            after: None,
            key: None,
            offset: 0,
            hash: None,
        }
    }

    fn is_valid(&self, sid: &str, stem: &str) -> bool {
        self.key
            .as_ref()
            .is_none_or(|key| outbox_bucket(key, sid).is_some())
            && self
                .after
                .as_ref()
                .is_none_or(|rest| outbox_bucket(&format!("{stem}{rest}"), sid).is_some())
            && !(self.done && self.after.is_some())
            && self.pending.len() <= LIVE_LIST_PAGE as usize
            && self
                .pending
                .iter()
                .all(|rest| outbox_bucket(&format!("{stem}{rest}"), sid).is_some())
            && (self.key.is_some() || (self.offset == 0 && self.hash.is_none()))
            && (self.offset == 0) == self.hash.is_none()
    }
}

pub fn parse_outbox_kinds(raw: &str) -> Result<Vec<LogKind>, &'static str> {
    if raw.is_empty() {
        return Err("Empty kinds parameter.");
    }
    let mut parsed = BTreeSet::new();
    for part in raw.split(',') {
        if part.is_empty() {
            return Err("Invalid kinds parameter.");
        }
        let Some(kind) = LogKind::parse(part) else {
            return Err("Unknown log kind.");
        };
        if kind.tier() != Tier::Outbox {
            return Err("Only outbox log kinds may be combined.");
        }
        parsed.insert(kind);
    }
    Ok(parsed.into_iter().collect())
}

/// Maximum matching outbox suffixes kept in the URL cursor (`pending`).
/// Listings scan up to `LIST_PAGE` (1000) keys per call so pre-`since` keys are skipped without
/// spending extra KV list calls or growing the cursor past Fastly's 8 KiB URL limit.
const LIVE_LIST_PAGE: u32 = 50;
/// Outbox keys fetched per parallel `admin_get_many` round inside `read_live_sources`.
const LIVE_GET_BATCH: u32 = 8;

#[derive(Debug, PartialEq, Eq)]
pub enum LiveReadError {
    SourceChanged,
    Other(String),
}

impl From<&str> for LiveReadError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

impl From<String> for LiveReadError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl std::fmt::Display for LiveReadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SourceChanged => formatter.write_str("live_source_changed"),
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for LiveReadError {}

/// Cheap pre-filter before `serde_json::from_str::<Value>` with zero false negatives for valid
/// JSON objects: lines without the literal kind name or `\u` escape are skipped only when a
/// top-level-shaped unescaped `"kind"` field carries another value. Malformed non-object lines
/// still fall through to `serde_json` so callers fail closed.
fn has_other_kind_field(bytes: &[u8], text: &str) -> bool {
    let needle = "\"kind\"";
    let mut i = 0;
    while let Some(rel) = text[i..].find(needle) {
        let pos = i + rel;
        i = pos + needle.len();
        if pos > 0 && !matches!(bytes[pos - 1], b'{' | b',' | b' ' | b'\t' | b'\r') {
            continue;
        }
        let mut j = i;
        while j < bytes.len() && matches!(bytes[j], b' ' | b'\t' | b'\r') {
            j += 1;
        }
        if bytes.get(j) != Some(&b':') {
            continue;
        }
        j += 1;
        while j < bytes.len() && matches!(bytes[j], b' ' | b'\t' | b'\r') {
            j += 1;
        }
        if bytes.get(j) != Some(&b'"') {
            continue;
        }
        j += 1;
        let start = j;
        let mut escaped = false;
        while j < bytes.len() && bytes[j] != b'"' {
            if bytes[j] == b'\\' {
                escaped = true;
                break;
            }
            j += 1;
        }
        if !escaped && j > start && bytes.get(j) == Some(&b'"') {
            let mut after = j + 1;
            while after < bytes.len() && matches!(bytes[after], b' ' | b'\t' | b'\r') {
                after += 1;
            }
            if matches!(bytes.get(after), Some(b',' | b'}')) {
                return true;
            }
        }
    }
    false
}

fn line_may_match_any_kind(line: &str, kinds: &[LogKind]) -> bool {
    let trimmed = line.trim();
    if !(trimmed.starts_with('{') && trimmed.ends_with('}')) {
        return true;
    }
    if kinds.iter().any(|kind| trimmed.contains(kind.as_str())) || trimmed.contains("\\u") {
        return true;
    }
    !has_other_kind_field(trimmed.as_bytes(), trimmed)
}

fn line_may_match_kind(line: &str, kind: LogKind) -> bool {
    line_may_match_any_kind(line, &[kind])
}

fn fnv1a64_extend(hash: u64, bytes: &[u8]) -> u64 {
    bytes.iter().copied().fold(hash, |h, byte| {
        (h ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn read_live_sources_inner(
    runtime: &impl Runtime,
    sid: &str,
    kinds: &[LogKind],
    since: Option<i64>,
    limit: usize,
    state: &mut LiveSourceState,
    mut on_row: impl FnMut(LogKind, Value),
) -> Result<bool, LiveReadError> {
    let invalid = || LiveReadError::from("invalid_live_source_cursor");
    let stem = outbox_stem(sid);
    let mut emitted_rows = 0;
    let mut bytes_read = 0;
    let mut max_bucket_bytes = OUTBOX_VALUE_CAP;
    let mut scanned_rows = 0;
    let mut calls = 0;
    struct ListWindow {
        before: Option<String>,
        after: Option<String>,
    }
    let mut local_overflow: VecDeque<String> = VecDeque::new();
    let mut current_list: Option<ListWindow> = None;
    let mut finished = false;
    loop {
        while state.key.is_none() {
            let next_rest = if !state.pending.is_empty() {
                state.pending.remove(0)
            } else if let Some(rest) = local_overflow.pop_front() {
                rest
            } else {
                break;
            };
            let candidate = format!("{stem}{next_rest}");
            if outbox_bucket(&candidate, sid)
                .is_some_and(|bucket| outbox_bucket_may_match_since(bucket, since))
            {
                state.key = Some(candidate);
            }
        }
        if state.pending.is_empty() && local_overflow.is_empty() {
            if let Some(window) = current_list.take() {
                state.list = window.after;
                state.done = state.list.is_none();
                state.after = None;
            }
        }
        if state.key.is_none() && state.done {
            finished = true;
            break;
        }
        if emitted_rows >= limit
            || scanned_rows >= MAX_PAGE
            || bytes_read >= LIVE_MAX_BYTES
            || calls >= crate::shell::KV_OP_BUDGET - LIVE_CALL_RESERVE
            || crate::shell::kv_ops_remaining(runtime) <= LIVE_CALL_RESERVE
        {
            if calls == 0 && scanned_rows == 0 {
                return Err("live_source_budget_exhausted".into());
            }
            break;
        }
        if state.key.is_none() {
            // Keep the backend's opaque cursor, not an assumed lexical start-after key.
            let page_before = state.list.clone();
            let page = runtime.kv_list(&stem, state.list.as_deref(), LIST_PAGE)?;
            calls += 1;
            if page.keys.len() > LIST_PAGE as usize
                || (page.next_cursor.is_some() && page.next_cursor == state.list)
            {
                return Err("live_source_list_did_not_advance".into());
            }
            let page_after = page.next_cursor;
            let matched: Vec<String> = page
                .keys
                .iter()
                .filter(|key| {
                    outbox_bucket(key, sid)
                        .is_some_and(|bucket| outbox_bucket_may_match_since(bucket, since))
                })
                .filter_map(|key| key.strip_prefix(&stem))
                .filter(|rest| state.after.as_deref().is_none_or(|after| *rest > after))
                .map(str::to_owned)
                .collect();
            if matched.is_empty() {
                state.list = page_after;
                state.done = state.list.is_none();
                if state.done {
                    state.after = None;
                }
            } else if matched.len() <= LIVE_LIST_PAGE as usize {
                state.pending = matched;
                state.list = page_after;
                state.done = state.list.is_none();
                state.after = None;
                current_list = None;
            } else {
                let mut iter = matched.into_iter();
                state.pending = iter.by_ref().take(LIVE_LIST_PAGE as usize).collect();
                local_overflow.extend(iter);
                current_list = Some(ListWindow {
                    before: page_before,
                    after: page_after,
                });
            }
            continue;
        }
        let calls_left = (crate::shell::KV_OP_BUDGET - LIVE_CALL_RESERVE).saturating_sub(calls);
        let rt_left = crate::shell::kv_ops_remaining(runtime).saturating_sub(LIVE_CALL_RESERVE);
        let rows_left = limit.saturating_sub(emitted_rows).max(1);
        let bytes_left = LIVE_MAX_BYTES.saturating_sub(bytes_read);
        let bytes_batch = bytes_left.div_ceil(max_bucket_bytes).max(1);
        let batch_limit = (calls_left.min(rt_left).min(LIVE_GET_BATCH) as usize)
            .min(rows_left)
            .min(bytes_batch);
        let first_key = state.key.take().ok_or_else(invalid)?;
        let mut batch: Vec<(String, Option<String>)> = Vec::with_capacity(batch_limit);
        batch.push((first_key, None));
        while batch.len() < batch_limit {
            let rest = if !state.pending.is_empty() {
                state.pending.remove(0)
            } else if let Some(rest) = local_overflow.pop_front() {
                rest
            } else {
                break;
            };
            let candidate = format!("{stem}{rest}");
            if outbox_bucket(&candidate, sid)
                .is_some_and(|bucket| outbox_bucket_may_match_since(bucket, since))
            {
                batch.push((candidate, Some(rest)));
            }
        }
        let refs: Vec<&str> = batch.iter().map(|(key, _)| key.as_str()).collect();
        let records = runtime.admin_get_raw_many(&refs);
        calls += batch.len() as u32;
        let mut iter = batch.into_iter().zip(records);
        while let Some(((key, _), record)) = iter.next() {
            let record = record?;
            // A flushed source has moved to the durable log; the live view skips it.
            let Some(record) = record else {
                state.key = None;
                state.offset = 0;
                state.hash = None;
                continue;
            };
            state.key = Some(key);
            let body = record.body.as_str();
            bytes_read += body.len();
            max_bucket_bytes = max_bucket_bytes.max(body.len());
            if state.offset > body.len() || !body.is_char_boundary(state.offset) {
                return Err(LiveReadError::SourceChanged);
            }
            // Sources only grow between pages; resume FNV-1a from the verified prefix hash
            // instead of running software SHA-256 on every continuation page.
            let start_offset = state.offset;
            let prefix_hash =
                fnv1a64_extend(0xcbf2_9ce4_8422_2325_u64, &body.as_bytes()[..start_offset]);
            if let Some(expected) = state.hash.as_ref() {
                if expected != &format!("{prefix_hash:016x}") {
                    return Err(LiveReadError::SourceChanged);
                }
            }
            for line in body[state.offset..].split_inclusive('\n') {
                if emitted_rows >= limit || scanned_rows >= MAX_PAGE {
                    break;
                }
                state.offset += line.len();
                if line.trim().is_empty() {
                    continue;
                }
                if !line_may_match_any_kind(line, kinds) {
                    continue;
                }
                let Value::Object(mut row) =
                    serde_json::from_str::<Value>(line).map_err(|_| "invalid_live_source")?
                else {
                    return Err("invalid_live_source".into());
                };
                // Sources mix every kind; only lines of the asked kinds spend the page, so a
                // cron_runs read is not cut into dozens of pages by unrelated rows. Bytes and
                // calls still bound the work on the rest.
                let row_kind = row.get("kind").and_then(Value::as_str);
                if let Some(matched) = kinds.iter().copied().find(|k| row_kind == Some(k.as_str()))
                {
                    scanned_rows += 1;
                    let timestamp = row
                        .get("timestamp")
                        .and_then(Value::as_i64)
                        .ok_or("invalid_live_source")?;
                    if since.is_none_or(|since| timestamp >= since) {
                        row.remove("kind");
                        on_row(matched, Value::Object(row));
                        emitted_rows += 1;
                    }
                }
            }
            if state.offset == body.len() {
                state.key = None;
                state.offset = 0;
                state.hash = None;
            } else {
                let next_hash =
                    fnv1a64_extend(prefix_hash, &body.as_bytes()[start_offset..state.offset]);
                state.hash = Some(format!("{next_hash:016x}"));
            }
            if emitted_rows >= limit || scanned_rows >= MAX_PAGE || bytes_read >= LIVE_MAX_BYTES {
                let remaining: Vec<String> = iter.filter_map(|((_, rest), _)| rest).collect();
                if !remaining.is_empty() {
                    state.pending.splice(0..0, remaining);
                }
                break;
            }
        }
    }
    if !finished {
        if let Some(window) = current_list.take() {
            while state.pending.len() < LIVE_LIST_PAGE as usize {
                let Some(next) = local_overflow.pop_front() else {
                    break;
                };
                state.pending.push(next);
            }
            if local_overflow.is_empty() {
                state.list = window.after;
                state.done = state.list.is_none();
                state.after = None;
            } else {
                // Keep the opaque cursor before this scan and skip already-queued suffixes.
                state.list = window.before;
                state.done = false;
                state.after = state.pending.last().cloned();
            }
        }
    }
    Ok(finished)
}

fn slim_cron_run_row(row: &mut Value) {
    let Some(map) = row.as_object_mut() else {
        return;
    };
    let is_reconcile = map.get("cron_kind").and_then(Value::as_str) == Some("storage_reconcile");
    let Some(details_val) = map.get_mut("details_json") else {
        return;
    };
    let Some(raw) = details_val.as_str().filter(|s| !s.is_empty() && *s != "{}") else {
        return;
    };
    let Ok(Value::Object(mut details)) = serde_json::from_str::<Value>(raw) else {
        return;
    };
    let mut trimmed = Map::new();
    for key in ["worker_vcpu_ms", "passes", "busy_reason"] {
        if let Some(value) = details.remove(key) {
            trimmed.insert(key.to_owned(), value);
        }
    }
    if is_reconcile {
        if let Some(value) = details.remove("datasets") {
            trimmed.insert("datasets".to_owned(), value);
        }
    }
    *details_val = Value::String(if trimmed.is_empty() {
        "{}".to_owned()
    } else {
        Value::Object(trimmed).to_string()
    });
}

fn read_live_sources(
    runtime: &impl Runtime,
    sid: &str,
    kind: LogKind,
    since: Option<i64>,
    limit: usize,
    cursor: &str,
    slim: bool,
) -> Result<LivePage, LiveReadError> {
    let invalid = || LiveReadError::from("invalid_live_source_cursor");
    if kind.tier() != Tier::Outbox || cursor.len() > 16 * 1024 {
        return Err(invalid());
    }
    let mut state = if cursor == LIVE_SOURCE_CURSOR {
        LiveSourceState::empty()
    } else {
        let payload = cursor.strip_prefix("source-v1:").ok_or_else(invalid)?;
        let payload = crate::auth::decode(payload).map_err(|_| invalid())?;
        let parsed = serde_json::from_slice::<LiveSourceCursor>(&payload).map_err(|_| invalid())?;
        if parsed.sid != sid || parsed.kind != kind.as_str() || parsed.since != since {
            return Err(invalid());
        }
        LiveSourceState {
            list: parsed.list,
            done: parsed.done,
            pending: parsed.pending,
            after: parsed.after,
            key: parsed.key,
            offset: parsed.offset,
            hash: parsed.hash,
        }
    };
    let stem = outbox_stem(sid);
    if !state.is_valid(sid, &stem) {
        return Err(invalid());
    }
    let mut rows = Vec::new();
    let finished = read_live_sources_inner(
        runtime,
        sid,
        &[kind],
        since,
        limit,
        &mut state,
        |_, mut row| {
            if slim && kind == LogKind::CronRuns {
                slim_cron_run_row(&mut row);
            }
            rows.push(row);
        },
    )?;
    if finished {
        return Ok(LivePage {
            rows,
            next_cursor: None,
            truncated: false,
            truncation_reason: None,
        });
    }
    let encoded = LiveSourceCursor {
        sid: sid.into(),
        kind: kind.as_str().into(),
        since,
        list: state.list,
        done: state.done,
        pending: state.pending,
        after: state.after,
        key: state.key,
        offset: state.offset,
        hash: state.hash,
    };
    let payload = serde_json::to_vec(&encoded).map_err(|_| invalid())?;
    Ok(LivePage {
        rows,
        next_cursor: Some(format!(
            "{LIVE_SOURCE_CURSOR}:{}",
            crate::auth::encode(&payload)
        )),
        truncated: false,
        truncation_reason: None,
    })
}

fn read_live_sources_multi(
    runtime: &impl Runtime,
    sid: &str,
    kinds: &[LogKind],
    since: Option<i64>,
    limit: usize,
    cursor: &str,
    slim: bool,
) -> Result<MultiLivePage, LiveReadError> {
    let invalid = || LiveReadError::from("invalid_live_source_cursor");
    if kinds.is_empty()
        || kinds.iter().any(|kind| kind.tier() != Tier::Outbox)
        || cursor.len() > 16 * 1024
    {
        return Err(invalid());
    }
    let canonical: Vec<LogKind> = kinds
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let kind_names: Vec<String> = canonical
        .iter()
        .map(|kind| kind.as_str().to_owned())
        .collect();
    let mut state = if cursor == LIVE_SOURCE_CURSOR {
        LiveSourceState::empty()
    } else {
        let payload = cursor
            .strip_prefix(LIVE_MULTI_SOURCE_CURSOR_PREFIX)
            .ok_or_else(invalid)?;
        let payload = crate::auth::decode(payload).map_err(|_| invalid())?;
        let parsed =
            serde_json::from_slice::<LiveMultiSourceCursor>(&payload).map_err(|_| invalid())?;
        if parsed.sid != sid || parsed.kinds != kind_names || parsed.since != since {
            return Err(invalid());
        }
        LiveSourceState {
            list: parsed.list,
            done: parsed.done,
            pending: parsed.pending,
            after: parsed.after,
            key: parsed.key,
            offset: parsed.offset,
            hash: parsed.hash,
        }
    };
    let stem = outbox_stem(sid);
    if !state.is_valid(sid, &stem) {
        return Err(invalid());
    }
    let mut rows_by_kind: BTreeMap<String, Vec<Value>> = kind_names
        .iter()
        .map(|name| (name.clone(), Vec::new()))
        .collect();
    let active_kinds: Vec<LogKind> = canonical
        .into_iter()
        .filter(|&kind| kind != LogKind::StorageInventory)
        .collect();
    if active_kinds.is_empty() {
        return Ok(MultiLivePage {
            rows_by_kind,
            next_cursor: None,
            truncated: false,
            truncation_reason: None,
        });
    }
    let finished = read_live_sources_inner(
        runtime,
        sid,
        &active_kinds,
        since,
        limit,
        &mut state,
        |kind, mut row| {
            if slim && kind == LogKind::CronRuns {
                slim_cron_run_row(&mut row);
            }
            rows_by_kind
                .entry(kind.as_str().to_owned())
                .or_default()
                .push(row);
        },
    )?;
    if finished {
        return Ok(MultiLivePage {
            rows_by_kind,
            next_cursor: None,
            truncated: false,
            truncation_reason: None,
        });
    }
    let encoded = LiveMultiSourceCursor {
        sid: sid.into(),
        kinds: kind_names,
        since,
        list: state.list,
        done: state.done,
        pending: state.pending,
        after: state.after,
        key: state.key,
        offset: state.offset,
        hash: state.hash,
    };
    let payload = serde_json::to_vec(&encoded).map_err(|_| invalid())?;
    Ok(MultiLivePage {
        rows_by_kind,
        next_cursor: Some(format!(
            "{LIVE_MULTI_SOURCE_CURSOR_PREFIX}{}",
            crate::auth::encode(&payload)
        )),
        truncated: false,
        truncation_reason: None,
    })
}

pub fn page_limit(requested: Option<usize>) -> usize {
    requested.unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE)
}

fn sort_key(row: &Value) -> (i64, String) {
    (
        row["timestamp"].as_i64().unwrap_or(0),
        row["event_id"].as_str().unwrap_or_default().to_string(),
    )
}

fn push_lines(rows: &mut Vec<Value>, text: &str, kind: Option<LogKind>) {
    for line in text.lines() {
        if let Some(kind) = kind {
            if !line_may_match_kind(line, kind) {
                continue;
            }
        }
        let Ok(Value::Object(mut row)) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if let Some(kind) = kind {
            if row.get("kind").and_then(Value::as_str) != Some(kind.as_str()) {
                continue;
            }
        }
        row.remove("kind");
        rows.push(Value::Object(row));
    }
}

fn list_all(runtime: &impl Runtime, prefix: &str) -> Result<Vec<String>, String> {
    let mut keys = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..MAX_LIST_PAGES {
        let page = runtime.kv_list(prefix, cursor.as_deref(), LIST_PAGE)?;
        keys.extend(page.keys);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(keys)
}

pub(crate) fn auth_audit_row(sid: &str, seq: u64, entry: &Value) -> Value {
    json!({
        "timestamp": entry["time"].as_u64().unwrap_or(0) * 1000,
        "event_id": audit_event_id("auth_archive", seq),
        "service_id": sid, "severity": "info", "domain": "auth",
        "actor": entry["actor"], "action": entry["action"], "target": entry["target"],
        "ip": entry["ip"], "outcome": "ok", "source": "auth_archive", "source_seq": seq,
    })
}

/// `index` is absolute: `_audit_outbox_base` plus the position in the stored array.
pub(crate) fn svc_audit_row(sid: &str, index: u64, entry: &Value) -> Value {
    let mut details = json!({"config_version": entry["config_version"]});
    if let Some(events) = entry.get("service_events") {
        details["service_events"] = events.clone();
    }
    json!({
        "timestamp": entry["at"].as_u64().unwrap_or(0) * 1000,
        "event_id": audit_event_id(&format!("svc_outbox:{sid}"), index),
        "service_id": sid, "severity": "info", "domain": "control_plane",
        "actor": entry["actor"], "action": entry["event"], "job_id": entry["job_id"],
        "outcome": "ok", "source": "svc_outbox", "source_seq": index,
        "details_json": details.to_string(),
    })
}

fn audit_rows(
    runtime: &impl Runtime,
    sid: &str,
    cursor: &Value,
    rows: &mut Vec<Value>,
) -> Result<Option<&'static str>, String> {
    let archived_seq = cursor["audit_seq"].as_u64();
    let Some(start_seq) = archived_seq.map_or(Some(0), |archived| archived.checked_add(1)) else {
        return Ok(None);
    };
    let mut prefetched: BTreeMap<String, Record> = BTreeMap::new();
    let mut found_burst = false;
    let mut probe_err = false;
    // `state/projection.rs` writes contiguous 20-digit `audit:<seq>` keys starting at 0 and GC
    // only removes `seq <= archived`, so probing up to 3 contiguous keys avoids a Class A list.
    for offset in 0..3u64 {
        let Some(seq) = start_seq.checked_add(offset) else {
            break;
        };
        if crate::shell::kv_ops_remaining(runtime) <= LIVE_CALL_RESERVE {
            for (key, record) in prefetched.into_iter().rev() {
                if let Some(s) = key
                    .strip_prefix("audit:")
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    rows.push(auth_audit_row(sid, s, &record.value));
                }
            }
            return Ok(Some("kv_budget"));
        }
        let key = format!("audit:{seq:020}");
        match runtime.admin_get(&key) {
            Ok(Some(record)) => {
                prefetched.insert(key, record);
                if offset == 2 {
                    found_burst = true;
                }
            }
            Ok(None) => break,
            Err(_) => {
                probe_err = true;
                break;
            }
        }
    }
    if !found_burst && !probe_err {
        for (key, record) in prefetched.into_iter().rev() {
            if let Some(seq) = key
                .strip_prefix("audit:")
                .and_then(|s| s.parse::<u64>().ok())
            {
                rows.push(auth_audit_row(sid, seq, &record.value));
            }
        }
        return Ok(None);
    }
    if crate::shell::kv_ops_remaining(runtime) <= LIVE_CALL_RESERVE {
        for (key, record) in prefetched.into_iter().rev() {
            if let Some(seq) = key
                .strip_prefix("audit:")
                .and_then(|s| s.parse::<u64>().ok())
            {
                rows.push(auth_audit_row(sid, seq, &record.value));
            }
        }
        return Ok(Some("kv_budget"));
    }
    let mut truncation_reason = None;
    let mut keys = match list_all(runtime, "audit:") {
        Ok(keys) => keys,
        Err(e) if e.contains("budget") => return Ok(Some("kv_budget")),
        Err(e) => return Err(e),
    };
    keys.reverse();
    for key in keys {
        let Some(seq) = key
            .strip_prefix("audit:")
            .and_then(|s| s.parse::<u64>().ok())
        else {
            continue;
        };
        if archived_seq.is_some_and(|archived| seq <= archived) {
            continue;
        }
        let record = match prefetched.remove(&key) {
            Some(record) => record,
            None => {
                if crate::shell::kv_ops_remaining(runtime) <= LIVE_CALL_RESERVE {
                    truncation_reason = Some("kv_budget");
                    break;
                }
                let Some(record) = runtime.admin_get(&key)? else {
                    continue;
                };
                record
            }
        };
        rows.push(auth_audit_row(sid, seq, &record.value));
    }
    Ok(truncation_reason)
}

fn cache_buckets(
    runtime: &impl Runtime,
    sid: &str,
    kind: LogKind,
) -> Result<(BTreeSet<(u64, u32)>, bool), String> {
    let (state, cursor_unavailable) = match runtime.admin_get(&format!("logs:cursor:{sid}")) {
        Ok(record) => (record.map_or(Value::Null, |record| record.value), false),
        Err(err) if err == "admin_state_confirmation_stale" => (Value::Null, true),
        Err(err) => return Err(err),
    };
    let now_min = runtime.now() / 60;
    let closed_end = now_min.saturating_sub(2);
    // Without a cursor, show what the flush's fresh cursor will scan first.
    let scan_min = state["scan_min"]
        .as_u64()
        .unwrap_or(closed_end.saturating_sub(MAX_SCAN_MIN));
    let closed_start = (scan_min + 1).max(closed_end.saturating_sub(MAX_SCAN_MIN - 1));
    let mut buckets = BTreeSet::new();
    for minute in (closed_start..=closed_end).chain(closed_end + 1..=now_min) {
        for shard in 0..LOG_SHARDS {
            buckets.insert((minute, shard));
        }
    }
    for entry in state["pending"]["nonempty"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if entry[0].as_str() == Some(kind.as_str()) {
            if let (Some(minute), Some(shard)) = (entry[1].as_u64(), entry[2].as_u64()) {
                if shard < u64::from(LOG_SHARDS) {
                    buckets.insert((minute, shard as u32));
                }
            }
        }
    }
    Ok((buckets, cursor_unavailable))
}

fn read_live_cache(
    runtime: &impl Runtime,
    sid: &str,
    kind: LogKind,
    since: Option<i64>,
    limit: usize,
    cursor: &str,
) -> Result<LivePage, LiveReadError> {
    let invalid = || LiveReadError::from("invalid_live_cache_cursor");
    if kind.tier() != Tier::Cache || cursor.len() > 16 * 1024 {
        return Err(invalid());
    }
    let mut state = if cursor == LIVE_CACHE_CURSOR {
        if crate::shell::kv_ops_remaining(runtime) <= LIVE_CALL_RESERVE {
            return Err("live_cache_budget_exhausted".into());
        }
        let (buckets, cursor_unavailable) = cache_buckets(runtime, sid, kind)?;
        let overflow = buckets.len() > MAX_LIVE_CACHE_BUCKETS;
        let skip = buckets.len().saturating_sub(MAX_LIVE_CACHE_BUCKETS);
        LiveCacheCursor {
            sid: sid.into(),
            kind: kind.as_str().into(),
            since,
            pending: buckets.into_iter().skip(skip).collect(),
            overflow,
            cursor_unavailable,
        }
    } else {
        let payload = cursor.strip_prefix("cache-v1:").ok_or_else(invalid)?;
        serde_json::from_slice::<LiveCacheCursor>(&hex::decode(payload).map_err(|_| invalid())?)
            .map_err(|_| invalid())?
    };
    if state.sid != sid
        || state.kind != kind.as_str()
        || state.since != since
        || state.pending.len() > MAX_LIVE_CACHE_BUCKETS
        || state.pending.iter().any(|(_, shard)| *shard >= LOG_SHARDS)
    {
        return Err(invalid());
    }
    let mut unique = BTreeSet::new();
    if state.pending.iter().any(|bucket| !unique.insert(*bucket)) {
        return Err(invalid());
    }
    let mut rows: Vec<Value> = Vec::new();
    let mut bytes_read = 0usize;
    let mut lookups = 0u32;
    while !state.pending.is_empty() {
        if rows.len() >= limit
            || bytes_read >= LIVE_MAX_BYTES
            || crate::shell::cache_ops_remaining(runtime) <= LIVE_CACHE_RESERVE
        {
            if lookups == 0 {
                return Err("live_cache_budget_exhausted".into());
            }
            let mut seen = BTreeSet::new();
            rows.retain(|row| {
                since.is_none_or(|since| row["timestamp"].as_i64().unwrap_or(0) >= since)
                    && seen.insert(sort_key(row).1)
            });
            rows.sort_by_key(|row| std::cmp::Reverse(sort_key(row)));
            let payload = serde_json::to_vec(&state).map_err(|_| invalid())?;
            let truncation_reason = state.truncation_reason();
            return Ok(LivePage {
                rows,
                next_cursor: Some(format!("{LIVE_CACHE_CURSOR}:{}", hex::encode(payload))),
                truncated: truncation_reason.is_some(),
                truncation_reason,
            });
        }
        let (minute, shard) = state.pending.pop().ok_or_else(invalid)?;
        let key = bucket_key(kind, sid, minute, shard);
        lookups += 1;
        if let Some((body, _)) = runtime.core_cache_lookup(&key).map_err(|_| "core_cache")? {
            bytes_read += body.len();
            push_lines(&mut rows, &String::from_utf8_lossy(&body), None);
        }
    }
    let mut seen = BTreeSet::new();
    rows.retain(|row| {
        since.is_none_or(|since| row["timestamp"].as_i64().unwrap_or(0) >= since)
            && seen.insert(sort_key(row).1)
    });
    rows.sort_by_key(|row| std::cmp::Reverse(sort_key(row)));
    let truncation_reason = state.truncation_reason();
    Ok(LivePage {
        rows,
        next_cursor: None,
        truncated: truncation_reason.is_some(),
        truncation_reason,
    })
}

/// Unflushed rows, newest first: the pending summary's buckets, the unscanned and open
/// minutes, the durable outbox and (for `admin_audit`) the unarchived user/admin audit keys.
/// Service outbox events are service history and never appear in `admin_audit` reads.
///
/// Outbox consumers needing exhaustive coverage may start with `cursor=source-v1`.
/// Cache consumers needing exhaustive coverage may start with `cursor=cache-v1`.
/// That opt-in returns opaque, query-bound continuations; only a terminal page certifies
/// the traversal finished. Legacy timestamp cursors are unchanged.
fn normalize_since(since: Option<i64>) -> Option<i64> {
    // Row timestamps are milliseconds. A seconds value would admit every row, so take a time
    // after 2001 in seconds (a millisecond time in that range is from 1970-1973) as seconds.
    since.map(|since| {
        if (1_000_000_000..100_000_000_000).contains(&since) {
            since.saturating_mul(1000)
        } else {
            since
        }
    })
}

/// Reads multiple outbox log kinds from shared `logq_<sid>_<bucket>` keys in one list/GET pass.
pub fn read_live_multi(
    runtime: &impl Runtime,
    sid: &str,
    kinds: &[LogKind],
    since: Option<i64>,
    limit: Option<usize>,
    cursor: Option<&str>,
) -> Result<MultiLivePage, LiveReadError> {
    read_live_multi_with_slim(runtime, sid, kinds, since, limit, cursor, false)
}

pub fn read_live_multi_with_slim(
    runtime: &impl Runtime,
    sid: &str,
    kinds: &[LogKind],
    since: Option<i64>,
    limit: Option<usize>,
    cursor: Option<&str>,
    slim: bool,
) -> Result<MultiLivePage, LiveReadError> {
    let since = normalize_since(since);
    let limit = page_limit(limit);
    read_live_sources_multi(
        runtime,
        sid,
        kinds,
        since,
        limit,
        cursor.unwrap_or(LIVE_SOURCE_CURSOR),
        slim,
    )
}

pub fn read_live(
    runtime: &impl Runtime,
    sid: &str,
    kind: LogKind,
    since: Option<i64>,
    limit: Option<usize>,
    cursor: Option<&str>,
) -> Result<LivePage, LiveReadError> {
    read_live_with_slim(runtime, sid, kind, since, limit, cursor, false)
}

pub fn read_live_with_slim(
    runtime: &impl Runtime,
    sid: &str,
    kind: LogKind,
    since: Option<i64>,
    limit: Option<usize>,
    cursor: Option<&str>,
    slim: bool,
) -> Result<LivePage, LiveReadError> {
    if kind == LogKind::StorageInventory {
        return Ok(LivePage::default());
    }
    if matches!(kind, LogKind::FosUsage | LogKind::ApiTelemetry)
        && !effective_dev_telemetry(runtime)
    {
        return Ok(LivePage::default());
    }
    let since = normalize_since(since);
    let limit = page_limit(limit);
    if cursor.is_some_and(|cursor| cursor.starts_with(LIVE_MULTI_SOURCE_CURSOR_PREFIX)) {
        return Err("invalid_live_source_cursor".into());
    }
    if let Some(cursor) = cursor.filter(|cursor| cursor.starts_with(LIVE_SOURCE_CURSOR)) {
        return read_live_sources(runtime, sid, kind, since, limit, cursor, slim);
    }
    if let Some(cursor) = cursor.filter(|cursor| cursor.starts_with(LIVE_CACHE_CURSOR)) {
        return read_live_cache(runtime, sid, kind, since, limit, cursor);
    }
    let mut rows = Vec::new();
    let mut truncated = false;
    let mut truncation_reason = None;
    let mut bytes_read = 0usize;
    match kind.tier() {
        Tier::Cache => {
            let (buckets, cursor_unavailable) = cache_buckets(runtime, sid, kind)?;
            if cursor_unavailable {
                truncated = true;
                truncation_reason = Some("cursor_unavailable");
            }
            for (minute, shard) in buckets.into_iter().rev() {
                if crate::shell::cache_ops_remaining(runtime) <= LIVE_CACHE_RESERVE {
                    truncated = true;
                    truncation_reason = Some("cache_budget");
                    break;
                }
                let key = bucket_key(kind, sid, minute, shard);
                if let Some((body, _)) =
                    runtime.core_cache_lookup(&key).map_err(|_| "core_cache")?
                {
                    bytes_read += body.len();
                    push_lines(&mut rows, &String::from_utf8_lossy(&body), None);
                    if bytes_read > LIVE_MAX_BYTES {
                        truncated = true;
                        truncation_reason = Some("bytes_limit");
                        break;
                    }
                }
            }
        }
        Tier::Outbox => {
            let mut keys = match list_all(runtime, &outbox_stem(sid)) {
                Ok(keys) => keys
                    .into_iter()
                    .filter(|key| {
                        outbox_bucket(key, sid)
                            .is_some_and(|bucket| outbox_bucket_may_match_since(bucket, since))
                    })
                    .collect(),
                Err(e) if e.contains("budget") => {
                    truncated = true;
                    truncation_reason = Some("kv_budget");
                    Vec::new()
                }
                Err(e) => return Err(LiveReadError::Other(e)),
            };
            keys.reverse();
            for key in keys {
                if crate::shell::kv_ops_remaining(runtime) <= LIVE_CALL_RESERVE {
                    truncated = true;
                    truncation_reason = Some("kv_budget");
                    break;
                }
                if bytes_read > LIVE_MAX_BYTES {
                    truncated = true;
                    truncation_reason = Some("bytes_limit");
                    break;
                }
                if let Some(record) = runtime.admin_get_raw(&key)? {
                    bytes_read += record.body.len();
                    push_lines(&mut rows, &record.body, Some(kind));
                }
            }
        }
        Tier::Audit => {
            let state = runtime
                .admin_get(&format!("logs:cursor:{sid}"))?
                .map_or(Value::Null, |record| record.value);
            truncation_reason = audit_rows(runtime, sid, &state, &mut rows)?;
            truncated = truncation_reason.is_some();
        }
    }
    let mut seen = BTreeSet::new();
    rows.retain(|row| {
        since.is_none_or(|since| row["timestamp"].as_i64().unwrap_or(0) >= since)
            && seen.insert(sort_key(row).1)
    });
    rows.sort_by_key(|row| std::cmp::Reverse(sort_key(row)));
    if let Some(after) = cursor.and_then(decode_cursor) {
        rows.retain(|row| sort_key(row) < after);
    }
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = more
        .then(|| rows.last().map(|row| encode_cursor(&sort_key(row))))
        .flatten();
    if slim && kind == LogKind::CronRuns {
        for row in &mut rows {
            slim_cron_run_row(row);
        }
    }
    Ok(LivePage {
        rows,
        next_cursor,
        truncated,
        truncation_reason,
    })
}

fn encode_cursor(key: &(i64, String)) -> String {
    hex::encode(json!([key.0, key.1]).to_string())
}

fn decode_cursor(cursor: &str) -> Option<(i64, String)> {
    let value: Value = serde_json::from_slice(&hex::decode(cursor).ok()?).ok()?;
    Some((value[0].as_i64()?, value[1].as_str()?.to_string()))
}

/// Latest row per `raw_key` by `(state_version, timestamp, event_id)`.
pub fn latest_ingest_state(rows: &[Value]) -> Vec<Value> {
    let mut latest: BTreeMap<String, &Value> = BTreeMap::new();
    let rank = |row: &Value| {
        (
            row["state_version"].as_i64().unwrap_or(0),
            row["timestamp"].as_i64().unwrap_or(0),
            row["event_id"].as_str().unwrap_or_default().to_string(),
        )
    };
    for row in rows {
        let key = row["raw_key"].as_str().unwrap_or_default().to_string();
        match latest.get(&key) {
            Some(current) if rank(current) >= rank(row) => {}
            _ => {
                latest.insert(key, row);
            }
        }
    }
    latest.into_values().cloned().collect()
}

const SENSITIVE_PARAMS: [&str; 5] = ["signature", "credential", "token", "secret", "password"];

fn redact_text(text: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut out = String::with_capacity(text.len());
    let (mut last, mut i) = (0, 0);
    while i < bytes.len() {
        let name = SENSITIVE_PARAMS.iter().find(|name| {
            bytes[i..].starts_with(name.as_bytes())
                && bytes.get(i + name.len()) == Some(&b'=')
                && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
        });
        if let Some(name) = name {
            let start = i + name.len() + 1;
            let end = text[start..]
                .find(|c: char| {
                    matches!(c, '&' | '"' | '\'' | '\\' | ' ' | '\n' | '\t' | ',' | ';')
                })
                .map_or(text.len(), |n| start + n);
            out.push_str(&text[last..start]);
            out.push_str(REDACTED);
            last = end;
            i = end;
        } else {
            i += 1;
        }
    }
    out.push_str(&text[last..]);
    out
}

/// Removes sensitive fields at any depth and masks signed-URL and secret query parameters in
/// strings. Runs before any truncation so a cut can never leave a partial secret behind.
pub fn redact(value: Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .filter(|(key, _)| !compute_common::secrets::is_secret_key(key))
                .map(|(key, value)| (key, redact(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(redact).collect()),
        Value::String(text) => {
            let trimmed = text.trim_start();
            if trimmed.starts_with(['{', '[']) {
                if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
                    return Value::String(redact(parsed).to_string());
                }
            }
            Value::String(redact_text(&text))
        }
        other => other,
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OperationalLogSettings {
    pub dev_telemetry_enabled: bool,
    pub flush_max_rows: u32,
    pub flush_max_age_s: u32,
    pub flush_min_interval_s: u32,
    pub browser_query_telemetry: bool,
    pub compaction_enabled: bool,
    pub retention_days_by_kind: BTreeMap<String, u32>,
    pub retention_fanout: u32,
    pub worker_delete_fallback: bool,
}

impl Default for OperationalLogSettings {
    fn default() -> Self {
        Self {
            dev_telemetry_enabled: true,
            flush_max_rows: 500,
            flush_max_age_s: 3600,
            flush_min_interval_s: 300,
            browser_query_telemetry: true,
            compaction_enabled: true,
            retention_fanout: 8,
            worker_delete_fallback: true,
            retention_days_by_kind: LogKind::ALL
                .into_iter()
                .filter(|kind| *kind != LogKind::FosUsage)
                .map(|kind| (kind.as_str().to_string(), kind.default_retention_days()))
                .collect(),
        }
    }
}

impl OperationalLogSettings {
    pub fn validate(&self) -> Result<(), String> {
        if !(50..=5_000).contains(&self.flush_max_rows) {
            return Err("flush_max_rows must be 50-5000".into());
        }
        if !(300..=21_600).contains(&self.flush_max_age_s) {
            return Err("flush_max_age_s must be 300-21600".into());
        }
        if !(120..=3_600).contains(&self.flush_min_interval_s) {
            return Err("flush_min_interval_s must be 120-3600".into());
        }
        if self.flush_min_interval_s > self.flush_max_age_s {
            return Err("flush_min_interval_s must not exceed flush_max_age_s".into());
        }
        if !(1..=16).contains(&self.retention_fanout) {
            return Err("retention_fanout must be 1-16".into());
        }
        for (kind, days) in &self.retention_days_by_kind {
            match LogKind::parse(kind) {
                Some(LogKind::FosUsage) | None => {
                    return Err(format!("retention is not configurable for {kind}"))
                }
                Some(_) if !(1..=3_650).contains(days) => {
                    return Err(format!("retention for {kind} must be 1-3650 days"))
                }
                Some(_) => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod audit_rows_tests {
    use super::*;
    use crate::setup::SetupStores;
    use crate::shell::KvPage;

    #[derive(Default)]
    struct AuditRt {
        kv: RefCell<BTreeMap<String, Record>>,
        gets: RefCell<Vec<String>>,
        lists: Cell<u32>,
        fail_get_key: Option<String>,
    }

    impl SetupStores for AuditRt {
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

    impl Runtime for AuditRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_000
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
        fn kv_ops(&self) -> u32 {
            self.gets.borrow().len() as u32 + self.lists.get()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.gets.borrow_mut().push(key.into());
            if self.fail_get_key.as_deref() == Some(key) {
                return Err("transient_error".into());
            }
            Ok(self.kv.borrow().get(key).cloned())
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.lists.set(self.lists.get() + 1);
            Ok(KvPage::from_sorted_keys(
                self.kv.borrow().keys().cloned(),
                prefix,
                cursor,
                limit,
            ))
        }
    }

    fn seed_audit(rt: &AuditRt, seq: u64) {
        rt.kv.borrow_mut().insert(
            format!("audit:{seq:020}"),
            Record {
                generation: "1".into(),
                value: json!({
                    "actor": "a",
                    "action": "login",
                    "target": "t",
                    "time": 100,
                    "ip": "1.1.1.1",
                }),
            },
        );
    }

    #[test]
    fn audit_rows_skips_list_when_next_seq_missing() {
        let rt = AuditRt::default();
        seed_audit(&rt, 5);
        let mut rows = Vec::new();
        let reason = audit_rows(&rt, "svc1", &json!({"audit_seq": 5}), &mut rows).unwrap();
        assert_eq!(reason, None);
        assert!(rows.is_empty());
        assert_eq!(rt.lists.get(), 0);
        assert_eq!(*rt.gets.borrow(), vec!["audit:00000000000000000006"]);
    }

    #[test]
    fn audit_rows_skips_list_and_reuses_up_to_two_prefetched_keys() {
        let rt = AuditRt::default();
        seed_audit(&rt, 5);
        seed_audit(&rt, 6);
        seed_audit(&rt, 7);
        let mut rows = Vec::new();
        let reason = audit_rows(&rt, "svc1", &json!({"audit_seq": 5}), &mut rows).unwrap();
        assert_eq!(reason, None);
        let seqs: Vec<u64> = rows
            .iter()
            .map(|r| r["source_seq"].as_u64().unwrap())
            .collect();
        assert_eq!(seqs, vec![7, 6]);
        assert_eq!(rt.lists.get(), 0);
        assert_eq!(
            *rt.gets.borrow(),
            vec![
                "audit:00000000000000000006",
                "audit:00000000000000000007",
                "audit:00000000000000000008",
            ]
        );
    }

    #[test]
    fn audit_rows_falls_back_to_list_on_three_key_burst_and_reuses_prefetched() {
        let rt = AuditRt::default();
        for seq in 5..=9 {
            seed_audit(&rt, seq);
        }
        let mut rows = Vec::new();
        let reason = audit_rows(&rt, "svc1", &json!({"audit_seq": 5}), &mut rows).unwrap();
        assert_eq!(reason, None);
        let seqs: Vec<u64> = rows
            .iter()
            .map(|r| r["source_seq"].as_u64().unwrap())
            .collect();
        assert_eq!(seqs, vec![9, 8, 7, 6]);
        assert_eq!(rt.lists.get(), 1);
        assert_eq!(
            *rt.gets.borrow(),
            vec![
                "audit:00000000000000000006",
                "audit:00000000000000000007",
                "audit:00000000000000000008",
                "audit:00000000000000000009",
            ]
        );
    }

    #[test]
    fn audit_rows_probes_zero_when_cursor_seq_missing() {
        let rt = AuditRt::default();
        let mut rows = Vec::new();
        let reason = audit_rows(&rt, "svc1", &json!({}), &mut rows).unwrap();
        assert_eq!(reason, None);
        assert!(rows.is_empty());
        assert_eq!(rt.lists.get(), 0);
        assert_eq!(*rt.gets.borrow(), vec!["audit:00000000000000000000"]);

        let rt = AuditRt::default();
        for seq in 0..=3 {
            seed_audit(&rt, seq);
        }
        let mut rows = Vec::new();
        let reason = audit_rows(&rt, "svc1", &json!({}), &mut rows).unwrap();
        assert_eq!(reason, None);
        let seqs: Vec<u64> = rows
            .iter()
            .map(|r| r["source_seq"].as_u64().unwrap())
            .collect();
        assert_eq!(seqs, vec![3, 2, 1, 0]);
        assert_eq!(rt.lists.get(), 1);
        assert_eq!(
            *rt.gets.borrow(),
            vec![
                "audit:00000000000000000000",
                "audit:00000000000000000001",
                "audit:00000000000000000002",
                "audit:00000000000000000003",
            ]
        );
    }

    #[test]
    fn audit_rows_falls_back_to_list_on_probe_error() {
        let rt = AuditRt {
            fail_get_key: Some("audit:00000000000000000006".into()),
            ..AuditRt::default()
        };
        seed_audit(&rt, 6);
        let mut rows = Vec::new();
        // Second read of key 6 also fails here, proving probe error fell back to list_all.
        let err = audit_rows(&rt, "svc1", &json!({"audit_seq": 5}), &mut rows).unwrap_err();
        assert_eq!(err, "transient_error");
        assert_eq!(rt.lists.get(), 1);
    }
}

#[cfg(test)]
mod live_source_tests {
    use super::*;
    use crate::setup::SetupStores;
    use crate::shell::KvPage;

    #[derive(Default)]
    struct LiveRt {
        kv: RefCell<BTreeMap<String, Record>>,
        gets: RefCell<Vec<String>>,
        lists: Cell<u32>,
    }

    impl LiveRt {
        fn put_ndjson(&self, key: &str, body: &str) {
            self.kv.borrow_mut().insert(
                key.into(),
                Record {
                    generation: "1".into(),
                    value: json!({ "ndjson": body }),
                },
            );
        }
    }

    impl SetupStores for LiveRt {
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

    impl Runtime for LiveRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_700_001_000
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
        fn kv_ops(&self) -> u32 {
            self.gets.borrow().len() as u32 + self.lists.get()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.gets.borrow_mut().push(key.into());
            Ok(self.kv.borrow().get(key).cloned())
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.lists.set(self.lists.get() + 1);
            Ok(KvPage::from_sorted_keys(
                self.kv.borrow().keys().cloned(),
                prefix,
                cursor,
                limit,
            ))
        }
    }

    fn line(id: &str, timestamp_ms: i64) -> String {
        format!(
            "{}\n",
            json!({"kind": "cron_runs", "timestamp": timestamp_ms, "event_id": id})
        )
    }

    #[test]
    fn outbox_bucket_pruning_keeps_boundary_and_legacy_buckets_and_skips_expired() {
        // 1_700_000_700 is an exact multiple of OUTBOX_BUCKET_S (300).
        let since_s = 1_700_000_750i64;
        let since_ms = since_s * 1000;
        assert!(!outbox_bucket_may_match_since(
            1_700_000_100,
            Some(since_ms)
        ));
        assert!(!outbox_bucket_may_match_since(
            1_700_000_150,
            Some(since_ms)
        ));
        assert!(outbox_bucket_may_match_since(1_700_000_151, Some(since_ms)));
        assert!(outbox_bucket_may_match_since(1_700_000_400, Some(since_ms)));
        assert!(outbox_bucket_may_match_since(1_700_000_700, Some(since_ms)));
        // Exact boundary where since_s sits at the start of bucket 1_700_000_700.
        assert!(!outbox_bucket_may_match_since(
            1_700_000_100,
            Some(1_700_000_700_000)
        ));
        assert!(outbox_bucket_may_match_since(
            1_700_000_400,
            Some(1_700_000_700_000)
        ));
        // Legacy bucket indices (< 1_000_000_000) and unset/non-positive `since` are preserved.
        assert!(outbox_bucket_may_match_since(
            1_700_000_100 / 120,
            Some(since_ms)
        ));
        assert!(outbox_bucket_may_match_since(1, Some(since_ms)));
        assert!(outbox_bucket_may_match_since(1_700_000_100, None));
        assert!(outbox_bucket_may_match_since(1_700_000_100, Some(0)));
        assert!(outbox_bucket_may_match_since(u64::MAX, Some(since_ms)));
    }

    #[test]
    fn read_live_sources_prunes_expired_buckets_without_getting_them() {
        let rt = LiveRt::default();
        let since_s = 1_700_000_750u64;
        let since_ms = (since_s * 1000) as i64;
        let expired = outbox_key("svc1", 1_700_000_100, None);
        let expired_roll = outbox_key("svc1", 1_700_000_100, Some("1"));
        let expired_overflow = outbox_key("svc1", 1_700_000_100, Some("xdeadbeef"));
        let boundary = outbox_key("svc1", 1_700_000_400, None);
        let current = outbox_key("svc1", 1_700_000_700, None);
        let legacy = outbox_key("svc1", since_s / 120, None);
        let unparseable = "logq_svc1_notabucket".to_owned();

        rt.put_ndjson(&expired, &line("exp", since_ms));
        rt.put_ndjson(&expired_roll, &line("exp-roll", since_ms));
        rt.put_ndjson(&expired_overflow, &line("exp-ovf", since_ms));
        rt.put_ndjson(&boundary, &line("bnd", since_ms));
        rt.put_ndjson(
            &current,
            &format!(
                "{}{}",
                line("too-old", since_ms - 1),
                line("cur", since_ms + 5)
            ),
        );
        rt.put_ndjson(&legacy, &line("leg", since_ms + 10));
        rt.put_ndjson(&unparseable, &line("bad", since_ms + 20));

        // Seconds-valued `since` is normalized to milliseconds before pruning.
        let page = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_s as i64),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert!(page.next_cursor.is_none());
        let ids: Vec<&str> = page
            .rows
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["leg", "bnd", "cur"]);
        let gets = rt.gets.borrow().clone();
        assert_eq!(
            gets,
            vec![legacy.clone(), boundary.clone(), current.clone()]
        );

        // Unbounded `since = None` still fetches older Unix-second buckets.
        rt.gets.borrow_mut().clear();
        let all = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            None,
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert!(all.rows.iter().any(|r| r["event_id"] == "exp"));
        assert!(rt.gets.borrow().contains(&expired));
        assert!(!rt.gets.borrow().contains(&unparseable));
    }

    #[test]
    fn read_live_sources_skips_expired_pending_entries_from_existing_cursor() {
        let rt = LiveRt::default();
        let since_ms = 1_700_000_750_000i64;
        let expired = outbox_key("svc1", 1_700_000_100, None);
        let current = outbox_key("svc1", 1_700_000_700, None);
        rt.put_ndjson(&expired, &line("exp", since_ms));
        rt.put_ndjson(&current, &line("cur", since_ms));

        let stem = outbox_stem("svc1");
        let state = LiveSourceCursor {
            sid: "svc1".into(),
            kind: LogKind::CronRuns.as_str().into(),
            since: Some(since_ms),
            list: None,
            done: true,
            pending: vec![
                expired.strip_prefix(&stem).unwrap().into(),
                current.strip_prefix(&stem).unwrap().into(),
            ],
            after: None,
            key: None,
            offset: 0,
            hash: None,
        };
        let cursor = format!(
            "{LIVE_SOURCE_CURSOR}:{}",
            crate::auth::encode(&serde_json::to_vec(&state).unwrap())
        );
        let page = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(10),
            Some(&cursor),
        )
        .unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["event_id"], "cur");
        assert!(page.next_cursor.is_none());
        assert_eq!(*rt.gets.borrow(), vec![current]);
    }

    #[test]
    fn read_live_sources_incremental_hash_pages_and_detects_prefix_rewrite() {
        let rt = LiveRt::default();
        let since_ms = 1_700_000_750_000i64;
        let key = outbox_key("svc1", 1_700_000_700, None);
        let r1 = line("r1", since_ms);
        let r2 = line("r2", since_ms + 1);
        let r3 = line("r3", since_ms + 2);
        let body = format!("{r1}{r2}{r3}");
        rt.put_ndjson(&key, &body);

        let p1 = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(1),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        let c1 = p1.next_cursor.unwrap();
        assert_eq!(p1.rows[0]["event_id"], "r1");

        // Append r4 and page through r2 -> r3 -> r4.
        let r4 = line("r4", since_ms + 3);
        rt.put_ndjson(&key, &format!("{body}{r4}"));
        let p2 = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(1),
            Some(&c1),
        )
        .unwrap();
        let c2 = p2.next_cursor.unwrap();
        assert_eq!(p2.rows[0]["event_id"], "r2");

        let p3 = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(1),
            Some(&c2),
        )
        .unwrap();
        let c3 = p3.next_cursor.unwrap();
        assert_eq!(p3.rows[0]["event_id"], "r3");

        let p4 = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(1),
            Some(&c3),
        )
        .unwrap();
        assert_eq!(p4.rows[0]["event_id"], "r4");
        assert!(p4.next_cursor.is_none());

        // Modifying bytes in the already-verified prefix triggers SourceChanged even with unchanged generation.
        let tampered = format!("{}{r2}{r3}{r4}", line("xx", since_ms));
        rt.put_ndjson(&key, &tampered);
        assert_eq!(
            read_live(
                &rt,
                "svc1",
                LogKind::CronRuns,
                Some(since_ms),
                Some(1),
                Some(&c2),
            )
            .unwrap_err(),
            LiveReadError::SourceChanged
        );
    }

    #[test]
    fn read_live_sources_batches_kv_gets_and_preserves_order_truncation_and_errors() {
        #[derive(Default)]
        struct BatchLiveRt {
            inner: LiveRt,
            batches: RefCell<Vec<Vec<String>>>,
            errors: RefCell<BTreeMap<String, String>>,
            extra_kv_ops: Cell<u32>,
        }
        impl SetupStores for BatchLiveRt {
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
        impl Runtime for BatchLiveRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, b: bool) -> Result<Value, String> {
                self.inner.checks(b)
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
            fn kv_ops(&self) -> u32 {
                self.inner.kv_ops() + self.extra_kv_ops.get()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_many(&self, keys: &[&str]) -> Vec<Result<Option<Record>, String>> {
                self.batches
                    .borrow_mut()
                    .push(keys.iter().map(|k| (*k).to_owned()).collect());
                keys.iter()
                    .map(|key| {
                        self.inner.gets.borrow_mut().push((*key).to_owned());
                        if let Some(err) = self.errors.borrow().get(*key) {
                            return Err(err.clone());
                        }
                        Ok(self.inner.kv.borrow().get(*key).cloned())
                    })
                    .collect()
            }
            fn admin_get_raw_many(
                &self,
                keys: &[&str],
            ) -> Vec<Result<Option<crate::admin::RawRecord>, String>> {
                self.admin_get_many(keys)
                    .into_iter()
                    .map(|res| {
                        res.map(|opt| {
                            opt.and_then(|record| {
                                record.value["ndjson"].as_str().map(|body| {
                                    crate::admin::RawRecord {
                                        generation: record.generation,
                                        body: body.to_owned(),
                                    }
                                })
                            })
                        })
                    })
                    .collect()
            }
            fn kv_list(
                &self,
                prefix: &str,
                cursor: Option<&str>,
                limit: u32,
            ) -> Result<KvPage, String> {
                self.inner.kv_list(prefix, cursor, limit)
            }
        }

        let since_ms = 1_700_000_750_000i64;
        let rt = BatchLiveRt::default();
        let expired = outbox_key("svc1", 1_700_000_100, None);
        rt.inner.put_ndjson(&expired, &line("exp", since_ms));
        let mut expected_keys = Vec::new();
        for i in 0..10 {
            let key = outbox_key("svc1", 1_700_000_700 + i * 300, None);
            rt.inner
                .put_ndjson(&key, &line(&format!("e{i}"), since_ms + i as i64));
            expected_keys.push(key);
        }

        let page = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert!(page.next_cursor.is_none());
        let ids: Vec<&str> = page
            .rows
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect();
        let expected_ids: Vec<String> = (0..10).map(|i| format!("e{i}")).collect();
        assert_eq!(
            ids,
            expected_ids.iter().map(String::as_str).collect::<Vec<_>>()
        );
        assert_eq!(
            *rt.batches.borrow(),
            vec![expected_keys[..8].to_vec(), expected_keys[8..].to_vec()]
        );

        // Mid-batch limit stops before unread keys, keeps them in state.pending, and does not
        // surface an error from an unread key until the follow-up page reaches it.
        let rt_trunc = BatchLiveRt::default();
        let k0 = outbox_key("svc1", 1_700_000_700, None);
        let k1 = outbox_key("svc1", 1_700_001_000, None);
        let k2 = outbox_key("svc1", 1_700_001_300, None);
        let k3 = outbox_key("svc1", 1_700_001_600, None);
        rt_trunc.inner.put_ndjson(
            &k0,
            &format!("{}{}", line("a0", since_ms), line("a1", since_ms + 1)),
        );
        rt_trunc.inner.put_ndjson(&k1, &line("b0", since_ms + 2));
        rt_trunc.inner.put_ndjson(&k2, &line("c0", since_ms + 3));
        rt_trunc.inner.put_ndjson(&k3, &line("d0", since_ms + 4));
        rt_trunc
            .errors
            .borrow_mut()
            .insert(k1.clone(), "boom".into());

        let p1 = read_live(
            &rt_trunc,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(2),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert_eq!(
            p1.rows
                .iter()
                .map(|r| r["event_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["a0", "a1"]
        );
        let c1 = p1.next_cursor.unwrap();
        let err = read_live(
            &rt_trunc,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(2),
            Some(&c1),
        )
        .unwrap_err();
        assert_eq!(err, LiveReadError::Other("boom".into()));

        rt_trunc.errors.borrow_mut().remove(&k1);
        let p2 = read_live(
            &rt_trunc,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(10),
            Some(&c1),
        )
        .unwrap();
        assert!(p2.next_cursor.is_none());
        assert_eq!(
            p2.rows
                .iter()
                .map(|r| r["event_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["b0", "c0", "d0"]
        );

        // Batch size respects KV_OP_BUDGET - LIVE_CALL_RESERVE.
        let rt_budget = BatchLiveRt::default();
        for key in &expected_keys {
            rt_budget.inner.put_ndjson(key, &line("x", since_ms));
        }
        // Leave room for 1 list + 2 gets above LIVE_CALL_RESERVE.
        rt_budget
            .extra_kv_ops
            .set(crate::shell::KV_OP_BUDGET - LIVE_CALL_RESERVE - 3);
        let pb = read_live(
            &rt_budget,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert!(pb.next_cursor.is_some());
        assert_eq!(rt_budget.batches.borrow().len(), 1);
        assert_eq!(rt_budget.batches.borrow()[0].len(), 2);
    }

    #[test]
    fn read_live_sources_caps_batch_size_before_exceeding_live_max_bytes() {
        #[derive(Default)]
        struct BatchLiveRt {
            inner: LiveRt,
            batches: RefCell<Vec<Vec<String>>>,
        }
        impl SetupStores for BatchLiveRt {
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
        impl Runtime for BatchLiveRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, b: bool) -> Result<Value, String> {
                self.inner.checks(b)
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
            fn kv_ops(&self) -> u32 {
                self.inner.kv_ops()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_many(&self, keys: &[&str]) -> Vec<Result<Option<Record>, String>> {
                self.batches
                    .borrow_mut()
                    .push(keys.iter().map(|k| (*k).to_owned()).collect());
                keys.iter()
                    .map(|key| {
                        self.inner.gets.borrow_mut().push((*key).to_owned());
                        Ok(self.inner.kv.borrow().get(*key).cloned())
                    })
                    .collect()
            }
            fn admin_get_raw_many(
                &self,
                keys: &[&str],
            ) -> Vec<Result<Option<crate::admin::RawRecord>, String>> {
                self.admin_get_many(keys)
                    .into_iter()
                    .map(|res| {
                        res.map(|opt| {
                            opt.and_then(|record| {
                                record.value["ndjson"].as_str().map(|body| {
                                    crate::admin::RawRecord {
                                        generation: record.generation,
                                        body: body.to_owned(),
                                    }
                                })
                            })
                        })
                    })
                    .collect()
            }
            fn kv_list(
                &self,
                prefix: &str,
                cursor: Option<&str>,
                limit: u32,
            ) -> Result<KvPage, String> {
                self.inner.kv_list(prefix, cursor, limit)
            }
        }

        let since_ms = 1_700_000_750_000i64;
        let rt = BatchLiveRt::default();
        // 24 buckets of ~500 KiB each: after 2 full rounds of 8 (16 * 500 KiB = 8,000 KiB),
        // only 192 KiB remains below LIVE_MAX_BYTES (8,192 KiB), so round 3 must fetch 1 bucket,
        // not a full LIVE_GET_BATCH of 8.
        let pad_len = 500 * 1024;
        let mut keys = Vec::new();
        for i in 0..24u64 {
            let key = outbox_key("svc1", 1_700_000_700 + i * 300, None);
            let row = json!({
                "kind": "cron_runs",
                "timestamp": since_ms + i as i64,
                "event_id": format!("e{i}"),
                "pad": "x".repeat(pad_len),
            });
            rt.inner.put_ndjson(&key, &format!("{row}\n"));
            keys.push(key);
        }

        let p1 = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        let batch_sizes: Vec<usize> = rt.batches.borrow().iter().map(Vec::len).collect();
        assert_eq!(batch_sizes, vec![8, 8, 1]);
        assert_eq!(p1.rows.len(), 17);
        assert!(p1.next_cursor.is_some());

        let p2 = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            p1.next_cursor.as_deref(),
        )
        .unwrap();
        assert_eq!(p2.rows.len(), 7);
        assert!(p2.next_cursor.is_none());
    }

    #[test]
    fn read_live_sources_handles_whitespace_escapes_and_exact_kind() {
        assert!(!line_may_match_kind(
            r#"{"kind":"ingest_files","timestamp":1,"event_id":"a"}"#,
            LogKind::CronRuns
        ));
        assert!(!line_may_match_kind(
            r#"{"kind" : "storage_inventory", "timestamp": 1}"#,
            LogKind::CronRuns
        ));
        assert!(!line_may_match_kind(
            "{\"kind\"\t:\r\"ingest_files\",\"msg\":\"cron_run\"}",
            LogKind::CronRuns
        ));
        assert!(!line_may_match_kind(
            r#"{"kind":"ingest_files","msg":"a\"b"}"#,
            LogKind::CronRuns
        ));
        assert!(line_may_match_kind(
            r#"{"kind" : "cron_runs", "timestamp": 1}"#,
            LogKind::CronRuns
        ));
        assert!(line_may_match_kind(
            r#"{"\u006bind":"cron_runs","timestamp":1}"#,
            LogKind::CronRuns
        ));
        assert!(line_may_match_kind(
            r#"{"kind":"cron_\u0072uns","timestamp":1}"#,
            LogKind::CronRuns
        ));
        assert!(line_may_match_kind(
            r#"{"kind":"ingest_files","msg":"cron_runs"}"#,
            LogKind::CronRuns
        ));
        assert!(line_may_match_kind("not json", LogKind::CronRuns));
        assert!(line_may_match_kind("[1,2]", LogKind::CronRuns));
        assert!(line_may_match_kind("{bad}", LogKind::CronRuns));

        let rt = LiveRt::default();
        let since_ms = 1_700_000_750_000i64;
        let key = outbox_key("svc1", 1_700_000_700, None);
        let body = [
            format!(
                r#"{{"kind":"ingest_files","timestamp":{since_ms},"event_id":"other-compact"}}"#
            ),
            format!(
                r#"{{"kind" : "storage_inventory", "timestamp": {since_ms}, "event_id": "other-ws"}}"#
            ),
            format!(
                r#"{{"kind":"ingest_files","timestamp":{since_ms},"event_id":"prefix-only","msg":"cron_run"}}"#
            ),
            format!(
                r#"{{"kind":"ingest_files","timestamp":{since_ms},"event_id":"escaped-quote","msg":"a\"b"}}"#
            ),
            format!(
                r#"{{"kind" : "cron_runs", "timestamp": {since_ms}, "event_id": "match-ws"}}"#
            ),
            format!(
                "{{\"kind\"\t:\r\"cron_runs\",\"timestamp\":{},\"event_id\":\"match-tab-cr\"}}",
                since_ms + 1
            ),
            format!(
                "{{\"\\u006bind\":\"cron_runs\",\"timestamp\":{},\"event_id\":\"match-esc-key\"}}",
                since_ms + 2
            ),
            format!(
                "{{\"kind\":\"cron_\\u0072uns\",\"timestamp\":{},\"event_id\":\"match-esc-val\"}}",
                since_ms + 3
            ),
            format!(
                r#"{{"nested":{{"kind":"ingest_files"}},"kind":"cron_runs","timestamp":{},"event_id":"match-nested"}}"#,
                since_ms + 4
            ),
            format!(
                r#"{{"kind":"ingest_files","msg":"cron_runs","timestamp":{},"event_id":"fp-safe"}}"#,
                since_ms + 5
            ),
        ]
        .join("\n");
        rt.put_ndjson(&key, &body);

        let page = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        let ids: Vec<&str> = page
            .rows
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            vec![
                "match-ws",
                "match-tab-cr",
                "match-esc-key",
                "match-esc-val",
                "match-nested",
            ]
        );
        assert!(page.next_cursor.is_none());

        // Malformed lines still fail closed.
        for bad in [
            "not json",
            "{bad}",
            r#"{"kind":"cron_runs","event_id":"no-ts"}"#,
        ] {
            rt.put_ndjson(&key, bad);
            assert!(
                read_live(
                    &rt,
                    "svc1",
                    LogKind::CronRuns,
                    Some(since_ms),
                    Some(50),
                    Some(LIVE_SOURCE_CURSOR),
                )
                .is_err(),
                "expected error for malformed line: {bad}"
            );
        }
    }

    #[test]
    fn read_live_slim_trims_cron_details_only_when_opted_in() {
        let rt = LiveRt::default();
        let since_ms = 1_700_000_750_000i64;
        let key = outbox_key("svc1", 1_700_000_700, None);
        let ingest_details = json!({
            "worker_vcpu_ms": 42,
            "passes": 3,
            "busy_reason": "lease_held",
            "datasets": {"request": {"bytes": 99}},
            "worker_executions_metrics": [{"shard": "0", "vcpu_ms": 42}],
            "execution_metrics": {"calls": 10},
            "stage_execution_metrics": {"parse_ms": 5},
        });
        let reconcile_details = json!({
            "worker_vcpu_ms": 7,
            "passes": 1,
            "datasets": {"request": {"bytes": 1234}},
            "worker_executions_metrics": [{"shard": "1", "vcpu_ms": 7}],
            "execution_metrics": {"calls": 2},
        });
        let metrics_only = json!({
            "worker_executions_metrics": [{"shard": "2", "vcpu_ms": 9}],
            "execution_metrics": {"calls": 4},
        });
        let other_details = json!({
            "worker_executions_metrics": [{"keep": true}],
            "raw_key": "k1",
        });
        let body = [
            json!({
                "kind": "cron_runs",
                "event_id": "ingest",
                "timestamp": since_ms,
                "cron_kind": "request_ingest",
                "outcome": "done",
                "vcpu_ms": 15,
                "details_json": ingest_details.to_string(),
            }),
            json!({
                "kind": "cron_runs",
                "event_id": "reconcile",
                "timestamp": since_ms + 1,
                "cron_kind": "storage_reconcile",
                "outcome": "done",
                "details_json": reconcile_details.to_string(),
            }),
            json!({
                "kind": "cron_runs",
                "event_id": "metrics-only",
                "timestamp": since_ms + 2,
                "cron_kind": "request_ingest",
                "details_json": metrics_only.to_string(),
            }),
            json!({
                "kind": "cron_runs",
                "event_id": "no-details",
                "timestamp": since_ms + 3,
                "cron_kind": "request_ingest",
            }),
            json!({
                "kind": "cron_runs",
                "event_id": "bad-json",
                "timestamp": since_ms + 4,
                "cron_kind": "request_ingest",
                "details_json": "{not-json",
            }),
            json!({
                "kind": "ingest_files",
                "event_id": "file-1",
                "timestamp": since_ms + 5,
                "details_json": other_details.to_string(),
            }),
        ]
        .into_iter()
        .map(|row| row.to_string())
        .collect::<Vec<_>>()
        .join("\n");
        rt.put_ndjson(&key, &body);

        let full = read_live_with_slim(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
            false,
        )
        .unwrap();
        let full_by_id: BTreeMap<&str, &Value> = full
            .rows
            .iter()
            .map(|r| (r["event_id"].as_str().unwrap(), r))
            .collect();
        assert_eq!(
            serde_json::from_str::<Value>(full_by_id["ingest"]["details_json"].as_str().unwrap())
                .unwrap(),
            ingest_details
        );
        assert_eq!(
            serde_json::from_str::<Value>(
                full_by_id["reconcile"]["details_json"].as_str().unwrap()
            )
            .unwrap(),
            reconcile_details
        );

        let assert_slim_cron = |rows: &[Value]| {
            let by_id: BTreeMap<&str, &Value> = rows
                .iter()
                .map(|r| (r["event_id"].as_str().unwrap(), r))
                .collect();
            assert_eq!(by_id["ingest"]["cron_kind"], "request_ingest");
            assert_eq!(by_id["ingest"]["outcome"], "done");
            assert_eq!(by_id["ingest"]["vcpu_ms"], 15);
            assert_eq!(
                serde_json::from_str::<Value>(by_id["ingest"]["details_json"].as_str().unwrap())
                    .unwrap(),
                json!({"worker_vcpu_ms": 42, "passes": 3, "busy_reason": "lease_held"})
            );
            assert_eq!(
                serde_json::from_str::<Value>(by_id["reconcile"]["details_json"].as_str().unwrap())
                    .unwrap(),
                json!({"worker_vcpu_ms": 7, "passes": 1, "datasets": {"request": {"bytes": 1234}}})
            );
            assert_eq!(by_id["metrics-only"]["details_json"], "{}");
            assert!(!by_id["no-details"]
                .as_object()
                .unwrap()
                .contains_key("details_json"));
            assert_eq!(by_id["bad-json"]["details_json"], "{not-json");
        };

        let slim_source = read_live_with_slim(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
            true,
        )
        .unwrap();
        assert_slim_cron(&slim_source.rows);

        let slim_legacy = read_live_with_slim(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(50),
            None,
            true,
        )
        .unwrap();
        assert_slim_cron(&slim_legacy.rows);

        let slim_multi = read_live_multi_with_slim(
            &rt,
            "svc1",
            &[LogKind::CronRuns, LogKind::IngestFiles],
            Some(since_ms),
            Some(50),
            Some(LIVE_SOURCE_CURSOR),
            true,
        )
        .unwrap();
        assert_slim_cron(&slim_multi.rows_by_kind["cron_runs"]);
        assert_eq!(
            serde_json::from_str::<Value>(
                slim_multi.rows_by_kind["ingest_files"][0]["details_json"]
                    .as_str()
                    .unwrap()
            )
            .unwrap(),
            other_details
        );
    }

    #[test]
    fn read_live_sources_skips_pre_since_page_and_caps_pending_cursor() {
        #[derive(Default)]
        struct ListCaptureRt {
            inner: LiveRt,
            list_limits: RefCell<Vec<u32>>,
        }
        impl SetupStores for ListCaptureRt {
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
        impl Runtime for ListCaptureRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, b: bool) -> Result<Value, String> {
                self.inner.checks(b)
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
            fn kv_ops(&self) -> u32 {
                self.inner.kv_ops() + self.list_limits.borrow().len() as u32
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn kv_list(
                &self,
                prefix: &str,
                cursor: Option<&str>,
                limit: u32,
            ) -> Result<KvPage, String> {
                self.list_limits.borrow_mut().push(limit);
                self.inner.kv_list(prefix, cursor, limit)
            }
        }

        let rt = ListCaptureRt::default();
        let since_ms = 1_700_100_000_000i64;
        for i in 0..120u64 {
            let key = outbox_key("svc1", 1_700_000_000 + i * 300, None);
            rt.inner
                .put_ndjson(&key, &line(&format!("old-{i}"), since_ms));
        }
        let matching = 60u64;
        for i in 0..matching {
            let key = outbox_key("svc1", 1_700_100_000 + i * 300, None);
            rt.inner
                .put_ndjson(&key, &line(&format!("new-{i}"), since_ms + i as i64));
        }

        let first = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(1),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert_eq!(*rt.list_limits.borrow(), vec![LIST_PAGE]);
        assert_eq!(first.rows[0]["event_id"], "new-0");
        let next = first.next_cursor.clone().unwrap();
        let decoded: LiveSourceCursor = serde_json::from_slice(
            &crate::auth::decode(next.strip_prefix("source-v1:").unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(decoded.pending.len(), LIVE_LIST_PAGE as usize);
        assert!(decoded.after.is_some());
        assert!(decoded.pending.iter().all(|rest| outbox_bucket(
            &format!("{}{rest}", outbox_stem("svc1")),
            "svc1"
        )
        .is_some_and(|bucket| bucket >= 1_700_100_000)));

        let mut seen = BTreeSet::from(["new-0".to_owned()]);
        let mut cursor = Some(next);
        while let Some(current) = cursor {
            let page = read_live(
                &rt,
                "svc1",
                LogKind::CronRuns,
                Some(since_ms),
                Some(1),
                Some(&current),
            )
            .unwrap();
            for row in page.rows {
                assert!(seen.insert(row["event_id"].as_str().unwrap().to_owned()));
            }
            cursor = page.next_cursor;
        }
        let expected: BTreeSet<String> = (0..matching).map(|i| format!("new-{i}")).collect();
        assert_eq!(seen, expected);
        assert_eq!(*rt.list_limits.borrow(), vec![LIST_PAGE, LIST_PAGE]);
        assert!(rt
            .inner
            .gets
            .borrow()
            .iter()
            .all(|key| outbox_bucket(key, "svc1").unwrap() >= 1_700_100_000));
    }

    #[test]
    fn read_live_sources_loops_past_all_skipped_pages_and_respects_kv_budget() {
        struct PagedSkipRt {
            pages: Vec<(Vec<String>, Option<String>)>,
            lists: std::cell::Cell<usize>,
            match_key: String,
            match_body: String,
        }
        impl SetupStores for PagedSkipRt {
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
        impl Runtime for PagedSkipRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                1_700_100_000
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
            fn kv_ops(&self) -> u32 {
                self.lists.get() as u32
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok((key == self.match_key).then(|| Record {
                    generation: "1".into(),
                    value: json!({ "ndjson": self.match_body }),
                }))
            }
            fn kv_list(&self, _: &str, cursor: Option<&str>, limit: u32) -> Result<KvPage, String> {
                assert_eq!(limit, LIST_PAGE);
                let idx = cursor.map_or(0, |c| c.parse::<usize>().unwrap());
                self.lists.set(self.lists.get() + 1);
                let (keys, next_cursor) = self.pages[idx].clone();
                Ok(KvPage { keys, next_cursor })
            }
        }

        let since_ms = 1_700_200_000_000i64;
        let skip_page = |base: u64| -> Vec<String> {
            (0..60u64)
                .map(|i| outbox_key("svc1", base + i * 300, None))
                .collect()
        };
        let match_key = outbox_key("svc1", 1_700_200_000, None);
        let rt = PagedSkipRt {
            pages: vec![
                (skip_page(1_700_000_000), Some("1".into())),
                (skip_page(1_700_020_000), Some("2".into())),
                (vec![match_key.clone()], None),
            ],
            lists: std::cell::Cell::new(0),
            match_key,
            match_body: line("found", since_ms),
        };
        let page = read_live(
            &rt,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(10),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert_eq!(rt.lists.get(), 3);
        assert!(page.next_cursor.is_none());
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["event_id"], "found");

        let max_lists = (crate::shell::KV_OP_BUDGET - LIVE_CALL_RESERVE) as usize;
        let many_pages: Vec<(Vec<String>, Option<String>)> = (0..(max_lists + 5))
            .map(|i| (skip_page(1_700_000_000), Some((i + 1).to_string())))
            .collect();
        let rt_budget = PagedSkipRt {
            pages: many_pages,
            lists: std::cell::Cell::new(0),
            match_key: outbox_key("svc1", 1_700_200_000, None),
            match_body: String::new(),
        };
        let bounded = read_live(
            &rt_budget,
            "svc1",
            LogKind::CronRuns,
            Some(since_ms),
            Some(10),
            Some(LIVE_SOURCE_CURSOR),
        )
        .unwrap();
        assert_eq!(rt_budget.lists.get(), max_lists);
        assert!(bounded.rows.is_empty());
        let decoded: LiveSourceCursor = serde_json::from_slice(
            &crate::auth::decode(
                bounded
                    .next_cursor
                    .as_deref()
                    .unwrap()
                    .strip_prefix("source-v1:")
                    .unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(decoded.pending.is_empty());
        assert_eq!(
            decoded.list.as_deref(),
            Some(max_lists.to_string().as_str())
        );
    }
}
