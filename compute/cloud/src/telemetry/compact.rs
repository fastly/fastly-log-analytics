//! `log_compact`: merges a closed day's operational window files into `compact=` chunks.
//!
//! `compact={a}-{b}-c{nsrc}-n{rows}-{tags}.parquet` sits in the `day=DD/` folder. `tags` is the
//! sorted 16-hex-digit FNV-1a hash of every source window's file name, so the key itself records
//! the exact source set. Legacy 8-hex-digit tags remain readable. A compact is valid once it
//! exists, skips exactly those windows whether or not they still exist, and never hides a window
//! outside the set. A chunk is committed with one PUT; its source keys are then deleted directly
//! and queued in KV (`logs:compact_delete:{kind}:{day}`) only when deletion fails. Resumability
//! comes from the listing itself: a compact whose listed sources are not all queued is verified
//! and those sources deleted or queued again. Names without `tags` (`…-n{rows}.parquet`) keep the
//! they cover the day's windows whose start is in `[a, b]` and are valid only while all or none of
//! `nsrc` of them are listed.

use super::{schema, LogKind, OperationalLogSettings};
use crate::ingest::{
    retention::delete_keys,
    storage::{Object, Store, CDN_READ_LIMIT},
};
use crate::shell::Runtime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const CHUNK_SOURCES: usize = 24;
/// Matches the single-tick `bereq` cap with `reserve = 5` and `LIST`, keeping keys below `MAX_KEY_BYTES`.
const FOS_USAGE_CHUNK_SOURCES: usize = 24;
const FOS_USAGE_OPEN_DAY_MIN_SOURCES: usize = 6;
const STATE_KEY: &str = "logs:compact_state";
const CHECKED_CACHE_KEY: &str = "fla:compact:checked:v1";
const CHECKED_SURROGATE: &str = "fla-compact-checked";
const CHECKED_CACHE_TTL: std::time::Duration =
    std::time::Duration::from_secs((REVISIT_DAYS + 2) as u64 * DAY_S as u64);
const QUEUE_PREFIX: &str = "logs:compact_delete:";
pub(super) const DAY_S: i64 = 86_400;
pub(super) const CLOSE_GRACE_S: i64 = 2 * 3600;
const LOOKBACK_DAYS: i64 = 30;
/// Compacted days stay under review this long, so a window flushed late is still picked up.
pub(super) const REVISIT_DAYS: i64 = 2;
pub(super) const REVISIT_INTERVAL_S: i64 = 6 * 3600;
const OPEN_DAY_INTERVAL_S: i64 = 60 * 60;
const QUIET_OPEN_DAY_INTERVAL_S: i64 = 6 * 3600;
const OPEN_DAY_WINDOW_AGE_S: u64 = 5 * 60;
/// Day LIST, queue read, two source GETs, PUT and queue insert.
const MIN_CHUNK_CALLS: u32 = 6;
const DRAIN_CALLS: u32 = 3;
/// Compressed source bytes one chunk may read. Decoded rows are `serde_json` values, so this and
/// `MAX_CHUNK_ROWS` keep peak heap well under the 128 MiB Compute limit.
pub const MAX_CHUNK_BYTES: u64 = 1024 * 1024;
pub const MAX_CHUNK_ROWS: u64 = 8_000;
/// Matches `MAX_CHUNK_ROWS`: repetitive ZSTD `fos_usage` rows `<= MAX_CHUNK_BYTES` can still expand
/// to tens of MiB of `serde_json` maps above the observed ~65 MiB baseline.
const FOS_USAGE_MAX_CHUNK_ROWS: u64 = 8_000;
const FOS_USAGE_OPEN_DAY_MIN_BYTES: u64 = 256 * 1024;
const FOS_USAGE_OPEN_DAY_MIN_ROWS: u64 = 2_000;
/// Stop starting work this far into the execution; the Compute limit is 60 s.
pub const WALL_STOP: std::time::Duration = std::time::Duration::from_secs(40);
/// Stop starting another chunk once this much vCPU is spent in the execution.
pub const VCPU_STOP_MS: u64 = 700;
/// Stop starting work once Wasm heap or linear-memory high-water approaches 128 MiB.
pub const HEAP_STOP_MIB: u32 = 72;
pub const LINEAR_MEMORY_STOP_BYTES: u64 = 88 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletedOpsFile {
    pub key: String,
    pub bytes: u64,
    pub created_at: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CompactReport {
    pub chunks: u32,
    pub sources: u64,
    pub rows: u64,
    pub deleted: u64,
    pub failed: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub more_pending: bool,
    /// `wall_time` or `vcpu` when a time limit ended the run early.
    pub stopped: Option<&'static str>,
    pub backend_calls: u32,
    pub errors: Vec<String>,
    /// Committed `ingest_files` `done` day when `logs:compact_state` was read without a CAS conflict.
    pub compacted_through: Option<i64>,
    /// Committed `fos_usage` `done` day when `logs:compact_state` was read without a CAS conflict.
    pub fos_compacted_through: Option<i64>,
    /// Ops objects deleted during this run so the caller can emit `parquet_deleted` logs.
    pub deleted_files: Vec<DeletedOpsFile>,
}

/// Which window files a reader skips (`covered`) or must read (`read`) given a listing.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Coverage {
    pub valid: Vec<String>,
    pub ignored: Vec<String>,
    pub covered: Vec<String>,
    pub read: Vec<String>,
}

#[derive(Clone)]
struct Window {
    key: String,
    start: u64,
    end: u64,
    size: u64,
    rows: u64,
}

struct CompactFile {
    key: String,
    a: u64,
    b: u64,
    nsrc: u64,
    rows: u64,
    size: u64,
    tags: Option<Tags>,
}

enum Tags {
    Legacy32(BTreeSet<u32>),
    Current64(BTreeSet<u64>),
}

impl Tags {
    fn contains(&self, key: &str) -> bool {
        match self {
            Self::Legacy32(tags) => {
                tags.contains(&compute_common::crypto::fnv1a32(file_name(key).bytes()))
            }
            Self::Current64(tags) => {
                tags.contains(&compute_common::crypto::fnv1a64(file_name(key).bytes()))
            }
        }
    }
}

fn parse_tags(text: &str, nsrc: u64) -> Option<Tags> {
    if !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let text_len = u64::try_from(text.len()).ok()?;
    if nsrc.checked_mul(16) == Some(text_len) {
        return (0..text.len())
            .step_by(16)
            .map(|i| u64::from_str_radix(&text[i..i + 16], 16).ok())
            .collect::<Option<BTreeSet<_>>>()
            .map(Tags::Current64);
    }
    if nsrc.checked_mul(8) == Some(text_len) {
        return (0..text.len())
            .step_by(8)
            .map(|i| u32::from_str_radix(&text[i..i + 8], 16).ok())
            .collect::<Option<BTreeSet<_>>>()
            .map(Tags::Legacy32);
    }
    None
}

/// The key of the compact file covering `sources`, inside the `…/day=DD/` folder `day_prefix`.
pub fn compact_key(day_prefix: &str, a: u64, b: u64, sources: &[String], rows: u64) -> String {
    let tags: BTreeSet<u64> = sources
        .iter()
        .map(|key| compute_common::crypto::fnv1a64(file_name(key).bytes()))
        .collect();
    let hex: String = tags.iter().map(|t| format!("{t:016x}")).collect();
    format!(
        "{day_prefix}compact={a}-{b}-c{}-n{rows}-{hex}.parquet",
        sources.len()
    )
}

fn file_name(key: &str) -> &str {
    crate::ingest::file_name(key)
}

fn parse_window(key: &str) -> Option<u64> {
    let rest = file_name(key)
        .strip_prefix("window=")?
        .strip_suffix(".parquet")?;
    rest.split('-').next()?.parse().ok()
}

/// Row count from a window name's `-n{rows}` suffix; 0 when absent.
fn parse_rows(key: &str) -> u64 {
    file_name(key)
        .strip_suffix(".parquet")
        .and_then(|name| name.rsplit_once("-n"))
        .and_then(|(_, rows)| rows.parse().ok())
        .unwrap_or(0)
}

fn parse_compact(key: &str) -> Option<CompactFile> {
    let rest = file_name(key)
        .strip_prefix("compact=")?
        .strip_suffix(".parquet")?;
    let mut parts = rest.split('-');
    let (a, b) = (parts.next()?.parse().ok()?, parts.next()?.parse().ok()?);
    let nsrc = parts.next()?.strip_prefix('c')?.parse().ok()?;
    let rows = parts.next()?.strip_prefix('n')?.parse().ok()?;
    let tags = match parts.next() {
        Some(text) => Some(parse_tags(text, nsrc)?),
        None => None,
    };
    parts.next().is_none().then(|| CompactFile {
        key: key.to_owned(),
        a,
        b,
        nsrc,
        rows,
        size: 0,
        tags,
    })
}

/// The `…/day=DD/` folder a window or compact file belongs to.
fn day_folder(key: &str) -> &str {
    let folder = key.rsplit_once('/').map_or("", |(dir, _)| dir);
    match folder.rsplit_once('/') {
        Some((day, last)) if last.starts_with("hour=") => day,
        _ => folder,
    }
}

/// The `…/hour=HH` folder `key` sits in, if any.
fn hour_folder(key: &str) -> Option<&str> {
    let folder = key.rsplit_once('/')?.0;
    folder
        .rsplit('/')
        .next()
        .filter(|last| last.starts_with("hour="))
        .map(|_| folder)
}

fn is_phase2_day_folder(key: &str) -> bool {
    if hour_folder(key).is_some() {
        return false;
    }
    let folder = day_folder(key);
    folder.starts_with("processed/ops/fos_usage/")
        || folder.contains("/processed/ops/fos_usage/")
        || folder.starts_with("processed/ops/cron_runs/")
        || folder.contains("/processed/ops/cron_runs/")
}

struct Valid {
    file: CompactFile,
    /// Listed windows this compact covers.
    sources: Vec<Window>,
    /// Listed compacts of its hour folder this one was merged from.
    replaced: Vec<String>,
}

struct Analysis {
    valid: Vec<Valid>,
    /// Valid compacts another listed compact of their hour folder was merged from. They still
    /// hide their own windows but are not read.
    superseded: BTreeSet<String>,
    ignored: Vec<String>,
    covered: Vec<Window>,
    uncovered: Vec<Window>,
}

fn analyze(objects: &[Object]) -> Analysis {
    let mut windows: BTreeMap<&str, Vec<Window>> = BTreeMap::new();
    let mut compacts = Vec::new();
    for object in objects {
        if let Some(start) = parse_window(&object.key) {
            windows
                .entry(day_folder(&object.key))
                .or_default()
                .push(Window {
                    key: object.key.clone(),
                    start,
                    end: start,
                    size: object.size,
                    rows: parse_rows(&object.key),
                });
        } else if let Some(mut file) = parse_compact(&object.key) {
            file.size = object.size;
            compacts.push(file);
        }
    }
    let mut analysis = Analysis {
        valid: Vec::new(),
        superseded: BTreeSet::new(),
        ignored: Vec::new(),
        covered: Vec::new(),
        uncovered: Vec::new(),
    };
    let mut taken = BTreeSet::new();
    for file in compacts {
        // A compact filed under an `hour=` folder (request compaction) covers only that hour.
        let own = hour_folder(&file.key);
        let in_folder: Vec<&Window> = windows
            .get(day_folder(&file.key))
            .into_iter()
            .flatten()
            .filter(|w| own.is_none_or(|own| hour_folder(&w.key) == Some(own)))
            .collect();
        let sources: Vec<Window> = match &file.tags {
            Some(tags) => in_folder
                .into_iter()
                .filter(|w| tags.contains(&w.key))
                .cloned()
                .collect(),
            None => {
                let in_range: Vec<Window> = in_folder
                    .into_iter()
                    .filter(|w| (file.a..=file.b).contains(&w.start))
                    .cloned()
                    .collect();
                if in_range.len() as u64 != file.nsrc && !in_range.is_empty() {
                    analysis.ignored.push(file.key);
                    continue;
                }
                in_range
            }
        };
        for window in &sources {
            if taken.insert(window.key.clone()) {
                analysis.covered.push(window.clone());
            }
        }
        analysis.valid.push(Valid {
            file,
            sources,
            replaced: Vec::new(),
        });
    }
    let replaced: Vec<Vec<String>> = analysis
        .valid
        .iter()
        .map(|merged| {
            let Some(tags) = &merged.file.tags else {
                return Vec::new();
            };
            let own_hour = hour_folder(&merged.file.key);
            let is_phase2_day = is_phase2_day_folder(&merged.file.key);
            if own_hour.is_none() && !is_phase2_day {
                return Vec::new();
            }
            let own_day = day_folder(&merged.file.key);
            analysis
                .valid
                .iter()
                .map(|other| &other.file.key)
                .filter(|key| {
                    **key != merged.file.key
                        && tags.contains(key)
                        && match own_hour {
                            Some(hour) => hour_folder(key) == Some(hour),
                            None => is_phase2_day_folder(key) && day_folder(key) == own_day,
                        }
                })
                .cloned()
                .collect()
        })
        .collect();
    for (merged, replaced) in analysis.valid.iter_mut().zip(replaced) {
        analysis.superseded.extend(replaced.iter().cloned());
        merged.replaced = replaced;
    }
    for window in windows.into_values().flatten() {
        if !taken.contains(&window.key) {
            analysis.uncovered.push(window);
        }
    }
    analysis.covered.sort_by(|x, y| x.key.cmp(&y.key));
    analysis.uncovered.sort_by(|x, y| x.key.cmp(&y.key));
    analysis
}

/// Applies the coverage rule to a listing of keys (the same rule readers apply).
pub fn classify(keys: &[String]) -> Coverage {
    let objects: Vec<Object> = keys
        .iter()
        .map(|key| Object {
            key: key.clone(),
            size: 0,
            last_modified: None,
        })
        .collect();
    let analysis = analyze(&objects);
    let (superseded, valid): (Vec<String>, Vec<String>) = analysis
        .valid
        .into_iter()
        .map(|v| v.file.key)
        .partition(|key| analysis.superseded.contains(key));
    let mut covered: Vec<String> = analysis.covered.into_iter().map(|w| w.key).collect();
    covered.extend(superseded);
    covered.sort();
    Coverage {
        valid,
        ignored: analysis.ignored,
        covered,
        read: analysis.uncovered.into_iter().map(|w| w.key).collect(),
    }
}

/// Each valid compact among `objects` (superseded ones included) with the listed windows and
/// compacts it covers, and the listed windows no valid compact covers.
pub fn covering(objects: &[Object]) -> (Vec<(String, Vec<String>)>, Vec<String>) {
    let analysis = analyze(objects);
    let valid = analysis
        .valid
        .into_iter()
        .map(|v| {
            let mut keys: Vec<String> = v.sources.into_iter().map(|w| w.key).collect();
            keys.extend(v.replaced);
            (v.file.key, keys)
        })
        .collect();
    let uncovered = analysis.uncovered.into_iter().map(|w| w.key).collect();
    (valid, uncovered)
}

/// Whether `key`'s file name is among the sources `compact_key`'s tags record.
pub fn names_source(compact_key: &str, key: &str) -> bool {
    parse_compact(compact_key)
        .and_then(|file| file.tags)
        .is_some_and(|tags| tags.contains(key))
}

/// What a `compact=` file name records: the first and last source window start (`a`, `b`, in
/// the dataset's window name units), its source count and its row count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactName {
    pub a: u64,
    pub b: u64,
    pub sources: u64,
    pub rows: u64,
}

pub fn parse_compact_name(key: &str) -> Option<CompactName> {
    parse_compact(key).map(|file| CompactName {
        a: file.a,
        b: file.b,
        sources: file.nsrc,
        rows: file.rows,
    })
}

/// `…/day=DD/compact=`: the listing prefix of the compacts that may cover `key`'s day.
pub fn day_compact_prefix(key: &str) -> String {
    format!("{}/compact=", day_folder(key))
}

/// The `listed` keys a reader returns: valid compacts and the windows no valid compact covers.
/// `context` adds compacts listed elsewhere (a day's compacts from an earlier page); they hide
/// their sources but are not returned themselves.
pub fn visible(listed: &[String], context: &[String]) -> BTreeSet<String> {
    let all: BTreeSet<&String> = listed.iter().chain(context).collect();
    let keys: Vec<String> = all.into_iter().cloned().collect();
    let coverage = classify(&keys);
    let listed: BTreeSet<&String> = listed.iter().collect();
    coverage
        .valid
        .into_iter()
        .chain(coverage.read)
        .filter(|key| listed.contains(key))
        .collect()
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct State {
    /// Last unix day fully compacted, per kind.
    done: BTreeMap<String, i64>,
    /// `{kind}:{day}` ids with a delete queue record.
    pending: BTreeSet<String>,
}

fn load_checked(runtime: &impl Runtime, legacy: Option<&Value>) -> (BTreeMap<String, i64>, bool) {
    let cached = runtime
        .core_cache_lookup(CHECKED_CACHE_KEY)
        .ok()
        .flatten()
        .and_then(|(body, _)| serde_json::from_slice::<BTreeMap<String, i64>>(&body).ok());
    let cache_hit = cached.is_some();
    let mut checked = cached.unwrap_or_default();
    if let Some(legacy_map) = legacy
        .and_then(|v| v.get("checked"))
        .and_then(Value::as_object)
    {
        for (id, value) in legacy_map {
            if let Some(at) = value.as_i64() {
                checked
                    .entry(id.clone())
                    .and_modify(|cur| *cur = (*cur).max(at))
                    .or_insert(at);
            }
        }
    }
    (checked, cache_hit)
}

fn save_checked(runtime: &impl Runtime, checked: &BTreeMap<String, i64>) {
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

fn open_day_min_sources(kind: LogKind) -> usize {
    match kind {
        LogKind::CronTicks => CHUNK_SOURCES,
        LogKind::FosUsage
        | LogKind::ApiTelemetry
        | LogKind::CronRuns
        | LogKind::IngestFiles
        | LogKind::AdminAudit
        | LogKind::PlatformErrors
        | LogKind::StorageInventory => FOS_USAGE_OPEN_DAY_MIN_SOURCES,
    }
}

fn open_day_min_bytes(kind: LogKind) -> u64 {
    match kind {
        LogKind::CronTicks => MAX_CHUNK_BYTES,
        LogKind::FosUsage
        | LogKind::ApiTelemetry
        | LogKind::CronRuns
        | LogKind::IngestFiles
        | LogKind::AdminAudit
        | LogKind::PlatformErrors
        | LogKind::StorageInventory => FOS_USAGE_OPEN_DAY_MIN_BYTES,
    }
}

fn open_day_min_rows(kind: LogKind) -> u64 {
    match kind {
        LogKind::CronTicks => MAX_CHUNK_ROWS,
        LogKind::FosUsage
        | LogKind::ApiTelemetry
        | LogKind::CronRuns
        | LogKind::IngestFiles
        | LogKind::AdminAudit
        | LogKind::PlatformErrors
        | LogKind::StorageInventory => FOS_USAGE_OPEN_DAY_MIN_ROWS,
    }
}

fn chunk_sources(kind: LogKind) -> usize {
    match kind {
        LogKind::FosUsage => FOS_USAGE_CHUNK_SOURCES,
        _ => CHUNK_SOURCES,
    }
}

fn max_chunk_rows(kind: LogKind) -> u64 {
    match kind {
        LogKind::FosUsage => FOS_USAGE_MAX_CHUNK_ROWS,
        _ => MAX_CHUNK_ROWS,
    }
}

fn below_open_day_threshold(kind: LogKind, windows: &[Window], now: i64) -> bool {
    let cutoff = now.max(0) as u64;
    let mut count = 0usize;
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;
    for w in windows {
        let start_s = if w.start < 1_000_000_000 && cutoff >= 1_000_000_000 {
            w.start.saturating_mul(60)
        } else {
            w.start
        };
        if start_s.saturating_add(OPEN_DAY_WINDOW_AGE_S) <= cutoff {
            count += 1;
            total_bytes += w.size;
            total_rows += w.rows;
        }
    }
    count < open_day_min_sources(kind)
        && total_bytes < open_day_min_bytes(kind)
        && total_rows < open_day_min_rows(kind)
}

fn day_label(day: i64) -> String {
    let t = time::OffsetDateTime::from_unix_timestamp(day * DAY_S)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    format!("{:04}-{:02}-{:02}", t.year(), u8::from(t.month()), t.day())
}

/// The last unix day `log_compact` has fully compacted for `kind`.
pub(super) fn compacted_through<R: Runtime>(
    runtime: &R,
    kind: LogKind,
) -> Result<Option<i64>, String> {
    let record = runtime.admin_get(STATE_KEY)?;
    let state: State = record
        .and_then(|r| Deserialize::deserialize(&r.value).ok())
        .unwrap_or_default();
    Ok(state.done.get(kind.as_str()).copied())
}

pub(super) fn day_folder_of(day: i64) -> String {
    let t = time::OffsetDateTime::from_unix_timestamp(day * DAY_S)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    format!(
        "year={:04}/month={:02}/day={:02}/",
        t.year(),
        u8::from(t.month()),
        t.day()
    )
}

enum DayOutcome {
    Done,
    Budget,
    Blocked(String),
}

struct Queue {
    generation: Option<String>,
    keys: Vec<String>,
    sizes: Vec<u64>,
}

fn read_queue(runtime: &impl Runtime, key: &str) -> Result<Queue, String> {
    let record = runtime.admin_get(key)?;
    let value = record.as_ref().map(|r| &r.value);
    let keys: Vec<String> = value
        .and_then(|v| Deserialize::deserialize(&v["keys"]).ok())
        .unwrap_or_default();
    let mut sizes: Vec<u64> = value
        .and_then(|v| Deserialize::deserialize(&v["sizes"]).ok())
        .unwrap_or_default();
    sizes.resize(keys.len(), 0);
    Ok(Queue {
        generation: record.map(|r| r.generation),
        keys,
        sizes,
    })
}

fn enqueue(
    runtime: &impl Runtime,
    key: &str,
    mut queue: Queue,
    sources: &[Window],
) -> Result<(), String> {
    for window in sources {
        if !queue.keys.contains(&window.key) {
            queue.keys.push(window.key.clone());
            queue.sizes.push(window.size);
        }
    }
    let value = json!({"keys": queue.keys, "sizes": queue.sizes, "at": runtime.now()});
    if runtime.admin_cas(key, queue.generation.as_deref(), &value)? {
        Ok(())
    } else {
        Err("compact_queue_conflict".into())
    }
}

/// Up to `cap` uncovered windows in start order whose compressed bytes and declared rows stay
/// within the chunk limits. A window over a limit by itself, or one that cannot be paired within
/// them, is left as a loose window, which readers still read.
fn next_chunk(kind: LogKind, uncovered: &[Window], cap: usize) -> Vec<Window> {
    let max_rows = max_chunk_rows(kind);
    let max_sources = chunk_sources(kind);
    let mut sorted: Vec<Window> = uncovered
        .iter()
        .filter(|w| w.size <= MAX_CHUNK_BYTES && w.rows <= max_rows)
        .cloned()
        .collect();
    sorted.sort_by(|x, y| (x.start, &x.key).cmp(&(y.start, &y.key)));
    for from in 0..sorted.len() {
        let (mut bytes, mut rows) = (0, 0);
        let chunk: Vec<Window> = sorted[from..]
            .iter()
            .take(cap.min(max_sources))
            .take_while(|w| {
                bytes += w.size;
                rows += w.rows;
                bytes <= MAX_CHUNK_BYTES && rows <= max_rows
            })
            .cloned()
            .collect();
        if chunk.len() >= 2 {
            return chunk;
        }
    }
    Vec::new()
}

fn read_batches(
    store: &Store<'_, impl Runtime>,
    cdn_key: &str,
    kind: LogKind,
    key: &str,
) -> Result<(Vec<arrow_array::RecordBatch>, u64), String> {
    let bytes = store
        .get(cdn_key, key, CDN_READ_LIMIT)?
        .ok_or_else(|| format!("compact_source_missing:{key}"))?;
    let size = bytes.len() as u64;
    Ok((schema::read_batches(kind, bytes)?, size))
}

fn merge_order(_kind: LogKind, batches: &[arrow_array::RecordBatch]) -> Vec<(u32, u32)> {
    use arrow_array::{Array, StringArray, TimestampMillisecondArray};
    use std::collections::HashSet;

    let cols: Vec<(Option<&TimestampMillisecondArray>, Option<&StringArray>)> = batches
        .iter()
        .map(|b| {
            let ts = b
                .column_by_name("timestamp")
                .and_then(|a| a.as_any().downcast_ref::<TimestampMillisecondArray>());
            let eid = b
                .column_by_name("event_id")
                .and_then(|a| a.as_any().downcast_ref::<StringArray>());
            (ts, eid)
        })
        .collect();
    fn ts_of<'a>(
        cols: &[(
            Option<&'a TimestampMillisecondArray>,
            Option<&'a StringArray>,
        )],
        bi: u32,
        ri: u32,
    ) -> i64 {
        cols[bi as usize]
            .0
            .filter(|a| a.is_valid(ri as usize))
            .map_or(0, |a| a.value(ri as usize))
    }
    fn eid_of<'a>(
        cols: &[(
            Option<&'a TimestampMillisecondArray>,
            Option<&'a StringArray>,
        )],
        bi: u32,
        ri: u32,
    ) -> &'a str {
        cols[bi as usize]
            .1
            .filter(|a| a.is_valid(ri as usize))
            .map_or("", |a| a.value(ri as usize))
    }

    let total_rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
    let mut entries: Vec<(i64, u32, u32)> = Vec::with_capacity(total_rows);
    for (bi, batch) in batches.iter().enumerate() {
        let bi = u32::try_from(bi).expect("batch index fits u32");
        for ri in 0..batch.num_rows() {
            let ri = u32::try_from(ri).expect("row index fits u32");
            entries.push((ts_of(&cols, bi, ri), bi, ri));
        }
    }
    entries.sort_unstable_by(|&(ta, ba, ra), &(tb, bb, rb)| {
        (ta, eid_of(&cols, ba, ra), ba, ra).cmp(&(tb, eid_of(&cols, bb, rb), bb, rb))
    });

    // Deduplicate on `event_id` alone so cross-timestamp duplicates keep the earliest row.
    let mut seen: HashSet<&str, ahash::RandomState> =
        HashSet::with_capacity_and_hasher(entries.len(), ahash::RandomState::new());
    let mut order = Vec::with_capacity(entries.len());
    for &(_, bi, ri) in &entries {
        if seen.insert(eid_of(&cols, bi, ri)) {
            order.push((bi, ri));
        }
    }
    order
}

#[allow(clippy::too_many_arguments)]
fn delete_or_enqueue<R: Runtime>(
    store: &Store<'_, R>,
    prefix: &str,
    id: &str,
    queue_key: &str,
    cached_queue: &mut Option<Queue>,
    sources: &[Window],
    cached_objects: &mut Option<Vec<Object>>,
    state: &mut State,
    report: &mut CompactReport,
    deferred: &mut BTreeSet<String>,
    room: &dyn Fn(u32) -> bool,
) -> Result<bool, String> {
    let runtime = store.runtime;
    if sources
        .iter()
        .all(|w| is_compactable(store, prefix, &w.key))
    {
        if let Some(usage) = runtime.usage_agg() {
            usage.note_sizes(sources.iter().map(|w| (w.key.as_str(), w.size)));
        }
        let keys: Vec<String> = sources.iter().map(|w| w.key.clone()).collect();
        match store.delete_objects(&keys) {
            Ok(outcome) => {
                report.deleted += outcome.deleted.len() as u64;
                report.failed += outcome.failed.len() as u64;
                let deleted: BTreeSet<&str> = outcome.deleted.iter().map(String::as_str).collect();
                for w in sources {
                    if deleted.contains(w.key.as_str()) {
                        report.deleted_files.push(DeletedOpsFile {
                            key: w.key.clone(),
                            bytes: w.size,
                            created_at: w.start,
                        });
                    }
                }
                if let Some(objects) = cached_objects.as_mut() {
                    objects.retain(|obj| !deleted.contains(obj.key.as_str()));
                }
                if outcome.failed.is_empty() {
                    return Ok(true);
                }
                let failed_set: BTreeSet<&str> =
                    outcome.failed.iter().map(String::as_str).collect();
                let remaining: Vec<Window> = sources
                    .iter()
                    .filter(|w| failed_set.contains(w.key.as_str()))
                    .cloned()
                    .collect();
                report.more_pending = true;
                deferred.insert(id.to_owned());
                if !room(1) {
                    return Ok(false);
                }
                let queue = cached_queue
                    .take()
                    .ok_or_else(|| "compact_queue_missing".to_string())?;
                enqueue(runtime, queue_key, queue, &remaining)?;
                state.pending.insert(id.to_owned());
                return Ok(true);
            }
            Err(_) => {
                report.more_pending = true;
                deferred.insert(id.to_owned());
                if !room(1) {
                    return Ok(false);
                }
            }
        }
    }
    let queue = cached_queue
        .take()
        .ok_or_else(|| "compact_queue_missing".to_string())?;
    enqueue(runtime, queue_key, queue, sources)?;
    state.pending.insert(id.to_owned());
    Ok(true)
}

fn phase2_candidates(
    analysis: &Analysis,
    unverified: &BTreeSet<String>,
    queue_keys: &[String],
    kind: LogKind,
) -> Vec<Window> {
    let max_rows = max_chunk_rows(kind);
    analysis
        .valid
        .iter()
        .filter(|v| {
            v.sources.is_empty()
                && v.replaced.is_empty()
                && !analysis.superseded.contains(&v.file.key)
                && !unverified.contains(&v.file.key)
                && !queue_keys.contains(&v.file.key)
                && v.file.size <= MAX_CHUNK_BYTES
                && v.file.rows <= max_rows
        })
        .map(|v| Window {
            key: v.file.key.clone(),
            start: v.file.a,
            end: v.file.b,
            size: v.file.size,
            rows: v.file.rows,
        })
        .collect()
}

fn chunk_key_len(prefix: &str, chunk: &[Window]) -> usize {
    let a = chunk.iter().map(|w| w.start).min().unwrap_or(0);
    let b = chunk.iter().map(|w| w.end).max().unwrap_or(0);
    let rows: u64 = chunk.iter().map(|w| w.rows).sum();
    let names: Vec<String> = chunk.iter().map(|w| w.key.clone()).collect();
    compact_key(prefix, a, b, &names, rows).len()
}

fn heap_over(runtime: &impl Runtime) -> bool {
    runtime.heap_mib().is_some_and(|m| m >= HEAP_STOP_MIB)
        || runtime
            .linear_memory_high_water_bytes()
            .is_some_and(|b| b >= LINEAR_MEMORY_STOP_BYTES)
}

#[allow(clippy::too_many_arguments)]
fn compact_day<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    kind: LogKind,
    day: i64,
    is_open_day: bool,
    now: i64,
    state: &mut State,
    report: &mut CompactReport,
    deferred: &mut BTreeSet<String>,
    room: &dyn Fn(u32) -> bool,
    stop: &dyn Fn() -> Option<&'static str>,
) -> DayOutcome {
    let runtime = store.runtime;
    let id = format!("{}:{}", kind.as_str(), day_label(day));
    let queue_key = format!("{QUEUE_PREFIX}{id}");
    let prefix = format!(
        "{}processed/ops/{}/{}",
        crate::ingest::scope(store.service),
        kind.as_str(),
        day_folder_of(day)
    );
    let phase2_enabled = !is_open_day && matches!(kind, LogKind::FosUsage | LogKind::CronRuns);
    let mut unverified = BTreeSet::new();
    let mut cached_objects: Option<Vec<crate::ingest::storage::Object>> = None;
    let mut cached_queue: Option<Queue> = None;
    loop {
        if !room(MIN_CHUNK_CALLS) {
            return DayOutcome::Budget;
        }
        let mut step = || -> Result<Option<DayOutcome>, String> {
            let objects = match cached_objects.as_ref() {
                Some(objects) => objects,
                None => {
                    let page = store.list(&prefix, None, None, 1000, None)?;
                    if page.next_token.is_some() {
                        return Ok(Some(DayOutcome::Blocked("compact_day_too_large".into())));
                    }
                    cached_objects.insert(page.objects)
                }
            };
            let analysis = analyze(objects);
            let has_tier1_verify = analysis
                .valid
                .iter()
                .any(|v| !v.sources.is_empty() && !unverified.contains(&v.file.key));
            let has_tier2_verify = phase2_enabled
                && analysis
                    .valid
                    .iter()
                    .any(|v| !v.replaced.is_empty() && !unverified.contains(&v.file.key));
            let has_phase1_work = analysis.uncovered.len() >= 2
                && !(is_open_day && below_open_day_threshold(kind, &analysis.uncovered, now));
            let has_phase2_work = phase2_enabled
                && next_chunk(
                    kind,
                    &phase2_candidates(&analysis, &unverified, &[], kind),
                    chunk_sources(kind),
                )
                .len()
                    >= 2;
            if !has_tier1_verify && !has_tier2_verify && !has_phase1_work && !has_phase2_work {
                return Ok(Some(DayOutcome::Done));
            }
            if cached_queue.is_none() {
                let queue = read_queue(runtime, &queue_key)?;
                if !queue.keys.is_empty() {
                    state.pending.insert(id.clone());
                }
                cached_queue = Some(queue);
            }
            let verify_target = {
                let queue_keys = &cached_queue.as_ref().unwrap().keys;
                let tier1 = analysis
                    .valid
                    .iter()
                    .find(|v| {
                        !v.sources.is_empty()
                            && !unverified.contains(&v.file.key)
                            && !v.sources.iter().all(|w| queue_keys.contains(&w.key))
                    })
                    .map(|v| (v.file.key.clone(), v.file.rows, v.sources.clone()));
                tier1.or_else(|| {
                    if !phase2_enabled {
                        return None;
                    }
                    let has_children: BTreeSet<&str> = analysis
                        .valid
                        .iter()
                        .filter(|v| !v.sources.is_empty() || !v.replaced.is_empty())
                        .map(|v| v.file.key.as_str())
                        .collect();
                    let compact_by_key: BTreeMap<&str, &CompactFile> = analysis
                        .valid
                        .iter()
                        .map(|v| (v.file.key.as_str(), &v.file))
                        .collect();
                    analysis
                        .valid
                        .iter()
                        .find(|v| {
                            !v.replaced.is_empty()
                                && !unverified.contains(&v.file.key)
                                && !v.replaced.iter().all(|k| queue_keys.contains(k))
                                && v.replaced
                                    .iter()
                                    .all(|r| !has_children.contains(r.as_str()))
                        })
                        .map(|v| {
                            let targets = v
                                .replaced
                                .iter()
                                .map(|k| {
                                    let file = compact_by_key[k.as_str()];
                                    Window {
                                        key: file.key.clone(),
                                        start: file.a,
                                        end: file.b,
                                        size: file.size,
                                        rows: file.rows,
                                    }
                                })
                                .collect();
                            (v.file.key.clone(), v.file.rows, targets)
                        })
                })
            };
            if let Some((file_key, file_rows, sources)) = verify_target {
                drop(analysis);
                if !room(2) {
                    return Ok(Some(DayOutcome::Budget));
                }
                let bytes = store
                    .get(cdn_key, &file_key, CDN_READ_LIMIT)?
                    .ok_or_else(|| format!("compact_source_missing:{file_key}"))?;
                if schema::parquet_row_count(kind, bytes)? != file_rows {
                    unverified.insert(file_key.clone());
                    report
                        .errors
                        .push(format!("compact_rows_mismatch:{file_key}"));
                    return Ok(None);
                }
                if !delete_or_enqueue(
                    store,
                    &prefix,
                    &id,
                    &queue_key,
                    &mut cached_queue,
                    &sources,
                    &mut cached_objects,
                    state,
                    report,
                    deferred,
                    room,
                )? {
                    return Ok(Some(DayOutcome::Budget));
                }
                return Ok(None);
            }
            let mut phase1: Vec<Window> = {
                let queue_keys = &cached_queue.as_ref().unwrap().keys;
                analysis
                    .uncovered
                    .iter()
                    .filter(|w| !queue_keys.contains(&w.key))
                    .cloned()
                    .collect()
            };
            if is_open_day {
                let cutoff = now.max(0) as u64;
                phase1.retain(|w| {
                    let start_s = if w.start < 1_000_000_000 && cutoff >= 1_000_000_000 {
                        w.start.saturating_mul(60)
                    } else {
                        w.start
                    };
                    start_s.saturating_add(OPEN_DAY_WINDOW_AGE_S) <= cutoff
                });
                let total_bytes: u64 = phase1.iter().map(|w| w.size).sum();
                let total_rows: u64 = phase1.iter().map(|w| w.rows).sum();
                if phase1.len() < open_day_min_sources(kind)
                    && total_bytes < open_day_min_bytes(kind)
                    && total_rows < open_day_min_rows(kind)
                {
                    phase1.clear();
                }
            }
            let phase2 = if phase2_enabled {
                let queue_keys = &cached_queue.as_ref().unwrap().keys;
                phase2_candidates(&analysis, &unverified, queue_keys, kind)
            } else {
                Vec::new()
            };
            let candidates = if next_chunk(kind, &phase1, chunk_sources(kind)).len() >= 2 {
                phase1
            } else if next_chunk(kind, &phase2, chunk_sources(kind)).len() >= 2 {
                phase2
            } else {
                return Ok(Some(DayOutcome::Done));
            };
            if let Some(reason) = stop() {
                report.stopped = Some(reason);
                return Ok(Some(DayOutcome::Budget));
            }
            let Some(cap) = (2..=candidates.len().min(chunk_sources(kind)))
                .rev()
                .find(|n| room(*n as u32 + 2))
            else {
                return Ok(Some(DayOutcome::Budget));
            };
            let mut chunk = next_chunk(kind, &candidates, cap);
            if chunk.len() < 2 {
                return Ok(Some(DayOutcome::Done));
            }
            while chunk.len() > 2
                && chunk_key_len(&prefix, &chunk) > crate::ingest::api::MAX_KEY_BYTES
            {
                chunk.pop();
            }
            if chunk_key_len(&prefix, &chunk) > crate::ingest::api::MAX_KEY_BYTES {
                return Ok(Some(DayOutcome::Done));
            }
            let mut batches = Vec::new();
            let mut fetched = 0usize;
            let mut stopped_early = false;
            for window in &chunk {
                if let Some(reason @ ("wall_time" | "heap")) = stop() {
                    report.stopped = Some(reason);
                    if fetched >= 2 && room(2) {
                        stopped_early = true;
                        break;
                    }
                    return Ok(Some(DayOutcome::Budget));
                }
                let (decoded, size) = read_batches(store, cdn_key, kind, &window.key)?;
                report.bytes_read += size;
                if heap_over(runtime) {
                    drop(decoded);
                    report.stopped = Some("heap");
                    if fetched >= 2 && room(2) {
                        stopped_early = true;
                        break;
                    }
                    return Ok(Some(DayOutcome::Budget));
                }
                batches.extend(decoded);
                fetched += 1;
            }
            if stopped_early {
                chunk.truncate(fetched);
            }
            let order = merge_order(kind, &batches);
            let merged_rows = order.len() as u64;
            let a = chunk.iter().map(|w| w.start).min().unwrap();
            let b = chunk.iter().map(|w| w.end).max().unwrap();
            let names: Vec<String> = chunk.iter().map(|w| w.key.clone()).collect();
            let key = compact_key(&prefix, a, b, &names, merged_rows);
            if key.len() > crate::ingest::api::MAX_KEY_BYTES {
                return Ok(Some(if stopped_early {
                    DayOutcome::Budget
                } else {
                    DayOutcome::Done
                }));
            }
            if !matches!(
                parse_compact(&key).and_then(|f| f.tags),
                Some(Tags::Current64(tags)) if tags.len() == names.len()
            ) {
                return Ok(Some(DayOutcome::Blocked(format!(
                    "compact_key_invalid:{key}"
                ))));
            }
            let source_set: BTreeSet<&str> = names.iter().map(String::as_str).collect();
            if objects
                .iter()
                .any(|o| !source_set.contains(o.key.as_str()) && names_source(&key, &o.key))
            {
                return Ok(Some(DayOutcome::Blocked(format!(
                    "compact_tag_collision:{key}"
                ))));
            }
            let body = schema::write_merged_batches(kind, &batches, &order)?;
            drop(order);
            drop(batches);
            let written = body.len() as u64;
            store.put(&key, body)?;
            if let Some(objects) = cached_objects.as_mut() {
                objects.push(crate::ingest::storage::Object {
                    key: key.clone(),
                    size: written,
                    last_modified: None,
                });
            }
            report.chunks += 1;
            report.sources += chunk.len() as u64;
            report.rows += merged_rows;
            report.bytes_written += written;
            if !delete_or_enqueue(
                store,
                &prefix,
                &id,
                &queue_key,
                &mut cached_queue,
                &chunk,
                &mut cached_objects,
                state,
                report,
                deferred,
                room,
            )? || stopped_early
            {
                return Ok(Some(DayOutcome::Budget));
            }
            Ok(None)
        };
        match step() {
            Ok(Some(outcome)) => return outcome,
            Ok(None) => {}
            Err(error) => return DayOutcome::Blocked(error),
        }
    }
}

/// `{scope}processed/ops/{kind}/year=…/month=…/day=…/` for a `{kind}:{YYYY-MM-DD}` queue id.
fn owned_prefix<R: Runtime>(store: &Store<'_, R>, id: &str) -> Option<String> {
    let (kind, date) = id.split_once(':')?;
    let kind = LogKind::parse(kind)?;
    let mut parts = date.split('-');
    let (year, month, day) = (parts.next()?, parts.next()?, parts.next()?);
    Some(format!(
        "{}processed/ops/{}/year={year}/month={month}/day={day}/",
        crate::ingest::scope(store.service),
        kind.as_str()
    ))
}

/// Only this service's window and compact files of the queue's own day are ever deleted.
fn is_compactable<R: Runtime>(store: &Store<'_, R>, prefix: &str, key: &str) -> bool {
    crate::ingest::api::valid_processed_key(store.service, key)
        && key.strip_prefix(prefix).is_some_and(|rest| {
            let name = rest.rsplit('/').next().unwrap_or(rest);
            name.starts_with("window=") || name.starts_with("compact=")
        })
}

fn open_day_interval_s(kind: LogKind) -> i64 {
    match kind {
        LogKind::FosUsage | LogKind::ApiTelemetry | LogKind::CronRuns | LogKind::IngestFiles => {
            OPEN_DAY_INTERVAL_S
        }
        _ => QUIET_OPEN_DAY_INTERVAL_S,
    }
}

fn drain<R: Runtime>(
    store: &Store<'_, R>,
    state: &mut State,
    settings: &OperationalLogSettings,
    report: &mut CompactReport,
    deferred: &BTreeSet<String>,
    room: &dyn Fn(u32) -> bool,
) {
    let runtime = store.runtime;
    // Worker fan-out is not charged to the tick budget, so compaction deletes only use the endpoint.
    let settings = OperationalLogSettings {
        worker_delete_fallback: false,
        ..settings.clone()
    };
    for id in state.pending.clone() {
        if deferred.contains(&id) {
            continue;
        }
        if !room(DRAIN_CALLS) {
            report.more_pending = true;
            return;
        }
        let key = format!("{QUEUE_PREFIX}{id}");
        let owned = owned_prefix(store, &id);
        let mut step = || -> Result<(), String> {
            let mut queue = read_queue(runtime, &key)?;
            let sizes = std::mem::take(&mut queue.sizes);
            let (keys, sizes): (Vec<String>, Vec<u64>) = queue
                .keys
                .into_iter()
                .zip(sizes)
                .filter(|(k, _)| {
                    owned
                        .as_deref()
                        .is_some_and(|p| is_compactable(store, p, k))
                })
                .unzip();
            let queue = Queue {
                generation: queue.generation,
                keys,
                sizes,
            };
            if queue.keys.is_empty() {
                runtime.kv_delete(&key)?;
                state.pending.remove(&id);
                return Ok(());
            }
            if let Some(usage) = runtime.usage_agg() {
                usage.note_sizes(
                    queue
                        .keys
                        .iter()
                        .map(String::as_str)
                        .zip(queue.sizes.iter().copied()),
                );
            }
            let outcome = delete_keys(store, &queue.keys, &settings, &mut Vec::new())?;
            report.deleted += outcome.deleted.len() as u64;
            report.failed += outcome.failed.len() as u64;
            let deleted: BTreeSet<&str> = outcome.deleted.iter().map(String::as_str).collect();
            for (k, size) in queue.keys.iter().zip(queue.sizes.iter().copied()) {
                if deleted.contains(k.as_str()) {
                    if let Some(created_at) =
                        parse_compact(k).map(|f| f.a).or_else(|| parse_window(k))
                    {
                        report.deleted_files.push(DeletedOpsFile {
                            key: k.clone(),
                            bytes: size,
                            created_at,
                        });
                    }
                }
            }
            if outcome.failed.is_empty() {
                runtime.kv_delete(&key)?;
                state.pending.remove(&id);
                return Ok(());
            }
            report.more_pending = true;
            let sizes: Vec<u64> = queue
                .keys
                .iter()
                .zip(&queue.sizes)
                .filter(|(k, _)| outcome.failed.contains(k))
                .map(|(_, s)| *s)
                .collect();
            let value = json!({"keys": outcome.failed, "sizes": sizes, "at": runtime.now()});
            runtime.admin_cas(&key, queue.generation.as_deref(), &value)?;
            Ok(())
        };
        if let Err(error) = step() {
            report.errors.push(error);
            report.more_pending = true;
            return;
        }
    }
}

/// Compacts closed days per operational kind, oldest first, then deletes committed sources with
/// whatever budget is left. `reserve` calls stay free for the caller; it must be at least 1,
/// which the final state write uses.
pub fn log_compact<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    settings: &OperationalLogSettings,
    reserve: u32,
) -> Result<CompactReport, String> {
    let mut report = CompactReport::default();
    if !settings.compaction_enabled {
        return Ok(report);
    }
    let runtime = store.runtime;
    let started_with = runtime.admin_remaining_calls();
    let room = |need: u32| runtime.admin_remaining_calls() >= reserve + need;
    // Measured for the whole execution: a maintenance step may follow a Delete Data step.
    let stop = || {
        if runtime.admin_elapsed(store.started) >= WALL_STOP {
            Some("wall_time")
        } else if runtime.vcpu_ms() >= VCPU_STOP_MS {
            Some("vcpu")
        } else if heap_over(runtime) {
            Some("heap")
        } else {
            None
        }
    };
    if !room(1) {
        report.more_pending = true;
        return Ok(report);
    }
    let record = runtime.admin_get(STATE_KEY)?;
    let mut state: State = record
        .as_ref()
        .and_then(|r| Deserialize::deserialize(&r.value).ok())
        .unwrap_or_default();
    let original = state.clone();
    let (mut checked, cache_hit) = load_checked(runtime, record.as_ref().map(|r| &r.value));
    let original_checked = checked.clone();
    let now = runtime.now() as i64;
    let today = now.div_euclid(DAY_S);
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("cron:log_compact");
    }
    let mut budget_hit = false;
    let lookback_for = |kind: LogKind| -> i64 {
        let days = settings
            .retention_days_by_kind
            .get(kind.as_str())
            .copied()
            .unwrap_or_else(|| kind.default_retention_days());
        if days == 0 {
            LOOKBACK_DAYS
        } else {
            i64::from(days).min(LOOKBACK_DAYS)
        }
    };
    let dev_telemetry = super::effective_dev_telemetry(runtime);
    let mut deferred = BTreeSet::new();
    let closed_last = (now - CLOSE_GRACE_S).div_euclid(DAY_S) - 1;
    // Pass 1: closed days (`<= closed_last`) take priority across all kinds before open-day work.
    'closed: for kind in LogKind::ALL {
        if kind == LogKind::CronTicks {
            continue;
        }
        if !dev_telemetry
            && matches!(kind, LogKind::FosUsage | LogKind::ApiTelemetry)
            && state
                .done
                .get(kind.as_str())
                .is_some_and(|done| *done >= closed_last)
        {
            continue;
        }
        let lookback = lookback_for(kind);
        let first = state
            .done
            .get(kind.as_str())
            .map_or(today - lookback, |done| done + 1)
            .max(today - lookback);
        let revisit_from = (today - REVISIT_DAYS).max(today - lookback);
        let new_days = first..=closed_last;
        let revisits = revisit_from..=closed_last.min(first - 1);
        for (day, is_new) in new_days
            .map(|d| (d, true))
            .chain(revisits.map(|d| (d, false)))
        {
            let id = format!("{}:{}", kind.as_str(), day_label(day));
            if !is_new
                && checked
                    .get(&id)
                    .is_some_and(|at| now - at < REVISIT_INTERVAL_S)
            {
                continue;
            }
            match compact_day(
                store,
                cdn_key,
                kind,
                day,
                false,
                now,
                &mut state,
                &mut report,
                &mut deferred,
                &room,
                &stop,
            ) {
                DayOutcome::Done => {
                    checked.insert(id, now);
                    let done = state.done.entry(kind.as_str().to_owned()).or_insert(day);
                    *done = (*done).max(day);
                }
                DayOutcome::Budget => {
                    report.more_pending = true;
                    budget_hit = true;
                    break 'closed;
                }
                DayOutcome::Blocked(error) => {
                    report.errors.push(error);
                    report.more_pending = true;
                    continue 'closed;
                }
            }
        }
    }
    // Pass 2: open days (`> closed_last`) compact per-kind open-day batches without advancing `done`.
    if !budget_hit {
        'open: for kind in LogKind::ALL {
            if kind == LogKind::CronTicks
                || (!dev_telemetry && matches!(kind, LogKind::FosUsage | LogKind::ApiTelemetry))
            {
                continue;
            }
            let interval_s = open_day_interval_s(kind);
            let lookback = lookback_for(kind);
            let open_days = (closed_last + 1).max(today - lookback)..=today;
            for day in open_days {
                let id = format!("{}:{}", kind.as_str(), day_label(day));
                if checked.get(&id).is_some_and(|at| now - at < interval_s) {
                    continue;
                }
                match compact_day(
                    store,
                    cdn_key,
                    kind,
                    day,
                    true,
                    now,
                    &mut state,
                    &mut report,
                    &mut deferred,
                    &room,
                    &stop,
                ) {
                    DayOutcome::Done => {
                        checked.insert(id, now);
                    }
                    DayOutcome::Budget => {
                        report.more_pending = true;
                        break 'open;
                    }
                    DayOutcome::Blocked(error) => {
                        report.errors.push(error);
                        report.more_pending = true;
                        continue 'open;
                    }
                }
            }
        }
    }
    checked.retain(|_, at| now - *at < (REVISIT_DAYS + 2) * DAY_S);
    if checked != original_checked || (!cache_hit && !checked.is_empty()) {
        save_checked(runtime, &checked);
    }
    if report.stopped != Some("wall_time") {
        drain(store, &mut state, settings, &mut report, &deferred, &room);
    }
    let committed = if state != original {
        let value = serde_json::to_value(&state).map_err(|_| "compact_state_encode")?;
        runtime.admin_cas(
            STATE_KEY,
            record.as_ref().map(|r| r.generation.as_str()),
            &value,
        )?
    } else {
        true
    };
    if committed {
        report.compacted_through = state.done.get(LogKind::IngestFiles.as_str()).copied();
        report.fos_compacted_through = state.done.get(LogKind::FosUsage.as_str()).copied();
    }
    report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
    Ok(report)
}

#[cfg(test)]
pub(in crate::telemetry) mod tests {
    use super::*;

    #[test]
    fn merge_orders_by_time_then_event_id_and_keeps_the_first_duplicate() {
        use arrow_array::{Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
        use arrow_schema::{DataType, Field, Schema, TimeUnit};
        use std::sync::Arc;

        let batch_schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("event_id", DataType::Utf8, true),
            Field::new("n", DataType::Int64, false),
        ]));
        let make_batch = |ts: Vec<Option<i64>>, eid: Vec<Option<&str>>, n: Vec<i64>| {
            RecordBatch::try_new(
                batch_schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
                    Arc::new(StringArray::from(eid)),
                    Arc::new(Int64Array::from(n)),
                ],
            )
            .unwrap()
        };
        let batches = vec![
            make_batch(
                vec![Some(2), Some(1), Some(2), None],
                vec![Some("b"), Some("z"), Some("a"), Some("c")],
                vec![0, 1, 2, 3],
            ),
            make_batch(
                vec![Some(2), Some(1), Some(1), Some(3)],
                vec![Some("a"), None, Some(""), Some("z")],
                vec![4, 5, 6, 7],
            ),
            make_batch(
                vec![Some(2), Some(0), Some(0)],
                vec![Some("a"), Some("m"), Some("m")],
                vec![8, 9, 10],
            ),
        ];
        let picked = |batches: &[RecordBatch], order: &[(u32, u32)]| -> Vec<i64> {
            order
                .iter()
                .map(|&(b, r)| {
                    batches[b as usize]
                        .column_by_name("n")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(r as usize)
                })
                .collect()
        };
        let first_two = merge_order(LogKind::ApiTelemetry, &batches[..2]);
        assert_eq!(picked(&batches[..2], &first_two), [3, 5, 1, 2, 0]);

        let all = merge_order(LogKind::ApiTelemetry, &batches);
        assert_eq!(picked(&batches, &all), [3, 9, 5, 1, 2, 0]);

        // Missing or wrong-typed timestamp normalizes to 0 and event_id normalizes to "".
        let wrong_typed = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("timestamp", DataType::Utf8, true),
                Field::new("event_id", DataType::Int64, true),
                Field::new("n", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("999")])),
                Arc::new(Int64Array::from(vec![Some(123)])),
                Arc::new(Int64Array::from(vec![10])),
            ],
        )
        .unwrap();
        let zero_ts = make_batch(vec![Some(0)], vec![Some("d")], vec![20]);
        let missing_cols = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![30]))],
        )
        .unwrap();
        let fallback_batches = vec![wrong_typed, zero_ts, missing_cols];
        let fallback_order = merge_order(LogKind::ApiTelemetry, &fallback_batches);
        assert_eq!(fallback_order, [(0, 0), (1, 0)]);
        assert_eq!(picked(&fallback_batches, &fallback_order), [10, 20]);
    }

    fn window(start: u64, size: u64, rows: u64) -> Window {
        Window {
            key: format!("w{start}"),
            start,
            end: start,
            size,
            rows,
        }
    }

    #[test]
    fn chunks_stop_at_the_byte_and_row_caps() {
        let by_bytes: Vec<Window> = (0..5)
            .map(|i| window(i, MAX_CHUNK_BYTES / 3 + 1, 10))
            .collect();
        assert_eq!(next_chunk(LogKind::ApiTelemetry, &by_bytes, 24).len(), 2);
        let by_rows: Vec<Window> = (0..5)
            .map(|i| window(i, 10, MAX_CHUNK_ROWS / 3 + 1))
            .collect();
        assert_eq!(next_chunk(LogKind::ApiTelemetry, &by_rows, 24).len(), 2);
        let small: Vec<Window> = (0..30).map(|i| window(i, 10, 10)).collect();
        assert_eq!(next_chunk(LogKind::ApiTelemetry, &small, 24).len(), 24);
        assert_eq!(next_chunk(LogKind::ApiTelemetry, &small, 5).len(), 5);
    }

    #[test]
    fn an_oversized_window_is_left_loose_and_the_rest_still_pair_up() {
        let windows = vec![
            window(1, MAX_CHUNK_BYTES + 1, 1),
            window(2, 10, 10),
            window(3, 10, 10),
        ];
        let chunk = next_chunk(LogKind::ApiTelemetry, &windows, 24);
        assert_eq!(
            chunk.iter().map(|w| w.start).collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert!(next_chunk(LogKind::ApiTelemetry, &windows[..2], 24).is_empty());
        let wide = vec![
            window(1, 10, MAX_CHUNK_ROWS),
            window(2, 10, 1),
            window(3, 10, 1),
        ];
        assert_eq!(
            next_chunk(LogKind::ApiTelemetry, &wide, 24)
                .iter()
                .map(|w| w.start)
                .collect::<Vec<_>>(),
            vec![2, 3],
            "a window that cannot be paired is skipped, not retried forever"
        );
    }

    #[test]
    fn fos_usage_thresholds_and_caps_stay_per_kind() {
        let lower_open_day = [
            LogKind::FosUsage,
            LogKind::ApiTelemetry,
            LogKind::CronRuns,
            LogKind::IngestFiles,
            LogKind::AdminAudit,
            LogKind::PlatformErrors,
            LogKind::StorageInventory,
        ];
        for kind in lower_open_day {
            assert_eq!(open_day_min_sources(kind), 6, "{kind:?}");
            assert_eq!(open_day_min_bytes(kind), 256 * 1024, "{kind:?}");
            assert_eq!(open_day_min_rows(kind), 2_000, "{kind:?}");
            assert_eq!(chunk_sources(kind), 24, "{kind:?}");
            assert_eq!(max_chunk_rows(kind), 8_000, "{kind:?}");
        }
        for kind in LogKind::ALL {
            if lower_open_day.contains(&kind) {
                continue;
            }
            assert_eq!(open_day_min_sources(kind), CHUNK_SOURCES, "{kind:?}");
            assert_eq!(open_day_min_bytes(kind), MAX_CHUNK_BYTES, "{kind:?}");
            assert_eq!(open_day_min_rows(kind), MAX_CHUNK_ROWS, "{kind:?}");
            assert_eq!(chunk_sources(kind), CHUNK_SOURCES, "{kind:?}");
            assert_eq!(max_chunk_rows(kind), MAX_CHUNK_ROWS, "{kind:?}");
        }

        let now = 20_000 * DAY_S + 8 * 3600;
        let old_min = (now as u64) / 60 - 40;
        let young_min = (now as u64) / 60 - 4;
        let mut five_old_five_young: Vec<Window> =
            (0..5).map(|i| window(old_min + i, 10, 10)).collect();
        five_old_five_young.extend((0..5).map(|i| window(young_min + i, 10, 10)));
        for kind in lower_open_day {
            assert!(
                below_open_day_threshold(kind, &five_old_five_young, now),
                "{kind:?}"
            );
        }

        let six_old: Vec<Window> = (0..6).map(|i| window(old_min + i, 10, 10)).collect();
        for kind in lower_open_day {
            assert!(!below_open_day_threshold(kind, &six_old, now), "{kind:?}");
        }
        assert!(below_open_day_threshold(LogKind::CronTicks, &six_old, now));
        let twenty_four_old: Vec<Window> = (0..24).map(|i| window(old_min + i, 10, 10)).collect();
        assert!(!below_open_day_threshold(
            LogKind::CronTicks,
            &twenty_four_old,
            now
        ));

        let below_bytes = vec![
            window(old_min, 128 * 1024 - 1, 1),
            window(old_min + 1, 128 * 1024, 1),
        ];
        let at_bytes = vec![
            window(old_min, 128 * 1024, 1),
            window(old_min + 1, 128 * 1024, 1),
        ];
        for kind in lower_open_day {
            assert!(
                below_open_day_threshold(kind, &below_bytes, now),
                "{kind:?}"
            );
            assert!(!below_open_day_threshold(kind, &at_bytes, now), "{kind:?}");
        }
        assert!(below_open_day_threshold(LogKind::CronTicks, &at_bytes, now));

        let below_rows = vec![window(old_min, 10, 999), window(old_min + 1, 10, 1_000)];
        let at_rows = vec![window(old_min, 10, 1_000), window(old_min + 1, 10, 1_000)];
        for kind in lower_open_day {
            assert!(below_open_day_threshold(kind, &below_rows, now), "{kind:?}");
            assert!(!below_open_day_threshold(kind, &at_rows, now), "{kind:?}");
        }
        assert!(below_open_day_threshold(LogKind::CronTicks, &at_rows, now));

        let many: Vec<Window> = (0..55).map(|i| window(i, 10, 10)).collect();
        assert_eq!(next_chunk(LogKind::FosUsage, &many, 55).len(), 24);
        assert_eq!(next_chunk(LogKind::CronRuns, &many, 55).len(), 24);
        assert_eq!(next_chunk(LogKind::ApiTelemetry, &many, 55).len(), 24);

        let fos_bytes: Vec<Window> = (0..5)
            .map(|i| window(i, MAX_CHUNK_BYTES / 3 + 1, 10))
            .collect();
        assert_eq!(next_chunk(LogKind::FosUsage, &fos_bytes, 24).len(), 2);

        let pair_4k = vec![window(1, 10, 4_000), window(2, 10, 4_000)];
        assert_eq!(next_chunk(LogKind::FosUsage, &pair_4k, 24).len(), 2);
        let pair_4001 = vec![window(1, 10, 4_001), window(2, 10, 4_000)];
        assert!(next_chunk(LogKind::FosUsage, &pair_4001, 24).is_empty());

        let pair_8k = vec![window(1, 10, 8_000), window(2, 10, 8_000)];
        assert!(next_chunk(LogKind::FosUsage, &pair_8k, 24).is_empty());
        assert!(next_chunk(LogKind::CronRuns, &pair_8k, 24).is_empty());
        assert!(next_chunk(LogKind::ApiTelemetry, &pair_8k, 24).is_empty());

        let three_6k: Vec<Window> = (0..3).map(|i| window(i, 10, 6_000)).collect();
        assert!(next_chunk(LogKind::FosUsage, &three_6k, 24).is_empty());
        assert!(next_chunk(LogKind::CronRuns, &three_6k, 24).is_empty());

        let fos_over_row = vec![window(1, 10, 8_001), window(2, 10, 10), window(3, 10, 10)];
        assert_eq!(
            next_chunk(LogKind::FosUsage, &fos_over_row, 24)
                .iter()
                .map(|w| w.start)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );

        let non_fos_over_row = vec![window(1, 10, 4_001), window(2, 10, 4_001)];
        assert!(next_chunk(LogKind::CronRuns, &non_fos_over_row, 24).is_empty());
        assert!(next_chunk(LogKind::ApiTelemetry, &non_fos_over_row, 24).is_empty());
    }

    #[test]
    fn an_hour_folder_compact_covers_only_windows_of_its_own_hour() {
        let day = "r/year=2027/month=01/day=15/";
        let w8 = format!("{day}hour=08/window=100-160-x-n1.parquet");
        let w9 = format!("{day}hour=09/window=3700-3760-x-n1.parquet");
        let own = compact_key(
            &format!("{day}hour=08/"),
            100,
            160,
            std::slice::from_ref(&w8),
            1,
        );
        // A tag that matches a window of another hour (as a hash collision would) hides nothing.
        let stray = compact_key(
            &format!("{day}hour=08/"),
            3700,
            3760,
            std::slice::from_ref(&w9),
            1,
        );
        let coverage = classify(&[own.clone(), stray.clone(), w8.clone(), w9.clone()]);
        assert_eq!(coverage.covered, vec![w8]);
        assert_eq!(coverage.read, vec![w9]);
    }

    #[test]
    fn an_hour_folder_compact_of_compacts_hides_them_and_they_still_hide_their_windows() {
        let hour = "r/year=2027/month=01/day=15/hour=08/";
        let window = |start: u64| format!("{hour}window={start}-{}-x-n1.parquet", start + 60);
        let (w1, w2, w3) = (window(100), window(160), window(220));
        let first = compact_key(hour, 100, 220, &[w1.clone(), w2.clone()], 2);
        let second = compact_key(hour, 220, 280, std::slice::from_ref(&w3), 1);
        let merged = compact_key(hour, 100, 280, &[first.clone(), second.clone()], 3);
        let all = [&w1, &w2, &w3, &first, &second, &merged].map(|key| key.to_owned());
        assert_eq!(visible(&all, &[]), BTreeSet::from([merged.clone()]));
        // Merged from an earlier page, it still hides the compacts it replaced.
        assert_eq!(
            visible(&[w1.clone(), first.clone()], std::slice::from_ref(&merged)),
            BTreeSet::new()
        );
        let objects: Vec<Object> = all
            .iter()
            .map(|key| Object {
                key: key.clone(),
                size: 0,
                last_modified: None,
            })
            .collect();
        let (valid, uncovered) = covering(&objects);
        assert!(uncovered.is_empty());
        let covers = |key: &String| {
            let mut keys = valid.iter().find(|(c, _)| c == key).unwrap().1.clone();
            keys.sort();
            keys
        };
        assert_eq!(covers(&first), vec![w1.clone(), w2.clone()]);
        assert_eq!(covers(&second), vec![w3.clone()]);
        let mut replaced = vec![first.clone(), second.clone()];
        replaced.sort();
        assert_eq!(covers(&merged), replaced);
        // Day-folder (operational) compacts keep the old rule: compacts never hide compacts.
        let day = "r/year=2027/month=01/day=15/";
        let d1 = compact_key(day, 100, 100, std::slice::from_ref(&w1), 1);
        let d2 = compact_key(day, 100, 100, std::slice::from_ref(&d1), 1);
        assert_eq!(
            visible(&[d1.clone(), d2.clone()], &[]),
            BTreeSet::from([d1, d2])
        );
    }

    #[test]
    fn names_source_matches_a_compacts_tags() {
        let hour = "r/year=2027/month=01/day=15/hour=08/";
        let w1 = format!("{hour}window=100-160-x-n1.parquet");
        let w2 = format!("{hour}window=160-220-x-n1.parquet");
        let key = compact_key(hour, 100, 160, std::slice::from_ref(&w1), 1);
        assert!(names_source(&key, &w1));
        assert!(!names_source(&key, &w2));
        assert!(!names_source(&w1, &w1));
    }

    #[test]
    fn a_32_bit_tag_collision_does_not_cover_the_wrong_window() {
        let hour = "r/year=2027/month=01/day=15/hour=08/";
        let first = format!("{hour}window=38709-38769-x-n1.parquet");
        let collision = format!("{hour}window=79429-79489-x-n1.parquet");
        assert_eq!(
            compute_common::crypto::fnv1a32(file_name(&first).bytes()),
            compute_common::crypto::fnv1a32(file_name(&collision).bytes())
        );
        assert_ne!(
            compute_common::crypto::fnv1a64(file_name(&first).bytes()),
            compute_common::crypto::fnv1a64(file_name(&collision).bytes())
        );

        let compact = compact_key(hour, 38709, 38769, std::slice::from_ref(&first), 1);
        let coverage = classify(&[compact, first.clone(), collision.clone()]);

        assert_eq!(coverage.read, vec![collision]);
    }

    #[test]
    fn new_compacts_write_sixteen_hex_digit_tags() {
        let hour = "r/year=2027/month=01/day=15/hour=08/";
        let window = format!("{hour}window=100-160-x-n1.parquet");
        let key = compact_key(hour, 100, 160, std::slice::from_ref(&window), 1);
        let tags = file_name(&key)
            .strip_suffix(".parquet")
            .unwrap()
            .rsplit('-')
            .next()
            .unwrap();

        assert_eq!(tags.len(), 16);
    }

    #[test]
    fn legacy_eight_hex_digit_tags_remain_readable() {
        let hour = "r/year=2027/month=01/day=15/hour=08/";
        let window = format!("{hour}window=100-160-x-n1.parquet");
        let legacy = compute_common::crypto::fnv1a32(file_name(&window).bytes());
        let compact = format!("{hour}compact=100-160-c1-n1-{legacy:08x}.parquet");

        assert!(names_source(&compact, &window));
    }

    #[test]
    fn overflowing_source_count_is_not_a_valid_tagged_compact() {
        let key = format!(
            "compact=100-160-c1152921504606846977-n1-{}.parquet",
            "0".repeat(16)
        );

        assert_eq!(parse_compact_name(&key), None);
    }

    pub(in crate::telemetry) mod open_day_tests {
        use super::*;
        use crate::{
            admin::{FosRequest, FosResponse, Record, Service},
            setup::SetupStores,
            shell::{CoreCacheEntry, CoreCacheError, KvPage, Runtime},
        };
        use std::{
            cell::{Cell, RefCell},
            collections::BTreeMap,
            time::Instant,
        };

        pub(in crate::telemetry) struct OpenDayRt {
            pub(in crate::telemetry) now: Cell<u64>,
            pub(in crate::telemetry) remaining: Cell<u32>,
            heap_mib: Cell<Option<u32>>,
            linear_memory_high_water_bytes: Cell<Option<u64>>,
            pub(in crate::telemetry) kv: RefCell<BTreeMap<String, (u64, Value)>>,
            pub(in crate::telemetry) cache: RefCell<BTreeMap<String, CoreCacheEntry>>,
            pub(in crate::telemetry) bucket: RefCell<BTreeMap<String, Vec<u8>>>,
            pub(in crate::telemetry) fail_deletes: Cell<bool>,
            no_dev_telemetry: Cell<bool>,
            list_prefixes: RefCell<Vec<String>>,
        }

        impl OpenDayRt {
            pub(in crate::telemetry) fn new(now: u64) -> Self {
                Self {
                    now: Cell::new(now),
                    remaining: Cell::new(200),
                    heap_mib: Cell::new(None),
                    linear_memory_high_water_bytes: Cell::new(None),
                    kv: RefCell::new(BTreeMap::new()),
                    cache: RefCell::new(BTreeMap::new()),
                    bucket: RefCell::new(BTreeMap::new()),
                    fail_deletes: Cell::new(false),
                    no_dev_telemetry: Cell::new(false),
                    list_prefixes: RefCell::new(Vec::new()),
                }
            }
        }

        impl SetupStores for OpenDayRt {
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

        impl Runtime for OpenDayRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                if key == "dev_telemetry" && self.no_dev_telemetry.get() {
                    return Ok(Some("0".into()));
                }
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
                self.remaining.get()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.heap_mib.get()
            }
            fn linear_memory_high_water_bytes(&self) -> Option<u64> {
                self.linear_memory_high_water_bytes.get()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                let mut kv = self.kv.borrow_mut();
                let current = kv.get(key).map(|(g, _)| g.to_string());
                if current.as_deref() != generation {
                    return Ok(false);
                }
                let next = kv.get(key).map_or(1, |(g, _)| g + 1);
                kv.insert(key.into(), (next, value.clone()));
                Ok(true)
            }
            fn kv_delete(&self, key: &str) -> Result<(), String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                self.kv.borrow_mut().remove(key);
                Ok(())
            }
            fn core_cache_replace(
                &self,
                key: &str,
                _: &[&str],
                _: std::time::Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                let prev = self.cache.borrow().get(key).cloned();
                let next = update(prev);
                self.cache.borrow_mut().insert(key.to_owned(), next);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self.cache.borrow().get(key).cloned())
            }
            fn kv_list(&self, _: &str, _: Option<&str>, _: u32) -> Result<KvPage, String> {
                Ok(KvPage::default())
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                let ok = |body: Vec<u8>| {
                    Ok(FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    })
                };
                if request.method == "GET" && request.query.contains("list-type=2") {
                    let prefix = url::form_urlencoded::parse(request.query.as_bytes())
                        .find(|(k, _)| k == "prefix")
                        .map(|(_, v)| v.into_owned())
                        .unwrap_or_default();
                    self.list_prefixes.borrow_mut().push(prefix.clone());
                    let mut xml =
                        String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                    for (k, v) in self.bucket.borrow().iter() {
                        if k.starts_with(&prefix) {
                            xml.push_str(&format!(
                                "<Contents><Key>{k}</Key><Size>{}</Size></Contents>",
                                v.len()
                            ));
                        }
                    }
                    xml.push_str("</ListBucketResult>");
                    return ok(xml.into_bytes());
                }
                if request.method == "PUT" {
                    self.bucket
                        .borrow_mut()
                        .insert(request.key.to_owned(), request.body);
                    return ok(Vec::new());
                }
                if request.method == "POST" && request.query == "delete" {
                    if self.fail_deletes.get() {
                        return Err("delete_unavailable".into());
                    }
                    let xml = String::from_utf8(request.body).unwrap();
                    let mut out = String::from("<DeleteResult>");
                    for part in xml.split("<Key>").skip(1) {
                        let key = part.split("</Key>").next().unwrap();
                        self.bucket.borrow_mut().remove(key);
                        out.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                    }
                    out.push_str("</DeleteResult>");
                    return ok(out.into_bytes());
                }
                Err(format!(
                    "unexpected fos {} {}",
                    request.method, request.query
                ))
            }
            fn admin_cdn_get(
                &self,
                _: &str,
                key: &str,
                _: &str,
                _: usize,
                _: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                Ok(match self.bucket.borrow().get(key) {
                    Some(body) => FosResponse {
                        status: 200,
                        body: body.clone(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    None => FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                })
            }
        }

        pub(in crate::telemetry) fn test_service() -> Service {
            serde_json::from_value(json!({
                "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
                "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
                "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
                "fos_bucket": "b", "fos_prefix": "", "fos_region": "us-east-1", "fos_endpoint": "x",
                "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
                "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
                "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
                "last_reconcile": null, "pending_job_id": null,
                "compaction": {"mode": "size_target", "size_target_mb": 64},
                "rum": {"enabled": false}
            }))
            .unwrap()
        }

        fn seed_state_checked_other_kinds(rt: &OpenDayRt, today: i64, now: u64) {
            let mut done = serde_json::Map::new();
            let mut checked = serde_json::Map::new();
            for k in LogKind::ALL {
                if k != LogKind::ApiTelemetry {
                    done.insert(k.as_str().into(), json!(today - 1));
                    for d in (today - 2)..=today {
                        checked.insert(format!("{}:{}", k.as_str(), day_label(d)), json!(now));
                    }
                } else {
                    done.insert(k.as_str().into(), json!(today - 1));
                }
            }
            rt.kv.borrow_mut().insert(
                STATE_KEY.into(),
                (1, json!({"done": done, "checked": checked})),
            );
        }

        fn put_api_window(rt: &OpenDayRt, day: i64, start_min: u64, tag_id: usize) -> String {
            let folder = day_folder_of(day);
            let ts_ms = (start_min * 60_000) as i64;
            let key = format!(
                "processed/ops/api_telemetry/{folder}hour=00/window={start_min}-{}-t{tag_id:03}-n1.parquet",
                start_min + 1
            );
            let row = json!({
                "timestamp": ts_ms,
                "event_id": format!("ev-{tag_id}"),
                "service_id": "svc",
                "severity": "info",
                "method": "GET",
                "status_code": 200
            });
            let bytes = schema::to_parquet(LogKind::ApiTelemetry, &[row]).unwrap();
            rt.bucket.borrow_mut().insert(key.clone(), bytes);
            key
        }

        #[test]
        fn open_day_skips_under_6_old_windows_and_young_windows() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            seed_state_checked_other_kinds(&rt, day, now);
            let base_min = (day * DAY_S) as u64 / 60;
            for i in 0..5 {
                put_api_window(&rt, day, base_min + i * 2, i as usize);
            }
            // Add 5 young windows (< 5m old) so total >= 6, but old windows == 5 < 6.
            let recent_min = now / 60 - 2;
            for j in 0..5 {
                put_api_window(&rt, day, recent_min, 100 + j);
            }

            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let report = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(report.chunks, 0);
            assert!(rt.bucket.borrow().keys().all(|k| !k.contains("/compact=")));
            let state: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state.done.get("api_telemetry"), Some(&(day - 1)));
        }

        #[test]
        fn open_day_compacts_24_old_windows_without_advancing_done_and_respects_cooldown() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            seed_state_checked_other_kinds(&rt, day, now);
            let base_min = (day * DAY_S) as u64 / 60;
            // 25 old windows (>5m old) and 2 young windows (<5m old)
            for i in 0..25 {
                put_api_window(&rt, day, base_min + i * 2, i as usize);
            }
            let recent_min = now / 60 - 2;
            for j in 0..2 {
                put_api_window(&rt, day, recent_min, 100 + j);
            }

            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let report = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(report.chunks, 1);
            assert_eq!(report.sources, 24);
            let state: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(
                state.done.get("api_telemetry"),
                Some(&(day - 1)),
                "open-day compaction must not advance state.done"
            );

            // Young windows + 1 leftover old window remain; immediate re-run hits 15m cooldown.
            rt.remaining.set(200);
            let calls_before = rt.remaining.get();
            let second = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(second.chunks, 0);
            assert_eq!(
                calls_before - rt.remaining.get(),
                1,
                "cooldown skips open-day LIST within 15 minutes (only reads state)"
            );
        }

        #[test]
        fn log_compact_preserves_caller_reserve_including_final_state_cas() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            rt.remaining.set(32);
            seed_state_checked_other_kinds(&rt, day, now);
            let base_min = (day * DAY_S) as u64 / 60;
            for i in 0..30 {
                put_api_window(&rt, day, base_min + i * 2, i as usize);
            }
            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let report = log_compact(&store, "ck", &OperationalLogSettings::default(), 5).unwrap();
            assert!(
                report.backend_calls <= 28,
                "expected <= 28 backend calls, got {}",
                report.backend_calls
            );
            assert!(
                rt.remaining.get() >= 4,
                "expected >= 4 remaining calls for caller reserve, got {}",
                rt.remaining.get()
            );
        }

        #[test]
        fn log_compact_stops_when_linear_memory_high_water_crosses_limit() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            seed_state_checked_other_kinds(&rt, day, now);
            let base_min = (day * DAY_S) as u64 / 60;
            for i in 0..25 {
                put_api_window(&rt, day, base_min + i * 2, i as usize);
            }
            rt.heap_mib.set(Some(60));
            rt.linear_memory_high_water_bytes
                .set(Some(LINEAR_MEMORY_STOP_BYTES));
            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let report = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(report.stopped, Some("heap"));
            assert!(report.more_pending);
            assert_eq!(report.chunks, 0);
        }

        #[test]
        fn log_compact_verifies_existing_compact_row_count_and_rejects_mismatch() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            seed_state_checked_other_kinds(&rt, day, now);
            let folder = day_folder_of(day);
            let base_min = (day * DAY_S) as u64 / 60;
            let w1 = put_api_window(&rt, day, base_min, 0);
            let w2 = put_api_window(&rt, day, base_min + 2, 1);
            let prefix = format!("processed/ops/api_telemetry/{folder}");
            let bad_key = compact_key(&prefix, base_min, base_min + 2, &[w1, w2], 99);
            let row = json!({
                "timestamp": (base_min * 60_000) as i64,
                "event_id": "ev-only-1",
                "service_id": "svc",
                "severity": "info",
                "method": "GET",
                "status_code": 200
            });
            let bytes = schema::to_parquet(LogKind::ApiTelemetry, &[row]).unwrap();
            rt.bucket.borrow_mut().insert(bad_key.clone(), bytes);

            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let report = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(
                report
                    .errors
                    .iter()
                    .any(|e| e == &format!("compact_rows_mismatch:{bad_key}")),
                "expected compact_rows_mismatch, got {:?}",
                report.errors
            );
        }

        #[test]
        fn pass1_and_pass2_skip_cron_ticks_and_disabled_dev_telemetry_after_catchup() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            rt.no_dev_telemetry.set(true);
            let done: serde_json::Map<String, Value> = LogKind::ALL
                .iter()
                .map(|k| (k.as_str().into(), json!(day - 2)))
                .collect();
            rt.kv
                .borrow_mut()
                .insert(STATE_KEY.into(), (1, json!({"done": done})));

            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            let first_lists = rt.list_prefixes.borrow().clone();
            assert!(
                first_lists.iter().all(|p| !p.contains("/cron_ticks/")),
                "cron_ticks must be skipped in both passes: {first_lists:?}"
            );
            let prev_folder = day_folder_of(day - 1);
            let open_folder = day_folder_of(day);
            for kind in ["fos_usage", "api_telemetry"] {
                assert!(
                    first_lists
                        .iter()
                        .any(|p| p == &format!("processed/ops/{kind}/{prev_folder}")),
                    "{kind} must catch up closed days before skipping: {first_lists:?}"
                );
                assert!(
                    first_lists
                        .iter()
                        .all(|p| p != &format!("processed/ops/{kind}/{open_folder}")),
                    "{kind} open day must be skipped when dev telemetry is off: {first_lists:?}"
                );
            }

            rt.list_prefixes.borrow_mut().clear();
            rt.now.set(now + REVISIT_INTERVAL_S as u64);
            rt.remaining.set(200);
            log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            let second_lists = rt.list_prefixes.borrow().clone();
            for kind in ["cron_ticks", "fos_usage", "api_telemetry"] {
                assert!(
                    second_lists
                        .iter()
                        .all(|p| !p.contains(&format!("/{kind}/"))),
                    "{kind} must stay skipped after catch-up: {second_lists:?}"
                );
            }
        }

        #[test]
        fn quiet_kinds_use_six_hour_open_day_interval() {
            for kind in [
                LogKind::ApiTelemetry,
                LogKind::FosUsage,
                LogKind::CronRuns,
                LogKind::IngestFiles,
            ] {
                assert_eq!(open_day_interval_s(kind), 3600);
            }
            for kind in [
                LogKind::AdminAudit,
                LogKind::PlatformErrors,
                LogKind::StorageInventory,
            ] {
                assert_eq!(open_day_interval_s(kind), 6 * 3600);
            }

            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            let mut done = serde_json::Map::new();
            let mut checked = serde_json::Map::new();
            for k in LogKind::ALL {
                done.insert(k.as_str().into(), json!(day - 1));
                for d in (day - 2)..day {
                    checked.insert(format!("{}:{}", k.as_str(), day_label(d)), json!(now));
                }
                let at = if matches!(
                    k,
                    LogKind::CronRuns
                        | LogKind::IngestFiles
                        | LogKind::ApiTelemetry
                        | LogKind::AdminAudit
                ) {
                    now - 3600
                } else {
                    now
                };
                checked.insert(format!("{}:{}", k.as_str(), day_label(day)), json!(at));
            }
            rt.kv.borrow_mut().insert(
                STATE_KEY.into(),
                (1, json!({"done": done, "checked": checked})),
            );
            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            let lists = rt.list_prefixes.borrow().clone();
            assert!(lists.iter().any(|p| p.contains("/cron_runs/")));
            assert!(lists.iter().any(|p| p.contains("/ingest_files/")));
            assert!(lists.iter().any(|p| p.contains("/api_telemetry/")));
            assert!(lists.iter().all(|p| !p.contains("/admin_audit/")));
        }

        #[test]
        fn direct_delete_skips_enqueue_on_success_and_enqueues_on_failure() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let queue_key = format!("{QUEUE_PREFIX}api_telemetry:{}", day_label(day));
            let day_id = format!("api_telemetry:{}", day_label(day));

            let rt = OpenDayRt::new(now);
            seed_state_checked_other_kinds(&rt, day, now);
            for i in 0..24 {
                put_api_window(&rt, day, base_min + i * 2, i as usize);
            }
            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let ok = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(
                (ok.chunks, ok.sources, ok.deleted, ok.failed),
                (1, 24, 24, 0)
            );
            assert!(!ok.more_pending);
            assert!(rt.bucket.borrow().keys().all(|k| !k.contains("/window=")));
            assert_eq!(
                rt.bucket
                    .borrow()
                    .keys()
                    .filter(|k| k.contains("/compact="))
                    .count(),
                1
            );
            assert!(!rt.kv.borrow().contains_key(&queue_key));
            let state: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert!(state.pending.is_empty());

            let rt_fail = OpenDayRt::new(now);
            rt_fail.fail_deletes.set(true);
            seed_state_checked_other_kinds(&rt_fail, day, now);
            for i in 0..24 {
                put_api_window(&rt_fail, day, base_min + i * 2, i as usize);
            }
            let store_fail = Store {
                runtime: &rt_fail,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let first =
                log_compact(&store_fail, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!((first.chunks, first.deleted), (1, 0));
            assert!(first.more_pending);
            assert_eq!(
                rt_fail
                    .bucket
                    .borrow()
                    .keys()
                    .filter(|k| k.contains("/window="))
                    .count(),
                24
            );
            assert_eq!(
                rt_fail.kv.borrow()[&queue_key].1["keys"]
                    .as_array()
                    .unwrap()
                    .len(),
                24
            );
            let fail_state: State =
                serde_json::from_value(rt_fail.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert!(fail_state.pending.contains(&day_id));

            rt_fail.fail_deletes.set(false);
            rt_fail.remaining.set(200);
            let second =
                log_compact(&store_fail, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(second.deleted, 24);
            assert!(rt_fail
                .bucket
                .borrow()
                .keys()
                .all(|k| !k.contains("/window=")));
            assert!(!rt_fail.kv.borrow().contains_key(&queue_key));
            let cleared_state: State =
                serde_json::from_value(rt_fail.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert!(cleared_state.pending.is_empty());
        }

        #[test]
        fn cooldown_refresh_writes_core_cache_without_kv_cas() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let rt = OpenDayRt::new(now);
            let mut done = serde_json::Map::new();
            for k in LogKind::ALL {
                done.insert(k.as_str().into(), json!(day - 1));
            }
            rt.kv
                .borrow_mut()
                .insert(STATE_KEY.into(), (1, json!({"done": done})));
            let svc = test_service();
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(rt.kv.borrow()[STATE_KEY].0, 1);
            assert!(rt.kv.borrow()[STATE_KEY].1.get("checked").is_none());
            let cached: BTreeMap<String, i64> =
                serde_json::from_slice(&rt.cache.borrow()[CHECKED_CACHE_KEY].0).unwrap();
            assert!(cached.contains_key(&format!("api_telemetry:{}", day_label(day))));

            rt.list_prefixes.borrow_mut().clear();
            rt.remaining.set(200);
            log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rt.list_prefixes.borrow().is_empty());
            assert_eq!(rt.kv.borrow()[STATE_KEY].0, 1);
        }

        #[test]
        fn open_day_below_threshold_skips_queue_read_and_multi_chunk_reuses_queue() {
            struct QueueCountRt {
                inner: OpenDayRt,
                queue_reads: Cell<u32>,
            }
            impl SetupStores for QueueCountRt {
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
            impl Runtime for QueueCountRt {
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
                fn admin_remaining_calls(&self) -> u32 {
                    self.inner.admin_remaining_calls()
                }
                fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                    if key.starts_with(QUEUE_PREFIX) {
                        self.queue_reads.set(self.queue_reads.get() + 1);
                    }
                    self.inner.admin_get(key)
                }
                fn admin_cas(
                    &self,
                    key: &str,
                    generation: Option<&str>,
                    value: &Value,
                ) -> Result<bool, String> {
                    self.inner.admin_cas(key, generation, value)
                }
                fn kv_delete(&self, key: &str) -> Result<(), String> {
                    self.inner.kv_delete(key)
                }
                fn kv_list(&self, p: &str, c: Option<&str>, l: u32) -> Result<KvPage, String> {
                    self.inner.kv_list(p, c, l)
                }
                fn admin_fos(&self, r: FosRequest<'_>) -> Result<FosResponse, String> {
                    self.inner.admin_fos(r)
                }
                fn admin_cdn_get(
                    &self,
                    sid: &str,
                    key: &str,
                    cdn_key: &str,
                    max_bytes: usize,
                    timeout: std::time::Duration,
                ) -> Result<FosResponse, String> {
                    self.inner
                        .admin_cdn_get(sid, key, cdn_key, max_bytes, timeout)
                }
                fn core_cache_lookup(
                    &self,
                    k: &str,
                ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                    self.inner.core_cache_lookup(k)
                }
                fn core_cache_replace(
                    &self,
                    k: &str,
                    s: &[&str],
                    t: std::time::Duration,
                    u: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
                ) -> Result<(), CoreCacheError> {
                    self.inner.core_cache_replace(k, s, t, u)
                }
            }

            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let svc = test_service();

            let inner = OpenDayRt::new(now);
            seed_state_checked_other_kinds(&inner, day, now);
            for i in 0..3 {
                put_api_window(&inner, day, base_min + i * 2, i as usize);
            }
            let rt = QueueCountRt {
                inner,
                queue_reads: Cell::new(0),
            };
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(rep.chunks, 0);
            assert_eq!(rt.queue_reads.get(), 0);

            let inner2 = OpenDayRt::new(now);
            seed_state_checked_other_kinds(&inner2, day, now);
            for i in 0..48 {
                put_api_window(&inner2, day, base_min + i * 2, i as usize);
            }
            let rt2 = QueueCountRt {
                inner: inner2,
                queue_reads: Cell::new(0),
            };
            let store2 = Store {
                runtime: &rt2,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep2 = log_compact(&store2, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep2.errors.is_empty(), "{:?}", rep2.errors);
            assert_eq!(rep2.chunks, 2);
            assert_eq!(rt2.queue_reads.get(), 1);
        }

        fn seed_fos_state_checked_other_kinds(rt: &OpenDayRt, today: i64, now: u64) {
            let mut done = serde_json::Map::new();
            let mut checked = serde_json::Map::new();
            for k in LogKind::ALL {
                done.insert(k.as_str().into(), json!(today - 1));
                if k != LogKind::FosUsage {
                    for d in (today - 2)..=today {
                        checked.insert(format!("{}:{}", k.as_str(), day_label(d)), json!(now));
                    }
                }
            }
            rt.kv.borrow_mut().insert(
                STATE_KEY.into(),
                (1, json!({"done": done, "checked": checked})),
            );
        }

        fn put_fos_window_rows(
            rt: &OpenDayRt,
            day: i64,
            start_min: u64,
            tag_id: usize,
            rows: &[Value],
        ) -> (String, usize) {
            let folder = day_folder_of(day);
            let key = format!(
                "processed/ops/fos_usage/{folder}hour=00/window={start_min}-{}-t{tag_id:03}-n{}.parquet",
                start_min + 1,
                rows.len()
            );
            let bytes = schema::to_parquet(LogKind::FosUsage, rows).unwrap();
            let len = bytes.len();
            rt.bucket.borrow_mut().insert(key.clone(), bytes);
            (key, len)
        }

        fn put_fos_window(rt: &OpenDayRt, day: i64, start_min: u64, tag_id: usize) -> String {
            let row = json!({
                "timestamp": (start_min * 60_000) as i64,
                "event_id": format!("fos-{tag_id}"),
                "service_id": "svc",
                "severity": "info",
                "op": "GET",
                "op_class": "B",
                "op_count": 1,
                "status_code": 200
            });
            put_fos_window_rows(rt, day, start_min, tag_id, &[row]).0
        }

        fn pseudo_random_alnum(mut seed: u64, len: usize) -> String {
            const ALPHABET: &[u8] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
            let mut out = String::with_capacity(len);
            for _ in 0..len {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                out.push(ALPHABET[(seed as usize) % ALPHABET.len()] as char);
            }
            out
        }

        #[test]
        fn fos_usage_open_day_skips_five_old_and_compacts_at_six_up_to_24_sources() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let svc = test_service();

            let rt_five = OpenDayRt::new(now);
            seed_fos_state_checked_other_kinds(&rt_five, day, now);
            for i in 0..5 {
                put_fos_window(&rt_five, day, base_min + i * 2, i as usize);
            }
            let recent_min = now / 60 - 4;
            for j in 0..5 {
                put_fos_window(&rt_five, day, recent_min + j, 100 + j as usize);
            }
            let store_five = Store {
                runtime: &rt_five,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep_five =
                log_compact(&store_five, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(rep_five.chunks, 0);
            assert!(rt_five
                .bucket
                .borrow()
                .keys()
                .all(|k| !k.contains("/compact=")));
            let state_five: State =
                serde_json::from_value(rt_five.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state_five.done.get("fos_usage"), Some(&(day - 1)));

            let rt_six = OpenDayRt::new(now);
            seed_fos_state_checked_other_kinds(&rt_six, day, now);
            for i in 0..6 {
                put_fos_window(&rt_six, day, base_min + i * 2, i as usize);
            }
            for j in 0..2 {
                put_fos_window(&rt_six, day, recent_min + j, 100 + j as usize);
            }
            let store_six = Store {
                runtime: &rt_six,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep_six =
                log_compact(&store_six, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_six.errors.is_empty(), "{:?}", rep_six.errors);
            assert_eq!(rep_six.chunks, 1);
            assert_eq!(rep_six.sources, 6);
            let state_six: State =
                serde_json::from_value(rt_six.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state_six.done.get("fos_usage"), Some(&(day - 1)));

            let rt_twenty_six = OpenDayRt::new(now);
            seed_fos_state_checked_other_kinds(&rt_twenty_six, day, now);
            for i in 0..26 {
                put_fos_window(&rt_twenty_six, day, base_min + i * 2, i as usize);
            }
            let store_twenty_six = Store {
                runtime: &rt_twenty_six,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep_twenty_six = log_compact(
                &store_twenty_six,
                "ck",
                &OperationalLogSettings::default(),
                3,
            )
            .unwrap();
            assert!(
                rep_twenty_six.errors.is_empty(),
                "{:?}",
                rep_twenty_six.errors
            );
            assert_eq!(rep_twenty_six.chunks, 1);
            assert_eq!(rep_twenty_six.sources, 24);
            let state_twenty_six: State =
                serde_json::from_value(rt_twenty_six.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state_twenty_six.done.get("fos_usage"), Some(&(day - 1)));
        }

        #[test]
        fn fos_usage_open_day_compacts_at_256k_bytes_and_2000_rows() {
            let day = 20_000i64;
            let now = (day * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let svc = test_service();

            let rt_rows = OpenDayRt::new(now);
            seed_fos_state_checked_other_kinds(&rt_rows, day, now);
            let mut row_bytes = 0usize;
            for w in 0..2 {
                let rows: Vec<Value> = (0..1_000)
                    .map(|i| {
                        json!({
                            "timestamp": ((base_min + w * 2) * 60_000) as i64 + i,
                            "event_id": format!("fos-r-{w}-{i}"),
                            "service_id": "svc",
                            "severity": "info",
                            "op": "GET",
                            "op_class": "B",
                            "op_count": 1,
                            "status_code": 200
                        })
                    })
                    .collect();
                row_bytes +=
                    put_fos_window_rows(&rt_rows, day, base_min + w * 2, w as usize, &rows).1;
            }
            assert!(
                (row_bytes as u64) < 256 * 1024,
                "row-threshold fixture should stay below 256 KiB, got {row_bytes}"
            );
            let store_rows = Store {
                runtime: &rt_rows,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep_rows =
                log_compact(&store_rows, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_rows.errors.is_empty(), "{:?}", rep_rows.errors);
            assert_eq!(rep_rows.chunks, 1);
            assert_eq!(rep_rows.sources, 2);
            assert_eq!(rep_rows.rows, 2_000);
            let state_rows: State =
                serde_json::from_value(rt_rows.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state_rows.done.get("fos_usage"), Some(&(day - 1)));

            let rt_bytes = OpenDayRt::new(now);
            seed_fos_state_checked_other_kinds(&rt_bytes, day, now);
            let mut total_bytes = 0usize;
            for w in 0..2 {
                let row = json!({
                    "timestamp": ((base_min + w * 2) * 60_000) as i64,
                    "event_id": format!("fos-b-{w}"),
                    "service_id": "svc",
                    "severity": "info",
                    "op": "GET",
                    "op_class": "B",
                    "op_count": 1,
                    "sample_key": pseudo_random_alnum(0x9e37_79b9_7f4a_7c15 ^ (w + 1), 200_000),
                    "status_code": 200
                });
                total_bytes +=
                    put_fos_window_rows(&rt_bytes, day, base_min + w * 2, w as usize, &[row]).1;
            }
            assert!(
                (total_bytes as u64) >= 256 * 1024 && (total_bytes as u64) <= MAX_CHUNK_BYTES,
                "byte-threshold fixture should be in [256 KiB, 1 MiB], got {total_bytes}"
            );
            let store_bytes = Store {
                runtime: &rt_bytes,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep_bytes =
                log_compact(&store_bytes, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_bytes.errors.is_empty(), "{:?}", rep_bytes.errors);
            assert_eq!(rep_bytes.chunks, 1);
            assert_eq!(rep_bytes.sources, 2);
            assert_eq!(rep_bytes.rows, 2);
            let state_bytes: State =
                serde_json::from_value(rt_bytes.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state_bytes.done.get("fos_usage"), Some(&(day - 1)));
        }

        struct StepBRt {
            inner: OpenDayRt,
            usage: crate::telemetry::usage::UsageAgg,
            queue_reads: Cell<u32>,
            get_keys: RefCell<Vec<String>>,
            put_keys: RefCell<Vec<String>>,
            delete_batches: RefCell<Vec<Vec<String>>>,
        }

        impl StepBRt {
            fn new(now: u64) -> Self {
                Self {
                    inner: OpenDayRt::new(now),
                    usage: crate::telemetry::usage::UsageAgg::default(),
                    queue_reads: Cell::new(0),
                    get_keys: RefCell::new(Vec::new()),
                    put_keys: RefCell::new(Vec::new()),
                    delete_batches: RefCell::new(Vec::new()),
                }
            }

            fn deleted_usage_row(&self) -> Value {
                self.usage
                    .drain_rows(&crate::auth::settings::UsageLogging::default())
                    .into_iter()
                    .find(|row| row["op"] == "DELETE_OBJECTS")
                    .expect("expected DELETE_OBJECTS usage row")
            }
        }

        impl SetupStores for StepBRt {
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

        impl Runtime for StepBRt {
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
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn usage_agg(&self) -> Option<&crate::telemetry::usage::UsageAgg> {
                Some(&self.usage)
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key.starts_with(QUEUE_PREFIX) {
                    self.queue_reads.set(self.queue_reads.get() + 1);
                }
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.inner.admin_cas(key, generation, value)
            }
            fn kv_delete(&self, key: &str) -> Result<(), String> {
                self.inner.kv_delete(key)
            }
            fn kv_list(&self, p: &str, c: Option<&str>, l: u32) -> Result<KvPage, String> {
                self.inner.kv_list(p, c, l)
            }
            fn admin_fos(&self, r: FosRequest<'_>) -> Result<FosResponse, String> {
                if r.method == "PUT" {
                    self.put_keys.borrow_mut().push(r.key.to_owned());
                } else if r.method == "POST"
                    && r.query == "delete"
                    && !self.inner.fail_deletes.get()
                {
                    let xml = String::from_utf8(r.body.clone()).unwrap();
                    let keys: Vec<String> = xml
                        .split("<Key>")
                        .skip(1)
                        .map(|part| part.split("</Key>").next().unwrap().to_owned())
                        .collect();
                    self.delete_batches.borrow_mut().push(keys);
                }
                self.inner.admin_fos(r)
            }
            fn admin_cdn_get(
                &self,
                sid: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.get_keys.borrow_mut().push(key.to_owned());
                self.inner
                    .admin_cdn_get(sid, key, cdn_key, max_bytes, timeout)
            }
            fn core_cache_lookup(&self, k: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                self.inner.core_cache_lookup(k)
            }
            fn core_cache_replace(
                &self,
                k: &str,
                s: &[&str],
                t: std::time::Duration,
                u: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.inner.core_cache_replace(k, s, t, u)
            }
        }

        fn seed_closed_kind_state(rt: &OpenDayRt, target: LogKind, today: i64, day: i64, now: u64) {
            let mut done = serde_json::Map::new();
            let mut checked = serde_json::Map::new();
            for k in LogKind::ALL {
                if k == target {
                    done.insert(k.as_str().into(), json!(day - 1));
                    checked.insert(format!("{}:{}", k.as_str(), day_label(today)), json!(now));
                } else {
                    done.insert(k.as_str().into(), json!(today - 1));
                    for d in (today - 2)..=today {
                        checked.insert(format!("{}:{}", k.as_str(), day_label(d)), json!(now));
                    }
                }
            }
            rt.kv.borrow_mut().insert(
                STATE_KEY.into(),
                (1, json!({"done": done, "checked": checked})),
            );
        }

        fn fos_row(ts_ms: i64, event_id: &str) -> Value {
            json!({
                "timestamp": ts_ms,
                "event_id": event_id,
                "service_id": "svc",
                "severity": "info",
                "op": "GET",
                "op_class": "B",
                "op_count": 1,
                "status_code": 200
            })
        }

        fn put_fos_compact(
            rt: &OpenDayRt,
            day_prefix: &str,
            a: u64,
            b: u64,
            sources: &[String],
            rows: &[Value],
        ) -> (String, usize) {
            let key = compact_key(day_prefix, a, b, sources, rows.len() as u64);
            let bytes = schema::to_parquet(LogKind::FosUsage, rows).unwrap();
            let len = bytes.len();
            rt.bucket.borrow_mut().insert(key.clone(), bytes);
            (key, len)
        }

        fn put_cron_compact(
            rt: &OpenDayRt,
            day_prefix: &str,
            a: u64,
            b: u64,
            sources: &[String],
            rows: &[Value],
        ) -> (String, usize) {
            let key = compact_key(day_prefix, a, b, sources, rows.len() as u64);
            let bytes = schema::to_parquet(LogKind::CronRuns, rows).unwrap();
            let len = bytes.len();
            rt.bucket.borrow_mut().insert(key.clone(), bytes);
            (key, len)
        }

        fn put_api_compact(
            rt: &OpenDayRt,
            day_prefix: &str,
            a: u64,
            b: u64,
            sources: &[String],
            rows: &[Value],
        ) -> (String, usize) {
            let key = compact_key(day_prefix, a, b, sources, rows.len() as u64);
            let bytes = schema::to_parquet(LogKind::ApiTelemetry, rows).unwrap();
            let len = bytes.len();
            rt.bucket.borrow_mut().insert(key.clone(), bytes);
            (key, len)
        }

        fn fake_store<'a, R: Runtime>(rt: &'a R, svc: &'a Service) -> Store<'a, R> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }

        #[test]
        fn fos_usage_day_folder_supersession_leaves_other_day_folders_independent() {
            let day = "processed/ops/fos_usage/year=2027/month=01/day=15/";
            let scoped_day = "acct/processed/ops/fos_usage/year=2027/month=01/day=15/";
            let other_day = "processed/ops/fos_usage/year=2027/month=01/day=16/";
            let fos_hour = format!("{day}hour=00/");
            let cron_day = "processed/ops/cron_runs/year=2027/month=01/day=15/";
            let scoped_cron_day = "acct/processed/ops/cron_runs/year=2027/month=01/day=15/";
            let cron_hour = format!("{cron_day}hour=00/");
            let api_day = "processed/ops/api_telemetry/year=2027/month=01/day=15/";
            assert!(is_phase2_day_folder(&format!(
                "{day}compact=1-2-c1-n1.parquet"
            )));
            assert!(is_phase2_day_folder(&format!(
                "{scoped_day}compact=1-2-c1-n1.parquet"
            )));
            assert!(is_phase2_day_folder(&format!(
                "{cron_day}compact=1-2-c1-n1.parquet"
            )));
            assert!(is_phase2_day_folder(&format!(
                "{scoped_cron_day}compact=1-2-c1-n1.parquet"
            )));
            assert!(!is_phase2_day_folder(&format!(
                "{fos_hour}compact=1-2-c1-n1.parquet"
            )));
            assert!(!is_phase2_day_folder(&format!(
                "{cron_hour}compact=1-2-c1-n1.parquet"
            )));
            assert!(!is_phase2_day_folder(&format!(
                "{api_day}compact=1-2-c1-n1.parquet"
            )));
            assert!(!is_phase2_day_folder(
                "r/year=2027/month=01/day=15/compact=1-2-c1-n1.parquet"
            ));

            let w1 = format!("{fos_hour}window=100-101-x-n1.parquet");
            let w2 = format!("{fos_hour}window=102-103-x-n1.parquet");
            let w3 = format!("{fos_hour}window=104-105-x-n1.parquet");
            let c1 = compact_key(day, 100, 102, &[w1.clone(), w2.clone()], 2);
            let c2 = compact_key(day, 104, 104, std::slice::from_ref(&w3), 1);
            let merged = compact_key(day, 100, 104, &[c1.clone(), c2.clone()], 3);
            let all = [&w1, &w2, &w3, &c1, &c2, &merged].map(|k| k.to_owned());
            assert_eq!(visible(&all, &[]), BTreeSet::from([merged.clone()]));
            let objects: Vec<Object> = all
                .iter()
                .map(|key| Object {
                    key: key.clone(),
                    size: 100,
                    last_modified: None,
                })
                .collect();
            let (valid, uncovered) = covering(&objects);
            assert!(uncovered.is_empty());
            let mut covered_by_merged = valid.iter().find(|(k, _)| k == &merged).unwrap().1.clone();
            covered_by_merged.sort();
            let mut expected = vec![c1.clone(), c2.clone()];
            expected.sort();
            assert_eq!(covered_by_merged, expected);

            // Different day folder and hour folder under fos_usage stay independent.
            let c_other_day = compact_key(other_day, 100, 104, std::slice::from_ref(&c1), 2);
            assert_eq!(
                visible(&[c1.clone(), c_other_day.clone()], &[]),
                BTreeSet::from([c1.clone(), c_other_day])
            );
            let c_hour = compact_key(&fos_hour, 100, 104, std::slice::from_ref(&w1), 1);
            let c_day_targeting_hour = compact_key(day, 100, 104, std::slice::from_ref(&c_hour), 1);
            assert_eq!(
                visible(&[c_hour.clone(), c_day_targeting_hour.clone()], &[]),
                BTreeSet::from([c_hour, c_day_targeting_hour])
            );

            // Non-fos_usage operational day folder stays independent.
            let a1 = compact_key(api_day, 100, 102, std::slice::from_ref(&w1), 1);
            let a2 = compact_key(api_day, 100, 102, std::slice::from_ref(&a1), 1);
            assert_eq!(
                visible(&[a1.clone(), a2.clone()], &[]),
                BTreeSet::from([a1, a2])
            );
        }

        #[test]
        fn fos_usage_phase2_preserves_overlapping_span_enforces_compact_rows_and_records_delete_sizes(
        ) {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let svc = test_service();

            // Overlapping [a, b] and non-zero usage bytes_deleted.
            let rt = StepBRt::new(now);
            seed_closed_kind_state(&rt.inner, LogKind::FosUsage, today, day, now);
            let (c1, c1_len) = put_fos_compact(
                &rt.inner,
                &prefix,
                100,
                300,
                &["window=100-101-a-n1.parquet".into()],
                &[
                    fos_row((base_min * 60_000) as i64, "ov-1"),
                    fos_row(((base_min + 1) * 60_000) as i64, "ov-2"),
                ],
            );
            let (c2, c2_len) = put_fos_compact(
                &rt.inner,
                &prefix,
                150,
                200,
                &["window=150-151-b-n1.parquet".into()],
                &[
                    fos_row(((base_min + 2) * 60_000) as i64, "ov-3"),
                    fos_row(((base_min + 3) * 60_000) as i64, "ov-4"),
                ],
            );
            let store = fake_store(&rt, &svc);
            let rep = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep.errors.is_empty(), "{:?}", rep.errors);
            assert_eq!(
                (rep.chunks, rep.sources, rep.rows, rep.deleted),
                (1, 2, 4, 2)
            );
            let remaining: Vec<String> = rt.inner.bucket.borrow().keys().cloned().collect();
            assert_eq!(remaining.len(), 1);
            let parsed = parse_compact_name(&remaining[0]).unwrap();
            assert_eq!(
                (parsed.a, parsed.b, parsed.sources, parsed.rows),
                (100, 300, 2, 4)
            );
            assert!(names_source(&remaining[0], &c1));
            assert!(names_source(&remaining[0], &c2));
            let deleted_row = rt.deleted_usage_row();
            assert_eq!(
                deleted_row["bytes_deleted"],
                json!((c1_len + c2_len) as u64)
            );
            assert_eq!(deleted_row["bytes_deleted_complete"], json!(true));

            // CompactFile.rows enforces FOS_USAGE_MAX_CHUNK_ROWS (parse_rows() returns 0 on tagged compacts).
            let rt_cap = StepBRt::new(now);
            seed_closed_kind_state(&rt_cap.inner, LogKind::FosUsage, today, day, now);
            let rows_a: Vec<Value> = (0..4_001)
                .map(|i| fos_row((base_min * 60_000) as i64 + i, &format!("ca-{i}")))
                .collect();
            let rows_b: Vec<Value> = (0..4_000)
                .map(|i| fos_row(((base_min + 1) * 60_000) as i64 + i, &format!("cb-{i}")))
                .collect();
            let (big1, big1_len) = put_fos_compact(
                &rt_cap.inner,
                &prefix,
                100,
                200,
                &["window=100-101-r1-n4001.parquet".into()],
                &rows_a,
            );
            let (big2, big2_len) = put_fos_compact(
                &rt_cap.inner,
                &prefix,
                150,
                250,
                &["window=150-151-r2-n4000.parquet".into()],
                &rows_b,
            );
            assert!(big1_len as u64 <= MAX_CHUNK_BYTES && big2_len as u64 <= MAX_CHUNK_BYTES);
            assert_eq!(parse_rows(&big1), 0);
            assert_eq!(parse_rows(&big2), 0);
            let store_cap = fake_store(&rt_cap, &svc);
            let rep_cap =
                log_compact(&store_cap, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_cap.errors.is_empty(), "{:?}", rep_cap.errors);
            assert_eq!(rep_cap.chunks, 0);
            assert_eq!(rt_cap.queue_reads.get(), 0);
            assert_eq!(rt_cap.inner.bucket.borrow().len(), 2);
        }

        #[test]
        fn fos_usage_verify_target_is_strictly_bottom_up_for_windows_and_compacts() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let svc = test_service();

            // W1 -> C1 -> C2: while C1 still has listed W1 (queued), C2 must not verify/delete C1.
            let rt_wc = StepBRt::new(now);
            seed_closed_kind_state(&rt_wc.inner, LogKind::FosUsage, today, day, now);
            let w1 = put_fos_window(&rt_wc.inner, day, base_min, 1);
            let (c1, _) = put_fos_compact(
                &rt_wc.inner,
                &prefix,
                base_min,
                base_min,
                std::slice::from_ref(&w1),
                &[fos_row((base_min * 60_000) as i64, "fos-1")],
            );
            let (c2, _) = put_fos_compact(
                &rt_wc.inner,
                &prefix,
                base_min,
                base_min,
                std::slice::from_ref(&c1),
                &[fos_row((base_min * 60_000) as i64, "fos-1")],
            );
            rt_wc.inner.fail_deletes.set(true);
            let store_wc = fake_store(&rt_wc, &svc);
            let rep_fail =
                log_compact(&store_wc, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_fail.errors.is_empty(), "{:?}", rep_fail.errors);
            assert!(rt_wc.inner.bucket.borrow().contains_key(&w1));
            assert!(rt_wc.inner.bucket.borrow().contains_key(&c1));
            assert!(rt_wc.inner.bucket.borrow().contains_key(&c2));
            let queue_key = format!("{QUEUE_PREFIX}fos_usage:{}", day_label(day));
            assert_eq!(
                rt_wc.inner.kv.borrow()[&queue_key].1["keys"],
                json!([w1]),
                "only W1 should be queued while C1 still has listed sources"
            );

            // Once deletes recover, drain removes W1 and revisit verifies C2 and deletes C1.
            rt_wc.inner.fail_deletes.set(false);
            rt_wc.inner.remaining.set(200);
            log_compact(&store_wc, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(!rt_wc.inner.bucket.borrow().contains_key(&w1));
            assert!(rt_wc.inner.bucket.borrow().contains_key(&c1));

            rt_wc.inner.now.set(now + REVISIT_INTERVAL_S as u64);
            rt_wc.inner.remaining.set(200);
            let rep_revisit =
                log_compact(&store_wc, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_revisit.errors.is_empty(), "{:?}", rep_revisit.errors);
            assert_eq!(
                rt_wc
                    .inner
                    .bucket
                    .borrow()
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>(),
                vec![c2]
            );

            // C0 -> C1 -> C2: Tier 2 verifies C1 and deletes C0 before verifying C2 and deleting C1.
            let rt_cc = StepBRt::new(now);
            seed_closed_kind_state(&rt_cc.inner, LogKind::FosUsage, today, day, now);
            let (c0, c0_len) = put_fos_compact(
                &rt_cc.inner,
                &prefix,
                100,
                101,
                &["window=100-101-z-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "cc-1")],
            );
            let (c1, c1_len) = put_fos_compact(
                &rt_cc.inner,
                &prefix,
                100,
                102,
                std::slice::from_ref(&c0),
                &[fos_row((base_min * 60_000) as i64, "cc-1")],
            );
            let (c2, _) = put_fos_compact(
                &rt_cc.inner,
                &prefix,
                100,
                103,
                std::slice::from_ref(&c1),
                &[fos_row((base_min * 60_000) as i64, "cc-1")],
            );
            let store_cc = fake_store(&rt_cc, &svc);
            let rep_cc =
                log_compact(&store_cc, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_cc.errors.is_empty(), "{:?}", rep_cc.errors);
            assert_eq!(
                rt_cc.delete_batches.borrow().clone(),
                vec![vec![c0.clone()], vec![c1.clone()]]
            );
            assert_eq!(
                rt_cc
                    .inner
                    .bucket
                    .borrow()
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>(),
                vec![c2]
            );
            let deleted_row = rt_cc.deleted_usage_row();
            assert_eq!(
                deleted_row["bytes_deleted"],
                json!((c0_len + c1_len) as u64)
            );
            assert_eq!(deleted_row["bytes_deleted_complete"], json!(true));

            // C0 -> C1 (bad row count) -> C2: C2 must not verify or delete C1 while C1 still has C0.
            let rt_cc_bad = StepBRt::new(now);
            seed_closed_kind_state(&rt_cc_bad.inner, LogKind::FosUsage, today, day, now);
            let (bc0, _) = put_fos_compact(
                &rt_cc_bad.inner,
                &prefix,
                100,
                101,
                &["window=100-101-z-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "cb-1")],
            );
            let bc1 = compact_key(&prefix, 100, 102, std::slice::from_ref(&bc0), 99);
            let bc1_bytes = schema::to_parquet(
                LogKind::FosUsage,
                &[fos_row((base_min * 60_000) as i64, "cb-1")],
            )
            .unwrap();
            rt_cc_bad
                .inner
                .bucket
                .borrow_mut()
                .insert(bc1.clone(), bc1_bytes);
            let (bc2, _) = put_fos_compact(
                &rt_cc_bad.inner,
                &prefix,
                100,
                103,
                std::slice::from_ref(&bc1),
                &[fos_row((base_min * 60_000) as i64, "cb-1")],
            );
            let store_cc_bad = fake_store(&rt_cc_bad, &svc);
            let rep_cc_bad =
                log_compact(&store_cc_bad, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(
                rep_cc_bad
                    .errors
                    .iter()
                    .any(|e| e == &format!("compact_rows_mismatch:{bc1}")),
                "{:?}",
                rep_cc_bad.errors
            );
            assert_eq!(rep_cc_bad.deleted, 0);
            assert!(rt_cc_bad.inner.bucket.borrow().contains_key(&bc0));
            assert!(rt_cc_bad.inner.bucket.borrow().contains_key(&bc1));
            assert!(rt_cc_bad.inner.bucket.borrow().contains_key(&bc2));
        }

        #[test]
        fn fos_usage_phase2_resumes_after_crash_or_delete_failure_and_rejects_row_mismatch() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let queue_key = format!("{QUEUE_PREFIX}fos_usage:{}", day_label(day));
            let svc = test_service();

            // Crash resume: C3 already PUT replacing C1 and C2, queue empty.
            let rt_crash = StepBRt::new(now);
            seed_closed_kind_state(&rt_crash.inner, LogKind::FosUsage, today, day, now);
            let (c1, c1_len) = put_fos_compact(
                &rt_crash.inner,
                &prefix,
                100,
                101,
                &["window=100-101-a-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "cr-1")],
            );
            let (c2, c2_len) = put_fos_compact(
                &rt_crash.inner,
                &prefix,
                102,
                103,
                &["window=102-103-b-n1.parquet".into()],
                &[fos_row(((base_min + 1) * 60_000) as i64, "cr-2")],
            );
            let (c3, _) = put_fos_compact(
                &rt_crash.inner,
                &prefix,
                100,
                103,
                &[c1.clone(), c2.clone()],
                &[
                    fos_row((base_min * 60_000) as i64, "cr-1"),
                    fos_row(((base_min + 1) * 60_000) as i64, "cr-2"),
                ],
            );
            let store_crash = fake_store(&rt_crash, &svc);
            let rep_crash =
                log_compact(&store_crash, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_crash.errors.is_empty(), "{:?}", rep_crash.errors);
            assert_eq!(rep_crash.chunks, 0);
            assert_eq!(rep_crash.deleted, 2);
            assert_eq!(
                rt_crash
                    .inner
                    .bucket
                    .borrow()
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>(),
                vec![c3]
            );
            let crash_usage = rt_crash.deleted_usage_row();
            assert_eq!(
                crash_usage["bytes_deleted"],
                json!((c1_len + c2_len) as u64)
            );

            // Delete failure resume: queues real sizes and drains on next run.
            let rt_fail = StepBRt::new(now);
            rt_fail.inner.fail_deletes.set(true);
            seed_closed_kind_state(&rt_fail.inner, LogKind::FosUsage, today, day, now);
            let (f1, f1_len) = put_fos_compact(
                &rt_fail.inner,
                &prefix,
                200,
                201,
                &["window=200-201-a-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "df-1")],
            );
            let (f2, f2_len) = put_fos_compact(
                &rt_fail.inner,
                &prefix,
                202,
                203,
                &["window=202-203-b-n1.parquet".into()],
                &[fos_row(((base_min + 1) * 60_000) as i64, "df-2")],
            );
            let store_fail = fake_store(&rt_fail, &svc);
            let rep1 =
                log_compact(&store_fail, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!((rep1.chunks, rep1.deleted), (1, 0));
            assert!(rep1.more_pending);
            assert_eq!(
                rt_fail.inner.kv.borrow()[&queue_key].1["sizes"],
                json!([f1_len as u64, f2_len as u64])
            );
            rt_fail.inner.fail_deletes.set(false);
            rt_fail.inner.remaining.set(200);
            let rep2 =
                log_compact(&store_fail, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(rep2.deleted, 2);
            assert!(!rt_fail.inner.bucket.borrow().contains_key(&f1));
            assert!(!rt_fail.inner.bucket.borrow().contains_key(&f2));
            assert!(!rt_fail.inner.kv.borrow().contains_key(&queue_key));

            // Row-count mismatch: C3 claiming 99 rows is rejected; C1/C2 stay untouched.
            let rt_bad = StepBRt::new(now);
            seed_closed_kind_state(&rt_bad.inner, LogKind::FosUsage, today, day, now);
            let (b1, _) = put_fos_compact(
                &rt_bad.inner,
                &prefix,
                300,
                301,
                &["window=300-301-a-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "mm-1")],
            );
            let (b2, _) = put_fos_compact(
                &rt_bad.inner,
                &prefix,
                302,
                303,
                &["window=302-303-b-n1.parquet".into()],
                &[fos_row(((base_min + 1) * 60_000) as i64, "mm-2")],
            );
            let bad_key = compact_key(&prefix, 300, 303, &[b1.clone(), b2.clone()], 99);
            let bad_bytes = schema::to_parquet(
                LogKind::FosUsage,
                &[fos_row((base_min * 60_000) as i64, "mm-1")],
            )
            .unwrap();
            rt_bad
                .inner
                .bucket
                .borrow_mut()
                .insert(bad_key.clone(), bad_bytes);
            let store_bad = fake_store(&rt_bad, &svc);
            let rep_bad =
                log_compact(&store_bad, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(
                rep_bad
                    .errors
                    .iter()
                    .any(|e| e == &format!("compact_rows_mismatch:{bad_key}")),
                "{:?}",
                rep_bad.errors
            );
            assert_eq!(rep_bad.chunks, 0);
            assert_eq!(rep_bad.deleted, 0);
            assert!(rt_bad.inner.bucket.borrow().contains_key(&b1));
            assert!(rt_bad.inner.bucket.borrow().contains_key(&b2));
        }

        #[test]
        fn fos_usage_phase2_respects_max_chunk_bytes_and_max_key_bytes_without_looping() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let svc = test_service();

            // Two compacts each > MAX_CHUNK_BYTES / 2 cannot pair.
            let rt_bytes = StepBRt::new(now);
            seed_closed_kind_state(&rt_bytes.inner, LogKind::FosUsage, today, day, now);
            for w in 0..2 {
                let mut rows = Vec::new();
                for j in 0..4 {
                    rows.push(json!({
                        "timestamp": ((base_min + w) * 60_000) as i64 + j,
                        "event_id": format!("mb-{w}-{j}"),
                        "service_id": "svc",
                        "severity": "info",
                        "op": "GET",
                        "op_class": "B",
                        "op_count": 1,
                        "sample_key": pseudo_random_alnum(0x517c_c1b7_2722_0a95 ^ (w * 10 + j as u64 + 1), 200_000),
                        "status_code": 200
                    }));
                }
                let (_, len) = put_fos_compact(
                    &rt_bytes.inner,
                    &prefix,
                    100 + w,
                    100 + w,
                    &[format!("window={}-x-n4.parquet", 100 + w)],
                    &rows,
                );
                assert!(
                    (len as u64) > MAX_CHUNK_BYTES / 2 && (len as u64) <= MAX_CHUNK_BYTES,
                    "expected fixture size in (512 KiB, 1 MiB], got {len}"
                );
            }
            let store_bytes = fake_store(&rt_bytes, &svc);
            let rep_bytes =
                log_compact(&store_bytes, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_bytes.errors.is_empty(), "{:?}", rep_bytes.errors);
            assert_eq!(rep_bytes.chunks, 0);
            assert_eq!(rt_bytes.queue_reads.get(), 0);

            // Long fos_prefix where 4 compacts exceed MAX_KEY_BYTES, while 3 fit: trims cleanly.
            let sample_prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let base_key_len = compact_key(
                &sample_prefix,
                100,
                103,
                &[
                    "c1.parquet".into(),
                    "c2.parquet".into(),
                    "c3.parquet".into(),
                    "c4.parquet".into(),
                ],
                4,
            )
            .len();
            let mut trim_svc = test_service();
            // Need base_key_len + fos_prefix.len() + 1 > 1024, and with 3 tags (-16) <= 1024.
            trim_svc.fos_prefix = "p".repeat(crate::ingest::api::MAX_KEY_BYTES - base_key_len + 4);
            let trim_prefix = format!(
                "{}processed/ops/fos_usage/{}",
                crate::ingest::scope(&trim_svc),
                day_folder_of(day)
            );
            let rt_trim = StepBRt::new(now);
            seed_closed_kind_state(&rt_trim.inner, LogKind::FosUsage, today, day, now);
            for i in 0..4u64 {
                put_fos_compact(
                    &rt_trim.inner,
                    &trim_prefix,
                    100 + i,
                    100 + i,
                    &[format!("window={}-s-n1.parquet", 100 + i)],
                    &[fos_row(
                        ((base_min + i) * 60_000) as i64,
                        &format!("tr-{i}"),
                    )],
                );
            }
            let store_trim = fake_store(&rt_trim, &trim_svc);
            let rep_trim =
                log_compact(&store_trim, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_trim.errors.is_empty(), "{:?}", rep_trim.errors);
            assert_eq!(rep_trim.chunks, 2);
            assert_eq!(rt_trim.inner.bucket.borrow().len(), 1);
            let final_key = rt_trim.inner.bucket.borrow().keys().next().unwrap().clone();
            assert!(final_key.len() <= crate::ingest::api::MAX_KEY_BYTES);

            // Very long fos_prefix where even 2 compacts exceed MAX_KEY_BYTES: no GETs, no PUTs, Done.
            let mut long_svc = test_service();
            long_svc.fos_prefix = "p".repeat(950);
            let long_prefix = format!(
                "{}processed/ops/fos_usage/{}",
                crate::ingest::scope(&long_svc),
                day_folder_of(day)
            );
            let rt_long = StepBRt::new(now);
            seed_closed_kind_state(&rt_long.inner, LogKind::FosUsage, today, day, now);
            for i in 0..2u64 {
                put_fos_compact(
                    &rt_long.inner,
                    &long_prefix,
                    100 + i,
                    100 + i,
                    &[format!("window={}-s-n1.parquet", 100 + i)],
                    &[fos_row(
                        ((base_min + i) * 60_000) as i64,
                        &format!("lg-{i}"),
                    )],
                );
            }
            let store_long = fake_store(&rt_long, &long_svc);
            let rep_long =
                log_compact(&store_long, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_long.errors.is_empty(), "{:?}", rep_long.errors);
            assert_eq!(rep_long.chunks, 0);
            assert!(!rep_long.more_pending);
            assert!(rt_long.get_keys.borrow().is_empty());
            assert!(rt_long.put_keys.borrow().is_empty());

            // Post-merge MAX_KEY_BYTES guard: pre-check fits at exact 1024 bytes (-n2), merged rows=10 pushes to 1025.
            let two_key_len = compact_key(
                &sample_prefix,
                100,
                101,
                &["c1.parquet".into(), "c2.parquet".into()],
                2,
            )
            .len();
            let mut edge_svc = test_service();
            edge_svc.fos_prefix = "p".repeat(crate::ingest::api::MAX_KEY_BYTES - two_key_len - 1);
            let edge_prefix = format!(
                "{}processed/ops/fos_usage/{}",
                crate::ingest::scope(&edge_svc),
                day_folder_of(day)
            );
            let rt_edge = StepBRt::new(now);
            seed_closed_kind_state(&rt_edge.inner, LogKind::FosUsage, today, day, now);
            let five_rows_a: Vec<Value> = (0..5)
                .map(|i| fos_row((base_min * 60_000) as i64 + i, &format!("ea-{i}")))
                .collect();
            let five_rows_b: Vec<Value> = (0..5)
                .map(|i| fos_row(((base_min + 1) * 60_000) as i64 + i, &format!("eb-{i}")))
                .collect();
            let edge_c1 = compact_key(
                &edge_prefix,
                100,
                100,
                &["window=100-101-a-n1.parquet".into()],
                1,
            );
            let edge_c2 = compact_key(
                &edge_prefix,
                101,
                101,
                &["window=101-102-b-n1.parquet".into()],
                1,
            );
            assert_eq!(
                compact_key(
                    &edge_prefix,
                    100,
                    101,
                    &[edge_c1.clone(), edge_c2.clone()],
                    2
                )
                .len(),
                crate::ingest::api::MAX_KEY_BYTES
            );
            rt_edge.inner.bucket.borrow_mut().insert(
                edge_c1,
                schema::to_parquet(LogKind::FosUsage, &five_rows_a).unwrap(),
            );
            rt_edge.inner.bucket.borrow_mut().insert(
                edge_c2,
                schema::to_parquet(LogKind::FosUsage, &five_rows_b).unwrap(),
            );
            let store_edge = fake_store(&rt_edge, &edge_svc);
            let rep_edge =
                log_compact(&store_edge, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_edge.errors.is_empty(), "{:?}", rep_edge.errors);
            assert_eq!(rep_edge.chunks, 0);
            assert!(rt_edge.put_keys.borrow().is_empty());
        }

        #[test]
        fn fos_usage_phase2_handles_legacy_untagged_ignored_untagged_and_collision_guard() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let svc = test_service();

            // Valid legacy untagged compact (windows gone) coalesces safely into a tagged compact.
            let rt_legacy = StepBRt::new(now);
            seed_closed_kind_state(&rt_legacy.inner, LogKind::FosUsage, today, day, now);
            let legacy_key = format!("{prefix}compact=100-101-c2-n2.parquet");
            rt_legacy.inner.bucket.borrow_mut().insert(
                legacy_key.clone(),
                schema::to_parquet(
                    LogKind::FosUsage,
                    &[
                        fos_row((base_min * 60_000) as i64, "lg-1"),
                        fos_row(((base_min + 1) * 60_000) as i64, "lg-2"),
                    ],
                )
                .unwrap(),
            );
            let (tagged_key, _) = put_fos_compact(
                &rt_legacy.inner,
                &prefix,
                102,
                103,
                &["window=102-103-b-n1.parquet".into()],
                &[fos_row(((base_min + 2) * 60_000) as i64, "tg-1")],
            );
            let store_legacy = fake_store(&rt_legacy, &svc);
            let rep_legacy =
                log_compact(&store_legacy, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_legacy.errors.is_empty(), "{:?}", rep_legacy.errors);
            assert_eq!((rep_legacy.chunks, rep_legacy.deleted), (1, 2));
            let merged_key = rt_legacy
                .inner
                .bucket
                .borrow()
                .keys()
                .next()
                .unwrap()
                .clone();
            assert!(names_source(&merged_key, &legacy_key));
            assert!(names_source(&merged_key, &tagged_key));

            // Ignored untagged compact is never merged or deleted.
            let rt_ignored = StepBRt::new(now);
            seed_closed_kind_state(&rt_ignored.inner, LogKind::FosUsage, today, day, now);
            let ignored_key = format!("{prefix}compact=100-105-c2-n2.parquet");
            rt_ignored.inner.bucket.borrow_mut().insert(
                ignored_key.clone(),
                schema::to_parquet(
                    LogKind::FosUsage,
                    &[fos_row((base_min * 60_000) as i64, "ig-1")],
                )
                .unwrap(),
            );
            let partial_w = put_fos_window(&rt_ignored.inner, day, 102, 1);
            let (other_c, _) = put_fos_compact(
                &rt_ignored.inner,
                &prefix,
                200,
                201,
                &["window=200-201-b-n1.parquet".into()],
                &[fos_row(((base_min + 2) * 60_000) as i64, "ig-2")],
            );
            let store_ignored = fake_store(&rt_ignored, &svc);
            let rep_ignored =
                log_compact(&store_ignored, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_ignored.errors.is_empty(), "{:?}", rep_ignored.errors);
            assert_eq!(rep_ignored.chunks, 0);
            assert!(rt_ignored.inner.bucket.borrow().contains_key(&ignored_key));
            assert!(rt_ignored.inner.bucket.borrow().contains_key(&partial_w));
            assert!(rt_ignored.inner.bucket.borrow().contains_key(&other_c));

            // Post-merge tag collision guard blocks PUT when another listed object shares the tag.
            let rt_col = StepBRt::new(now);
            seed_closed_kind_state(&rt_col.inner, LogKind::FosUsage, today, day, now);
            let w0 = format!("{prefix}hour=00/window=100-101-same-n1.parquet");
            let w1_dup = format!("{prefix}hour=01/window=100-101-same-n1.parquet");
            let w2 = format!("{prefix}hour=00/window=102-103-other-n1.parquet");
            for (k, id) in [(&w0, "c0"), (&w1_dup, "c1"), (&w2, "c2")] {
                rt_col.inner.bucket.borrow_mut().insert(
                    k.clone(),
                    schema::to_parquet(
                        LogKind::FosUsage,
                        &[fos_row((base_min * 60_000) as i64, id)],
                    )
                    .unwrap(),
                );
            }
            let queue_key = format!("{QUEUE_PREFIX}fos_usage:{}", day_label(day));
            rt_col.inner.kv.borrow_mut().insert(
                queue_key,
                (1, json!({"keys": [w1_dup], "sizes": [1], "at": now})),
            );
            let store_col = fake_store(&rt_col, &svc);
            let rep_col =
                log_compact(&store_col, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(rep_col.chunks, 0);
            assert!(rt_col.put_keys.borrow().is_empty());
            assert!(
                rep_col
                    .errors
                    .iter()
                    .any(|e| e.starts_with("compact_tag_collision:")),
                "{:?}",
                rep_col.errors
            );

            // Two sources with identical file_name in the same chunk fail parse_compact_name guard.
            let rt_dup = StepBRt::new(now);
            seed_closed_kind_state(&rt_dup.inner, LogKind::FosUsage, today, day, now);
            for (k, id) in [(&w0, "d0"), (&w1_dup, "d1")] {
                rt_dup.inner.bucket.borrow_mut().insert(
                    k.clone(),
                    schema::to_parquet(
                        LogKind::FosUsage,
                        &[fos_row((base_min * 60_000) as i64, id)],
                    )
                    .unwrap(),
                );
            }
            let store_dup = fake_store(&rt_dup, &svc);
            let rep_dup =
                log_compact(&store_dup, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert_eq!(rep_dup.chunks, 0);
            assert!(rt_dup.put_keys.borrow().is_empty());
            assert!(
                rep_dup
                    .errors
                    .iter()
                    .any(|e| e.starts_with("compact_key_invalid:")),
                "{:?}",
                rep_dup.errors
            );
        }

        #[test]
        fn fos_usage_closed_day_already_coalesced_skips_queue_reads() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let svc = test_service();

            // Single compact with no windows or replaced compacts.
            let rt_one = StepBRt::new(now);
            seed_closed_kind_state(&rt_one.inner, LogKind::FosUsage, today, day, now);
            put_fos_compact(
                &rt_one.inner,
                &prefix,
                100,
                105,
                &["window=100-101-a-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "co-1")],
            );
            let store_one = fake_store(&rt_one, &svc);
            let rep_one =
                log_compact(&store_one, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_one.errors.is_empty(), "{:?}", rep_one.errors);
            assert_eq!(rep_one.chunks, 0);
            assert_eq!(rt_one.queue_reads.get(), 0);

            // Single compact plus one late window still does not read the queue.
            let rt_plus_one = StepBRt::new(now);
            seed_closed_kind_state(&rt_plus_one.inner, LogKind::FosUsage, today, day, now);
            put_fos_compact(
                &rt_plus_one.inner,
                &prefix,
                100,
                105,
                &["window=100-101-a-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "co-2")],
            );
            put_fos_window(&rt_plus_one.inner, day, base_min + 10, 9);
            let store_plus_one = fake_store(&rt_plus_one, &svc);
            let rep_plus_one =
                log_compact(&store_plus_one, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_plus_one.errors.is_empty(), "{:?}", rep_plus_one.errors);
            assert_eq!(rep_plus_one.chunks, 0);
            assert_eq!(rt_plus_one.queue_reads.get(), 0);
        }

        #[test]
        fn non_fos_usage_closed_days_and_fos_usage_open_days_skip_phase2_and_tier2() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let api_prefix = format!("processed/ops/api_telemetry/{}", day_folder_of(day));
            let svc = test_service();

            // Closed api_telemetry day with two compacts (and one replacing the other) is untouched.
            let rt_api = StepBRt::new(now);
            seed_closed_kind_state(&rt_api.inner, LogKind::ApiTelemetry, today, day, now);
            let api_row = |id: &str| {
                json!({
                    "timestamp": (base_min * 60_000) as i64,
                    "event_id": id,
                    "service_id": "svc",
                    "severity": "info",
                    "method": "GET",
                    "status_code": 200
                })
            };
            let (a1, _) = put_api_compact(
                &rt_api.inner,
                &api_prefix,
                100,
                101,
                &["window=100-101-a-n1.parquet".into()],
                &[api_row("a-1")],
            );
            let (a2, _) = put_api_compact(
                &rt_api.inner,
                &api_prefix,
                102,
                103,
                &["window=102-103-b-n1.parquet".into()],
                &[api_row("a-2")],
            );
            let (a3, _) = put_api_compact(
                &rt_api.inner,
                &api_prefix,
                100,
                103,
                std::slice::from_ref(&a1),
                &[api_row("a-1")],
            );
            let store_api = fake_store(&rt_api, &svc);
            let rep_api =
                log_compact(&store_api, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_api.errors.is_empty(), "{:?}", rep_api.errors);
            assert_eq!(rep_api.chunks, 0);
            assert_eq!(rep_api.deleted, 0);
            assert_eq!(rt_api.queue_reads.get(), 0);
            assert!(rt_api.inner.bucket.borrow().contains_key(&a1));
            assert!(rt_api.inner.bucket.borrow().contains_key(&a2));
            assert!(rt_api.inner.bucket.borrow().contains_key(&a3));

            // Open fos_usage day with two compacts (and one replacing the other) skips Phase 2 and Tier 2.
            let open_prefix = format!("processed/ops/fos_usage/{}", day_folder_of(today));
            let rt_open = StepBRt::new(now);
            seed_fos_state_checked_other_kinds(&rt_open.inner, today, now);
            let (o1, _) = put_fos_compact(
                &rt_open.inner,
                &open_prefix,
                100,
                101,
                &["window=100-101-a-n1.parquet".into()],
                &[fos_row(today * DAY_S * 1000, "o-1")],
            );
            let (o2, _) = put_fos_compact(
                &rt_open.inner,
                &open_prefix,
                102,
                103,
                &["window=102-103-b-n1.parquet".into()],
                &[fos_row(today * DAY_S * 1000 + 1, "o-2")],
            );
            let (o3, _) = put_fos_compact(
                &rt_open.inner,
                &open_prefix,
                100,
                103,
                std::slice::from_ref(&o1),
                &[fos_row(today * DAY_S * 1000, "o-1")],
            );
            let store_open = fake_store(&rt_open, &svc);
            let rep_open =
                log_compact(&store_open, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_open.errors.is_empty(), "{:?}", rep_open.errors);
            assert_eq!(rep_open.chunks, 0);
            assert_eq!(rep_open.deleted, 0);
            assert_eq!(rt_open.queue_reads.get(), 0);
            assert!(rt_open.inner.bucket.borrow().contains_key(&o1));
            assert!(rt_open.inner.bucket.borrow().contains_key(&o2));
            assert!(rt_open.inner.bucket.borrow().contains_key(&o3));

            // Open cron_runs day with two compacts (and one replacing the other) skips Phase 2 and Tier 2.
            let cron_open_prefix = format!("processed/ops/cron_runs/{}", day_folder_of(today));
            let rt_cron_open = StepBRt::new(now);
            let mut done = serde_json::Map::new();
            let mut checked = serde_json::Map::new();
            for k in LogKind::ALL {
                done.insert(k.as_str().into(), json!(today - 1));
                for d in (today - 2)..today {
                    checked.insert(format!("{}:{}", k.as_str(), day_label(d)), json!(now));
                }
                let at = if k == LogKind::CronRuns {
                    now - OPEN_DAY_INTERVAL_S as u64
                } else {
                    now
                };
                checked.insert(format!("{}:{}", k.as_str(), day_label(today)), json!(at));
            }
            rt_cron_open.inner.kv.borrow_mut().insert(
                STATE_KEY.into(),
                (1, json!({"done": done, "checked": checked})),
            );
            let cron_row = |ts: i64, id: &str| {
                json!({
                    "timestamp": ts,
                    "event_id": id,
                    "service_id": "svc",
                    "severity": "info",
                    "cron_kind": "ingest",
                    "outcome": "ok"
                })
            };
            let (co1, _) = put_cron_compact(
                &rt_cron_open.inner,
                &cron_open_prefix,
                100,
                101,
                &["window=100-101-a-n1.parquet".into()],
                &[cron_row(today * DAY_S * 1000, "co-1")],
            );
            let (co2, _) = put_cron_compact(
                &rt_cron_open.inner,
                &cron_open_prefix,
                102,
                103,
                &["window=102-103-b-n1.parquet".into()],
                &[cron_row(today * DAY_S * 1000 + 1, "co-2")],
            );
            let (co3, _) = put_cron_compact(
                &rt_cron_open.inner,
                &cron_open_prefix,
                100,
                103,
                std::slice::from_ref(&co1),
                &[cron_row(today * DAY_S * 1000, "co-1")],
            );
            let store_cron_open = fake_store(&rt_cron_open, &svc);
            let rep_cron_open = log_compact(
                &store_cron_open,
                "ck",
                &OperationalLogSettings::default(),
                3,
            )
            .unwrap();
            assert!(
                rep_cron_open.errors.is_empty(),
                "{:?}",
                rep_cron_open.errors
            );
            assert_eq!(rep_cron_open.chunks, 0);
            assert_eq!(rep_cron_open.deleted, 0);
            assert_eq!(rt_cron_open.queue_reads.get(), 0);
            assert!(rt_cron_open.inner.bucket.borrow().contains_key(&co1));
            assert!(rt_cron_open.inner.bucket.borrow().contains_key(&co2));
            assert!(rt_cron_open.inner.bucket.borrow().contains_key(&co3));
        }

        #[test]
        fn cron_runs_closed_day_merges_compacts_in_phase2() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/cron_runs/{}", day_folder_of(day));
            let svc = test_service();
            let cron_row = |ts: i64, id: &str| {
                json!({
                    "timestamp": ts,
                    "event_id": id,
                    "service_id": "svc",
                    "severity": "info",
                    "cron_kind": "ingest",
                    "outcome": "ok"
                })
            };

            let rt = StepBRt::new(now);
            seed_closed_kind_state(&rt.inner, LogKind::CronRuns, today, day, now);
            let (c1, _) = put_cron_compact(
                &rt.inner,
                &prefix,
                100,
                120,
                &["window=100-101-a-n1.parquet".into()],
                &[cron_row((base_min * 60_000) as i64, "cr-1")],
            );
            let (c2, _) = put_cron_compact(
                &rt.inner,
                &prefix,
                121,
                140,
                &["window=121-122-b-n1.parquet".into()],
                &[cron_row(((base_min + 1) * 60_000) as i64, "cr-2")],
            );
            let store = fake_store(&rt, &svc);
            let rep = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep.errors.is_empty(), "{:?}", rep.errors);
            assert_eq!(
                (rep.chunks, rep.sources, rep.rows, rep.deleted),
                (1, 2, 2, 2)
            );
            let remaining: Vec<String> = rt.inner.bucket.borrow().keys().cloned().collect();
            assert_eq!(remaining.len(), 1);
            assert!(names_source(&remaining[0], &c1));
            assert!(names_source(&remaining[0], &c2));
        }

        #[test]
        fn fos_usage_closed_day_revisit_coalesces_two_late_windows_into_existing_compact() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let prefix = format!("processed/ops/fos_usage/{}", day_folder_of(day));
            let svc = test_service();

            let rt = StepBRt::new(now);
            let mut done = serde_json::Map::new();
            let mut checked = serde_json::Map::new();
            for k in LogKind::ALL {
                done.insert(k.as_str().into(), json!(today - 1));
                for d in (today - 2)..=today {
                    let at = if k == LogKind::FosUsage && d == day {
                        now - REVISIT_INTERVAL_S as u64
                    } else {
                        now
                    };
                    checked.insert(format!("{}:{}", k.as_str(), day_label(d)), json!(at));
                }
            }
            rt.inner.kv.borrow_mut().insert(
                STATE_KEY.into(),
                (1, json!({"done": done, "checked": checked})),
            );
            put_fos_compact(
                &rt.inner,
                &prefix,
                base_min,
                base_min + 2,
                &["window=100-101-a-n1.parquet".into()],
                &[fos_row((base_min * 60_000) as i64, "rv-old")],
            );
            put_fos_window(&rt.inner, day, base_min + 10, 1);
            put_fos_window(&rt.inner, day, base_min + 12, 2);

            let store = fake_store(&rt, &svc);
            let rep = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep.errors.is_empty(), "{:?}", rep.errors);
            // Chunk 1 compacts the 2 late windows; chunk 2 coalesces the new compact with the existing one.
            assert_eq!((rep.chunks, rep.deleted), (2, 4));
            let remaining: Vec<String> = rt.inner.bucket.borrow().keys().cloned().collect();
            assert_eq!(remaining.len(), 1);
            let parsed = parse_compact_name(&remaining[0]).unwrap();
            assert_eq!(
                (parsed.a, parsed.b, parsed.sources, parsed.rows),
                (base_min, base_min + 12, 2, 3)
            );
        }

        struct MidChunkStopRt {
            inner: StepBRt,
            elapsed: Cell<std::time::Duration>,
            vcpu_ms: Cell<u64>,
            trip_wall_after: Option<usize>,
            trip_heap_after: Option<usize>,
            trip_linear_after: Option<usize>,
            trip_vcpu_after: Option<usize>,
            set_remaining_on_trip: Option<u32>,
        }

        impl MidChunkStopRt {
            fn new(now: u64) -> Self {
                Self {
                    inner: StepBRt::new(now),
                    elapsed: Cell::new(std::time::Duration::ZERO),
                    vcpu_ms: Cell::new(0),
                    trip_wall_after: None,
                    trip_heap_after: None,
                    trip_linear_after: None,
                    trip_vcpu_after: None,
                    set_remaining_on_trip: None,
                }
            }
        }

        impl SetupStores for MidChunkStopRt {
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

        impl Runtime for MidChunkStopRt {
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
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_elapsed(&self, _started: Instant) -> std::time::Duration {
                self.elapsed.get()
            }
            fn vcpu_ms(&self) -> u64 {
                self.vcpu_ms.get()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.inner.heap_mib()
            }
            fn linear_memory_high_water_bytes(&self) -> Option<u64> {
                self.inner.inner.linear_memory_high_water_bytes()
            }
            fn usage_agg(&self) -> Option<&crate::telemetry::usage::UsageAgg> {
                self.inner.usage_agg()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.inner.admin_cas(key, generation, value)
            }
            fn kv_delete(&self, key: &str) -> Result<(), String> {
                self.inner.kv_delete(key)
            }
            fn kv_list(&self, p: &str, c: Option<&str>, l: u32) -> Result<KvPage, String> {
                self.inner.kv_list(p, c, l)
            }
            fn admin_fos(&self, r: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(r)
            }
            fn admin_cdn_get(
                &self,
                sid: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let res = self
                    .inner
                    .admin_cdn_get(sid, key, cdn_key, max_bytes, timeout);
                let count = self.inner.get_keys.borrow().len();
                let mut tripped = false;
                if self.trip_wall_after == Some(count) {
                    self.elapsed.set(WALL_STOP);
                    tripped = true;
                }
                if self.trip_heap_after == Some(count) {
                    self.inner.inner.heap_mib.set(Some(HEAP_STOP_MIB));
                    tripped = true;
                }
                if self.trip_linear_after == Some(count) {
                    self.inner
                        .inner
                        .linear_memory_high_water_bytes
                        .set(Some(LINEAR_MEMORY_STOP_BYTES));
                    tripped = true;
                }
                if self.trip_vcpu_after == Some(count) {
                    self.vcpu_ms.set(VCPU_STOP_MS);
                    tripped = true;
                }
                if tripped {
                    if let Some(rem) = self.set_remaining_on_trip {
                        self.inner.inner.remaining.set(rem);
                    }
                }
                res
            }
            fn core_cache_lookup(&self, k: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                self.inner.core_cache_lookup(k)
            }
            fn core_cache_replace(
                &self,
                k: &str,
                s: &[&str],
                t: std::time::Duration,
                u: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.inner.core_cache_replace(k, s, t, u)
            }
        }

        #[test]
        fn compact_day_mid_chunk_wall_time_stop_flushes_fetched_prefix_when_at_least_two() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let svc = test_service();

            // k = 2 before w2 read: flushes [w0, w1] and leaves w2..w4 untouched.
            let mut rt = MidChunkStopRt::new(now);
            rt.trip_wall_after = Some(2);
            seed_closed_kind_state(&rt.inner.inner, LogKind::FosUsage, today, day, now);
            let windows: Vec<String> = (0..5)
                .map(|i| put_fos_window(&rt.inner.inner, day, base_min + i * 2, i as usize))
                .collect();
            let store = fake_store(&rt, &svc);
            let rep = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep.errors.is_empty(), "{:?}", rep.errors);
            assert_eq!(rep.stopped, Some("wall_time"));
            assert!(rep.more_pending);
            assert_eq!(
                (rep.chunks, rep.sources, rep.rows, rep.deleted),
                (1, 2, 2, 2)
            );
            assert_eq!(rt.inner.get_keys.borrow().len(), 2);
            let bucket = rt.inner.inner.bucket.borrow();
            assert_eq!(bucket.len(), 4);
            let compact = bucket.keys().find(|k| k.contains("/compact=")).unwrap();
            let parsed = parse_compact_name(compact).unwrap();
            assert_eq!(
                (parsed.a, parsed.b, parsed.sources, parsed.rows),
                (base_min, base_min + 2, 2, 2)
            );
            assert!(names_source(compact, &windows[0]));
            assert!(names_source(compact, &windows[1]));
            assert!(!names_source(compact, &windows[2]));
            for w in &windows[2..] {
                assert!(bucket.contains_key(w), "expected untouched {w}");
            }
            let state: State =
                serde_json::from_value(rt.inner.inner.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state.done.get("fos_usage"), Some(&(day - 1)));

            // k = 1 before w1 read: does not write a 1-file compact.
            let mut rt_one = MidChunkStopRt::new(now);
            rt_one.trip_wall_after = Some(1);
            seed_closed_kind_state(&rt_one.inner.inner, LogKind::FosUsage, today, day, now);
            for i in 0..5 {
                put_fos_window(&rt_one.inner.inner, day, base_min + i * 2, i as usize);
            }
            let store_one = fake_store(&rt_one, &svc);
            let rep_one =
                log_compact(&store_one, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_one.errors.is_empty(), "{:?}", rep_one.errors);
            assert_eq!(rep_one.stopped, Some("wall_time"));
            assert!(rep_one.more_pending);
            assert_eq!(
                (rep_one.chunks, rep_one.sources, rep_one.deleted),
                (0, 0, 0)
            );
            assert!(rt_one.inner.put_keys.borrow().is_empty());
            assert_eq!(rt_one.inner.inner.bucket.borrow().len(), 5);

            // k = 2 without room(2): does not flush past caller reserve.
            let mut rt_tight = MidChunkStopRt::new(now);
            rt_tight.trip_wall_after = Some(2);
            rt_tight.set_remaining_on_trip = Some(4);
            seed_closed_kind_state(&rt_tight.inner.inner, LogKind::FosUsage, today, day, now);
            for i in 0..5 {
                put_fos_window(&rt_tight.inner.inner, day, base_min + i * 2, i as usize);
            }
            let store_tight = fake_store(&rt_tight, &svc);
            let rep_tight =
                log_compact(&store_tight, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_tight.errors.is_empty(), "{:?}", rep_tight.errors);
            assert_eq!(rep_tight.stopped, Some("wall_time"));
            assert!(rep_tight.more_pending);
            assert_eq!(
                (rep_tight.chunks, rep_tight.sources, rep_tight.deleted),
                (0, 0, 0)
            );
            assert!(rt_tight.inner.put_keys.borrow().is_empty());
            assert_eq!(rt_tight.inner.inner.remaining.get(), 4);
            assert_eq!(rt_tight.inner.inner.bucket.borrow().len(), 5);
        }

        #[test]
        fn compact_day_mid_chunk_heap_stop_drops_last_read_and_flushes_prior_sources() {
            let today = 20_000i64;
            let day = today - 1;
            let now = (today * DAY_S + 8 * 3600) as u64;
            let base_min = (day * DAY_S) as u64 / 60;
            let svc = test_service();

            // Heap spike during w2 read: drops w2 rows and flushes [w0, w1].
            let mut rt = MidChunkStopRt::new(now);
            rt.trip_heap_after = Some(3);
            seed_closed_kind_state(&rt.inner.inner, LogKind::FosUsage, today, day, now);
            let windows: Vec<String> = (0..5)
                .map(|i| put_fos_window(&rt.inner.inner, day, base_min + i * 2, i as usize))
                .collect();
            let store = fake_store(&rt, &svc);
            let rep = log_compact(&store, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep.errors.is_empty(), "{:?}", rep.errors);
            assert_eq!(rep.stopped, Some("heap"));
            assert!(rep.more_pending);
            assert_eq!(
                (rep.chunks, rep.sources, rep.rows, rep.deleted),
                (1, 2, 2, 2)
            );
            assert_eq!(rt.inner.get_keys.borrow().len(), 3);
            let bucket = rt.inner.inner.bucket.borrow();
            assert_eq!(bucket.len(), 4);
            let compact = bucket.keys().find(|k| k.contains("/compact=")).unwrap();
            assert!(names_source(compact, &windows[0]));
            assert!(names_source(compact, &windows[1]));
            assert!(!names_source(compact, &windows[2]));
            for w in &windows[2..] {
                assert!(bucket.contains_key(w), "expected untouched {w}");
            }
            let state: State =
                serde_json::from_value(rt.inner.inner.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            assert_eq!(state.done.get("fos_usage"), Some(&(day - 1)));

            // Heap spike during w1 read: dropping w1 leaves 1 file, so no compact is written.
            let mut rt_one = MidChunkStopRt::new(now);
            rt_one.trip_heap_after = Some(2);
            seed_closed_kind_state(&rt_one.inner.inner, LogKind::FosUsage, today, day, now);
            for i in 0..5 {
                put_fos_window(&rt_one.inner.inner, day, base_min + i * 2, i as usize);
            }
            let store_one = fake_store(&rt_one, &svc);
            let rep_one =
                log_compact(&store_one, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_one.errors.is_empty(), "{:?}", rep_one.errors);
            assert_eq!(rep_one.stopped, Some("heap"));
            assert!(rep_one.more_pending);
            assert_eq!(
                (rep_one.chunks, rep_one.sources, rep_one.deleted),
                (0, 0, 0)
            );
            assert!(rt_one.inner.put_keys.borrow().is_empty());
            assert_eq!(rt_one.inner.inner.bucket.borrow().len(), 5);

            // Linear-memory spike during w2 read is still caught even if vcpu_ms also trips.
            let mut rt_lin = MidChunkStopRt::new(now);
            rt_lin.trip_linear_after = Some(3);
            rt_lin.trip_vcpu_after = Some(3);
            seed_closed_kind_state(&rt_lin.inner.inner, LogKind::FosUsage, today, day, now);
            let lin_windows: Vec<String> = (0..5)
                .map(|i| put_fos_window(&rt_lin.inner.inner, day, base_min + i * 2, i as usize))
                .collect();
            let store_lin = fake_store(&rt_lin, &svc);
            let rep_lin =
                log_compact(&store_lin, "ck", &OperationalLogSettings::default(), 3).unwrap();
            assert!(rep_lin.errors.is_empty(), "{:?}", rep_lin.errors);
            assert_eq!(rep_lin.stopped, Some("heap"));
            assert!(rep_lin.more_pending);
            assert_eq!(
                (
                    rep_lin.chunks,
                    rep_lin.sources,
                    rep_lin.rows,
                    rep_lin.deleted
                ),
                (1, 2, 2, 2)
            );
            assert_eq!(rt_lin.inner.get_keys.borrow().len(), 3);
            let lin_bucket = rt_lin.inner.inner.bucket.borrow();
            let lin_compact = lin_bucket.keys().find(|k| k.contains("/compact=")).unwrap();
            assert!(names_source(lin_compact, &lin_windows[0]));
            assert!(names_source(lin_compact, &lin_windows[1]));
            assert!(!names_source(lin_compact, &lin_windows[2]));
        }
    }
}
