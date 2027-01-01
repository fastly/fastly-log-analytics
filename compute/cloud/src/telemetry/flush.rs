//! `log_flush`: archives unflushed operational rows to `processed/ops/{kind}/` Parquet files.
//!
//! One global cursor (`logs:cursor:{sid}`) tracks the scan watermark, pending buckets, the
//! flush lease, and any in-flight transaction (`active_txn`). Claiming the lease and saving
//! `active_txn` happen in a single cursor CAS; step 6 clears both atomically.

use super::{
    audit_event_id, auth_audit_row, bucket_key, outbox_bucket, outbox_bucket_start, outbox_stem,
    schema, svc_audit_row, LogKind, OperationalLogSettings, LOG_SHARDS, MAX_SCAN_MIN,
    OUTBOX_BUCKET_S,
};
use crate::{
    admin::{FosRequest, Record},
    ingest::hour_dir,
    shell::{cache_ops_remaining, Runtime},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

#[cfg(test)]
mod tests;

pub const WALL_STOP: Duration = Duration::from_secs(40);
pub const LEASE_SECONDS: u64 = 120;
/// Minutes a Core Cache bucket can live (24 h TTL).
pub const EXPIRY_MIN: u64 = 1440;
/// Closed outbox batch keys waiting before a flush notes `logq_depth_high`: two hours of
/// 2-minute buckets. A quiet service lets about an hour (the default `flush_max_age_s`) build
/// up before the flush is due, so only twice that means the flush is not keeping up.
pub const OUTBOX_WARN_DEPTH: usize = 60;
/// Newest `audit:<seq>` keys kept regardless of age.
pub const AUDIT_KEEP: usize = 50;
pub const SVC_OUTBOX_KEEP: usize = 50;
const FIXED_CALLS: u32 = 8;
/// Cursor and outbox-list reads spent before a due flush is admitted.
const PRECHECK_CALLS: u32 = 2;
/// Calls a due flush needs once admitted.
pub const FLUSH_MIN_CALLS: u32 = FIXED_CALLS + 1;
/// Calls a due flush needs from its start, pre-check reads included.
pub const FLUSH_TICK_CALLS: u32 = PRECHECK_CALLS + FLUSH_MIN_CALLS;
const MAX_GROUPS: usize = 10;
/// Calls a fresh transaction spends after `collect`, besides one PUT per file group,
/// one delete per outbox key and the conditional [`SVC_TRIM_CALLS`]: the cursor claim CAS
/// (`admin_cas_gen`), the fallback cursor GET when `admin_cas_gen` returns no generation, and
/// the commit cursor CAS.
const POST_COLLECT_CALLS: u32 = 3;
/// The svc audit outbox trim's read and CAS, spent only when the transaction archived svc rows.
const SVC_TRIM_CALLS: u32 = 2;
/// Bucket bodies a scan keeps in memory for `collect`, so a bucket found and archived by the
/// same flush costs one lookup, not two.
const SCAN_KEEP_BYTES: usize = 16 << 20;
/// Core Cache operations a flush leaves for its caller: up to four telemetry bucket replaces,
/// the status-cache purge and the schedule release, plus headroom so `sdk.rs`'s `kv_coord_put`
/// guard (`cache_ops + 2 < CACHE_OP_BUDGET`) still persists `logs:cursor:` dead generations and
/// `cron:state` coordination within the 56-op soft budget (hard limit 64).
pub const FLUSH_CACHE_RESERVE: u32 = 10;
/// Bucket reads a scan leaves for `collect` when nothing looks due yet.
const COLLECT_MIN_OPS: u32 = 6;
/// Bucket reads a scan leaves for `collect` when the pending rows already look due.
const COLLECT_DUE_OPS: u32 = 42;
/// Rows held in memory by one flush; later sources stay pending for the next one.
const MAX_COLLECT_ROWS: usize = 5_000;
/// Closed outbox buckets required to trigger a periodic flush before `flush_max_age_s` (~10 min
/// at `OUTBOX_BUCKET_S = 300`, while a single `cron_runs` row from a flush still does not
/// self-trigger the next flush).
const OUTBOX_DUE_BATCH: usize = 2;
/// Maximum closed outbox buckets drained in one flush so backlogs still catch up quickly.
const MAX_OUTBOX_BATCH: usize = 8;
/// Expanded outbox drain limit when group count, call budget, KV budget, and cache budget have headroom.
const MAX_OUTBOX_BATCH_BURST: usize = 16;
/// Maximum contiguous `audit:<seq>` keys prefetched per `admin_get_many` call inside `collect`.
const AUTH_PREFETCH_BATCH: usize = 8;
pub const FLUSH_VCPU_SOFT_MS: u64 = 700;
/// Cursor entries held in KV; scanning pauses at the cap (cache TTL still bounds data loss and
/// expiry is counted) so a stalled flush cannot grow the cursor value without bound.
const MAX_PENDING_ENTRIES: usize = 1_000;
const KV_PAGE: u32 = 1000;
const MAX_SVC_ENTRIES: u64 = 200;
const FOS_PUT_TIMEOUT: Duration = Duration::from_secs(30);
const CURSOR_PREFIX: &str = "logs:cursor:";
const STALE_CONFIRMATION_ERR: &str = "admin_state_confirmation_stale";
const OUTBOX_HINT_PREFIX: &str = "fla:flush:outbox_hint:v1:";
const OUTBOX_HINT_SURROGATE: &str = "fla-flush-hint";
const CACHE_KINDS: [LogKind; 3] = [
    LogKind::FosUsage,
    LogKind::ApiTelemetry,
    LogKind::PlatformErrors,
];

/// `(kind, epoch_min, shard, rows, sid)`. The first three elements are what `read_live` reads.
pub type Entry = (String, u64, u32, u64, String);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Pending {
    pub rows: u64,
    pub oldest_min: Option<u64>,
    pub nonempty: Vec<Entry>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Cursor {
    pub scan_min: u64,
    pub cache_min: u64,
    pub purged_hour: u64,
    pub pending: Pending,
    pub audit_seq: Option<u64>,
    pub svc_outbox_archived: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_last_base: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_zero_anchor: Option<String>,
    #[serde(default)]
    pub svc_zero_virtual_base: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_kv_archived: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_rebased_base: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_archived_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_head_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_prefix_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_trimmed_base: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub svc_trimmed_prefix_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_svc_flush_s: Option<u64>,
    pub last_flush_s: u64,
    pub expired: u64,
    pub dropped: u64,
    pub global_end: u64,
    /// Last committed flush transaction id.
    pub txn_id: String,
    /// `(kind, epoch_hour, sid)` flushed hours whose Core Cache surrogate key is not yet purged.
    pub purge_due: Vec<(String, u64, String)>,
    /// The last flush left sources it could not read within its call, cache-op or size bounds;
    /// the next one is due without waiting for `flush_min_interval_s`.
    pub behind: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_txn: Option<PendingTxn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease_owner: Option<String>,
    #[serde(default)]
    lease_expires_at: u64,
}

impl Pending {
    fn recompute(&mut self) {
        self.rows = self.nonempty.iter().map(|entry| entry.3).sum();
        self.oldest_min = self.nonempty.iter().map(|entry| entry.1).min();
    }
}

impl Cursor {
    fn is_lease_held(&self, now: u64) -> bool {
        self.lease_expires_at > now
    }

    fn advance_cache_min(&mut self) {
        self.pending.recompute();
        let bound = self
            .pending
            .oldest_min
            .map_or(self.scan_min, |oldest| oldest.saturating_sub(1));
        self.cache_min = self.cache_min.max(bound);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Notes {
    expired: u64,
    dropped: u64,
    outbox_depth: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct PendingTxn {
    txn_id: String,
    start_min: u64,
    buckets: Vec<Entry>,
    outbox_keys: Vec<String>,
    auth_keys: Vec<String>,
    svc_range: (u64, u64),
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_virtual_base: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_zero_anchor: Option<String>,
    #[serde(default)]
    svc_zero_virtual_base: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_observed_base: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_kv_archived: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_archived_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_head_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_prefix_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_trimmed_base: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_trimmed_prefix_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    svc_planned_trim: Option<usize>,
    #[serde(default)]
    svc_caught_up: bool,
    #[serde(default)]
    left: bool,
    notes: Notes,
    outputs: Vec<String>,
    created_at: u64,
    gc_next: usize,
    /// Only transactions built before `cron_ticks` retired carry its rows; new ones leave this
    /// false, so resuming an old one rebuilds the same files.
    keep_idle: bool,
    note_ms: i64,
}

pub struct FlushTarget<'a> {
    pub region: &'a str,
    pub bucket: &'a str,
    pub access_key: &'a str,
    pub secret_key: &'a str,
    /// `{fos_prefix}processed/ops/`
    pub ops_prefix: &'a str,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FlushStatus {
    #[default]
    Unprovisioned,
    NotDue,
    /// Another executor holds the lease.
    Busy,
    /// Not enough backend calls left for a bounded transaction.
    Deferred,
    /// Wall-time limit reached; the manifest stays uncommitted for the next tick.
    Stopped,
    /// A committed transaction's cleanup could not finish.
    GcPending,
    Committed,
}

#[derive(Debug, Default, PartialEq)]
pub struct FlushReport {
    pub status: FlushStatus,
    pub busy_reason: Option<&'static str>,
    pub lookups: u64,
    pub scanned_minutes: u64,
    pub rows: u64,
    pub files: u64,
    pub bytes_written: u64,
    pub purged: u32,
    pub outbox_depth: u64,
    pub oldest_pending_s: Option<u64>,
    /// A committed flush that left sources unread: the next one is due at once.
    pub behind: bool,
    /// When the next periodic flush becomes due, if computable without another scan.
    pub next_due_at: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ClearError {
    Busy,
    ScanBehind,
    Failed(String),
}

fn cursor_key(sid: &str) -> String {
    format!("{CURSOR_PREFIX}{sid}")
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct OutboxHint {
    listed_at: u64,
    depth: u64,
    oldest_s: Option<u64>,
}

fn outbox_hint_key(sid: &str) -> String {
    format!("{OUTBOX_HINT_PREFIX}{sid}")
}

fn outbox_poll_s(depth: u64) -> u64 {
    if depth == 0 {
        960
    } else {
        180
    }
}

fn read_outbox_hint(runtime: &impl Runtime, sid: &str) -> Option<OutboxHint> {
    let (body, _) = runtime.core_cache_lookup(&outbox_hint_key(sid)).ok()??;
    serde_json::from_slice(&body).ok()
}

fn store_outbox_hint(runtime: &impl Runtime, sid: &str, hint: &OutboxHint, ttl_s: u32) {
    if ttl_s == 0 {
        return;
    }
    if let Ok(body) = serde_json::to_vec(hint) {
        let _ = runtime.core_cache_put(
            &outbox_hint_key(sid),
            &[OUTBOX_HINT_SURROGATE],
            Duration::from_secs(u64::from(ttl_s)),
            body,
            Vec::new(),
        );
    }
}

fn parse_cursor(record: &Option<Record>) -> Result<Cursor, String> {
    match record {
        None => Ok(Cursor::default()),
        Some(record) => Cursor::deserialize(&record.value)
            .map_err(|err| format!("cursor_deserialize_failed:{err}")),
    }
}

fn to_value<T: Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap_or(Value::Null)
}

fn over_wall_time(runtime: &impl Runtime, started: Instant) -> bool {
    runtime.admin_elapsed(started) >= WALL_STOP
}

fn list_keys(
    runtime: &impl Runtime,
    prefix: &str,
    max_pages: usize,
) -> Result<(Vec<String>, bool), String> {
    let mut keys = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..max_pages {
        let page = runtime.kv_list(prefix, cursor.as_deref(), KV_PAGE)?;
        keys.extend(page.keys);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok((keys, false)),
        }
    }
    Ok((keys, true))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScanStop {
    /// Reached the last closed minute or the `MAX_SCAN_MIN` bound.
    Done,
    /// The next whole minute would exceed the Core Cache operation budget.
    Budget,
    PendingCap,
    Error,
}

/// Bucket bodies read by this execution's scan, by bucket key.
#[derive(Default)]
struct Kept {
    bodies: BTreeMap<String, Vec<u8>>,
    bytes: usize,
}

struct Scanned {
    lookups: u64,
    minutes: u64,
    stop: ScanStop,
}

/// Scans whole closed minutes `(scan_min, now_min − 2]` for `kinds`, at most `MAX_SCAN_MIN` of
/// them and at most `budget` lookups. Minutes older than the cache TTL are counted as expired.
/// Every stop persists only fully scanned minutes, so the next run resumes after them.
fn scan(
    runtime: &impl Runtime,
    sid: &str,
    cursor: &mut Cursor,
    kinds: &[LogKind],
    budget: u32,
    kept: &mut Kept,
) -> Scanned {
    let now_min = runtime.now() / 60;
    let closed_end = now_min.saturating_sub(2);
    if cursor.scan_min >= closed_end {
        return Scanned {
            lookups: 0,
            minutes: 0,
            stop: ScanStop::Done,
        };
    }
    let mut first = cursor.scan_min + 1;
    let floor = now_min.saturating_sub(EXPIRY_MIN);
    if first < floor {
        cursor.expired += floor - first;
        first = floor;
    }
    let last = closed_end.min(first + MAX_SCAN_MIN - 1);
    let vcpu_start = runtime.vcpu_ms();
    let mut lookups = 0;
    let stopped = |cursor: &mut Cursor, minute: u64, lookups: u64, stop: ScanStop| {
        cursor.scan_min = minute - 1;
        cursor.advance_cache_min();
        Scanned {
            lookups,
            minutes: minute - first,
            stop,
        }
    };
    for minute in first..=last {
        if cursor.pending.nonempty.len() >= MAX_PENDING_ENTRIES {
            return stopped(cursor, minute, lookups, ScanStop::PendingCap);
        }
        let mut sids = vec![sid];
        if minute <= cursor.global_end && sid != "global" {
            sids.push("global");
        }
        let cost = (sids.len() * kinds.len()) as u64 * u64::from(LOG_SHARDS);
        if lookups + cost > u64::from(budget)
            || (!kept.bodies.is_empty()
                && runtime.vcpu_ms().saturating_sub(vcpu_start) >= FLUSH_VCPU_SOFT_MS)
        {
            return stopped(cursor, minute, lookups, ScanStop::Budget);
        }
        let before = cursor.pending.nonempty.len();
        for bucket_sid in sids {
            for kind in kinds {
                for shard in 0..LOG_SHARDS {
                    lookups += 1;
                    let key = bucket_key(*kind, bucket_sid, minute, shard);
                    match runtime.core_cache_lookup(&key) {
                        Ok(Some((body, meta))) if !body.is_empty() => {
                            let meta: Value = serde_json::from_slice(&meta).unwrap_or(Value::Null);
                            let count = meta["count"]
                                .as_u64()
                                .unwrap_or_else(|| body.split(|b| *b == b'\n').count() as u64);
                            if kept.bytes + body.len() <= SCAN_KEEP_BYTES {
                                kept.bytes += body.len();
                                kept.bodies.insert(key.clone(), body);
                            }
                            cursor.dropped += meta["dropped"].as_u64().unwrap_or(0);
                            cursor.pending.nonempty.push((
                                kind.as_str().into(),
                                minute,
                                shard,
                                count,
                                bucket_sid.into(),
                            ));
                        }
                        Ok(_) => {}
                        Err(_) => {
                            // Entries found earlier in this partial minute are rescanned later.
                            cursor.pending.nonempty.truncate(before);
                            return stopped(cursor, minute, lookups, ScanStop::Error);
                        }
                    }
                }
            }
        }
    }
    cursor.scan_min = last;
    cursor.advance_cache_min();
    Scanned {
        lookups,
        minutes: last - first + 1,
        stop: ScanStop::Done,
    }
}

/// The bucket of an outbox key the flush may take: one closed at least a whole bucket ago.
/// KV has no conditional delete, so a writer that read a key before the flush did must have
/// finished its CAS before the flush reads it. Writers recompute the bucket per attempt and an
/// execution lasts at most 60 s, so a key untouched for a full `OUTBOX_BUCKET_S` bucket is final,
/// which also covers KV's cross-POP propagation delay.
fn closed_bucket(key: &str, sid: &str, now: u64) -> Option<u64> {
    outbox_bucket(key, sid)
        .filter(|bucket| *bucket < outbox_bucket_start(now).saturating_sub(OUTBOX_BUCKET_S))
}

/// Closed outbox keys from a sorted listing, excluding `skip`.
fn closed_outbox(keys: Vec<String>, sid: &str, now: u64, skip: &BTreeSet<String>) -> Vec<String> {
    keys.into_iter()
        .filter(|key| closed_bucket(key, sid, now).is_some() && !skip.contains(key))
        .collect()
}

struct Due {
    due: bool,
    oldest_s: Option<u64>,
}

fn check_due(
    cursor: &Cursor,
    outbox: &[String],
    sid: &str,
    now: u64,
    settings: &OperationalLogSettings,
    manual: bool,
) -> Due {
    let rows = cursor.pending.rows + outbox.len() as u64;
    let oldest_s = cursor
        .pending
        .oldest_min
        .map(|minute| minute.saturating_mul(60))
        .into_iter()
        .chain(outbox.iter().filter_map(|key| outbox_bucket(key, sid)))
        .min();
    if rows == 0 && !cursor.behind {
        return Due {
            due: false,
            oldest_s,
        };
    }
    if manual {
        return Due {
            due: true,
            oldest_s,
        };
    }
    // A flush that could not read everything in one execution must not wait out the floor,
    // or a steady production rate outruns one transaction per interval.
    let floor_passed = cursor.behind
        || now.saturating_sub(cursor.last_flush_s) >= settings.flush_min_interval_s.into();
    let aged = oldest_s
        .is_some_and(|oldest| now.saturating_sub(oldest) >= u64::from(settings.flush_max_age_s));
    // Wait for `OUTBOX_DUE_BATCH` closed buckets (or `flush_max_age_s`) so a single
    // `cron_runs` row written by a flush does not trigger another flush every `flush_min_interval_s`.
    let closed_outbox = outbox.len() >= OUTBOX_DUE_BATCH;
    Due {
        due: floor_passed
            && (cursor.behind || closed_outbox || rows >= settings.flush_max_rows.into() || aged),
        oldest_s,
    }
}

#[derive(Clone, Debug)]
enum SourceId {
    Bucket(Entry),
    Outbox(String),
    Auth(String),
    Svc(u64, u64),
}

type LogRow = (LogKind, Value);

pub(crate) fn svc_entry_anchor(entry: &Value) -> String {
    let canonical = json!([
        entry.get("at"),
        entry.get("event"),
        entry.get("actor"),
        entry.get("job_id"),
        entry.get("config_version"),
        entry.get("source"),
        entry,
    ]);
    compute_common::crypto::sha256_hex(canonical.to_string().as_bytes())
}

pub(crate) fn svc_slice_anchor(entries: &[Value]) -> String {
    let mut hasher = Sha256::new();
    hasher.update((entries.len() as u64).to_be_bytes());
    for entry in entries {
        hasher.update(svc_entry_anchor(entry).as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}

fn txn_svc_matches(txn: &PendingTxn, svc_val: Option<&Value>) -> bool {
    if txn.svc_range.0 >= txn.svc_range.1 {
        return true;
    }
    let Some(value) = svc_val else {
        return false;
    };
    let raw_base = value["_audit_outbox_base"].as_u64().unwrap_or(0);
    let entries = value["_audit_outbox"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let Some(obs_base) = txn.svc_observed_base else {
        return false;
    };
    if raw_base != obs_base {
        return false;
    }
    let eff_base = txn.svc_virtual_base.unwrap_or(obs_base);
    let Some(archived_in_kv_u64) = txn
        .svc_kv_archived
        .and_then(|kv_arch| kv_arch.checked_sub(raw_base))
        .or_else(|| txn.svc_range.1.checked_sub(eff_base))
    else {
        return false;
    };
    let Ok(archived_in_kv) = usize::try_from(archived_in_kv_u64) else {
        return false;
    };
    if archived_in_kv == 0 || archived_in_kv > entries.len() {
        return false;
    }
    txn.svc_prefix_anchor.as_deref() == Some(svc_slice_anchor(&entries[..archived_in_kv]).as_str())
}

#[derive(Clone, Copy, Debug)]
struct SvcEpoch {
    is_reset: bool,
    effective_seq_base: u64,
    archived_in_kv: usize,
}

fn classify_svc_outbox(svc_val: &Value, cursor: &Cursor) -> SvcEpoch {
    let raw_base = svc_val["_audit_outbox_base"].as_u64().unwrap_or(0);
    let entries = svc_val["_audit_outbox"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let len = entries.len() as u64;
    let archived = cursor.svc_outbox_archived;
    if len == 0 {
        return SvcEpoch {
            is_reset: false,
            effective_seq_base: raw_base,
            archived_in_kv: 0,
        };
    }
    let Some(raw_end) = raw_base.checked_add(len) else {
        return SvcEpoch {
            is_reset: true,
            effective_seq_base: archived,
            archived_in_kv: 0,
        };
    };
    if archived == 0 {
        return SvcEpoch {
            is_reset: false,
            effective_seq_base: raw_base,
            archived_in_kv: 0,
        };
    }

    // 1a. Un-rebased KV epoch from a prior reset where `trim_svc_outbox` has not yet advanced
    // `_audit_outbox_base` into Parquet sequence space (`svc_kv_archived < archived`).
    // Guard against rebased `raw_base >= svc_rebased_base` so Parquet-space coordinates are
    // never compared against pre-rebase `svc_kv_archived`.
    if let Some(kv_arch) = cursor.svc_kv_archived {
        if kv_arch < archived
            && cursor.svc_rebased_base.is_none_or(|rb| raw_base < rb)
            && cursor.svc_last_base == Some(raw_base)
            && raw_base < kv_arch
            && kv_arch <= raw_end
        {
            let archived_in_kv = (kv_arch - raw_base) as usize;
            let slice_ok = cursor.svc_prefix_anchor.as_deref()
                == Some(svc_slice_anchor(&entries[..archived_in_kv]).as_str());
            if slice_ok {
                return SvcEpoch {
                    is_reset: false,
                    effective_seq_base: archived - archived_in_kv as u64,
                    archived_in_kv,
                };
            }
        }
    }

    // 2a. Normal or rebased space where `raw_base >= archived`: 0 entries in KV are claimed
    // archived, so every entry in KV will be archived at `raw_base + i >= archived`.
    if raw_base >= archived {
        return SvcEpoch {
            is_reset: false,
            effective_seq_base: raw_base,
            archived_in_kv: 0,
        };
    }

    // 2b. Normal or rebased space where `raw_base < archived`: KV claims `archived - raw_base`
    // prefix entries are already archived. Verify bounds, exact untrimmed or planned-trimmed
    // base, and cryptographic full-slice SHA-256 anchor over `entries[0..archived_in_kv]`.
    // Legacy anchorless and head-only `svc_zero_anchor` cursors fail closed (re-archive).
    let min_expected_base = cursor.svc_rebased_base.or(cursor.svc_last_base);
    let bounds_ok = archived <= raw_end && min_expected_base.is_none_or(|lb| raw_base >= lb);
    if bounds_ok {
        let archived_in_kv = (archived - raw_base) as usize;
        let slice = &entries[..archived_in_kv];
        let verified = if cursor.svc_prefix_anchor.is_some()
            || cursor.svc_archived_anchor.is_some()
            || cursor.svc_trimmed_prefix_anchor.is_some()
        {
            if min_expected_base == Some(raw_base) {
                cursor.svc_prefix_anchor.as_deref() == Some(svc_slice_anchor(slice).as_str())
            } else if cursor.svc_trimmed_base == Some(raw_base) {
                cursor.svc_trimmed_prefix_anchor.as_deref()
                    == Some(svc_slice_anchor(slice).as_str())
            } else {
                false
            }
        } else {
            false
        };
        if verified {
            return SvcEpoch {
                is_reset: false,
                effective_seq_base: raw_base,
                archived_in_kv,
            };
        }
    }

    // 3. Reset, replacement, or rollback/truncation detected: archive ALL KV entries at
    // monotonic `source_seq = archived + i` and rebase `_audit_outbox_base` on trim.
    SvcEpoch {
        is_reset: true,
        effective_seq_base: archived,
        archived_in_kv: 0,
    }
}

/// Reads one source, taking bucket bodies this execution's scan kept and the `svc:` record
/// `collect` already read instead of fetching them again.
fn read_source_with(
    runtime: &impl Runtime,
    sid: &str,
    id: &SourceId,
    kept: &mut Kept,
    svc: Option<&Value>,
    svc_virtual_base: Option<u64>,
) -> Result<Vec<LogRow>, String> {
    let mut rows = Vec::new();
    match id {
        SourceId::Bucket((kind, minute, shard, _, bucket_sid)) => {
            let Some(kind) = LogKind::parse(kind) else {
                return Ok(rows);
            };
            let key = bucket_key(kind, bucket_sid, *minute, *shard);
            let entry = match kept.bodies.remove(&key) {
                Some(body) => {
                    kept.bytes = kept.bytes.saturating_sub(body.len());
                    Some(body)
                }
                None => runtime
                    .core_cache_lookup(&key)
                    .map_err(|_| "core_cache".to_string())?
                    .map(|(body, _)| body),
            };
            if let Some(body) = entry {
                for line in body.split(|&b| b == b'\n') {
                    let line = line.strip_suffix(b"\r").unwrap_or(line);
                    if let Ok(row @ Value::Object(_)) = serde_json::from_slice::<Value>(line) {
                        rows.push((kind, row));
                    }
                }
            }
        }
        SourceId::Outbox(key) => {
            if let Some(record) = runtime.admin_get_raw(key)? {
                for line in record.body.lines() {
                    let Ok(Value::Object(mut row)) = serde_json::from_str::<Value>(line) else {
                        continue;
                    };
                    let kind = row
                        .remove("kind")
                        .and_then(|k| k.as_str().and_then(LogKind::parse));
                    if let Some(kind) = kind {
                        rows.push((kind, Value::Object(row)));
                    }
                }
            }
        }
        SourceId::Auth(key) => {
            let seq = auth_seq(key);
            if let (Some(seq), Some(record)) = (seq, runtime.admin_get(key)?) {
                rows.push((LogKind::AdminAudit, auth_audit_row(sid, seq, &record.value)));
            }
        }
        SourceId::Svc(from, to) => {
            let fetched = match svc {
                Some(_) => None,
                None => runtime
                    .admin_get(&format!("svc:{sid}"))?
                    .map(|record| record.value),
            };
            if let Some(value) = svc.or(fetched.as_ref()) {
                let raw_base = value["_audit_outbox_base"].as_u64().unwrap_or(0);
                let outbox_len = value["_audit_outbox"].as_array().map_or(0, Vec::len) as u64;
                let base = match svc_virtual_base {
                    Some(vb)
                        if raw_base == 0
                            || vb >= raw_base
                            || raw_base.checked_add(outbox_len).is_none() =>
                    {
                        vb
                    }
                    _ => raw_base,
                };
                for index in *from..*to {
                    let entry = index
                        .checked_sub(base)
                        .and_then(|i| value["_audit_outbox"].get(i as usize));
                    if let Some(entry) = entry {
                        rows.push((LogKind::AdminAudit, svc_audit_row(sid, index, entry)));
                    }
                }
            }
        }
    }
    Ok(rows)
}

fn auth_seq(key: &str) -> Option<u64> {
    key.strip_prefix("audit:")?.parse().ok()
}

fn row_ts_ms(row: &Value) -> i64 {
    row["timestamp"].as_i64().unwrap_or(0)
}

fn group_of(kind: LogKind, row: &Value) -> (LogKind, u64) {
    (kind, (row_ts_ms(row).max(0) / 3_600_000) as u64)
}

/// Collapses runs of consecutive idle `cron_ticks` rows inside one hour into one row.
fn rollup_idle_ticks(rows: Vec<Value>) -> Vec<Value> {
    let idle = |row: &Value| {
        row["outcome"].as_str() == Some("idle") && row["trigger"].as_str() != Some("idle_rollup")
    };
    let mut out = Vec::new();
    let mut run: Vec<Value> = Vec::new();
    let flush_run = |run: &mut Vec<Value>, out: &mut Vec<Value>| {
        if run.len() < 2 {
            out.append(run);
            return;
        }
        let ids: Vec<&str> = run
            .iter()
            .map(|row| row["event_id"].as_str().unwrap_or_default())
            .collect();
        let digest = Sha256::digest(ids.join(",").as_bytes());
        let sum = |field: &str| {
            run.iter()
                .map(|r| r[field].as_i64().unwrap_or(0))
                .sum::<i64>()
        };
        let ticks: i64 = run
            .iter()
            .map(|row| row["ticks_count"].as_i64().unwrap_or(1))
            .sum();
        let mut merged = run[0].clone();
        merged["event_id"] = hex::encode(&digest[..16]).into();
        merged["trigger"] = "idle_rollup".into();
        merged["outcome"] = "idle".into();
        merged["ticks_count"] = ticks.into();
        for field in ["duration_ms", "vcpu_ms", "backend_requests_used"] {
            merged[field] = sum(field).into();
        }
        out.push(merged);
        run.clear();
    };
    for row in rows {
        let same_hour = run
            .first()
            .is_none_or(|first| row_ts_ms(first) / 3_600_000 == row_ts_ms(&row) / 3_600_000);
        if idle(&row) && same_hour {
            run.push(row);
        } else {
            flush_run(&mut run, &mut out);
            if idle(&row) {
                run.push(row);
            } else {
                out.push(row);
            }
        }
    }
    flush_run(&mut run, &mut out);
    out
}

fn note_rows(sid: &str, txn: &PendingTxn) -> Vec<LogRow> {
    let notes = &txn.notes;
    let now_ms = txn.note_ms;
    let mut rows = Vec::new();
    for (code, count, message) in [
        (
            "log_scan_expired",
            notes.expired,
            format!(
                "{} minute(s) expired before they could be scanned",
                notes.expired
            ),
        ),
        (
            "log_buffer_full",
            notes.dropped,
            format!("{} row(s) dropped by full buckets", notes.dropped),
        ),
        (
            "logq_depth_high",
            if notes.outbox_depth as usize > OUTBOX_WARN_DEPTH {
                notes.outbox_depth
            } else {
                0
            },
            format!("{} durable outbox keys are waiting", notes.outbox_depth),
        ),
    ] {
        if count > 0 {
            rows.push((
                LogKind::PlatformErrors,
                json!({
                    "timestamp": now_ms,
                    "event_id": audit_event_id(&format!("flush_note:{code}:{sid}"), txn.start_min),
                    "service_id": sid, "severity": "warn", "error_domain": "telemetry",
                    "code": code, "caller": "cron:log_flush", "message": message,
                }),
            ));
        }
    }
    rows
}

#[cfg(test)]
thread_local! {
    static BUILD_FILES_CALLS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Groups rows into one file per (kind, hour). Returns `(key, kind, rows)` in key order.
fn build_files(
    ops_prefix: &str,
    start_min: u64,
    txn_id: &str,
    keep_idle: bool,
    rows: Vec<LogRow>,
) -> Vec<(String, LogKind, Vec<Value>)> {
    #[cfg(test)]
    BUILD_FILES_CALLS.with(|calls| calls.set(calls.get() + 1));
    let mut by_kind: BTreeMap<LogKind, Vec<Value>> = BTreeMap::new();
    for (kind, row) in rows {
        by_kind.entry(kind).or_default().push(row);
    }
    let mut groups: BTreeMap<(LogKind, u64), Vec<Value>> = BTreeMap::new();
    for (kind, mut rows) in by_kind {
        rows.sort_by(|a, b| {
            (row_ts_ms(a), a["event_id"].as_str().unwrap_or_default())
                .cmp(&(row_ts_ms(b), b["event_id"].as_str().unwrap_or_default()))
        });
        let mut seen = BTreeSet::new();
        rows.retain(|row| seen.insert(row["event_id"].as_str().unwrap_or_default().to_string()));
        if kind == LogKind::CronTicks && !keep_idle {
            rows = rollup_idle_ticks(rows);
        }
        for row in rows {
            groups.entry(group_of(kind, &row)).or_default().push(row);
        }
    }
    let short = &txn_id[..txn_id.len().min(16)];
    groups
        .into_iter()
        .map(|((kind, hour), rows)| {
            let minutes = rows.iter().map(|row| row_ts_ms(row).max(0) as u64 / 60_000);
            let end = minutes.clone().max().unwrap_or(start_min);
            let start = minutes.min().unwrap_or(start_min);
            let key = format!(
                "{ops_prefix}{}/{}window={start}-{end}-{short}-n{}.parquet",
                kind.as_str(),
                hour_dir((hour * 3600) as i64),
                rows.len()
            );
            (key, kind, rows)
        })
        .collect()
}

fn group_count(rows: &[LogRow]) -> BTreeSet<(LogKind, u64)> {
    rows.iter()
        .map(|(kind, row)| group_of(*kind, row))
        .collect()
}

const LEASE_SAFETY_MARGIN_S: u64 = 5;

struct Lease<'a, R: Runtime> {
    runtime: &'a R,
    expires_at: u64,
    owner: String,
    cursor_gen: RefCell<Option<String>>,
    released: Cell<bool>,
}

impl<'a, R: Runtime> Lease<'a, R> {
    fn new(runtime: &'a R, expires_at: u64, owner: String, cursor_gen: Option<String>) -> Self {
        Self {
            runtime,
            expires_at,
            owner,
            cursor_gen: RefCell::new(cursor_gen),
            released: Cell::new(false),
        }
    }

    fn known_gen(&self) -> Option<String> {
        self.cursor_gen.borrow().clone()
    }

    fn set_gen(&self, cursor_gen: Option<String>) {
        *self.cursor_gen.borrow_mut() = cursor_gen;
    }

    fn is_fresh(&self) -> bool {
        self.runtime.now().saturating_add(LEASE_SAFETY_MARGIN_S) < self.expires_at
    }

    fn is_unexpired(&self) -> bool {
        self.runtime.now() < self.expires_at
    }

    fn can_mutate(&self, started: Instant) -> bool {
        !over_wall_time(self.runtime, started) && self.is_fresh()
    }

    fn mark_released(&self) {
        self.released.set(true);
    }

    fn release_cursor(self, sid: &str, cursor_state: &Cursor) {
        if self.released.get() || !self.is_fresh() {
            return;
        }
        let key = cursor_key(sid);
        let known = self.known_gen();
        let min_calls = if known.is_some() { 1 } else { 2 };
        if self.runtime.admin_remaining_calls() < min_calls {
            return;
        }
        let (generation, mut cleared) = match known {
            Some(g) => (g, cursor_state.clone()),
            None => {
                let Ok(Some(record)) = self.runtime.admin_get(&key) else {
                    return;
                };
                let Ok(cursor) = parse_cursor(&Some(record.clone())) else {
                    return;
                };
                if cursor.lease_owner.as_deref() != Some(self.owner.as_str())
                    || !self.is_unexpired()
                {
                    return;
                }
                (record.generation, cursor)
            }
        };
        if !self.is_unexpired() {
            return;
        }
        cleared.lease_owner = None;
        cleared.lease_expires_at = 0;
        let _ = self
            .runtime
            .admin_cas(&key, Some(&generation), &to_value(&cleared));
    }
}

enum CursorCommit {
    Committed,
    Fenced,
    Stopped,
    Deferred,
}

fn commit_cursor_update<R: Runtime>(
    runtime: &R,
    sid: &str,
    cursor: &Cursor,
    lease: &Lease<'_, R>,
    started: Instant,
) -> Result<CursorCommit, String> {
    let key = cursor_key(sid);
    let generation = match lease.known_gen() {
        Some(g) => g,
        None => {
            let record = match runtime.admin_get(&key) {
                Ok(Some(record)) => record,
                Ok(None) => return Ok(CursorCommit::Fenced),
                Err(err) if err == STALE_CONFIRMATION_ERR => {
                    return Ok(CursorCommit::Deferred);
                }
                Err(err) => return Err(err),
            };
            lease.set_gen(Some(record.generation.clone()));
            record.generation
        }
    };
    if !lease.can_mutate(started) {
        return Ok(CursorCommit::Stopped);
    }
    if runtime.admin_cas(&key, Some(&generation), &to_value(cursor))? {
        lease.mark_released();
        Ok(CursorCommit::Committed)
    } else {
        Ok(CursorCommit::Fenced)
    }
}

fn head_file(runtime: &impl Runtime, target: &FlushTarget<'_>, key: &str) -> Result<bool, String> {
    let response = runtime.admin_fos(FosRequest {
        timeout: FOS_PUT_TIMEOUT,
        ..FosRequest::new(
            "HEAD",
            target.region,
            target.bucket,
            key,
            target.access_key,
            target.secret_key,
        )
    })?;
    match response.status {
        200..=299 => Ok(true),
        404 => Ok(false),
        status => Err(format!("object_head_failed:{status}")),
    }
}

fn put_file(
    runtime: &impl Runtime,
    target: &FlushTarget<'_>,
    key: &str,
    body: Vec<u8>,
) -> Result<(), String> {
    let response = runtime.admin_fos(FosRequest {
        body,
        timeout: FOS_PUT_TIMEOUT,
        ..FosRequest::new(
            "PUT",
            target.region,
            target.bucket,
            key,
            target.access_key,
            target.secret_key,
        )
    })?;
    if (200..300).contains(&response.status) {
        Ok(())
    } else {
        Err(format!("object_put_failed:{}", response.status))
    }
}

/// Removes flushed entries and records the purge obligations for the flushed hours.
fn build_next_cursor(cursor: &Cursor, txn: &PendingTxn, now: u64) -> Cursor {
    let mut next = cursor.clone();
    next.active_txn = None;
    next.lease_owner = None;
    next.lease_expires_at = 0;
    let flushed: BTreeSet<&Entry> = txn.buckets.iter().collect();
    next.pending
        .nonempty
        .retain(|entry| !flushed.contains(entry));
    next.pending.recompute();
    next.cache_min = match next.pending.oldest_min {
        Some(oldest) => oldest.saturating_sub(1).max(cursor.cache_min),
        None => next.scan_min.max(cursor.cache_min),
    };
    let mut due: BTreeSet<(String, u64, String)> = next.purge_due.iter().cloned().collect();
    for (kind, minute, _, _, bucket_sid) in &txn.buckets {
        due.insert((kind.clone(), minute / 60, bucket_sid.clone()));
    }
    next.purge_due = due.into_iter().collect();
    if let Some(max_seq) = txn.auth_keys.iter().filter_map(|k| auth_seq(k)).max() {
        next.audit_seq = Some(max_seq.max(next.audit_seq.unwrap_or(0)));
    }
    let prev_svc_flush_s = cursor
        .last_svc_flush_s
        .or((cursor.last_flush_s > 0).then_some(cursor.last_flush_s));
    if txn.svc_range.0 < txn.svc_range.1 {
        next.svc_outbox_archived = txn.svc_range.1;
        next.svc_kv_archived = txn.svc_kv_archived;
        next.svc_rebased_base = txn.svc_virtual_base;
        next.svc_archived_anchor = txn.svc_archived_anchor.clone();
        next.svc_head_anchor = txn.svc_head_anchor.clone();
        next.svc_prefix_anchor = txn.svc_prefix_anchor.clone();
        next.svc_trimmed_base = txn.svc_trimmed_base;
        next.svc_trimmed_prefix_anchor = txn.svc_trimmed_prefix_anchor.clone();
        if let Some(obs_base) = txn.svc_observed_base {
            next.svc_last_base = Some(obs_base);
            if obs_base == 0 {
                if let Some(ref anchor) = txn.svc_zero_anchor {
                    next.svc_zero_anchor = Some(anchor.clone());
                    next.svc_zero_virtual_base = txn.svc_zero_virtual_base;
                }
            } else {
                next.svc_zero_anchor = None;
                next.svc_zero_virtual_base = 0;
            }
        } else if let Some(ref anchor) = txn.svc_zero_anchor {
            next.svc_zero_anchor = Some(anchor.clone());
            next.svc_zero_virtual_base = txn.svc_zero_virtual_base;
        }
        next.last_svc_flush_s = Some(now);
    } else if txn.svc_caught_up {
        next.svc_kv_archived = txn.svc_kv_archived;
        next.svc_rebased_base = txn.svc_virtual_base;
        next.svc_archived_anchor = txn.svc_archived_anchor.clone();
        next.svc_head_anchor = txn.svc_head_anchor.clone();
        next.svc_prefix_anchor = txn.svc_prefix_anchor.clone();
        next.svc_trimmed_base = txn.svc_trimmed_base;
        next.svc_trimmed_prefix_anchor = txn.svc_trimmed_prefix_anchor.clone();
        if let Some(obs_base) = txn.svc_observed_base {
            next.svc_last_base = Some(obs_base);
            if obs_base == 0 {
                if let Some(ref anchor) = txn.svc_zero_anchor {
                    next.svc_zero_anchor = Some(anchor.clone());
                    next.svc_zero_virtual_base = txn.svc_zero_virtual_base;
                }
            } else {
                next.svc_zero_anchor = None;
                next.svc_zero_virtual_base = 0;
            }
        }
        next.last_svc_flush_s = Some(now);
    } else {
        next.last_svc_flush_s = prev_svc_flush_s;
    }
    next.txn_id = txn.txn_id.clone();
    next.last_flush_s = now;
    next.expired = 0;
    next.dropped = 0;
    next.behind = txn.left;
    next
}

fn txn_sources(txn: &PendingTxn) -> Vec<SourceId> {
    let mut sources: Vec<SourceId> = txn.buckets.iter().cloned().map(SourceId::Bucket).collect();
    sources.extend(txn.outbox_keys.iter().cloned().map(SourceId::Outbox));
    sources.extend(txn.auth_keys.iter().cloned().map(SourceId::Auth));
    if txn.svc_range.0 < txn.svc_range.1 {
        sources.push(SourceId::Svc(txn.svc_range.0, txn.svc_range.1));
    }
    sources
}

/// Claim + commit/release cursor writes, `kv_coord_get`/`kv_coord_put` per outbox delete, and
/// `kv_core_cache_invalidate` (put + purge) when trimming `svc:`.
fn post_collect_cache_ops(deletes: usize, has_svc: bool) -> u32 {
    2 + 2 * deletes as u32 + 2 * u32::from(has_svc)
}

fn read_txn_rows_with(
    runtime: &impl Runtime,
    sid: &str,
    txn: &PendingTxn,
    verified_svc: Option<&Value>,
) -> Result<Option<Vec<LogRow>>, String> {
    let mut rows = note_rows(sid, txn);
    let mut kept = Kept::default();
    for source in txn_sources(txn) {
        if matches!(source, SourceId::Bucket(_) | SourceId::Auth(_))
            && cache_ops_remaining(runtime) <= FLUSH_CACHE_RESERVE + 1
        {
            return Ok(None);
        }
        rows.extend(read_source_with(
            runtime,
            sid,
            &source,
            &mut kept,
            verified_svc,
            txn.svc_virtual_base,
        )?);
    }
    Ok(Some(rows))
}

struct Collected {
    txn: PendingTxn,
    rows: Vec<LogRow>,
    /// Prelisted `"audit:"` keys so commit GC skips re-listing; `Some(vec![])` when the
    /// bounded sequential probe stopped at `Ok(None)`, `None` when listing was deferred.
    audit_keys: Option<Vec<String>>,
}

/// Source classes `collect` takes turns between, so a large backlog in one cannot starve the
/// others of reads: Core Cache buckets, outbox batches, `audit:` keys, the svc audit outbox.
const CLASSES: usize = 4;

/// Reads sources round-robin by class until the call budget (keeping `reserve` plus what the
/// rest of the transaction needs), the Core Cache budget or the file-group and row bounds stop
/// it; unread sources stay for a later flush. Buckets and outbox keys are independent, so one
/// that does not fit is skipped; audit keys and the svc outbox are archived as contiguous
/// ranges, so the first that does not fit ends its class. `now` is the flush's own clock
/// reading, so the note rows land in the file groups budgeted here.
#[allow(clippy::too_many_arguments)]
fn collect(
    runtime: &impl Runtime,
    sid: &str,
    cursor: &Cursor,
    skip: &BTreeSet<String>,
    reserve: u32,
    kept: &mut Kept,
    listed: Option<Vec<String>>,
    now: u64,
) -> Result<Collected, String> {
    let mut buckets = cursor.pending.nonempty.clone();
    buckets.sort_by(|a, b| (a.1, &a.0, a.2).cmp(&(b.1, &b.0, b.2)));
    let (outbox, truncated) = match listed {
        Some(keys) => (keys, false),
        None => list_keys(runtime, &outbox_stem(sid), 11)?,
    };
    let outbox = closed_outbox(outbox, sid, now, skip);
    let outbox_depth = outbox.len() as u64 + u64::from(truncated);
    // Calls the rest of the transaction needs, plus the caller's reserve.
    let after = |groups: usize, deletes: usize, svc: bool| {
        reserve
            + POST_COLLECT_CALLS
            + if svc { SVC_TRIM_CALLS } else { 0 }
            + (groups + deletes) as u32
    };
    let mut prefetched_auth: BTreeMap<String, Result<Option<Record>, String>> = BTreeMap::new();
    let mut auth_list_deferred = false;
    let (mut auth, all_audit_keys): (Vec<(u64, String)>, Option<Vec<String>>) =
        match cursor.audit_seq {
            Some(archived) if archived == u64::MAX => (Vec::new(), Some(Vec::new())),
            archived_opt => {
                let start_seq = archived_opt.map_or(0, |archived| archived + 1);
                let mut auth = Vec::new();
                let mut all_keys = Some(Vec::new());
                let mut found_burst = false;
                let mut probe_err = false;
                // `state/projection.rs` writes contiguous 20-digit `audit:<seq>` keys starting at 0
                // and GC only removes `seq <= archived`, so probing up to 3 keys avoids a Class A list.
                for offset in 0..3u64 {
                    let Some(seq) = start_seq.checked_add(offset) else {
                        break;
                    };
                    if (offset > 0 && runtime.admin_remaining_calls() <= after(0, 0, false) + 1)
                        || cache_ops_remaining(runtime) <= FLUSH_CACHE_RESERVE + 2
                    {
                        all_keys = None;
                        auth_list_deferred = true;
                        break;
                    }
                    let key = format!("audit:{seq:020}");
                    match runtime.admin_get(&key) {
                        Ok(Some(record)) => {
                            prefetched_auth.insert(key.clone(), Ok(Some(record)));
                            auth.push((seq, key));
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
                if (found_burst || probe_err) && !auth_list_deferred {
                    if runtime.admin_remaining_calls() > after(0, 0, false) + 1 {
                        let (keys, _) = list_keys(runtime, "audit:", 11)?;
                        auth = keys
                            .iter()
                            .filter_map(|key| auth_seq(key).map(|seq| (seq, key.clone())))
                            .filter(|(seq, _)| archived_opt.is_none_or(|archived| *seq > archived))
                            .collect();
                        all_keys = Some(keys);
                    } else {
                        all_keys = None;
                        auth_list_deferred = true;
                    }
                }
                (auth, all_keys)
            }
        };
    auth.sort();
    let spare = |groups: usize, deletes: usize, svc: bool| {
        runtime
            .admin_remaining_calls()
            .saturating_sub(after(groups, deletes, svc))
    };
    let kv_after = |deletes: usize, svc: bool| {
        reserve + POST_COLLECT_CALLS + if svc { SVC_TRIM_CALLS } else { 0 } + deletes as u32 + 2
    };
    let kv_spare = |deletes: usize, svc: bool| {
        crate::shell::kv_ops_remaining(runtime).saturating_sub(kv_after(deletes, svc))
    };
    let mut svc = None;
    let mut svc_effective_archived = cursor.svc_outbox_archived;
    let mut svc_virtual_base: Option<u64> = None;
    let mut svc_zero_anchor: Option<String> = None;
    let mut svc_zero_virtual_base: u64 = cursor.svc_zero_virtual_base;
    let mut svc_observed_base: Option<u64> = None;
    let mut svc_caught_up = false;
    let mut effective_svc_base: u64 = 0;
    let mut svc_epoch_archived_in_kv: usize = 0;
    let mut queues: [std::collections::VecDeque<SourceId>; CLASSES] = Default::default();
    // Schedule Outbox ahead of Bucket so continuous telemetry cannot starve old outbox drains.
    queues[0].extend(outbox.into_iter().map(SourceId::Outbox));
    queues[1].extend(buckets.into_iter().map(SourceId::Bucket));
    queues[2].extend(auth.into_iter().map(|(_, key)| SourceId::Auth(key)));
    if spare(1, 0, true) > 1 && kv_spare(0, true) > 1 {
        if let Some(record) = runtime.admin_get(&format!("svc:{sid}"))? {
            let base = record.value["_audit_outbox_base"].as_u64().unwrap_or(0);
            let entries = record.value["_audit_outbox"].as_array();
            let len = entries.map_or(0, Vec::len) as u64;
            let first_entry = entries.and_then(|arr| arr.first());
            let cur_anchor = first_entry.map(svc_entry_anchor);
            let epoch = classify_svc_outbox(&record.value, cursor);
            effective_svc_base = epoch.effective_seq_base;
            svc_epoch_archived_in_kv = epoch.archived_in_kv;
            if let (Some(total), Some(eff_arch)) = (
                effective_svc_base.checked_add(len),
                effective_svc_base.checked_add(epoch.archived_in_kv as u64),
            ) {
                if len > 0 && effective_svc_base != base {
                    svc_virtual_base = Some(effective_svc_base);
                }
                if base == 0 && len > 0 {
                    svc_zero_anchor = cur_anchor;
                    svc_zero_virtual_base = effective_svc_base;
                }
                svc_observed_base = Some(base);
                svc_effective_archived = eff_arch;
                let end = total.min(svc_effective_archived.saturating_add(MAX_SVC_ENTRIES));
                svc_caught_up = len > 0 && svc_effective_archived == end && !epoch.is_reset;
                let mut seg_start = svc_effective_archived;
                while seg_start < end {
                    let hour_of = |idx: u64| -> u64 {
                        entries
                            .and_then(|arr| arr.get((idx - effective_svc_base) as usize))
                            .and_then(|e| e["at"].as_u64())
                            .unwrap_or(now)
                            / 3600
                    };
                    let seg_hour = hour_of(seg_start);
                    let mut seg_end = seg_start + 1;
                    while seg_end < end && hour_of(seg_end) == seg_hour {
                        seg_end += 1;
                    }
                    queues[3].push_back(SourceId::Svc(seg_start, seg_end));
                    seg_start = seg_end;
                }
                svc = Some(record.value);
            }
        }
    }

    let mut txn = PendingTxn {
        start_min: now / 60,
        created_at: now,
        svc_virtual_base,
        svc_zero_anchor,
        svc_zero_virtual_base,
        svc_observed_base,
        svc_caught_up,
        notes: Notes {
            expired: cursor.expired,
            dropped: cursor.dropped,
            outbox_depth,
        },
        note_ms: (now * 1000) as i64,
        ..Default::default()
    };
    let mut rows = Vec::new();
    // The note rows' file is written with the sources', so it is budgeted from the start.
    let mut groups = group_count(&note_rows(sid, &txn));
    let mut left = auth_list_deferred;
    let mut included = 0usize;
    let mut unkept_lookups = 0u32;
    let vcpu_start = runtime.vcpu_ms();
    let mut open = [true; CLASSES];
    while open.iter().any(|o| *o) {
        for class in 0..CLASSES {
            if !open[class] {
                continue;
            }
            if included > 0 && runtime.vcpu_ms().saturating_sub(vcpu_start) >= FLUSH_VCPU_SOFT_MS {
                open = [false; CLASSES];
                left = true;
                break;
            }
            let Some(source) = queues[class].pop_front() else {
                open[class] = false;
                continue;
            };
            let deletes = txn.outbox_keys.len();
            let has_svc = txn.svc_range.1 > 0 || matches!(source, SourceId::Svc(..));
            let in_kept = match &source {
                SourceId::Bucket(entry) => LogKind::parse(&entry.0)
                    .map(|kind| bucket_key(kind, &entry.4, entry.1, entry.2))
                    .is_some_and(|key| kept.bodies.contains_key(&key)),
                _ => false,
            };
            let auth_prefetched =
                matches!(&source, SourceId::Auth(key) if prefetched_auth.contains_key(key));
            let post_ops = post_collect_cache_ops(deletes, has_svc);
            let fits = match &source {
                SourceId::Bucket(_) => {
                    in_kept
                        || (cache_ops_remaining(runtime) > FLUSH_CACHE_RESERVE + post_ops
                            && unkept_lookups < COLLECT_DUE_OPS)
                }
                // The read and the key's later delete; a new group is checked once read.
                SourceId::Outbox(_) => {
                    let outbox_cap = if groups.len() <= 4
                        && spare(groups.len(), deletes, has_svc) >= 10
                        && kv_spare(deletes, has_svc) >= 10
                    {
                        MAX_OUTBOX_BATCH_BURST
                    } else {
                        MAX_OUTBOX_BATCH
                    };
                    let outbox_post_ops = post_collect_cache_ops(deletes + 1, has_svc);
                    let cache_ok =
                        cache_ops_remaining(runtime) > FLUSH_CACHE_RESERVE + outbox_post_ops;
                    deletes < outbox_cap
                        && cache_ok
                        && spare(groups.len(), deletes, has_svc) >= 2
                        && kv_spare(deletes, has_svc) >= 2
                }
                SourceId::Svc(..) => {
                    spare(groups.len(), deletes, has_svc) >= 1
                        && cache_ops_remaining(runtime) >= FLUSH_CACHE_RESERVE + post_ops
                }
                SourceId::Auth(_) => {
                    auth_prefetched
                        || (spare(groups.len(), deletes, has_svc) >= 2
                            && kv_spare(deletes, has_svc) >= 2
                            && cache_ops_remaining(runtime) > FLUSH_CACHE_RESERVE + post_ops)
                }
            };
            let mut take = fits;
            let mut source_rows = Vec::new();
            if take {
                if matches!(source, SourceId::Bucket(_)) && !in_kept {
                    unkept_lookups += 1;
                }
                if let SourceId::Auth(key) = &source {
                    if !prefetched_auth.contains_key(key) {
                        let call_cap =
                            spare(groups.len(), deletes, has_svc).saturating_sub(1) as usize;
                        let kv_cap = kv_spare(deletes, has_svc).saturating_sub(1) as usize;
                        let cache_cap = cache_ops_remaining(runtime)
                            .saturating_sub(FLUSH_CACHE_RESERVE + post_ops)
                            as usize;
                        let batch_cap =
                            AUTH_PREFETCH_BATCH.min(call_cap).min(kv_cap).min(cache_cap);
                        let mut batch_keys = vec![key.clone()];
                        for next_src in &queues[class] {
                            if batch_keys.len() >= batch_cap {
                                break;
                            }
                            match next_src {
                                SourceId::Auth(next_key)
                                    if !prefetched_auth.contains_key(next_key) =>
                                {
                                    batch_keys.push(next_key.clone());
                                }
                                _ => break,
                            }
                        }
                        let key_refs: Vec<&str> = batch_keys.iter().map(String::as_str).collect();
                        let fetched = runtime.admin_get_many(&key_refs);
                        for (k, res) in batch_keys.into_iter().zip(fetched) {
                            prefetched_auth.insert(k, res);
                        }
                    }
                }
                source_rows = match &source {
                    SourceId::Auth(key) => match prefetched_auth.get(key) {
                        Some(Ok(Some(record))) => auth_seq(key)
                            .map(|seq| {
                                vec![(LogKind::AdminAudit, auth_audit_row(sid, seq, &record.value))]
                            })
                            .unwrap_or_default(),
                        Some(Ok(None)) => Vec::new(),
                        Some(Err(err)) => return Err(err.clone()),
                        None => read_source_with(
                            runtime,
                            sid,
                            &source,
                            kept,
                            svc.as_ref(),
                            txn.svc_virtual_base,
                        )?,
                    },
                    _ => read_source_with(
                        runtime,
                        sid,
                        &source,
                        kept,
                        svc.as_ref(),
                        txn.svc_virtual_base,
                    )?,
                };
                let mut next = groups.clone();
                next.extend(group_count(&source_rows));
                let extra = usize::from(matches!(source, SourceId::Outbox(_)));
                take = included == 0
                    || (next.len() <= MAX_GROUPS
                        && rows.len() + source_rows.len() <= MAX_COLLECT_ROWS
                        && runtime.admin_remaining_calls()
                            >= after(next.len(), deletes + extra, has_svc));
                if take {
                    groups = next;
                }
            }
            if !take {
                left = true;
                if matches!(
                    source,
                    SourceId::Outbox(_) | SourceId::Auth(_) | SourceId::Svc(..)
                ) {
                    open[class] = false;
                }
                continue;
            }
            included += 1;
            rows.extend(source_rows);
            match source {
                SourceId::Bucket(entry) => txn.buckets.push(entry),
                SourceId::Outbox(key) => txn.outbox_keys.push(key),
                SourceId::Auth(key) => txn.auth_keys.push(key),
                SourceId::Svc(from, to) => {
                    if txn.svc_range.0 == txn.svc_range.1 {
                        txn.svc_range = (from, to);
                    } else {
                        txn.svc_range.1 = to;
                    }
                }
            }
        }
    }
    if let Some(ref value) = svc {
        let raw_base = value["_audit_outbox_base"].as_u64().unwrap_or(0);
        let entries = value["_audit_outbox"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if txn.svc_range.0 < txn.svc_range.1 {
            let archived_in_kv_after = (txn.svc_range.1 - effective_svc_base) as usize;
            txn.svc_kv_archived = raw_base.checked_add(archived_in_kv_after as u64);
            txn.svc_archived_anchor = entries
                .get(archived_in_kv_after.saturating_sub(1))
                .map(svc_entry_anchor);
            txn.svc_head_anchor = entries.first().map(svc_entry_anchor);
            if archived_in_kv_after > 0 && archived_in_kv_after <= entries.len() {
                txn.svc_prefix_anchor = Some(svc_slice_anchor(&entries[..archived_in_kv_after]));
                let planned_trim = entries
                    .len()
                    .saturating_sub(SVC_OUTBOX_KEEP)
                    .min(archived_in_kv_after);
                txn.svc_planned_trim = Some(planned_trim);
                if planned_trim > 0 && planned_trim < archived_in_kv_after {
                    txn.svc_trimmed_base = effective_svc_base.checked_add(planned_trim as u64);
                    txn.svc_trimmed_prefix_anchor = Some(svc_slice_anchor(
                        &entries[planned_trim..archived_in_kv_after],
                    ));
                }
            }
        } else if txn.svc_caught_up {
            txn.svc_kv_archived = raw_base.checked_add(svc_epoch_archived_in_kv as u64);
            txn.svc_archived_anchor = if svc_epoch_archived_in_kv > 0 {
                entries
                    .get(svc_epoch_archived_in_kv - 1)
                    .map(svc_entry_anchor)
            } else {
                cursor.svc_archived_anchor.clone()
            };
            txn.svc_head_anchor = entries.first().map(svc_entry_anchor);
            if svc_epoch_archived_in_kv > 0 && svc_epoch_archived_in_kv <= entries.len() {
                txn.svc_prefix_anchor =
                    Some(svc_slice_anchor(&entries[..svc_epoch_archived_in_kv]));
            }
        }
    }
    let svc_end = svc.as_ref().map_or(0, |value| {
        effective_svc_base
            .saturating_add(value["_audit_outbox"].as_array().map_or(0, Vec::len) as u64)
    });
    txn.left = left || truncated || txn.svc_range.1.max(svc_effective_archived) < svc_end;
    Ok(Collected {
        txn,
        rows,
        audit_keys: all_audit_keys,
    })
}

fn txn_id(sid: &str, txn: &PendingTxn) -> String {
    let inputs = json!([
        sid,
        txn.start_min,
        txn.buckets,
        txn.outbox_keys,
        txn.auth_keys,
        txn.svc_range,
        txn.notes,
    ]);
    compute_common::crypto::sha256_hex(inputs.to_string().as_bytes())
}

fn put_txn_files<R: Runtime>(
    runtime: &R,
    target: &FlushTarget<'_>,
    files: Vec<(String, LogKind, Vec<Value>)>,
    only_keys: Option<&BTreeSet<String>>,
    lease: &Lease<'_, R>,
    started: Instant,
    report: &mut FlushReport,
) -> Result<bool, String> {
    for (key, kind, file_rows) in files {
        if only_keys.is_some_and(|keys| !keys.contains(&key)) {
            continue;
        }
        if !lease.can_mutate(started) {
            report.status = FlushStatus::Stopped;
            return Ok(false);
        }
        let encoded = schema::to_parquet(kind, &file_rows)?;
        let encoded_len = encoded.len() as u64;
        put_file(runtime, target, &key, encoded)?;
        report.files += 1;
        report.rows += file_rows.len() as u64;
        report.bytes_written += encoded_len;
    }
    Ok(true)
}

fn delete_file(runtime: &impl Runtime, target: &FlushTarget<'_>, key: &str) -> Result<(), String> {
    let response = runtime.admin_fos(FosRequest {
        timeout: FOS_PUT_TIMEOUT,
        ..FosRequest::new(
            "DELETE",
            target.region,
            target.bucket,
            key,
            target.access_key,
            target.secret_key,
        )
    })?;
    if (200..300).contains(&response.status) || response.status == 404 {
        Ok(())
    } else {
        Err(format!("object_delete_failed:{}", response.status))
    }
}

fn delete_files(
    runtime: &impl Runtime,
    target: &FlushTarget<'_>,
    keys: &[String],
) -> Result<(), String> {
    match keys {
        [] => Ok(()),
        [single] => delete_file(runtime, target, single),
        batch => {
            for chunk in batch.chunks(1000) {
                let response = runtime.admin_fos(FosRequest {
                    query: "delete",
                    body: crate::ingest::storage::delete_body(chunk),
                    timeout: FOS_PUT_TIMEOUT,
                    ..FosRequest::new(
                        "POST",
                        target.region,
                        target.bucket,
                        "",
                        target.access_key,
                        target.secret_key,
                    )
                })?;
                if response.status != 200 {
                    return Err(format!("object_delete_failed:{}", response.status));
                }
                let text = std::str::from_utf8(&response.body)
                    .map_err(|_| "object_delete_failed:invalid_xml".to_string())?;
                if text.contains("<Error>") {
                    return Err("object_delete_failed:partial".into());
                }
            }
            Ok(())
        }
    }
}

/// Idempotent cleanup driven by `active_txn` before step 6 commits `next_cursor`.
/// Returns whether all outbox deletes and `trim_svc_outbox` finished.
fn gc<R: Runtime>(
    runtime: &R,
    sid: &str,
    base_cursor: &mut Cursor,
    txn: &mut PendingTxn,
    reserve: u32,
    lease: &Lease<'_, R>,
    started: Instant,
) -> Result<bool, String> {
    let mut progressed = false;
    // With no svc rows archived (`svc_range.1 == 0`) the trim would remove nothing.
    let trim = if txn.svc_range.1 > 0 {
        SVC_TRIM_CALLS
    } else {
        0
    };
    // Keep headroom for step 6 (or checkpointing `gc_next`): cursor CAS plus fallback GET when
    // `admin_cas_gen` did not return a generation.
    let tail = if lease.known_gen().is_some() { 1 } else { 2 } + reserve;
    while txn.gc_next < txn.outbox_keys.len() {
        if !lease.can_mutate(started)
            || runtime.admin_remaining_calls() < 1 + trim + tail
            || cache_ops_remaining(runtime) <= FLUSH_CACHE_RESERVE + 2
        {
            break;
        }
        runtime.kv_delete(&txn.outbox_keys[txn.gc_next])?;
        txn.gc_next += 1;
        base_cursor.active_txn = Some(txn.clone());
        progressed = true;
    }
    let mut done = txn.gc_next >= txn.outbox_keys.len();
    if done && trim > 0 {
        done = lease.can_mutate(started)
            && runtime.admin_remaining_calls() >= trim + tail
            && cache_ops_remaining(runtime) > FLUSH_CACHE_RESERVE + 2
            && trim_svc_outbox(runtime, sid, txn)?;
    }
    if done {
        Ok(true)
    } else {
        if progressed && lease.can_mutate(started) {
            base_cursor.active_txn = Some(txn.clone());
            base_cursor.lease_owner = None;
            base_cursor.lease_expires_at = 0;
            let _ = commit_cursor_update(runtime, sid, base_cursor, lease, started)?;
        }
        Ok(false)
    }
}

/// Keeps the newest `SVC_OUTBOX_KEEP` entries, never removing one that is not archived.
/// Verifies the exact observed base and entry fingerprint anchor before trimming or rebasing,
/// so `GcPending` or same-tick DR replacements (including same-base `10 -> 10` and shifted-base
/// `10 -> 20` or `10 -> 0`) never lose unarchived entries.
/// A generation conflict leaves the outbox intact; the next tick retries.
fn trim_svc_outbox(runtime: &impl Runtime, sid: &str, txn: &PendingTxn) -> Result<bool, String> {
    let key = format!("svc:{sid}");
    let Some(record) = runtime.admin_get(&key)? else {
        return Ok(true);
    };
    let raw_base = record.value["_audit_outbox_base"].as_u64().unwrap_or(0);
    let outbox = record.value["_audit_outbox"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let Some(exp_arch_anchor) = txn.svc_archived_anchor.as_deref() else {
        return Ok(true);
    };
    let Some(obs_base) = txn.svc_observed_base else {
        return Ok(true);
    };
    if raw_base != obs_base {
        return Ok(true);
    }
    let eff_base = txn.svc_virtual_base.unwrap_or(obs_base);
    let Some(archived_in_kv_u64) = txn
        .svc_kv_archived
        .and_then(|kv_arch| kv_arch.checked_sub(raw_base))
        .or_else(|| txn.svc_range.1.checked_sub(eff_base))
    else {
        return Ok(true);
    };
    let Ok(archived_in_kv) = usize::try_from(archived_in_kv_u64) else {
        return Ok(true);
    };
    if archived_in_kv == 0 || archived_in_kv > outbox.len() {
        return Ok(true);
    }
    let anchor_pos = archived_in_kv - 1;
    if outbox.get(anchor_pos).map(svc_entry_anchor).as_deref() != Some(exp_arch_anchor) {
        return Ok(true);
    }
    if let Some(exp_head) = txn.svc_head_anchor.as_deref() {
        if outbox.first().map(svc_entry_anchor).as_deref() != Some(exp_head) {
            return Ok(true);
        }
    }
    if let Some(exp_prefix) = txn.svc_prefix_anchor.as_deref() {
        if svc_slice_anchor(&outbox[..archived_in_kv]) != exp_prefix {
            return Ok(true);
        }
    }
    let removable = match txn.svc_planned_trim {
        Some(planned) => outbox
            .len()
            .saturating_sub(SVC_OUTBOX_KEEP)
            .min(archived_in_kv)
            .min(planned),
        None => outbox
            .len()
            .saturating_sub(SVC_OUTBOX_KEEP)
            .min(archived_in_kv),
    };
    let Some(new_base) = eff_base.checked_add(removable as u64) else {
        return Ok(true);
    };
    if removable == 0 && new_base == raw_base {
        return Ok(true);
    }
    let mut value = record.value.clone();
    if removable > 0 {
        value["_audit_outbox"] = outbox[removable..].to_vec().into();
    }
    value["_audit_outbox_base"] = new_base.into();
    runtime.admin_cas(&key, Some(&record.generation), &value)
}

/// Deletes `audit:<seq>` keys that are archived and older than the retention window,
/// always keeping the newest `AUDIT_KEEP`. Returns the number of keys deleted.
#[cfg(test)]
fn audit_key_gc(
    runtime: &impl Runtime,
    archived_seq: Option<u64>,
    retention_days: u32,
    reserve: u32,
) -> Result<u32, String> {
    audit_key_gc_leased(
        runtime,
        archived_seq,
        retention_days,
        reserve,
        None,
        None,
        None,
    )
}

fn audit_key_gc_leased<R: Runtime>(
    runtime: &R,
    archived_seq: Option<u64>,
    retention_days: u32,
    reserve: u32,
    lease: Option<&Lease<'_, R>>,
    started: Option<Instant>,
    prelisted_keys: Option<Vec<String>>,
) -> Result<u32, String> {
    let can_mutate = || match (lease, started) {
        (Some(l), Some(s)) => l.can_mutate(s),
        _ => true,
    };
    let Some(archived) = archived_seq else {
        return Ok(0);
    };
    if !can_mutate() || runtime.admin_remaining_calls() < 9 + reserve {
        return Ok(0);
    }
    let keys = match prelisted_keys {
        Some(keys) => keys,
        None => list_keys(runtime, "audit:", 11)?.0,
    };
    if keys.len() <= AUDIT_KEEP {
        return Ok(0);
    }
    let mut seqs: Vec<(u64, String)> = keys
        .into_iter()
        .filter_map(|key| auth_seq(&key).map(|seq| (seq, key)))
        .collect();
    seqs.sort();
    let candidates = seqs.len().saturating_sub(AUDIT_KEEP);
    if candidates == 0 {
        return Ok(0);
    }
    let cutoff = runtime
        .now()
        .saturating_sub(u64::from(retention_days) * 86_400);
    let mut deleted = 0;
    for (seq, key) in seqs.into_iter().take(candidates) {
        if seq > archived
            || !can_mutate()
            || runtime.admin_remaining_calls() < 7 + reserve
            || cache_ops_remaining(runtime) <= FLUSH_CACHE_RESERVE + 1
        {
            break;
        }
        let Some(record) = runtime.admin_get(&key)? else {
            continue;
        };
        if record.value["time"].as_u64().unwrap_or(u64::MAX) >= cutoff {
            break;
        }
        if !can_mutate() {
            break;
        }
        runtime.kv_delete(&key)?;
        deleted += 1;
    }
    Ok(deleted)
}

fn purge_ready_up_to(
    runtime: &impl Runtime,
    cursor: &mut Cursor,
    max_cache_min: u64,
    extra_reserve: u32,
) -> u32 {
    let mut purged = 0;
    let mut failed = false;
    let mut remaining = Vec::new();
    let mut max_hour = cursor.purged_hour;
    for entry in std::mem::take(&mut cursor.purge_due) {
        let (kind, hour, bucket_sid) = &entry;
        let ready = hour * 60 + 59 <= max_cache_min;
        if !ready || failed {
            remaining.push(entry);
            continue;
        }
        if cache_ops_remaining(runtime) <= FLUSH_CACHE_RESERVE + extra_reserve {
            failed = true;
            remaining.push(entry);
            continue;
        }
        let key = format!("fla-log-{kind}-{bucket_sid}-h{hour}");
        match runtime.core_cache_purge(&key) {
            Ok(()) => {
                purged += 1;
                max_hour = max_hour.max(*hour);
            }
            Err(_) => {
                failed = true;
                remaining.push(entry);
            }
        }
    }
    cursor.purge_due = remaining;
    if !failed {
        cursor.purged_hour = max_hour;
    }
    purged
}

#[allow(clippy::too_many_arguments)]
fn finish_active_txn<R: Runtime>(
    runtime: &R,
    sid: &str,
    base_cursor: &mut Cursor,
    txn: &mut PendingTxn,
    settings: &OperationalLogSettings,
    report: &mut FlushReport,
    reserve: u32,
    lease: &Lease<'_, R>,
    started: Instant,
    prelisted_audit_keys: Option<Vec<String>>,
) -> Result<(), String> {
    if gc(runtime, sid, base_cursor, txn, reserve, lease, started)? {
        if !lease.can_mutate(started) {
            report.status = FlushStatus::GcPending;
            return Ok(());
        }
        let next_cursor = build_next_cursor(base_cursor, txn, txn.created_at);
        match commit_cursor_update(runtime, sid, &next_cursor, lease, started)? {
            CursorCommit::Committed => {
                let retention = settings
                    .retention_days_by_kind
                    .get("admin_audit")
                    .copied()
                    .unwrap_or(365);
                audit_key_gc_leased(
                    runtime,
                    next_cursor.audit_seq,
                    retention,
                    reserve,
                    Some(lease),
                    Some(started),
                    prelisted_audit_keys,
                )?;
                report.status = FlushStatus::Committed;
                report.behind = next_cursor.behind;
            }
            CursorCommit::Stopped => {
                report.status = FlushStatus::GcPending;
            }
            CursorCommit::Deferred => {
                report.status = FlushStatus::Deferred;
                report.next_due_at = Some(
                    runtime
                        .now()
                        .saturating_add(crate::admin::schedule::BUSY_RETRY_S),
                );
            }
            CursorCommit::Fenced => {
                return Err("flush_fenced".into());
            }
        }
    } else {
        report.status = FlushStatus::GcPending;
    }
    Ok(())
}

/// True when the oldest pending row is at least twice `flush_max_age_s` old (one KV read).
pub fn flush_overdue(runtime: &impl Runtime, sid: &str, settings: &OperationalLogSettings) -> bool {
    let Ok(Some(record)) = runtime.admin_get(&cursor_key(sid)) else {
        return false;
    };
    let cursor: Cursor = serde_json::from_value(record.value).unwrap_or_default();
    cursor.pending.oldest_min.is_some_and(|minute| {
        runtime.now().saturating_sub(minute * 60) >= 2 * u64::from(settings.flush_max_age_s)
    })
}

/// One tick of the flush. Does nothing before FOS is provisioned (`target` is `None`).
/// `manual` flushes every pending kind and ignores the minimum-interval floor.
pub fn log_flush(
    runtime: &impl Runtime,
    sid: &str,
    target: Option<&FlushTarget<'_>>,
    settings: &OperationalLogSettings,
    manual: bool,
    started: Instant,
) -> Result<FlushReport, String> {
    log_flush_reserving(runtime, sid, target, settings, manual, started, 0)
}

enum ConflictRefresh {
    Skipped,
    Stale,
    Unavailable,
    Fresh(Record),
}

fn mark_busy(runtime: &impl Runtime, report: &mut FlushReport, reason: &'static str) {
    report.status = FlushStatus::Busy;
    report.busy_reason = Some(reason);
    runtime.admin_event(json!({
        "event": "log_flush.busy",
        "level": "warn",
        "reason": reason,
        "cache_ops": runtime.cache_ops(),
        "kv_ops": runtime.kv_ops(),
    }));
}

fn mark_stale_deferred(runtime: &impl Runtime, report: &mut FlushReport) {
    report.status = FlushStatus::Deferred;
    report.busy_reason = Some("stale_confirmation");
    report.next_due_at = Some(
        runtime
            .now()
            .saturating_add(crate::admin::schedule::BUSY_RETRY_S),
    );
}

fn mark_invalid_cursor(
    runtime: &impl Runtime,
    sid: &str,
    record: Option<&Record>,
    error: &str,
    report: &mut FlushReport,
) {
    report.status = FlushStatus::Deferred;
    report.busy_reason = Some("invalid_cursor");
    report.next_due_at = Some(
        runtime
            .now()
            .saturating_add(crate::admin::schedule::BUSY_RETRY_S),
    );
    runtime.admin_event(json!({
        "event": "log_flush.cursor_invalid",
        "level": "error",
        "sid": sid,
        "generation": record.map(|r| r.generation.as_str()),
        "error": error,
        "cache_ops": runtime.cache_ops(),
        "kv_ops": runtime.kv_ops(),
    }));
}

enum LoadCursorError {
    Stale,
    Invalid {
        record: Option<Record>,
        error: String,
    },
    Other(String),
}

fn refresh_cursor_after_conflict(
    runtime: &impl Runtime,
    sid: &str,
    stale_record: &Option<Record>,
    reserve: u32,
) -> ConflictRefresh {
    if runtime.admin_remaining_calls() <= reserve {
        return ConflictRefresh::Skipped;
    }
    let Some(token) = runtime
        .secret("fastly_token")
        .ok()
        .flatten()
        .filter(|t| !t.is_empty())
    else {
        return ConflictRefresh::Skipped;
    };
    match runtime.admin_get_fresh_with_local(&cursor_key(sid), &token, Some(stale_record.clone())) {
        Ok(Some(fresh)) => ConflictRefresh::Fresh(fresh),
        Ok(None) => ConflictRefresh::Unavailable,
        Err(err) if err == STALE_CONFIRMATION_ERR => ConflictRefresh::Stale,
        Err(_) => ConflictRefresh::Unavailable,
    }
}

/// Like [`log_flush`], leaving `reserve` backend calls for the rest of the tick.
pub fn log_flush_reserving(
    runtime: &impl Runtime,
    sid: &str,
    target: Option<&FlushTarget<'_>>,
    settings: &OperationalLogSettings,
    manual: bool,
    started: Instant,
    reserve: u32,
) -> Result<FlushReport, String> {
    let mut report = FlushReport::default();
    let Some(target) = target else {
        return Ok(report);
    };
    report.status = FlushStatus::NotDue;
    if runtime.admin_remaining_calls() < 4 {
        report.status = FlushStatus::Deferred;
        return Ok(report);
    }
    let flush_vcpu_start = runtime.vcpu_ms();
    let mut preloaded_cursor: Option<(Option<Record>, Cursor)> = None;
    let mut did_scan = false;
    let mut resumed_committed = false;

    for attempt in 0..2u8 {
        let now = runtime.now();
        let load_cursor = || -> Result<(Option<Record>, Cursor), LoadCursorError> {
            let record = runtime.admin_get(&cursor_key(sid)).map_err(|err| {
                if err == STALE_CONFIRMATION_ERR {
                    LoadCursorError::Stale
                } else {
                    LoadCursorError::Other(err)
                }
            })?;
            let mut cursor = match parse_cursor(&record) {
                Ok(cursor) => cursor,
                Err(error) => return Err(LoadCursorError::Invalid { record, error }),
            };
            if record.is_none() {
                // A first flush looks back only as far as `read_live` shows unflushed rows without a
                // cursor, so nothing visible disappears and the budgeted scan can catch up.
                let closed_end = (now / 60).saturating_sub(2);
                cursor.scan_min = closed_end.saturating_sub(MAX_SCAN_MIN);
                cursor.cache_min = cursor.scan_min;
                cursor.global_end = closed_end;
            }
            Ok((record, cursor))
        };
        let (mut cursor_record, mut cursor) = match preloaded_cursor.take() {
            Some(loaded) => loaded,
            None => match load_cursor() {
                Ok(loaded) => loaded,
                Err(LoadCursorError::Stale) => {
                    mark_stale_deferred(runtime, &mut report);
                    return Ok(report);
                }
                Err(LoadCursorError::Invalid { record, error }) => {
                    mark_invalid_cursor(runtime, sid, record.as_ref(), &error, &mut report);
                    return Ok(report);
                }
                Err(LoadCursorError::Other(err)) => return Err(err),
            },
        };

        if let Some(txn) = cursor.active_txn.clone() {
            if cursor.is_lease_held(now) {
                mark_busy(runtime, &mut report, "lease_held");
                return Ok(report);
            }
            if runtime.admin_remaining_calls() < 3 {
                report.status = FlushStatus::Deferred;
                return Ok(report);
            }
            let lease_now = runtime.now();
            let expires_at = lease_now.saturating_add(LEASE_SECONDS);
            let owner = runtime
                .random()
                .map(hex::encode)
                .unwrap_or_else(|_| format!("{lease_now}-{}", txn.txn_id));
            let mut claimed_cursor = cursor.clone();
            claimed_cursor.lease_owner = Some(owner.clone());
            claimed_cursor.lease_expires_at = expires_at;
            let Some(prev_gen) = cursor_record.as_ref().map(|r| r.generation.as_str()) else {
                mark_busy(runtime, &mut report, "missing_cursor");
                return Ok(report);
            };
            let (claimed, maybe_gen) = runtime.admin_cas_gen(
                &cursor_key(sid),
                Some(prev_gen),
                &to_value(&claimed_cursor),
            )?;
            if !claimed {
                match refresh_cursor_after_conflict(runtime, sid, &cursor_record, reserve) {
                    ConflictRefresh::Fresh(fresh) => {
                        let fresh_cursor = match parse_cursor(&Some(fresh.clone())) {
                            Ok(cursor) => cursor,
                            Err(error) => {
                                mark_invalid_cursor(
                                    runtime,
                                    sid,
                                    Some(&fresh),
                                    &error,
                                    &mut report,
                                );
                                return Ok(report);
                            }
                        };
                        if fresh_cursor.is_lease_held(runtime.now()) {
                            mark_busy(runtime, &mut report, "lease_held");
                            return Ok(report);
                        }
                        if fresh.generation == prev_gen {
                            mark_stale_deferred(runtime, &mut report);
                            return Ok(report);
                        }
                        if attempt == 0
                            && runtime.admin_remaining_calls().saturating_sub(reserve) >= 4
                            && crate::shell::kv_ops_remaining(runtime) >= 4
                            && runtime.vcpu_ms().saturating_sub(flush_vcpu_start)
                                < FLUSH_VCPU_SOFT_MS
                        {
                            preloaded_cursor = Some((Some(fresh), fresh_cursor));
                            continue;
                        }
                        mark_busy(runtime, &mut report, "cas_conflict");
                        return Ok(report);
                    }
                    ConflictRefresh::Stale => {
                        mark_stale_deferred(runtime, &mut report);
                        return Ok(report);
                    }
                    ConflictRefresh::Skipped | ConflictRefresh::Unavailable => {
                        mark_busy(runtime, &mut report, "cas_conflict");
                        return Ok(report);
                    }
                }
            }
            let lease = Lease::new(runtime, expires_at, owner, maybe_gen);
            let mut live_cursor = claimed_cursor;
            let mut live_txn = txn;
            let outcome: Result<bool, String> = (|| {
                // If `cursor.txn_id` already matches `active_txn.txn_id`, step 4 completed earlier.
                let already_committed =
                    !live_txn.txn_id.is_empty() && live_cursor.txn_id == live_txn.txn_id;
                let mut missing_outputs = BTreeSet::new();
                let mut all_present = already_committed || live_txn.outputs.is_empty();
                if !all_present {
                    let mut found_missing = false;
                    for key in &live_txn.outputs {
                        if !lease.can_mutate(started) {
                            report.status = FlushStatus::Stopped;
                            return Ok(false);
                        }
                        if runtime.admin_remaining_calls() < 2 {
                            report.status = FlushStatus::Deferred;
                            return Ok(false);
                        }
                        if !head_file(runtime, target, key)? {
                            found_missing = true;
                            missing_outputs.insert(key.clone());
                        }
                    }
                    all_present = !found_missing;
                }
                if !all_present {
                    let mut verified_svc: Option<Value> = None;
                    let stale_svc = if live_txn.svc_range.0 < live_txn.svc_range.1 {
                        if cache_ops_remaining(runtime) <= FLUSH_CACHE_RESERVE + 2 {
                            report.status = FlushStatus::Deferred;
                            report.next_due_at = Some(
                                runtime
                                    .now()
                                    .saturating_add(crate::admin::schedule::BUSY_RETRY_S),
                            );
                            return Ok(false);
                        }
                        let svc_rec = runtime.admin_get(&format!("svc:{sid}"))?;
                        if txn_svc_matches(&live_txn, svc_rec.as_ref().map(|r| &r.value)) {
                            verified_svc = svc_rec.map(|r| r.value);
                            false
                        } else {
                            true
                        }
                    } else {
                        false
                    };
                    if stale_svc {
                        if !lease.can_mutate(started) {
                            report.status = FlushStatus::Stopped;
                            return Ok(false);
                        }
                        let delete_calls = live_txn.outputs.len().div_ceil(1000) as u32;
                        let cur_get_calls = u32::from(lease.known_gen().is_none());
                        if runtime.admin_remaining_calls() < delete_calls + cur_get_calls + 1 {
                            report.status = FlushStatus::Deferred;
                            return Ok(false);
                        }
                        delete_files(runtime, target, &live_txn.outputs)?;
                        if !lease.can_mutate(started) {
                            report.status = FlushStatus::Stopped;
                            return Ok(false);
                        }
                        live_cursor.active_txn = None;
                        live_cursor.lease_owner = None;
                        live_cursor.lease_expires_at = 0;
                        match commit_cursor_update(runtime, sid, &live_cursor, &lease, started)? {
                            CursorCommit::Committed => return Ok(true),
                            CursorCommit::Stopped => {
                                report.status = FlushStatus::Stopped;
                                return Ok(false);
                            }
                            CursorCommit::Deferred => {
                                report.status = FlushStatus::Deferred;
                                report.next_due_at = Some(
                                    runtime
                                        .now()
                                        .saturating_add(crate::admin::schedule::BUSY_RETRY_S),
                                );
                                return Ok(false);
                            }
                            CursorCommit::Fenced => {
                                mark_busy(runtime, &mut report, "fenced");
                                return Ok(false);
                            }
                        }
                    }
                    let Some(rows) =
                        read_txn_rows_with(runtime, sid, &live_txn, verified_svc.as_ref())?
                    else {
                        report.status = FlushStatus::Deferred;
                        report.next_due_at = Some(
                            runtime
                                .now()
                                .saturating_add(crate::admin::schedule::BUSY_RETRY_S),
                        );
                        return Ok(false);
                    };
                    let files = build_files(
                        target.ops_prefix,
                        live_txn.start_min,
                        &live_txn.txn_id,
                        live_txn.keep_idle,
                        rows,
                    );
                    if !put_txn_files(
                        runtime,
                        target,
                        files,
                        Some(&missing_outputs),
                        &lease,
                        started,
                        &mut report,
                    )? {
                        return Ok(false);
                    }
                }
                finish_active_txn(
                    runtime,
                    sid,
                    &mut live_cursor,
                    &mut live_txn,
                    settings,
                    &mut report,
                    reserve,
                    &lease,
                    started,
                    None,
                )?;
                Ok(false)
            })();
            lease.release_cursor(sid, &live_cursor);
            let abandoned = outcome?;
            if !abandoned && report.status != FlushStatus::Committed {
                return Ok(report);
            }
            if runtime.admin_remaining_calls().saturating_sub(reserve) < FIXED_CALLS + 4 {
                return Ok(report);
            }
            resumed_committed = !abandoned && report.status == FlushStatus::Committed;
            report.status = FlushStatus::NotDue;
            (cursor_record, cursor) = match load_cursor() {
                Ok(loaded) => loaded,
                Err(LoadCursorError::Stale) => {
                    mark_stale_deferred(runtime, &mut report);
                    return Ok(report);
                }
                Err(LoadCursorError::Invalid { record, error }) => {
                    mark_invalid_cursor(runtime, sid, record.as_ref(), &error, &mut report);
                    return Ok(report);
                }
                Err(LoadCursorError::Other(err)) => return Err(err),
            };
        }

        if cursor.is_lease_held(runtime.now()) {
            mark_busy(runtime, &mut report, "lease_held");
            return Ok(report);
        }

        let old_cache_min = cursor.cache_min;
        let stored = match parse_cursor(&cursor_record) {
            Ok(parsed) => parsed,
            Err(error) => {
                mark_invalid_cursor(runtime, sid, cursor_record.as_ref(), &error, &mut report);
                return Ok(report);
            }
        };
        let generation = cursor_record
            .as_ref()
            .map(|record| record.generation.clone());
        let fresh = cursor_record.is_none();
        let skip = BTreeSet::new();

        let dev_telemetry = super::effective_dev_telemetry(runtime);
        // Keep scan sleep within one Core Cache scan budget (~46 ops after caller and reserve):
        // 3 kinds × 4 shards = 12 ops/min (3 min in dev); 1 kind × 4 shards = 4 ops/min (10 min in prod).
        let max_scan_sleep_s = if dev_telemetry {
            180u64
        } else {
            u64::from(settings.flush_min_interval_s).min(600)
        };
        let floor_scan_max_lag = if dev_telemetry { 2u64 } else { 9u64 };
        let closed_end = (now / 60).saturating_sub(2);
        let has_ready_purge = cursor.purge_due.iter().any(|(_, hour, _)| {
            hour.saturating_mul(60).saturating_add(59) <= closed_end.max(cursor.cache_min)
        });
        let floor_at = cursor
            .last_flush_s
            .saturating_add(u64::from(settings.flush_min_interval_s));
        if !manual
            && !cursor.behind
            && !fresh
            && !has_ready_purge
            && now < floor_at
            && closed_end.saturating_sub(cursor.scan_min) <= floor_scan_max_lag
        {
            if resumed_committed {
                report.status = FlushStatus::Committed;
            }
            report.next_due_at = Some(floor_at.min(now.saturating_add(max_scan_sleep_s)));
            return Ok(report);
        }

        let pre_due = check_due(&cursor, &[], sid, now, settings, manual);
        let hint_eligible = !manual
            && !cursor.behind
            && !fresh
            && cursor.pending.rows < u64::from(settings.flush_max_rows)
            && settings.flush_max_age_s > 0
            && !pre_due.due;
        let mut hint_checked = false;
        let cached_hint = if attempt == 0
            && hint_eligible
            && cache_ops_remaining(runtime) > FLUSH_CACHE_RESERVE
        {
            hint_checked = true;
            read_outbox_hint(runtime, sid).filter(|hint| {
                let age_ok = match hint.oldest_s {
                    Some(oldest) => {
                        now.saturating_sub(oldest) < u64::from(settings.flush_max_age_s)
                    }
                    None => hint.depth == 0,
                };
                let poll_s = outbox_poll_s(hint.depth).min(u64::from(settings.flush_max_age_s));
                hint.depth < OUTBOX_DUE_BATCH as u64
                    && cursor.pending.rows.saturating_add(hint.depth)
                        < u64::from(settings.flush_max_rows)
                    && age_ok
                    && now >= hint.listed_at
                    && now.saturating_sub(hint.listed_at) < poll_s
            })
        } else {
            None
        };
        let (listed, outbox_page, more, outbox_depth, hint_oldest_s) =
            if let Some(hint) = cached_hint {
                (None, Vec::new(), false, hint.depth, Some(hint.oldest_s))
            } else {
                let (raw_listed, more) = list_keys(runtime, &outbox_stem(sid), 1)?;
                let outbox_page = closed_outbox(raw_listed.clone(), sid, now, &skip);
                let depth = outbox_page.len() as u64;
                // A complete first page is the whole outbox; `collect` reuses it instead of listing again.
                (
                    (!more).then_some(raw_listed),
                    outbox_page,
                    more,
                    depth,
                    None,
                )
            };

        let mut kept = Kept::default();
        let scanned = if did_scan {
            Scanned {
                lookups: 0,
                minutes: 0,
                stop: ScanStop::Budget,
            }
        } else {
            // Buckets the scan finds are kept in memory, so only already-pending ones cost a second
            // lookup; reserve for closed outbox keys too so backlog scans cannot starve outbox drains.
            let outbox_reserve_n = outbox_page.len().min(MAX_OUTBOX_BATCH);
            let outbox_ops = if outbox_reserve_n >= OUTBOX_DUE_BATCH {
                post_collect_cache_ops(outbox_reserve_n, false) + 2
            } else {
                0
            };
            let min_collect_ops = COLLECT_MIN_OPS.saturating_sub(u32::from(hint_checked));
            let collect_ops = if pre_due.due || outbox_reserve_n >= OUTBOX_DUE_BATCH {
                (cursor.pending.nonempty.len() as u32 + outbox_ops)
                    .clamp(min_collect_ops, COLLECT_DUE_OPS)
            } else {
                min_collect_ops
            };
            let scan_budget = cache_ops_remaining(runtime)
                .saturating_sub(FLUSH_CACHE_RESERVE)
                .saturating_sub(collect_ops);
            let scan_kinds: &[LogKind] = if dev_telemetry {
                &CACHE_KINDS
            } else {
                &[LogKind::PlatformErrors]
            };
            did_scan = true;
            let scanned = scan(
                runtime,
                sid,
                &mut cursor,
                scan_kinds,
                scan_budget,
                &mut kept,
            );
            report.lookups = scanned.lookups;
            report.scanned_minutes = scanned.minutes;
            scanned
        };
        let due = if let Some(hint_oldest) = hint_oldest_s {
            let mut due = check_due(&cursor, &[], sid, now, settings, manual);
            due.oldest_s = due.oldest_s.into_iter().chain(hint_oldest).min();
            due
        } else {
            let due = check_due(&cursor, &outbox_page, sid, now, settings, manual);
            if !due.due
                && !more
                && outbox_depth < OUTBOX_DUE_BATCH as u64
                && cache_ops_remaining(runtime) > FLUSH_CACHE_RESERVE
            {
                let outbox_oldest_s = outbox_page
                    .iter()
                    .filter_map(|key| outbox_bucket(key, sid))
                    .min();
                store_outbox_hint(
                    runtime,
                    sid,
                    &OutboxHint {
                        listed_at: now,
                        depth: outbox_depth,
                        oldest_s: outbox_oldest_s,
                    },
                    settings.flush_max_age_s,
                );
            }
            due
        };
        report.oldest_pending_s = due.oldest_s;
        report.outbox_depth = outbox_depth;
        if !due.due {
            let max_cache_min = cursor.cache_min;
            let purged = purge_ready_up_to(runtime, &mut cursor, max_cache_min, 2);
            report.purged += purged;
            let mut without_scan = cursor.clone();
            without_scan.scan_min = stored.scan_min;
            without_scan.cache_min = stored.cache_min;
            let max_scan_lag = if dev_telemetry { 4u64 } else { 12u64 };
            let scan_only_advance = !fresh
                && purged == 0
                && matches!(scanned.stop, ScanStop::Done)
                && without_scan == stored
                && closed_end.saturating_sub(stored.scan_min) < max_scan_lag;
            if !scan_only_advance
                && (fresh || cursor != stored)
                && stored.active_txn.is_none()
                && !stored.is_lease_held(runtime.now())
            {
                cursor.lease_owner = None;
                cursor.lease_expires_at = 0;
                runtime.admin_cas(&cursor_key(sid), generation.as_deref(), &to_value(&cursor))?;
            }
            if resumed_committed {
                report.status = FlushStatus::Committed;
            }
            report.next_due_at = Some(if cursor.scan_min < closed_end {
                now.saturating_add(crate::admin::schedule::FLUSH_WAKE_S)
            } else if let Some(oldest) = due.oldest_s.filter(|_| cursor.pending.rows > 0) {
                oldest
                    .saturating_add(u64::from(settings.flush_max_age_s))
                    .max(floor_at)
                    .min(now.saturating_add(max_scan_sleep_s))
                    .max(now.saturating_add(1))
            } else {
                floor_at
                    .max(now.saturating_add(u64::from(settings.flush_min_interval_s)))
                    .min(now.saturating_add(max_scan_sleep_s))
            });
            return Ok(report);
        }

        let avail = runtime.admin_remaining_calls().saturating_sub(reserve);
        if avail < FIXED_CALLS + 1 {
            report.status = FlushStatus::Deferred;
            return Ok(report);
        }
        let Collected {
            mut txn,
            rows,
            audit_keys,
        } = collect(
            runtime, sid, &cursor, &skip, reserve, &mut kept, listed, now,
        )?;
        drop(kept);
        report.outbox_depth = txn.notes.outbox_depth;
        txn.txn_id = txn_id(sid, &txn);
        let mut all_rows = note_rows(sid, &txn);
        all_rows.extend(rows);
        let prepared = build_files(
            target.ops_prefix,
            txn.start_min,
            &txn.txn_id,
            txn.keep_idle,
            all_rows,
        );
        txn.outputs = prepared.iter().map(|(key, _, _)| key.clone()).collect();
        // Step 2: purge only hours already past the previously committed `cache_min`.
        let post_ops = post_collect_cache_ops(txn.outbox_keys.len(), txn.svc_range.1 > 0);
        report.purged += purge_ready_up_to(runtime, &mut cursor, old_cache_min, post_ops);
        let committed_scan_min = cursor.scan_min;
        let timed_out = over_wall_time(runtime, started);
        let lease_now = runtime.now();
        let expires_at = lease_now.saturating_add(LEASE_SECONDS);
        let mut claimed_cursor = cursor.clone();
        claimed_cursor.active_txn = Some(txn.clone());
        let owner = if timed_out {
            claimed_cursor.lease_owner = None;
            claimed_cursor.lease_expires_at = 0;
            String::new()
        } else {
            let owner = runtime
                .random()
                .map(hex::encode)
                .unwrap_or_else(|_| format!("{lease_now}-{}", txn.txn_id));
            claimed_cursor.lease_owner = Some(owner.clone());
            claimed_cursor.lease_expires_at = expires_at;
            owner
        };
        // Step 3: atomically claim the lease and save `active_txn` inside `logs:cursor:{sid}`.
        let (mut claimed, mut maybe_gen1) = runtime.admin_cas_gen(
            &cursor_key(sid),
            generation.as_deref(),
            &to_value(&claimed_cursor),
        )?;
        if !claimed {
            match refresh_cursor_after_conflict(runtime, sid, &cursor_record, reserve) {
                ConflictRefresh::Fresh(fresh_record) => {
                    let fresh_cursor = match parse_cursor(&Some(fresh_record.clone())) {
                        Ok(cursor) => cursor,
                        Err(error) => {
                            mark_invalid_cursor(
                                runtime,
                                sid,
                                Some(&fresh_record),
                                &error,
                                &mut report,
                            );
                            return Ok(report);
                        }
                    };
                    if fresh_cursor.is_lease_held(runtime.now()) {
                        mark_busy(runtime, &mut report, "lease_held");
                        report.next_due_at =
                            Some(now.saturating_add(crate::admin::schedule::BUSY_RETRY_S));
                        return Ok(report);
                    }
                    if fresh_record.generation == generation.as_deref().unwrap_or("") {
                        mark_stale_deferred(runtime, &mut report);
                        return Ok(report);
                    }
                    if fresh_cursor == stored
                        && runtime.admin_remaining_calls() >= reserve.saturating_add(2)
                    {
                        (claimed, maybe_gen1) = runtime.admin_cas_gen(
                            &cursor_key(sid),
                            Some(&fresh_record.generation),
                            &to_value(&claimed_cursor),
                        )?;
                    } else if attempt == 0
                        && runtime.admin_remaining_calls().saturating_sub(reserve) > FIXED_CALLS
                        && crate::shell::kv_ops_remaining(runtime) >= 8
                        && runtime.vcpu_ms().saturating_sub(flush_vcpu_start) < FLUSH_VCPU_SOFT_MS
                    {
                        preloaded_cursor = Some((Some(fresh_record), fresh_cursor));
                        continue;
                    }
                }
                ConflictRefresh::Stale => {
                    mark_stale_deferred(runtime, &mut report);
                    return Ok(report);
                }
                ConflictRefresh::Skipped | ConflictRefresh::Unavailable => {}
            }
        }
        if !claimed {
            mark_busy(runtime, &mut report, "cas_conflict");
            report.next_due_at = Some(if cursor.scan_min < closed_end {
                now.saturating_add(crate::admin::schedule::FLUSH_WAKE_S)
            } else {
                floor_at
                    .max(now.saturating_add(u64::from(settings.flush_min_interval_s)))
                    .min(now.saturating_add(max_scan_sleep_s))
            });
            return Ok(report);
        }
        if timed_out {
            report.status = FlushStatus::Stopped;
            return Ok(report);
        }
        let lease = Lease::new(runtime, expires_at, owner, maybe_gen1);
        let outcome: Result<(), String> = (|| {
            // Step 4: upload Parquet outputs.
            if put_txn_files(
                runtime,
                target,
                prepared,
                None,
                &lease,
                started,
                &mut report,
            )? {
                // Steps 5-6: delete outbox keys, trim svc outbox, then commit next_cursor clearing
                // `active_txn` and the lease.
                finish_active_txn(
                    runtime,
                    sid,
                    &mut claimed_cursor,
                    &mut txn,
                    settings,
                    &mut report,
                    reserve,
                    &lease,
                    started,
                    audit_keys,
                )?;
            }
            Ok(())
        })();
        lease.release_cursor(sid, &claimed_cursor);
        outcome?;
        if report.status == FlushStatus::Committed && !report.behind {
            report.next_due_at = Some(if committed_scan_min < closed_end {
                now.saturating_add(crate::admin::schedule::FLUSH_WAKE_S)
            } else {
                now.saturating_add(u64::from(settings.flush_min_interval_s).min(max_scan_sleep_s))
            });
        }
        return Ok(report);
    }
    mark_busy(runtime, &mut report, "cas_conflict");
    Ok(report)
}

/// Clears unflushed best-effort rows on purpose (audited by the caller). Advances the scan
/// watermark, drops `pending` for the purged kinds, then purges the Core Cache surrogate key.
pub fn clear_cache(
    runtime: &impl Runtime,
    sid: &str,
    kind: Option<LogKind>,
) -> Result<(), ClearError> {
    let failed = |error: String| ClearError::Failed(error);
    let record = runtime.admin_get(&cursor_key(sid)).map_err(failed)?;
    let mut cursor = parse_cursor(&record).map_err(failed)?;
    if cursor.active_txn.is_some() || cursor.is_lease_held(runtime.now()) {
        return Err(ClearError::Busy);
    }
    let closed_end = (runtime.now() / 60).saturating_sub(2);
    match kind {
        Some(kind) => {
            if cursor.scan_min + MAX_SCAN_MIN < closed_end {
                return Err(ClearError::ScanBehind);
            }
            let others: Vec<LogKind> = CACHE_KINDS.into_iter().filter(|k| *k != kind).collect();
            let budget = cache_ops_remaining(runtime).saturating_sub(FLUSH_CACHE_RESERVE);
            let scanned = scan(
                runtime,
                sid,
                &mut cursor,
                &others,
                budget,
                &mut Kept::default(),
            );
            if scanned.stop == ScanStop::Budget {
                return Err(ClearError::ScanBehind);
            }
            if cursor.scan_min < closed_end {
                return Err(ClearError::Failed("scan_incomplete".into()));
            }
            cursor
                .pending
                .nonempty
                .retain(|entry| entry.0 != kind.as_str());
            cursor.purge_due.retain(|entry| entry.0 != kind.as_str());
        }
        None => {
            cursor.pending = Pending::default();
            cursor.purge_due.clear();
        }
    }
    cursor.scan_min = closed_end;
    cursor.pending.recompute();
    cursor.cache_min = match cursor.pending.oldest_min {
        Some(oldest) => oldest.saturating_sub(1).max(cursor.cache_min),
        None => closed_end.max(cursor.cache_min),
    };
    cursor.lease_owner = None;
    cursor.lease_expires_at = 0;
    let committed = runtime
        .admin_cas(
            &cursor_key(sid),
            record.as_ref().map(|r| r.generation.as_str()),
            &to_value(&cursor),
        )
        .map_err(failed)?;
    if !committed {
        return Err(ClearError::Busy);
    }
    let surrogate = kind.map_or("fla-logs-all".to_string(), LogKind::surrogate_key);
    runtime
        .core_cache_purge(&surrogate)
        .map_err(|error| ClearError::Failed(format!("{error:?}")))
}
