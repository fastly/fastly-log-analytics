//! `log_flush`: archives unflushed operational rows to `processed/ops/{kind}/` Parquet files.
//!
//! One global cursor (`logs:cursor:{sid}`) tracks the scan watermark and a summary of pending
//! buckets. A flush persists an immutable manifest (`logs:flush_txn:{sid}`) that carries its
//! lease for fresh runs and the exact cursor it will commit, so a retry rewrites identical files
//! and only a CAS on the cursor generation recorded in the manifest can commit.

use super::{
    audit_event_id, auth_audit_row, bucket_key, outbox_bucket, outbox_stem, schema, svc_audit_row,
    LogKind, OperationalLogSettings, LOG_SHARDS, MAX_SCAN_MIN, OUTBOX_BUCKET_S,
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
    cell::Cell,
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
const FIXED_CALLS: u32 = 9;
/// Cursor, manifest and outbox-list reads spent before a due flush is admitted.
const PRECHECK_CALLS: u32 = 3;
/// Calls a due flush needs once admitted.
pub const FLUSH_MIN_CALLS: u32 = FIXED_CALLS + 1;
/// Calls a due flush needs from its start, pre-check reads included.
pub const FLUSH_TICK_CALLS: u32 = PRECHECK_CALLS + FLUSH_MIN_CALLS;
const MAX_GROUPS: usize = 6;
/// Calls a fresh committed transaction spends after `collect`, besides one PUT per file group,
/// one delete per outbox key and the conditional [`SVC_TRIM_CALLS`]: the manifest write (which
/// also claims the lease), the cursor CAS, and GC's manifest read/write headroom.
const POST_COLLECT_CALLS: u32 = 4;
/// The svc audit outbox trim's read and CAS, spent only when the transaction archived svc rows.
const SVC_TRIM_CALLS: u32 = 2;
/// Bucket bodies a scan keeps in memory for `collect`, so a bucket found and archived by the
/// same flush costs one lookup, not two.
const SCAN_KEEP_BYTES: usize = 16 << 20;
/// Core Cache operations a flush leaves for its caller: up to four telemetry bucket replaces,
/// the status-cache purge and the schedule release, plus two of headroom so an execution stays
/// within the 56-op soft budget the harness and Tick & Budget Health flag (hard limit 64).
pub const FLUSH_CACHE_RESERVE: u32 = 8;
/// Bucket reads a scan leaves for `collect` when nothing looks due yet.
const COLLECT_MIN_OPS: u32 = 8;
/// Bucket reads a scan leaves for `collect` when the pending rows already look due.
const COLLECT_DUE_OPS: u32 = 32;
/// Rows held in memory by one flush; later sources stay pending for the next one.
const MAX_COLLECT_ROWS: usize = 5_000;
const MAX_OUTBOX_BATCH: usize = 8;
pub const FLUSH_VCPU_SOFT_MS: u64 = 700;
/// Cursor entries held in KV; scanning pauses at the cap (cache TTL still bounds data loss and
/// expiry is counted) so a stalled flush cannot grow the cursor value without bound.
const MAX_PENDING_ENTRIES: usize = 1_000;
const KV_PAGE: u32 = 1000;
const MAX_SVC_ENTRIES: u64 = 200;
const FOS_PUT_TIMEOUT: Duration = Duration::from_secs(30);
const CURSOR_PREFIX: &str = "logs:cursor:";
const MANIFEST_PREFIX: &str = "logs:flush_txn:";
const LEASE_KEY: &str = "logs:flush_lease";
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
    /// Last committed flush transaction; a manifest is committed only when this matches its id.
    pub txn_id: String,
    /// `(kind, epoch_hour, sid)` flushed hours whose Core Cache surrogate key is not yet purged.
    pub purge_due: Vec<(String, u64, String)>,
    /// The last flush left sources it could not read within its call, cache-op or size bounds;
    /// the next one is due without waiting for `flush_min_interval_s`.
    pub behind: bool,
}

impl Pending {
    fn recompute(&mut self) {
        self.rows = self.nonempty.iter().map(|entry| entry.3).sum();
        self.oldest_min = self.nonempty.iter().map(|entry| entry.1).min();
    }
}

impl Cursor {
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

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Manifest {
    txn_id: String,
    cursor_generation: Option<String>,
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
    notes: Notes,
    outputs: Vec<String>,
    next_cursor: Cursor,
    created_at: u64,
    committed: bool,
    gc_next: usize,
    gc_done: bool,
    /// Only manifests built before `cron_ticks` retired carry its rows; new ones leave this
    /// false, so resuming an old one rebuilds the same files.
    keep_idle: bool,
    note_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease_owner: Option<String>,
    #[serde(default)]
    lease_expires_at: u64,
}

impl Manifest {
    fn is_lease_held(&self, now: u64) -> bool {
        self.lease_expires_at > now
    }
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

fn manifest_key(sid: &str) -> String {
    format!("{MANIFEST_PREFIX}{sid}")
}

fn parse<T: for<'de> Deserialize<'de> + Default>(record: &Option<Record>) -> T {
    record
        .as_ref()
        .and_then(|record| Deserialize::deserialize(&record.value).ok())
        .unwrap_or_default()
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
/// execution lasts at most 60 s, so a key untouched for a full 120 s bucket is final, which also
/// covers KV's cross-POP propagation delay.
fn closed_bucket(key: &str, sid: &str, now: u64) -> Option<u64> {
    outbox_bucket(key, sid).filter(|bucket| *bucket < (now / OUTBOX_BUCKET_S).saturating_sub(1))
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
    let oldest_s =
        cursor
            .pending
            .oldest_min
            .map(|minute| minute.saturating_mul(60))
            .into_iter()
            .chain(outbox.iter().filter_map(|key| {
                outbox_bucket(key, sid).and_then(|b| b.checked_mul(OUTBOX_BUCKET_S))
            }))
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
    // Wait for a full `MAX_OUTBOX_BATCH` of closed buckets (or `flush_max_age_s`) so a single
    // `cron_runs` row written by a flush does not trigger another flush every `flush_min_interval_s`.
    let closed_outbox = outbox.len() >= MAX_OUTBOX_BATCH;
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

fn manifest_svc_matches(manifest: &Manifest, svc_val: Option<&Value>) -> bool {
    if manifest.svc_range.0 >= manifest.svc_range.1 {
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
    let Some(obs_base) = manifest.svc_observed_base else {
        return false;
    };
    if raw_base != obs_base {
        return false;
    }
    let eff_base = manifest.svc_virtual_base.unwrap_or(obs_base);
    let Some(archived_in_kv_u64) = manifest
        .svc_kv_archived
        .and_then(|kv_arch| kv_arch.checked_sub(raw_base))
        .or_else(|| manifest.svc_range.1.checked_sub(eff_base))
    else {
        return false;
    };
    let Ok(archived_in_kv) = usize::try_from(archived_in_kv_u64) else {
        return false;
    };
    if archived_in_kv == 0 || archived_in_kv > entries.len() {
        return false;
    }
    manifest.svc_prefix_anchor.as_deref()
        == Some(svc_slice_anchor(&entries[..archived_in_kv]).as_str())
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
            if let Some(record) = runtime.admin_get(key)? {
                for line in record.value["ndjson"].as_str().unwrap_or_default().lines() {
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

fn note_rows(sid: &str, manifest: &Manifest) -> Vec<LogRow> {
    let notes = &manifest.notes;
    let now_ms = manifest.note_ms;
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
                    "event_id": audit_event_id(&format!("flush_note:{code}:{sid}"), manifest.start_min),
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
    separate_key: bool,
    released: Cell<bool>,
}

impl<'a, R: Runtime> Lease<'a, R> {
    fn manifest(runtime: &'a R, expires_at: u64, owner: String) -> Self {
        Self {
            runtime,
            expires_at,
            owner,
            separate_key: false,
            released: Cell::new(false),
        }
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

    fn release(self) {
        if !self.separate_key {
            return;
        }
        if !self.is_fresh() {
            if !self.is_unexpired() || self.runtime.admin_remaining_calls() < 2 {
                return;
            }
            let Ok(Some(record)) = self.runtime.admin_get(LEASE_KEY) else {
                return;
            };
            if record.value["owner"].as_str() != Some(self.owner.as_str()) || !self.is_unexpired() {
                return;
            }
        }
        let _ = self.runtime.kv_delete(LEASE_KEY);
    }

    fn release_manifest(self, sid: &str) {
        if self.separate_key
            || self.released.get()
            || !self.is_fresh()
            || self.runtime.admin_remaining_calls() < 2
        {
            return;
        }
        let key = manifest_key(sid);
        let Ok(Some(record)) = self.runtime.admin_get(&key) else {
            return;
        };
        let mut manifest: Manifest = parse(&Some(record.clone()));
        if manifest.lease_owner.as_deref() != Some(self.owner.as_str()) || !self.is_unexpired() {
            return;
        }
        manifest.lease_owner = None;
        manifest.lease_expires_at = 0;
        let _ = self
            .runtime
            .admin_cas(&key, Some(&record.generation), &to_value(&manifest));
    }
}

fn acquire_lease<'a, R: Runtime>(
    runtime: &'a R,
    txn_id: Option<&str>,
) -> Result<Option<Lease<'a, R>>, String> {
    let now = runtime.now();
    let expires_at = now.saturating_add(LEASE_SECONDS);
    let owner = runtime
        .random()
        .map(hex::encode)
        .unwrap_or_else(|_| format!("{now}-{}", txn_id.unwrap_or("")));
    let value = json!({"txn_id": txn_id, "owner": owner, "expires_at": expires_at});
    let current = runtime.admin_get(LEASE_KEY)?;
    let generation = match &current {
        None => None,
        Some(record) if record.value["expires_at"].as_u64().unwrap_or(0) <= now => {
            Some(record.generation.as_str())
        }
        Some(_) => return Ok(None),
    };
    Ok(runtime
        .admin_cas(LEASE_KEY, generation, &value)?
        .then_some(Lease {
            runtime,
            expires_at,
            owner,
            separate_key: true,
            released: Cell::new(false),
        }))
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

fn save_manifest(runtime: &impl Runtime, sid: &str, manifest: &Manifest) -> Result<(), String> {
    let key = manifest_key(sid);
    let generation = runtime.admin_get(&key)?.map(|record| record.generation);
    if runtime.admin_cas(&key, generation.as_deref(), &to_value(manifest))? {
        Ok(())
    } else {
        Err("manifest_conflict".into())
    }
}

/// Removes flushed entries and records the purge obligations for the flushed hours.
fn build_next_cursor(cursor: &Cursor, manifest: &Manifest, now: u64) -> Cursor {
    let mut next = cursor.clone();
    let flushed: BTreeSet<&Entry> = manifest.buckets.iter().collect();
    next.pending
        .nonempty
        .retain(|entry| !flushed.contains(entry));
    next.pending.recompute();
    next.cache_min = match next.pending.oldest_min {
        Some(oldest) => oldest.saturating_sub(1).max(cursor.cache_min),
        None => next.scan_min.max(cursor.cache_min),
    };
    let mut due: BTreeSet<(String, u64, String)> = next.purge_due.iter().cloned().collect();
    for (kind, minute, _, _, bucket_sid) in &manifest.buckets {
        due.insert((kind.clone(), minute / 60, bucket_sid.clone()));
    }
    next.purge_due = due.into_iter().collect();
    if let Some(max_seq) = manifest.auth_keys.iter().filter_map(|k| auth_seq(k)).max() {
        next.audit_seq = Some(max_seq.max(next.audit_seq.unwrap_or(0)));
    }
    let prev_svc_flush_s = cursor
        .last_svc_flush_s
        .or((cursor.last_flush_s > 0).then_some(cursor.last_flush_s));
    if manifest.svc_range.0 < manifest.svc_range.1 {
        next.svc_outbox_archived = manifest.svc_range.1;
        next.svc_kv_archived = manifest.svc_kv_archived;
        next.svc_rebased_base = manifest.svc_virtual_base;
        next.svc_archived_anchor = manifest.svc_archived_anchor.clone();
        next.svc_head_anchor = manifest.svc_head_anchor.clone();
        next.svc_prefix_anchor = manifest.svc_prefix_anchor.clone();
        next.svc_trimmed_base = manifest.svc_trimmed_base;
        next.svc_trimmed_prefix_anchor = manifest.svc_trimmed_prefix_anchor.clone();
        if let Some(obs_base) = manifest.svc_observed_base {
            next.svc_last_base = Some(obs_base);
            if obs_base == 0 {
                if let Some(ref anchor) = manifest.svc_zero_anchor {
                    next.svc_zero_anchor = Some(anchor.clone());
                    next.svc_zero_virtual_base = manifest.svc_zero_virtual_base;
                }
            } else {
                next.svc_zero_anchor = None;
                next.svc_zero_virtual_base = 0;
            }
        } else if let Some(ref anchor) = manifest.svc_zero_anchor {
            next.svc_zero_anchor = Some(anchor.clone());
            next.svc_zero_virtual_base = manifest.svc_zero_virtual_base;
        }
        next.last_svc_flush_s = Some(now);
    } else if manifest.svc_caught_up {
        next.svc_kv_archived = manifest.svc_kv_archived;
        next.svc_rebased_base = manifest.svc_virtual_base;
        next.svc_archived_anchor = manifest.svc_archived_anchor.clone();
        next.svc_head_anchor = manifest.svc_head_anchor.clone();
        next.svc_prefix_anchor = manifest.svc_prefix_anchor.clone();
        next.svc_trimmed_base = manifest.svc_trimmed_base;
        next.svc_trimmed_prefix_anchor = manifest.svc_trimmed_prefix_anchor.clone();
        if let Some(obs_base) = manifest.svc_observed_base {
            next.svc_last_base = Some(obs_base);
            if obs_base == 0 {
                if let Some(ref anchor) = manifest.svc_zero_anchor {
                    next.svc_zero_anchor = Some(anchor.clone());
                    next.svc_zero_virtual_base = manifest.svc_zero_virtual_base;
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
    next.txn_id = manifest.txn_id.clone();
    next.last_flush_s = now;
    next.expired = 0;
    next.dropped = 0;
    next
}

fn manifest_sources(manifest: &Manifest) -> Vec<SourceId> {
    let mut sources: Vec<SourceId> = manifest
        .buckets
        .iter()
        .cloned()
        .map(SourceId::Bucket)
        .collect();
    sources.extend(manifest.outbox_keys.iter().cloned().map(SourceId::Outbox));
    sources.extend(manifest.auth_keys.iter().cloned().map(SourceId::Auth));
    if manifest.svc_range.0 < manifest.svc_range.1 {
        sources.push(SourceId::Svc(manifest.svc_range.0, manifest.svc_range.1));
    }
    sources
}

fn read_manifest_rows_with(
    runtime: &impl Runtime,
    sid: &str,
    manifest: &Manifest,
    verified_svc: Option<&Value>,
) -> Result<Vec<LogRow>, String> {
    let mut rows = note_rows(sid, manifest);
    let mut kept = Kept::default();
    for source in manifest_sources(manifest) {
        rows.extend(read_source_with(
            runtime,
            sid,
            &source,
            &mut kept,
            verified_svc,
            manifest.svc_virtual_base,
        )?);
    }
    Ok(rows)
}

struct Collected {
    manifest: Manifest,
    rows: Vec<LogRow>,
    /// Some source was left for a later flush.
    left: bool,
    /// Prelisted `"audit:"` keys so commit GC skips re-listing; `Some(vec![])` when the
    /// sequential next-key probe found no new audit key, `None` when listing was deferred.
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
    generation: Option<String>,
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
    let mut prefetched_auth: Option<(String, Record)> = None;
    let mut auth_list_deferred = false;
    let (mut auth, all_audit_keys): (Vec<(u64, String)>, Option<Vec<String>>) =
        match cursor.audit_seq {
            None => {
                let (keys, _) = list_keys(runtime, "audit:", 11)?;
                let auth = keys
                    .iter()
                    .filter_map(|key| auth_seq(key).map(|seq| (seq, key.clone())))
                    .collect();
                (auth, Some(keys))
            }
            Some(archived) => {
                let mut auth = Vec::new();
                let mut all_keys = Some(Vec::new());
                if let Some(next_seq) = archived.checked_add(1) {
                    // `state/projection.rs` writes contiguous 20-digit `audit:<seq>` keys and GC only
                    // removes `seq <= archived`, so probing `archived + 1` replaces a Class A list.
                    let next_key = format!("audit:{next_seq:020}");
                    if let Some(record) = runtime.admin_get(&next_key)? {
                        prefetched_auth = Some((next_key.clone(), record));
                        if runtime.admin_remaining_calls() > after(0, 0, false) + 1 {
                            let (keys, _) = list_keys(runtime, "audit:", 11)?;
                            auth = keys
                                .iter()
                                .filter_map(|key| auth_seq(key).map(|seq| (seq, key.clone())))
                                .filter(|(seq, _)| *seq > archived)
                                .collect();
                            all_keys = Some(keys);
                        } else {
                            auth.push((next_seq, next_key));
                            all_keys = None;
                            auth_list_deferred = true;
                        }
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
    queues[0].extend(buckets.into_iter().map(SourceId::Bucket));
    queues[1].extend(outbox.into_iter().map(SourceId::Outbox));
    queues[2].extend(auth.into_iter().map(|(_, key)| SourceId::Auth(key)));
    if spare(1, 0, true) > 1 {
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

    let mut manifest = Manifest {
        cursor_generation: generation,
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
    let mut groups = group_count(&note_rows(sid, &manifest));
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
            if included > 0
                && included.is_multiple_of(8)
                && runtime.vcpu_ms().saturating_sub(vcpu_start) >= FLUSH_VCPU_SOFT_MS
            {
                open = [false; CLASSES];
                left = true;
                break;
            }
            let Some(source) = queues[class].pop_front() else {
                open[class] = false;
                continue;
            };
            let deletes = manifest.outbox_keys.len();
            let has_svc = manifest.svc_range.1 > 0 || matches!(source, SourceId::Svc(..));
            let in_kept = match &source {
                SourceId::Bucket(entry) => LogKind::parse(&entry.0)
                    .map(|kind| bucket_key(kind, &entry.4, entry.1, entry.2))
                    .is_some_and(|key| kept.bodies.contains_key(&key)),
                _ => false,
            };
            let auth_prefetched = matches!(
                &source,
                SourceId::Auth(key) if prefetched_auth.as_ref().is_some_and(|(k, _)| k == key)
            );
            let fits = match &source {
                SourceId::Bucket(_) => {
                    in_kept
                        || (cache_ops_remaining(runtime) > FLUSH_CACHE_RESERVE
                            && unkept_lookups < COLLECT_DUE_OPS
                            && (cache_ops_remaining(runtime) > 16 || unkept_lookups == 0))
                }
                // The read and the key's later delete; a new group is checked once read.
                SourceId::Outbox(_) => {
                    deletes < MAX_OUTBOX_BATCH && spare(groups.len(), deletes, has_svc) >= 2
                }
                SourceId::Svc(..) => spare(groups.len(), deletes, has_svc) >= 1,
                SourceId::Auth(_) => auth_prefetched || spare(groups.len(), deletes, has_svc) >= 2,
            };
            let mut take = fits;
            let mut source_rows = Vec::new();
            if take {
                if matches!(source, SourceId::Bucket(_)) && !in_kept {
                    unkept_lookups += 1;
                }
                source_rows = match (&source, &prefetched_auth) {
                    (SourceId::Auth(key), Some((prefetched_key, record)))
                        if key == prefetched_key =>
                    {
                        auth_seq(key)
                            .map(|seq| {
                                vec![(LogKind::AdminAudit, auth_audit_row(sid, seq, &record.value))]
                            })
                            .unwrap_or_default()
                    }
                    _ => read_source_with(
                        runtime,
                        sid,
                        &source,
                        kept,
                        svc.as_ref(),
                        manifest.svc_virtual_base,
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
                if matches!(source, SourceId::Auth(_) | SourceId::Svc(..))
                    || !matches!(source, SourceId::Bucket(_)) && !fits
                {
                    open[class] = false;
                }
                continue;
            }
            included += 1;
            rows.extend(source_rows);
            match source {
                SourceId::Bucket(entry) => manifest.buckets.push(entry),
                SourceId::Outbox(key) => manifest.outbox_keys.push(key),
                SourceId::Auth(key) => manifest.auth_keys.push(key),
                SourceId::Svc(from, to) => {
                    if manifest.svc_range.0 == manifest.svc_range.1 {
                        manifest.svc_range = (from, to);
                    } else {
                        manifest.svc_range.1 = to;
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
        if manifest.svc_range.0 < manifest.svc_range.1 {
            let archived_in_kv_after = (manifest.svc_range.1 - effective_svc_base) as usize;
            manifest.svc_kv_archived = raw_base.checked_add(archived_in_kv_after as u64);
            manifest.svc_archived_anchor = entries
                .get(archived_in_kv_after.saturating_sub(1))
                .map(svc_entry_anchor);
            manifest.svc_head_anchor = entries.first().map(svc_entry_anchor);
            if archived_in_kv_after > 0 && archived_in_kv_after <= entries.len() {
                manifest.svc_prefix_anchor =
                    Some(svc_slice_anchor(&entries[..archived_in_kv_after]));
                let planned_trim = entries
                    .len()
                    .saturating_sub(SVC_OUTBOX_KEEP)
                    .min(archived_in_kv_after);
                manifest.svc_planned_trim = Some(planned_trim);
                if planned_trim > 0 && planned_trim < archived_in_kv_after {
                    manifest.svc_trimmed_base = effective_svc_base.checked_add(planned_trim as u64);
                    manifest.svc_trimmed_prefix_anchor = Some(svc_slice_anchor(
                        &entries[planned_trim..archived_in_kv_after],
                    ));
                }
            }
        } else if manifest.svc_caught_up {
            manifest.svc_kv_archived = raw_base.checked_add(svc_epoch_archived_in_kv as u64);
            manifest.svc_archived_anchor = if svc_epoch_archived_in_kv > 0 {
                entries
                    .get(svc_epoch_archived_in_kv - 1)
                    .map(svc_entry_anchor)
            } else {
                cursor.svc_archived_anchor.clone()
            };
            manifest.svc_head_anchor = entries.first().map(svc_entry_anchor);
            if svc_epoch_archived_in_kv > 0 && svc_epoch_archived_in_kv <= entries.len() {
                manifest.svc_prefix_anchor =
                    Some(svc_slice_anchor(&entries[..svc_epoch_archived_in_kv]));
            }
        }
    }
    let svc_end = svc.as_ref().map_or(0, |value| {
        effective_svc_base
            .saturating_add(value["_audit_outbox"].as_array().map_or(0, Vec::len) as u64)
    });
    left |= truncated || manifest.svc_range.1.max(svc_effective_archived) < svc_end;
    Ok(Collected {
        manifest,
        rows,
        left,
        audit_keys: all_audit_keys,
    })
}

fn txn_id(sid: &str, manifest: &Manifest) -> String {
    let inputs = json!([
        sid,
        manifest.start_min,
        manifest.buckets,
        manifest.outbox_keys,
        manifest.auth_keys,
        manifest.svc_range,
        manifest.notes,
    ]);
    compute_common::crypto::sha256_hex(inputs.to_string().as_bytes())
}

struct PreparedFiles(Vec<(String, LogKind, Vec<Value>)>);

/// Core of a transaction. `prepared` is `None` on resume, when durable sources are re-read.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn run_txn(
    runtime: &impl Runtime,
    sid: &str,
    target: &FlushTarget<'_>,
    manifest: &mut Manifest,
    prepared: Option<PreparedFiles>,
    started: Instant,
    report: &mut FlushReport,
) -> Result<bool, String> {
    run_txn_with(
        runtime, sid, target, manifest, prepared, None, None, started, report,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_txn_with<R: Runtime>(
    runtime: &R,
    sid: &str,
    target: &FlushTarget<'_>,
    manifest: &mut Manifest,
    prepared: Option<PreparedFiles>,
    verified_svc: Option<&Value>,
    lease: Option<&Lease<'_, R>>,
    started: Instant,
    report: &mut FlushReport,
) -> Result<bool, String> {
    let can_mutate = || {
        lease.map_or_else(
            || !over_wall_time(runtime, started),
            |l| l.can_mutate(started),
        )
    };
    // A fresh transaction (rows in hand) has a new id no cursor can carry yet.
    let already_committed = prepared.is_none()
        && runtime.admin_get(&cursor_key(sid))?.is_some_and(|record| {
            record.value["txn_id"].as_str() == Some(manifest.txn_id.as_str())
        });
    if !already_committed {
        let files = match prepared {
            Some(PreparedFiles(files)) => files,
            None => build_files(
                target.ops_prefix,
                manifest.start_min,
                &manifest.txn_id,
                manifest.keep_idle,
                read_manifest_rows_with(runtime, sid, manifest, verified_svc)?,
            ),
        };
        for (key, kind, file_rows) in files {
            if !can_mutate() {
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
        if !can_mutate() {
            report.status = FlushStatus::Stopped;
            return Ok(false);
        }
        let committed = runtime.admin_cas(
            &cursor_key(sid),
            manifest.cursor_generation.as_deref(),
            &to_value(&manifest.next_cursor),
        )?;
        if !committed {
            return Err("flush_fenced".into());
        }
    }
    // The cursor carrying the txn id is the commit; the GC's manifest write records it, so a
    // second write here would only spend a call a source delete needs.
    manifest.committed = true;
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

enum AbandonOutcome {
    NotFenced,
    Abandoned,
    Deferred,
    Stopped,
}

/// An uncommitted manifest whose cursor generation moved without carrying its txn id can never
/// commit (the CAS is fenced). Drops its orphan outputs and the manifest so the next tick re-plans
/// from the current cursor; sources are untouched, so nothing is lost.
fn abandon_fenced<R: Runtime>(
    runtime: &R,
    sid: &str,
    target: &FlushTarget<'_>,
    manifest: &Manifest,
    cursor_record: &Option<Record>,
    lease: &Lease<'_, R>,
    started: Instant,
) -> Result<AbandonOutcome, String> {
    let moved = cursor_record.as_ref().map(|r| r.generation.as_str())
        != manifest.cursor_generation.as_deref();
    let carries_txn = cursor_record
        .as_ref()
        .is_some_and(|r| r.value["txn_id"].as_str() == Some(manifest.txn_id.as_str()));
    if !moved || carries_txn {
        return Ok(AbandonOutcome::NotFenced);
    }
    if !lease.can_mutate(started) {
        return Ok(AbandonOutcome::Stopped);
    }
    let delete_calls = manifest.outputs.len().div_ceil(1000) as u32;
    if runtime.admin_remaining_calls() < delete_calls + 2 {
        return Ok(AbandonOutcome::Deferred);
    }
    if !lease.can_mutate(started) {
        return Ok(AbandonOutcome::Stopped);
    }
    delete_files(runtime, target, &manifest.outputs)?;
    if !lease.can_mutate(started) {
        return Ok(AbandonOutcome::Stopped);
    }
    runtime.kv_delete(&manifest_key(sid))?;
    Ok(AbandonOutcome::Abandoned)
}

/// Idempotent cleanup driven by a committed manifest. Returns whether everything finished.
/// Every step keeps the purge cursor write, the lease release and the caller's `reserve`.
fn gc<R: Runtime>(
    runtime: &R,
    sid: &str,
    manifest: &mut Manifest,
    reserve: u32,
    newly_committed: bool,
    lease: &Lease<'_, R>,
    started: Instant,
) -> Result<bool, String> {
    let mut progressed = newly_committed;
    // With no svc rows archived (`svc_range.1 == 0`) the trim would remove nothing.
    let trim = if manifest.svc_range.1 > 0 {
        SVC_TRIM_CALLS
    } else {
        0
    };
    // GC manifest read/write headroom plus the caller's reserve (and separate lease release on resume).
    let tail = if lease.separate_key { 3 } else { 2 } + reserve;
    while manifest.gc_next < manifest.outbox_keys.len() {
        if !lease.can_mutate(started) || runtime.admin_remaining_calls() < 1 + trim + tail {
            break;
        }
        runtime.kv_delete(&manifest.outbox_keys[manifest.gc_next])?;
        manifest.gc_next += 1;
        progressed = true;
    }
    let mut done = manifest.gc_next >= manifest.outbox_keys.len();
    if done && trim > 0 {
        done = lease.can_mutate(started)
            && runtime.admin_remaining_calls() >= trim + tail
            && trim_svc_outbox(runtime, sid, manifest)?;
    }
    if done && lease.can_mutate(started) {
        manifest.gc_done = true;
        runtime.kv_delete(&manifest_key(sid))?;
        if !lease.separate_key {
            lease.mark_released();
        }
        Ok(true)
    } else {
        if progressed && lease.can_mutate(started) {
            if !lease.separate_key {
                manifest.lease_owner = None;
                manifest.lease_expires_at = 0;
            }
            save_manifest(runtime, sid, manifest)?;
            if !lease.separate_key {
                lease.mark_released();
            }
        }
        Ok(false)
    }
}

/// Keeps the newest `SVC_OUTBOX_KEEP` entries, never removing one that is not archived.
/// Verifies the exact observed base and entry fingerprint anchor before trimming or rebasing,
/// so `GcPending` or same-tick DR replacements (including same-base `10 -> 10` and shifted-base
/// `10 -> 20` or `10 -> 0`) never lose unarchived entries.
/// A generation conflict leaves the outbox intact; the next tick retries.
fn trim_svc_outbox(runtime: &impl Runtime, sid: &str, manifest: &Manifest) -> Result<bool, String> {
    let key = format!("svc:{sid}");
    let Some(record) = runtime.admin_get(&key)? else {
        return Ok(true);
    };
    let raw_base = record.value["_audit_outbox_base"].as_u64().unwrap_or(0);
    let outbox = record.value["_audit_outbox"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let Some(exp_arch_anchor) = manifest.svc_archived_anchor.as_deref() else {
        return Ok(true);
    };
    let Some(obs_base) = manifest.svc_observed_base else {
        return Ok(true);
    };
    if raw_base != obs_base {
        return Ok(true);
    }
    let eff_base = manifest.svc_virtual_base.unwrap_or(obs_base);
    let Some(archived_in_kv_u64) = manifest
        .svc_kv_archived
        .and_then(|kv_arch| kv_arch.checked_sub(raw_base))
        .or_else(|| manifest.svc_range.1.checked_sub(eff_base))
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
    if let Some(exp_head) = manifest.svc_head_anchor.as_deref() {
        if outbox.first().map(svc_entry_anchor).as_deref() != Some(exp_head) {
            return Ok(true);
        }
    }
    if let Some(exp_prefix) = manifest.svc_prefix_anchor.as_deref() {
        if svc_slice_anchor(&outbox[..archived_in_kv]) != exp_prefix {
            return Ok(true);
        }
    }
    let removable = match manifest.svc_planned_trim {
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
        if seq > archived || !can_mutate() || runtime.admin_remaining_calls() < 7 + reserve {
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

fn purge_ready_up_to(runtime: &impl Runtime, cursor: &mut Cursor, max_cache_min: u64) -> u32 {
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
        if cache_ops_remaining(runtime) <= FLUSH_CACHE_RESERVE {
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
fn finish_committed<R: Runtime>(
    runtime: &R,
    sid: &str,
    manifest: &mut Manifest,
    settings: &OperationalLogSettings,
    report: &mut FlushReport,
    reserve: u32,
    newly_committed: bool,
    lease: &Lease<'_, R>,
    started: Instant,
    prelisted_audit_keys: Option<Vec<String>>,
) -> Result<(), String> {
    if gc(
        runtime,
        sid,
        manifest,
        reserve,
        newly_committed,
        lease,
        started,
    )? {
        let retention = settings
            .retention_days_by_kind
            .get("admin_audit")
            .copied()
            .unwrap_or(365);
        audit_key_gc_leased(
            runtime,
            manifest.next_cursor.audit_seq,
            retention,
            reserve,
            Some(lease),
            Some(started),
            prelisted_audit_keys,
        )?;
        report.status = FlushStatus::Committed;
        report.behind = manifest.next_cursor.behind;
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
    let now = runtime.now();
    let load_cursor = || -> Result<(Option<Record>, Cursor), String> {
        let record = runtime.admin_get(&cursor_key(sid))?;
        let mut cursor: Cursor = parse(&record);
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
    let (mut cursor_record, mut cursor) = load_cursor()?;
    let mut manifest_record = runtime.admin_get(&manifest_key(sid))?;
    let mut manifest: Manifest = parse(&manifest_record);
    // `run_txn` does not write the commit mark separately: a cursor carrying the txn id is it.
    if !manifest.txn_id.is_empty()
        && cursor_record
            .as_ref()
            .is_some_and(|r| r.value["txn_id"].as_str() == Some(manifest.txn_id.as_str()))
    {
        manifest.committed = true;
    }
    let mut skip = BTreeSet::new();

    if manifest_record.is_some()
        && (!manifest.committed || !manifest.gc_done || manifest.is_lease_held(now))
    {
        if manifest.is_lease_held(now) {
            report.status = FlushStatus::Busy;
            return Ok(report);
        }
        if runtime.admin_remaining_calls() < 5 {
            report.status = FlushStatus::Deferred;
            return Ok(report);
        }
        let pre_lease_txn_id = manifest.txn_id.clone();
        let Some(lease) = acquire_lease(runtime, Some(&pre_lease_txn_id))? else {
            report.status = FlushStatus::Busy;
            return Ok(report);
        };
        // Re-read both `manifest_key(sid)` and `cursor_key(sid)` strictly UNDER the lease so
        // a worker holding a stale pre-lease manifest can never delete another worker's already-
        // committed FOS outputs or a newer active transaction's manifest.
        let live_manifest_record = match runtime.admin_get(&manifest_key(sid)) {
            Ok(rec) => rec,
            Err(error) => {
                lease.release();
                return Err(error);
            }
        };
        let (live_cursor_record, live_cursor) = match load_cursor() {
            Ok(pair) => pair,
            Err(error) => {
                lease.release();
                return Err(error);
            }
        };
        cursor_record = live_cursor_record;
        cursor = live_cursor;

        match live_manifest_record {
            None => {
                manifest_record = None;
                lease.release();
                if runtime.admin_remaining_calls().saturating_sub(reserve) < FIXED_CALLS + 4 {
                    return Ok(report);
                }
                report.status = FlushStatus::NotDue;
            }
            Some(live_rec) => {
                let mut live_manifest: Manifest = parse(&Some(live_rec.clone()));
                if live_manifest.txn_id != pre_lease_txn_id
                    || live_manifest.is_lease_held(runtime.now())
                {
                    // A newer manifest superseded `pre_lease_txn_id` (or holds an active lease)
                    // before we acquired the lease: never delete its outputs or manifest.
                    report.status = FlushStatus::Busy;
                    lease.release();
                    return Ok(report);
                }
                if !live_manifest.txn_id.is_empty()
                    && cursor_record.as_ref().is_some_and(|r| {
                        r.value["txn_id"].as_str() == Some(live_manifest.txn_id.as_str())
                    })
                {
                    live_manifest.committed = true;
                }
                if !live_manifest.committed {
                    match abandon_fenced(
                        runtime,
                        sid,
                        target,
                        &live_manifest,
                        &cursor_record,
                        &lease,
                        started,
                    ) {
                        Ok(AbandonOutcome::Abandoned) => {
                            lease.release();
                            return Ok(report);
                        }
                        Ok(AbandonOutcome::Deferred) => {
                            report.status = FlushStatus::Deferred;
                            lease.release();
                            return Ok(report);
                        }
                        Ok(AbandonOutcome::Stopped) => {
                            report.status = FlushStatus::Stopped;
                            lease.release();
                            return Ok(report);
                        }
                        Ok(AbandonOutcome::NotFenced) => {}
                        Err(error) => {
                            lease.release();
                            return Err(error);
                        }
                    }
                    let mut verified_svc: Option<Value> = None;
                    let stale_svc = if live_manifest.svc_range.0 < live_manifest.svc_range.1 {
                        let svc_rec = match runtime.admin_get(&format!("svc:{sid}")) {
                            Ok(rec) => rec,
                            Err(error) => {
                                lease.release();
                                return Err(error);
                            }
                        };
                        if manifest_svc_matches(&live_manifest, svc_rec.as_ref().map(|r| &r.value))
                        {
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
                            lease.release();
                            return Ok(report);
                        }
                        let delete_calls = live_manifest.outputs.len().div_ceil(1000) as u32;
                        if runtime.admin_remaining_calls() < delete_calls + 2 {
                            report.status = FlushStatus::Deferred;
                            lease.release();
                            return Ok(report);
                        }
                        if let Err(error) = delete_files(runtime, target, &live_manifest.outputs) {
                            lease.release();
                            return Err(error);
                        }
                        if !lease.can_mutate(started) {
                            report.status = FlushStatus::Stopped;
                            lease.release();
                            return Ok(report);
                        }
                        if let Err(error) = runtime.kv_delete(&manifest_key(sid)) {
                            lease.release();
                            return Err(error);
                        }
                        manifest_record = None;
                        lease.release();
                        if runtime.admin_remaining_calls().saturating_sub(reserve) < FIXED_CALLS + 4
                        {
                            return Ok(report);
                        }
                        report.status = FlushStatus::NotDue;
                        (cursor_record, cursor) = load_cursor()?;
                    } else {
                        let result = run_txn_with(
                            runtime,
                            sid,
                            target,
                            &mut live_manifest,
                            None,
                            verified_svc.as_ref(),
                            Some(&lease),
                            started,
                            &mut report,
                        );
                        let finished = match result {
                            Ok(true) => finish_committed(
                                runtime,
                                sid,
                                &mut live_manifest,
                                settings,
                                &mut report,
                                reserve,
                                true,
                                &lease,
                                started,
                                None,
                            ),
                            Ok(false) => Ok(()),
                            Err(error) => Err(error),
                        };
                        lease.release();
                        finished?;
                        return Ok(report);
                    }
                } else if !live_manifest.gc_done {
                    skip.extend(live_manifest.outbox_keys.iter().cloned());
                    let finished = finish_committed(
                        runtime,
                        sid,
                        &mut live_manifest,
                        settings,
                        &mut report,
                        reserve,
                        false,
                        &lease,
                        started,
                        None,
                    );
                    lease.release();
                    finished?;
                    if report.status == FlushStatus::GcPending {
                        return Ok(report);
                    }
                    manifest_record = None;
                    if runtime.admin_remaining_calls().saturating_sub(reserve) < FIXED_CALLS + 4 {
                        return Ok(report);
                    }
                    report.status = FlushStatus::NotDue;
                    // Refresh cursor generation after GC finishes.
                    (cursor_record, cursor) = load_cursor()?;
                } else {
                    manifest_record = Some(live_rec);
                    lease.release();
                }
            }
        }
    }
    let generation = cursor_record
        .as_ref()
        .map(|record| record.generation.clone());
    let fresh = cursor_record.is_none();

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
        report.next_due_at = Some(floor_at.min(now.saturating_add(max_scan_sleep_s)));
        return Ok(report);
    }

    // Buckets the scan finds are kept in memory, so only already-pending ones cost a second
    // lookup; a due flush reserves just those, the scan takes the rest.
    let collect_ops = if check_due(&cursor, &[], sid, now, settings, manual).due {
        (cursor.pending.nonempty.len() as u32).clamp(COLLECT_MIN_OPS, COLLECT_DUE_OPS)
    } else {
        COLLECT_MIN_OPS
    };
    let scan_budget = cache_ops_remaining(runtime)
        .saturating_sub(FLUSH_CACHE_RESERVE)
        .saturating_sub(collect_ops);
    let mut kept = Kept::default();
    let scan_kinds: &[LogKind] = if dev_telemetry {
        &CACHE_KINDS
    } else {
        &[LogKind::PlatformErrors]
    };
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
    let (listed, more) = list_keys(runtime, &outbox_stem(sid), 1)?;
    let outbox_page = closed_outbox(listed.clone(), sid, now, &skip);
    // A complete first page is the whole outbox; `collect` reuses it instead of listing again.
    let listed = (!more).then_some(listed);
    let due = check_due(&cursor, &outbox_page, sid, now, settings, manual);
    report.oldest_pending_s = due.oldest_s;
    report.outbox_depth = outbox_page.len() as u64;
    if !due.due {
        let max_cache_min = cursor.cache_min;
        let purged = purge_ready_up_to(runtime, &mut cursor, max_cache_min);
        report.purged = purged;
        let stored: Cursor = parse(&cursor_record);
        let mut without_scan = cursor.clone();
        without_scan.scan_min = stored.scan_min;
        without_scan.cache_min = stored.cache_min;
        let max_scan_lag = if dev_telemetry { 4u64 } else { 12u64 };
        let scan_only_advance = !fresh
            && purged == 0
            && matches!(scanned.stop, ScanStop::Done)
            && without_scan == stored
            && closed_end.saturating_sub(stored.scan_min) < max_scan_lag;
        if !scan_only_advance && (fresh || cursor != stored) {
            if let Some(lease) = acquire_lease(runtime, None)? {
                let written = match runtime.admin_get(&manifest_key(sid)) {
                    Ok(record) => {
                        let open = record.is_some_and(|rec| {
                            let m: Manifest = parse(&Some(rec));
                            !m.committed || m.is_lease_held(runtime.now())
                        });
                        if open {
                            Ok(false)
                        } else {
                            runtime.admin_cas(
                                &cursor_key(sid),
                                generation.as_deref(),
                                &to_value(&cursor),
                            )
                        }
                    }
                    Err(error) => Err(error),
                };
                lease.release();
                written?;
            }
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
        mut manifest,
        rows,
        left,
        audit_keys,
    } = collect(
        runtime,
        sid,
        &cursor,
        generation.clone(),
        &skip,
        reserve,
        &mut kept,
        listed,
        now,
    )?;
    drop(kept);
    report.outbox_depth = manifest.notes.outbox_depth;
    manifest.txn_id = txn_id(sid, &manifest);
    let mut all_rows = note_rows(sid, &manifest);
    all_rows.extend(rows);
    let prepared = PreparedFiles(build_files(
        target.ops_prefix,
        manifest.start_min,
        &manifest.txn_id,
        manifest.keep_idle,
        all_rows,
    ));
    manifest.outputs = prepared.0.iter().map(|(key, _, _)| key.clone()).collect();
    manifest.next_cursor = build_next_cursor(&cursor, &manifest, now);
    manifest.next_cursor.behind = left;
    // Purge only hours already past the previously committed `cache_min` so this single cursor
    // CAS clears them with zero extra KV round-trips and never purges uncommitted data.
    report.purged = purge_ready_up_to(runtime, &mut manifest.next_cursor, cursor.cache_min);
    let committed_scan_min = manifest.next_cursor.scan_min;
    let timed_out = over_wall_time(runtime, started);
    let lease_now = runtime.now();
    let expires_at = lease_now.saturating_add(LEASE_SECONDS);
    let owner = if timed_out {
        String::new()
    } else {
        let owner = runtime
            .random()
            .map(hex::encode)
            .unwrap_or_else(|_| format!("{lease_now}-{}", manifest.txn_id));
        manifest.lease_owner = Some(owner.clone());
        manifest.lease_expires_at = expires_at;
        owner
    };
    // Create-only CAS on `logs:flush_txn:{sid}` atomically claims the fresh-flush lease and
    // persists the immutable manifest without a separate `logs:flush_lease` key.
    let claimed = runtime.admin_cas(
        &manifest_key(sid),
        manifest_record
            .as_ref()
            .map(|record| record.generation.as_str()),
        &to_value(&manifest),
    )?;
    if !claimed {
        report.status = FlushStatus::Busy;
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
    let lease = Lease::manifest(runtime, expires_at, owner);
    let outcome: Result<(), String> = (|| {
        if run_txn_with(
            runtime,
            sid,
            target,
            &mut manifest,
            Some(prepared),
            None,
            Some(&lease),
            started,
            &mut report,
        )? {
            finish_committed(
                runtime,
                sid,
                &mut manifest,
                settings,
                &mut report,
                reserve,
                true,
                &lease,
                started,
                audit_keys,
            )?;
        }
        Ok(())
    })();
    lease.release_manifest(sid);
    outcome?;
    if report.status == FlushStatus::Committed && !report.behind {
        report.next_due_at = Some(if committed_scan_min < closed_end {
            now.saturating_add(crate::admin::schedule::FLUSH_WAKE_S)
        } else {
            now.saturating_add(u64::from(settings.flush_min_interval_s).min(max_scan_sleep_s))
        });
    }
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
    let Some(lease) = acquire_lease(runtime, None).map_err(failed)? else {
        return Err(ClearError::Busy);
    };
    let result = clear_cache_leased(runtime, sid, kind);
    lease.release();
    result
}

fn clear_cache_leased(
    runtime: &impl Runtime,
    sid: &str,
    kind: Option<LogKind>,
) -> Result<(), ClearError> {
    let failed = |error: String| ClearError::Failed(error);
    let manifest_record = runtime.admin_get(&manifest_key(sid)).map_err(failed)?;
    if manifest_record.is_some() {
        let m: Manifest = parse(&manifest_record);
        if !m.committed || m.is_lease_held(runtime.now()) {
            return Err(ClearError::Busy);
        }
    }
    let record = runtime.admin_get(&cursor_key(sid)).map_err(failed)?;
    let mut cursor: Cursor = parse(&record);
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
