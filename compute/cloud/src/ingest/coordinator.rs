//! Ingest coordinator: plans raw objects into shards, fans them out to peer worker executions
//! (`POST /_internal/ingest`, see [`super::worker`]) and commits the plan once every shard has a
//! verified result.
//!
//! The plan (`ingest:plan`, `version: 2`, or 3 with segment shards) freezes its raw keys, shard membership and `plan_id`;
//! output keys carry `<plan_id>s<shard>`, so a retried shard overwrites its own files. Every plan
//! write after creation is fenced: a tick first takes the lease (`attempt + 1`,
//! `lease_until = now + LEASE_S`) by generation CAS, and later writes re-read the plan and only
//! proceed if the attempt is still theirs. A shard that fails `MAX_SHARD_FAILURES` times (transient
//! 5xx, 429, `SlowDown` and transport failures do not count), or a plan built by a release with another conversion schema, is abandoned: a later tick deletes
//! every output named by the plan's intent manifests, then replans the same raw keys under a new
//! `plan_id`.
//!
//! Core Cache: the coordinator makes none itself; its telemetry rows go to the request's log
//! buffer and are flushed with the rest of the tick (a few bucket inserts per log kind).

use super::{
    convert, finish_legacy, held_object, hour_dir, inflight_prefix, legacy_run_id, quarantined,
    raw_key_minute, sample_json, scope, settle_s,
    storage::{Object, Store},
    summary, watermark_value,
    worker::{self, ObjectResult, ShardRequest, ShardResult, SHARD_MAX_OBJECTS},
    BusyReason, Report, DELETEQ_PREFIX, LIST_PAGE, MAX_SWEPT, MAX_WINDOWS_PER_OBJECT,
    SWEEP_INTERVAL_S, SWEEP_LISTS, SWEEP_S, TICK_RESERVE,
};
use crate::{
    admin::{Record, Service},
    shell::Runtime,
    telemetry::{write_log, LogBuffer, WritableLogKind},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

pub const PLAN_VERSION: u64 = 2;
/// A plan with segment shards; releases without segments see it as another release's plan.
pub const SEGMENT_PLAN_VERSION: u64 = 3;
/// Default decompressed bytes per segment (config `ingest_segment_kib`).
pub const DEFAULT_SEGMENT_BYTES: u64 = 6144 * 1024;
pub(super) const MIN_SEGMENT_BYTES: u64 = 64 * 1024;
const RECOVERY_SEGMENT_BYTES: u64 = 1024 * 1024;
/// Assumed gzip/zstd ratio of NDJSON logs when pre-cutting an object by its compressed size. A
/// higher real ratio leaves the open last segment to measure and re-cut the rest.
const ESTIMATED_RATIO: u64 = 5;
/// Most segments one object is cut into at a time so worst-case per-shard metadata reserves fit `PLAN_BYTES`.
pub const MAX_OBJECT_SEGMENTS: u64 = 30;
/// The SDK reads at most this much of a KV value, so a saved plan, with every result its
/// pending shards may still add, stays within it.
pub const PLAN_BYTES: usize = 2_097_152;
/// JSON one window file or summary entry adds beyond its scope and table.
const OUTPUT_JSON_BYTES: usize = 320;
/// JSON one object result adds beyond its key, bad-line sample and outputs.
const OBJECT_JSON_BYTES: usize = 256;
/// JSON one shard result adds beyond its manifest, objects and outputs, with its `failures` entry.
const RESULT_JSON_BYTES: usize = 320;
/// Room for fields a plan gains while it runs (`abandoning`, `sweep_after`, `sweep_next`).
const PLAN_SLACK_BYTES: usize = 4096;
/// Plan lease duration: exceeds `DRAIN_AT + WORKER_LEASE_MARGIN_S` (62s) with 8s headroom for
/// rounding, dispatch latency, and POP clock skew so healthy workers never hit
/// `worker_lease_expired` before their stop deadline.
pub const LEASE_S: u64 = 70;
/// Lease a resumed plan takes when every shard already has a result: the commit happens in
/// this execution, so a tick that dies here only needs to keep the next tick out briefly.
pub const COMMIT_LEASE_S: u64 = 20;
pub const SHARD_MAX_ZSTD_BYTES: u64 = 1024 * 1024;
/// No worker is dispatched once the tick has run this long.
pub const DISPATCH_BY: Duration = Duration::from_secs(10);
/// Workers that have not answered this long after tick start are given up on for this tick.
pub const DRAIN_AT: Duration = Duration::from_secs(32);
/// Stop starting new coordinator dispatches once this much vCPU is spent in the execution.
pub const VCPU_STOP_MS: u64 = 800;
/// Workers stop starting GETs/PUTs this long before the coordinator stops waiting.
const WORKER_MARGIN: Duration = Duration::from_secs(2);
pub const MAX_SHARD_FAILURES: u32 = 3;
pub const DEFAULT_FANOUT: usize = 8;
pub const DEFAULT_RELAY: usize = 4;
pub const MAX_FANOUT: usize = 8;
const MANIFEST_LIMIT: usize = 64 * 1024;
/// Idle narrow sweeps on indexed streams wait this long before running again (half of the
/// `10 * SWEEP_INTERVAL_S` starvation threshold, matching `bundle::CLOSE_SLACK_S`).
const SWEEP_EMPTY_INTERVAL_S: u64 = SWEEP_INTERVAL_S.saturating_mul(5);
/// Calls after the dispatch: results save (re-read + CAS) or commit (fence read, delete queue and
/// watermark).
const AFTER_DISPATCH: u32 = 3;
/// `worker_secret` is read from Secret Store (separate quota from the 32 backend calls).
const DISPATCH_SECRET: u32 = 0;
/// Two state reads, LIST, plan CAS, worker secret, one shard and its fenced tail.
pub(crate) const MIN_PLAN_CALLS: u32 = 3 + 1 + DISPATCH_SECRET + 1 + AFTER_DISPATCH;
/// Calls after the last manifest read of an abandon cleanup: two DeleteObjects, the delete-queue
/// record delete and the fenced save (re-read + CAS).
const CLEANUP_TAIL: u32 = 5;
/// Workers stop starting PUTs this long before their plan's lease expires, so an abandon (which
/// waits for the lease) never races a late write.
pub const WORKER_LEASE_MARGIN_S: u64 = 30;
const _: () = assert!(
    LEASE_S > DRAIN_AT.as_secs() + WORKER_LEASE_MARGIN_S,
    "LEASE_S must exceed DRAIN_AT + WORKER_LEASE_MARGIN_S"
);
/// A raw object counts as a straggler only if FOS dated it this much after the LIST that passed
/// its key returned, allowing for clock skew between Compute and FOS.
pub const UPLOAD_SKEW_S: u64 = 30;

pub struct Options {
    /// Raw stream under `raw/<stream>/` and Parquet table under `processed/<table>/`.
    pub stream: String,
    pub table: String,
    /// Backend calls this run must leave unused (on top of `TICK_RESERVE`).
    pub reserve: u32,
    /// Most worker executions dispatched for ingest shards this tick (1..=`MAX_FANOUT`).
    pub max_width: usize,
    /// Extra `(path, body)` worker requests sent in the same dispatch batch as the shards (or
    /// alone when no shard is dispatched); responses land in `Report::extra_results`.
    pub extra: Vec<(String, Value)>,
    /// Whether this step may advance an active `ingest:backfill` job when forward listing is idle.
    pub allow_backfill: bool,
    /// Whether an idle step may run the straggler sweep (at most once per `SWEEP_INTERVAL_S`).
    pub sweep: bool,
    /// Defer writing `ingest:deleteq:<plan_id>` to KV on clean commits and return it in
    /// `Report::pending_deleteq` for same-tick inline raw deletion.
    pub defer_deleteq: bool,
    /// Decompressed bytes per segment of a large raw object; 0 disables segmenting.
    pub segment_bytes: u64,
    /// Shards per worker call relayed through the worker service (`worker::RELAY_PATH`); 0 or 1
    /// sends each shard directly.
    pub relay: usize,
}

impl Options {
    pub fn request(runtime: &impl Runtime) -> Self {
        Self {
            stream: "request".into(),
            table: "request".into(),
            reserve: 0,
            max_width: fanout_width(runtime),
            extra: Vec::new(),
            allow_backfill: false,
            sweep: false,
            defer_deleteq: false,
            segment_bytes: segment_bytes(runtime),
            relay: relay_shards(runtime),
        }
    }

    /// The RUM beacon stream (`raw/rum/` → `processed/rum/client_vitals/` and
    /// `processed/rum/client_errors/`), which keeps its own plan and watermark.
    pub fn rum(runtime: &impl Runtime) -> Self {
        Self {
            stream: super::rum::STREAM.into(),
            table: super::rum::STREAM.into(),
            sweep: true,
            segment_bytes: 0,
            relay: 0,
            ..Self::request(runtime)
        }
    }
}

/// Config `ingest_fanout`, clamped to `1..=MAX_FANOUT`.
pub fn fanout_width(runtime: &impl Runtime) -> usize {
    runtime
        .config("ingest_fanout")
        .ok()
        .flatten()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_FANOUT)
        .clamp(1, MAX_FANOUT)
}

/// Config `ingest_segment_kib` in bytes, clamped to `MIN_SEGMENT_BYTES..=worker::MAX_SEGMENT_BYTES`.
pub fn segment_bytes(runtime: &impl Runtime) -> u64 {
    runtime
        .config("ingest_segment_kib")
        .ok()
        .flatten()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(DEFAULT_SEGMENT_BYTES, |kib| kib.saturating_mul(1024))
        .clamp(MIN_SEGMENT_BYTES, worker::MAX_SEGMENT_BYTES)
}

/// Config `ingest_relay`, clamped to `0..=worker::MAX_RELAY_SHARDS`.
pub fn relay_shards(runtime: &impl Runtime) -> usize {
    runtime
        .config("ingest_relay")
        .ok()
        .flatten()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_RELAY)
        .min(worker::MAX_RELAY_SHARDS)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Plan {
    pub version: u64,
    pub plan_id: String,
    pub nonce: String,
    pub stream: String,
    pub table: String,
    pub schema: String,
    /// The custom columns `schema` covers, frozen with the plan and sent to every shard.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub custom: Vec<convert::CustomColumn>,
    pub window_s: i64,
    pub raw_keys: Vec<String>,
    pub sizes: Vec<u64>,
    /// Leaf shards only: `<id>a/b` split keys, `<id>rN` split bytes and `<id>w0/w1` split windows.
    pub shards: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub results: BTreeMap<String, ShardResult>,
    #[serde(default)]
    pub failures: BTreeMap<String, u32>,
    /// Shards that failed with `worker_budget_stopped` in this plan.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub budget_stopped: BTreeSet<String>,
    /// Last non-transient error recorded for each failing shard in this plan.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub shard_errors: BTreeMap<String, String>,
    pub attempt: u32,
    pub lease_until: u64,
    #[serde(default)]
    pub more_pending: bool,
    /// Raw objects this plan listed but did not take, or further listing pages: still unconverted
    /// after the commit.
    #[serde(default)]
    pub backlog: bool,
    pub created_at: u64,
    #[serde(default)]
    pub abandoning: Option<String>,
    #[serde(default)]
    pub replans: u32,
    /// Abandon cleanup fell back to sweeping `processed/<table>/` for this plan's token (an intent
    /// manifest was unreadable): the last key listed, `Some("")` before the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweep_after: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub swept: bool,
    /// A straggler-sweep plan: its keys lie below the watermark and are recorded as swept when
    /// it commits, together with `sweep_next`, the sweep cursor to save.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub straggler: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweep_next: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweep_full: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recent_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recent_stop: Option<String>,
    /// Segment shards: each holds one raw key and converts only this decompressed range.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub segments: BTreeMap<String, convert::Segment>,
    /// The parent's median start, shared by both children and frozen across retries.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub window_splits: BTreeMap<String, i64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub segment_bytes: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

pub fn plan_id(
    stream: &str,
    table: &str,
    schema: &str,
    window_s: i64,
    keys: &[String],
    nonce: &str,
) -> String {
    let mut digest = Sha256::new();
    digest.update(format!("{stream}|{table}|{schema}|{window_s}|{nonce}|"));
    for key in keys {
        digest.update(key.as_bytes());
        digest.update(b"\n");
    }
    hex::encode(&digest.finalize()[..6])
}

/// Distinct grid windows a shard is expected to touch, from its raw keys' minute directories
/// and the log period each object spans (plus one for rows routed into a neighbouring window).
fn estimated_windows(keys: &[&str], raw_prefix: &str, window_s: i64, period_s: i64) -> usize {
    let mut windows = BTreeSet::new();
    let mut unknown = 0;
    for key in keys {
        match raw_key_minute(key, raw_prefix) {
            Some(minute) => {
                let first = minute.div_euclid(window_s);
                let last = (minute + period_s.max(60) - 1).div_euclid(window_s);
                windows.extend(first..=last);
            }
            None => unknown += 1,
        }
    }
    windows.len() + unknown + 1
}

/// The grid window of a raw key's minute directory: the window most of its rows land in.
fn primary_window(key: &str, raw_prefix: &str, window_s: i64) -> Option<i64> {
    raw_key_minute(key, raw_prefix).map(|minute| minute.div_euclid(window_s.max(1)))
}

/// Largest `n' <= n` that does not split a primary window between `objects[..n']` and the known
/// objects after it, or `n` when every boundary at or below it would split one.
fn window_cut(
    objects: &[(String, u64)],
    n: usize,
    following_window: Option<i64>,
    raw_prefix: &str,
    window_s: i64,
) -> usize {
    let len = objects.len();
    let window = |i: usize| {
        if i < len {
            primary_window(&objects[i].0, raw_prefix, window_s)
        } else {
            following_window
        }
    };
    if n == 0 || n > len {
        return n;
    }
    let mut cut = n;
    while cut > 0 && window(cut).is_some() && window(cut - 1) == window(cut) {
        cut -= 1;
    }
    if cut == 0 {
        n
    } else {
        cut
    }
}

/// Window-affine, key-ordered packing of `objects` into at most `width` shards. Each shard holds
/// at most `SHARD_MAX_OBJECTS >> replans` objects and `SHARD_MAX_ZSTD_BYTES`, and its objects plus
/// expected windows fit one worker budget. Objects of one primary window stay in one shard when
/// they fit one, so each shard writes a window's summary only once per run instead of every
/// shard its keys straddle. Returns the shards; objects past them are left over.
#[allow(clippy::too_many_arguments)]
fn pack(
    objects: &[(String, u64)],
    width: usize,
    replans: u32,
    raw_prefix: &str,
    window_s: i64,
    period_s: i64,
    balance: bool,
    puts_per_window: usize,
) -> Vec<Vec<(String, u64)>> {
    let cap = (SHARD_MAX_OBJECTS >> replans.min(8)).max(1);
    let zstd_bytes: u64 = objects.iter().map(|o| o.1).sum();
    let wanted = objects
        .len()
        .div_ceil(cap)
        .max(zstd_bytes.div_ceil(SHARD_MAX_ZSTD_BYTES) as usize)
        .clamp(1, width.max(1));
    let per = if balance {
        cap.min(objects.len().div_ceil(wanted)).max(1)
    } else {
        cap
    };
    let fits = |shard: &[(String, u64)], extra: &[(String, u64)], limit: usize| {
        let zstd_bytes: u64 = shard.iter().chain(extra).map(|o| o.1).sum();
        let keys: Vec<&str> = shard.iter().chain(extra).map(|o| o.0.as_str()).collect();
        keys.len() <= limit
            && zstd_bytes <= SHARD_MAX_ZSTD_BYTES
            && estimated_windows(&keys, raw_prefix, window_s, period_s)
                <= worker::window_room_for(keys.len(), puts_per_window)
    };
    let mut shards: Vec<Vec<(String, u64)>> = Vec::new();
    let mut current: Vec<(String, u64)> = Vec::new();
    let mut groups = Vec::new();
    let mut start = 0;
    while start < objects.len() {
        let window = primary_window(&objects[start].0, raw_prefix, window_s);
        let end = if window.is_some() {
            start
                + objects[start..]
                    .iter()
                    .take_while(|o| primary_window(&o.0, raw_prefix, window_s) == window)
                    .count()
        } else {
            start + 1
        };
        groups.push((window, &objects[start..end]));
        start = end;
    }
    for (idx, &(window, group)) in groups.iter().enumerate() {
        // A whole window joins a shard that is below its balanced share and can hold it (unless
        // enough width remains to keep each primary window isolated when splitting across shards),
        // or opens a fresh shard; only a window larger than one shard is dealt object by object.
        let remaining_groups = groups.len() - idx;
        let isolate_window =
            wanted > 1 && window.is_some() && shards.len() + 1 + remaining_groups <= width;
        if !isolate_window
            && !current.is_empty()
            && current.len() < per
            && fits(&current, group, per)
        {
            current.extend_from_slice(group);
            continue;
        }
        if fits(&[], group, cap) {
            if !current.is_empty() {
                shards.push(std::mem::take(&mut current));
                if shards.len() >= width {
                    return shards;
                }
            }
            current.extend_from_slice(group);
            continue;
        }
        if !current.is_empty() && shards.len() + 1 < width {
            shards.push(std::mem::take(&mut current));
        }
        for object in group {
            if !current.is_empty() && !fits(&current, std::slice::from_ref(object), per) {
                shards.push(std::mem::take(&mut current));
                if shards.len() >= width {
                    return shards;
                }
            }
            current.push(object.clone());
        }
    }
    if !current.is_empty() {
        shards.push(current);
    }
    shards
}

/// Segments a raw object of `zstd_bytes` compressed bytes is cut into up front (0: converted whole).
fn segment_count(zstd_bytes: u64, segment_bytes: u64) -> u64 {
    let estimate = zstd_bytes.saturating_mul(ESTIMATED_RATIO);
    if segment_bytes == 0
        || zstd_bytes > super::SEGMENT_READ_LIMIT as u64
        || estimate <= segment_bytes
    {
        return 0;
    }
    estimate.div_ceil(segment_bytes)
}

/// `segment_bytes`, raised (to whole KiB) so `decompressed` bytes take at most
/// `MAX_OBJECT_SEGMENTS` segments.
fn capped_segment_bytes(segment_bytes: u64, decompressed: u64) -> u64 {
    segment_bytes.max(decompressed.div_ceil(MAX_OBJECT_SEGMENTS).div_ceil(1024) * 1024)
}

struct CountingWriter(usize);

impl std::io::Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) fn json_len_bytes<T: Serialize + ?Sized>(value: &T) -> usize {
    let mut counter = CountingWriter(0);
    serde_json::to_writer(&mut counter, value).map_or(usize::MAX, |()| counter.0)
}

pub(super) fn try_json_len_bytes<T: Serialize + ?Sized>(value: &T) -> Result<usize, String> {
    let mut counter = CountingWriter(0);
    serde_json::to_writer(&mut counter, value)
        .map(|()| counter.0)
        .map_err(|e| e.to_string())
}

fn json_len(text: &str) -> usize {
    let mut counter = CountingWriter(0);
    serde_json::to_writer(&mut counter, text).map_or(text.len() * 6 + 2, |()| counter.0)
}

/// Most JSON the result of pending shard `id` can add to the plan.
fn result_reserve(plan: &Plan, scope_json: usize, id: &str) -> usize {
    let keys = &plan.shards[id];
    let windows = worker::window_room(keys.len()).min(MAX_WINDOWS_PER_OBJECT * keys.len());
    let output = scope_json + plan.table.len() + OUTPUT_JSON_BYTES;
    let per_object = windows.min(MAX_WINDOWS_PER_OBJECT) * output;
    let objects: usize = keys
        .iter()
        .map(|key| json_len(key) + OBJECT_JSON_BYTES + 6 * worker::SAMPLE_BYTES + 2 + per_object)
        .sum();
    RESULT_JSON_BYTES
        + 2 * id.len()
        + scope_json
        + plan.plan_id.len()
        + 2 * windows * output
        + windows * (super::file_metadata::METADATA_BYTES + 32)
        + objects
}

/// JSON pending shard `id` adds to the plan now and at most once it answers.
fn pending_bytes(plan: &Plan, scope_json: usize, id: &str) -> usize {
    let entry: usize = 4
        + json_len(id)
        + plan.shards[id]
            .iter()
            .map(|k| json_len(k) + 1)
            .sum::<usize>();
    let segment = plan.segments.get(id).map_or(0, |_| json_len(id) + 64);
    entry + segment + result_reserve(plan, scope_json, id)
}

/// The plan's JSON once every pending shard has answered, at most.
fn projected_bytes(plan: &Plan, scope_json: usize) -> usize {
    let pending: usize = plan
        .shards
        .keys()
        .filter(|id| !plan.results.contains_key(*id))
        .map(|id| result_reserve(plan, scope_json, id))
        .sum();
    json_len_bytes(plan)
        .saturating_add(PLAN_SLACK_BYTES)
        .saturating_add(pending)
}

/// Drops the trailing objects (all shards of each) of a new plan until its projected JSON fits
/// `PLAN_BYTES`; keeps at least the first object's shards.
fn fit_plan(plan: &mut Plan, scope_json: usize) {
    let mut ids: Vec<String> = plan.shards.keys().cloned().collect();
    ids.sort_by_key(|id| id.parse::<usize>().unwrap_or(usize::MAX));
    let skeleton = Plan {
        shards: BTreeMap::new(),
        segments: BTreeMap::new(),
        raw_keys: Vec::new(),
        sizes: Vec::new(),
        ..plan.clone()
    };
    let mut total = json_len_bytes(&skeleton).saturating_add(PLAN_SLACK_BYTES);
    let mut objects = 0;
    let mut keep = (0, 0);
    for (i, id) in ids.iter().enumerate() {
        total = total.saturating_add(pending_bytes(plan, scope_json, id));
        for key in &plan.shards[id] {
            if plan.raw_keys.get(objects) == Some(key) {
                total += 2 * json_len(key) + 22;
                objects += 1;
            }
        }
        let boundary = ids
            .get(i + 1)
            .is_none_or(|next| plan.shards[next].first() != plan.shards[id].last());
        if boundary && (total <= PLAN_BYTES || keep.0 == 0) {
            keep = (i + 1, objects);
        }
        if total > PLAN_BYTES && keep.0 > 0 {
            break;
        }
    }
    for id in &ids[keep.0..] {
        plan.shards.remove(id);
        plan.segments.remove(id);
    }
    plan.raw_keys.truncate(keep.1);
    plan.sizes.truncate(keep.1);
}

/// `segment_bytes`-sized segments from `start`, the last one open-ended.
fn cut(start: u64, count: u64, segment_bytes: u64) -> impl Iterator<Item = convert::Segment> {
    (0..count).map(move |i| convert::Segment {
        start: start + i * segment_bytes,
        end: (i + 1 < count).then(|| start + (i + 1) * segment_bytes),
    })
}

struct Layout {
    shards: BTreeMap<String, Vec<String>>,
    segments: BTreeMap<String, convert::Segment>,
    /// Leading objects laid out; the rest are left over.
    taken: usize,
}

/// [`pack`] for objects converted whole; an object large enough to segment becomes one shard per
/// segment. Stops once `width` shards are laid out (a segmented object may pass it).
#[allow(clippy::too_many_arguments)]
fn layout(
    objects: &[(String, u64)],
    width: usize,
    replans: u32,
    raw_prefix: &str,
    window_s: i64,
    period_s: i64,
    balance: bool,
    segment_bytes: u64,
    puts_per_window: usize,
) -> Layout {
    let mut shards: Vec<(Vec<String>, Option<convert::Segment>)> = Vec::new();
    let mut taken = 0;
    while taken < objects.len() && shards.len() < width {
        let (key, zstd_bytes) = &objects[taken];
        let count = segment_count(*zstd_bytes, segment_bytes);
        if count > 0 {
            shards.extend(cut(0, count, segment_bytes).map(|s| (vec![key.clone()], Some(s))));
            taken += 1;
            continue;
        }
        let run = objects[taken..]
            .iter()
            .position(|o| segment_count(o.1, segment_bytes) > 0)
            .map_or(objects.len(), |p| taken + p);
        let packed = pack(
            &objects[taken..run],
            width - shards.len(),
            replans,
            raw_prefix,
            window_s,
            period_s,
            balance,
            puts_per_window,
        );
        let packed_objects: usize = packed.iter().map(Vec::len).sum();
        shards.extend(
            packed
                .into_iter()
                .map(|shard| (shard.into_iter().map(|o| o.0).collect(), None)),
        );
        taken += packed_objects;
        if taken < run {
            break;
        }
    }
    let mut out = Layout {
        shards: BTreeMap::new(),
        segments: BTreeMap::new(),
        taken,
    };
    for (index, (keys, segment)) in shards.into_iter().enumerate() {
        let id = index.to_string();
        if let Some(segment) = segment {
            out.segments.insert(id.clone(), segment);
        }
        out.shards.insert(id, keys);
    }
    out
}

fn plan_version(segments: &BTreeMap<String, convert::Segment>) -> u64 {
    if segments.is_empty() {
        PLAN_VERSION
    } else {
        SEGMENT_PLAN_VERSION
    }
}

struct Ctx<'a, 'b, R: Runtime> {
    store: &'a Store<'b, R>,
    buffer: &'a LogBuffer,
    options: &'a Options,
    report: &'a mut Report,
    extras_sent: bool,
    /// Conversion identity: the request catalog plus the service's committed and enabled custom
    /// fields, or the fixed RUM schemas (no custom columns).
    schema_hash: String,
    custom: Vec<convert::CustomColumn>,
    plan_key: String,
    watermark_key: String,
    watermark_updated: bool,
    /// Pending `raw_scan` / `raw_scan_stop` (and optionally `raw_scan_due`) clear deferred so an
    /// imminent `sweep()` or straggler commit folds it into one watermark CAS.
    pending_recent_clear: Option<bool>,
    vcpu_start: u64,
}

impl<R: Runtime> Ctx<'_, '_, R> {
    fn runtime(&self) -> &R {
        self.store.runtime
    }
    fn within_vcpu(&self) -> bool {
        self.runtime().vcpu_ms().saturating_sub(self.vcpu_start) < VCPU_STOP_MS
    }
    fn reserve(&self) -> u32 {
        let extra = self.options.extra.len() as u32;
        self.options.reserve + TICK_RESERVE + extra + if extra > 0 { DISPATCH_SECRET } else { 0 }
    }
    fn elapsed(&self) -> Duration {
        self.runtime().admin_elapsed(self.store.started)
    }
    fn raw_prefix(&self) -> String {
        format!("{}raw/{}/", scope(self.store.service), self.options.stream)
    }
    fn puts_per_window(&self) -> usize {
        if !self.rum() && super::cmcd_summary::schema_has_cmcd(&self.custom) {
            worker::CMCD_PUTS_PER_WINDOW
        } else {
            worker::DEFAULT_PUTS_PER_WINDOW
        }
    }
    fn rum(&self) -> bool {
        self.options.stream == super::rum::STREAM
    }
    /// The logging period of this step's stream's endpoint.
    fn log_period(&self) -> u32 {
        if self.rum() {
            self.store.service.rum.log_period
        } else {
            self.store.service.log_period
        }
    }
    fn period_s(&self) -> i64 {
        i64::from(self.log_period())
    }
    fn window_s(&self) -> i64 {
        super::window_seconds_for_period(self.runtime(), self.log_period())
    }
    fn settled(&self, key: &str, raw_prefix: &str, now: u64) -> bool {
        let settle = settle_s(self.log_period());
        raw_key_minute(key, raw_prefix).is_none_or(|minute| minute as u64 + settle <= now)
    }
    fn processed_prefix(&self) -> String {
        format!(
            "{}processed/{}/",
            scope(self.store.service),
            self.options.table
        )
    }
    /// Shard dispatches that fit after `before` more calls, the worker-secret read and the
    /// post-dispatch writes.
    fn width_room(&self, before: u32) -> usize {
        let reserve =
            self.options.reserve + TICK_RESERVE + self.options.extra.len() as u32 + DISPATCH_SECRET;
        self.runtime()
            .admin_remaining_calls()
            .saturating_sub(before + AFTER_DISPATCH + reserve) as usize
    }
}

/// Runs one ingest step for `options.stream` → `options.table`; see the module docs.
pub fn coordinate<R: Runtime>(
    runtime: &R,
    service: &Service,
    access_key: &str,
    secret_key: &str,
    started: Instant,
    buffer: &LogBuffer,
    options: &Options,
) -> Result<Report, String> {
    let (report, result) = coordinate_reporting(
        runtime, service, access_key, secret_key, started, buffer, options,
    );
    result.map(|()| report)
}

/// [`coordinate`], but the report (with `extra_results`) comes back even when the step fails,
/// because the extra requests may have run regardless.
pub fn coordinate_reporting<R: Runtime>(
    runtime: &R,
    service: &Service,
    access_key: &str,
    secret_key: &str,
    started: Instant,
    buffer: &LogBuffer,
    options: &Options,
) -> (Report, Result<(), String>) {
    let before = runtime.admin_remaining_calls();
    let store = Store {
        runtime,
        service,
        access_key: access_key.into(),
        secret_key: secret_key.into(),
        started,
        vcpu_start: runtime.vcpu_ms(),
    };
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("cron:ingest");
    }
    let mut report = Report::default();
    let (schema_hash, custom) = if options.stream == super::rum::STREAM {
        (super::rum::schema_hash().to_owned(), Vec::new())
    } else {
        let schema = convert::RequestSchema::for_service(service);
        (schema.hash().to_owned(), schema.custom().to_vec())
    };
    let mut ctx = Ctx {
        store: &store,
        buffer,
        options,
        report: &mut report,
        extras_sent: false,
        schema_hash,
        custom,
        plan_key: super::plan_key(&options.stream),
        watermark_key: super::watermark_key(&options.stream),
        watermark_updated: false,
        pending_recent_clear: None,
        vcpu_start: runtime.vcpu_ms(),
    };
    let result = step(&mut ctx);
    if !ctx.extras_sent && !options.extra.is_empty() {
        ctx.report.extra_results = if ctx.elapsed() < DISPATCH_BY {
            runtime.worker_dispatch(&options.extra, DRAIN_AT.saturating_sub(ctx.elapsed()))
        } else {
            options
                .extra
                .iter()
                .map(|_| Err("dispatch_window_passed".into()))
                .collect()
        };
    }
    report.backend_calls = before.saturating_sub(runtime.admin_remaining_calls());
    (report, result)
}

fn step<R: Runtime>(ctx: &mut Ctx<'_, '_, R>) -> Result<(), String> {
    let runtime = ctx.store.runtime;
    let record = runtime.admin_get(&ctx.plan_key)?;
    let version = record.as_ref().map(|r| r.value["version"].clone());
    if version.as_ref().is_some_and(|v| {
        !v.is_null() && v.as_u64() != Some(PLAN_VERSION) && v.as_u64() != Some(SEGMENT_PLAN_VERSION)
    }) {
        // Another release owns this plan; replacing it here would duplicate its rows.
        ctx.report.mark_busy(BusyReason::PlanVersion);
        return Ok(());
    }
    let watermark = runtime.admin_get(&ctx.watermark_key)?;
    let committed = watermark
        .as_ref()
        .and_then(|r| r.value["run_id"].as_str().map(str::to_owned));
    if let Some(record) = &record {
        if let Some(run_id) = legacy_run_id(&record.value) {
            if committed.as_deref() != Some(run_id) {
                if !commit_fields(ctx, 2 + AFTER_DISPATCH)? {
                    return Ok(());
                }
                return finish_legacy(
                    ctx.store,
                    record.value.clone(),
                    watermark.as_ref(),
                    ctx.buffer,
                    ctx.report,
                );
            }
        } else if !record.value["version"].is_null() {
            let plan: Plan =
                Deserialize::deserialize(&record.value).map_err(|_| "ingest_plan_invalid")?;
            if committed.as_deref() != Some(plan.plan_id.as_str()) {
                return resume(ctx, plan, &record.generation, watermark.as_ref());
            }
        }
    }
    if !ctx.rum()
        && ctx.options.sweep
        && watermark.as_ref().is_some_and(|record| {
            !record.value["raw_sources"].is_null()
                && record.value["raw_scan_due"] != true
                && runtime.now()
                    >= record.value["sweep"]["at"]
                        .as_u64()
                        .unwrap_or(0)
                        .saturating_add(SWEEP_INTERVAL_S.saturating_mul(10))
        })
    {
        sweep(ctx, record.as_ref(), watermark.as_ref())?;
        ctx.report.more_pending = true;
        return Ok(());
    }
    plan_new(ctx, record.as_ref(), watermark.as_ref())?;
    let report = &ctx.report;
    let idle =
        report.listed == 0 && report.shards_dispatched == 0 && !report.busy && !report.more_pending;
    if ctx.options.sweep && idle && sweep_eligible(ctx, watermark.as_ref()) {
        if ctx.watermark_updated {
            let latest = runtime.admin_get(&ctx.watermark_key)?;
            sweep(ctx, record.as_ref(), latest.as_ref())?;
        } else {
            sweep(ctx, record.as_ref(), watermark.as_ref())?;
        }
    }
    flush_recent_clear(ctx, watermark.as_ref())?;
    Ok(())
}

/// Locks custom fields before planning or converting a v1 retry: each schema field is marked
/// `committed` in `svc:<id>` so its name and type can no longer change.
/// Returns false, having planned nothing, when the config changed since the
/// tick loaded it, the write lost a race or fewer than `after` calls would remain; a later tick
/// retries.
fn commit_fields<R: Runtime>(ctx: &mut Ctx<'_, '_, R>, after: u32) -> Result<bool, String> {
    let names: BTreeSet<String> = ctx.custom.iter().map(|c| c.name.clone()).collect();
    let pending = |fields: &Value| -> bool {
        fields["custom_fields"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|f| {
                f["committed"] != true && f["name"].as_str().is_some_and(|n| names.contains(n))
            })
    };
    if !pending(&ctx.store.service.log_fields) {
        return Ok(true);
    }
    // The job owns the service generation. Wait to lock new columns rather than
    // consuming activated rows under the old schema or racing the job's CAS.
    if ctx.store.service.pending_job_id.is_some() {
        ctx.report.more_pending = true;
        return Ok(false);
    }
    let runtime = ctx.store.runtime;
    if runtime.admin_remaining_calls() < ctx.reserve() + 2 + after {
        ctx.report.more_pending = true;
        return Ok(false);
    }
    let key = format!("svc:{}", ctx.store.service.service_id);
    let Some(record) = runtime.admin_get(&key)? else {
        ctx.report.mark_busy(BusyReason::ServiceMissing);
        return Ok(false);
    };
    let mut value = record.value;
    let current = Service::deserialize(&value).map_err(|_| "invalid_service")?;
    if current.pending_job_id.is_some()
        || convert::RequestSchema::for_service(&current).hash() != ctx.schema_hash
    {
        ctx.report.mark_busy(BusyReason::ServiceChanged);
        return Ok(false);
    }
    if !pending(&value["log_fields"]) {
        return Ok(true);
    }
    let mut committed = Vec::new();
    if let Some(fields) = value["log_fields"]["custom_fields"].as_array_mut() {
        for field in fields {
            let name = field["name"].as_str().unwrap_or_default().to_owned();
            if field["committed"] != true && names.contains(&name) {
                field["committed"] = true.into();
                committed.push(name);
            }
        }
    }
    let audit = json!({"actor": "system:ingest", "at": runtime.now(),
        "event": "custom_fields.committed", "fields": committed,
        "config_version": value["config_version"]});
    value["_audit"] = audit.clone();
    // Capped like an admin save's outbox; a full one loses only this entry, never the lock.
    match value["_audit_outbox"].as_array_mut() {
        Some(outbox) if outbox.len() < 4096 => outbox.push(audit),
        Some(_) => {}
        None => value["_audit_outbox"] = json!([audit]),
    }
    if !runtime.admin_cas(&key, Some(&record.generation), &value)? {
        ctx.report.mark_busy(BusyReason::CasConflict);
        return Ok(false);
    }
    Ok(true)
}

fn new_nonce(runtime: &impl Runtime) -> Result<String, String> {
    Ok(hex::encode(&runtime.random()?[..8]))
}

fn shard_map(shards: Vec<Vec<(String, u64)>>) -> BTreeMap<String, Vec<String>> {
    shards
        .into_iter()
        .enumerate()
        .map(|(index, shard)| (index.to_string(), shard.into_iter().map(|o| o.0).collect()))
        .collect()
}

fn plan_new<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    record: Option<&Record>,
    watermark: Option<&Record>,
) -> Result<(), String> {
    let runtime = ctx.store.runtime;
    let raw_prefix = ctx.raw_prefix();
    let window_s = ctx.window_s();
    let start_after = watermark.and_then(|r| r.value["key"].as_str().map(str::to_owned));
    let now = runtime.now();
    let mut recent_after = None;
    let mut recent_stop = None;
    let mut candidates = Vec::new();
    let scan_due = !ctx.rum()
        && ctx.options.sweep
        && watermark.is_some_and(|r| r.value["raw_scan_due"] == true);
    let recent_floor = coalesce_recent_floor(ctx, record, watermark);
    let mut prefetched_recent = None;
    let page = if let Some(floor) = recent_floor.as_deref() {
        let combined = ctx
            .store
            .list(&raw_prefix, Some(floor), None, LIST_PAGE, None)?;
        let reached_wm = combined.next_token.is_none()
            || combined
                .objects
                .last()
                .is_some_and(|o| start_after.as_deref() < Some(o.key.as_str()));
        prefetched_recent = Some((floor.to_owned(), combined.clone()));
        if reached_wm {
            combined
        } else {
            ctx.store
                .list(&raw_prefix, start_after.as_deref(), None, LIST_PAGE, None)?
        }
    } else {
        ctx.store
            .list(&raw_prefix, start_after.as_deref(), None, LIST_PAGE, None)?
    };
    let next_token = page.next_token;
    let mut passed: Option<String> = None;
    for object in page.objects {
        if start_after.as_deref() >= Some(object.key.as_str()) {
            continue;
        }
        if !super::is_raw_key(&object.key)
            || super::below_floor(&object.key, watermark.map(|r| &r.value))
        {
            passed = Some(object.key);
            continue;
        }
        candidates.push(object);
    }
    if let (true, Some(last)) = (candidates.is_empty(), passed) {
        // Nothing to plan, but the keys passed would otherwise be listed again on every tick.
        let prev = watermark.map(|r| &r.value);
        let run_id = prev.and_then(|v| v["run_id"].as_str()).unwrap_or_default();
        let value = watermark_value(prev, &last, run_id, now, &[], now);
        if !runtime.admin_cas(
            &ctx.watermark_key,
            watermark.map(|r| r.generation.as_str()),
            &value,
        )? {
            ctx.report.mark_busy(BusyReason::CasConflict);
        }
        ctx.report.more_pending = true;
        return Ok(());
    }
    ctx.report.backlog_listing = next_token.is_some();
    ctx.report.backlog |= ctx.report.backlog_listing;
    ctx.report.more_pending = ctx.report.backlog_listing
        || (scan_due
            && (candidates.len() >= LIST_PAGE / 2
                || ctx.width_room(5) == 0
                || runtime.admin_remaining_calls() < ctx.reserve() + AFTER_DISPATCH + 9));
    let mut merged_recent_keys: BTreeSet<String> = BTreeSet::new();
    let mut recent_start_after = None;
    let mut recent_start_stop = None;
    if !ctx.report.more_pending && candidates.len() < LIST_PAGE / 2 {
        let forward_empty = candidates.is_empty();
        if let Some(scan) = recent_candidates(ctx, watermark, forward_empty, prefetched_recent)? {
            recent_start_after = Some(scan.start_after.clone());
            recent_start_stop = Some(scan.start_stop.clone());
            if forward_empty {
                merged_recent_keys = scan
                    .candidates
                    .iter()
                    .map(|object| object.key.clone())
                    .collect();
                candidates = scan.candidates;
                ctx.report.more_pending |= !scan.next_after.is_empty();
                recent_after = Some(scan.next_after);
                recent_stop = Some(scan.next_stop);
            } else {
                let mut seen: BTreeSet<String> =
                    candidates.iter().map(|object| object.key.clone()).collect();
                let mut overflows = false;
                let mut last_pushed_recent: Option<String> = None;
                for object in scan.candidates {
                    if seen.insert(object.key.clone()) {
                        if candidates.len() < LIST_PAGE {
                            last_pushed_recent = Some(object.key.clone());
                            merged_recent_keys.insert(object.key.clone());
                            candidates.push(object);
                        } else {
                            overflows = true;
                            break;
                        }
                    }
                }
                candidates.sort_by(|a, b| a.key.cmp(&b.key));
                let (cursor, stop) = if overflows {
                    (
                        last_pushed_recent.unwrap_or(scan.start_after),
                        scan.start_stop,
                    )
                } else {
                    (scan.next_after, scan.next_stop)
                };
                ctx.report.more_pending |= !cursor.is_empty() || overflows;
                recent_after = Some(cursor);
                recent_stop = Some(stop);
            }
        }
    }
    ctx.report.listed = candidates.len() as u64;
    if candidates.is_empty() {
        if !ctx.report.more_pending && ctx.options.allow_backfill {
            return plan_backfill(ctx, record, watermark);
        }
        return Ok(());
    }
    ctx.report.backlog = true;
    if !commit_fields(ctx, 2 + AFTER_DISPATCH)? {
        return Ok(());
    }
    // The plan CAS comes before the dispatch.
    let width = ctx.width_room(1).min(ctx.options.max_width) * ctx.options.relay.max(1);
    if width == 0 || ctx.elapsed() >= DISPATCH_BY || !ctx.within_vcpu() {
        ctx.report.more_pending = true;
        return Ok(());
    }
    let objects: Vec<(String, u64)> = candidates.into_iter().map(|o| (o.key, o.size)).collect();
    let largest = objects
        .iter()
        .filter(|o| o.1 <= super::SEGMENT_READ_LIMIT as u64)
        .map(|o| o.1.saturating_mul(ESTIMATED_RATIO))
        .max()
        .unwrap_or(0);
    // Keep the smaller cut while draining the same burst. A fresh schema, idle gap or
    // explicit tuning must not inherit an old worker's memory limit.
    let recovering = ctx.options.segment_bytes == DEFAULT_SEGMENT_BYTES
        && record.is_some_and(|r| {
            r.value["schema"] == ctx.schema_hash
                && r.value["segments"].is_object()
                && r.value["segment_bytes"] == RECOVERY_SEGMENT_BYTES
        })
        && watermark
            .and_then(|w| w.value["at"].as_u64())
            .is_some_and(|at| now.saturating_sub(at) <= 2 * u64::from(ctx.log_period()));
    let segment_bytes = match ctx.options.segment_bytes {
        0 => 0,
        _ if recovering => capped_segment_bytes(RECOVERY_SEGMENT_BYTES, largest),
        bytes => capped_segment_bytes(bytes, largest),
    };
    let puts_per_window = ctx.puts_per_window();
    let lay = |objects: &[(String, u64)]| {
        layout(
            objects,
            width,
            0,
            &raw_prefix,
            window_s,
            ctx.period_s(),
            true,
            segment_bytes,
            puts_per_window,
        )
    };
    // A run that cannot take every listed object stops at a window boundary, so the next run
    // converts the rest of that window instead of both writing a summary for it.
    let mut laid = lay(&objects);
    // One bounded lookahead distinguishes a page boundary from a window boundary. If the
    // lookahead cannot establish one, hold the final window rather than split its summary.
    let following_window = if laid.taken == objects.len() {
        if let Some(token) = next_token.as_deref() {
            if ctx.width_room(2) == 0 {
                ctx.report.more_pending = true;
                return Ok(());
            }
            let next = ctx
                .store
                .list(&raw_prefix, None, Some(token), LIST_PAGE, None)?;
            let next_candidate = next.objects.into_iter().find(|object| {
                start_after.as_deref() < Some(object.key.as_str())
                    && super::is_raw_key(&object.key)
                    && !super::below_floor(&object.key, watermark.map(|r| &r.value))
            });
            let last_window = objects
                .last()
                .and_then(|(key, _)| primary_window(key, &raw_prefix, window_s));
            match next_candidate {
                Some(object) => primary_window(&object.key, &raw_prefix, window_s).or(last_window),
                None if next.next_token.is_none() => None,
                None => last_window,
            }
        } else {
            None
        }
    } else {
        None
    };
    let cut = window_cut(
        &objects,
        laid.taken,
        following_window,
        &raw_prefix,
        window_s,
    );
    if cut < laid.taken {
        laid = lay(&objects[..cut]);
    }
    let chosen = &objects[..laid.taken];
    let nonce = new_nonce(runtime)?;
    let schema = ctx.schema_hash.clone();
    let mut plan = Plan {
        nonce,
        stream: ctx.options.stream.clone(),
        table: ctx.options.table.clone(),
        schema,
        custom: ctx.custom.clone(),
        window_s,
        sizes: chosen.iter().map(|o| o.1).collect(),
        raw_keys: chosen.iter().map(|o| o.0.clone()).collect(),
        shards: laid.shards,
        segments: laid.segments,
        segment_bytes,
        attempt: 1,
        lease_until: now + LEASE_S,
        created_at: now,
        recent_after,
        recent_stop,
        ..Default::default()
    };
    fit_plan(&mut plan, json_len(&scope(ctx.store.service)));
    if plan.recent_after.is_some() && plan.raw_keys.len() < objects.len() {
        let kept_recent = plan
            .raw_keys
            .iter()
            .filter(|k| merged_recent_keys.contains(k.as_str()))
            .count();
        if kept_recent < merged_recent_keys.len() {
            plan.recent_after = plan
                .raw_keys
                .iter()
                .rfind(|k| merged_recent_keys.contains(k.as_str()))
                .cloned()
                .or_else(|| recent_start_after.filter(|s| !s.is_empty()));
            plan.recent_stop = recent_start_stop;
        }
    }
    plan.version = plan_version(&plan.segments);
    plan.plan_id = plan_id(
        &plan.stream,
        &plan.table,
        &plan.schema,
        window_s,
        &plan.raw_keys,
        &plan.nonce,
    );
    ctx.report.more_pending = ctx.report.more_pending || plan.raw_keys.len() < objects.len();
    plan.more_pending = ctx.report.more_pending;
    plan.backlog = ctx.report.backlog_listing || plan.raw_keys.len() < objects.len();
    let saved = runtime.admin_cas(
        &ctx.plan_key,
        record.map(|r| r.generation.as_str()),
        &serde_json::to_value(&plan).map_err(|_| "ingest_encode")?,
    )?;
    if !saved {
        ctx.report.mark_busy(BusyReason::CasConflict);
        return Ok(());
    }
    dispatch(ctx, plan, watermark)
}

struct RecentScan {
    candidates: Vec<Object>,
    start_after: String,
    start_stop: String,
    next_after: String,
    next_stop: String,
}

fn coalesce_recent_floor<R: Runtime>(
    ctx: &Ctx<'_, '_, R>,
    record: Option<&Record>,
    watermark: Option<&Record>,
) -> Option<String> {
    let watermark = watermark?;
    let root = &watermark.value;
    if (!ctx.rum() && root["raw_sources"].is_null())
        || root["raw_scan"].as_str().is_some_and(|s| !s.is_empty())
        || root["raw_scan_stop"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    {
        return None;
    }
    let no_room = if ctx.rum() {
        ctx.width_room(2) == 0
    } else {
        ctx.width_room(5) == 0
            || ctx.runtime().admin_remaining_calls() < ctx.reserve() + AFTER_DISPATCH + 9
    };
    if ctx.elapsed() >= DISPATCH_BY || !ctx.within_vcpu() || no_room {
        return None;
    }
    let now = ctx.runtime().now();
    // Skip coalescing during an active high-volume backlog so burst ticks avoid a wasted
    // floor LIST and receive a full forward page past the watermark.
    let recent_backlog = record.is_some_and(|r| {
        r.value["backlog"] == true
            && r.value["raw_keys"]
                .as_array()
                .is_some_and(|keys| keys.len() >= LIST_PAGE / 2)
            && r.value["created_at"]
                .as_u64()
                .is_some_and(|at| now.saturating_sub(at) <= 2 * u64::from(ctx.log_period()))
    });
    if recent_backlog {
        return None;
    }
    let wm_key = root["key"].as_str()?;
    let prefix = ctx.raw_prefix();
    let first_minute = now.saturating_sub(settle_s(ctx.log_period())) as i64;
    let minute = raw_key_minute(wm_key, &prefix)?;
    if minute < first_minute - first_minute.rem_euclid(60) {
        return None;
    }
    let floor = format!("{prefix}{}", super::minute_dir(first_minute));
    (wm_key >= floor.as_str()).then_some(floor)
}

fn apply_recent_clear(value: &mut Value, set_scan_due: bool) {
    value["raw_scan"] = "".into();
    value["raw_scan_stop"] = "".into();
    if set_scan_due {
        value["raw_scan_due"] = false.into();
    }
}

fn write_or_defer_recent_clear<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    watermark: &Record,
    set_scan_due: bool,
) -> Result<(), String> {
    let mut updated = watermark.value.clone();
    apply_recent_clear(&mut updated, set_scan_due);
    if updated == watermark.value {
        return Ok(());
    }
    if ctx.options.sweep && !ctx.options.allow_backfill && sweep_eligible(ctx, Some(watermark)) {
        ctx.pending_recent_clear = Some(set_scan_due);
        return Ok(());
    }
    if ctx
        .runtime()
        .admin_cas(&ctx.watermark_key, Some(&watermark.generation), &updated)?
    {
        ctx.watermark_updated = true;
    } else {
        ctx.report.mark_busy(BusyReason::CasConflict);
    }
    Ok(())
}

fn flush_recent_clear<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    watermark: Option<&Record>,
) -> Result<(), String> {
    let Some(set_scan_due) = ctx.pending_recent_clear.take() else {
        return Ok(());
    };
    let Some(watermark) = watermark else {
        return Ok(());
    };
    let mut updated = watermark.value.clone();
    apply_recent_clear(&mut updated, set_scan_due);
    if updated == watermark.value {
        return Ok(());
    }
    if ctx
        .runtime()
        .admin_cas(&ctx.watermark_key, Some(&watermark.generation), &updated)?
    {
        ctx.watermark_updated = true;
    } else {
        ctx.report.mark_busy(BusyReason::CasConflict);
    }
    Ok(())
}

fn recent_candidates<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    watermark: Option<&Record>,
    write_watermark: bool,
    prefetched: Option<(String, super::storage::Page)>,
) -> Result<Option<RecentScan>, String> {
    let Some(watermark) = watermark else {
        return Ok(None);
    };
    let no_room = if ctx.rum() {
        ctx.width_room(if write_watermark { 2 } else { 3 }) == 0
    } else {
        ctx.width_room(5) == 0
            || ctx.runtime().admin_remaining_calls() < ctx.reserve() + AFTER_DISPATCH + 9
    };
    if ctx.elapsed() >= DISPATCH_BY || !ctx.within_vcpu() || no_room {
        if watermark.value["raw_scan_due"] == true {
            ctx.report.more_pending = true;
        }
        return Ok(None);
    }
    let root = &watermark.value;
    let prefix = ctx.raw_prefix();
    let first_minute = ctx
        .runtime()
        .now()
        .saturating_sub(settle_s(ctx.log_period())) as i64;
    if (!ctx.rum() && root["raw_sources"].is_null())
        || root["key"]
            .as_str()
            .and_then(|key| raw_key_minute(key, &prefix))
            .is_none_or(|minute| minute < first_minute - first_minute.rem_euclid(60))
    {
        if write_watermark {
            let has_cursor = root["raw_scan"].as_str().is_some_and(|s| !s.is_empty())
                || root["raw_scan_stop"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty());
            if root["raw_scan_due"] == true || has_cursor {
                write_or_defer_recent_clear(ctx, watermark, true)?;
            }
            ctx.report.more_pending = false;
        }
        return Ok(None);
    }
    let floor = format!("{prefix}{}", super::minute_dir(first_minute));
    let stop = root["raw_scan_stop"]
        .as_str()
        .filter(|s| *s > floor.as_str())
        .map(str::to_owned);
    let after = root["raw_scan"]
        .as_str()
        .filter(|after| *after >= floor.as_str())
        .unwrap_or(&floor)
        .to_owned();
    let start_stop = stop.clone().unwrap_or_default();
    if stop
        .as_deref()
        .is_some_and(|ceiling| after.as_str() >= ceiling)
    {
        if !write_watermark {
            return Ok(Some(RecentScan {
                candidates: Vec::new(),
                start_after: after,
                start_stop,
                next_after: String::new(),
                next_stop: String::new(),
            }));
        }
        write_or_defer_recent_clear(ctx, watermark, ctx.options.sweep)?;
        ctx.report.more_pending = false;
        return Ok(None);
    }
    let page = match prefetched {
        Some((prefetched_after, page)) if prefetched_after == after => page,
        _ => ctx
            .store
            .list(&prefix, Some(&after), None, LIST_PAGE, None)?,
    };
    let (page_objects, hit_ceiling) = match stop.as_deref() {
        Some(ceiling) => {
            let reached = page
                .objects
                .last()
                .is_some_and(|o| o.key.as_str() >= ceiling)
                || page.next_token.is_none();
            let bounded = page
                .objects
                .into_iter()
                .take_while(|o| o.key.as_str() <= ceiling)
                .collect::<Vec<_>>();
            (bounded, reached)
        }
        None => (page.objects, page.next_token.is_none()),
    };
    let keys = page_objects
        .iter()
        .map(|o| o.key.clone())
        .collect::<Vec<_>>();
    let (known, checked) = if ctx.rum() {
        let mut done = rum_receipts(root);
        done.extend(
            root["swept"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|entry| entry[0].as_str()),
        );
        let known = keys
            .iter()
            .filter(|key| done.contains(key.as_str()))
            .cloned()
            .collect();
        (known, keys.len())
    } else {
        super::source_index::covered(ctx.store, root, &keys, ctx.reserve() + AFTER_DISPATCH + 5)?
    };
    let complete = checked == keys.len() && hit_ceiling;
    let cursor = checked
        .checked_sub(1)
        .and_then(|i| keys.get(i))
        .cloned()
        .unwrap_or_else(|| after.clone());
    let (next_after, next_stop, more_pending) = match stop.as_deref() {
        Some(ceiling) => {
            if complete {
                (String::new(), String::new(), false)
            } else {
                (cursor, ceiling.to_owned(), true)
            }
        }
        None => {
            if complete && after.as_str() > floor.as_str() {
                // Resuming past `floor` only checked `[after, end)`; wrap once to `[floor, after]`
                // and bound by `raw_scan_stop` so multi-page settle windows cannot loop forever.
                (floor.clone(), after.clone(), true)
            } else if complete {
                (String::new(), String::new(), false)
            } else {
                (cursor, String::new(), true)
            }
        }
    };
    let candidates = page_objects
        .into_iter()
        .take(checked)
        .filter(|object| {
            super::is_raw_key(&object.key)
                && !known.contains(&object.key)
                && (!ctx.rum() || object.key.as_str() < root["key"].as_str().unwrap_or_default())
                && !super::below_floor(&object.key, Some(root))
        })
        .collect::<Vec<_>>();
    if candidates.is_empty() {
        if ctx.rum()
            && !more_pending
            && after == floor
            && stop.is_none()
            && root["raw_scan_due"] != true
        {
            return Ok(None);
        }
        if !write_watermark {
            return Ok(Some(RecentScan {
                candidates: Vec::new(),
                start_after: after,
                start_stop,
                next_after,
                next_stop,
            }));
        }
        if !more_pending {
            write_or_defer_recent_clear(ctx, watermark, ctx.options.sweep)?;
            ctx.report.more_pending = false;
            return Ok(None);
        }
        let mut updated = root.clone();
        updated["raw_scan"] = next_after.into();
        updated["raw_scan_stop"] = next_stop.into();
        if ctx.options.sweep {
            updated["raw_scan_due"] = true.into();
        }
        if updated == *root {
            ctx.report.more_pending = true;
            return Ok(None);
        }
        if ctx
            .runtime()
            .admin_cas(&ctx.watermark_key, Some(&watermark.generation), &updated)?
        {
            ctx.watermark_updated = true;
        } else {
            ctx.report.mark_busy(BusyReason::CasConflict);
        }
        ctx.report.more_pending = true;
        return Ok(None);
    }
    Ok(Some(RecentScan {
        candidates,
        start_after: after,
        start_stop,
        next_after,
        next_stop,
    }))
}

fn rum_receipts(root: &Value) -> BTreeSet<&str> {
    super::rum_recent_entries(root)
        .map(|(key, _)| key)
        .chain(root[super::RUM_RECENT_FLOOR_FIELD].as_str())
        .collect()
}

const KNOWN_RAW_KEYS_PAGE: u32 = 1000;

fn known_raw_keys<R: Runtime>(runtime: &R) -> Result<BTreeSet<String>, String> {
    let mut known = BTreeSet::new();
    // Both prefixes share the colon-truncated `ingest` KV list stem; scan once and filter.
    let mut cursor: Option<String> = None;
    for _ in 0..2 {
        if crate::shell::kv_ops_remaining(runtime) <= 4 {
            break;
        }
        let page = runtime.kv_list("ingest:", cursor.as_deref(), KNOWN_RAW_KEYS_PAGE)?;
        for key in &page.keys {
            if !key.starts_with(DELETEQ_PREFIX) && !key.starts_with(super::QUARANTINE_PREFIX) {
                continue;
            }
            if crate::shell::kv_ops_remaining(runtime) <= 4 {
                break;
            }
            let Some(rec) = runtime.admin_get(key)? else {
                continue;
            };
            if let Some(arr) = rec.value["keys"].as_array() {
                for k in arr.iter().filter_map(Value::as_str) {
                    known.insert(k.to_owned());
                }
            }
            for field in ["held", "objects"] {
                if let Some(arr) = rec.value[field].as_array() {
                    for item in arr {
                        if let Some(k) = item["key"].as_str() {
                            known.insert(k.to_owned());
                        }
                    }
                }
            }
            if let Some(k) = rec.value["raw_key"].as_str() {
                known.insert(k.to_owned());
            }
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Ok(known)
}

fn plan_backfill<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    record: Option<&Record>,
    watermark: Option<&Record>,
) -> Result<(), String> {
    let runtime = ctx.store.runtime;
    if runtime.admin_remaining_calls() <= ctx.reserve() + 4 {
        return Ok(());
    }
    let Some(bf_rec) = runtime.admin_get(super::BACKFILL_KEY)? else {
        ctx.report.backfill_active = Some(false);
        return Ok(());
    };
    let Ok(mut job) = super::BackfillJob::deserialize(&bf_rec.value) else {
        ctx.report.backfill_active = Some(false);
        return Ok(());
    };
    if job.status != "running" {
        ctx.report.backfill_active = Some(false);
        return Ok(());
    }
    ctx.report.backfill_active = Some(true);
    let raw_prefix = ctx.raw_prefix();
    let window_s = ctx.window_s();
    let start_after = if job.after_key.is_empty() {
        None
    } else {
        Some(job.after_key.as_str())
    };
    let page = ctx
        .store
        .list(&raw_prefix, start_after, None, LIST_PAGE, None)?;
    let now = runtime.now();
    let mut candidates: Vec<Object> = Vec::new();
    let mut unsettled = false;
    let mut past_end = false;
    let mut last_scanned: Option<String> = None;
    for object in page.objects {
        if !super::is_raw_key(&object.key) || start_after >= Some(object.key.as_str()) {
            continue;
        }
        if super::below_floor(&object.key, watermark.map(|r| &r.value)) {
            last_scanned = Some(object.key);
            continue;
        }
        if !job.to_key.is_empty() && object.key.as_str() >= job.to_key.as_str() {
            past_end = true;
            break;
        }
        if !ctx.settled(&object.key, &raw_prefix, now) {
            unsettled = true;
            break;
        }
        job.scanned += 1;
        last_scanned = Some(object.key.clone());
        candidates.push(object);
    }
    let mut receipts_complete = true;
    if !ctx.rum()
        && !candidates.is_empty()
        && watermark.is_some_and(|record| !record.value["raw_sources"].is_null())
    {
        let keys = candidates
            .iter()
            .map(|object| object.key.clone())
            .collect::<Vec<_>>();
        let (known, checked) = super::source_index::covered(
            ctx.store,
            &watermark.unwrap().value,
            &keys,
            ctx.reserve() + 6,
        )?;
        if checked < candidates.len() {
            receipts_complete = false;
            job.scanned -= (candidates.len() - checked) as u64;
            candidates.truncate(checked);
            last_scanned = candidates.last().map(|object| object.key.clone());
        }
        candidates.retain(|object| !known.contains(&object.key));
    }
    if !candidates.is_empty() {
        let known = known_raw_keys(runtime)?;
        candidates.retain(|object| !known.contains(&object.key));
    }
    ctx.report.listed = candidates.len() as u64;
    let page_exhausted = receipts_complete && (page.next_token.is_none() || unsettled || past_end);
    if candidates.is_empty() {
        if let Some(last) = last_scanned {
            job.after_key = last;
        }
        job.updated_at = now;
        if page_exhausted {
            job.status = "complete".into();
        } else {
            ctx.report.more_pending = true;
        }
        let saved = runtime.admin_cas(
            super::BACKFILL_KEY,
            Some(bf_rec.generation.as_str()),
            &serde_json::to_value(&job).map_err(|_| "ingest_encode")?,
        )?;
        if saved && page_exhausted {
            ctx.report.backfill_active = Some(false);
        }
        return Ok(());
    }
    if !commit_fields(ctx, 3 + AFTER_DISPATCH)? {
        return Ok(());
    }
    ctx.report.backlog = true;
    let width = ctx.width_room(2).min(ctx.options.max_width);
    if width == 0 || ctx.elapsed() >= DISPATCH_BY || !ctx.within_vcpu() {
        ctx.report.more_pending = true;
        return Ok(());
    }
    let objects: Vec<(String, u64)> = candidates.into_iter().map(|o| (o.key, o.size)).collect();
    let shards = pack(
        &objects,
        width,
        0,
        &raw_prefix,
        window_s,
        ctx.period_s(),
        true,
        ctx.puts_per_window(),
    );
    let taken: usize = shards.iter().map(Vec::len).sum();
    let chosen = &objects[..taken];
    let raw_keys: Vec<String> = chosen.iter().map(|o| o.0.clone()).collect();
    if let Some(last) = raw_keys.last() {
        job.after_key = last.clone();
    }
    job.planned += taken as u64;
    job.updated_at = now;
    if taken == objects.len() && page_exhausted {
        job.status = "complete".into();
    } else {
        ctx.report.more_pending = true;
    }
    let nonce = new_nonce(runtime)?;
    let schema = ctx.schema_hash.clone();
    let plan = Plan {
        version: PLAN_VERSION,
        plan_id: plan_id(
            &ctx.options.stream,
            &ctx.options.table,
            &schema,
            window_s,
            &raw_keys,
            &nonce,
        ),
        nonce,
        stream: ctx.options.stream.clone(),
        table: ctx.options.table.clone(),
        schema,
        custom: ctx.custom.clone(),
        window_s,
        sizes: chosen.iter().map(|o| o.1).collect(),
        raw_keys,
        shards: shard_map(shards),
        attempt: 1,
        lease_until: now + LEASE_S,
        created_at: now,
        ..Default::default()
    };
    let saved = runtime.admin_cas(
        &ctx.plan_key,
        record.map(|r| r.generation.as_str()),
        &serde_json::to_value(&plan).map_err(|_| "ingest_encode")?,
    )?;
    if !saved {
        ctx.report.mark_busy(BusyReason::CasConflict);
        return Ok(());
    }
    let saved = runtime.admin_cas(
        super::BACKFILL_KEY,
        Some(bf_rec.generation.as_str()),
        &serde_json::to_value(&job).map_err(|_| "ingest_encode")?,
    )?;
    if saved && job.status == "complete" {
        ctx.report.backfill_active = Some(false);
    }
    dispatch(ctx, plan, watermark)
}

/// Whether FOS dated `object` after the LIST that passed its key returned, judged by the first
/// pass whose last key is at or after it. A key no kept pass covers never counts.
fn straggler(object: &Object, passes: &[(String, u64)]) -> bool {
    let Some(pass) = passes.iter().find(|pass| pass.0 >= object.key) else {
        return false;
    };
    object
        .last_modified
        .as_deref()
        .and_then(|at| {
            time::OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339).ok()
        })
        .is_some_and(|at| at.unix_timestamp() > (pass.1 + UPLOAD_SKEW_S) as i64)
}

fn next_sweep_state(
    indexed: bool,
    sweep_full: Option<bool>,
    next_after: &str,
    prev_sweep: Option<&Value>,
    now: u64,
    empty: bool,
) -> Value {
    let mut obj = json!({"after": next_after, "at": now});
    if !indexed {
        if empty && next_after.is_empty() {
            obj["empty"] = true.into();
        }
        return obj;
    }
    let full_at = if sweep_full == Some(true) && next_after.is_empty() {
        now
    } else {
        prev_sweep.and_then(|s| s["full_at"].as_u64()).unwrap_or(0)
    };
    if full_at > 0 {
        obj["full_at"] = full_at.into();
    }
    if !next_after.is_empty()
        && (sweep_full == Some(false)
            || (sweep_full.is_none() && prev_sweep.is_some_and(|s| s["narrow"] == true)))
    {
        obj["narrow"] = true.into();
    }
    if empty && next_after.is_empty() {
        obj["empty"] = true.into();
    }
    obj
}

fn sweep_eligible<R: Runtime>(ctx: &Ctx<'_, '_, R>, watermark: Option<&Record>) -> bool {
    let Some(watermark) = watermark else {
        return false;
    };
    let value = &watermark.value;
    let now = ctx.store.runtime.now();
    let mark = value["key"].as_str().unwrap_or_default();
    let sweep = &value["sweep"];
    let last_sweep = sweep["at"].as_u64().unwrap_or(0);
    let rum = ctx.rum();
    let indexed = !rum && !value["raw_sources"].is_null();
    let saved_after = sweep["after"].as_str().unwrap_or_default();
    let full_at = sweep["full_at"].as_u64().unwrap_or(0);
    let full_due = full_at == 0 || now >= full_at.saturating_add(SWEEP_S);
    let interval =
        if ((indexed && !full_due) || rum) && saved_after.is_empty() && sweep["empty"] == true {
            SWEEP_EMPTY_INTERVAL_S
        } else {
            SWEEP_INTERVAL_S
        };
    // The LISTs and the plan write must still leave room for one shard.
    !mark.is_empty()
        && now >= last_sweep.saturating_add(interval)
        && ctx.elapsed() < DISPATCH_BY
        && ctx.width_room(SWEEP_LISTS as u32 + 1) > 0
}

/// The straggler sweep: at most `SWEEP_LISTS` LISTs over the last `SWEEP_S` of minute
/// directories below the watermark, resuming from the watermark's `sweep` cursor. Objects FOS
/// dated after the LIST that passed their key are planned on their own (`straggler`) and get an
/// `ingest_files` row with status `straggler`; the plan's commit records them as swept and moves
/// the cursor. With nothing found the cursor moves at once.
fn sweep<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    record: Option<&Record>,
    watermark: Option<&Record>,
) -> Result<(), String> {
    let runtime = ctx.store.runtime;
    let Some(watermark) = watermark.filter(|w| sweep_eligible(ctx, Some(w))) else {
        return Ok(());
    };
    let value = &watermark.value;
    let now = runtime.now();
    let mark = value["key"].as_str().unwrap_or_default();
    let passes: Vec<(String, u64)> = Deserialize::deserialize(&value["passes"]).unwrap_or_default();
    let swept: Vec<(String, u64)> = Deserialize::deserialize(&value["swept"]).unwrap_or_default();
    let rum_recent = if ctx.rum() {
        rum_receipts(value)
    } else {
        BTreeSet::new()
    };
    let indexed = !ctx.rum() && !value["raw_sources"].is_null();
    let swept: BTreeSet<&str> = swept
        .iter()
        .filter(|_| !indexed)
        .map(|entry| entry.0.as_str())
        .collect();
    let raw_prefix = ctx.raw_prefix();
    let saved_after = value["sweep"]["after"].as_str().unwrap_or_default();
    let saved_full_at = value["sweep"]["full_at"].as_u64().unwrap_or(0);
    let saved_narrow = value["sweep"]["narrow"] == true;
    let run_full = indexed
        && if !saved_after.is_empty() {
            !saved_narrow
        } else {
            saved_full_at == 0 || now >= saved_full_at.saturating_add(SWEEP_S)
        };
    let lookback = if !run_full {
        SWEEP_S
    } else {
        u64::from(ctx.store.service.log_retention_days).max(1) * 86_400
    };
    let floor = if run_full && ctx.store.service.log_retention_days == 0 {
        raw_prefix.clone()
    } else {
        format!(
            "{raw_prefix}{}",
            hour_dir(now.saturating_sub(lookback) as i64)
        )
    };
    let after = value["sweep"]["after"]
        .as_str()
        .filter(|after| *after > floor.as_str() && *after < mark)
        .unwrap_or(&floor)
        .to_owned();
    let (mut found, mut next, mut done, mut token) = (Vec::new(), after.clone(), false, None);
    for _ in 0..SWEEP_LISTS {
        let page = ctx
            .store
            .list(&raw_prefix, Some(&after), token.as_deref(), LIST_PAGE, None)?;
        for object in page.objects {
            if object.key.as_str() >= mark {
                done = true;
                break;
            }
            next.clone_from(&object.key);
            if super::is_raw_key(&object.key)
                && !super::below_floor(&object.key, Some(value))
                && !swept.contains(object.key.as_str())
                && !rum_recent.contains(object.key.as_str())
                && raw_key_minute(&object.key, &raw_prefix).is_some()
                && (!ctx.rum() && !value["raw_sources"].is_null() || straggler(&object, &passes))
            {
                found.push((object.key, object.size));
            }
        }
        token = page.next_token;
        if done || token.is_none() {
            done = true;
            break;
        }
    }
    if !ctx.rum() && !found.is_empty() {
        let keys = found.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
        let (known, checked) = super::source_index::covered(
            ctx.store,
            value,
            &keys,
            ctx.reserve() + AFTER_DISPATCH + 5,
        )?;
        if checked < found.len() {
            done = false;
            next = keys
                .get(checked.saturating_sub(1))
                .cloned()
                .unwrap_or_else(|| after.clone());
            found.truncate(checked);
        }
        found.retain(|(key, _)| !known.contains(key));
    }
    let cursor = if done { String::new() } else { next };
    let room = if indexed {
        found.len()
    } else {
        MAX_SWEPT.saturating_sub(swept.len())
    };
    let mut complete = found.len() <= room;
    found.truncate(room);
    if found.is_empty() {
        let mut updated = value.clone();
        if let Some(set_scan_due) = ctx.pending_recent_clear {
            apply_recent_clear(&mut updated, set_scan_due);
        }
        let next_after = if complete { &cursor } else { &after };
        let is_empty = (indexed || ctx.rum()) && complete && cursor.is_empty();
        updated["sweep"] = next_sweep_state(
            indexed,
            indexed.then_some(run_full),
            next_after,
            value.get("sweep"),
            now,
            is_empty,
        );
        let saved = runtime.admin_cas(&ctx.watermark_key, Some(&watermark.generation), &updated)?;
        ctx.pending_recent_clear = None;
        if !saved {
            ctx.report.mark_busy(BusyReason::CasConflict);
        }
        return Ok(());
    }
    if !commit_fields(ctx, 2 + AFTER_DISPATCH)? {
        return Ok(());
    }
    let window_s = ctx.window_s();
    let width = ctx.width_room(1).min(ctx.options.max_width);
    let shards = pack(
        &found,
        width,
        0,
        &raw_prefix,
        window_s,
        ctx.period_s(),
        true,
        ctx.puts_per_window(),
    );
    let taken: usize = shards.iter().map(Vec::len).sum();
    let chosen = &found[..taken];
    let nonce = new_nonce(runtime)?;
    let schema = ctx.schema_hash.clone();
    let mut plan = Plan {
        version: PLAN_VERSION,
        nonce,
        stream: ctx.options.stream.clone(),
        table: ctx.options.table.clone(),
        schema,
        custom: ctx.custom.clone(),
        window_s,
        sizes: chosen.iter().map(|o| o.1).collect(),
        raw_keys: chosen.iter().map(|o| o.0.clone()).collect(),
        shards: shard_map(shards),
        attempt: 1,
        lease_until: now + LEASE_S,
        created_at: now,
        straggler: true,
        ..Default::default()
    };
    fit_plan(&mut plan, json_len(&scope(ctx.store.service)));
    let chosen = &found[..plan.raw_keys.len()];
    complete = complete && chosen.len() == found.len();
    plan.sweep_next = Some(if complete { cursor } else { after });
    plan.sweep_full = indexed.then_some(run_full);
    plan.plan_id = plan_id(
        &plan.stream,
        &plan.table,
        &plan.schema,
        window_s,
        &plan.raw_keys,
        &plan.nonce,
    );
    let saved = runtime.admin_cas(
        &ctx.plan_key,
        record.map(|r| r.generation.as_str()),
        &serde_json::to_value(&plan).map_err(|_| "ingest_encode")?,
    )?;
    if !saved {
        ctx.report.mark_busy(BusyReason::CasConflict);
        return Ok(());
    }
    for (key, size) in chosen {
        write_log(
            runtime,
            ctx.buffer,
            WritableLogKind::IngestFiles,
            json!({
                "run_id": plan.plan_id, "dataset": plan.table, "raw_key": key, "raw_size": size,
                "status": "straggler", "state_version": 0, "severity": "warn",
                "reason": "uploaded_after_watermark", "rows": 0, "lines_read": 0,
                "bad_lines": 0, "output_keys_json": "[]", "raw_deleted": false,
            }),
        );
    }
    ctx.report.listed = taken as u64;
    ctx.report.stragglers = taken as u64;
    dispatch(ctx, plan, Some(watermark))
}

fn resume<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    mut plan: Plan,
    generation: &str,
    watermark: Option<&Record>,
) -> Result<(), String> {
    ctx.report.backlog = true;
    let runtime = ctx.store.runtime;
    ctx.report.resumed = true;
    ctx.report.listed = plan.raw_keys.len() as u64;
    let now = runtime.now();
    if plan.lease_until > now {
        ctx.report.mark_busy(BusyReason::PlanLease);
        return Ok(());
    }
    plan.attempt += 1;
    // Every shard already has a verified result: committing needs no conversion, so another
    // schema is no reason to throw the outputs away.
    let complete = plan.shards.keys().all(|id| plan.results.contains_key(id));
    plan.lease_until = now + if complete { COMMIT_LEASE_S } else { LEASE_S };
    let deciding = plan.abandoning.is_none() && !complete && plan.schema != ctx.schema_hash;
    if deciding {
        // Workers of an earlier attempt may still be running; clean up on a later tick.
        plan.abandoning = Some("schema_changed".into());
        plan.lease_until = 0;
    } else if plan.abandoning.is_none() && segment_pressure(&plan) {
        // Wait for the original lease before clearing any late PUTs. Checking here also
        // recovers a plan whose failures were recorded by an earlier worker release.
        plan.abandoning = Some("segment_pressure".into());
    }
    let saved = runtime.admin_cas(
        &ctx.plan_key,
        Some(generation),
        &serde_json::to_value(&plan).map_err(|_| "ingest_encode")?,
    )?;
    if !saved {
        ctx.report.mark_busy(BusyReason::CasConflict);
        return Ok(());
    }
    ctx.report.more_pending = true;
    if deciding {
        write_log(
            runtime,
            ctx.buffer,
            WritableLogKind::PlatformErrors,
            json!({"error_domain": "ingest_plan", "code": "plan_abandoned", "severity": "warn",
                "caller": "cron:ingest", "message": format!("plan {} abandoned: schema_changed", plan.plan_id)}),
        );
        return Ok(());
    }
    if plan.abandoning.is_some() {
        return cleanup_and_replan(ctx, plan, watermark);
    }
    ctx.report.more_pending = plan.more_pending;
    dispatch(ctx, plan, watermark)
}

/// True when `record` is `plan_id` at an attempt below `attempt`: KV answered from before this
/// execution's own write. Takeovers only ever raise the attempt.
fn stale_plan_read(record: &Record, plan_id: &str, attempt: u32) -> bool {
    record.value["plan_id"].as_str() == Some(plan_id)
        && record.value["attempt"]
            .as_u64()
            .is_some_and(|seen| seen < u64::from(attempt))
}

/// Re-reads the plan and writes `plan` only if this tick still holds the lease for `plan_id`.
fn save_fenced<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    plan_id: &str,
    attempt: u32,
    plan: &Plan,
) -> Result<bool, String> {
    let runtime = ctx.store.runtime;
    let Some(mut current) = runtime.admin_get(&ctx.plan_key)? else {
        return Ok(false);
    };
    if stale_plan_read(&current, plan_id, attempt) {
        // KV read before our own write landed; the CAS below needs the real generation.
        let Some(again) = runtime.admin_get(&ctx.plan_key)? else {
            return Ok(false);
        };
        current = again;
    }
    if current.value["plan_id"].as_str() != Some(plan_id)
        || current.value["attempt"].as_u64() != Some(u64::from(attempt))
    {
        ctx.report.mark_busy(BusyReason::FenceLost);
        return Ok(false);
    }
    let saved = runtime.admin_cas(
        &ctx.plan_key,
        Some(&current.generation),
        &serde_json::to_value(plan).map_err(|_| "ingest_encode")?,
    )?;
    if !saved {
        ctx.report.mark_busy(BusyReason::CasConflict);
    }
    Ok(saved)
}

/// Records a shard failure. Only errors that are not transient (see
/// [`super::storage::transient_error`]) count toward `MAX_SHARD_FAILURES`.
fn failure<R: Runtime>(ctx: &Ctx<'_, '_, R>, plan: &mut Plan, shard: &str, error: &str) {
    if error == convert::ConvertError::Stopped.code() {
        plan.budget_stopped.insert(shard.to_owned());
    }
    let exhausted = !super::storage::transient_error(error) && {
        plan.shard_errors.insert(shard.to_owned(), error.to_owned());
        let count = plan.failures.entry(shard.to_owned()).or_default();
        *count += 1;
        *count >= MAX_SHARD_FAILURES
    };
    if exhausted && plan.abandoning.is_none() {
        plan.abandoning = Some("shard_failures".into());
    }
    write_log(
        ctx.runtime(),
        ctx.buffer,
        WritableLogKind::PlatformErrors,
        json!({"error_domain": "ingest_worker", "code": error, "severity": "warn",
            "caller": "cron:ingest",
            "message": format!("plan {} shard {shard} attempt {} failed{}", plan.plan_id, plan.attempt,
                if exhausted { "; plan abandoned" } else { "" })}),
    );
}

fn hold_shard<R: Runtime>(
    ctx: &Ctx<'_, '_, R>,
    plan: &mut Plan,
    id: &str,
    scope: &str,
    reason: &str,
    message: String,
) {
    let objects = plan.shards[id]
        .iter()
        .map(|key| ObjectResult {
            key: key.clone(),
            gz_size: plan
                .raw_keys
                .iter()
                .position(|k| k == key)
                .and_then(|i| plan.sizes.get(i).copied())
                .unwrap_or(0),
            status: "failed".into(),
            reason: Some(reason.into()),
            ..Default::default()
        })
        .collect();
    plan.failures.remove(id);
    plan.budget_stopped.remove(id);
    plan.shard_errors.remove(id);
    plan.results.insert(
        id.to_owned(),
        ShardResult {
            attempt: plan.attempt,
            manifest: worker::manifest_key(scope, &plan.plan_id, id),
            objects,
            segment: plan.segments.get(id).copied(),
            ..Default::default()
        },
    );
    write_log(
        ctx.runtime(),
        ctx.buffer,
        WritableLogKind::PlatformErrors,
        json!({"error_domain": "ingest_worker", "code": reason, "severity": "warn",
            "caller": "cron:ingest", "message": message}),
    );
}

/// Takes `next` (`plan` with shard `id` split or resegmented) if its projected JSON fits
/// `PLAN_BYTES`; otherwise shard `id` is held: its objects are recorded as failed
/// (`plan_too_large`), so the commit moves them to quarantine and keeps their raw objects.
fn fit_or_hold<R: Runtime>(
    ctx: &Ctx<'_, '_, R>,
    plan: &mut Plan,
    mut next: Plan,
    id: &str,
    scope: &str,
) {
    if projected_bytes(&next, json_len(scope)) <= PLAN_BYTES {
        next.budget_stopped.remove(id);
        next.shard_errors.remove(id);
        *plan = next;
        return;
    }
    hold_shard(
        ctx,
        plan,
        id,
        scope,
        "plan_too_large",
        format!(
            "plan {} shard {id}: held, its plan would pass {PLAN_BYTES} bytes",
            plan.plan_id
        ),
    );
}

fn shard_exhausted(plan: &Plan, id: &str) -> bool {
    let stopped_code = convert::ConvertError::Stopped.code();
    plan.failures.get(id).copied().unwrap_or(0) >= MAX_SHARD_FAILURES
        && (plan.abandoning.as_deref() == Some("shard_failures")
            || plan.budget_stopped.contains(id)
            || plan.abandoning.as_deref() == Some(stopped_code)
            || plan.shard_errors.contains_key(id))
}

fn shard_error_code(plan: &Plan, id: &str) -> String {
    if let Some(code) = plan.shard_errors.get(id) {
        return code.clone();
    }
    let stopped_code = convert::ConvertError::Stopped.code();
    if plan.budget_stopped.contains(id) || plan.abandoning.as_deref() == Some(stopped_code) {
        return stopped_code.to_owned();
    }
    plan.abandoning
        .clone()
        .unwrap_or_else(|| "shard_failures".to_owned())
}

fn subdividable_crash(code: &str, segment_bytes: u64) -> bool {
    code != convert::ConvertError::Stopped.code()
        && (code.starts_with("worker_") || code == "shard_failures")
        && segment_bytes > MIN_SEGMENT_BYTES
}

/// Two failed ranges (or the same one twice) warrant a smaller attempt. An isolated
/// lost reply can retry without discarding the successful siblings.
fn segment_pressure(plan: &Plan) -> bool {
    plan.segment_bytes > RECOVERY_SEGMENT_BYTES
        && plan
            .shard_errors
            .iter()
            .filter(|(id, error)| {
                plan.segments.contains_key(*id) && subdividable_crash(error, plan.segment_bytes)
            })
            .map(|(id, _)| plan.failures.get(id).copied().unwrap_or(0))
            .sum::<u32>()
            >= 2
}

fn cut_range(start: u64, end: Option<u64>, segment_bytes: u64) -> Vec<convert::Segment> {
    match end {
        Some(end) => {
            let count = end.saturating_sub(start).div_ceil(segment_bytes).max(2);
            (0..count)
                .map(|i| convert::Segment {
                    start: start + i * segment_bytes,
                    end: if i + 1 < count {
                        Some((start + (i + 1) * segment_bytes).min(end))
                    } else {
                        Some(end)
                    },
                })
                .collect()
        }
        None => cut(start, 2, segment_bytes).collect(),
    }
}

fn replace_shard_with_segments<R: Runtime>(
    ctx: &Ctx<'_, '_, R>,
    plan: &mut Plan,
    id: &str,
    segments: Vec<convert::Segment>,
    scope: &str,
    hold_reason: &str,
) {
    let count = segments.len();
    if count < 2 || id.len() + 1 + (count - 1).to_string().len() > 16 {
        hold_shard(
            ctx,
            plan,
            id,
            scope,
            hold_reason,
            format!(
                "plan {} shard {id}: held after {MAX_SHARD_FAILURES} {hold_reason} failures",
                plan.plan_id
            ),
        );
        return;
    }
    let mut next = plan.clone();
    let keys = next.shards.remove(id).unwrap_or_default();
    next.segments.remove(id);
    for (i, segment) in segments.into_iter().enumerate() {
        let child = format!("{id}r{i}");
        next.shards.insert(child.clone(), keys.clone());
        next.segments.insert(child, segment);
    }
    fit_or_hold(ctx, plan, next, id, scope);
}

/// Refines or holds shards whose keys exhausted `MAX_SHARD_FAILURES` in `old`: multi-key shards
/// are split to single-key shards when they fit `PLAN_BYTES`; single-key shards that crashed
/// with a `worker_*` error above `MIN_SEGMENT_BYTES` are cut into smaller segments (`segment_bytes`
/// halved in `cleanup_and_replan`); single-key shards that cannot subdivide further (`worker_budget_stopped`,
/// `segment_bytes <= MIN_SEGMENT_BYTES`, or non-worker failures) are held so one poison object
/// cannot trap the pipeline.
fn replan_shard_failures<R: Runtime>(
    ctx: &Ctx<'_, '_, R>,
    old: &Plan,
    replanned: &mut Plan,
    scope: &str,
) {
    let mut failed_keys = BTreeSet::new();
    let mut single_split_keys = BTreeSet::new();
    let mut subdivide: BTreeMap<String, Vec<(Option<convert::Segment>, String)>> = BTreeMap::new();
    let mut hold_keys: BTreeMap<String, String> = BTreeMap::new();
    let stopped_code = convert::ConvertError::Stopped.code();
    for (id, keys) in &old.shards {
        if !shard_exhausted(old, id) {
            continue;
        }
        let code = shard_error_code(old, id);
        failed_keys.extend(keys.iter().cloned());
        if code == stopped_code {
            single_split_keys.extend(keys.iter().cloned());
        }
        if keys.len() == 1 {
            let key = &keys[0];
            if subdividable_crash(&code, old.segment_bytes) {
                subdivide
                    .entry(key.clone())
                    .or_default()
                    .push((old.segments.get(id).copied(), code));
            } else {
                hold_keys.entry(key.clone()).or_insert(code);
            }
        }
    }
    if failed_keys.is_empty() {
        return;
    }
    let scope_json = json_len(scope);
    let ids: Vec<String> = replanned.shards.keys().cloned().collect();
    for id in ids {
        let Some(keys) = replanned.shards.get(&id).cloned() else {
            continue;
        };
        if keys.len() <= 1 || !keys.iter().any(|k| failed_keys.contains(k)) {
            continue;
        }
        let needs_single = keys
            .iter()
            .any(|k| hold_keys.contains_key(k) || single_split_keys.contains(k));
        let mut next = replanned.clone();
        next.shards.remove(&id);
        if needs_single {
            for (i, key) in keys.iter().enumerate() {
                next.shards
                    .insert(format!("{id}s{i:02}"), vec![key.clone()]);
            }
        } else {
            let (left, right) = keys.split_at(keys.len() / 2);
            next.shards.insert(format!("{id}a"), left.to_vec());
            next.shards.insert(format!("{id}b"), right.to_vec());
        }
        if projected_bytes(&next, scope_json) <= PLAN_BYTES {
            *replanned = next;
        } else {
            for key in keys {
                hold_keys
                    .entry(key)
                    .or_insert_with(|| "plan_too_large".to_owned());
            }
        }
    }
    let step_bytes = replanned.segment_bytes;
    if step_bytes > 0 {
        for (key, entries) in subdivide {
            if hold_keys.contains_key(&key) {
                continue;
            }
            let zstd_bytes = replanned
                .raw_keys
                .iter()
                .position(|k| k == &key)
                .and_then(|i| replanned.sizes.get(i).copied())
                .unwrap_or(0);
            let estimate = zstd_bytes.saturating_mul(ESTIMATED_RATIO);
            for (old_seg, code) in entries {
                let matching: Vec<String> = replanned
                    .shards
                    .iter()
                    .filter(|(_, keys)| keys.len() == 1 && keys[0] == key)
                    .map(|(id, _)| id.clone())
                    .collect();
                for rid in matching {
                    match (old_seg, replanned.segments.get(&rid).copied()) {
                        (_, None) => {
                            let count = estimate.div_ceil(step_bytes).max(2);
                            let segs: Vec<_> = cut(0, count, step_bytes).collect();
                            replace_shard_with_segments(ctx, replanned, &rid, segs, scope, &code);
                        }
                        (Some(old_s), Some(seg))
                            if seg.start <= old_s.start
                                && seg.end.is_none_or(|e| e > old_s.start) =>
                        {
                            let needs_split = match seg.end {
                                Some(end) => end.saturating_sub(seg.start) > step_bytes,
                                None => old_s.end.is_none() && seg.start == old_s.start,
                            };
                            if needs_split {
                                let segs = cut_range(seg.start, seg.end, step_bytes);
                                replace_shard_with_segments(
                                    ctx, replanned, &rid, segs, scope, &code,
                                );
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    let hold_ids: Vec<(String, String)> = replanned
        .shards
        .iter()
        .filter_map(|(id, keys)| {
            keys.iter()
                .find_map(|k| hold_keys.get(k))
                .map(|reason| (id.clone(), reason.clone()))
        })
        .collect();
    for (id, reason) in hold_ids {
        hold_shard(
            ctx,
            replanned,
            &id,
            scope,
            &reason,
            format!(
                "plan {} shard {id}: held after {MAX_SHARD_FAILURES} {reason} failures",
                replanned.plan_id
            ),
        );
    }
}

/// A worker result is accepted only if it answers this attempt, covers exactly the shard's raw
/// keys, every output is a window file of this plan and shard, and its summaries (none from a
/// worker that predates them) are one per output, of this plan and shard.
fn valid_result(
    plan: &Plan,
    shard: &str,
    keys: &[String],
    result: &ShardResult,
    processed: &str,
    scope: &str,
) -> bool {
    let token = format!("-{}-n", worker::run_token(&plan.plan_id, shard));
    let objects: Vec<&str> = result.objects.iter().map(|o| o.key.as_str()).collect();
    let outputs: BTreeSet<&str> = result.outputs.iter().map(|o| o.key.as_str()).collect();
    result.attempt == plan.attempt
        && result.segment == plan.segments.get(shard).copied()
        && objects == keys.iter().map(String::as_str).collect::<Vec<_>>()
        && result.manifest == worker::manifest_key(scope, &plan.plan_id, shard)
        && outputs.len() == result.outputs.len()
        && result.outputs.iter().all(|output| {
            output.key.starts_with(processed)
                && output.key.contains(&token)
                && (output.md5.is_empty()
                    || super::storage::normalize_strong_etag(&output.md5).is_some())
                && super::parse_processed(&output.key).is_some_and(|name| {
                    name.end - name.start == plan.window_s && name.rows == Some(output.rows)
                })
        })
        && result.objects.iter().all(|object| {
            object
                .outputs
                .iter()
                .all(|o| outputs.contains(o.key.as_str()))
        })
        && (result.summaries.is_empty()
            || (plan.stream == super::rum::STREAM
                && result.summaries.len() <= result.outputs.len())
            || result.summaries.len() == result.outputs.len())
        && result.summaries.iter().all(|output| {
            let prefix = if plan.stream == super::rum::STREAM {
                super::rum_summary::prefix(scope)
            } else {
                summary::summary_prefix(scope, &plan.table)
            };
            output.key.starts_with(&prefix) && output.key.contains(&token) && output.md5.len() == 32
        })
}

fn dispatch<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    mut plan: Plan,
    watermark: Option<&Record>,
) -> Result<(), String> {
    let runtime = ctx.store.runtime;
    let pending: Vec<String> = plan
        .shards
        .keys()
        .filter(|id| !plan.results.contains_key(*id))
        .cloned()
        .collect();
    if pending.is_empty() {
        return commit(ctx, &mut plan, watermark);
    }
    let calls = ctx.width_room(0).min(ctx.options.max_width);
    let relay = ctx.options.relay.max(1);
    let elapsed = ctx.elapsed();
    if calls == 0 || elapsed >= DISPATCH_BY || (ctx.report.listed > 0 && !ctx.within_vcpu()) {
        if runtime.admin_remaining_calls() >= ctx.options.reserve + TICK_RESERVE + 2 {
            plan.lease_until = 0;
            save_fenced(ctx, &plan.plan_id, plan.attempt, &plan)?;
        }
        ctx.report.more_pending = true;
        return Ok(());
    }
    let deadline = DRAIN_AT.saturating_sub(elapsed);
    let margin = if relay > 1 {
        WORKER_MARGIN + worker::RELAY_MARGIN
    } else {
        WORKER_MARGIN
    };
    let stop_ms = deadline
        .saturating_sub(margin)
        .min(worker::WORKER_STOP)
        .as_millis() as u64;
    let service = ctx.store.service;
    let scope = scope(service);
    let mut batch: Vec<String> = pending.into_iter().take(calls * relay).collect();
    let mut shard_requests: Vec<(String, Value)> = Vec::new();
    for id in &batch {
        let body = ShardRequest {
            service_id: service.service_id.clone(),
            region: service.fos_region.clone(),
            bucket: service.fos_bucket.clone(),
            prefix: scope.clone(),
            plan_id: plan.plan_id.clone(),
            shard: id.clone(),
            attempt: plan.attempt,
            stream: plan.stream.clone(),
            table: plan.table.clone(),
            schema: plan.schema.clone(),
            custom: plan.custom.clone(),
            window_s: plan.window_s,
            keys: plan.shards[id].clone(),
            stop_ms,
            lease_until: plan.lease_until,
            created_at: plan.created_at,
            segment: plan.segments.get(id).copied(),
            segment_bytes: plan.segment_bytes,
        };
        let path = if body.segment.is_some() {
            worker::RANGE_PATH
        } else {
            worker::PATH
        };
        let mut body = serde_json::to_value(body).map_err(|_| "ingest_encode")?;
        if let Some(split) = plan.window_splits.get(id) {
            body["window_split"] = (*split).into();
        }
        shard_requests.push((path.into(), body));
    }
    let groups = relay_groups(shard_requests, calls, relay);
    batch.truncate(groups.iter().map(Vec::len).sum());
    let mut requests: Vec<(String, Value)> = Vec::new();
    for group in &groups {
        if let [single] = group.as_slice() {
            requests.push(single.clone());
        } else {
            let relayed: Vec<Value> = group.iter().map(|(p, b)| json!([p, b])).collect();
            requests.push((
                worker::RELAY_PATH.into(),
                json!({"deadline_ms": deadline.as_millis() as u64, "requests": relayed}),
            ));
        }
    }
    requests.extend(ctx.options.extra.iter().cloned());
    let mut responses = runtime.worker_dispatch(&requests, deadline);
    responses.resize_with(requests.len(), || Err("worker_missing".into()));
    ctx.report.extra_results = responses.split_off(groups.len());
    let mut flat = Vec::with_capacity(batch.len());
    for (group, response) in groups.iter().zip(responses) {
        if group.len() == 1 {
            flat.push(response);
            continue;
        }
        ctx.report.worker_executions_metrics.push(
            crate::telemetry::execution::WorkerExecutionMetrics::from_reply(
                "ingest_relay",
                None,
                response.as_ref().ok(),
            ),
        );
        match response {
            Ok(relayed) => {
                ctx.report.worker_vcpu_ms += relayed["vcpu_ms"].as_u64().unwrap_or(0);
                ctx.report.relayed_worker_requests += relayed["worker_requests"]
                    .as_u64()
                    .map_or(group.len() as u32, |n| n as u32);
                for index in 0..group.len() {
                    let item = &relayed["replies"][index];
                    flat.push(match (item.get("reply"), item["error"].as_str()) {
                        (Some(reply), _) => Ok(reply.clone()),
                        (None, Some(error)) => Err(error.to_owned()),
                        (None, None) => Err("relay_reply_missing".into()),
                    });
                }
            }
            Err(error) => {
                ctx.report.relayed_worker_requests += group.len() as u32;
                flat.extend(group.iter().map(|_| Err(error.clone())));
            }
        }
    }
    let responses = flat;
    ctx.extras_sent = true;
    ctx.report.shards_dispatched = batch.len() as u32;
    let processed = format!("{scope}processed/{}/", plan.table);
    let mut answered = true;
    for (id, response) in batch.iter().zip(responses) {
        ctx.report.worker_executions_metrics.push(
            crate::telemetry::execution::WorkerExecutionMetrics::from_reply(
                if ctx.rum() {
                    "rum_ingest"
                } else {
                    "request_ingest"
                },
                Some(id),
                response.as_ref().ok(),
            ),
        );
        let reply = match response {
            Ok(reply) => reply,
            Err(error) => {
                answered = false;
                ctx.report.unanswered_shards += 1;
                failure(ctx, &mut plan, id, &error);
                continue;
            }
        };
        ctx.report.shards_done += 1;
        ctx.report.kv_ops += reply["kv_ops"].as_u64().unwrap_or(0) as u32;
        ctx.report.cache_lookups += reply["cache_lookups"].as_u64().unwrap_or(0) as u32;
        ctx.report.cache_replaces += reply["cache_replaces"].as_u64().unwrap_or(0) as u32;
        ctx.report.purges += reply["purges"].as_u64().unwrap_or(0) as u32;
        ctx.report.worker_vcpu_ms += reply["vcpu_ms"].as_u64().unwrap_or(0);
        ctx.report.summary_vcpu_ms += reply["summary_vcpu_ms"].as_u64().unwrap_or(0);
        if let Some(rows) = reply["usage"].as_array() {
            for row in rows {
                write_log(runtime, ctx.buffer, WritableLogKind::FosUsage, row.clone());
            }
        }
        match reply["status"].as_str().unwrap_or_default() {
            "ok" => {
                let keys = plan.shards[id].clone();
                match ShardResult::deserialize(&reply["result"]) {
                    Ok(result)
                        if json_len_bytes(&result)
                            > result_reserve(&plan, json_len(&scope), id) =>
                    {
                        failure(ctx, &mut plan, id, "worker_result_too_large");
                    }
                    Ok(result) if valid_result(&plan, id, &keys, &result, &processed, &scope) => {
                        plan.failures.remove(id);
                        plan.shard_errors.remove(id);
                        plan.results.insert(id.clone(), result);
                    }
                    _ => failure(ctx, &mut plan, id, "worker_result_invalid"),
                }
            }
            "split" if plan.shards[id].len() > 1 => {
                let mut next = plan.clone();
                let keys = next.shards.remove(id).unwrap_or_default();
                let (left, right) = keys.split_at(keys.len() / 2);
                next.shards.insert(format!("{id}a"), left.to_vec());
                next.shards.insert(format!("{id}b"), right.to_vec());
                next.failures.remove(id);
                next.shard_errors.remove(id);
                fit_or_hold(ctx, &mut plan, next, id, &scope);
            }
            "segment" | "windows" => {
                let mut next = plan.clone();
                let split = if reply["status"] == "windows" {
                    split_windows(&mut next, id, reply["window_split"].as_i64())
                } else {
                    resegment(&mut next, id, reply["total"].as_u64())
                };
                match split {
                    Ok(()) => {
                        next.failures.remove(id);
                        next.shard_errors.remove(id);
                        fit_or_hold(ctx, &mut plan, next, id, &scope);
                    }
                    Err("segment_id_too_long") => hold_shard(
                        ctx,
                        &mut plan,
                        id,
                        &scope,
                        "segment_id_too_long",
                        format!("shard {id} cannot be subdivided further"),
                    ),
                    Err(error) => failure(ctx, &mut plan, id, error),
                }
            }
            // The worker runs another release; hold the shard until both sides match.
            "schema_mismatch" => {}
            "error" => {
                let error = reply["error"].as_str().unwrap_or("worker_error").to_owned();
                failure(ctx, &mut plan, id, &error);
            }
            _ => failure(ctx, &mut plan, id, "worker_status_invalid"),
        }
    }
    let complete = plan.shards.keys().all(|id| plan.results.contains_key(id));
    if complete && plan.abandoning.is_none() {
        return commit(ctx, &mut plan, watermark);
    }
    ctx.report.more_pending = true;
    if answered {
        plan.lease_until = 0;
    }
    let (plan_id, attempt) = (plan.plan_id.clone(), plan.attempt);
    save_fenced(ctx, &plan_id, attempt, &plan)?;
    Ok(())
}

/// Packs shard requests, in order, into at most `calls` groups of at most `relay` requests whose
/// relay body stays within `worker::RELAY_BODY_LIMIT`.
fn relay_groups(
    shards: Vec<(String, Value)>,
    calls: usize,
    relay: usize,
) -> Vec<Vec<(String, Value)>> {
    const ENVELOPE: usize = 64;
    let mut groups: Vec<Vec<(String, Value)>> = Vec::new();
    let mut current: Vec<(String, Value)> = Vec::new();
    let mut size = ENVELOPE;
    for (path, body) in shards {
        let len = path.len() + json_len_bytes(&body).saturating_add(8);
        if !current.is_empty() && (current.len() == relay || size + len > worker::RELAY_BODY_LIMIT)
        {
            groups.push(std::mem::take(&mut current));
            size = ENVELOPE;
        }
        if groups.len() == calls {
            return groups;
        }
        size += len;
        current.push((path, body));
    }
    if !current.is_empty() {
        groups.push(current);
    }
    groups
}

pub(super) fn split_windows(
    plan: &mut Plan,
    id: &str,
    split: Option<i64>,
) -> Result<(), &'static str> {
    let split = split.ok_or("worker_window_split_missing")?;
    if plan.shards[id].len() != 1 || worker::window_half(id).is_some() {
        return Err("worker_status_invalid");
    }
    if id.len() + 2 > 16 {
        return Err("segment_id_too_long");
    }
    let keys = plan.shards.remove(id).unwrap_or_default();
    let segment = plan.segments.remove(id);
    for suffix in worker::WINDOW_SUFFIXES {
        let child = format!("{id}{suffix}");
        plan.shards.insert(child.clone(), keys.clone());
        plan.window_splits.insert(child.clone(), split);
        if let Some(range) = segment {
            plan.segments.insert(child, range);
        }
    }
    Ok(())
}

/// Split a whole object or tail at its measured length, or bisect a bounded range.
fn resegment(plan: &mut Plan, id: &str, total: Option<u64>) -> Result<(), &'static str> {
    let start = plan.segments.get(id).map_or(0, |s| s.start);
    let end = plan.segments.get(id).and_then(|s| s.end);
    let (Some(total), 1) = (total, plan.shards[id].len()) else {
        return Err("worker_status_invalid");
    };
    if plan.segment_bytes == 0
        || end.is_some_and(|e| e != total)
        || worker::window_half(id).is_some()
    {
        return Err("worker_status_invalid");
    }
    let remaining = total.saturating_sub(start);
    let step = if end.is_some() {
        remaining.div_ceil(2).max(MIN_SEGMENT_BYTES)
    } else {
        if remaining <= plan.segment_bytes.saturating_mul(2)
            && plan.segment_bytes > MIN_SEGMENT_BYTES
        {
            plan.segment_bytes = (plan.segment_bytes / 2).max(MIN_SEGMENT_BYTES);
        }
        while remaining <= plan.segment_bytes && plan.segment_bytes > MIN_SEGMENT_BYTES {
            plan.segment_bytes = (plan.segment_bytes / 2).max(MIN_SEGMENT_BYTES);
        }
        plan.segment_bytes = capped_segment_bytes(plan.segment_bytes, remaining);
        plan.segment_bytes
    };
    let count = remaining.div_ceil(step);
    if count < 2 {
        return Err("worker_status_invalid");
    }
    if id.len() + 1 + (count - 1).to_string().len() > 16 {
        return Err("segment_id_too_long");
    }
    let keys = plan.shards.remove(id).unwrap_or_default();
    plan.segments.remove(id);
    for (i, mut segment) in cut(start, count, step).enumerate() {
        if segment.end.is_none() {
            segment.end = end;
        }
        let child = format!("{id}r{i}");
        plan.shards.insert(child.clone(), keys.clone());
        plan.segments.insert(child, segment);
    }
    plan.version = SEGMENT_PLAN_VERSION;
    Ok(())
}

/// One result per raw key: a segmented object converted only if every segment did, else it
/// carries its first failing segment's status.
fn merged_objects(plan: &Plan) -> Vec<ObjectResult> {
    let mut merged: Vec<ObjectResult> = Vec::new();
    let mut at: BTreeMap<String, usize> = BTreeMap::new();
    for object in plan
        .shards
        .keys()
        .flat_map(|id| plan.results[id].objects.iter())
    {
        let Some(&index) = at.get(&object.key) else {
            at.insert(object.key.clone(), merged.len());
            merged.push(object.clone());
            continue;
        };
        let into = &mut merged[index];
        match (into.status == "converted", object.status == "converted") {
            (true, true) => {
                into.rows += object.rows;
                into.lines_read += object.lines_read;
                into.bad_lines += object.bad_lines;
                if into.bad_sample.is_none() {
                    into.bad_sample.clone_from(&object.bad_sample);
                }
                into.outputs.extend(object.outputs.iter().cloned());
                into.decompressed = into.decompressed.max(object.decompressed);
            }
            (true, false) => *into = object.clone(),
            (false, _) => {}
        }
    }
    merged
}

fn commit<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    plan: &mut Plan,
    watermark: Option<&Record>,
) -> Result<(), String> {
    // Intent manifests own the files until commit. Leave them for fenced cleanup rather
    // than publishing a successful sibling or advancing the cursor over a partial object.
    if plan.shards.keys().any(|id| {
        worker::window_half(id).is_some()
            && plan.results[id]
                .objects
                .iter()
                .any(|o| o.status != "converted")
    }) {
        plan.abandoning = Some("window_conversion_failed".into());
        plan.lease_until = 0;
        ctx.report.more_pending = true;
        save_fenced(ctx, &plan.plan_id, plan.attempt, plan)?;
        return Ok(());
    }
    let runtime = ctx.store.runtime;
    let refreshed_watermark = if ctx.extras_sent
        && !ctx.options.extra.is_empty()
        && !ctx.rum()
        && runtime.admin_remaining_calls() > ctx.options.reserve + TICK_RESERVE + 4
    {
        runtime.admin_get(&ctx.watermark_key)?
    } else {
        None
    };
    let watermark = refreshed_watermark.as_ref().or(watermark);
    let merged = merged_objects(plan);
    let objects: Vec<&ObjectResult> = merged.iter().collect();
    let converted: Vec<&ObjectResult> = objects
        .iter()
        .copied()
        .filter(|o| o.status == "converted")
        .collect();
    let manifests: Vec<String> = plan
        .shards
        .keys()
        .map(|id| plan.results[id].manifest.clone())
        .collect();
    let manifest_sizes: Vec<u64> = plan
        .shards
        .keys()
        .map(|id| plan.results[id].manifest_bytes)
        .collect();
    let indexed_sources = if ctx.rum() {
        None
    } else {
        let base = watermark
            .map(|record| record.value.clone())
            .unwrap_or(Value::Null);
        match super::source_index::prepare_remote(
            ctx.store,
            &base,
            watermark,
            plan,
            ctx.options.reserve + TICK_RESERVE + 2,
            |reply| {
                ctx.report.worker_executions_metrics.push(
                    crate::telemetry::execution::WorkerExecutionMetrics::from_reply(
                        "catalog",
                        None,
                        reply.as_ref().ok(),
                    ),
                );
                let Ok(reply) = reply else { return };
                ctx.report.worker_vcpu_ms += reply["vcpu_ms"].as_u64().unwrap_or(0);
                ctx.report.kv_ops += reply["kv_ops"].as_u64().unwrap_or(0) as u32;
                if let Some(rows) = reply["usage"].as_array() {
                    for row in rows {
                        write_log(runtime, ctx.buffer, WritableLogKind::FosUsage, row.clone());
                    }
                }
            },
        ) {
            Ok(indexed) => Some(indexed["raw_sources"].clone()),
            Err(super::source_index::SourceIndexError::Pending) => {
                let mut saved = plan.clone();
                saved.lease_until = 0;
                save_fenced(ctx, &plan.plan_id, plan.attempt, &saved)?;
                ctx.report.more_pending = true;
                return Ok(());
            }
            Err(super::source_index::SourceIndexError::BaseMismatch) => {
                if let Some(wm) = watermark {
                    runtime.mark_kv_stale(&ctx.watermark_key, &wm.generation);
                }
                let mut saved = plan.clone();
                saved.lease_until = 0;
                save_fenced(ctx, &plan.plan_id, plan.attempt, &saved)?;
                ctx.report.more_pending = true;
                return Ok(());
            }
            Err(error) => return Err(error.to_string()),
        }
    };
    // Fence: a tick that outlived its lease must not commit over the tick that took it over.
    // A takeover bumps `attempt`; a record of this plan at a lower attempt is a read served
    // before this execution's own write landed, and the watermark CAS still guards the commit.
    let mut current = runtime.admin_get(&ctx.plan_key)?;
    if current
        .as_ref()
        .is_some_and(|record| stale_plan_read(record, &plan.plan_id, plan.attempt))
        && runtime.admin_remaining_calls() > ctx.reserve() + 1
    {
        // The deferral paths below CAS on this generation; give KV one more chance to be current.
        current = runtime.admin_get(&ctx.plan_key)?;
    }
    let held = current.as_ref().is_some_and(|record| {
        record.value["plan_id"].as_str() == Some(plan.plan_id.as_str())
            && record.value["abandoning"].is_null()
            && (record.value["attempt"].as_u64() == Some(u64::from(plan.attempt))
                || stale_plan_read(record, &plan.plan_id, plan.attempt))
    });
    if !held {
        ctx.report.mark_busy(BusyReason::FenceLost);
        return Ok(());
    }
    let held: Vec<Value> = objects
        .iter()
        .filter(|o| o.status != "converted")
        .map(|o| {
            let reason = o.reason.as_deref().unwrap_or("failed");
            let status = if quarantined(reason) {
                "quarantined"
            } else {
                "failed"
            };
            held_object(&o.key, o.gz_size, status, reason, plan.attempt)
        })
        .collect();
    let deleteq = format!("{DELETEQ_PREFIX}{}", plan.plan_id);
    // Create-only: a retry after a crash finds the same record already there.
    let mut record = json!({
        "run_id": plan.plan_id,
        "keys": converted.iter().map(|o| &o.key).collect::<Vec<_>>(),
        "sizes": converted.iter().map(|o| o.gz_size).collect::<Vec<_>>(),
        "inflight_keys": manifests,
        "inflight_sizes": manifest_sizes,
        "held": held,
        "planned_at": plan.created_at,
        "at": runtime.now(),
    });
    if ctx.rum() {
        // raw_delete checks a RUM record against the RUM plan, not the request one.
        record["stream"] = plan.stream.clone().into();
    }
    let defer_deleteq = ctx.options.defer_deleteq
        && held.is_empty()
        && runtime.admin_remaining_calls() >= ctx.reserve() + 2;
    if !defer_deleteq {
        runtime.admin_cas(&deleteq, None, &record)?;
    }
    let last = plan.raw_keys.last().cloned().unwrap_or_default();
    let now = runtime.now();
    let swept: &[String] = if plan.straggler
        && (ctx.rum() || watermark.is_none_or(|record| record.value["raw_sources"].is_null()))
    {
        &plan.raw_keys
    } else {
        &[]
    };
    let mut value = watermark_value(
        watermark.map(|r| &r.value),
        &last,
        &plan.plan_id,
        plan.created_at,
        swept,
        now,
    );
    if let Some(indexed_sources) = indexed_sources {
        value["raw_sources"] = indexed_sources;
    }
    if let Some(after) = &plan.sweep_next {
        let indexed = !ctx.rum() && !value["raw_sources"].is_null();
        value["sweep"] = next_sweep_state(
            indexed,
            plan.sweep_full,
            after,
            watermark.map(|r| &r.value["sweep"]),
            now,
            false,
        );
    }
    if let Some(after) = &plan.recent_after {
        value["raw_scan"] = after.clone().into();
    }
    if let Some(stop) = &plan.recent_stop {
        value["raw_scan_stop"] = stop.clone().into();
    }
    if let Some(set_scan_due) = ctx.pending_recent_clear {
        apply_recent_clear(&mut value, set_scan_due);
    }
    if !ctx.rum() && ctx.options.sweep {
        let first = now.saturating_sub(settle_s(ctx.log_period())) as i64;
        let recent_mark = value["key"]
            .as_str()
            .and_then(|key| raw_key_minute(key, &ctx.raw_prefix()))
            .is_some_and(|minute| minute >= first - first.rem_euclid(60));
        let scan_due = recent_mark
            && !plan.straggler
            && plan
                .recent_after
                .as_ref()
                .is_none_or(|after| !after.is_empty());
        value["raw_scan_due"] = scan_due.into();
        ctx.report.more_pending |= scan_due;
    }
    let late = plan
        .shards
        .keys()
        .flat_map(|id| plan.results[id].outputs.iter())
        .filter_map(|output| super::parse_processed(&output.key))
        .any(|name| {
            let hour = name.start - name.start.rem_euclid(3600);
            super::manifest_hour_closed(hour, ctx.log_period(), now)
        });
    if late {
        value = super::bump_manifest_gen(watermark.map(|r| &r.value), value);
    }
    if ctx.rum() {
        let outputs = plan
            .shards
            .keys()
            .flat_map(|id| plan.results[id].outputs.iter().cloned())
            .collect::<Vec<_>>();
        value[super::RUM_STATS_FIELD] =
            super::rum_stats_value(watermark.map(|r| &r.value), &outputs, now);
        super::record_rum_recent(&mut value, &plan.raw_keys, ctx.log_period(), now);
        value[super::compaction::RUM_TABLE_SEQS_FIELD] =
            super::compaction::next_rum_table_seqs(watermark.map(|r| &r.value), &outputs);
    } else {
        let files = plan
            .shards
            .keys()
            .flat_map(|id| plan.results[id].outputs.iter().cloned())
            .collect::<Vec<_>>();
        let summaries = plan
            .shards
            .keys()
            .flat_map(|id| plan.results[id].summaries.iter().cloned())
            .collect::<Vec<_>>();
        let prepared = super::catalog::prepare_reserving_with_attempt(
            ctx.store,
            &value,
            &plan.plan_id,
            &plan.schema,
            &files,
            &summaries,
            &converted.iter().map(|o| o.key.clone()).collect::<Vec<_>>(),
            &[],
            ctx.options.reserve + TICK_RESERVE + 2 + u32::from(ctx.options.defer_deleteq),
            plan.attempt == 1,
        );
        value = match prepared {
            Ok(value) => value,
            Err(error) if error == "catalog_prepare_pending" => {
                let mut saved = plan.clone();
                saved.lease_until = 0;
                runtime.admin_cas(
                    &ctx.plan_key,
                    current.as_ref().map(|record| record.generation.as_str()),
                    &serde_json::to_value(saved).map_err(|_| "ingest_encode")?,
                )?;
                ctx.report.more_pending = true;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
    }
    let committed = runtime.admin_cas(
        &ctx.watermark_key,
        watermark.map(|r| r.generation.as_str()),
        &value,
    );
    if !matches!(committed, Ok(true)) {
        // Lost or unknown. If the watermark names this plan, another tick (or this write after
        // all) committed it and owns the queue record; otherwise withdraw it. raw_delete never
        // consumes the record of an uncommitted plan, so leaving it when out of budget is safe.
        ctx.report.mark_busy(BusyReason::CasConflict);
        if matches!(committed, Ok(false)) && (plan.attempt == 1 || plan.attempt.is_multiple_of(10))
        {
            write_log(
                runtime,
                ctx.buffer,
                WritableLogKind::PlatformErrors,
                json!({
                    "error_domain": "ingest_plan",
                    "code": "watermark_cas_conflict",
                    "severity": "warn",
                    "caller": "cron:ingest",
                    "message": format!(
                        "plan {} attempt {} watermark CAS conflict on {} (gen={})",
                        plan.plan_id,
                        plan.attempt,
                        ctx.watermark_key,
                        watermark.map_or("none", |r| r.generation.as_str())
                    ),
                }),
            );
        }
        let mut ours = false;
        if !defer_deleteq && runtime.admin_remaining_calls() >= ctx.reserve() + 2 {
            let current_wm = runtime.admin_get(&ctx.watermark_key)?;
            ours = current_wm.as_ref().and_then(|r| r.value["run_id"].as_str())
                == Some(plan.plan_id.as_str());
            if !ours {
                runtime.kv_delete(&deleteq)?;
            }
        }
        if !ours
            && matches!(committed, Ok(false))
            && runtime.admin_remaining_calls() > ctx.reserve()
        {
            let mut saved = plan.clone();
            saved.lease_until = 0;
            if let Ok(encoded) = serde_json::to_value(saved) {
                let _ = runtime.admin_cas(
                    &ctx.plan_key,
                    current.as_ref().map(|record| record.generation.as_str()),
                    &encoded,
                );
            }
            ctx.report.more_pending = true;
        }
        committed?;
        return Ok(());
    }
    ctx.pending_recent_clear = None;
    if defer_deleteq {
        ctx.report.pending_deleteq = Some((deleteq, record));
    }
    if !ctx.store.service.delete_after
        && runtime.admin_remaining_calls() >= ctx.reserve() + 3 + u32::from(defer_deleteq)
        && ctx.store.within_wall()
        && ctx.within_vcpu()
    {
        crate::admin::dr::sync_committed(ctx.store, &plan.stream, &value);
        if let Some(usage) = runtime.usage_agg() {
            usage.set_caller("cron:ingest");
        }
    }
    ctx.report.more_pending |= ctx.report.resumed && plan.created_at < now;
    ctx.report.backlog = plan.backlog;
    for id in plan.shards.keys() {
        for output in &plan.results[id].outputs {
            ctx.report.rows += output.rows;
            ctx.report.bytes += output.bytes;
            ctx.report.files.push(output.key.clone());
        }
    }
    for object in objects {
        object_rows(ctx, plan, object);
    }
    Ok(())
}

fn object_rows<R: Runtime>(ctx: &mut Ctx<'_, '_, R>, plan: &Plan, object: &ObjectResult) {
    let runtime = ctx.store.runtime;
    let row = if object.status == "converted" {
        ctx.report.converted += 1;
        ctx.report.lines_read += object.lines_read;
        ctx.report.bad_lines += object.bad_lines;
        if let Some(sample) = &object.bad_sample {
            write_log(
                runtime,
                ctx.buffer,
                WritableLogKind::PlatformErrors,
                json!({
                    "error_domain": "ingest_corrupt", "code": "bad_ndjson_line",
                    "severity": "warn", "caller": "cron:ingest", "object_key": object.key,
                    "message": format!("{} of {} line(s) rejected", object.bad_lines, object.lines_read),
                    "sample_json": sample_json(sample),
                }),
            );
        }
        json!({
            "status": "converted", "rows": object.rows, "lines_read": object.lines_read,
            "bad_lines": object.bad_lines, "raw_bytes": object.decompressed,
            "output_keys_json": json!(object.outputs.iter().map(|o| {
                json!({"key": o.key, "rows": o.rows, "bytes": o.bytes})
            }).collect::<Vec<_>>()).to_string(),
        })
    } else {
        ctx.report.failed += 1;
        let reason = object.reason.as_deref().unwrap_or("failed");
        let corrupt = quarantined(reason);
        if corrupt {
            write_log(
                runtime,
                ctx.buffer,
                WritableLogKind::PlatformErrors,
                json!({
                    "error_domain": "ingest_corrupt", "code": reason, "severity": "warn",
                    "caller": "cron:ingest", "object_key": object.key,
                    "message": if reason == "too_many_windows" {
                        "raw object spans too many windows and was quarantined"
                    } else {
                        "raw object could not be decoded and was quarantined"
                    },
                }),
            );
        }
        json!({
            "status": if corrupt { "quarantined" } else { "failed" },
            "severity": "warn", "reason": reason, "rows": 0, "lines_read": 0,
            "bad_lines": 0, "output_keys_json": "[]",
        })
    };
    let Value::Object(mut row) = row else {
        return;
    };
    row.insert("run_id".into(), plan.plan_id.clone().into());
    row.insert("dataset".into(), plan.table.clone().into());
    row.insert("raw_key".into(), object.key.clone().into());
    row.insert("raw_size".into(), object.gz_size.into());
    row.insert("state_version".into(), 1.into());
    row.insert("raw_deleted".into(), false.into());
    write_log(
        runtime,
        ctx.buffer,
        WritableLogKind::IngestFiles,
        Value::Object(row),
    );
}

/// Output keys named by an intent manifest, or `None` if it is unreadable or names a key outside
/// this plan's outputs (window files under `processed`, summaries under `summaries`).
fn manifest_outputs(
    body: &[u8],
    processed: &str,
    summaries: &str,
    token: &str,
) -> Option<Vec<String>> {
    let intent: Value = serde_json::from_slice(body).ok()?;
    intent["keys"]
        .as_array()?
        .iter()
        .map(|key| {
            key.as_str()
                .filter(|key| {
                    (key.starts_with(processed) || key.starts_with(summaries))
                        && key.contains(token)
                })
                .map(str::to_owned)
        })
        .collect()
}

/// Hour folders of `processed/<table>/` that can hold this plan's windows, as a `start_after`
/// and an exclusive end key; `None` when a raw key has no minute (its rows route by `now`).
fn sweep_range(plan: &Plan, raw_prefix: &str, processed: &str) -> Option<(String, String)> {
    let minutes: Vec<i64> = plan
        .raw_keys
        .iter()
        .map(|key| raw_key_minute(key, raw_prefix))
        .collect::<Option<_>>()?;
    let reach = convert::ROUTING_TOLERANCE_S + plan.window_s;
    let low = minutes.iter().min()? - reach;
    let high = minutes.iter().max()? + 60 + reach;
    Some((
        format!("{processed}{}", super::hour_dir(low)),
        format!("{processed}{}", super::hour_dir(high + 3600)),
    ))
}

/// Deletes every output named by the abandoned plan's intent manifests, then the manifests, and
/// once none are left replans the same raw keys under a new `plan_id`. An unreadable manifest is
/// logged and replaced by a resumable sweep of the plan's hour folders, window files then
/// summaries (RUM: errors then vitals), for its `-<plan_id>s` token. Resumable: whatever is left is retried by the next
/// tick that takes the lease.
fn cleanup_and_replan<R: Runtime>(
    ctx: &mut Ctx<'_, '_, R>,
    mut plan: Plan,
    watermark: Option<&Record>,
) -> Result<(), String> {
    let runtime = ctx.store.runtime;
    let prefix = format!("{}{}/", inflight_prefix(ctx.store.service), plan.plan_id);
    let page = ctx.store.list(&prefix, None, None, LIST_PAGE, None)?;
    let processed = ctx.processed_prefix();
    let summaries = summary::summary_prefix(&scope(ctx.store.service), &ctx.options.table);
    let token = format!("-{}s", plan.plan_id);
    let mut read = Vec::new();
    let mut outputs = Vec::new();
    let mut complete = page.next_token.is_none();
    for object in &page.objects {
        if runtime.admin_remaining_calls() < ctx.reserve() + 1 + CLEANUP_TAIL
            || !ctx.store.within_wall()
        {
            complete = false;
            break;
        }
        if let Some(body) = ctx.store.get_direct(&object.key, MANIFEST_LIMIT)? {
            match manifest_outputs(&body, &processed, &summaries, &token) {
                Some(keys) => outputs.extend(keys),
                None => {
                    write_log(
                        runtime,
                        ctx.buffer,
                        WritableLogKind::PlatformErrors,
                        json!({"error_domain": "ingest_plan", "code": "ingest_manifest_invalid",
                            "severity": "warn", "caller": "cron:ingest", "object_key": object.key,
                            "message": format!("plan {}: unreadable intent manifest; sweeping for its outputs", plan.plan_id)}),
                    );
                    if !plan.swept && plan.sweep_after.is_none() {
                        plan.sweep_after = Some(String::new());
                    }
                }
            }
        }
        read.push(object.key.clone());
    }
    if let Some(mut after) = plan.sweep_after.clone() {
        let raw_prefix = ctx.raw_prefix();
        // The trees sort in order and none contains another (`processed/<table>/` before
        // `processed/summary/`; RUM's `client_errors/` before `client_vitals/`), so the cursor
        // itself says which phase the sweep is in.
        let trees = if ctx.rum() {
            vec![
                format!("{processed}{}/", super::rum::ERRORS),
                format!("{processed}{}/", super::rum::VITALS),
                super::rum_summary::prefix(&scope(ctx.store.service)),
            ]
        } else {
            vec![processed.clone(), summaries.clone()]
        };
        let mut phase = trees
            .iter()
            .rposition(|tree| after.starts_with(tree.as_str()))
            .unwrap_or(0);
        let mut tree = trees[phase].clone();
        let mut range = sweep_range(&plan, &raw_prefix, &tree);
        let mut end = range.as_ref().map(|r| r.1.clone());
        if after.is_empty() {
            after = range.take().map(|r| r.0).unwrap_or_default();
        }
        loop {
            // A LIST and a DeleteObjects per page.
            if runtime.admin_remaining_calls() < ctx.reserve() + 2 + CLEANUP_TAIL
                || !ctx.store.within_wall()
            {
                break;
            }
            let start = (!after.is_empty() && after != tree).then_some(after.as_str());
            let page = ctx.store.list(&tree, start, None, LIST_PAGE, None)?;
            let mut done = page.next_token.is_none();
            let mut found = Vec::new();
            for object in page.objects {
                if end.as_ref().is_some_and(|end| object.key >= *end) {
                    done = true;
                    break;
                }
                if object.key.contains(&token) {
                    found.push(object.key.clone());
                }
                after = object.key;
            }
            if !found.is_empty() && !ctx.store.delete_objects(&found)?.failed.is_empty() {
                // Retry this page next tick.
                break;
            }
            plan.sweep_after = Some(after.clone());
            if done && phase + 1 < trees.len() {
                phase += 1;
                tree = trees[phase].clone();
                let range = sweep_range(&plan, &raw_prefix, &tree);
                end = range.as_ref().map(|r| r.1.clone());
                after = range.map_or_else(|| tree.clone(), |r| r.0);
                plan.sweep_after = Some(after.clone());
                continue;
            }
            if done {
                plan.sweep_after = None;
                plan.swept = true;
                break;
            }
        }
        complete &= plan.swept;
    }
    // Manifests stay until every output they could name is gone.
    let mut cleared = if plan.sweep_after.is_some() {
        Vec::new()
    } else {
        read.clone()
    };
    if !outputs.is_empty() {
        let result = ctx.store.delete_objects(&outputs)?;
        if !result.failed.is_empty() {
            complete = false;
            cleared.clear();
        }
    }
    if !cleared.is_empty() {
        let result = ctx.store.delete_objects(&cleared)?;
        complete &= result.failed.is_empty();
    }
    complete &= cleared.len() == read.len();
    let (old_id, attempt) = (plan.plan_id.clone(), plan.attempt);
    // The replan below writes the service's current schema, so its fields lock first.
    complete = complete && commit_fields(ctx, CLEANUP_TAIL)?;
    if complete {
        // A queue record left by a commit that never landed names these raw keys; it must be
        // gone before the plan id changes, or raw_delete would treat it as committed.
        complete = runtime
            .kv_delete(&format!("{DELETEQ_PREFIX}{old_id}"))
            .is_ok();
    }
    if !complete {
        ctx.report.more_pending = true;
        plan.lease_until = 0;
        save_fenced(ctx, &old_id, attempt, &plan)?;
        return Ok(());
    }
    let raw_prefix = ctx.raw_prefix();
    let objects: Vec<(String, u64)> = plan
        .raw_keys
        .iter()
        .cloned()
        .zip(plan.sizes.iter().copied().chain(std::iter::repeat(0)))
        .collect();
    let replans = plan.replans + 1;
    let halve = plan.shards.iter().any(|(id, keys)| {
        keys.len() == 1
            && shard_exhausted(&plan, id)
            && subdividable_crash(&shard_error_code(&plan, id), plan.segment_bytes)
    });
    let next_segment_bytes = if plan.abandoning.as_deref() == Some("segment_pressure") {
        RECOVERY_SEGMENT_BYTES
    } else if halve {
        (plan.segment_bytes / 2).max(MIN_SEGMENT_BYTES)
    } else {
        plan.segment_bytes
    };
    let layout_segment_bytes = match next_segment_bytes {
        0 => 0,
        bytes => {
            let largest = objects
                .iter()
                .filter(|o| o.1 <= super::SEGMENT_READ_LIMIT as u64)
                .map(|o| o.1.saturating_mul(ESTIMATED_RATIO))
                .max()
                .unwrap_or(0);
            capped_segment_bytes(bytes, largest)
        }
    };
    let laid = layout(
        &objects,
        usize::MAX,
        replans,
        &raw_prefix,
        plan.window_s,
        ctx.period_s(),
        false,
        layout_segment_bytes,
        ctx.puts_per_window(),
    );
    let nonce = new_nonce(runtime)?;
    let schema = ctx.schema_hash.clone();
    let old = plan.clone();
    let mut replanned = Plan {
        nonce,
        schema,
        custom: ctx.custom.clone(),
        version: plan_version(&laid.segments),
        shards: laid.shards,
        segments: laid.segments,
        results: BTreeMap::new(),
        window_splits: BTreeMap::new(),
        failures: BTreeMap::new(),
        budget_stopped: BTreeSet::new(),
        shard_errors: BTreeMap::new(),
        attempt,
        lease_until: 0,
        abandoning: None,
        replans,
        sweep_after: None,
        swept: false,
        segment_bytes: next_segment_bytes,
        ..plan
    };
    let scope = scope(ctx.store.service);
    let count = replanned.raw_keys.len();
    fit_plan(&mut replanned, json_len(&scope));
    if replanned.raw_keys.len() < count {
        replanned.more_pending = true;
        replanned.backlog = true;
    }
    if replanned.straggler && replanned.raw_keys.len() < count {
        let prior = watermark
            .and_then(|r| r.value["sweep"]["after"].as_str())
            .unwrap_or_default();
        replanned.sweep_next = Some(prior.to_owned());
        replanned.sweep_full = None;
    }
    replanned.plan_id = plan_id(
        &replanned.stream,
        &replanned.table,
        &replanned.schema,
        replanned.window_s,
        &replanned.raw_keys,
        &replanned.nonce,
    );
    replan_shard_failures(ctx, &old, &mut replanned, &scope);
    replanned.version = plan_version(&replanned.segments);
    if save_fenced(ctx, &old_id, attempt, &replanned)? {
        write_log(
            runtime,
            ctx.buffer,
            WritableLogKind::PlatformErrors,
            json!({"error_domain": "ingest_plan", "code": "plan_replanned", "severity": "info",
                "caller": "cron:ingest",
                "message": format!("plan {old_id} replaced by {} after cleanup", replanned.plan_id)}),
        );
    }
    ctx.report.more_pending = true;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: &str = "raw/request/";

    fn objects(minutes: &[(u32, usize)]) -> Vec<(String, u64)> {
        minutes
            .iter()
            .flat_map(|&(minute, count)| {
                (0..count).map(move |i| {
                    (
                        format!("{PREFIX}year=2027/month=01/day=15/hour=08/minute={minute:02}/f{i:02}.zst"),
                        1000,
                    )
                })
            })
            .collect()
    }

    fn windows(shard: &[(String, u64)]) -> BTreeSet<i64> {
        shard
            .iter()
            .filter_map(|o| primary_window(&o.0, PREFIX, 60))
            .collect()
    }

    #[test]
    fn pack_keeps_each_window_in_one_shard() {
        let objects = objects(&[(0, 8), (1, 8), (2, 8)]);
        let shards = pack(
            &objects,
            8,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        assert_eq!(shards.iter().map(Vec::len).sum::<usize>(), 24);
        for shard in &shards {
            assert!(shard.len() <= SHARD_MAX_OBJECTS);
        }
        let mut seen = BTreeSet::new();
        for shard in &shards {
            for window in windows(shard) {
                assert!(
                    seen.insert(window),
                    "window {window} in two shards: {shards:?}"
                );
            }
        }
    }

    #[test]
    fn pack_deals_a_window_larger_than_a_shard_object_by_object() {
        let objects = objects(&[(0, 30)]);
        let shards = pack(
            &objects,
            8,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        assert_eq!(
            shards.iter().map(Vec::len).collect::<Vec<_>>(),
            [15, 15],
            "balanced split of one oversized window"
        );
    }

    #[test]
    fn pack_respects_cmcd_three_puts_per_window_without_shrinking_non_cmcd() {
        let objects = objects(&[
            (0, 1),
            (1, 1),
            (2, 1),
            (3, 1),
            (4, 1),
            (5, 1),
            (6, 1),
            (7, 1),
        ]);
        let non_cmcd = pack(
            &objects,
            8,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        let cmcd = pack(
            &objects,
            8,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::CMCD_PUTS_PER_WINDOW,
        );
        assert_eq!(non_cmcd.len(), 1);
        assert!(cmcd.len() >= 2);
        for shard in &cmcd {
            let keys: Vec<&str> = shard.iter().map(|o| o.0.as_str()).collect();
            assert!(
                estimated_windows(&keys, PREFIX, 60, 60)
                    <= worker::window_room_for(keys.len(), worker::CMCD_PUTS_PER_WINDOW)
            );
        }
        let single_window = super::tests::objects(&[(0, 26)]);
        assert_eq!(
            pack(
                &single_window,
                8,
                0,
                PREFIX,
                60,
                60,
                true,
                worker::DEFAULT_PUTS_PER_WINDOW,
            )
            .len(),
            1
        );
        let cmcd_single = pack(
            &single_window,
            8,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::CMCD_PUTS_PER_WINDOW,
        );
        assert_eq!(cmcd_single.len(), 2);
        assert!(cmcd_single.iter().all(|s| s.len() <= 24));
    }

    #[test]
    fn pack_flushes_previous_window_before_splitting_oversized_window() {
        let objects = objects(&[(0, 8), (1, 30)]);
        let shards = pack(
            &objects,
            8,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        assert_eq!(shards.iter().map(Vec::len).sum::<usize>(), 38);
        assert_eq!(windows(&shards[0]).len(), 1);
        assert_eq!(shards[0].len(), 8);
        let w0 = *windows(&shards[0]).iter().next().unwrap();
        for shard in &shards[1..] {
            let ws = windows(shard);
            assert_eq!(ws.len(), 1);
            assert!(
                !ws.contains(&w0),
                "W0 mixed into oversized W1 shard: {shards:?}"
            );
        }

        let tight = pack(
            &objects,
            2,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        assert_eq!(tight.len(), 2);
        assert_eq!(windows(&tight[0]), BTreeSet::from([w0]));
        assert!(!windows(&tight[1]).contains(&w0));
    }

    #[test]
    fn pack_uses_per_for_coalescing_and_isolates_windows_when_width_allows() {
        let four = objects(&[(0, 10), (1, 10), (2, 10), (3, 10)]);
        let isolated = pack(
            &four,
            8,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        assert_eq!(
            isolated.iter().map(Vec::len).collect::<Vec<_>>(),
            [10, 10, 10, 10]
        );
        assert!(isolated.iter().all(|s| windows(s).len() == 1));

        let tight_width = pack(
            &four,
            3,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        assert_eq!(tight_width.len(), 3);
        let mut seen = BTreeSet::new();
        for shard in &tight_width {
            for window in windows(shard) {
                assert!(seen.insert(window), "window {window} split across shards");
            }
        }

        let three = objects(&[(0, 10), (1, 10), (2, 10)]);
        let balanced = pack(
            &three,
            2,
            0,
            PREFIX,
            60,
            60,
            true,
            worker::DEFAULT_PUTS_PER_WINDOW,
        );
        assert_eq!(balanced.iter().map(Vec::len).collect::<Vec<_>>(), [10, 10]);
        assert!(balanced.iter().all(|s| windows(s).len() == 1));
    }

    #[test]
    fn window_cut_backs_off_to_a_window_boundary() {
        let three = objects(&[(0, 3), (1, 3), (2, 3)]);
        let last_window = primary_window(&three[8].0, PREFIX, 60).unwrap();
        assert_eq!(window_cut(&three, 5, None, PREFIX, 60), 3);
        assert_eq!(window_cut(&three, 6, None, PREFIX, 60), 6);
        assert_eq!(
            window_cut(&three, 9, Some(last_window + 1), PREFIX, 60),
            9,
            "a later next-page window must not make the complete listed prefix look split"
        );
        assert_eq!(
            window_cut(&three, 9, Some(last_window), PREFIX, 60),
            6,
            "a final window continued on the next page must be held"
        );
        assert_eq!(
            window_cut(&three, 2, None, PREFIX, 60),
            2,
            "one window: no cut"
        );
        let single = objects(&[(0, 4)]);
        assert_eq!(
            window_cut(
                &single,
                4,
                primary_window(&single[3].0, PREFIX, 60),
                PREFIX,
                60
            ),
            4
        );
    }

    #[test]
    fn json_len_bytes_matches_serialized_json_without_allocating() {
        let value = json!({"k": "a\"b\\c\n", "n": [1, 2, 3], "ok": true});
        assert_eq!(
            json_len_bytes(&value),
            serde_json::to_vec(&value).unwrap().len()
        );
        assert_eq!(
            try_json_len_bytes(&value).unwrap(),
            serde_json::to_vec(&value).unwrap().len()
        );
        assert_eq!(
            json_len("a\"b\n"),
            serde_json::to_string("a\"b\n").unwrap().len()
        );
    }

    #[test]
    fn plan_new_skips_lookahead_list_when_layout_does_not_take_entire_page() {
        use std::cell::RefCell;

        #[derive(Default)]
        struct PlanRt {
            kv: RefCell<BTreeMap<String, Record>>,
            list_tokens: RefCell<Vec<Option<String>>>,
        }
        impl crate::setup::SetupStores for PlanRt {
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
        impl Runtime for PlanRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([7; 32])
            }
            fn now(&self) -> u64 {
                1_800_000_000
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
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|r| r.generation.as_str()) != generation {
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
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                let token = crate::http::query_value(request.query, "continuation-token");
                if request.query.contains("list-type=2") {
                    self.list_tokens.borrow_mut().push(token.clone());
                }
                let body = if token.is_none() {
                    let contents: String = (0..LIST_PAGE)
                        .map(|i| {
                            format!(
                                "<Contents><Key>{PREFIX}year=2027/month=01/day=15/hour=08/minute={:02}/f{i:03}.zst</Key><Size>1000</Size></Contents>",
                                i / 20
                            )
                        })
                        .collect();
                    format!(
                        "<ListBucketResult>{contents}<IsTruncated>true</IsTruncated><NextContinuationToken>page2</NextContinuationToken></ListBucketResult>"
                    )
                } else {
                    format!(
                        "<ListBucketResult><Contents><Key>{PREFIX}year=2027/month=01/day=15/hour=08/minute=59/f000.zst</Key><Size>1000</Size></Contents><IsTruncated>false</IsTruncated></ListBucketResult>"
                    )
                };
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: body.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let rt = PlanRt::default();
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
            "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
            "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
            "owner": "o", "bucket_adopted": false, "bucket_checked": false,
            "last_activated_version": null, "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let buffer = LogBuffer::new("svc", "t1");
        let options = Options {
            max_width: 1,
            relay: 1,
            segment_bytes: 0,
            ..Options::request(&rt)
        };
        let schema = convert::RequestSchema::for_service(&service);
        let mut report = Report::default();
        let mut ctx = Ctx {
            store: &store,
            buffer: &buffer,
            options: &options,
            report: &mut report,
            extras_sent: false,
            schema_hash: schema.hash().to_owned(),
            custom: schema.custom().to_vec(),
            plan_key: super::super::plan_key(&options.stream),
            watermark_key: super::super::watermark_key(&options.stream),
            watermark_updated: false,
            pending_recent_clear: None,
            vcpu_start: 0,
        };

        plan_new(&mut ctx, None, None).unwrap();

        assert_eq!(rt.list_tokens.borrow().as_slice(), &[None]);
        assert_eq!(report.listed, LIST_PAGE as u64);
        assert_eq!(report.shards_dispatched, 1);
        assert!(report.backlog);
        assert!(report.more_pending);
    }

    #[test]
    fn step_skips_watermark_reread_when_sweep_is_not_due() {
        use std::cell::RefCell;

        const NOW: u64 = 1_800_000_000;
        const WM_KEY: &str = "raw/request/year=2027/month=01/day=15/hour=08/minute=00/f0.zst";

        struct SweepRt {
            kv: RefCell<BTreeMap<String, Record>>,
            wm_reads: RefCell<u32>,
            wm_cas: RefCell<u32>,
        }
        impl crate::setup::SetupStores for SweepRt {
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
                Ok([3; 32])
            }
            fn now(&self) -> u64 {
                NOW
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
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key == super::super::WATERMARK_KEY {
                    *self.wm_reads.borrow_mut() += 1;
                }
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                if key == super::super::WATERMARK_KEY {
                    *self.wm_cas.borrow_mut() += 1;
                }
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|r| r.generation.as_str()) != generation {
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
            fn admin_fos(
                &self,
                _request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let service: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
            "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
            "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
            "owner": "o", "bucket_adopted": false, "bucket_checked": false,
            "last_activated_version": null, "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let buffer = LogBuffer::new("svc", "t1");
        let schema = convert::RequestSchema::for_service(&service);
        let run = |last_sweep: u64| {
            let rt = SweepRt {
                kv: RefCell::new(BTreeMap::from([(
                    super::super::WATERMARK_KEY.to_owned(),
                    Record {
                        generation: "1".into(),
                        value: json!({
                            "key": WM_KEY,
                            "raw_sources": {},
                            "raw_scan_due": true,
                            "sweep": { "at": last_sweep },
                        }),
                    },
                )])),
                wm_reads: RefCell::new(0),
                wm_cas: RefCell::new(0),
            };
            let store = Store {
                runtime: &rt,
                service: &service,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let options = Options {
                max_width: 1,
                relay: 1,
                segment_bytes: 0,
                sweep: true,
                ..Options::request(&rt)
            };
            let mut report = Report::default();
            let mut ctx = Ctx {
                store: &store,
                buffer: &buffer,
                options: &options,
                report: &mut report,
                extras_sent: false,
                schema_hash: schema.hash().to_owned(),
                custom: schema.custom().to_vec(),
                plan_key: super::super::plan_key(&options.stream),
                watermark_key: super::super::watermark_key(&options.stream),
                watermark_updated: false,
                pending_recent_clear: None,
                vcpu_start: 0,
            };
            step(&mut ctx).unwrap();
            let reads = *rt.wm_reads.borrow();
            let cas = *rt.wm_cas.borrow();
            let wm = rt.kv.borrow()[super::super::WATERMARK_KEY].value.clone();
            (reads, cas, wm)
        };

        let (not_due_reads, not_due_cas, not_due_wm) = run(NOW - 10);
        assert_eq!(not_due_reads, 1);
        assert_eq!(not_due_cas, 1);
        assert_eq!(not_due_wm["sweep"]["at"], NOW - 10);
        assert_eq!(not_due_wm["raw_scan_due"], false);

        let (due_reads, due_cas, due_wm) = run(NOW - SWEEP_INTERVAL_S);
        assert_eq!(due_reads, 1);
        assert_eq!(due_cas, 1);
        assert_eq!(due_wm["sweep"]["at"], NOW);
        assert_eq!(due_wm["sweep"]["empty"], true);
        assert_eq!(due_wm["raw_scan_due"], false);
    }

    #[test]
    fn sweep_eligible_widens_only_empty_indexed_narrow_sweeps() {
        const NOW: u64 = 1_800_010_000;
        const WM_KEY: &str = "raw/request/year=2027/month=01/day=15/hour=08/minute=00/f00.zst";

        struct ClockRt {
            now: u64,
            remaining: u32,
        }
        impl crate::setup::SetupStores for ClockRt {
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
        impl Runtime for ClockRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([5; 32])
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
                self.remaining
            }
        }

        let service: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
            "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
            "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
            "owner": "o", "bucket_adopted": false, "bucket_checked": false,
            "last_activated_version": null, "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let buffer = LogBuffer::new("svc", "t1");
        let schema = convert::RequestSchema::for_service(&service);
        let check = |rum: bool, sweep: Value, indexed: bool, now: u64| {
            let rt = ClockRt { now, remaining: 32 };
            let store = Store {
                runtime: &rt,
                service: &service,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let options = if rum {
                Options::rum(&rt)
            } else {
                Options {
                    sweep: true,
                    ..Options::request(&rt)
                }
            };
            let mut report = Report::default();
            let ctx = Ctx {
                store: &store,
                buffer: &buffer,
                options: &options,
                report: &mut report,
                extras_sent: false,
                schema_hash: schema.hash().to_owned(),
                custom: schema.custom().to_vec(),
                plan_key: super::super::plan_key(&options.stream),
                watermark_key: super::super::watermark_key(&options.stream),
                watermark_updated: false,
                pending_recent_clear: None,
                vcpu_start: 0,
            };
            let mut wm = json!({ "key": WM_KEY, "sweep": sweep });
            if indexed {
                wm["raw_sources"] = json!({});
            }
            let rec = Record {
                generation: "1".into(),
                value: wm,
            };
            sweep_eligible(&ctx, Some(&rec))
        };

        let empty = json!({"after": "", "at": NOW, "full_at": NOW, "empty": true});
        assert!(!check(false, empty.clone(), true, NOW + SWEEP_INTERVAL_S));
        assert!(!check(
            false,
            empty.clone(),
            true,
            NOW + SWEEP_EMPTY_INTERVAL_S - 1
        ));
        assert!(check(false, empty, true, NOW + SWEEP_EMPTY_INTERVAL_S));

        // Full sweep due overrides the empty cooldown.
        let full_due = json!({
            "after": "",
            "at": NOW,
            "full_at": NOW - SWEEP_S,
            "empty": true,
        });
        assert!(check(false, full_due, true, NOW + SWEEP_INTERVAL_S));

        // Partial cursor, prior non-empty sweep, and unindexed request keep SWEEP_INTERVAL_S;
        // empty completed RUM sweeps back off to SWEEP_EMPTY_INTERVAL_S.
        let partial = json!({"after": WM_KEY, "at": NOW, "full_at": NOW, "empty": true});
        assert!(check(false, partial, true, NOW + SWEEP_INTERVAL_S));
        let non_empty = json!({"after": "", "at": NOW, "full_at": NOW});
        assert!(check(
            false,
            non_empty.clone(),
            true,
            NOW + SWEEP_INTERVAL_S
        ));
        let empty_unindexed = json!({"after": "", "at": NOW, "full_at": NOW, "empty": true});
        assert!(check(
            false,
            empty_unindexed.clone(),
            false,
            NOW + SWEEP_INTERVAL_S
        ));
        assert!(!check(
            true,
            empty_unindexed.clone(),
            false,
            NOW + SWEEP_INTERVAL_S
        ));
        assert!(check(
            true,
            empty_unindexed,
            false,
            NOW + SWEEP_EMPTY_INTERVAL_S
        ));
        assert_eq!(
            next_sweep_state(false, None, "", None, NOW, true)["empty"],
            true
        );
        assert!(next_sweep_state(false, None, "", None, NOW, false)["empty"].is_null());
    }

    #[test]
    fn recent_clear_folds_stale_cursor_branches_and_skips_reread_when_unwritten() {
        use std::cell::{Cell, RefCell};

        const NOW: u64 = 1_800_000_000;
        const WM_KEY: &str = "raw/request/year=2027/month=01/day=15/hour=08/minute=00/f00.zst";

        struct ClearRt {
            kv: RefCell<BTreeMap<String, Record>>,
            wm_reads: Cell<u32>,
            wm_cas: Cell<u32>,
            remaining: Cell<u32>,
        }
        impl crate::setup::SetupStores for ClearRt {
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
        impl Runtime for ClearRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([6; 32])
            }
            fn now(&self) -> u64 {
                NOW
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
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key == super::super::WATERMARK_KEY {
                    self.wm_reads.set(self.wm_reads.get() + 1);
                }
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                if key == super::super::WATERMARK_KEY {
                    self.wm_cas.set(self.wm_cas.get() + 1);
                }
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|r| r.generation.as_str()) != generation {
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
            fn admin_fos(
                &self,
                _request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let service: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
            "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
            "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
            "owner": "o", "bucket_adopted": false, "bucket_checked": false,
            "last_activated_version": null, "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let buffer = LogBuffer::new("svc", "t1");
        let schema = convert::RequestSchema::for_service(&service);
        let run = |wm: Value, remaining: u32, allow_backfill: bool| {
            let rt = ClearRt {
                kv: RefCell::new(BTreeMap::from([(
                    super::super::WATERMARK_KEY.to_owned(),
                    Record {
                        generation: "1".into(),
                        value: wm,
                    },
                )])),
                wm_reads: Cell::new(0),
                wm_cas: Cell::new(0),
                remaining: Cell::new(remaining),
            };
            let store = Store {
                runtime: &rt,
                service: &service,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let options = Options {
                max_width: 1,
                relay: 1,
                segment_bytes: 0,
                sweep: true,
                allow_backfill,
                ..Options::request(&rt)
            };
            let mut report = Report::default();
            let mut ctx = Ctx {
                store: &store,
                buffer: &buffer,
                options: &options,
                report: &mut report,
                extras_sent: false,
                schema_hash: schema.hash().to_owned(),
                custom: schema.custom().to_vec(),
                plan_key: super::super::plan_key(&options.stream),
                watermark_key: super::super::watermark_key(&options.stream),
                watermark_updated: false,
                pending_recent_clear: None,
                vcpu_start: 0,
            };
            step(&mut ctx).unwrap();
            let out = rt.kv.borrow()[super::super::WATERMARK_KEY].value.clone();
            (rt.wm_reads.get(), rt.wm_cas.get(), out)
        };

        // Stale cursor with raw_scan_due=false folds into empty sweep (1 read, 1 CAS).
        let (reads, cas, wm) = run(
            json!({
                "key": WM_KEY,
                "raw_sources": {},
                "raw_scan": "raw/request/year=2027/month=01/day=15/hour=07/minute=59/a.zst",
                "raw_scan_stop": "raw/request/year=2027/month=01/day=15/hour=07/minute=59/z.zst",
                "raw_scan_due": false,
                "sweep": { "at": NOW - SWEEP_INTERVAL_S },
            }),
            32,
            false,
        );
        assert_eq!((reads, cas), (1, 1));
        assert_eq!(wm["raw_scan"], "");
        assert_eq!(wm["raw_scan_stop"], "");
        assert_eq!(wm["sweep"]["at"], NOW);
        assert_eq!(wm["sweep"]["empty"], true);

        // When allow_backfill disables deferral, stale cursor CAS still sets watermark_updated so
        // step() re-reads the fresh generation before sweep().
        let (reads, cas, wm) = run(
            json!({
                "key": WM_KEY,
                "raw_sources": {},
                "raw_scan": "raw/request/year=2027/month=01/day=15/hour=07/minute=59/a.zst",
                "raw_scan_stop": "raw/request/year=2027/month=01/day=15/hour=07/minute=59/z.zst",
                "raw_scan_due": false,
                "sweep": { "at": NOW - SWEEP_INTERVAL_S },
            }),
            32,
            true,
        );
        assert_eq!((reads, cas), (2, 2));
        assert_eq!(wm["raw_scan"], "");
        assert_eq!(wm["sweep"]["at"], NOW);

        // When raw_scan_due=true and recent_candidates skips for low budget, step() keeps
        // more_pending=true and does not re-read WATERMARK_KEY.
        let (reads, cas, wm) = run(
            json!({
                "key": WM_KEY,
                "raw_sources": {},
                "raw_scan_due": true,
                "sweep": { "at": NOW - SWEEP_INTERVAL_S },
            }),
            12,
            false,
        );
        assert_eq!((reads, cas), (1, 0));
        assert_eq!(wm["raw_scan_due"], true);
        assert_eq!(wm["sweep"]["at"], NOW - SWEEP_INTERVAL_S);

        // When raw_scan_due=true and the recent cursor is already past stop (after >= ceiling),
        // the clear folds into the empty sweep (1 read, 1 CAS).
        let (reads, cas, wm) = run(
            json!({
                "key": WM_KEY,
                "raw_sources": {},
                "raw_scan": "raw/request/year=2027/month=01/day=15/hour=08/minute=00/z.zst",
                "raw_scan_stop": "raw/request/year=2027/month=01/day=15/hour=08/minute=00/a.zst",
                "raw_scan_due": true,
                "sweep": { "at": NOW - SWEEP_INTERVAL_S },
            }),
            32,
            false,
        );
        assert_eq!((reads, cas), (1, 1));
        assert_eq!(wm["raw_scan"], "");
        assert_eq!(wm["raw_scan_stop"], "");
        assert_eq!(wm["raw_scan_due"], false);
        assert_eq!(wm["sweep"]["at"], NOW);
        assert_eq!(wm["sweep"]["empty"], true);

        // flush_recent_clear persists a deferred clear when sweep() did not run.
        let rt = ClearRt {
            kv: RefCell::new(BTreeMap::from([(
                super::super::WATERMARK_KEY.to_owned(),
                Record {
                    generation: "1".into(),
                    value: json!({
                        "key": WM_KEY,
                        "raw_sources": {},
                        "raw_scan": "cursor",
                        "raw_scan_stop": "stop",
                        "raw_scan_due": true,
                    }),
                },
            )])),
            wm_reads: Cell::new(0),
            wm_cas: Cell::new(0),
            remaining: Cell::new(32),
        };
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let options = Options {
            sweep: true,
            ..Options::request(&rt)
        };
        let mut report = Report::default();
        let mut ctx = Ctx {
            store: &store,
            buffer: &buffer,
            options: &options,
            report: &mut report,
            extras_sent: false,
            schema_hash: schema.hash().to_owned(),
            custom: schema.custom().to_vec(),
            plan_key: super::super::plan_key(&options.stream),
            watermark_key: super::super::watermark_key(&options.stream),
            watermark_updated: false,
            pending_recent_clear: Some(true),
            vcpu_start: 0,
        };
        let wm_rec = rt.kv.borrow()[super::super::WATERMARK_KEY].clone();
        flush_recent_clear(&mut ctx, Some(&wm_rec)).unwrap();
        let out = &rt.kv.borrow()[super::super::WATERMARK_KEY].value;
        assert_eq!(rt.wm_cas.get(), 1);
        assert!(ctx.pending_recent_clear.is_none());
        assert!(ctx.watermark_updated);
        assert_eq!(out["raw_scan"], "");
        assert_eq!(out["raw_scan_stop"], "");
        assert_eq!(out["raw_scan_due"], false);
    }

    #[test]
    fn plan_backfill_reports_observed_state_and_guards_cas_failure() {
        use std::cell::{Cell, RefCell};

        struct BackfillRt {
            kv: RefCell<BTreeMap<String, Record>>,
            bf_reads: Cell<u32>,
            fail_bf_cas: Cell<bool>,
            truncate_backfill_list: Cell<bool>,
            list_calls: Cell<u32>,
            remaining: Cell<u32>,
        }
        impl crate::setup::SetupStores for BackfillRt {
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
        impl Runtime for BackfillRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([4; 32])
            }
            fn now(&self) -> u64 {
                1_800_000_000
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
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key == super::super::BACKFILL_KEY {
                    self.bf_reads.set(self.bf_reads.get() + 1);
                }
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                if key == super::super::BACKFILL_KEY && self.fail_bf_cas.get() {
                    return Ok(false);
                }
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|r| r.generation.as_str()) != generation {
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
            fn admin_fos(
                &self,
                _request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                let call = self.list_calls.get() + 1;
                self.list_calls.set(call);
                let body = if call >= 2 && self.truncate_backfill_list.get() {
                    "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken></ListBucketResult>"
                } else {
                    "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                };
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: body.as_bytes().to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let service: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
            "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
            "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
            "owner": "o", "bucket_adopted": false, "bucket_checked": false,
            "last_activated_version": null, "last_reconcile": null, "pending_job_id": null,
            "rum": {"enabled": false}
        }))
        .unwrap();
        let buffer = LogBuffer::new("svc", "t1");
        let running = |status: &str| {
            serde_json::to_value(super::super::BackfillJob {
                status: status.into(),
                actor: "admin".into(),
                started_at: 1_800_000_000,
                updated_at: 1_800_000_000,
                ..Default::default()
            })
            .unwrap()
        };
        let run = |bf: Option<Value>,
                   allow_backfill: bool,
                   fail_bf_cas: bool,
                   truncated: bool,
                   remaining: u32| {
            let mut kv = BTreeMap::new();
            if let Some(value) = bf {
                kv.insert(
                    super::super::BACKFILL_KEY.to_owned(),
                    Record {
                        generation: "1".into(),
                        value,
                    },
                );
            }
            let rt = BackfillRt {
                kv: RefCell::new(kv),
                bf_reads: Cell::new(0),
                fail_bf_cas: Cell::new(fail_bf_cas),
                truncate_backfill_list: Cell::new(truncated),
                list_calls: Cell::new(0),
                remaining: Cell::new(remaining),
            };
            let options = Options {
                allow_backfill,
                ..Options::request(&rt)
            };
            let report =
                coordinate(&rt, &service, "ak", "sk", Instant::now(), &buffer, &options).unwrap();
            (rt.bf_reads.get(), report.backfill_active)
        };

        assert_eq!(run(None, false, false, false, 32), (0, None));
        assert_eq!(run(None, true, false, false, 32), (1, Some(false)));
        assert_eq!(
            run(Some(json!("corrupt")), true, false, false, 32),
            (1, Some(false))
        );
        assert_eq!(
            run(Some(running("complete")), true, false, false, 32),
            (1, Some(false))
        );
        assert_eq!(
            run(Some(running("running")), true, false, false, 32),
            (1, Some(false))
        );
        assert_eq!(
            run(Some(running("running")), true, true, false, 32),
            (1, Some(true))
        );
        assert_eq!(
            run(Some(running("running")), true, false, true, 32),
            (1, Some(true))
        );
        assert_eq!(
            run(
                Some(running("running")),
                true,
                false,
                false,
                TICK_RESERVE + 4
            ),
            (0, None)
        );
    }

    #[test]
    fn valid_result_accepts_strong_multipart_and_empty_output_etags() {
        let plan = Plan {
            plan_id: "p1".into(),
            attempt: 1,
            stream: "request".into(),
            table: "request".into(),
            window_s: 60,
            ..Plan::default()
        };
        let scope = "svc1/";
        let processed = format!("{scope}processed/request/");
        let raw_key = format!("{scope}raw/a.gz");
        let tok = worker::run_token(&plan.plan_id, "s0");
        let out_key = format!(
            "{processed}year=2026/month=12/day=29/hour=06/window=1798524000-1798524060-{tok}-n10.parquet"
        );
        let sum_key = format!(
            "{}year=2026/month=12/day=29/hour=06/summary=1798524000-1798524060-{tok}-n10.parquet",
            summary::summary_prefix(scope, &plan.table)
        );
        let md5 = "0123456789abcdef0123456789abcdef";
        let make_result = |out_md5: &str, sum_md5: &str| ShardResult {
            attempt: 1,
            segment: None,
            manifest: worker::manifest_key(scope, &plan.plan_id, "s0"),
            outputs: vec![worker::Output {
                key: out_key.clone(),
                rows: 10,
                bytes: 100,
                md5: out_md5.into(),
                metadata: None,
                footer_len: None,
            }],
            objects: vec![worker::ObjectResult {
                key: raw_key.clone(),
                outputs: vec![worker::Output {
                    key: out_key.clone(),
                    rows: 10,
                    bytes: 100,
                    md5: String::new(),
                    metadata: None,
                    footer_len: None,
                }],
                ..Default::default()
            }],
            summaries: vec![worker::Output {
                key: sum_key.clone(),
                rows: 10,
                bytes: 50,
                md5: sum_md5.into(),
                metadata: None,
                footer_len: None,
            }],
            ..Default::default()
        };
        let keys = vec![raw_key.clone()];

        assert!(valid_result(
            &plan,
            "s0",
            &keys,
            &make_result(md5, md5),
            &processed,
            scope
        ));
        assert!(valid_result(
            &plan,
            "s0",
            &keys,
            &make_result(&format!("{md5}-2"), md5),
            &processed,
            scope
        ));
        assert!(valid_result(
            &plan,
            "s0",
            &keys,
            &make_result("", md5),
            &processed,
            scope
        ));
        for bad in [
            format!("W/\"{md5}-2\""),
            "not-an-etag".into(),
            format!("{md5}-0"),
            format!("{md5}-10001"),
        ] {
            assert!(
                !valid_result(
                    &plan,
                    "s0",
                    &keys,
                    &make_result(&bad, md5),
                    &processed,
                    scope
                ),
                "expected rejection for output etag {bad}"
            );
        }
        assert!(!valid_result(
            &plan,
            "s0",
            &keys,
            &make_result(md5, &format!("{md5}-2")),
            &processed,
            scope
        ));
        assert!(!valid_result(
            &plan,
            "s0",
            &keys,
            &make_result(md5, ""),
            &processed,
            scope
        ));
    }
}
