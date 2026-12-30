//! Worker side of ingest fan-out (`POST /_internal/ingest` on the peer worker service).
//!
//! One request converts one shard: at most [`SHARD_MAX_OBJECTS`] raw objects of one plan. The
//! worker reads raw objects through the CDN, converts them all in memory, and only then decides
//! whether its window PUTs fit the 32-call budget; if not, or once the batch's decompressed bytes
//! or the sandbox's heap near their limits, it answers `split` before any write. Otherwise it
//! PUTs an intent manifest naming every output key, then one Parquet file per grid window, each
//! sent with `Content-MD5`, verified by `ETag == MD5` and dropped before the next window is
//! encoded. The budget's spare call buys one retry of a GET or PUT that met a 5xx, 429 or
//! `SlowDown`. It writes no KV, emits no telemetry of its own (its FOS usage rows go back in the
//! response) and never dispatches further, so it uses no Core Cache operations.

use super::compaction::PART_BYTES;
use super::coordinator::WORKER_LEASE_MARGIN_S;
use super::{
    cmcd_summary, convert, load,
    storage::{Retry, Store, WALL_STOP},
    summary, Full, Loaded, Outcome, BATCH_FULL, MAX_BATCH_DECOMPRESSED_BYTES, SEGMENT_NEEDED,
};
use crate::{admin::Service, auth::settings::UsageLogging, http, shell::Runtime};
use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

pub const PATH: &str = "/_internal/ingest";
/// Segment shards use their own path, so a worker release without segments answers 404 before
/// any write instead of converting the whole object.
pub const RANGE_PATH: &str = "/_internal/ingest-range";
/// Largest decompressed segment a shard may ask for.
pub const MAX_SEGMENT_BYTES: u64 = 24 * 1024 * 1024;
/// A relay execution on the worker service forwards shard requests to the main service, its
/// peer, so one coordinator call reaches several shard workers.
pub const RELAY_PATH: &str = "/_internal/relay";
pub const MAX_RELAY_SHARDS: usize = 16;
/// Largest relay request body, below the 64 KiB request body the services read.
pub const RELAY_BODY_LIMIT: usize = 60_000;
/// A relay answers this long before its caller's deadline; relayed shards stop this much earlier.
pub const RELAY_MARGIN: Duration = Duration::from_secs(2);
pub const SHARD_MAX_OBJECTS: usize = 26;
/// Calls one worker execution may make (the platform per-execution backend limit).
pub const WORKER_CALLS: usize = 32;
/// Secret Store reads use Fastly's separate per-request secret quota, not the 32 backend calls.
pub const WORKER_SECRET_READS: usize = 0;
/// The worker starts no new GET or PUT this long after receiving the request.
pub const WORKER_STOP: Duration = Duration::from_secs(28);
/// Stop decompressing or skipping a segment prefix once this much worker vCPU is spent.
pub const VCPU_STOP_MS: u64 = super::coordinator::VCPU_STOP_MS;
pub const SAMPLE_BYTES: usize = 512;
/// A shard splits once the sandbox uses this much memory after a load:
/// encoding a window still needs room for its sorted copy and file under the 128 MiB limit.
pub const HEAP_SPLIT_MIB: u32 = 80;
/// Cumulative Arrow RecordBatch array memory budget across loaded objects in a multi-object shard.
pub const MAX_BATCH_ARROW_BYTES: usize = 48 * 1024 * 1024;
/// Maximum speculative raw GETs kept in flight ahead of the key currently being decoded.
const RAW_PREFETCH_AHEAD: usize = 3;
/// Calls kept free before prefetching raw GETs: manifest PUT, spare retry, and one window+summary pair.
const RAW_PREFETCH_RESERVE: u32 = 4;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardRequest {
    pub service_id: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub plan_id: String,
    pub shard: String,
    pub attempt: u32,
    pub stream: String,
    pub table: String,
    pub schema: String,
    /// The plan's custom columns; with the catalog they must hash to `schema`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub custom: Vec<convert::CustomColumn>,
    pub window_s: i64,
    pub keys: Vec<String>,
    /// Milliseconds after receipt when the worker must stop starting GETs and PUTs.
    pub stop_ms: u64,
    /// The plan lease this attempt runs under (unix seconds). No PUT starts within
    /// `WORKER_LEASE_MARGIN_S` of it, so an abandon that waits out the lease never races a write.
    #[serde(default)]
    pub lease_until: u64,
    /// The plan's frozen creation time (unix seconds). Rows with no usable timestamp in an
    /// object whose key carries no minute are routed by it, so every attempt writes the same keys.
    #[serde(default)]
    pub created_at: u64,
    /// The decompressed range of the shard's one object; absent for whole objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<convert::Segment>,
    /// Segment size the coordinator cuts objects into; 0 when segmenting is off. A lone whole
    /// object or open segment decompressing past twice this answers `segment` with its length.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub segment_bytes: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Output {
    pub key: String,
    pub rows: u64,
    pub bytes: u64,
    #[serde(default)]
    pub md5: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<super::file_metadata::Metadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footer_len: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectResult {
    pub key: String,
    pub gz_size: u64,
    /// `converted`, `failed` or `quarantined`.
    pub status: String,
    #[serde(default)]
    pub reason: Option<String>,
    pub rows: u64,
    pub lines_read: u64,
    pub bad_lines: u64,
    #[serde(default)]
    pub bad_sample: Option<String>,
    #[serde(default)]
    pub outputs: Vec<Output>,
    /// Decompressed bytes read; with `gz_size` it gives the install's real compression ratio. For a
    /// segment it is how far the read reached, so the largest segment value is the whole object.
    #[serde(default)]
    pub decompressed: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardResult {
    pub attempt: u32,
    pub manifest: String,
    /// Stored size of `manifest`, so its delete can record the bytes it was billed for.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub manifest_bytes: u64,
    pub outputs: Vec<Output>,
    pub objects: Vec<ObjectResult>,
    /// One `summary::summary_key` per window in `outputs`.
    #[serde(default)]
    pub summaries: Vec<Output>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<convert::Segment>,
}

pub const DEFAULT_PUTS_PER_WINDOW: usize = 2;
pub const CMCD_PUTS_PER_WINDOW: usize = 3;

/// PUT budget left to a shard of `keys` objects after one GET per object, the manifest PUT and
/// one spare call (for one retry).
pub(super) fn put_budget(keys: usize) -> usize {
    WORKER_CALLS.saturating_sub(WORKER_SECRET_READS + keys + 2)
}

/// Distinct windows a shard of `keys` objects may write at `puts_per_window` PUTs per window.
pub fn window_room_for(keys: usize, puts_per_window: usize) -> usize {
    put_budget(keys) / puts_per_window.max(1)
}

/// Distinct windows a shard of `keys` objects may write: what is left of the worker's budget after
/// one GET per object, the manifest PUT and one spare call (for one retry), at two PUTs (window
/// file and summary) per window.
pub fn window_room(keys: usize) -> usize {
    window_room_for(keys, DEFAULT_PUTS_PER_WINDOW)
}

// Window children keep the same raw key and byte range. Their immutable IDs
// identify disjoint halves of the ordered window starts, even on retries.
pub(super) const WINDOW_SUFFIXES: [&str; 2] = ["w0", "w1"];

pub(super) fn window_half(id: &str) -> Option<usize> {
    WINDOW_SUFFIXES
        .iter()
        .position(|suffix| id.ends_with(suffix))
}

pub fn run_token(plan_id: &str, shard: &str) -> String {
    format!("{plan_id}s{shard}")
}

pub fn manifest_key(scope: &str, plan_id: &str, shard: &str) -> String {
    format!("{scope}processed/_inflight/{plan_id}/{shard}.json")
}

pub(crate) fn authorized<R: Runtime>(runtime: &R, request: &http::Request) -> bool {
    let Some(secret) = runtime
        .secret("worker_secret")
        .ok()
        .flatten()
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    let Some(given) = request.header("x-fla-worker-key").filter(|v| !v.is_empty()) else {
        return false;
    };
    compute_common::crypto::constant_time_secret_eq(given, &secret)
}

fn lower_word(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && value.bytes().all(|b| b.is_ascii_lowercase())
}

fn valid(request: &ShardRequest) -> bool {
    let raw = format!("{}raw/{}/", request.prefix, request.stream);
    !request.service_id.is_empty()
        && request.service_id.len() <= 64
        && request
            .service_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric())
        && crate::catalog::is_valid_fos_region(request.region.as_str())
        && crate::admin::valid_bucket(&request.bucket)
        && super::retention::safe_scope(&request.prefix)
        && lower_word(&request.stream, 16)
        && lower_word(&request.table, 16)
        && request.plan_id.len() == 12
        && request.plan_id.bytes().all(|b| b.is_ascii_hexdigit())
        && !request.shard.is_empty()
        && request.shard.len() <= 16
        && request
            .shard
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase())
        && (1..=3600).contains(&request.window_s)
        && (1..=SHARD_MAX_OBJECTS).contains(&request.keys.len())
        && (window_half(&request.shard).is_none() || request.keys.len() == 1)
        && request.segment_bytes <= MAX_SEGMENT_BYTES
        && request.segment.is_none_or(|segment| {
            request.keys.len() == 1
                && request.stream != super::rum::STREAM
                && segment.end.is_none_or(|end| end > segment.start)
        })
        && request.keys.iter().all(|key| {
            key.len() <= 1024
                && key.starts_with(&raw)
                && super::is_raw_key(key)
                && !key.contains("//")
                && !key.chars().any(char::is_control)
                && key.split('/').all(|part| part != ".." && part != ".")
        })
}

/// A minimal service record for worker-side FOS access, with the provisioned credential refs.
pub(crate) fn worker_service(
    service_id: &str,
    region: &str,
    bucket: &str,
    prefix: &str,
) -> Result<Service, String> {
    serde_json::from_value(json!({
        "service_id": service_id, "name": "worker", "status": "active",
        "created_at": 0, "updated_at": 0, "config_version": 0, "logging_enabled": true,
        "logging_endpoint_name": "", "log_period": 60, "sample_rate": 1, "edge_only": false,
        "custom_condition": "", "fos_bucket": bucket, "fos_prefix": prefix,
        "fos_region": region, "fos_endpoint": "", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "", "fos_access_key_ref": format!("fos_ak.{service_id}"),
        "fos_secret_key_ref": format!("fos_sk.{service_id}"), "owner": "",
        "bucket_adopted": true, "bucket_checked": true, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .map_err(|_| "worker_service_invalid".into())
}

fn truncate(sample: &str) -> String {
    compute_common::str::truncate_utf8(sample, SAMPLE_BYTES).to_owned()
}

#[derive(Deserialize)]
struct RelayRequest {
    deadline_ms: u64,
    requests: Vec<(String, Value)>,
}

/// Forwards 2..=`MAX_RELAY_SHARDS` shard requests to the peer service and answers
/// `{status: "ok", replies: [{reply} | {error}]}` in request order once all answered or
/// `RELAY_MARGIN` before `deadline_ms`.
pub fn handle_worker_relay<R: Runtime>(runtime: &R, request: &http::Request) -> http::Response {
    let started = std::time::Instant::now();
    let calls_at_start = runtime.admin_remaining_calls();
    let deny = |status: u16, text: &'static str| http::Response::new(status, text).private();
    if !authorized(runtime, request) {
        return deny(403, "Forbidden");
    }
    let Ok(relay) = request.json::<RelayRequest>() else {
        return deny(400, "Invalid request");
    };
    if request.body.len() > RELAY_BODY_LIMIT
        || !(2..=MAX_RELAY_SHARDS).contains(&relay.requests.len())
        || relay.deadline_ms > super::coordinator::DRAIN_AT.as_millis() as u64
        || relay
            .requests
            .iter()
            .any(|(path, body)| (path != PATH && path != RANGE_PATH) || !body.is_object())
    {
        return deny(400, "Invalid request");
    }
    let deadline = Duration::from_millis(relay.deadline_ms).saturating_sub(RELAY_MARGIN);
    let replies: Vec<Value> = runtime
        .worker_dispatch(&relay.requests, deadline)
        .into_iter()
        .map(|reply| match reply {
            Ok(reply) => json!({"reply": reply}),
            Err(error) => json!({"error": error}),
        })
        .collect();
    let metrics = crate::telemetry::execution::ExecutionMetrics::snapshot(runtime, started);
    let body = json!({
        "status": "ok",
        "replies": replies,
        "calls": calls_at_start.saturating_sub(runtime.admin_remaining_calls()),
        "vcpu_ms": metrics.vcpu_ms,
        "duration_ms": started.elapsed().as_millis() as u64,
        "heap_mib": runtime.heap_mib(),
        "worker_requests": runtime.worker_requests(),
        "execution_metrics": metrics,
    });
    http::Response::json(200, &body)
}

/// A maintenance worker's reply: its outcome and the calls, KV ops, usage rows and compute it spent.
pub(crate) fn worker_reply<R: Runtime>(
    runtime: &R,
    calls_at_start: u32,
    started: std::time::Instant,
    mut value: Value,
) -> http::Response {
    value["calls"] = calls_at_start
        .saturating_sub(runtime.admin_remaining_calls())
        .into();
    value["kv_ops"] = runtime.kv_ops().into();
    value["kv_class_a"] = runtime.kv_class_a_ops().into();
    value["kv_class_b"] = runtime.kv_class_b_ops().into();
    value["duration_ms"] = (started.elapsed().as_millis() as u64).into();
    value["heap_mib"] = runtime.heap_mib().into();
    if let Some(usage) = runtime.usage_agg() {
        value["usage"] = usage.drain_rows(&UsageLogging::default()).into();
    }
    let metrics = crate::telemetry::execution::ExecutionMetrics::snapshot(runtime, started);
    value["vcpu_ms"] = metrics.vcpu_ms.into();
    value["execution_metrics"] = json!(metrics);
    http::Response::json(200, &value)
}

/// Converts one shard, or reports the subdivision needed before any output is written.
pub fn handle_worker_ingest<R: Runtime>(runtime: &R, request: &http::Request) -> http::Response {
    let started = std::time::Instant::now();
    let calls_at_start = runtime.admin_remaining_calls();
    let deny = |status: u16, text: &'static str| http::Response::new(status, text).private();
    if !authorized(runtime, request) {
        return deny(403, "Forbidden");
    }
    #[derive(Deserialize)]
    struct Work {
        #[serde(flatten)]
        shard: ShardRequest,
        window_split: Option<i64>,
    }
    let parsed = if request.path == PATH {
        let Ok(value) = request.json::<Value>() else {
            return deny(400, "Invalid request");
        };
        match value["maintenance"].as_str() {
            Some("source_index") => {
                return super::source_index::handle_authorized_worker(runtime, request, started);
            }
            Some("request_compact" | "rum_compact") => {
                return super::compaction::handle_authorized_worker(runtime, request, started);
            }
            Some("summary_bundle") => {
                return super::bundle::handle_authorized_worker(runtime, request, started);
            }
            Some("billing_rollup") => {
                return crate::telemetry::billing_rollup::handle_authorized_worker(
                    runtime, request, started,
                );
            }
            Some("fos_billing_rollup") => {
                return crate::telemetry::fos_billing_rollup::handle_authorized_worker(
                    runtime, request, started,
                );
            }
            _ => serde_json::from_value::<Work>(value).ok(),
        }
    } else {
        request.json::<Work>().ok()
    };
    let Some(Work {
        shard,
        window_split,
    }) = parsed
    else {
        return deny(400, "Invalid request");
    };
    if !valid(&shard) || shard.segment.is_some() != (request.path == RANGE_PATH) {
        return deny(400, "Invalid request");
    }
    let summary_vcpu = std::cell::Cell::new(0u64);
    let reply = |mut body: Value| {
        if let Some(usage) = runtime.usage_agg() {
            body["usage"] = usage.drain_rows(&UsageLogging::default()).into();
        }
        body["calls"] = calls_at_start
            .saturating_sub(runtime.admin_remaining_calls())
            .into();
        body["summary_vcpu_ms"] = summary_vcpu.get().into();
        body["duration_ms"] = (started.elapsed().as_millis() as u64).into();
        body["heap_mib"] = runtime.heap_mib().into();
        body["kv_ops"] = runtime.kv_ops().into();
        body["cache_lookups"] = runtime.cache_lookups().into();
        body["cache_replaces"] = runtime.cache_replaces().into();
        body["purges"] = runtime.purges().into();
        let mut metrics = crate::telemetry::execution::ExecutionMetrics::snapshot(runtime, started);
        metrics.summary_vcpu_ms = metrics.vcpu_ms.map(|_| summary_vcpu.get());
        body["vcpu_ms"] = metrics.vcpu_ms.into();
        body["execution_metrics"] = json!(metrics);
        http::Response::json(200, &body)
    };
    let rum = shard.stream == super::rum::STREAM;
    let schema = convert::RequestSchema::new(shard.custom.clone());
    let expected = if rum {
        super::rum::schema_hash()
    } else {
        schema.hash()
    };
    if shard.schema != expected || (rum && !shard.custom.is_empty()) {
        return reply(json!({"status": "schema_mismatch", "schema": expected}));
    }
    let dataset = if rum {
        super::Dataset::Rum {
            service_id: &shard.service_id,
        }
    } else {
        super::Dataset::Request(&schema)
    };
    let Ok(service) = worker_service(
        &shard.service_id,
        &shard.region,
        &shard.bucket,
        &shard.prefix,
    ) else {
        return deny(400, "Invalid request");
    };
    // `fos_sk.<sid>` holds the provisioning envelope; this unwraps it like every other reader.
    let (Some((access, secret)), Ok(Some(cdn_key))) = (
        crate::admin::fos_credentials(runtime, &service),
        runtime.secret("cdn_key"),
    ) else {
        return deny(503, "Credentials unavailable");
    };
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("worker:ingest");
    }
    let store = Store {
        runtime,
        service: &service,
        access_key: access,
        secret_key: secret,
        started,
        vcpu_start: 0,
    };
    let stop = WORKER_STOP
        .min(Duration::from_millis(shard.stop_ms))
        .min(WALL_STOP);
    match convert_shard(
        &store,
        &cdn_key,
        &shard,
        &dataset,
        stop,
        &summary_vcpu,
        window_split,
    ) {
        Ok(Done::Written(result)) => reply(json!({"status": "ok", "result": result})),
        Ok(Done::Split) => reply(json!({"status": "split"})),
        Ok(Done::Windows(split)) => reply(json!({"status": "windows", "window_split": split})),
        Ok(Done::Segment(total)) => reply(json!({"status": "segment", "total": total})),
        Err(error) => reply(json!({"status": "error", "error": error})),
    }
}

enum Done {
    Written(ShardResult),
    Split,
    Windows(i64),
    /// The exclusive end of a closed range or measured length of a whole object or tail.
    Segment(u64),
}

fn convert_shard<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    shard: &ShardRequest,
    dataset: &super::Dataset<'_>,
    stop: Duration,
    summary_vcpu: &std::cell::Cell<u64>,
    window_split: Option<i64>,
) -> Result<Done, String> {
    let runtime = store.runtime;
    let raw_prefix = format!("{}raw/{}/", shard.prefix, shard.stream);
    let processed = format!("{}processed/{}/", shard.prefix, shard.table);
    // Request windows write a file and its summary; RUM windows write up to one file per table.
    let rum = matches!(dataset, super::Dataset::Rum { .. });
    let tables = if rum {
        vec![
            format!("{processed}{}/", super::rum::VITALS),
            format!("{processed}{}/", super::rum::ERRORS),
        ]
    } else {
        vec![processed]
    };
    let summaries = summary::summary_prefix(&shard.prefix, &shard.table);
    let cmcd_summaries = cmcd_summary::cmcd_summary_prefix(&shard.prefix, &shard.table);
    let mut loaded: Vec<Loaded> = Vec::new();
    let mut decompressed = 0u64;
    let mut arrow_bytes = 0usize;
    let planned_at = match shard.created_at {
        0 => runtime.now(),
        at => at,
    };
    let retry = Retry::new(1, stop);
    let vcpu_start = runtime.vcpu_ms();
    let stop_decompress = || {
        runtime.admin_elapsed(store.started) >= stop
            || runtime.vcpu_ms().saturating_sub(vcpu_start) >= VCPU_STOP_MS
    };
    let segmenting = shard.segment_bytes > 0 && !rum;
    let segment = shard.segment.unwrap_or(convert::Segment::WHOLE);
    let half = window_half(&shard.shard);
    let assigned = match (half, window_split) {
        (None, None) => i64::MIN..i64::MAX,
        (Some(0), Some(at)) => i64::MIN..at,
        (Some(1), Some(at)) => at..i64::MAX,
        _ => return Err("worker_window_split_invalid".into()),
    };
    let full = match (segmenting, shard.keys.len()) {
        (true, 1) if segment.end.is_none() => Full::Measure,
        (true, 1) | (false, _) => Full::Hold,
        (true, _) => Full::Split,
    };
    let _release_unread = {
        struct ReleaseUnread<'a, R: Runtime>(&'a R);
        impl<R: Runtime> Drop for ReleaseUnread<'_, R> {
            fn drop(&mut self) {
                self.0.release_unread();
            }
        }
        ReleaseUnread(runtime)
    };
    for index in 0..shard.keys.len() {
        if runtime.admin_elapsed(store.started) >= stop {
            return Err("worker_wall".into());
        }
        // Nothing held yet: a lone object may use the whole per-object cap.
        let room = match decompressed {
            0 if segmenting && full != Full::Hold => {
                convert::MAX_DECOMPRESSED_BYTES.min(shard.segment_bytes.saturating_mul(2))
            }
            0 => convert::MAX_DECOMPRESSED_BYTES,
            held => MAX_BATCH_DECOMPRESSED_BYTES.saturating_sub(held),
        };
        let remaining = &shard.keys[index..];
        let ahead = if shard.keys.len() > 1 && !segmenting {
            let unread = runtime.admin_unread(&store.service.service_id);
            let unread_in_remaining = remaining
                .iter()
                .filter(|k| unread.contains_key(k.as_str()))
                .count();
            prefetch_ahead(
                remaining.len(),
                runtime.admin_remaining_calls(),
                unread_in_remaining,
                decompressed,
                arrow_bytes,
                runtime.heap_mib(),
            )
        } else {
            0
        };
        let item = load_shard_key(
            store,
            cdn_key,
            &raw_prefix,
            remaining,
            ahead,
            shard.window_s,
            planned_at,
            room,
            &retry,
            dataset,
            segment,
            full,
            &stop_decompress,
            assigned.clone(),
        )?;
        if matches!(item.outcome, Outcome::Failed(BATCH_FULL)) {
            return Ok(Done::Split);
        }
        if matches!(item.outcome, Outcome::Failed(SEGMENT_NEEDED)) {
            return Ok(Done::Segment(item.decompressed));
        }
        decompressed += item.decompressed;
        if let Outcome::Rows(rows) = &item.outcome {
            arrow_bytes = arrow_bytes.saturating_add(
                rows.windows
                    .values()
                    .chain(rows.errors.values())
                    .map(|batch| batch.get_array_memory_size())
                    .sum::<usize>(),
            );
        }
        loaded.push(item);
        if arrow_bytes > MAX_BATCH_ARROW_BYTES
            || runtime.heap_mib().is_some_and(|mib| mib >= HEAP_SPLIT_MIB)
        {
            if shard.keys.len() > 1 {
                return Ok(Done::Split);
            }
            if segmenting && half.is_none() && decompressed > 0 {
                // Lines can straddle a cut. A closed range must keep its planned endpoint,
                // not the offset of the last newline the decoder consumed.
                let end = segment
                    .end
                    .unwrap_or_else(|| segment.start.saturating_add(decompressed));
                if end.saturating_sub(segment.start) > super::coordinator::MIN_SEGMENT_BYTES {
                    return Ok(Done::Segment(end));
                }
            }
        }
    }
    drop(_release_unread);
    // Each window owns its batches, so they are freed as soon as its files are written.
    // Keyed by (table, window start).
    let mut by_window: BTreeMap<(usize, i64), Vec<RecordBatch>> = BTreeMap::new();
    let mut object_windows: Vec<Vec<((usize, i64), u64)>> = Vec::with_capacity(loaded.len());
    for item in &mut loaded {
        let mut windows = Vec::new();
        if let Outcome::Rows(rows) = &mut item.outcome {
            if half == Some(1) {
                rows.lines_read = 0;
                rows.bad_lines = 0;
                rows.bad_sample = None;
            }
            let tabled = std::mem::take(&mut rows.windows)
                .into_iter()
                .map(|(start, batch)| ((0, start), batch))
                .chain(
                    std::mem::take(&mut rows.errors)
                        .into_iter()
                        .map(|(start, batch)| ((1, start), batch)),
                );
            for (at, batch) in tabled {
                windows.push((at, batch.num_rows() as u64));
                by_window.entry(at).or_default().push(batch);
            }
        }
        object_windows.push(windows);
    }
    let rum_summaries = super::rum_summary::prefix(&shard.prefix);
    // `window_room` counts two PUTs per window; a RUM window writes data files plus one summary,
    // and a CMCD-bearing request window adds a third PUT for `cmcd_summary`.
    let mut rum_window_rows: BTreeMap<i64, u64> = BTreeMap::new();
    let mut cmcd_windows: std::collections::BTreeSet<(usize, i64)> =
        std::collections::BTreeSet::new();
    let mut cmcd_refs: Vec<&RecordBatch> = Vec::new();
    let mut total_puts: usize = 0;
    for (&(table, start), batches) in &by_window {
        if rum {
            let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
            *rum_window_rows.entry(start).or_default() += rows;
            total_puts += 1;
        } else {
            cmcd_refs.clear();
            cmcd_refs.extend(batches.iter());
            let has_cmcd = cmcd_summary::batches_have_cmcd(&cmcd_refs);
            if has_cmcd {
                cmcd_windows.insert((table, start));
            }
            total_puts += 2 + usize::from(has_cmcd);
        }
    }
    drop(cmcd_refs);
    if rum {
        total_puts += rum_window_rows.len();
    }
    // Compare total PUTs against the exact remaining PUT budget: a request window takes two PUTs
    // (three when CMCD-bearing), and a RUM window writes one Parquet file per table plus a shared
    // summary.
    let starts: std::collections::BTreeSet<i64> = by_window.keys().map(|&(_, s)| s).collect();
    if total_puts > put_budget(shard.keys.len() + retry.used() as usize) {
        return Ok(if shard.keys.len() == 1 {
            // Partition distinct starts, not tables: both RUM tables share a summary.
            Done::Windows(
                *starts
                    .iter()
                    .nth(starts.len() / 2)
                    .ok_or("worker_windows_empty")?,
            )
        } else {
            Done::Split
        });
    }
    let token = run_token(&shard.plan_id, &shard.shard);
    let mut keys = BTreeMap::new();
    for (&(table, start), batches) in &by_window {
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let end = start + shard.window_s;
        let key = super::processed_key(&tables[table], start, end, &token, rows);
        let summary = (!rum).then(|| summary::summary_key(&summaries, start, end, &token, rows));
        let cmcd = (!rum && cmcd_windows.contains(&(table, start)))
            .then(|| cmcd_summary::cmcd_summary_key(&cmcd_summaries, start, end, &token, rows));
        keys.insert((table, start), (key, summary, cmcd, rows));
    }
    let rum_summary_keys: BTreeMap<i64, (String, u64)> = rum_window_rows
        .into_iter()
        .map(|(start, rows)| {
            let end = start + shard.window_s;
            let key = super::rum_summary::key(&rum_summaries, start, end, &token, rows);
            (start, (key, rows))
        })
        .collect();
    let manifest = manifest_key(&shard.prefix, &shard.plan_id, &shard.shard);
    let intent = json!({
        "plan_id": shard.plan_id, "shard": shard.shard, "attempt": shard.attempt,
        "keys": keys
            .values()
            .flat_map(|(key, summary, cmcd, _)| std::iter::once(key).chain(summary).chain(cmcd))
            .chain(rum_summary_keys.values().map(|(key, _)| key))
            .collect::<Vec<_>>(),
    });
    let may_put = || {
        if runtime.admin_elapsed(store.started) >= stop {
            return Err("worker_wall".to_string());
        }
        if shard.lease_until > 0 && runtime.now() + WORKER_LEASE_MARGIN_S >= shard.lease_until {
            return Err("worker_lease_expired".to_string());
        }
        Ok(())
    };
    may_put()?;
    let intent = intent.to_string().into_bytes();
    let manifest_bytes = intent.len() as u64;
    store.put_verified_retrying(&manifest, intent, Some(&retry))?;
    let mut outputs = BTreeMap::new();
    let mut summary_outputs = Vec::new();
    let mut remaining_puts = total_puts;
    for window_start in starts {
        let mut vitals_batches = Vec::new();
        let mut errors_batches = Vec::new();
        for table in 0..tables.len() {
            let Some(batches) = by_window.remove(&(table, window_start)) else {
                continue;
            };
            let batch_refs: Vec<&RecordBatch> = batches.iter().collect();
            may_put()?;
            let (key, summary_key, cmcd_key, rows) = &keys[&(table, window_start)];
            let (bytes, metadata) = convert::write_parquet_with_metadata(&batch_refs)?;
            let size = bytes.len() as u64;
            let parts = bytes.len().div_ceil(PART_BYTES);
            remaining_puts = remaining_puts.saturating_sub(1);
            let after = remaining_puts + 1;
            let footer_len = super::file_metadata::parquet_footer_len(&bytes);
            let md5 = if parts > 1 && runtime.admin_remaining_calls() as usize >= parts + 2 + after
            {
                put_parts(store, key, bytes, &may_put)?
            } else {
                store.put_verified_retrying(key, bytes, Some(&retry))?
            };
            outputs.insert(
                (table, window_start),
                Output {
                    key: key.clone(),
                    rows: *rows,
                    bytes: size,
                    md5,
                    metadata,
                    footer_len,
                },
            );
            if !rum {
                drop(batch_refs);
                summary_outputs.extend(put_request_summaries(
                    store,
                    batches,
                    window_start,
                    *rows,
                    summary_key.as_deref(),
                    cmcd_key.as_deref(),
                    &retry,
                    summary_vcpu,
                    &mut remaining_puts,
                    &may_put,
                )?);
                continue;
            }
            drop(batch_refs);
            if table == 0 {
                vitals_batches = batches;
            } else {
                errors_batches = batches;
            }
        }
        if let Some((rum_summary_key, rum_rows)) = rum_summary_keys.get(&window_start) {
            may_put()?;
            let vcpu = runtime.vcpu_ms();
            let vitals_refs: Vec<&RecordBatch> = vitals_batches.iter().collect();
            let errors_refs: Vec<&RecordBatch> = errors_batches.iter().collect();
            let bytes = super::rum_summary::write_summary(&vitals_refs, &errors_refs, window_start);
            summary_vcpu.set(summary_vcpu.get() + runtime.vcpu_ms().saturating_sub(vcpu));
            drop(vitals_refs);
            drop(errors_refs);
            drop(vitals_batches);
            drop(errors_batches);
            let bytes = bytes?;
            let size = bytes.len() as u64;
            let footer_len = super::file_metadata::parquet_footer_len(&bytes);
            remaining_puts = remaining_puts.saturating_sub(1);
            let md5 = store.put_verified_retrying(rum_summary_key, bytes, Some(&retry))?;
            summary_outputs.push(Output {
                key: rum_summary_key.clone(),
                rows: *rum_rows,
                bytes: size,
                md5,
                metadata: None,
                footer_len,
            });
        }
    }
    let objects = loaded
        .iter()
        .zip(object_windows)
        .map(|(item, windows)| match &item.outcome {
            Outcome::Rows(rows) => ObjectResult {
                key: item.key.clone(),
                gz_size: item.gz_size,
                status: "converted".into(),
                reason: None,
                rows: rows.rows,
                lines_read: rows.lines_read,
                bad_lines: rows.bad_lines,
                bad_sample: rows.bad_sample.as_deref().map(truncate),
                decompressed: rows.decompressed,
                outputs: windows
                    .iter()
                    .map(|(start, rows)| Output {
                        key: outputs[start].key.clone(),
                        rows: *rows,
                        bytes: row_share(outputs[start].bytes, *rows, outputs[start].rows),
                        md5: String::new(),
                        metadata: None,
                        footer_len: None,
                    })
                    .collect(),
            },
            Outcome::Failed(reason) => ObjectResult {
                key: item.key.clone(),
                gz_size: item.gz_size,
                status: if super::quarantined(reason) {
                    "quarantined"
                } else {
                    "failed"
                }
                .into(),
                reason: Some((*reason).into()),
                ..Default::default()
            },
        })
        .collect();
    Ok(Done::Written(ShardResult {
        attempt: shard.attempt,
        manifest,
        manifest_bytes,
        outputs: outputs.into_values().collect(),
        objects,
        summaries: summary_outputs,
        segment: shard.segment,
    }))
}

fn prefetch_ahead(
    remaining_keys: usize,
    remaining_calls: u32,
    unread_in_remaining: usize,
    decompressed: u64,
    arrow_bytes: usize,
    heap_mib: Option<u32>,
) -> usize {
    let after = remaining_keys.saturating_sub(1);
    if after == 0 {
        return 0;
    }
    let unstarted = remaining_keys.saturating_sub(unread_in_remaining);
    if remaining_calls < unstarted as u32 + RAW_PREFETCH_RESERVE {
        return 0;
    }
    let limit_bytes = super::storage::CDN_READ_LIMIT as u64;
    let limit_mib = (super::storage::CDN_READ_LIMIT / (1024 * 1024)) as u32;
    let heap_ahead = heap_mib.map_or(RAW_PREFETCH_AHEAD, |mib| {
        (HEAP_SPLIT_MIB.saturating_sub(mib) / limit_mib) as usize
    });
    let arrow_ahead =
        MAX_BATCH_ARROW_BYTES.saturating_sub(arrow_bytes) / super::storage::CDN_READ_LIMIT;
    let decomp_ahead = if decompressed == 0 {
        RAW_PREFETCH_AHEAD
    } else {
        (MAX_BATCH_DECOMPRESSED_BYTES.saturating_sub(decompressed) / limit_bytes) as usize
    };
    RAW_PREFETCH_AHEAD
        .min(after)
        .min(heap_ahead)
        .min(arrow_ahead)
        .min(decomp_ahead)
}

#[allow(clippy::too_many_arguments)]
fn load_shard_key<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    raw_prefix: &str,
    remaining: &[String],
    ahead: usize,
    window_s: i64,
    planned_at: u64,
    decompressed_room: u64,
    retry: &Retry,
    dataset: &super::Dataset<'_>,
    segment: convert::Segment,
    full: Full,
    stop: &dyn Fn() -> bool,
    assigned: std::ops::Range<i64>,
) -> Result<Loaded, String> {
    let key = &remaining[0];
    if ahead == 0 {
        return load(
            store,
            cdn_key,
            raw_prefix,
            key,
            window_s,
            planned_at,
            decompressed_room,
            Some(retry),
            dataset,
            segment,
            full,
            stop,
            assigned,
        );
    }
    let batch: Vec<(String, usize)> = remaining[..=ahead]
        .iter()
        .map(|k| (k.clone(), super::storage::CDN_READ_LIMIT))
        .collect();
    let timeout = crate::admin::transport::request_timeout(
        crate::admin::transport::FOS_TIMEOUT,
        store.runtime.admin_elapsed(store.started),
    );
    let (prefetched, fallback_retry) = match store
        .runtime
        .admin_cdn_get_many(&store.service.service_id, &batch, cdn_key, timeout)
        .into_iter()
        .next()
    {
        Some(Ok(resp))
            if resp.status == 200 && resp.body.len() <= super::storage::CDN_READ_LIMIT =>
        {
            (Some(Some(resp.body)), Some(retry))
        }
        Some(Ok(resp)) if resp.status == 404 => (Some(None), Some(retry)),
        Some(Err(err)) if err == "cdn_body_too_large" => {
            return Ok(Loaded {
                key: key.clone(),
                gz_size: 0,
                decompressed: 0,
                outcome: Outcome::Failed("raw_object_too_large"),
            });
        }
        Some(Err(err)) if err == "backend_budget_exhausted" => return Err(err),
        Some(Ok(resp)) if resp.status == 200 => (None, None),
        Some(Ok(resp)) if super::storage::transient_status(resp.status, &resp.body) => {
            if store.retry_wait(Some(retry), resp.retry_after) {
                (None, None)
            } else {
                return Err(format!("get_http_{}", resp.status));
            }
        }
        Some(Ok(resp)) => return Err(format!("get_http_{}", resp.status)),
        Some(Err(err)) if crate::admin::transport::retryable_transport(&err) => {
            if store.retry_wait(
                Some(retry),
                (err == "backend_deadline").then_some(Duration::ZERO),
            ) {
                (None, None)
            } else {
                return Err(err);
            }
        }
        Some(Err(_)) | None => (None, None),
    };
    super::load_with_prefetched(
        store,
        cdn_key,
        raw_prefix,
        key,
        window_s,
        planned_at,
        decompressed_room,
        fallback_retry,
        dataset,
        segment,
        full,
        stop,
        assigned,
        prefetched,
    )
}

/// Encodes a request window's summary and optional CMCD summary, drops the Arrow batches, and
/// only then PUTs them so `put_verified_retrying` never overlaps Arrow buffers with its retry copy.
#[allow(clippy::too_many_arguments)]
fn put_request_summaries<R: Runtime>(
    store: &Store<'_, R>,
    batches: Vec<RecordBatch>,
    window_start: i64,
    rows: u64,
    summary_key: Option<&str>,
    cmcd_key: Option<&str>,
    retry: &Retry,
    summary_vcpu: &std::cell::Cell<u64>,
    remaining_puts: &mut usize,
    may_put: &dyn Fn() -> Result<(), String>,
) -> Result<Option<Output>, String> {
    let runtime = store.runtime;
    let batch_refs: Vec<&RecordBatch> = batches.iter().collect();
    let summary_bytes = if let Some(summary_key) = summary_key {
        may_put()?;
        let vcpu = runtime.vcpu_ms();
        let bytes = summary::write_summary(&batch_refs, window_start);
        summary_vcpu.set(summary_vcpu.get() + runtime.vcpu_ms().saturating_sub(vcpu));
        let bytes = bytes?;
        let size = bytes.len() as u64;
        let footer_len = super::file_metadata::parquet_footer_len(&bytes);
        Some((summary_key, bytes, size, footer_len))
    } else {
        None
    };
    let cmcd_bytes = if let Some(cmcd_key) = cmcd_key {
        may_put()?;
        Some((
            cmcd_key,
            cmcd_summary::write_cmcd_summary(&batch_refs, window_start)?,
        ))
    } else {
        None
    };
    drop(batch_refs);
    drop(batches);
    match (summary_bytes, cmcd_bytes) {
        (Some((summary_key, s_bytes, size, footer_len)), Some((cmcd_key, c_bytes))) => {
            may_put()?;
            *remaining_puts = remaining_puts.saturating_sub(2);
            let mut md5s = store.put_verified_many_retrying(
                vec![(summary_key, s_bytes), (cmcd_key, c_bytes)],
                Some(retry),
            )?;
            let md5 = md5s.remove(0);
            Ok(Some(Output {
                key: summary_key.to_owned(),
                rows,
                bytes: size,
                md5,
                metadata: None,
                footer_len,
            }))
        }
        (Some((summary_key, s_bytes, size, footer_len)), None) => {
            *remaining_puts = remaining_puts.saturating_sub(1);
            let md5 = store.put_verified_retrying(summary_key, s_bytes, Some(retry))?;
            Ok(Some(Output {
                key: summary_key.to_owned(),
                rows,
                bytes: size,
                md5,
                metadata: None,
                footer_len,
            }))
        }
        (None, Some((cmcd_key, c_bytes))) => {
            may_put()?;
            *remaining_puts = remaining_puts.saturating_sub(1);
            store.put_verified_retrying(cmcd_key, c_bytes, Some(retry))?;
            Ok(None)
        }
        (None, None) => Ok(None),
    }
}

/// Uploads `bytes` as `PART_BYTES` multipart parts, each checked by its ETag, and returns
/// `CompleteMultipartUpload`'s normalized strong `ETag` (empty when absent or weak). The upload
/// is aborted on any failure.
fn put_parts<R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    bytes: Vec<u8>,
    may_put: &dyn Fn() -> Result<(), String>,
) -> Result<String, String> {
    let id = store.multipart_create(key)?;
    let uploaded: Result<String, String> = (|| {
        let mut etags = Vec::new();
        let mut rest = bytes;
        let mut index = 0u32;
        while !rest.is_empty() {
            may_put()?;
            let chunk = if rest.len() > PART_BYTES {
                let tail = rest.split_off(PART_BYTES);
                std::mem::replace(&mut rest, tail)
            } else {
                std::mem::take(&mut rest)
            };
            index += 1;
            etags.push(store.multipart_part(key, &id, index, chunk)?);
        }
        Ok(store
            .multipart_complete(key, &id, &etags)?
            .unwrap_or_default())
    })();
    match uploaded {
        Ok(etag) => Ok(etag),
        Err(error) => {
            store.multipart_abort(key, &id).map_err(|_| error.clone())?;
            Err(error)
        }
    }
}

/// The part of a `bytes`-sized window file that `rows` of its `total` rows account for.
fn row_share(bytes: u64, rows: u64, total: u64) -> u64 {
    (u128::from(bytes) * u128::from(rows) / u128::from(total.max(1))) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::FosResponse;
    use crate::setup::SetupStores;
    use std::collections::BTreeMap;

    struct WorkerTestRuntime {
        objects: BTreeMap<String, Vec<u8>>,
        started: std::time::Instant,
    }

    impl SetupStores for WorkerTestRuntime {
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

    impl Runtime for WorkerTestRuntime {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            Ok(Some(format!("secret-{name}")))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([1u8; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_200
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            Some("svc1".into())
        }
        fn compute_service_version(&self) -> Option<String> {
            Some("1".into())
        }
        fn admin_cdn_get(
            &self,
            _service_id: &str,
            key: &str,
            _cdn_key: &str,
            _max_bytes: usize,
            _timeout: Duration,
        ) -> Result<FosResponse, String> {
            match self.objects.get(key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn admin_elapsed(&self, _: std::time::Instant) -> Duration {
            self.started.elapsed()
        }
        fn admin_fos_etag(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
            Ok((
                FosResponse {
                    status: 200,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                },
                Some(etag),
            ))
        }
    }

    fn singleton_windows(rum: bool, windows: u64) {
        let stream = if rum { "rum" } else { "request" };
        let key = format!("raw/{stream}/year=2023/month=11/day=14/hour=22/minute=14/test.zst");
        let mut raw = String::from("invalid\n");
        for i in (0..windows).rev() {
            let ts = (1_700_000_040 + 60 * i) * 1000;
            let row = if rum {
                json!({"ts_ms": ts, "service_id":"svc1", "url":"https://example.com/?m=CLS:0.05:good&e=boom|app.js|10|2"})
            } else {
                json!({"ts_ms":ts, "cmcd_sid":"session"})
            };
            raw.push_str(&format!("{row}\n"));
        }
        let rt = WorkerTestRuntime {
            objects: BTreeMap::from([(
                key.clone(),
                zstd::stream::encode_all(raw.as_bytes(), 1).unwrap(),
            )]),
            started: std::time::Instant::now(),
        };
        let svc = worker_service("svc1", "us-east-1", "bucket-a", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: String::new(),
            secret_key: String::new(),
            started: rt.started,
            vcpu_start: 0,
        };
        let schema = convert::RequestSchema::for_fields(&json!({
            "custom_fields":[{"name":"cmcd_sid","duckdb_type":"VARCHAR","enabled":true}]
        }));
        let dataset = if rum {
            super::super::Dataset::Rum { service_id: "svc1" }
        } else {
            super::super::Dataset::Request(&schema)
        };
        let mut shard = ShardRequest {
            service_id: "svc1".into(),
            region: "us-east-1".into(),
            bucket: "bucket-a".into(),
            prefix: String::new(),
            plan_id: "0123456789ab".into(),
            shard: "0".into(),
            attempt: 1,
            stream: stream.into(),
            table: stream.into(),
            schema: if rum {
                super::super::rum::schema_hash().into()
            } else {
                schema.hash().into()
            },
            custom: if rum {
                vec![]
            } else {
                schema.custom().to_vec()
            },
            window_s: 60,
            keys: vec![key],
            stop_ms: 20_000,
            lease_until: 0,
            created_at: rt.now(),
            segment: None,
            segment_bytes: 0,
        };
        let run = |request: &ShardRequest, split| {
            convert_shard(
                &store,
                "ck",
                request,
                &dataset,
                Duration::from_secs(20),
                &Default::default(),
                split,
            )
            .unwrap()
        };
        let Done::Windows(split) = run(&shard, None) else {
            panic!("expected a window split")
        };
        let mut plan = super::super::coordinator::Plan {
            shards: BTreeMap::from([(shard.shard.clone(), shard.keys.clone())]),
            ..Default::default()
        };
        super::super::coordinator::split_windows(&mut plan, &shard.shard, Some(split)).unwrap();
        let mut starts = std::collections::BTreeSet::new();
        let (mut rows, mut lines, mut bad) = (0, 0, 0);
        for (child, keys) in &plan.shards {
            assert_eq!(*keys, shard.keys);
            shard.shard.clone_from(child);
            let Done::Written(result) = run(&shard, plan.window_splits.get(child).copied()) else {
                panic!("child exceeded PUT budget")
            };
            let object = &result.objects[0];
            rows += object.rows;
            lines += object.lines_read;
            bad += object.bad_lines;
            let child_starts: std::collections::BTreeSet<_> = result
                .outputs
                .iter()
                .map(|output| super::super::parse_processed(&output.key).unwrap().start)
                .collect();
            assert_eq!(child_starts.len(), result.summaries.len());
            assert!(starts.is_disjoint(&child_starts));
            starts.extend(child_starts);
        }
        assert_eq!(starts.len(), windows as usize);
        assert_eq!(
            (rows, lines, bad),
            (windows * if rum { 2 } else { 1 }, windows + 1, 1)
        );
    }

    #[test]
    fn singleton_cmcd_windows_are_written_once() {
        singleton_windows(false, 10);
    }

    #[test]
    fn singleton_rum_windows_are_written_once() {
        singleton_windows(true, 12);
    }

    fn high_amplification_rum_zst(base_s: i64, lines: usize) -> Vec<u8> {
        let mut metrics_param = String::new();
        for i in 0..64 {
            if i > 0 {
                metrics_param.push(',');
            }
            metrics_param.push_str(&format!("M{i}:1234.5:good"));
        }
        let long_path = "a".repeat(400);
        let line = format!(
            "{{\"ts_ms\":{},\"service_id\":\"svc1\",\"url\":\"https://example.com/?p=/{long_path}&cid=c1234567890&m={metrics_param}\"}}\n",
            base_s * 1000
        );
        let mut raw = Vec::with_capacity(line.len() * lines);
        for _ in 0..lines {
            raw.extend_from_slice(line.as_bytes());
        }
        zstd::stream::encode_all(&raw[..], 1).unwrap()
    }

    #[test]
    fn high_amplification_rum_shard_splits_on_arrow_memory_budget() {
        let base_s: i64 = 1_700_000_040;
        let obj = high_amplification_rum_zst(base_s, 600);
        let k1 = "raw/rum/year=2023/month=11/day=14/hour=22/minute=14/a.zst".to_string();
        let k2 = "raw/rum/year=2023/month=11/day=14/hour=22/minute=14/b.zst".to_string();
        let k3 = "raw/rum/year=2023/month=11/day=14/hour=22/minute=14/c.zst".to_string();
        let rt = WorkerTestRuntime {
            objects: BTreeMap::from([
                (k1.clone(), obj.clone()),
                (k2.clone(), obj.clone()),
                (k3.clone(), obj),
            ]),
            started: std::time::Instant::now(),
        };
        let svc = worker_service("svc1", "us-east-1", "bucket-a", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: rt.started,
            vcpu_start: 0,
        };
        let shard = ShardRequest {
            service_id: "svc1".into(),
            region: "us-east-1".into(),
            bucket: "bucket-a".into(),
            prefix: String::new(),
            plan_id: "0123456789ab".into(),
            shard: "0".into(),
            attempt: 1,
            stream: super::super::rum::STREAM.into(),
            table: super::super::rum::VITALS.into(),
            schema: super::super::rum::schema_hash().into(),
            custom: Vec::new(),
            window_s: 60,
            keys: vec![k1, k2, k3],
            stop_ms: 20_000,
            lease_until: 0,
            created_at: base_s as u64,
            segment: None,
            segment_bytes: 0,
        };
        let dataset = super::super::Dataset::Rum { service_id: "svc1" };
        let summary_vcpu = std::cell::Cell::new(0);
        let done = convert_shard(
            &store,
            "ck",
            &shard,
            &dataset,
            Duration::from_secs(20),
            &summary_vcpu,
            None,
        )
        .unwrap();
        assert!(
            matches!(done, Done::Split),
            "expected Done::Split when cumulative Arrow memory exceeds budget"
        );
    }

    #[test]
    fn put_parts_returns_normalized_complete_multipart_etag() {
        use md5::{Digest, Md5};
        use std::cell::RefCell;

        struct MultipartRt {
            parts: RefCell<Vec<usize>>,
            completed: RefCell<Vec<u8>>,
            complete_body: RefCell<String>,
            aborted: std::cell::Cell<bool>,
        }
        impl SetupStores for MultipartRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(false)
            }
        }
        impl Runtime for MultipartRt {
            fn now(&self) -> u64 {
                0
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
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
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<FosResponse, String> {
                if request.method == "POST" && request.query == "uploads" {
                    return Ok(FosResponse {
                        status: 200,
                        body: b"<InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>".to_vec(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                if request.method == "POST" && request.query.starts_with("uploadId=") {
                    *self.completed.borrow_mut() = request.body;
                    return Ok(FosResponse {
                        status: 200,
                        body: self.complete_body.borrow().as_bytes().to_vec(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                if request.method == "DELETE" {
                    self.aborted.set(true);
                    return Ok(FosResponse {
                        status: 204,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                Err("unexpected_fos".into())
            }
            fn admin_fos_etag(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let etag = hex::encode(Md5::digest(&request.body));
                self.parts.borrow_mut().push(request.body.len());
                Ok((
                    FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    Some(format!("\"{etag}\"")),
                ))
            }
        }

        let total = PART_BYTES + 12_345;
        let payload: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
        let whole_body_md5 = hex::encode(Md5::digest(&payload));
        let mut combined = Md5::new();
        for chunk in payload.chunks(PART_BYTES) {
            combined.update(Md5::digest(chunk));
        }
        let multipart_hex = hex::encode(combined.finalize());
        let expected_etag = format!("{multipart_hex}-2");
        assert_ne!(expected_etag, whole_body_md5);

        let rt = MultipartRt {
            parts: RefCell::new(Vec::new()),
            completed: RefCell::new(Vec::new()),
            complete_body: RefCell::new(format!(
                "<CompleteMultipartUploadResult><ETag>&quot;{}-2&quot;</ETag></CompleteMultipartUploadResult>",
                multipart_hex.to_ascii_uppercase()
            )),
            aborted: std::cell::Cell::new(false),
        };
        let svc = worker_service("svc1", "us-east-1", "bucket-a", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let got = put_parts(&store, "out.parquet", payload.clone(), &|| Ok(())).unwrap();
        assert_eq!(got, expected_etag);
        assert_eq!(*rt.parts.borrow(), vec![PART_BYTES, 12_345]);
        assert!(!rt.aborted.get());
        let completed = String::from_utf8(rt.completed.borrow().clone()).unwrap();
        assert!(completed.contains("<PartNumber>1</PartNumber>"));
        assert!(completed.contains("<PartNumber>2</PartNumber>"));

        for (label, body) in [
            (
                "quoted_lowercase",
                format!(
                    "<CompleteMultipartUploadResult><ETag>\"{expected_etag}\"</ETag></CompleteMultipartUploadResult>"
                ),
            ),
            (
                "weak",
                format!(
                    "<CompleteMultipartUploadResult><ETag>W/\"{expected_etag}\"</ETag></CompleteMultipartUploadResult>"
                ),
            ),
            ("absent", "<CompleteMultipartUploadResult/>".to_owned()),
        ] {
            *rt.complete_body.borrow_mut() = body;
            rt.aborted.set(false);
            let res = put_parts(&store, "out.parquet", payload.clone(), &|| Ok(())).unwrap();
            let want = if label == "quoted_lowercase" {
                expected_etag.as_str()
            } else {
                ""
            };
            assert_eq!(res, want, "case {label}");
            assert!(!rt.aborted.get(), "must not abort on {label}");
        }
    }

    #[test]
    fn window_room_for_accounts_for_cmcd_three_puts_per_window() {
        assert_eq!(put_budget(1), 29);
        assert_eq!(window_room(1), 14);
        assert_eq!(window_room_for(1, DEFAULT_PUTS_PER_WINDOW), 14);
        assert_eq!(window_room_for(1, CMCD_PUTS_PER_WINDOW), 9);
        assert_eq!(window_room_for(5, DEFAULT_PUTS_PER_WINDOW), 12);
        assert_eq!(window_room_for(5, CMCD_PUTS_PER_WINDOW), 8);
        assert_eq!(window_room_for(24, CMCD_PUTS_PER_WINDOW), 2);
        assert_eq!(window_room_for(25, CMCD_PUTS_PER_WINDOW), 1);
    }

    #[test]
    fn cmcd_shard_with_eight_windows_across_five_objects_writes_without_split() {
        let mut objects = BTreeMap::new();
        let mut keys = Vec::new();
        for i in 0..5u64 {
            let minute = 14 + i * 2;
            let key = format!(
                "raw/request/year=2023/month=11/day=14/hour=22/minute={minute:02}/obj-{i}.zst"
            );
            let mut raw = String::new();
            let count = if i < 3 { 2 } else { 1 };
            for j in 0..count {
                let ts = (1_700_000_040 + (i * 2 + j) * 60) * 1000;
                raw.push_str(&format!("{{\"ts_ms\":{ts},\"cmcd_sid\":\"s{i}-{j}\"}}\n"));
            }
            objects.insert(
                key.clone(),
                zstd::stream::encode_all(raw.as_bytes(), 1).unwrap(),
            );
            keys.push(key);
        }
        assert_eq!(window_room_for(keys.len(), CMCD_PUTS_PER_WINDOW), 8);
        let rt = WorkerTestRuntime {
            objects,
            started: std::time::Instant::now(),
        };
        let svc = worker_service("svc1", "us-east-1", "bucket-a", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: String::new(),
            secret_key: String::new(),
            started: rt.started,
            vcpu_start: 0,
        };
        let schema = convert::RequestSchema::for_fields(&json!({
            "custom_fields":[{"name":"cmcd_sid","duckdb_type":"VARCHAR","enabled":true}]
        }));
        let dataset = super::super::Dataset::Request(&schema);
        let shard = ShardRequest {
            service_id: "svc1".into(),
            region: "us-east-1".into(),
            bucket: "bucket-a".into(),
            prefix: String::new(),
            plan_id: "0123456789ab".into(),
            shard: "0".into(),
            attempt: 1,
            stream: "request".into(),
            table: "request".into(),
            schema: schema.hash().into(),
            custom: schema.custom().to_vec(),
            window_s: 60,
            keys,
            stop_ms: 20_000,
            lease_until: 0,
            created_at: rt.now(),
            segment: None,
            segment_bytes: 0,
        };
        let done = convert_shard(
            &store,
            "ck",
            &shard,
            &dataset,
            Duration::from_secs(20),
            &Default::default(),
            None,
        )
        .unwrap();
        let Done::Written(result) = done else {
            panic!("expected Done::Written for 5-object, 8-window CMCD shard");
        };
        assert_eq!(result.outputs.len(), 8);
        assert_eq!(result.summaries.len(), 8);
    }

    #[test]
    fn put_request_summaries_drops_arrow_batches_before_summary_and_cmcd_puts() {
        use arrow_array::StringArray;
        use arrow_schema::{DataType, Field, Schema};
        use md5::{Digest, Md5};
        use std::{cell::RefCell, sync::Arc};

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("ts_ms", DataType::Int64, false),
            Field::new("cmcd_sid", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1_700_000_040_000i64])),
                Arc::new(StringArray::from(vec![Some("sess-1")])),
            ],
        )
        .unwrap();
        let col_weak = Arc::downgrade(batch.column(0));

        struct DropCheckRt {
            weak: std::sync::Weak<dyn arrow_array::Array>,
            puts: RefCell<Vec<(String, usize)>>,
        }
        impl SetupStores for DropCheckRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(false)
            }
        }
        impl Runtime for DropCheckRt {
            fn now(&self) -> u64 {
                0
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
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
            fn admin_fos_etag(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.puts
                    .borrow_mut()
                    .push((request.key.to_owned(), self.weak.strong_count()));
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                Ok((
                    FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    Some(etag),
                ))
            }
        }

        let rt = DropCheckRt {
            weak: col_weak,
            puts: RefCell::new(Vec::new()),
        };
        let svc = worker_service("svc1", "us-east-1", "bucket-a", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut remaining_puts = 2;
        let out = put_request_summaries(
            &store,
            vec![batch],
            1_700_000_040,
            1,
            Some("processed/summary/s.parquet"),
            Some("processed/cmcd/c.parquet"),
            &Retry::new(1, Duration::from_secs(10)),
            &std::cell::Cell::new(0),
            &mut remaining_puts,
            &|| Ok(()),
        )
        .unwrap();
        assert!(out.is_some());
        assert_eq!(remaining_puts, 0);
        assert_eq!(
            *rt.puts.borrow(),
            vec![
                ("processed/summary/s.parquet".to_owned(), 0),
                ("processed/cmcd/c.parquet".to_owned(), 0),
            ]
        );
    }

    #[test]
    fn put_request_summaries_batches_etag_puts_and_retries_only_failed_key() {
        use arrow_array::StringArray;
        use arrow_schema::{DataType, Field, Schema};
        use md5::{Digest, Md5};
        use std::{cell::RefCell, sync::Arc};

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("ts_ms", DataType::Int64, false),
            Field::new("cmcd_sid", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1_700_000_040_000i64])),
                Arc::new(StringArray::from(vec![Some("sess-1")])),
            ],
        )
        .unwrap();
        let col_weak = Arc::downgrade(batch.column(0));

        struct ConcurrentPutRt {
            weak: std::sync::Weak<dyn arrow_array::Array>,
            many_calls: RefCell<Vec<Vec<(String, usize)>>>,
            single_calls: RefCell<Vec<(String, usize)>>,
            expected_summary_md5: RefCell<String>,
        }
        impl SetupStores for ConcurrentPutRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(false)
            }
        }
        impl Runtime for ConcurrentPutRt {
            fn now(&self) -> u64 {
                0
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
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
            fn admin_wait(&self, _: u64) {}
            fn admin_fos_etag(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.single_calls
                    .borrow_mut()
                    .push((request.key.to_owned(), self.weak.strong_count()));
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                Ok((
                    FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    Some(etag),
                ))
            }
            fn admin_fos_etag_many(
                &self,
                requests: Vec<crate::admin::FosRequest<'_>>,
            ) -> Vec<Result<(FosResponse, Option<String>), String>> {
                self.many_calls.borrow_mut().push(
                    requests
                        .iter()
                        .map(|r| (r.key.to_owned(), self.weak.strong_count()))
                        .collect(),
                );
                requests
                    .into_iter()
                    .map(|req| {
                        let md5 = hex::encode(Md5::digest(&req.body));
                        if req.key.ends_with("s.parquet") {
                            *self.expected_summary_md5.borrow_mut() = md5.clone();
                            Ok((
                                FosResponse {
                                    status: 200,
                                    body: Vec::new(),
                                    cdn_cache: None,
                                    retry_after: None,
                                },
                                Some(format!("\"{md5}\"")),
                            ))
                        } else {
                            Ok((
                                FosResponse {
                                    status: 503,
                                    body: Vec::new(),
                                    cdn_cache: None,
                                    retry_after: None,
                                },
                                None,
                            ))
                        }
                    })
                    .collect()
            }
        }

        let rt = ConcurrentPutRt {
            weak: col_weak,
            many_calls: RefCell::new(Vec::new()),
            single_calls: RefCell::new(Vec::new()),
            expected_summary_md5: RefCell::new(String::new()),
        };
        let svc = worker_service("svc1", "us-east-1", "bucket-a", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let retry = Retry::new(1, Duration::from_secs(10));
        let mut remaining_puts = 2;
        let out = put_request_summaries(
            &store,
            vec![batch],
            1_700_000_040,
            1,
            Some("processed/summary/s.parquet"),
            Some("processed/cmcd/c.parquet"),
            &retry,
            &std::cell::Cell::new(0),
            &mut remaining_puts,
            &|| Ok(()),
        )
        .unwrap()
        .expect("summary output");
        assert_eq!(out.md5, *rt.expected_summary_md5.borrow());
        assert_eq!(remaining_puts, 0);
        assert_eq!(retry.used(), 1);
        assert_eq!(
            *rt.many_calls.borrow(),
            vec![vec![
                ("processed/summary/s.parquet".to_owned(), 0),
                ("processed/cmcd/c.parquet".to_owned(), 0),
            ]]
        );
        assert_eq!(
            *rt.single_calls.borrow(),
            vec![("processed/cmcd/c.parquet".to_owned(), 0)]
        );
    }

    #[test]
    fn prefetch_ahead_respects_call_budget_heap_arrow_and_decompressed_limits() {
        let mib = 1024 * 1024usize;
        assert_eq!(prefetch_ahead(1, 32, 0, 0, 0, Some(20)), 0);
        assert_eq!(prefetch_ahead(5, 32, 0, 0, 0, Some(20)), RAW_PREFETCH_AHEAD);
        assert_eq!(prefetch_ahead(3, 32, 0, 0, 0, Some(20)), 2);
        // Tight call budget leaves room for manifest + spare retry + 1 window/summary pair.
        assert_eq!(prefetch_ahead(5, 8, 0, 0, 0, Some(20)), 0);
        // Already-unread keys reduce unstarted count so remaining budget still allows pipelining.
        assert_eq!(prefetch_ahead(5, 8, 2, 0, 0, Some(20)), 3);
        // Conservative 8 MiB per prefetched object against HEAP_SPLIT_MIB (80 MiB).
        assert_eq!(prefetch_ahead(5, 32, 0, 0, 0, Some(72)), 1);
        assert_eq!(prefetch_ahead(5, 32, 0, 0, 0, Some(73)), 0);
        // Arrow and decompressed budgets clamp prefetching before split limits.
        assert_eq!(
            prefetch_ahead(5, 32, 0, 0, MAX_BATCH_ARROW_BYTES - 8 * mib, None),
            1
        );
        assert_eq!(
            prefetch_ahead(5, 32, 0, 0, MAX_BATCH_ARROW_BYTES - 7 * mib, None),
            0
        );
        assert_eq!(
            prefetch_ahead(
                5,
                32,
                0,
                MAX_BATCH_DECOMPRESSED_BYTES - 8 * mib as u64,
                0,
                None,
            ),
            1
        );
        assert_eq!(
            prefetch_ahead(
                5,
                32,
                0,
                MAX_BATCH_DECOMPRESSED_BYTES - 7 * mib as u64,
                0,
                None,
            ),
            0
        );
    }

    #[test]
    fn multi_object_shard_prefetches_and_falls_back_cleanly_on_error_or_oversized_body() {
        use std::cell::{Cell, RefCell};

        struct PrefetchRt {
            objects: BTreeMap<String, Vec<u8>>,
            many_calls: RefCell<Vec<Vec<String>>>,
            single_calls: RefCell<Vec<String>>,
            unread: RefCell<BTreeMap<String, usize>>,
            released: Cell<u32>,
            remaining: Cell<u32>,
        }
        impl SetupStores for PrefetchRt {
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
        impl Runtime for PrefetchRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok(Some(format!("secret-{name}")))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([1u8; 32])
            }
            fn now(&self) -> u64 {
                1_700_000_200
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                Some("svc1".into())
            }
            fn compute_service_version(&self) -> Option<String> {
                Some("1".into())
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_unread(&self, _service_id: &str) -> BTreeMap<String, usize> {
                self.unread.borrow().clone()
            }
            fn release_unread(&self) {
                self.released.set(self.released.get() + 1);
                self.unread.borrow_mut().clear();
            }
            fn admin_cdn_get(
                &self,
                _service_id: &str,
                key: &str,
                _cdn_key: &str,
                _max_bytes: usize,
                _timeout: Duration,
            ) -> Result<FosResponse, String> {
                self.single_calls.borrow_mut().push(key.to_owned());
                self.remaining.set(self.remaining.get().saturating_sub(1));
                Ok(FosResponse {
                    status: 200,
                    body: self.objects[key].clone(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn admin_cdn_get_many(
                &self,
                _service_id: &str,
                keys: &[(String, usize)],
                _cdn_key: &str,
                _timeout: Duration,
            ) -> Vec<Result<FosResponse, String>> {
                self.many_calls
                    .borrow_mut()
                    .push(keys.iter().map(|(k, _)| k.clone()).collect());
                let first = &keys[0].0;
                self.unread.borrow_mut().remove(first);
                for (k, lim) in &keys[1..] {
                    self.unread.borrow_mut().insert(k.clone(), *lim);
                }
                let mut out = Vec::with_capacity(keys.len());
                if first.ends_with("obj-1.zst") {
                    out.push(Err("mock_prefetch_error".into()));
                } else if first.ends_with("obj-2.zst") {
                    out.push(Ok(FosResponse {
                        status: 200,
                        body: vec![0u8; super::super::storage::CDN_READ_LIMIT + 1],
                        cdn_cache: None,
                        retry_after: None,
                    }));
                } else if first.ends_with("obj-3.zst") {
                    out.push(Err("cdn_body_too_large".into()));
                } else {
                    out.push(Ok(FosResponse {
                        status: 200,
                        body: self.objects[first].clone(),
                        cdn_cache: None,
                        retry_after: None,
                    }));
                }
                out.extend(
                    keys[1..]
                        .iter()
                        .map(|_| Err(crate::shell::PREFETCH_UNREAD.to_owned())),
                );
                out
            }
            fn admin_fos_etag(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                Ok((
                    FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    Some(etag),
                ))
            }
        }

        let mut objects = BTreeMap::new();
        let mut keys = Vec::new();
        for i in 0..5u64 {
            let key =
                format!("raw/request/year=2023/month=11/day=14/hour=22/minute=14/obj-{i}.zst");
            let raw = format!("{{\"ts_ms\":1700000040000,\"req_id\":\"r{i}\"}}\n");
            objects.insert(
                key.clone(),
                zstd::stream::encode_all(raw.as_bytes(), 1).unwrap(),
            );
            keys.push(key);
        }
        let rt = PrefetchRt {
            objects,
            many_calls: RefCell::new(Vec::new()),
            single_calls: RefCell::new(Vec::new()),
            unread: RefCell::new(BTreeMap::new()),
            released: Cell::new(0),
            remaining: Cell::new(32),
        };
        let svc = worker_service("svc1", "us-east-1", "bucket-a", "").unwrap();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: String::new(),
            secret_key: String::new(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let schema = convert::RequestSchema::new(Vec::new());
        let shard = ShardRequest {
            service_id: "svc1".into(),
            region: "us-east-1".into(),
            bucket: "bucket-a".into(),
            prefix: String::new(),
            plan_id: "0123456789ab".into(),
            shard: "0".into(),
            attempt: 1,
            stream: "request".into(),
            table: "request".into(),
            schema: schema.hash().into(),
            custom: Vec::new(),
            window_s: 60,
            keys: keys.clone(),
            stop_ms: 20_000,
            lease_until: 0,
            created_at: rt.now(),
            segment: None,
            segment_bytes: 0,
        };
        let Done::Written(result) = convert_shard(
            &store,
            "ck",
            &shard,
            &super::super::Dataset::Request(&schema),
            Duration::from_secs(20),
            &Default::default(),
            None,
        )
        .unwrap() else {
            panic!("expected Done::Written");
        };
        assert_eq!(
            *rt.many_calls.borrow(),
            vec![
                keys[0..=3].to_vec(),
                keys[1..=3].to_vec(),
                keys[2..=4].to_vec(),
                keys[3..=4].to_vec(),
            ]
        );
        // obj-1 (error) and obj-2 (oversized 200) fell back to single-key GET; obj-3 returned
        // raw_object_too_large directly; obj-4 ran without prefetch since it was last.
        assert_eq!(
            *rt.single_calls.borrow(),
            vec![keys[1].clone(), keys[2].clone(), keys[4].clone()]
        );
        assert_eq!(result.objects[3].status, "failed");
        assert_eq!(
            result.objects[3].reason.as_deref(),
            Some("raw_object_too_large")
        );
        assert_eq!(result.objects[0].rows, 1);
        assert_eq!(result.objects[1].rows, 1);
        assert_eq!(result.objects[2].rows, 1);
        assert_eq!(result.objects[4].rows, 1);
        assert_eq!(rt.released.get(), 1);
    }
}
