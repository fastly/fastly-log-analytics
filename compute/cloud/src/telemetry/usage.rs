//! Per-request aggregation of Fastly Object Storage operations into `fos_usage` rows.

use crate::{auth::settings::UsageLogging, shell::Runtime};
use serde_json::{json, Value};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
};

/// Listed sizes kept per generation, so the last 10,000 survive: one Delete Data round lists ten
/// 1,000-key pages before deleting them.
const MAX_SIZES: usize = 10_000;
#[cfg(any(test, target_arch = "wasm32"))]
const MAX_PLATFORM_METRICS_PAGES: u32 = 4;

pub(crate) const BILLING_HOURLY_MAX_SPAN_S: u64 = 31 * 86_400;
pub(crate) const BILLING_DAILY_MAX_SPAN_S: u64 = 366 * 86_400;

pub(crate) fn billing_granularity(from: u64, to: u64) -> Result<(&'static str, u64), &'static str> {
    if from >= to || to - from > BILLING_DAILY_MAX_SPAN_S {
        return Err("invalid_range");
    }
    if to - from > BILLING_HOURLY_MAX_SPAN_S {
        Ok(("daily", 86_400))
    } else {
        Ok(("hourly", 3_600))
    }
}

#[cfg(any(test, target_arch = "wasm32"))]
fn platform_metrics_time(timestamp: u64) -> Result<String, String> {
    let timestamp = i64::try_from(timestamp).map_err(|_| "platform_metrics_time_invalid")?;
    time::OffsetDateTime::from_unix_timestamp(timestamp)
        .map_err(|_| "platform_metrics_time_invalid")?
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| "platform_metrics_time_invalid".into())
}

#[cfg(any(test, target_arch = "wasm32"))]
struct PlatformMetricsRequest {
    path: String,
    base_query: String,
    bucket_seconds: u64,
    first_bucket: u64,
    last_bucket: u64,
}

#[cfg(any(test, target_arch = "wasm32"))]
fn platform_metrics_request(
    entity_id: Option<&str>,
    granularity: &str,
    from: u64,
    to: u64,
    metrics: &[&str],
    group_by: Option<&str>,
) -> Result<PlatformMetricsRequest, String> {
    if metrics.is_empty() {
        return Err("platform_metrics_fields_empty".into());
    }
    if from >= to {
        return Err("platform_metrics_range_invalid".into());
    }
    let bucket_seconds = match granularity {
        "hourly" => 3_600,
        "daily" => 86_400,
        _ => return Err("platform_metrics_granularity_invalid".into()),
    };
    if group_by.is_some_and(|group_by| !matches!(group_by, "region" | "datacenter")) {
        return Err("platform_metrics_group_invalid".into());
    }
    let path = entity_id.map_or_else(
        || format!("/metrics/v2/platform/aggregate/{granularity}"),
        |entity_id| {
            format!(
                "/metrics/v2/platform/entities/{}/{granularity}",
                crate::admin::transport::encode(entity_id)
            )
        },
    );
    let mut base_query = format!(
        "from={}&to={}&metric={}",
        platform_metrics_time(from)?,
        platform_metrics_time(to)?,
        metrics.join(",")
    );
    if let Some(group_by) = group_by {
        base_query.push_str("&group_by=");
        base_query.push_str(group_by);
    }
    base_query.push_str("&limit=10000");
    let first_bucket = from - from % bucket_seconds;
    let last_bucket = (to - 1) - (to - 1) % bucket_seconds;
    Ok(PlatformMetricsRequest {
        path,
        base_query,
        bucket_seconds,
        first_bucket,
        last_bucket,
    })
}

#[cfg(any(test, target_arch = "wasm32"))]
#[allow(clippy::too_many_arguments)]
fn parse_platform_metrics_page(
    response: crate::admin::ApiResponse,
    req: &PlatformMetricsRequest,
    group_by: Option<&str>,
    cursors: &mut BTreeSet<String>,
    row_keys: &mut BTreeSet<(u64, Option<String>)>,
    rows: &mut Vec<Value>,
) -> Result<Option<String>, String> {
    if response.status != 200 {
        return Err(format!("platform_metrics_status_{}", response.status));
    }
    let page = response.body["data"]
        .as_array()
        .ok_or("platform_metrics_shape")?;
    for row in page {
        let timestamp = row["timestamp"]
            .as_str()
            .ok_or("platform_metrics_timestamp_invalid")?;
        let parsed =
            time::OffsetDateTime::parse(timestamp, &time::format_description::well_known::Rfc3339)
                .map_err(|_| "platform_metrics_timestamp_invalid")?;
        let start = u64::try_from(parsed.unix_timestamp())
            .map_err(|_| "platform_metrics_timestamp_invalid")?;
        if start % req.bucket_seconds != 0 || start < req.first_bucket || start > req.last_bucket {
            return Err("platform_metrics_timestamp_out_of_window".into());
        }
        let group = match group_by {
            Some(group_by) => Some(
                row.get(group_by)
                    .and_then(Value::as_str)
                    .filter(|group| !group.trim().is_empty())
                    .ok_or("platform_metrics_group_missing")?
                    .to_owned(),
            ),
            None => None,
        };
        if !row_keys.insert((start, group)) {
            return Err("platform_metrics_duplicate_timestamp".into());
        }
        rows.push(row.clone());
    }
    match response.body.get("next_cursor") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(next)) if !next.is_empty() && cursors.insert(next.clone()) => {
            Ok(Some(next.clone()))
        }
        Some(Value::String(_)) => Err("platform_metrics_pagination_loop".into()),
        Some(_) => Err("platform_metrics_pagination_invalid".into()),
    }
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn fetch_platform_metrics(
    service_id: &str,
    from: u64,
    to: u64,
    metrics: &[&str],
    group_by: Option<&str>,
    fetch: impl FnMut(&str, &str) -> Result<crate::admin::ApiResponse, String>,
) -> Result<Value, String> {
    fetch_platform_entity_metrics(service_id, "hourly", from, to, metrics, group_by, fetch)
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn fetch_platform_entity_metrics(
    entity_id: &str,
    granularity: &str,
    from: u64,
    to: u64,
    metrics: &[&str],
    group_by: Option<&str>,
    fetch: impl FnMut(&str, &str) -> Result<crate::admin::ApiResponse, String>,
) -> Result<Value, String> {
    fetch_platform_metrics_inner(
        Some(entity_id),
        granularity,
        from,
        to,
        metrics,
        group_by,
        fetch,
    )
}

#[cfg(target_arch = "wasm32")]
fn fetch_platform_metrics_inner(
    entity_id: Option<&str>,
    granularity: &str,
    from: u64,
    to: u64,
    metrics: &[&str],
    group_by: Option<&str>,
    mut fetch: impl FnMut(&str, &str) -> Result<crate::admin::ApiResponse, String>,
) -> Result<Value, String> {
    let req = platform_metrics_request(entity_id, granularity, from, to, metrics, group_by)?;
    let mut cursor = None::<String>;
    let mut cursors = BTreeSet::new();
    let mut row_keys = BTreeSet::new();
    let mut rows = Vec::new();
    let mut pages = 0;
    loop {
        let query = cursor.as_ref().map_or_else(
            || req.base_query.clone(),
            |next| {
                format!(
                    "{}&cursor={}",
                    req.base_query,
                    crate::admin::transport::encode(next)
                )
            },
        );
        let response = fetch(&req.path, &query)?;
        pages += 1;
        cursor = parse_platform_metrics_page(
            response,
            &req,
            group_by,
            &mut cursors,
            &mut row_keys,
            &mut rows,
        )?;
        if cursor.is_none() {
            break;
        }
        if pages >= MAX_PLATFORM_METRICS_PAGES {
            return Err("platform_metrics_page_limit".into());
        }
    }
    Ok(json!({"data": rows}))
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn batch_fetch_platform_entity_metrics(
    targets: &[(&str, &[&str])],
    granularity: &str,
    from: u64,
    to: u64,
    mut fetch_batch: impl FnMut(&[(String, String)]) -> Vec<Result<crate::admin::ApiResponse, String>>,
) -> Vec<Result<Value, String>> {
    struct State {
        req: PlatformMetricsRequest,
        cursor: Option<String>,
        cursors: BTreeSet<String>,
        row_keys: BTreeSet<(u64, Option<String>)>,
        rows: Vec<Value>,
        pages: u32,
        done: bool,
    }

    let mut states: Vec<Result<State, String>> = targets
        .iter()
        .map(|(entity_id, metrics)| {
            platform_metrics_request(Some(entity_id), granularity, from, to, metrics, None).map(
                |req| State {
                    req,
                    cursor: None,
                    cursors: BTreeSet::new(),
                    row_keys: BTreeSet::new(),
                    rows: Vec::new(),
                    pages: 0,
                    done: false,
                },
            )
        })
        .collect();

    loop {
        let mut active_indices = Vec::new();
        let mut batch = Vec::new();
        for (idx, state) in states.iter().enumerate() {
            if let Ok(state) = state {
                if !state.done {
                    let query = state.cursor.as_ref().map_or_else(
                        || state.req.base_query.clone(),
                        |next| {
                            format!(
                                "{}&cursor={}",
                                state.req.base_query,
                                crate::admin::transport::encode(next)
                            )
                        },
                    );
                    active_indices.push(idx);
                    batch.push((state.req.path.clone(), query));
                }
            }
        }
        if active_indices.is_empty() {
            break;
        }
        let mut responses = fetch_batch(&batch).into_iter();
        for idx in active_indices {
            let reason = match responses.next() {
                Some(Ok(response)) => {
                    if let Ok(state) = &mut states[idx] {
                        state.pages += 1;
                        match parse_platform_metrics_page(
                            response,
                            &state.req,
                            None,
                            &mut state.cursors,
                            &mut state.row_keys,
                            &mut state.rows,
                        ) {
                            Ok(Some(_)) if state.pages >= MAX_PLATFORM_METRICS_PAGES => {
                                String::from("platform_metrics_page_limit")
                            }
                            Ok(Some(next)) => {
                                state.cursor = Some(next);
                                continue;
                            }
                            Ok(None) => {
                                state.done = true;
                                continue;
                            }
                            Err(reason) => reason,
                        }
                    } else {
                        continue;
                    }
                }
                Some(Err(reason)) => reason,
                None => String::from("platform_metrics_batch_mismatch"),
            };
            states[idx] = Err(reason);
        }
    }

    states
        .into_iter()
        .map(|state| state.map(|s| json!({"data": s.rows})))
        .collect()
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    op: &'static str,
    dataset: &'static str,
    caller: &'static str,
    status: u16,
    cdn_cache: &'static str,
    partition: Option<String>,
}

impl Key {
    fn same_group(&self, other: &Key) -> bool {
        (
            self.op,
            self.dataset,
            self.caller,
            self.status,
            self.cdn_cache,
        ) == (
            other.op,
            other.dataset,
            other.caller,
            other.status,
            other.cdn_cache,
        )
    }
}

/// Retention and Delete Data remove old objects, which the usage page bills from the date in the
/// row's `sample_key`, so their deletion rows are split by day partition.
fn dated_partition(caller: &str, key: &str) -> Option<String> {
    if !matches!(caller, "cron:retention" | "cron:delete_data") {
        return None;
    }
    let start = key.find("/year=")?;
    key.get(start..start + "/year=2000/month=01/day=01".len())
        .map(str::to_owned)
}

#[derive(Default)]
struct Sizes {
    recent: BTreeMap<String, u64>,
    older: BTreeMap<String, u64>,
}

impl Sizes {
    fn insert(&mut self, key: &str, size: u64) {
        if self.recent.len() >= MAX_SIZES {
            self.older = std::mem::take(&mut self.recent);
        }
        self.recent.insert(key.to_owned(), size);
    }

    fn remove(&mut self, key: &str) -> Option<u64> {
        let older = self.older.remove(key);
        self.recent.remove(key).or(older)
    }
}

#[derive(Default)]
struct Row {
    count: u64,
    sample_key: String,
    duration_ms: u64,
    bytes_in: u64,
    bytes_out: u64,
    bytes_deleted: u64,
    bytes_deleted_complete: bool,
}

impl Row {
    fn add(&mut self, other: Row) {
        self.count += other.count;
        self.duration_ms += other.duration_ms;
        self.bytes_in += other.bytes_in;
        self.bytes_out += other.bytes_out;
        self.bytes_deleted += other.bytes_deleted;
        self.bytes_deleted_complete &= other.bytes_deleted_complete;
    }
}

/// Days dated individually per operation, dataset and caller. Anything older is past the 30-day
/// minimum and bills nothing more, so it shares one row, keeping `fos_usage` under its row cap.
const DATED_DAYS: usize = 31;

fn merge_old_days(rows: BTreeMap<Key, Row>) -> Vec<(Key, Row)> {
    let mut merged: Vec<(Key, Row)> = Vec::with_capacity(rows.len());
    let mut days = 0;
    // Newest day first within each group.
    for (key, row) in rows.into_iter().rev() {
        if key.partition.is_some() {
            days = match merged.last() {
                Some((last, _)) if last.partition.is_some() && last.same_group(&key) => days + 1,
                _ => 1,
            };
            if days > DATED_DAYS + 1 {
                if let Some((_, older)) = merged.last_mut() {
                    older.add(row);
                    continue;
                }
            }
        }
        merged.push((key, row));
    }
    merged
}

pub struct UsageAgg {
    caller: Cell<&'static str>,
    harness: RefCell<Option<String>>,
    rows: RefCell<BTreeMap<Key, Row>>,
    sizes: RefCell<Sizes>,
}

impl Default for UsageAgg {
    fn default() -> Self {
        Self {
            caller: Cell::new("unattributed"),
            harness: RefCell::default(),
            rows: RefCell::default(),
            sizes: RefCell::default(),
        }
    }
}

fn dataset_of(path: &str) -> &'static str {
    if path.contains("processed/ops/") || path.contains("meta/") {
        "pq_ops"
    } else if path.contains("processed/rum/") {
        "pq_rum"
    } else if path.contains("processed/") {
        "pq_request"
    } else if path.contains("raw/rum/") {
        "raw_rum"
    } else if path.contains("raw/") {
        "raw_request"
    } else if path.contains("static/") {
        "static"
    } else if path.contains("ops/") {
        "ops"
    } else {
        "unknown"
    }
}

/// Maps a storage op to its billed class per Fastly Object Storage's S3-compatible API pricing.
///
/// Fastly bills only `GetObject` and `HeadObject` as Class B; every other S3 operation
/// (`PutObject`, `CopyObject`, `DeleteObject`, `DeleteObjects`, all `List*`, all multipart,
/// bucket and lifecycle operations) is Class A. A read served from the CDN cache is a hit, not an
/// origin op. See Fastly's Object Storage docs:
/// https://www.fastly.com/documentation/guides/platform/object-storage/working-with-object-storage/#using-the-s3-compatible-api
fn op_class(op: &str, cdn_cache: &str) -> &'static str {
    match (op, cdn_cache) {
        (_, "HIT") => "CDN_HIT",
        ("GET" | "HEAD", _) => "B",
        _ => "A",
    }
}

impl UsageAgg {
    pub fn caller(&self) -> &'static str {
        self.caller.get()
    }

    pub fn set_caller(&self, caller: &'static str) {
        self.caller.set(caller);
    }

    /// Labels every drained row with `label` and prefixes its caller with `harness:` so load-test
    /// usage can be subtracted.
    pub fn mark_harness(&self, label: &str) {
        *self.harness.borrow_mut() = Some(label.to_owned());
    }

    /// Remembers object sizes from a LIST so a later delete can record `bytes_deleted`.
    pub fn note_sizes<'a>(&self, objects: impl IntoIterator<Item = (&'a str, u64)>) {
        let mut sizes = self.sizes.borrow_mut();
        for (key, size) in objects {
            sizes.insert(key, size);
        }
    }

    /// Looks up a previously noted object size without removing it.
    pub fn size_of(&self, key: &str) -> Option<u64> {
        let sizes = self.sizes.borrow();
        sizes
            .recent
            .get(key)
            .or_else(|| sizes.older.get(key))
            .copied()
    }

    pub fn forget_sizes(&self, keys: &[String]) {
        let mut sizes = self.sizes.borrow_mut();
        for key in keys {
            sizes.remove(key);
        }
    }

    /// Credits the remembered sizes of confirmed `DeleteObjects` keys to `bytes_deleted`.
    pub fn record_deleted(&self, keys: &[String]) {
        let mut sizes = self.sizes.borrow_mut();
        let mut totals = BTreeMap::new();
        for key in keys {
            let group = (dataset_of(key), dated_partition(self.caller.get(), key));
            let (_, bytes, complete) = totals.entry(group).or_insert((key, 0, true));
            if let Some(size) = sizes.remove(key) {
                *bytes += size;
            } else {
                *complete = false;
            }
        }
        for (first, bytes, complete) in totals.into_values() {
            self.add_deleted_accounting(first, bytes, complete, false);
        }
    }

    pub fn record_deleted_bytes(&self, first: &str, bytes: u64) {
        self.add_deleted_accounting(first, bytes, true, true);
    }

    fn add_deleted_accounting(&self, first: &str, bytes: u64, complete: bool, authoritative: bool) {
        let key = Key {
            op: "DELETE_OBJECTS",
            dataset: dataset_of(first),
            caller: self.caller.get(),
            status: 200,
            cdn_cache: "DIRECT",
            partition: dated_partition(self.caller.get(), first),
        };
        // Only record_fos bills the bucket-level POST. Dataset credits may belong
        // to several different rows, none of which represents another request.
        let mut rows = self.rows.borrow_mut();
        let row = rows.entry(key).or_insert_with(|| Row {
            sample_key: first.to_owned(),
            bytes_deleted_complete: true,
            ..Default::default()
        });
        row.bytes_deleted += bytes;
        row.bytes_deleted_complete = complete && (authoritative || row.bytes_deleted_complete);
    }

    #[allow(clippy::too_many_arguments)]
    fn add(
        &self,
        op: &'static str,
        path: &str,
        status: Option<u16>,
        cdn_cache: &'static str,
        duration_ms: u64,
        bytes_in: u64,
        bytes_out: u64,
        bytes_deleted: u64,
        bytes_deleted_complete: bool,
    ) {
        let key = Key {
            op,
            dataset: dataset_of(path),
            caller: self.caller.get(),
            status: status.unwrap_or(0),
            cdn_cache,
            partition: (op == "DELETE")
                .then(|| dated_partition(self.caller.get(), path))
                .flatten(),
        };
        let mut rows = self.rows.borrow_mut();
        let row = rows.entry(key).or_insert_with(|| Row {
            bytes_deleted_complete: true,
            ..Default::default()
        });
        if row.count == 0 {
            row.sample_key = path.to_owned();
        }
        row.count += 1;
        row.duration_ms += duration_ms;
        row.bytes_in += bytes_in;
        row.bytes_out += bytes_out;
        row.bytes_deleted += bytes_deleted;
        row.bytes_deleted_complete &= bytes_deleted_complete;
    }

    /// A direct S3 call. A GET with no key is a LIST; its `prefix` query decides the dataset.
    #[allow(clippy::too_many_arguments)]
    pub fn record_fos(
        &self,
        method: &str,
        key: &str,
        query: &str,
        status: Option<u16>,
        duration_ms: u64,
        bytes_in: u64,
        bytes_out: u64,
    ) {
        let mut path = key.to_owned();
        let multipart = query.split('&').any(|param| param.starts_with("uploadId="));
        let op = match method {
            "PUT" if multipart => "UPLOAD_PART",
            "PUT" => "PUT",
            "HEAD" => "HEAD",
            "DELETE" if multipart => "ABORT_MULTIPART",
            "DELETE" => "DELETE",
            "POST" if query == "delete" || query == "delete=" => "DELETE_OBJECTS",
            "POST" if query == "uploads" || query == "uploads=" => "CREATE_MULTIPART",
            "POST" if multipart => "COMPLETE_MULTIPART",
            "GET" if key.is_empty() => {
                path = crate::http::query_value(query, "prefix").unwrap_or_default();
                "LIST"
            }
            "GET" => "GET",
            _ => return,
        };
        let deleted = if op == "DELETE" && status.is_some_and(|s| (200..300).contains(&s)) {
            self.sizes.borrow_mut().remove(key)
        } else {
            None
        };
        let deleted_complete = match op {
            "DELETE" => deleted.is_some(),
            "DELETE_OBJECTS" => true,
            _ => true,
        };
        self.add(
            op,
            &path,
            status,
            "DIRECT",
            duration_ms,
            bytes_in,
            bytes_out,
            deleted.unwrap_or(0),
            deleted_complete,
        );
    }

    /// A read through `/fos` on the front service; a MISS (or unknown) costs one Class B.
    pub fn record_cdn(
        &self,
        key: &str,
        status: Option<u16>,
        cdn_cache: Option<&str>,
        duration_ms: u64,
        bytes_out: u64,
    ) {
        let cache = if cdn_cache == Some("HIT") {
            "HIT"
        } else {
            "MISS"
        };
        self.add(
            "GET",
            key,
            status,
            cache,
            duration_ms,
            0,
            bytes_out,
            0,
            true,
        );
    }

    /// Reads the front served straight from storage to a browser: a MISS costs one Class B.
    pub fn record_browser_reads(
        &self,
        dataset: &'static str,
        cdn_cache: &'static str,
        count: u64,
        bytes_out: u64,
    ) {
        let key = Key {
            op: "GET",
            dataset,
            caller: "browser",
            status: 200,
            cdn_cache,
            partition: None,
        };
        let mut rows = self.rows.borrow_mut();
        let row = rows.entry(key).or_insert_with(|| Row {
            bytes_deleted_complete: true,
            ..Default::default()
        });
        row.count += count;
        row.bytes_out += bytes_out;
    }

    pub fn is_empty(&self) -> bool {
        self.rows.borrow().is_empty()
    }

    /// Takes the accumulated rows, priced with the configured rates.
    pub fn drain_rows(&self, rates: &UsageLogging) -> Vec<Value> {
        let harness = self.harness.borrow().clone();
        merge_old_days(std::mem::take(&mut *self.rows.borrow_mut()))
            .into_iter()
            .map(|(key, row)| {
                let class = op_class(key.op, key.cdn_cache);
                let unit = match class {
                    "A" => rates.class_a_rate_per_1k / 1000.0,
                    "B" => rates.class_b_rate_per_10k / 10_000.0,
                    _ => 0.0,
                };
                let caller = if harness.is_some() {
                    format!("harness:{}", key.caller)
                } else {
                    key.caller.to_owned()
                };
                let mut out = json!({
                    "op": key.op, "op_class": class, "op_count": row.count,
                    "dataset": key.dataset, "sample_key": row.sample_key,
                    "caller": caller, "status_code": key.status,
                    "duration_ms": row.duration_ms, "bytes_in": row.bytes_in,
                    "bytes_out": row.bytes_out, "bytes_deleted": row.bytes_deleted,
                    "bytes_deleted_complete": row.bytes_deleted_complete,
                    "cdn_cache": key.cdn_cache, "est_cost_usd": unit * row.count as f64,
                });
                if let Some(label) = &harness {
                    out["harness"] = json!(label);
                }
                out
            })
            .collect()
    }
}

/// Fastly Stats API fields billed on the app and worker Compute services.
pub const BILLING_FIELDS: [&str; 6] = [
    "compute_requests",
    "compute_execution_time_ms",
    "compute_request_time_billed_ms",
    "bandwidth",
    "kv_store_class_a_operations",
    "kv_store_class_b_operations",
];

/// Stats API fields read from the logged service to size the cost estimate.
pub const TRAFFIC_FIELDS: [&str; 2] = ["requests", "edge_requests"];

/// Sums hourly `{start_time, <field>}` buckets into `(utc_day_start, total)` pairs, oldest first.
pub fn daily_totals(buckets: &[Value], field: &str) -> Vec<(u64, f64)> {
    let mut days = std::collections::BTreeMap::<u64, f64>::new();
    let mut incomplete = BTreeSet::new();
    for bucket in buckets {
        if let Some(start) = bucket["start_time"].as_u64() {
            let day = start - start % 86_400;
            if field == "edge_requests" && bucket[field].is_null() {
                incomplete.insert(day);
            } else {
                *days.entry(day).or_default() += bucket[field].as_f64().unwrap_or(0.0);
            }
        }
    }
    days.into_iter()
        .filter(|(day, _)| !incomplete.contains(day))
        .collect()
}

/// Billed Stats API fields on the front VCL service, besides its hourly `bandwidth`.
pub const FRONT_BILLING_FIELDS: [&str; 3] = [
    "requests",
    "kv_store_class_a_operations",
    "kv_store_class_b_operations",
];

#[cfg(target_arch = "wasm32")]
pub(crate) const FRONT_QUERY_FIELDS: [&str; 4] = [
    "bandwidth",
    "requests",
    "kv_store_class_a_operations",
    "kv_store_class_b_operations",
];

pub const STATIC_FOS_USAGE_KEY: &str = "static_fos_usage";
const MAX_STATIC_FOS_USAGE_JSON_BYTES: usize = 4_096;
const MAX_STATIC_FOS_BYTES: u64 = 1_000_000_000_000_000;
const MAX_STATIC_FOS_OPS: u64 = 1_000_000_000;
const MAX_STATIC_FOS_MIN_DAYS: u64 = 3_650;

/// Non-secret install-level static UI asset accounting read from `fla_config` `static_fos_usage`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticFosUsage {
    pub schema_version: u32,
    pub updated_at: String,
    pub active_bytes: u64,
    pub immutable_bytes: u64,
    pub hashed_bytes: u64,
    pub object_count: u64,
    pub retired_30d_bytes: u64,
    pub billed_floor_bytes: u64,
    pub last_deploy_class_a_ops: u64,
    pub cumulative_class_a_ops: u64,
    pub last_deploy_put_ops: u64,
    pub last_deploy_head_ops: u64,
    pub last_deploy_list_ops: u64,
    pub last_deploy_delete_ops: u64,
    pub min_billed_days: u64,
}

/// Parses and validates `static_fos_usage` strictly; returns `None` when malformed or out of bounds.
pub fn parse_static_fos_usage(raw: &str) -> Option<StaticFosUsage> {
    if raw.is_empty() || raw.len() > MAX_STATIC_FOS_USAGE_JSON_BYTES {
        return None;
    }
    let parsed: StaticFosUsage = serde_json::from_str(raw).ok()?;
    if parsed.schema_version != 1 {
        return None;
    }
    if !parsed.updated_at.ends_with('Z')
        || time::OffsetDateTime::parse(
            &parsed.updated_at,
            &time::format_description::well_known::Rfc3339,
        )
        .is_err()
    {
        return None;
    }
    if [
        parsed.active_bytes,
        parsed.immutable_bytes,
        parsed.hashed_bytes,
        parsed.retired_30d_bytes,
        parsed.billed_floor_bytes,
    ]
    .iter()
    .any(|&v| v > MAX_STATIC_FOS_BYTES)
    {
        return None;
    }
    if [
        parsed.object_count,
        parsed.last_deploy_class_a_ops,
        parsed.cumulative_class_a_ops,
        parsed.last_deploy_put_ops,
        parsed.last_deploy_head_ops,
        parsed.last_deploy_list_ops,
        parsed.last_deploy_delete_ops,
    ]
    .iter()
    .any(|&v| v > MAX_STATIC_FOS_OPS)
    {
        return None;
    }
    if !(1..=MAX_STATIC_FOS_MIN_DAYS).contains(&parsed.min_billed_days) {
        return None;
    }
    if parsed.active_bytes.checked_add(parsed.retired_30d_bytes) != Some(parsed.billed_floor_bytes)
    {
        return None;
    }
    if parsed
        .immutable_bytes
        .checked_add(parsed.hashed_bytes)
        .is_none_or(|sum| sum > parsed.active_bytes)
    {
        return None;
    }
    // HEAD is Class B per shared/pricing_manifest.json; Class A is strictly PUT + LIST + DELETE.
    let expected_class_a = parsed
        .last_deploy_put_ops
        .checked_add(parsed.last_deploy_list_ops)
        .and_then(|sum| sum.checked_add(parsed.last_deploy_delete_ops))?;
    if parsed.last_deploy_class_a_ops != expected_class_a {
        return None;
    }
    if parsed.cumulative_class_a_ops < parsed.last_deploy_class_a_ops {
        return None;
    }
    Some(parsed)
}

/// Reads optional `static_fos_usage` from `fla_config`, returning `None` when absent, unreadable, or invalid.
pub fn read_static_fos_usage(runtime: &impl Runtime) -> Option<StaticFosUsage> {
    let raw = runtime.config(STATIC_FOS_USAGE_KEY).ok().flatten()?;
    parse_static_fos_usage(&raw)
}

pub fn compute_billing(runtime: &impl Runtime, from: u64, to: u64) -> Value {
    match runtime.compute_billing(from, to) {
        Ok(mut billing) => {
            if billing.get("status").is_none() {
                billing["status"] = json!("ok");
            }
            billing
        }
        Err(reason) => json!({
            "status": "unavailable",
            "reason": reason,
            "from": from,
            "to": to,
            "services": [],
        }),
    }
}

/// Sums one Platform Metrics response, returning the total and the first and last bucket start
/// times (unix s) it covered.
pub fn sum_stats_field(
    body: &Value,
    field: &str,
) -> Result<(f64, Option<u64>, Option<u64>), String> {
    let (total, first, last, _) = stats_field_buckets(body, field)?;
    Ok((total, first, last))
}

pub type StatsBuckets = (f64, Option<u64>, Option<u64>, Vec<Value>);

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn verify_scorer_account_responses(
    app: Result<Value, String>,
    scorer: Result<Value, String>,
) -> Result<(), String> {
    let app = app.map_err(|_| "scorer_account_unavailable")?;
    let scorer = scorer.map_err(|_| "scorer_account_unavailable")?;
    let shared = app["customer_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .is_some_and(|id| scorer["customer_id"].as_str() == Some(id));
    if shared {
        Ok(())
    } else {
        Err("scorer_account_unavailable".into())
    }
}

#[cfg(test)]
pub(crate) fn verify_scorer_account(
    app_id: &str,
    scorer_id: &str,
    mut fetch: impl FnMut(&str, bool) -> Result<Value, String>,
) -> Result<(), String> {
    let app = fetch(app_id, false);
    let scorer = fetch(scorer_id, true);
    verify_scorer_account_responses(app, scorer)
}

#[cfg(any(test, target_arch = "wasm32"))]
fn discover_attached_scorer(
    service_id: &str,
    mut fetch: impl FnMut(&str, &str) -> Result<Value, String>,
) -> Result<String, String> {
    let api_error = || String::from("scorer_discovery_api_error");
    let sid = crate::admin::transport::encode(service_id);
    let monitored = fetch(&format!("/service/{sid}/details"), "").map_err(|_| api_error())?;
    let customer = monitored["customer_id"].as_str().ok_or_else(api_error)?;
    let version = monitored["active_version"]["number"]
        .as_u64()
        .ok_or_else(api_error)?;
    let base = format!("/service/{sid}/version/{version}");
    let backends = fetch(&format!("{base}/backend"), "").map_err(|_| api_error())?;
    let backend = backends
        .as_array()
        .ok_or_else(api_error)?
        .iter()
        .find(|b| b["name"].as_str() == Some("session_scorer"))
        .and_then(|b| b["address"].as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| String::from("scorer_backend_absent"))?;
    let vcl = fetch(&format!("{base}/generated_vcl"), "").map_err(|_| api_error())?;
    let vcl_content = vcl["content"].as_str().ok_or_else(api_error)?;
    if !vcl_content
        .lines()
        .any(|line| line.trim() == "set req.backend = F_session_scorer;")
    {
        return Err(String::from("scorer_vcl_missing"));
    }
    let expected_name = format!("Session Scoring Service for {service_id}");
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("name", &expected_name)
        .finish();
    let scorer = fetch("/service/search", &query).map_err(|err| {
        if err == "scorer_service_not_found" {
            err
        } else {
            api_error()
        }
    })?;
    if scorer["name"].as_str() != Some(&expected_name) {
        return Err(String::from("scorer_service_not_found"));
    }
    if scorer["customer_id"].as_str() != Some(customer) {
        return Err(String::from("scorer_customer_mismatch"));
    }
    let scorer_id = scorer["id"]
        .as_str()
        .filter(|s| !s.is_empty() && *s != service_id)
        .ok_or_else(|| String::from("scorer_service_not_found"))?;
    let encoded = crate::admin::transport::encode(scorer_id);
    let details = fetch(&format!("/service/{encoded}/details"), "").map_err(|_| api_error())?;
    if details["customer_id"].as_str() != Some(customer) {
        return Err(String::from("scorer_customer_mismatch"));
    }
    let scorer_version = details["active_version"]["number"]
        .as_u64()
        .ok_or_else(api_error)?;
    let domains = fetch(
        &format!("/service/{encoded}/version/{scorer_version}/domain"),
        "",
    )
    .map_err(|_| api_error())?;
    if !domains
        .as_array()
        .ok_or_else(api_error)?
        .iter()
        .any(|d| d["name"].as_str() == Some(backend))
    {
        return Err(String::from("scorer_domain_mismatch"));
    }
    Ok(scorer_id.to_owned())
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn scorer_billing_target(
    runtime: &impl Runtime,
) -> Result<Option<(String, String)>, String> {
    let service = crate::admin::active_service(runtime)
        .map_err(|_| "scorer_service_unavailable")?
        .ok_or("scorer_service_unavailable")?;
    let attached = matches!(
        service.capture,
        crate::admin::Capture::Attached | crate::admin::Capture::Terraform
    );
    if !attached && !service.scoring.as_ref().is_some_and(|s| s.enabled) {
        return Ok(None);
    }
    let token = runtime
        .secret(&service.fastly_token_ref)
        .map_err(|_| "scorer_credential_unavailable")?
        .filter(|s| !s.trim().is_empty())
        .ok_or("scorer_credential_unavailable")?;
    let id = if attached {
        discover_attached_scorer(&service.service_id, |path, query| {
            let response = runtime.admin_api(crate::admin::ApiRequest {
                method: "GET",
                path,
                query,
                token: &token,
                body: None,
                timeout: crate::admin::transport::FASTLY_API_TIMEOUT,
            })?;
            if !(200..300).contains(&response.status) {
                if path == "/service/search" && response.status == 404 {
                    return Err("scorer_service_not_found".into());
                }
                return Err("scorer_discovery_api_error".into());
            }
            Ok(response.body)
        })?
    } else {
        service
            .scoring
            .filter(|s| !s.scoring_service_id.is_empty())
            .map(|s| s.scoring_service_id)
            .ok_or("scorer_service_unavailable")?
    };
    Ok(Some((id, token)))
}

/// The scorer's billing record (`role: "scorer"`) from its Platform Metrics response.
#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn scorer_billing_service_with_bucket_seconds(
    scorer_id: &str,
    body: &Value,
    bucket_seconds: u64,
) -> Result<Value, String> {
    let mut service = json!({"role": "scorer", "service_id": scorer_id});
    for field in BILLING_FIELDS {
        record_billing_field_with_bucket_seconds(&mut service, field, body, bucket_seconds)?;
    }
    Ok(service)
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn build_front_billing_service(
    front_id: &str,
    body: &Value,
    bucket_seconds: u64,
) -> Result<Value, String> {
    let (total, first, last, buckets) = billing_stats_field_buckets(body, "bandwidth")?;
    let mut service = json!({
        "role": "front",
        "service_id": front_id,
        "bandwidth": total,
        "bandwidth_buckets": buckets,
        "covered_from": first,
        "covered_to": last.map(|start| start + bucket_seconds),
    });
    for field in FRONT_BILLING_FIELDS {
        if matches!(
            field,
            "requests" | "kv_store_class_a_operations" | "kv_store_class_b_operations"
        ) {
            let (total, _, _, buckets) = billing_stats_field_buckets(body, field)?;
            let bucket_key = match field {
                "requests" => "requests_buckets",
                "kv_store_class_a_operations" => "kv_class_a_buckets",
                _ => "kv_class_b_buckets",
            };
            service[field] = total.into();
            service[bucket_key] = buckets.into();
        } else {
            service[field] = sum_stats_field(body, field)?.0.into();
        }
    }
    Ok(service)
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) struct RoleBillingInput {
    pub role: &'static str,
    pub service_id: Option<String>,
    pub result: Result<Value, String>,
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn assemble_compute_billing(
    from: u64,
    to: u64,
    granularity: &str,
    bucket_seconds: u64,
    role_inputs: Vec<RoleBillingInput>,
    secrets: Result<(String, usize), String>,
    scorer: Option<(Option<String>, Result<Value, String>)>,
) -> Value {
    let mut services = Vec::new();
    let mut roles = serde_json::Map::new();
    let mut queried_metrics_roles = 0usize;
    let mut empty_metrics_roles = 0usize;
    let mut first_error: Option<String> = None;

    for input in role_inputs {
        let built = match (input.service_id, input.result) {
            (Some(id), Ok(body)) => {
                queried_metrics_roles += 1;
                if input.role == "front" {
                    build_front_billing_service(&id, &body, bucket_seconds)
                } else {
                    let mut service = json!({"role": input.role, "service_id": id});
                    let mut err = None;
                    for field in BILLING_FIELDS {
                        if let Err(reason) = record_billing_field_with_bucket_seconds(
                            &mut service,
                            field,
                            &body,
                            bucket_seconds,
                        ) {
                            err = Some(reason);
                            break;
                        }
                    }
                    err.map_or(Ok(service), Err)
                }
            }
            (_, Err(reason)) if reason == "not_configured" => {
                roles.insert(
                    input.role.to_owned(),
                    json!({"available": false, "reason": "not_configured"}),
                );
                continue;
            }
            (_, Err(reason)) => {
                queried_metrics_roles += 1;
                Err(reason)
            }
            (None, Ok(_)) => {
                queried_metrics_roles += 1;
                Err(String::from("platform_metrics_missing"))
            }
        };
        match built {
            Ok(service) => {
                services.push(service);
                roles.insert(input.role.to_owned(), json!({"available": true}));
            }
            Err(reason) if reason == "platform_metrics_empty" => {
                empty_metrics_roles += 1;
                roles.insert(
                    input.role.to_owned(),
                    json!({"available": false, "empty": true, "reason": reason}),
                );
            }
            Err(reason) => {
                if first_error.is_none() {
                    first_error = Some(reason.clone());
                }
                roles.insert(
                    input.role.to_owned(),
                    json!({"available": false, "reason": reason}),
                );
            }
        }
    }

    let secret_store = match secrets {
        Ok((store_id, count)) => {
            roles.insert("secrets".to_owned(), json!({"available": true}));
            Some(json!({"store_id": store_id, "secrets": count}))
        }
        Err(reason) => {
            if first_error.is_none() {
                first_error = Some(reason.clone());
            }
            roles.insert(
                "secrets".to_owned(),
                json!({"available": false, "reason": reason}),
            );
            None
        }
    };

    let mut scorer_unavailable = None;
    if let Some((scorer_id, result)) = scorer {
        queried_metrics_roles += 1;
        let built = match (scorer_id, result) {
            (Some(id), Ok(body)) => {
                scorer_billing_service_with_bucket_seconds(&id, &body, bucket_seconds)
            }
            (_, Err(reason)) => Err(reason),
            (None, Ok(_)) => Err(String::from("scorer_service_unavailable")),
        };
        match built {
            Ok(service) => {
                services.push(service);
                roles.insert("scorer".to_owned(), json!({"available": true}));
            }
            Err(reason) if reason == "platform_metrics_empty" => {
                empty_metrics_roles += 1;
                roles.insert(
                    "scorer".to_owned(),
                    json!({"available": false, "empty": true, "reason": reason}),
                );
                scorer_unavailable = Some(reason);
            }
            Err(reason) => {
                if first_error.is_none() {
                    first_error = Some(reason.clone());
                }
                roles.insert(
                    "scorer".to_owned(),
                    json!({"available": false, "reason": reason}),
                );
                scorer_unavailable = Some(reason);
            }
        }
    }

    let all_empty = queried_metrics_roles > 0 && empty_metrics_roles == queried_metrics_roles;
    let nothing_succeeded = services.is_empty() && secret_store.is_none() && !all_empty;
    let status = if nothing_succeeded {
        "unavailable"
    } else if first_error.is_some() || (!all_empty && empty_metrics_roles > 0) {
        "partial"
    } else {
        "ok"
    };
    let by = if granularity == "daily" {
        "day"
    } else {
        "hour"
    };
    let mut billing = json!({
        "status": status,
        "available": !nothing_succeeded,
        "from": from,
        "to": to,
        "by": by,
        "services": services,
        "roles": roles,
    });
    if all_empty {
        billing["empty"] = json!(true);
        billing["reason"] = json!("platform_metrics_empty");
    } else if nothing_succeeded {
        billing["reason"] =
            json!(first_error.unwrap_or_else(|| "compute_billing_unavailable".into()));
    }
    if let Some(store) = secret_store {
        billing["secret_store"] = store;
    }
    if let Some(reason) = scorer_unavailable {
        billing["scorer_unavailable"] = reason.into();
    }
    billing
}

pub fn record_billing_field(service: &mut Value, field: &str, body: &Value) -> Result<(), String> {
    record_billing_field_with_bucket_seconds(service, field, body, 3_600)
}

pub(crate) fn record_billing_field_with_bucket_seconds(
    service: &mut Value,
    field: &str,
    body: &Value,
    bucket_seconds: u64,
) -> Result<(), String> {
    let (total, first, last, buckets) = billing_stats_field_buckets(body, field)?;
    let bucket_key = match field {
        "kv_store_class_a_operations" => Some("kv_class_a_buckets".to_string()),
        "kv_store_class_b_operations" => Some("kv_class_b_buckets".to_string()),
        "compute_requests" | "compute_execution_time_ms" | "compute_request_time_billed_ms" => {
            Some(format!("{field}_buckets"))
        }
        _ => None,
    };
    service[field] = total.into();
    if let Some(key) = bucket_key {
        service[key] = buckets.into();
    }
    service["covered_from"] = first.into();
    service["covered_to"] = last.map(|start| start + bucket_seconds).into();
    Ok(())
}

pub(crate) fn billing_stats_field_buckets(
    body: &Value,
    field: &str,
) -> Result<StatsBuckets, String> {
    let result = stats_field_buckets(body, field)?;
    if result.1.is_none() {
        return Err("platform_metrics_empty".into());
    }
    Ok(result)
}

/// Sums one Platform Metrics response and returns `(total, first, last, buckets)` where each bucket
/// has `{"start_time": u64, "<field>": f64}`. Missing edge counts stay unknown, not sparse zeros.
pub fn stats_field_buckets(body: &Value, field: &str) -> Result<StatsBuckets, String> {
    let rows = body["data"].as_array().ok_or("platform_metrics_shape")?;
    let mut total = 0.0;
    let (mut first, mut last) = (None::<u64>, None::<u64>);
    let mut starts = BTreeSet::new();
    let mut buckets = Vec::with_capacity(rows.len());
    for row in rows {
        let timestamp = row["timestamp"]
            .as_str()
            .ok_or("platform_metrics_timestamp_invalid")?;
        let timestamp =
            time::OffsetDateTime::parse(timestamp, &time::format_description::well_known::Rfc3339)
                .map_err(|_| "platform_metrics_timestamp_invalid")?;
        let start = u64::try_from(timestamp.unix_timestamp())
            .map_err(|_| "platform_metrics_timestamp_invalid")?;
        if !starts.insert(start) {
            return Err("platform_metrics_duplicate_timestamp".into());
        }
        let value = row
            .get(field)
            .map(|value| value.as_f64().ok_or("platform_metrics_value_invalid"))
            .transpose()?
            .unwrap_or(0.0);
        total += value;
        first = Some(first.map_or(start, |f| f.min(start)));
        last = Some(last.map_or(start, |l| l.max(start)));
        if field == "edge_requests" && row.get(field).is_none() {
            buckets.push(json!({"start_time": start}));
        } else {
            buckets.push(json!({"start_time": start, field: value}));
        }
    }
    Ok((total, first, last, buckets))
}

#[cfg(test)]
mod billing_tests {
    use super::{
        daily_totals, dataset_of, record_billing_field, sum_stats_field, UsageAgg, BILLING_FIELDS,
    };
    use crate::auth::settings::UsageLogging;
    use serde_json::json;

    #[test]
    fn attached_scorer_requires_active_backend_and_matching_service_domain() {
        let run = |domain: &str, active: bool| {
            super::discover_attached_scorer("customer-service", |path, _query| {
                Ok(match path {
                    "/service/customer-service/details" => json!({
                        "customer_id": "customer", "active_version": {"number": 7}
                    }),
                    "/service/customer-service/version/7/backend" => {
                        json!([{"name": "session_scorer", "address": "score.example"}])
                    }
                    "/service/customer-service/version/7/generated_vcl" => json!({
                        "content": if active { "set req.backend = F_session_scorer;" } else { "" }
                    }),
                    "/service/search" => json!({
                        "id": "scorer", "name": "Session Scoring Service for customer-service",
                        "customer_id": "customer"
                    }),
                    "/service/scorer/details" => json!({
                        "customer_id": "customer", "active_version": {"number": 3}
                    }),
                    "/service/scorer/version/3/domain" => json!([{"name": domain}]),
                    _ => panic!("unexpected API path {path}"),
                })
            })
        };
        assert_eq!(run("score.example", true).unwrap(), "scorer");
        assert_eq!(
            run("another.example", true),
            Err("scorer_domain_mismatch".into())
        );
        assert_eq!(
            run("score.example", false),
            Err("scorer_vcl_missing".into())
        );
    }

    #[test]
    fn attached_scorer_reports_specific_discovery_error_codes() {
        let missing_backend = super::discover_attached_scorer("customer-service", |path, _| {
            Ok(match path {
                "/service/customer-service/details" => json!({
                    "customer_id": "customer", "active_version": {"number": 7}
                }),
                "/service/customer-service/version/7/backend" => {
                    json!([{"name": "other_backend", "address": "other.example"}])
                }
                _ => panic!("unexpected API path {path}"),
            })
        });
        assert_eq!(missing_backend, Err("scorer_backend_absent".into()));

        let missing_vcl = super::discover_attached_scorer("customer-service", |path, _| {
            Ok(match path {
                "/service/customer-service/details" => json!({
                    "customer_id": "customer", "active_version": {"number": 7}
                }),
                "/service/customer-service/version/7/backend" => {
                    json!([{"name": "session_scorer", "address": "score.example"}])
                }
                "/service/customer-service/version/7/generated_vcl" => {
                    json!({"content": "sub vcl_recv {}"})
                }
                _ => panic!("unexpected API path {path}"),
            })
        });
        assert_eq!(missing_vcl, Err("scorer_vcl_missing".into()));

        let search_not_found =
            super::discover_attached_scorer("customer-service", |path, _| match path {
                "/service/customer-service/details" => Ok(json!({
                    "customer_id": "customer", "active_version": {"number": 7}
                })),
                "/service/customer-service/version/7/backend" => {
                    Ok(json!([{"name": "session_scorer", "address": "score.example"}]))
                }
                "/service/customer-service/version/7/generated_vcl" => {
                    Ok(json!({"content": "set req.backend = F_session_scorer;"}))
                }
                "/service/search" => Err("scorer_service_not_found".into()),
                _ => panic!("unexpected API path {path}"),
            });
        assert_eq!(search_not_found, Err("scorer_service_not_found".into()));

        let customer_mismatch = super::discover_attached_scorer("customer-service", |path, _| {
            Ok(match path {
                "/service/customer-service/details" => json!({
                    "customer_id": "customer", "active_version": {"number": 7}
                }),
                "/service/customer-service/version/7/backend" => {
                    json!([{"name": "session_scorer", "address": "score.example"}])
                }
                "/service/customer-service/version/7/generated_vcl" => {
                    json!({"content": "set req.backend = F_session_scorer;"})
                }
                "/service/search" => json!({
                    "id": "scorer",
                    "name": "Session Scoring Service for customer-service",
                    "customer_id": "other-customer"
                }),
                _ => panic!("unexpected API path {path}"),
            })
        });
        assert_eq!(customer_mismatch, Err("scorer_customer_mismatch".into()));

        let details_customer_mismatch =
            super::discover_attached_scorer("customer-service", |path, _| {
                Ok(match path {
                    "/service/customer-service/details" => json!({
                        "customer_id": "customer", "active_version": {"number": 7}
                    }),
                    "/service/customer-service/version/7/backend" => {
                        json!([{"name": "session_scorer", "address": "score.example"}])
                    }
                    "/service/customer-service/version/7/generated_vcl" => {
                        json!({"content": "set req.backend = F_session_scorer;"})
                    }
                    "/service/search" => json!({
                        "id": "scorer",
                        "name": "Session Scoring Service for customer-service",
                        "customer_id": "customer"
                    }),
                    "/service/scorer/details" => json!({
                        "customer_id": "other-customer", "active_version": {"number": 3}
                    }),
                    _ => panic!("unexpected API path {path}"),
                })
            });
        assert_eq!(
            details_customer_mismatch,
            Err("scorer_customer_mismatch".into())
        );

        let wrong_name = super::discover_attached_scorer("customer-service", |path, _| {
            Ok(match path {
                "/service/customer-service/details" => json!({
                    "customer_id": "customer", "active_version": {"number": 7}
                }),
                "/service/customer-service/version/7/backend" => {
                    json!([{"name": "session_scorer", "address": "score.example"}])
                }
                "/service/customer-service/version/7/generated_vcl" => {
                    json!({"content": "set req.backend = F_session_scorer;"})
                }
                "/service/search" => json!({
                    "id": "scorer", "name": "Other Service", "customer_id": "customer"
                }),
                _ => panic!("unexpected API path {path}"),
            })
        });
        assert_eq!(wrong_name, Err("scorer_service_not_found".into()));
    }

    #[test]
    fn attached_scorer_reports_api_failure_as_unavailable() {
        let result =
            super::discover_attached_scorer(
                "customer-service",
                |_, _| Err("request_failed".into()),
            );
        assert_eq!(result, Err("scorer_discovery_api_error".into()));
    }

    #[test]
    fn scorer_must_share_the_app_account_before_combining_allowances() {
        let run = |scorer_customer: Option<&str>| {
            super::verify_scorer_account("app", "scorer", |id, scorer_token| {
                match (id, scorer_token) {
                    ("app", false) => Ok(json!({"customer_id": "account-a"})),
                    ("scorer", true) => Ok(json!({"customer_id": scorer_customer})),
                    _ => panic!("wrong service or credential"),
                }
            })
        };
        assert!(run(Some("account-a")).is_ok());
        assert!(run(Some("account-b")).is_err());
        assert!(run(None).is_err());
    }

    #[test]
    fn dataset_of_classifies_meta_as_pq_ops() {
        assert_eq!(dataset_of("meta/cloud_dr_state.json"), "pq_ops");
        assert_eq!(dataset_of("tenant/meta/cloud_dr_state.json"), "pq_ops");
        assert_eq!(dataset_of("processed/ops/usage.parquet"), "pq_ops");
        assert_eq!(dataset_of("processed/rum/a.parquet"), "pq_rum");
        assert_eq!(dataset_of("processed/request/a.parquet"), "pq_request");
        assert_eq!(dataset_of("raw/rum/a.zst"), "raw_rum");
        assert_eq!(dataset_of("raw/request/a.zst"), "raw_request");
        assert_eq!(dataset_of("static/index.html"), "static");
        assert_eq!(dataset_of("ops/something"), "ops");

        let agg = UsageAgg::default();
        agg.set_caller("admin:dr_state");
        agg.record_fos("PUT", "meta/cloud_dr_state.json", "", Some(200), 1, 512, 0);
        let rows = agg.drain_rows(&UsageLogging::default());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["dataset"], "pq_ops");
        assert_eq!(rows[0]["op_class"], "A");
    }

    #[test]
    fn multipart_posts_and_bulk_delete_charge_per_request_not_per_dataset() {
        let agg = UsageAgg::default();
        let key = "processed/rum/foo";
        agg.record_fos("POST", key, "uploads", Some(200), 1, 0, 0);
        agg.record_fos("PUT", key, "partNumber=1&uploadId=id", Some(200), 1, 8, 0);
        agg.record_fos("POST", key, "uploadId=delete-id", Some(200), 1, 0, 0);
        agg.record_fos("POST", "", "delete", Some(200), 1, 0, 0);
        agg.note_sizes([(key, 8)]);
        agg.record_deleted(&[key.into()]);
        let rows = agg.drain_rows(&UsageLogging::default());
        assert!(rows.iter().all(|row| row["op_class"] == "A"));
        assert_eq!(
            rows.iter()
                .map(|row| row["op_count"].as_u64().unwrap())
                .sum::<u64>(),
            4
        );
        assert_eq!(
            rows.iter()
                .filter(|row| row["op"] == "DELETE_OBJECTS")
                .map(|row| row["op_count"].as_u64().unwrap())
                .sum::<u64>(),
            1
        );
        assert!(rows
            .iter()
            .any(|row| row["dataset"] == "pq_rum" && row["bytes_deleted"] == 8));
    }

    #[test]
    fn retention_and_delete_data_date_each_deleted_day() {
        let keys = [
            "processed/request/year=2027/month=01/day=01/hour=05/a.parquet",
            "processed/request/year=2027/month=01/day=02/hour=05/b.parquet",
            "raw/request/year=2027/month=01/day=02/hour=06/c.zst",
        ]
        .map(String::from);
        let deletions = |caller| {
            let agg = UsageAgg::default();
            agg.set_caller(caller);
            agg.record_fos("POST", "", "delete", Some(200), 1, 0, 0);
            agg.note_sizes(keys.iter().map(String::as_str).zip([1, 2, 4]));
            agg.record_deleted(&keys);
            agg.drain_rows(&UsageLogging::default())
                .into_iter()
                .filter(|row| row["bytes_deleted"] != 0)
                .map(|row| {
                    (
                        row["bytes_deleted"].as_u64().unwrap(),
                        row["sample_key"].as_str().unwrap().to_owned(),
                    )
                })
                .collect::<std::collections::BTreeSet<_>>()
        };
        for caller in ["cron:retention", "cron:delete_data"] {
            assert_eq!(
                deletions(caller),
                [
                    (1, keys[0].clone()),
                    (2, keys[1].clone()),
                    (4, keys[2].clone())
                ]
                .into()
            );
        }
        // Other deletions are billed from the delete, so their days stay together.
        assert_eq!(deletions("cron:request_compact").len(), 2);
    }

    #[test]
    fn deleted_days_past_the_newest_31_share_one_row() {
        let keys = (1..=40)
            .map(|i| {
                let (month, day) = if i <= 31 { (1, i) } else { (2, i - 31) };
                format!("processed/request/year=2027/month={month:02}/day={day:02}/hour=00/a")
            })
            .collect::<Vec<_>>();
        let agg = UsageAgg::default();
        agg.set_caller("cron:delete_data");
        agg.note_sizes(keys.iter().map(|key| (key.as_str(), 1)));
        agg.record_deleted(&keys);
        let rows = agg.drain_rows(&UsageLogging::default());
        assert_eq!(rows.len(), 32);
        assert_eq!(
            rows.iter()
                .map(|row| row["bytes_deleted"].as_u64().unwrap())
                .sum::<u64>(),
            40
        );
        // The shared row takes the newest of its days, which is still over 30 days old.
        let shared = rows.iter().find(|row| row["bytes_deleted"] == 9).unwrap();
        assert_eq!(shared["sample_key"], keys[8]);
    }

    #[test]
    fn listed_sizes_of_a_delete_round_survive_earlier_listings() {
        let agg = UsageAgg::default();
        let names = |range: std::ops::Range<u32>| {
            range
                .map(|i| format!("processed/request/{i:05}.parquet"))
                .collect::<Vec<_>>()
        };
        let kept = names(0..12_000);
        agg.note_sizes(kept.iter().map(|key| (key.as_str(), 1)));
        let round = names(20_000..30_000);
        agg.note_sizes(round.iter().map(|key| (key.as_str(), 1)));
        agg.record_deleted(&round);
        let rows = agg.drain_rows(&UsageLogging::default());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["bytes_deleted"], 10_000);
        assert_eq!(rows[0]["bytes_deleted_complete"], true);
    }

    #[test]
    fn op_class_matches_fastly_object_storage_classification() {
        use super::op_class;
        // Only GetObject/HeadObject are Class B; everything else is Class A.
        for op in ["GET", "HEAD"] {
            assert_eq!(op_class(op, "MISS"), "B", "{op} should be Class B");
        }
        for op in [
            "PUT",
            "LIST",
            "POST",
            "DELETE",
            "DELETE_OBJECTS",
            "COPY",
            "CREATE_MULTIPART",
            "UPLOAD_PART",
            "COMPLETE_MULTIPART",
            "HEAD_BUCKET",
        ] {
            assert_eq!(op_class(op, "MISS"), "A", "{op} should be Class A");
        }
        // A cached read is a CDN hit regardless of the op.
        assert_eq!(op_class("GET", "HIT"), "CDN_HIT");

        let agg = UsageAgg::default();
        agg.set_caller("admin:test");
        agg.record_fos("DELETE", "processed/ops/a.parquet", "", Some(204), 1, 0, 0);
        agg.record_fos("POST", "", "delete", Some(200), 1, 0, 0);
        let rates = UsageLogging::default();
        let rows = agg.drain_rows(&rates);
        let unit_a = rates.class_a_rate_per_1k / 1000.0;
        for op in ["DELETE", "DELETE_OBJECTS"] {
            let row = rows
                .iter()
                .find(|r| r["op"] == op)
                .unwrap_or_else(|| panic!("missing op {op}"));
            assert_eq!(row["op_class"], "A");
            assert_eq!(row["est_cost_usd"], unit_a);
        }
    }

    #[test]
    fn keeps_the_hourly_buckets_of_every_compute_and_kv_billing_field() {
        let hour = 1_793_469_600u64;
        let mut service = json!({"role": "app", "service_id": "svc"});
        for field in BILLING_FIELDS {
            let body = json!({"data": [
                {"timestamp": "2026-10-31T18:00:00Z", field: 2.0},
                {"timestamp": "2026-10-31T19:00:00Z", field: 3.0},
            ], "next_cursor": null});
            record_billing_field(&mut service, field, &body).unwrap();
        }
        for field in BILLING_FIELDS {
            assert_eq!(service[field], 5.0, "{field}");
        }
        for (key, field) in [
            ("compute_requests_buckets", "compute_requests"),
            (
                "compute_execution_time_ms_buckets",
                "compute_execution_time_ms",
            ),
            (
                "compute_request_time_billed_ms_buckets",
                "compute_request_time_billed_ms",
            ),
            ("kv_class_a_buckets", "kv_store_class_a_operations"),
            ("kv_class_b_buckets", "kv_store_class_b_operations"),
        ] {
            assert_eq!(
                service[key],
                json!([
                    {"start_time": hour, field: 2.0},
                    {"start_time": hour + 3_600, field: 3.0},
                ]),
                "{key}"
            );
        }
        assert!(service.get("bandwidth_buckets").is_none());
        assert_eq!(service["covered_from"], hour);
        assert_eq!(service["covered_to"], hour + 7_200);
    }

    #[test]
    fn harness_mark_labels_and_prefixes_every_drained_row() {
        let usage = UsageAgg::default();
        usage.set_caller("api:file");
        usage.record_fos(
            "GET",
            "processed/request/a.parquet",
            "",
            Some(200),
            1,
            0,
            10,
        );
        let plain = usage.drain_rows(&UsageLogging::default());
        assert_eq!(plain[0]["caller"], "api:file");
        assert!(plain[0].get("harness").is_none());

        usage.mark_harness("camp-p10-s1");
        usage.record_fos(
            "GET",
            "processed/request/a.parquet",
            "",
            Some(200),
            1,
            0,
            10,
        );
        let rows = usage.drain_rows(&UsageLogging::default());
        assert_eq!(rows[0]["caller"], "harness:api:file");
        assert_eq!(rows[0]["harness"], "camp-p10-s1");
    }

    #[test]
    fn sums_a_stats_field_and_reports_the_covered_buckets() {
        let body = json!({"data": [
            {"compute_requests": 35, "timestamp": "2026-10-31T18:00:00Z"},
            {"compute_requests": 30, "timestamp": "2026-10-31T19:00:00Z"},
            {"timestamp": "2026-10-31T20:00:00Z"},
        ]});
        assert_eq!(
            sum_stats_field(&body, "compute_requests").unwrap(),
            (65.0, Some(1_793_469_600), Some(1_793_476_800))
        );
        let ms = json!({"data": [{"compute_execution_time_ms": 1.25, "timestamp": "1970-01-01T00:00:01Z"}]});
        assert_eq!(
            sum_stats_field(&ms, "compute_execution_time_ms").unwrap().0,
            1.25
        );
    }

    #[test]
    fn edge_traffic_keeps_explicit_zero_but_omits_incomplete_days() {
        let body = json!({"data": [
            {"timestamp": "1970-01-01T00:00:00Z", "requests": 10, "edge_requests": 5},
            {"timestamp": "1970-01-01T01:00:00Z", "requests": 10},
            {"timestamp": "1970-01-02T00:00:00Z", "requests": 10, "edge_requests": 0}
        ]});
        let buckets = super::stats_field_buckets(&body, "edge_requests")
            .unwrap()
            .3;
        assert_eq!(daily_totals(&buckets, "edge_requests"), vec![(86_400, 0.0)]);
    }

    #[test]
    fn groups_hourly_buckets_into_utc_days() {
        let day = 1_793_404_800u64;
        let buckets = [
            json!({"start_time": day + 82_800, "requests": 5.0}),
            json!({"start_time": day, "requests": 2.0}),
            json!({"start_time": day + 86_400, "requests": 7.0}),
            json!({"start_time": day + 3_600}),
        ];
        assert_eq!(
            daily_totals(&buckets, "requests"),
            vec![(day, 7.0), (day + 86_400, 7.0)]
        );
    }

    #[test]
    fn rejects_malformed_platform_rows() {
        assert!(sum_stats_field(
            &json!({"data": [
                {"timestamp": "not-a-time", "compute_requests": 1}
            ]}),
            "compute_requests"
        )
        .is_err());
        assert!(sum_stats_field(&json!({"next_cursor": null}), "compute_requests").is_err());
    }

    #[test]
    fn rejects_present_nonnumeric_platform_metrics() {
        for value in [json!(null), json!("invalid")] {
            let body = json!({"data": [
                {"timestamp": "2026-10-31T18:00:00Z", "compute_requests": value}
            ]});
            assert!(sum_stats_field(&body, "compute_requests").is_err());
        }
    }

    #[test]
    fn empty_platform_metrics_are_valid_for_traffic_but_unavailable_for_billing() {
        let body = json!({"data": []});
        assert_eq!(
            sum_stats_field(&body, "compute_requests").unwrap(),
            (0.0, None, None)
        );
        assert!(record_billing_field(&mut json!({}), "compute_requests", &body).is_err());
    }

    #[test]
    fn rejects_duplicate_platform_timestamps() {
        let body = json!({"data": [
            {"timestamp": "2026-10-31T18:00:00Z", "compute_requests": 1},
            {"timestamp": "2026-10-31T18:00:00+00:00", "compute_requests": 2},
        ]});
        assert!(sum_stats_field(&body, "compute_requests").is_err());
    }

    #[test]
    fn record_cdn_preserves_class_b_and_cdn_cache_for_misses() {
        let agg = UsageAgg::default();
        agg.set_caller("api:file");
        agg.record_cdn(
            "processed/request/a.parquet",
            Some(200),
            Some("MISS"),
            5,
            4096,
        );
        agg.record_cdn(
            "processed/request/b.parquet",
            Some(200),
            Some("HIT"),
            1,
            2048,
        );
        agg.record_fos(
            "GET",
            "processed/request/c.parquet",
            "",
            Some(200),
            2,
            0,
            1024,
        );
        let rates = UsageLogging::default();
        let rows = agg.drain_rows(&rates);
        let miss = rows.iter().find(|r| r["cdn_cache"] == "MISS").unwrap();
        assert_eq!(miss["op_class"], "B");
        assert_eq!(miss["op_count"], 1);
        assert_eq!(miss["bytes_out"], 4096);
        assert_eq!(miss["est_cost_usd"], rates.class_b_rate_per_10k / 10_000.0);
        let hit = rows.iter().find(|r| r["cdn_cache"] == "HIT").unwrap();
        assert_eq!(hit["op_class"], "CDN_HIT");
        assert_eq!(hit["op_count"], 1);
        assert_eq!(hit["bytes_out"], 2048);
        assert_eq!(hit["est_cost_usd"], 0.0);
        let direct = rows.iter().find(|r| r["cdn_cache"] == "DIRECT").unwrap();
        assert_eq!(direct["op_class"], "B");
        assert_eq!(direct["bytes_out"], 1024);
    }

    #[test]
    fn billing_granularity_switches_to_daily_past_31_days_and_caps_at_366_days() {
        use super::{billing_granularity, BILLING_DAILY_MAX_SPAN_S, BILLING_HOURLY_MAX_SPAN_S};
        assert_eq!(billing_granularity(0, 900), Ok(("hourly", 3_600)));
        assert_eq!(
            billing_granularity(0, BILLING_HOURLY_MAX_SPAN_S),
            Ok(("hourly", 3_600))
        );
        assert_eq!(
            billing_granularity(0, BILLING_HOURLY_MAX_SPAN_S + 1),
            Ok(("daily", 86_400))
        );
        assert_eq!(
            billing_granularity(0, BILLING_DAILY_MAX_SPAN_S),
            Ok(("daily", 86_400))
        );
        assert_eq!(
            billing_granularity(0, BILLING_DAILY_MAX_SPAN_S + 1),
            Err("invalid_range")
        );
        assert_eq!(billing_granularity(10, 10), Err("invalid_range"));
    }

    #[test]
    fn batch_fetch_platform_entity_metrics_paginates_and_isolates_failures() {
        use crate::admin::ApiResponse;
        let from = 1_793_469_600u64;
        let to = from + 7_200;
        let mut round = 0usize;
        let results = super::batch_fetch_platform_entity_metrics(
            &[
                ("svc-a", &["compute_requests"]),
                ("svc-b", &["compute_requests"]),
                ("svc-c", &["bandwidth"]),
            ],
            "hourly",
            from,
            to,
            |batch| {
                round += 1;
                if round == 1 {
                    assert_eq!(batch.len(), 3);
                    vec![
                        Ok(ApiResponse::from((
                            200,
                            json!({
                                "data": [{"timestamp": "2026-10-31T18:00:00Z", "compute_requests": 2}],
                                "next_cursor": "page2"
                            }),
                        ))),
                        Ok(ApiResponse::from((502, json!({})))),
                        Ok(ApiResponse::from((200, json!({"data": []})))),
                    ]
                } else {
                    assert_eq!(round, 2);
                    assert_eq!(batch.len(), 1);
                    assert!(batch[0].0.contains("svc-a"));
                    assert!(batch[0].1.contains("cursor=page2"));
                    vec![Ok(ApiResponse::from((
                        200,
                        json!({
                            "data": [{"timestamp": "2026-10-31T19:00:00Z", "compute_requests": 3}]
                        }),
                    )))]
                }
            },
        );
        assert_eq!(round, 2);
        assert_eq!(
            results[0].as_ref().unwrap()["data"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            results[1].as_ref().unwrap_err(),
            "platform_metrics_status_502"
        );
        assert_eq!(results[2], Ok(json!({"data": []})));
    }

    #[test]
    fn assemble_compute_billing_isolates_roles_and_preserves_daily_empty_state() {
        use super::{assemble_compute_billing, RoleBillingInput};
        let app_body = json!({"data": [{
            "timestamp": "2026-10-31T00:00:00Z",
            "compute_requests": 10,
            "compute_execution_time_ms": 50,
            "compute_request_time_billed_ms": 100,
            "bandwidth": 1024,
            "kv_store_class_a_operations": 1,
            "kv_store_class_b_operations": 2,
        }]});
        let partial = assemble_compute_billing(
            1_793_404_800,
            1_793_404_800 + 32 * 86_400,
            "daily",
            86_400,
            vec![
                RoleBillingInput {
                    role: "app",
                    service_id: Some("app-id".into()),
                    result: Ok(app_body),
                },
                RoleBillingInput {
                    role: "worker",
                    service_id: Some("worker-id".into()),
                    result: Err("platform_metrics_status_500".into()),
                },
                RoleBillingInput {
                    role: "front",
                    service_id: None,
                    result: Err("not_configured".into()),
                },
            ],
            Err("secret_store_status_403".into()),
            Some((None, Err("attached_scorer_discovery_unavailable".into()))),
        );
        assert_eq!(partial["status"], "partial");
        assert_eq!(partial["available"], true);
        assert_eq!(partial["by"], "day");
        assert_eq!(partial["services"].as_array().unwrap().len(), 1);
        assert_eq!(partial["services"][0]["role"], "app");
        assert_eq!(partial["services"][0]["covered_to"], 1_793_404_800 + 86_400);
        assert!(partial.get("secret_store").is_none());
        assert_eq!(
            partial["roles"]["worker"],
            json!({"available": false, "reason": "platform_metrics_status_500"})
        );
        assert_eq!(
            partial["roles"]["front"],
            json!({"available": false, "reason": "not_configured"})
        );
        assert_eq!(
            partial["roles"]["secrets"],
            json!({"available": false, "reason": "secret_store_status_403"})
        );
        assert_eq!(
            partial["scorer_unavailable"],
            "attached_scorer_discovery_unavailable"
        );

        let empty = assemble_compute_billing(
            1_793_469_600,
            1_793_470_500,
            "hourly",
            3_600,
            vec![
                RoleBillingInput {
                    role: "app",
                    service_id: Some("app-id".into()),
                    result: Ok(json!({"data": []})),
                },
                RoleBillingInput {
                    role: "worker",
                    service_id: Some("worker-id".into()),
                    result: Ok(json!({"data": []})),
                },
                RoleBillingInput {
                    role: "front",
                    service_id: Some("front-id".into()),
                    result: Ok(json!({"data": []})),
                },
            ],
            Ok(("store-1".into(), 1)),
            None,
        );
        assert_eq!(empty["status"], "ok");
        assert_eq!(empty["available"], true);
        assert_eq!(empty["empty"], true);
        assert_eq!(empty["reason"], "platform_metrics_empty");
        assert_eq!(empty["services"], json!([]));
        assert_eq!(
            empty["secret_store"],
            json!({"store_id": "store-1", "secrets": 1})
        );
        assert_eq!(
            empty["roles"]["app"],
            json!({"available": false, "empty": true, "reason": "platform_metrics_empty"})
        );
        assert_eq!(empty["roles"]["secrets"], json!({"available": true}));

        let unavailable = assemble_compute_billing(
            1_793_469_600,
            1_793_470_500,
            "hourly",
            3_600,
            vec![RoleBillingInput {
                role: "app",
                service_id: Some("app-id".into()),
                result: Err("platform_metrics_status_503".into()),
            }],
            Err("secret_store_status_503".into()),
            None,
        );
        assert_eq!(unavailable["status"], "unavailable");
        assert_eq!(unavailable["available"], false);
        assert_eq!(unavailable["reason"], "platform_metrics_status_503");

        let ok = assemble_compute_billing(
            1_793_469_600,
            1_793_470_500,
            "hourly",
            3_600,
            vec![
                RoleBillingInput {
                    role: "app",
                    service_id: Some("app-id".into()),
                    result: Ok(json!({"data": [{
                        "timestamp": "2026-10-31T18:00:00Z",
                        "compute_requests": 1,
                        "compute_execution_time_ms": 1,
                        "compute_request_time_billed_ms": 1,
                        "bandwidth": 1,
                        "kv_store_class_a_operations": 0,
                        "kv_store_class_b_operations": 0,
                    }]})),
                },
                RoleBillingInput {
                    role: "front",
                    service_id: None,
                    result: Err("not_configured".into()),
                },
            ],
            Ok(("store-1".into(), 1)),
            None,
        );
        assert_eq!(ok["status"], "ok");
        assert_eq!(ok["available"], true);

        let mixed_empty = assemble_compute_billing(
            1_793_469_600,
            1_793_470_500,
            "hourly",
            3_600,
            vec![
                RoleBillingInput {
                    role: "app",
                    service_id: Some("app-id".into()),
                    result: Ok(json!({"data": [{
                        "timestamp": "2026-10-31T18:00:00Z",
                        "compute_requests": 1,
                        "compute_execution_time_ms": 1,
                        "compute_request_time_billed_ms": 1,
                        "bandwidth": 1,
                        "kv_store_class_a_operations": 0,
                        "kv_store_class_b_operations": 0,
                    }]})),
                },
                RoleBillingInput {
                    role: "worker",
                    service_id: Some("worker-id".into()),
                    result: Ok(json!({"data": []})),
                },
            ],
            Ok(("store-1".into(), 1)),
            None,
        );
        assert_eq!(mixed_empty["status"], "partial");
        assert_eq!(mixed_empty["available"], true);
    }

    #[test]
    fn static_fos_usage_validates_schema_bounds_and_class_a_invariant() {
        let valid = json!({
            "schema_version": 1,
            "updated_at": "2027-01-01T12:00:00Z",
            "active_bytes": 80_770_249,
            "immutable_bytes": 72_548_139,
            "hashed_bytes": 8_222_110,
            "object_count": 654,
            "retired_30d_bytes": 0,
            "billed_floor_bytes": 80_770_249,
            "last_deploy_class_a_ops": 655,
            "cumulative_class_a_ops": 655,
            "last_deploy_put_ops": 654,
            "last_deploy_head_ops": 12,
            "last_deploy_list_ops": 1,
            "last_deploy_delete_ops": 0,
            "min_billed_days": 30
        });
        let parsed = super::parse_static_fos_usage(&valid.to_string()).expect("valid payload");
        assert_eq!(parsed.billed_floor_bytes, 80_770_249);
        assert_eq!(parsed.last_deploy_class_a_ops, 655);
        assert_eq!(parsed.last_deploy_head_ops, 12);

        let mut retired = valid.clone();
        retired["active_bytes"] = json!(0);
        retired["immutable_bytes"] = json!(0);
        retired["hashed_bytes"] = json!(0);
        retired["retired_30d_bytes"] = json!(500);
        retired["billed_floor_bytes"] = json!(500);
        assert!(super::parse_static_fos_usage(&retired.to_string()).is_some());

        let mut cases = Vec::new();
        let mut wrong_version = valid.clone();
        wrong_version["schema_version"] = json!(2);
        cases.push(wrong_version);
        let mut with_secret = valid.clone();
        with_secret["api_token"] = json!("sentinel-secret-value");
        cases.push(with_secret);
        let mut non_utc = valid.clone();
        non_utc["updated_at"] = json!("2027-01-01T12:00:00+02:00");
        cases.push(non_utc);
        let mut bad_floor = valid.clone();
        bad_floor["retired_30d_bytes"] = json!(100);
        cases.push(bad_floor);
        let mut bad_subtotals = valid.clone();
        bad_subtotals["immutable_bytes"] = json!(80_770_250);
        cases.push(bad_subtotals);
        let mut head_in_class_a = valid.clone();
        head_in_class_a["last_deploy_class_a_ops"] = json!(667);
        head_in_class_a["cumulative_class_a_ops"] = json!(667);
        cases.push(head_in_class_a);
        let mut cumulative_lt_last = valid.clone();
        cumulative_lt_last["cumulative_class_a_ops"] = json!(1);
        cases.push(cumulative_lt_last);
        let mut zero_days = valid.clone();
        zero_days["min_billed_days"] = json!(0);
        cases.push(zero_days);
        let mut negative_bytes = valid.clone();
        negative_bytes["active_bytes"] = json!(-1);
        cases.push(negative_bytes);
        let mut float_ops = valid.clone();
        float_ops["object_count"] = json!(654.5);
        cases.push(float_ops);

        for bad in cases {
            assert!(
                super::parse_static_fos_usage(&bad.to_string()).is_none(),
                "expected rejection for {bad}"
            );
        }
        assert!(super::parse_static_fos_usage("").is_none());
        assert!(super::parse_static_fos_usage("{").is_none());
        let oversized = " ".repeat(super::MAX_STATIC_FOS_USAGE_JSON_BYTES + 1);
        assert!(super::parse_static_fos_usage(&oversized).is_none());
    }
}
