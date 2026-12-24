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
#[cfg(target_arch = "wasm32")]
const MAX_PLATFORM_METRICS_PAGES: u32 = 4;

#[cfg(target_arch = "wasm32")]
fn platform_metrics_time(timestamp: u64) -> Result<String, String> {
    let timestamp = i64::try_from(timestamp).map_err(|_| "platform_metrics_time_invalid")?;
    time::OffsetDateTime::from_unix_timestamp(timestamp)
        .map_err(|_| "platform_metrics_time_invalid")?
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| "platform_metrics_time_invalid".into())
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
    let mut cursor = None::<String>;
    let mut cursors = BTreeSet::new();
    let mut row_keys = BTreeSet::new();
    let mut rows = Vec::new();
    let first_bucket = from - from % bucket_seconds;
    let last_bucket = (to - 1) - (to - 1) % bucket_seconds;
    let mut pages = 0;
    loop {
        let query = cursor.as_ref().map_or_else(
            || base_query.clone(),
            |next| {
                format!(
                    "{base_query}&cursor={}",
                    crate::admin::transport::encode(next)
                )
            },
        );
        let response = fetch(&path, &query)?;
        pages += 1;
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
            let parsed = time::OffsetDateTime::parse(
                timestamp,
                &time::format_description::well_known::Rfc3339,
            )
            .map_err(|_| "platform_metrics_timestamp_invalid")?;
            let start = u64::try_from(parsed.unix_timestamp())
                .map_err(|_| "platform_metrics_timestamp_invalid")?;
            if start % bucket_seconds != 0 || start < first_bucket || start > last_bucket {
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
        cursor = match response.body.get("next_cursor") {
            None | Some(Value::Null) => None,
            Some(Value::String(next)) if !next.is_empty() && cursors.insert(next.clone()) => {
                Some(next.clone())
            }
            Some(Value::String(_)) => {
                return Err("platform_metrics_pagination_loop".into());
            }
            Some(_) => return Err("platform_metrics_pagination_invalid".into()),
        };
        if cursor.is_none() {
            break;
        }
        if pages >= MAX_PLATFORM_METRICS_PAGES {
            return Err("platform_metrics_page_limit".into());
        }
    }
    Ok(json!({"data": rows}))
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
    } else {
        "raw_request"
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
pub(crate) fn verify_scorer_account(
    app_id: &str,
    scorer_id: &str,
    mut fetch: impl FnMut(&str, bool) -> Result<Value, String>,
) -> Result<(), String> {
    let app = fetch(app_id, false).map_err(|_| "scorer_account_unavailable")?;
    let scorer = fetch(scorer_id, true).map_err(|_| "scorer_account_unavailable")?;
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

#[cfg(any(test, target_arch = "wasm32"))]
fn discover_attached_scorer(
    service_id: &str,
    mut fetch: impl FnMut(&str, &str) -> Result<Value, String>,
) -> Result<String, String> {
    let unavailable = || String::from("attached_scorer_discovery_unavailable");
    let sid = crate::admin::transport::encode(service_id);
    let monitored = fetch(&format!("/service/{sid}/details"), "").map_err(|_| unavailable())?;
    let customer = monitored["customer_id"].as_str().ok_or_else(unavailable)?;
    let version = monitored["active_version"]["number"]
        .as_u64()
        .ok_or_else(unavailable)?;
    let base = format!("/service/{sid}/version/{version}");
    let backends = fetch(&format!("{base}/backend"), "").map_err(|_| unavailable())?;
    let backend = backends
        .as_array()
        .ok_or_else(unavailable)?
        .iter()
        .find(|b| b["name"].as_str() == Some("session_scorer"))
        .and_then(|b| b["address"].as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(unavailable)?;
    let vcl = fetch(&format!("{base}/generated_vcl"), "").map_err(|_| unavailable())?;
    if !vcl["content"].as_str().is_some_and(|s| {
        s.lines()
            .any(|line| line.trim() == "set req.backend = F_session_scorer;")
    }) {
        return Err(unavailable());
    }
    let expected_name = format!("Session Scoring Service for {service_id}");
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("name", &expected_name)
        .finish();
    let scorer = fetch("/service/search", &query).map_err(|_| unavailable())?;
    if scorer["name"].as_str() != Some(&expected_name)
        || scorer["customer_id"].as_str() != Some(customer)
    {
        return Err(unavailable());
    }
    let scorer_id = scorer["id"]
        .as_str()
        .filter(|s| !s.is_empty() && *s != service_id)
        .ok_or_else(unavailable)?;
    let encoded = crate::admin::transport::encode(scorer_id);
    let details = fetch(&format!("/service/{encoded}/details"), "").map_err(|_| unavailable())?;
    if details["customer_id"].as_str() != Some(customer) {
        return Err(unavailable());
    }
    let scorer_version = details["active_version"]["number"]
        .as_u64()
        .ok_or_else(unavailable)?;
    let domains = fetch(
        &format!("/service/{encoded}/version/{scorer_version}/domain"),
        "",
    )
    .map_err(|_| unavailable())?;
    if !domains
        .as_array()
        .ok_or_else(unavailable)?
        .iter()
        .any(|d| d["name"].as_str() == Some(backend))
    {
        return Err(unavailable());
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
#[cfg(target_arch = "wasm32")]
pub(crate) fn scorer_billing_service(scorer_id: &str, body: &Value) -> Result<Value, String> {
    let mut service = json!({"role": "scorer", "service_id": scorer_id});
    for field in BILLING_FIELDS {
        record_billing_field(&mut service, field, body)?;
    }
    Ok(service)
}

pub fn record_billing_field(service: &mut Value, field: &str, body: &Value) -> Result<(), String> {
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
    service["covered_to"] = last.map(|start| start + 3600).into();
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
        assert!(run("another.example", true).is_err());
        assert!(run("score.example", false).is_err());
    }

    #[test]
    fn attached_scorer_reports_api_failure_as_unavailable() {
        let result =
            super::discover_attached_scorer(
                "customer-service",
                |_, _| Err("request_failed".into()),
            );
        assert!(result.is_err());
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
}
