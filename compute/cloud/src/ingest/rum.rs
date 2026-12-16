//! RUM beacon conversion: the `raw/rum/` stream into `processed/rum/client_vitals/`,
//! `processed/rum/client_errors/`, and per-window `processed/rum/summary/` files through the
//! same coordinator, worker shards, and window naming as requests. A port of v3's
//! `_parse_rum_line` and `extract_metrics_from_faro_payload`; `timestamp` is milliseconds
//! (from `ts_ms` when logged) where v3 kept microseconds of the second-precision `timestamp`.

use super::convert::{self, ConvertError, ObjectRows};
use arrow_array::{
    builder::{Float64Builder, Int32Builder, StringBuilder, TimestampMillisecondBuilder},
    ArrayRef, RecordBatch,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde_json::{Map, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

pub const STREAM: &str = "rum";
pub const VITALS: &str = "client_vitals";
pub const ERRORS: &str = "client_errors";
const SCHEMA_VERSION: &str = "rum-v1";

/// Per-beacon upper bounds to prevent unauthenticated memory-amplification OOM DoS
/// inside the 128 MiB Wasm worker.
pub const MAX_METRICS_PER_BEACON: usize = 64;
pub const MAX_RESOURCES_PER_BEACON: usize = 64;
pub const MAX_ERRORS_PER_BEACON: usize = 16;
pub const MAX_BEACON_PATH_BYTES: usize = 512;
pub const MAX_BEACON_FIELD_BYTES: usize = 512;
pub const MAX_BEACON_ERROR_BYTES: usize = 1024;
/// Upper bound on accumulated Arrow builder bytes across all rows emitted from a single
/// RUM log object, capping multi-row amplification well below the 128 MiB Wasm heap limit.
pub const MAX_OBJECT_OUTPUT_BYTES: u64 = 24 * 1024 * 1024;

fn truncate_utf8(mut s: String, max_bytes: usize) -> String {
    compute_common::str::truncate_string_utf8(&mut s, max_bytes);
    s
}
const TAIL: [&str; 13] = [
    "pathname",
    "browser",
    "os",
    "device",
    "cid",
    "req_id",
    "city",
    "region",
    "country",
    "pop",
    "tls",
    "resource_url",
    "asn",
];

fn timestamp() -> Field {
    Field::new(
        "timestamp",
        DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        true,
    )
}

fn with_tail(mut fields: Vec<Field>) -> SchemaRef {
    fields.extend(
        TAIL.iter()
            .map(|name| Field::new(*name, DataType::Utf8, true)),
    );
    fields.push(Field::new("ttfb", DataType::Float64, true));
    fields.push(Field::new("sample_rate", DataType::Float64, true));
    Arc::new(Schema::new(fields))
}

pub fn vitals_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            with_tail(vec![
                timestamp(),
                Field::new("metric_name", DataType::Utf8, true),
                Field::new("metric_value", DataType::Float64, true),
                Field::new("metric_rating", DataType::Utf8, true),
            ])
        })
        .clone()
}

pub fn errors_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            with_tail(vec![
                timestamp(),
                Field::new("error_message", DataType::Utf8, true),
                Field::new("error_file", DataType::Utf8, true),
                Field::new("error_line", DataType::Int32, true),
                Field::new("error_col", DataType::Int32, true),
            ])
        })
        .clone()
}

/// Identity of the RUM conversion, which plans and workers must agree on (like
/// [`convert::RequestSchema::hash`]).
pub fn schema_hash() -> &'static str {
    static HASH: OnceLock<String> = OnceLock::new();
    HASH.get_or_init(|| {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        digest.update(format!(
            "{SCHEMA_VERSION}|{}|{}|{}|",
            convert::ROUTING_TOLERANCE_S,
            convert::MAX_LINE_BYTES,
            convert::MAX_DECOMPRESSED_BYTES
        ));
        for schema in [vitals_schema(), errors_schema()] {
            for field in schema.fields() {
                digest.update(format!("{}:{};", field.name(), field.data_type()));
            }
            digest.update("|");
        }
        hex::encode(&digest.finalize()[..8])
    })
}

/// Python truthiness for the JSON values a beacon line carries.
fn truthy(value: Option<&Value>) -> Option<&Value> {
    value.filter(|v| match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64() != Some(0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    })
}

fn text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn first(object: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter()
        .find_map(|key| truthy(object.get(*key)))
        .map(text)
}

/// v3's `safe_float`: numbers, booleans and numeric strings; anything else is `None`.
fn float(value: Option<&Value>) -> Option<f64> {
    let parsed = match value? {
        Value::Number(n) => n.as_f64(),
        Value::Bool(b) => Some(f64::from(u8::from(*b))),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    };
    parsed.filter(|v| v.is_finite())
}

/// v3's `safe_int` (default 0), within the column's `int32`.
fn int(value: Option<&Value>) -> i32 {
    let parsed = match value {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f.trunc() as i64)),
        Some(Value::Bool(b)) => Some(i64::from(*b)),
        Some(Value::String(s)) => s.trim().parse().ok(),
        _ => None,
    };
    parsed.and_then(|v| i32::try_from(v).ok()).unwrap_or(0)
}

/// `urllib.parse.urlparse(url).path`.
fn url_path(url: &str) -> &str {
    let url = url.split(['#', '?']).next().unwrap_or_default();
    let rest = match url.split_once(':') {
        Some((scheme, rest))
            if scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) =>
        {
            rest
        }
        _ => url,
    };
    match rest.strip_prefix("//") {
        Some(authority) => authority.find('/').map_or("", |i| &authority[i..]),
        None => rest,
    }
}

/// `parse_qs(urlparse(url).query)[name][0]`, skipping blank values like `parse_qs` does.
fn query_param(url: &str, name: &str) -> Option<String> {
    let query = url.split('#').next()?.split_once('?')?.1;
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(key, value)| key == name && !value.is_empty())
        .map(|(_, value)| value.into_owned())
}

#[derive(Default)]
struct Metric {
    name: Option<String>,
    value: Option<Value>,
    rating: Option<String>,
    pathname: Option<String>,
    cid: Option<String>,
    browser: Option<String>,
    os: Option<String>,
    device: Option<String>,
    error: Option<(String, String, i32, i32)>,
    sample_rate: Option<f64>,
    /// Set on a resource timing: the edge request ID of the measured request and its path.
    req_id: Option<String>,
    resource_url: Option<String>,
}

fn faro_metrics(payload: &Map<String, Value>, line: &Map<String, Value>) -> Vec<Metric> {
    let object = |value: Option<&Value>| value.and_then(Value::as_object).cloned();
    let meta = object(payload.get("meta")).unwrap_or_default();
    let browser = object(meta.get("browser")).unwrap_or_default();
    let os = object(meta.get("os")).unwrap_or_default();
    let page = truthy(payload.get("page"))
        .or_else(|| truthy(meta.get("page")))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let browser_name = first(&browser, &["name"])
        .or_else(|| first(line, &["browser"]))
        .map(|b| truncate_utf8(b, MAX_BEACON_FIELD_BYTES));
    let os_name = first(&os, &["name"])
        .or_else(|| first(line, &["os"]))
        .map(|o| truncate_utf8(o, MAX_BEACON_FIELD_BYTES));
    let device = if truthy(browser.get("mobile")).is_some() {
        Some("Mobile".to_owned())
    } else if !browser.is_empty() {
        Some("Desktop".to_owned())
    } else {
        first(line, &["device"]).map(|d| truncate_utf8(d, MAX_BEACON_FIELD_BYTES))
    };
    let url = first(&page, &["url"])
        .or_else(|| first(line, &["url"]))
        .unwrap_or_default();
    let pathname = truncate_utf8(
        if url.is_empty() {
            "/".to_owned()
        } else {
            url_path(&url).to_owned()
        },
        MAX_BEACON_PATH_BYTES,
    );
    let cid = truncate_utf8(
        first(line, &["rum_cid", "cid"]).unwrap_or_default(),
        MAX_BEACON_FIELD_BYTES,
    );
    let entry = |name: String, value: Option<Value>, rating: String| Metric {
        name: Some(truncate_utf8(name, MAX_BEACON_FIELD_BYTES)),
        value,
        rating: Some(truncate_utf8(rating, MAX_BEACON_FIELD_BYTES)),
        pathname: Some(pathname.clone()),
        cid: Some(cid.clone()),
        browser: browser_name.clone(),
        os: os_name.clone(),
        device: device.clone(),
        error: None,
        sample_rate: None,
        req_id: None,
        resource_url: None,
    };
    let list = |key: &str| -> &[Value] {
        payload
            .get(key)
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    };
    let mut out = Vec::new();
    let mut metric_count = 0usize;
    let mut error_count = 0usize;
    'measurements: for m in list("measurements").iter().filter_map(Value::as_object) {
        if metric_count >= MAX_METRICS_PER_BEACON {
            break;
        }
        if m.get("type").and_then(Value::as_str) != Some("web-vitals") {
            continue;
        }
        let rating = truncate_utf8(
            m.get("context")
                .and_then(Value::as_object)
                .and_then(|c| first(c, &["rating"]))
                .or_else(|| {
                    m.get("meta")
                        .and_then(Value::as_object)
                        .and_then(|c| first(c, &["rating"]))
                })
                .unwrap_or_default(),
            MAX_BEACON_FIELD_BYTES,
        );
        for (k, v) in m
            .get("values")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
        {
            if metric_count >= MAX_METRICS_PER_BEACON {
                break 'measurements;
            }
            if k != "delta" {
                out.push(entry(k.clone(), Some(v.clone()), rating.clone()));
                metric_count += 1;
            }
        }
    }
    'events: for e in list("events").iter().filter_map(Value::as_object) {
        if metric_count >= MAX_METRICS_PER_BEACON {
            break;
        }
        let Some(name) = first(e, &["name"]) else {
            continue;
        };
        if name == "faro.performance.navigation" {
            let values = truthy(e.get("attributes"))
                .or_else(|| truthy(e.get("values")))
                .and_then(Value::as_object);
            for (k, v) in values.into_iter().flatten() {
                if metric_count >= MAX_METRICS_PER_BEACON {
                    break 'events;
                }
                out.push(entry(k.clone(), Some(v.clone()), String::new()));
                metric_count += 1;
            }
        } else {
            out.push(entry(
                format!("event_{name}"),
                Some(1.0.into()),
                String::new(),
            ));
            metric_count += 1;
        }
    }
    for log in list("logs").iter().filter_map(Value::as_object) {
        if metric_count >= MAX_METRICS_PER_BEACON {
            break;
        }
        let level = first(log, &["level"]).unwrap_or_else(|| "info".into());
        out.push(entry("log".into(), Some(1.0.into()), level));
        metric_count += 1;
    }
    for exception in list("exceptions").iter().filter_map(Value::as_object) {
        if error_count >= MAX_ERRORS_PER_BEACON {
            break;
        }
        let message = truncate_utf8(
            first(exception, &["value", "message"]).unwrap_or_else(|| "Unknown error".into()),
            MAX_BEACON_ERROR_BYTES,
        );
        let frame = exception
            .get("stacktrace")
            .and_then(Value::as_object)
            .and_then(|s| s.get("frames"))
            .and_then(Value::as_array)
            .and_then(|frames| frames.first())
            .and_then(Value::as_object);
        let filename = truncate_utf8(
            frame
                .and_then(|f| first(f, &["filename"]))
                .unwrap_or_else(|| "unknown.js".into()),
            MAX_BEACON_PATH_BYTES,
        );
        let lineno = frame.map_or(0, |f| int(truthy(f.get("lineno"))));
        let colno = frame.map_or(0, |f| int(truthy(f.get("colno"))));
        let mut metric = entry("exception".into(), None, String::new());
        metric.error = Some((message, filename, lineno, colno));
        out.push(metric);
        error_count += 1;
    }
    if out.is_empty() {
        out.push(entry("pageview".into(), Some(1.0.into()), String::new()));
    }
    out
}

/// A `rum_body` holding a Faro payload, possibly JSON-encoded twice.
fn faro_payload(body: &str) -> Option<Map<String, Value>> {
    match serde_json::from_str(body).ok()? {
        Value::String(inner) => serde_json::from_str(&inner).ok(),
        Value::Object(map) => Some(map),
        _ => None,
    }
}

fn decode_if_encoded(raw: String) -> String {
    if raw.contains('%') {
        decode(&raw)
    } else {
        raw
    }
}

fn query_string_of(line: &Map<String, Value>) -> Option<String> {
    for key in ["url", "rum_raw_query"] {
        if let Some(val) = first(line, &[key]) {
            if let Some((_, query)) = val.split('#').next().and_then(|s| s.split_once('?')) {
                if !query.is_empty() {
                    return Some(query.to_owned());
                }
            } else if key == "rum_raw_query" && val.contains('=') {
                return Some(val);
            }
        }
    }
    None
}

fn query_metric(line: &Map<String, Value>) -> Metric {
    let mut name = first(line, &["rum_metric_name"]);
    let mut value = line.get("rum_metric_value").cloned();
    let mut rating = first(line, &["rum_metric_rating"]);
    let mut cid = first(line, &["rum_cid", "cid"]);
    let mut pathname = first(line, &["rum_pathname"]).map(decode_if_encoded);
    let mut error_message = first(line, &["rum_error_message"]).map(decode_if_encoded);
    let mut error_file = first(line, &["rum_error_file"]).map(decode_if_encoded);
    let mut error_line = int(line.get("rum_error_line"));
    let mut error_col = int(line.get("rum_error_col"));
    if let Some(query) = query_string_of(line) {
        let synthetic = format!("?{query}");
        name = name.or_else(|| query_param(&synthetic, "rum_metric_name"));
        if matches!(&value, None | Some(Value::Null))
            || value.as_ref().and_then(Value::as_str) == Some("")
        {
            value = query_param(&synthetic, "rum_metric_value")
                .map(Value::String)
                .or(value);
        }
        rating = rating.or_else(|| query_param(&synthetic, "rum_metric_rating"));
        cid = cid.or_else(|| {
            query_param(&synthetic, "cid").or_else(|| query_param(&synthetic, "rum_cid"))
        });
        pathname = pathname.or_else(|| query_param(&synthetic, "rum_pathname"));
        error_message = error_message.or_else(|| query_param(&synthetic, "rum_error_message"));
        error_file = error_file.or_else(|| query_param(&synthetic, "rum_error_file"));
        if error_line == 0 {
            if let Some(raw) = query_param(&synthetic, "rum_error_line") {
                error_line = int(Some(&Value::String(raw)));
            }
        }
        if error_col == 0 {
            if let Some(raw) = query_param(&synthetic, "rum_error_col") {
                error_col = int(Some(&Value::String(raw)));
            }
        }
    }
    if pathname.is_none() {
        pathname = first(line, &["referer"])
            .map(|referer| url_path(&referer).to_owned())
            .filter(|p| !p.is_empty());
    }
    let error = error_message.map(|message| {
        (
            truncate_utf8(message, MAX_BEACON_ERROR_BYTES),
            truncate_utf8(
                error_file.unwrap_or_else(|| "unknown.js".into()),
                MAX_BEACON_PATH_BYTES,
            ),
            error_line,
            error_col,
        )
    });
    Metric {
        name: name.map(|n| truncate_utf8(n, MAX_BEACON_FIELD_BYTES)),
        value,
        rating: rating.map(|r| truncate_utf8(r, MAX_BEACON_FIELD_BYTES)),
        pathname: Some(truncate_utf8(
            pathname.unwrap_or_else(|| "/".into()).replace("//", "/"),
            MAX_BEACON_PATH_BYTES,
        )),
        cid: Some(truncate_utf8(
            cid.unwrap_or_default(),
            MAX_BEACON_FIELD_BYTES,
        )),
        browser: first(line, &["browser"]).map(|b| truncate_utf8(b, MAX_BEACON_FIELD_BYTES)),
        os: first(line, &["os"]).map(|o| truncate_utf8(o, MAX_BEACON_FIELD_BYTES)),
        device: first(line, &["device"]).map(|d| truncate_utf8(d, MAX_BEACON_FIELD_BYTES)),
        error,
        sample_rate: None,
        req_id: None,
        resource_url: None,
    }
}

fn decode(component: &str) -> String {
    percent_encoding::percent_decode_str(component)
        .decode_utf8_lossy()
        .into_owned()
}

/// A batched VCL query-string beacon (`?rum_metric_name=...&rum_metric_value=...&rum_error_message=...`):
/// mirrors `extract_metrics_from_query_params` when >1 metric or error is present.
fn vcl_query_metrics(line: &Map<String, Value>) -> Option<Vec<Metric>> {
    let query = query_string_of(line)?;
    let mut raw_names = Vec::new();
    let mut raw_values = Vec::new();
    let mut raw_ratings = Vec::new();
    let mut raw_err_msgs = Vec::new();
    let mut raw_err_files = Vec::new();
    let mut raw_err_lines = Vec::new();
    let mut raw_err_cols = Vec::new();
    let mut q_cid: Option<String> = None;
    let mut q_pathname: Option<String> = None;
    for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
        match k.as_ref() {
            "rum_metric_name" if raw_names.len() < MAX_METRICS_PER_BEACON => {
                raw_names.push(truncate_utf8(v.into_owned(), MAX_BEACON_FIELD_BYTES));
            }
            "rum_metric_value" if raw_values.len() < MAX_METRICS_PER_BEACON => {
                raw_values.push(truncate_utf8(v.into_owned(), MAX_BEACON_FIELD_BYTES));
            }
            "rum_metric_rating" if raw_ratings.len() < MAX_METRICS_PER_BEACON => {
                raw_ratings.push(truncate_utf8(v.into_owned(), MAX_BEACON_FIELD_BYTES));
            }
            "rum_error_message" if raw_err_msgs.len() < MAX_ERRORS_PER_BEACON => {
                raw_err_msgs.push(truncate_utf8(v.into_owned(), MAX_BEACON_ERROR_BYTES));
            }
            "rum_error_file" if raw_err_files.len() < MAX_ERRORS_PER_BEACON => {
                raw_err_files.push(truncate_utf8(v.into_owned(), MAX_BEACON_PATH_BYTES));
            }
            "rum_error_line" if raw_err_lines.len() < MAX_ERRORS_PER_BEACON => {
                raw_err_lines.push(truncate_utf8(v.into_owned(), MAX_BEACON_FIELD_BYTES));
            }
            "rum_error_col" if raw_err_cols.len() < MAX_ERRORS_PER_BEACON => {
                raw_err_cols.push(truncate_utf8(v.into_owned(), MAX_BEACON_FIELD_BYTES));
            }
            "cid" | "rum_cid" if q_cid.as_ref().is_none_or(String::is_empty) && !v.is_empty() => {
                q_cid = Some(truncate_utf8(v.into_owned(), MAX_BEACON_FIELD_BYTES));
            }
            "rum_pathname" if q_pathname.as_ref().is_none_or(String::is_empty) && !v.is_empty() => {
                q_pathname = Some(truncate_utf8(v.into_owned(), MAX_BEACON_PATH_BYTES));
            }
            _ => {}
        }
    }
    let non_empty_metrics = raw_names.iter().filter(|m| !m.is_empty()).count();
    let non_empty_errors = raw_err_msgs.iter().filter(|e| !e.is_empty()).count();
    if non_empty_metrics + non_empty_errors <= 1 {
        return None;
    }
    let cid = truncate_utf8(
        q_cid
            .or_else(|| first(line, &["rum_cid", "cid"]))
            .unwrap_or_default(),
        MAX_BEACON_FIELD_BYTES,
    );
    let pathname = truncate_utf8(
        q_pathname
            .or_else(|| first(line, &["rum_pathname"]).map(decode_if_encoded))
            .unwrap_or_else(|| "/".into())
            .replace("//", "/"),
        MAX_BEACON_PATH_BYTES,
    );
    let browser = first(line, &["browser"]).map(|b| truncate_utf8(b, MAX_BEACON_FIELD_BYTES));
    let os = first(line, &["os"]).map(|o| truncate_utf8(o, MAX_BEACON_FIELD_BYTES));
    let device = first(line, &["device"]).map(|d| truncate_utf8(d, MAX_BEACON_FIELD_BYTES));
    let mut out = Vec::new();
    let last_name_idx = raw_names.len().saturating_sub(1);
    for (idx, name) in raw_names.iter().enumerate() {
        if name.is_empty() || idx >= raw_values.len() {
            continue;
        }
        let val_str = &raw_values[idx];
        if idx == last_name_idx && float(Some(&Value::String(val_str.clone()))).is_none() {
            continue;
        }
        let rating = raw_ratings.get(idx).cloned().unwrap_or_default();
        out.push(Metric {
            name: Some(name.clone()),
            value: Some(Value::String(val_str.clone())),
            rating: Some(rating),
            pathname: Some(pathname.clone()),
            cid: Some(cid.clone()),
            browser: browser.clone(),
            os: os.clone(),
            device: device.clone(),
            error: None,
            sample_rate: None,
            req_id: None,
            resource_url: None,
        });
    }
    if !raw_err_msgs.is_empty() {
        for (idx, err_msg) in raw_err_msgs.iter().enumerate() {
            if err_msg.is_empty() {
                continue;
            }
            let err_file = raw_err_files
                .get(idx)
                .filter(|f| !f.is_empty())
                .cloned()
                .unwrap_or_else(|| "unknown.js".into());
            let err_line = raw_err_lines
                .get(idx)
                .map_or(0, |s| int(Some(&Value::String(s.clone()))));
            let err_col = raw_err_cols
                .get(idx)
                .map_or(0, |s| int(Some(&Value::String(s.clone()))));
            out.push(Metric {
                name: Some("exception".into()),
                value: None,
                rating: Some(String::new()),
                pathname: Some(pathname.clone()),
                cid: Some(cid.clone()),
                browser: browser.clone(),
                os: os.clone(),
                device: device.clone(),
                error: Some((err_msg.clone(), err_file, err_line, err_col)),
                sample_rate: None,
                req_id: None,
                resource_url: None,
            });
        }
    } else if let Some(err_msg) = first(line, &["rum_error_message"]).map(decode_if_encoded) {
        out.push(Metric {
            name: Some("exception".into()),
            value: None,
            rating: Some(String::new()),
            pathname: Some(pathname.clone()),
            cid: Some(cid.clone()),
            browser: browser.clone(),
            os: os.clone(),
            device: device.clone(),
            error: Some((
                truncate_utf8(err_msg, MAX_BEACON_ERROR_BYTES),
                truncate_utf8(
                    first(line, &["rum_error_file"])
                        .map(decode_if_encoded)
                        .unwrap_or_else(|| "unknown.js".into()),
                    MAX_BEACON_PATH_BYTES,
                ),
                int(line.get("rum_error_line")),
                int(line.get("rum_error_col")),
            )),
            sample_rate: None,
            req_id: None,
            resource_url: None,
        });
    }
    Some(out)
}

/// A batched beacon (`m=name:value:rating,…`, `e=message|file|line|col`, one `e` per error):
/// every queued metric and error of one page flush. Separators are split before decoding, as
/// the tracker percent-encodes each component. `None` for a legacy one-metric beacon.
fn batch_metrics(line: &Map<String, Value>) -> Option<Vec<Metric>> {
    let query = query_string_of(line)?;
    let params: Vec<(&str, &str)> = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .collect();
    if !params
        .iter()
        .any(|(key, _)| matches!(*key, "m" | "r" | "e"))
    {
        return None;
    }
    let param = |name: &str| {
        params
            .iter()
            .find(|(key, value)| *key == name && !value.is_empty())
            .map(|(_, value)| decode(value))
    };
    let pathname = truncate_utf8(
        param("p").unwrap_or_else(|| "/".into()),
        MAX_BEACON_PATH_BYTES,
    );
    let cid = truncate_utf8(param("cid").unwrap_or_default(), MAX_BEACON_FIELD_BYTES);
    let rate = |name: &str| {
        param(name)
            .and_then(|rate| rate.parse::<f64>().ok())
            .filter(|rate| *rate > 0.0 && *rate <= 1.0)
    };
    let browser = param("b")
        .filter(|v| !v.is_empty())
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES));
    let os = param("o")
        .filter(|v| !v.is_empty())
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES));
    let device = param("d")
        .filter(|v| !v.is_empty())
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES));
    let (sample_rate, error_sample_rate) = (rate("sr"), rate("esr"));
    let resource_sample_rate = rate("rsr");
    let entry = |name: String, value: Option<Value>, rating: String| Metric {
        name: Some(name),
        value,
        rating: Some(rating),
        pathname: Some(pathname.clone()),
        cid: Some(cid.clone()),
        browser: browser.clone(),
        os: os.clone(),
        device: device.clone(),
        sample_rate,
        ..Metric::default()
    };
    let mut out = Vec::new();
    let mut metric_count = 0usize;
    let mut resource_count = 0usize;
    let mut error_count = 0usize;
    for (key, value) in &params {
        match *key {
            "m" => {
                for metric in value.split(',').filter(|m| !m.is_empty()) {
                    if metric_count >= MAX_METRICS_PER_BEACON {
                        break;
                    }
                    let mut parts = metric.split(':').map(decode);
                    let name =
                        truncate_utf8(parts.next().unwrap_or_default(), MAX_BEACON_FIELD_BYTES);
                    let value = parts
                        .next()
                        .map(|v| Value::String(truncate_utf8(v, MAX_BEACON_FIELD_BYTES)));
                    let rating =
                        truncate_utf8(parts.next().unwrap_or_default(), MAX_BEACON_FIELD_BYTES);
                    out.push(entry(name, value, rating));
                    metric_count += 1;
                }
            }
            "r" => {
                // `rid:path:ms`, the client time-to-last-byte of one request that reached the edge.
                for resource in value.split(',').filter(|r| !r.is_empty()) {
                    if resource_count >= MAX_RESOURCES_PER_BEACON {
                        break;
                    }
                    let mut parts = resource.split(':').map(decode);
                    let (rid, path) = (parts.next(), parts.next());
                    let ttlb = parts.next().and_then(|ms| ms.parse::<f64>().ok());
                    let (Some(rid), Some(path), Some(ttlb)) = (rid, path, ttlb) else {
                        continue;
                    };
                    if rid.is_empty() || !ttlb.is_finite() || ttlb < 0.0 {
                        continue;
                    }
                    let mut metric = entry("ttlb".into(), Some(Value::from(ttlb)), String::new());
                    metric.sample_rate = resource_sample_rate;
                    metric.req_id = Some(truncate_utf8(rid, MAX_BEACON_FIELD_BYTES));
                    metric.resource_url = Some(truncate_utf8(path, MAX_BEACON_PATH_BYTES));
                    out.push(metric);
                    resource_count += 1;
                }
            }
            "e" => {
                if error_count >= MAX_ERRORS_PER_BEACON {
                    continue;
                }
                let mut parts = value.split('|').map(decode);
                let message = parts.next().filter(|m| !m.is_empty());
                let Some(message) = message else {
                    continue;
                };
                let message = truncate_utf8(message, MAX_BEACON_ERROR_BYTES);
                let file = truncate_utf8(
                    parts
                        .next()
                        .filter(|f| !f.is_empty())
                        .unwrap_or_else(|| "unknown.js".into()),
                    MAX_BEACON_PATH_BYTES,
                );
                let mut number = || int(parts.next().map(Value::String).as_ref());
                let (error_line, error_col) = (number(), number());
                let mut metric = entry("exception".into(), None, String::new());
                metric.error = Some((message, file, error_line, error_col));
                metric.sample_rate = error_sample_rate;
                out.push(metric);
                error_count += 1;
            }
            _ => {}
        }
    }
    Some(out)
}

struct Tail {
    strings: [StringBuilder; TAIL.len()],
    ttfb: Float64Builder,
    sample_rate: Float64Builder,
}

impl Tail {
    fn new() -> Self {
        Self {
            strings: std::array::from_fn(|_| StringBuilder::new()),
            ttfb: Float64Builder::new(),
            sample_rate: Float64Builder::new(),
        }
    }
    /// Unsampled (legacy) beacons count as a 1.0 sample rate.
    fn push(&mut self, values: &[String; TAIL.len()], ttfb: Option<f64>, sample_rate: Option<f64>) {
        for (builder, value) in self.strings.iter_mut().zip(values) {
            builder.append_value(value);
        }
        self.ttfb.append_option(ttfb);
        self.sample_rate.append_value(sample_rate.unwrap_or(1.0));
    }
    fn finish(mut self, mut arrays: Vec<ArrayRef>) -> Vec<ArrayRef> {
        for builder in &mut self.strings {
            arrays.push(Arc::new(builder.finish()));
        }
        arrays.push(Arc::new(self.ttfb.finish()));
        arrays.push(Arc::new(self.sample_rate.finish()));
        arrays
    }
}

struct Vitals {
    timestamp: TimestampMillisecondBuilder,
    name: StringBuilder,
    value: Float64Builder,
    rating: StringBuilder,
    tail: Tail,
}

struct Errors {
    timestamp: TimestampMillisecondBuilder,
    message: StringBuilder,
    file: StringBuilder,
    line: Int32Builder,
    col: Int32Builder,
    tail: Tail,
}

fn utc() -> TimestampMillisecondBuilder {
    TimestampMillisecondBuilder::new().with_timezone("UTC")
}

impl Vitals {
    fn new() -> Self {
        Self {
            timestamp: utc(),
            name: StringBuilder::new(),
            value: Float64Builder::new(),
            rating: StringBuilder::new(),
            tail: Tail::new(),
        }
    }
    fn finish(mut self) -> Result<RecordBatch, ConvertError> {
        let head: Vec<ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.name.finish()),
            Arc::new(self.value.finish()),
            Arc::new(self.rating.finish()),
        ];
        RecordBatch::try_new(vitals_schema(), self.tail.finish(head))
            .map_err(|_| ConvertError::Corrupt)
    }
}

impl Errors {
    fn new() -> Self {
        Self {
            timestamp: utc(),
            message: StringBuilder::new(),
            file: StringBuilder::new(),
            line: Int32Builder::new(),
            col: Int32Builder::new(),
            tail: Tail::new(),
        }
    }
    fn finish(mut self) -> Result<RecordBatch, ConvertError> {
        let head: Vec<ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.message.finish()),
            Arc::new(self.file.finish()),
            Arc::new(self.line.finish()),
            Arc::new(self.col.finish()),
        ];
        RecordBatch::try_new(errors_schema(), self.tail.finish(head))
            .map_err(|_| ConvertError::Corrupt)
    }
}

struct Row {
    metric: Metric,
    tail: [String; TAIL.len()],
}

enum Parsed {
    Rows(i64, Option<f64>, Vec<Row>),
    Skip,
    Bad,
}

use crate::logging::rum::COMPACT_RUM_KEYS;

fn parse_line(bytes: &[u8], service_id: &str, assigned: impl FnOnce(i64) -> bool) -> Parsed {
    let line = match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(map)) => map,
        Ok(Value::Array(values))
            if !values.is_empty() && values.len() <= COMPACT_RUM_KEYS.len() =>
        {
            COMPACT_RUM_KEYS
                .iter()
                .copied()
                .zip(values)
                .map(|(k, v)| (k.to_owned(), v))
                .collect()
        }
        _ => return Parsed::Bad,
    };
    if first(&line, &["service_id", "rum_service_id"]).is_some_and(|sid| sid != service_id) {
        return Parsed::Skip;
    }
    if line.get("method").and_then(Value::as_str) == Some("OPTIONS")
        || truthy(line.get("is_healthcheck")).is_some()
        || line
            .get("path")
            .and_then(Value::as_str)
            .is_some_and(|p| matches!(p, "/health" | "/ping" | "/favicon.ico"))
    {
        return Parsed::Skip;
    }
    let ms = line.get("ts_ms").and_then(Value::as_i64).or_else(|| {
        line.get("timestamp")
            .and_then(Value::as_str)
            .and_then(convert::parse_ms)
    });
    let Some(ms) = ms else {
        return Parsed::Bad;
    };
    if !assigned(ms) {
        return Parsed::Skip;
    }
    let metrics = line
        .get("rum_body")
        .and_then(Value::as_str)
        .filter(|body| !body.is_empty())
        .and_then(faro_payload)
        .map(|payload| faro_metrics(&payload, &line))
        .or_else(|| batch_metrics(&line))
        .or_else(|| vcl_query_metrics(&line))
        .unwrap_or_else(|| vec![query_metric(&line)]);
    let line_browser = first(&line, &["browser"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_else(|| "Unknown".into());
    let line_os = first(&line, &["os"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_else(|| "Unknown".into());
    let line_device = first(&line, &["device"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_else(|| "Unknown".into());
    let url_req_id = query_string_of(&line)
        .and_then(|query| query_param(&format!("?{query}"), "req"))
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .filter(|v| !v.is_empty());
    let mut line_req_id = first(&line, &["fastly_req_id"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .filter(|v| !v.is_empty())
        .or(url_req_id)
        .unwrap_or_default();
    if line_req_id.is_empty()
        || (line_req_id.len() >= 24 && line_req_id.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        if let Some(nav_rid) = metrics.iter().find_map(|metric| {
            if metric.name.as_deref() != Some("ttlb") {
                return None;
            }
            let page = metric
                .pathname
                .as_deref()
                .filter(|p| !p.is_empty())
                .unwrap_or("/");
            if metric.resource_url.as_deref().unwrap_or("") != page {
                return None;
            }
            metric
                .req_id
                .as_deref()
                .filter(|rid| !rid.is_empty())
                .map(|rid| truncate_utf8(rid.to_owned(), MAX_BEACON_FIELD_BYTES))
        }) {
            line_req_id = nav_rid;
        }
    }
    let line_city = first(&line, &["city", "geo_city"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_default();
    let line_region = first(&line, &["region", "geo_region"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_default();
    let line_country = first(&line, &["country", "geo_country_code"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_default();
    let line_pop = first(&line, &["pop", "server_pop"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_default();
    let line_tls = first(&line, &["tls", "tls_version"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_default();
    let line_asn = first(&line, &["asn"])
        .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
        .unwrap_or_default();
    let rows = metrics
        .into_iter()
        .map(|metric| {
            let tail = [
                truncate_utf8(
                    metric
                        .pathname
                        .clone()
                        .filter(|p| !p.is_empty())
                        .unwrap_or_else(|| "/".into()),
                    MAX_BEACON_PATH_BYTES,
                ),
                metric
                    .browser
                    .clone()
                    .filter(|v| !v.is_empty())
                    .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
                    .unwrap_or_else(|| line_browser.clone()),
                metric
                    .os
                    .clone()
                    .filter(|v| !v.is_empty())
                    .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
                    .unwrap_or_else(|| line_os.clone()),
                metric
                    .device
                    .clone()
                    .filter(|v| !v.is_empty())
                    .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
                    .unwrap_or_else(|| line_device.clone()),
                truncate_utf8(
                    metric.cid.clone().unwrap_or_default(),
                    MAX_BEACON_FIELD_BYTES,
                ),
                metric
                    .req_id
                    .clone()
                    .map(|v| truncate_utf8(v, MAX_BEACON_FIELD_BYTES))
                    .unwrap_or_else(|| line_req_id.clone()),
                line_city.clone(),
                line_region.clone(),
                line_country.clone(),
                line_pop.clone(),
                line_tls.clone(),
                truncate_utf8(
                    metric.resource_url.clone().unwrap_or_default(),
                    MAX_BEACON_PATH_BYTES,
                ),
                line_asn.clone(),
            ];
            Row { metric, tail }
        })
        .collect();
    let ttfb = float(truthy(line.get("ttfb")).or_else(|| truthy(line.get("time_to_first_byte"))));
    Parsed::Rows(ms, ttfb, rows)
}

fn row_output_bytes(metric: &Metric, tail: &[String; 13]) -> u64 {
    let tail_bytes: usize = tail.iter().map(String::len).sum();
    let head_bytes = if let Some((ref message, ref file, _, _)) = metric.error {
        message.len() + file.len()
    } else {
        metric.name.as_deref().unwrap_or("unknown").len()
            + metric.rating.as_deref().map_or(0, str::len)
    };
    (tail_bytes + head_bytes + 128) as u64
}

/// Converts one raw RUM object into `client_vitals` (`ObjectRows::windows`) and `client_errors`
/// (`ObjectRows::errors`) rows by window. Beacons of another service, `OPTIONS` preflights and
/// health checks are skipped; a line that is not a JSON object or has no time is a bad line,
/// and the rest of the object still converts.
pub fn convert_object(
    gzip: &[u8],
    window_s: i64,
    object_time_s: i64,
    max_decompressed: u64,
    service_id: &str,
) -> Result<ObjectRows, ConvertError> {
    convert_windowed(
        gzip,
        window_s,
        object_time_s,
        max_decompressed,
        service_id,
        ..,
    )
}

pub(super) fn convert_windowed(
    gzip: &[u8],
    window_s: i64,
    object_time_s: i64,
    max_decompressed: u64,
    service_id: &str,
    assigned: impl std::ops::RangeBounds<i64>,
) -> Result<ObjectRows, ConvertError> {
    let mut vitals: BTreeMap<i64, Vitals> = BTreeMap::new();
    let mut errors: BTreeMap<i64, Errors> = BTreeMap::new();
    let (mut rows, mut lines_read, mut bad_lines) = (0u64, 0u64, 0u64);
    let mut bad_sample = None;
    let max_output_bytes = max_decompressed.min(MAX_OBJECT_OUTPUT_BYTES);
    let mut output_bytes: u64 = 0;
    let mut distinct_windows: usize = 0;
    let decompressed = convert::read_lines(gzip, max_decompressed, |line| {
        lines_read += 1;
        let parsed = line.good().map_or(Parsed::Bad, |bytes| {
            parse_line(bytes, service_id, |ms| {
                assigned.contains(&convert::window_of(
                    convert::route(Some(ms), object_time_s),
                    window_s,
                ))
            })
        });
        let (ms, ttfb, parsed_rows) = match parsed {
            Parsed::Rows(ms, ttfb, parsed_rows) => (ms, ttfb, parsed_rows),
            Parsed::Skip => return Ok(()),
            Parsed::Bad => {
                bad_lines += 1;
                bad_sample.get_or_insert_with(|| convert::sample_of(line.bytes()));
                return Ok(());
            }
        };
        let start = convert::window_of(convert::route(Some(ms), object_time_s), window_s);
        for Row { metric, tail } in parsed_rows {
            output_bytes = output_bytes.saturating_add(row_output_bytes(&metric, &tail));
            if output_bytes > max_output_bytes {
                return Err(ConvertError::TooLarge);
            }
            if !vitals.contains_key(&start)
                && !errors.contains_key(&start)
                && distinct_windows >= super::MAX_WINDOWS_PER_OBJECT
            {
                return Err(ConvertError::TooManyWindows);
            }
            rows += 1;
            if let Some((message, file, error_line, error_col)) = metric.error {
                let e = errors.entry(start).or_insert_with(|| {
                    if !vitals.contains_key(&start) {
                        distinct_windows += 1;
                    }
                    Errors::new()
                });
                e.timestamp.append_value(ms);
                e.message.append_value(message);
                e.file.append_value(file);
                e.line.append_value(error_line);
                e.col.append_value(error_col);
                e.tail.push(&tail, ttfb, metric.sample_rate);
            } else {
                let v = vitals.entry(start).or_insert_with(|| {
                    if !errors.contains_key(&start) {
                        distinct_windows += 1;
                    }
                    Vitals::new()
                });
                v.timestamp.append_value(ms);
                v.name
                    .append_value(metric.name.as_deref().unwrap_or("unknown"));
                v.value
                    .append_value(float(metric.value.as_ref()).unwrap_or(0.0));
                v.rating.append_value(metric.rating.unwrap_or_default());
                v.tail.push(&tail, ttfb, metric.sample_rate);
            }
        }
        Ok(())
    })?;
    Ok(ObjectRows {
        windows: vitals
            .into_iter()
            .map(|(start, b)| b.finish().map(|batch| (start, batch)))
            .collect::<Result<_, _>>()?,
        errors: errors
            .into_iter()
            .map(|(start, b)| b.finish().map(|batch| (start, batch)))
            .collect::<Result<_, _>>()?,
        rows,
        lines_read,
        bad_lines,
        bad_sample,
        decompressed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rum_child_skips_unassigned_windows_before_output_budget() {
        let base = 1_700_000_040;
        let text = (0..10)
            .map(|i| {
                format!(
                    "{{\"ts_ms\":{},\"service_id\":\"svc1\"}}\n",
                    (base + i * 60) * 1000
                )
            })
            .collect::<String>();
        let data = zstd::stream::encode_all(text.as_bytes(), 1).unwrap();
        let rows = convert_windowed(&data, 60, base, 1024, "svc1", base + 540..).unwrap();
        assert_eq!(rows.rows, 1);
        assert_eq!(rows.windows[&(base + 540)].num_rows(), 1);
    }

    #[test]
    fn convert_object_rejects_too_many_windows_eagerly() {
        let base: i64 = 1_700_000_040;
        let mut text = Vec::new();
        for i in 0..=super::super::MAX_WINDOWS_PER_OBJECT as i64 {
            let ts_ms = (base + i * 60) * 1000;
            text.extend_from_slice(
                format!("{{\"ts_ms\":{ts_ms},\"service_id\":\"svc1\",\"url\":\"https://example.com/?rum_metric_name=LCP&rum_metric_value=1200\"}}").as_bytes(),
            );
            text.push(b'\n');
        }
        let data = zstd::stream::encode_all(&text[..], 1).unwrap();
        let Err(err) = convert_object(&data, 60, base, convert::MAX_DECOMPRESSED_BYTES, "svc1")
        else {
            panic!("expected too_many_windows error");
        };
        assert_eq!(err.code(), "too_many_windows");
    }
}
