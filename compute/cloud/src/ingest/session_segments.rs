//! Untruncated per-hour session segment Parquet rollups written under
//! `processed/request/session_segments/year=YYYY/month=MM/day=DD/hour=HH/`.
//!
//! Each segment summarizes one `(ip, ja4)` client's contiguous activity within a single closed
//! UTC hour, split strictly on gaps greater than 30 minutes (`1_800_000` ms) with zero row cap.
//! Callers coalesce adjacent hours losslessly iff `next.first_ts - prev.last_ts <= 1_800_000`.

use super::{
    catalog, convert, hour_dir,
    storage::{ListRequest, Object, Store, CDN_READ_LIMIT},
};
use crate::shell::Runtime;
use arrow_array::{
    builder::{Int64Builder, StringBuilder},
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, LargeStringArray,
    RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask},
    file::metadata::{KeyValue, ParquetMetaData},
    file::statistics::Statistics,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

pub const VERSION: &str = "1";
pub const GAP_MS: i64 = 1_800_000;
const MINUTE_MS: i64 = 60_000;
pub const HOUR_S: i64 = 3_600;
const HOUR_MS: i64 = HOUR_S * 1_000;
pub const MAX_BUILT_HOURS: usize = 200;
pub const MAX_ACC_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_OUTPUT_BYTES: usize = 8 * 1024 * 1024;
const MAX_SOURCE_FILES_PER_HOUR: usize = 64;
const ROW_BATCH_SIZE: usize = 4_096;
const SOURCE_MARKER_MAX_BITMAP_HEX_LEN: usize = 64;
const SOURCE_MARKER_MAX_CUSTOM_LEN: usize = 64 * 50;
const BUILD_VCPU_RESERVE_MS: u64 = 120;
const BUILD_HEAP_STOP_MIB: u32 = 72;
const BUILD_LINEAR_MEMORY_STOP_BYTES: u64 = 88 * 1024 * 1024;

const INPUT_COLUMNS: &[&str] = &[
    "timestamp",
    "ts_ms",
    "ip",
    "ja4",
    "cmcd_sid",
    "edge_sid",
    "edge",
    "asn",
    "country",
    "status",
    "resp_bytes",
    "ua",
    "_fla_source_fields_v1",
];

pub fn prefix(scope: &str) -> String {
    format!("{scope}processed/request/session_segments/")
}

pub fn hour_prefix(scope: &str, hour_s: i64) -> String {
    format!("{}{}", prefix(scope), hour_dir(hour_s))
}

pub fn segment_key(scope: &str, hour_s: i64, digest16: &str, rows: u64) -> String {
    format!(
        "{}seg-{digest16}-n{rows}.parquet",
        hour_prefix(scope, hour_s)
    )
}

/// Parses `.../year=YYYY/month=MM/day=DD/hour=HH/seg-<16hex>-n<rows>.parquet`.
pub fn parse_segment_name(key: &str) -> Option<(i64, String, u64)> {
    let file = key.rsplit('/').next()?;
    let stem = file.strip_prefix("seg-")?.strip_suffix(".parquet")?;
    let (digest16, rows_str) = stem.split_once("-n")?;
    if digest16.len() != 16
        || !digest16
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let rows = rows_str.parse::<u64>().ok()?;
    let field = |name: &str| {
        key.split('/')
            .find_map(|part| part.strip_prefix(name))
            .and_then(|v| v.parse::<u32>().ok())
    };
    let date = time::Date::from_calendar_date(
        field("year=")? as i32,
        time::Month::try_from(field("month=")? as u8).ok()?,
        field("day=")? as u8,
    )
    .ok()?;
    let hour = field("hour=")?;
    if hour >= 24 {
        return None;
    }
    let hour_s = date
        .with_hms(hour as u8, 0, 0)
        .ok()?
        .assume_utc()
        .unix_timestamp();
    Some((hour_s, digest16.to_owned(), rows))
}

/// Active request objects overlapping `[hour_s, hour_s + 3600)`.
pub fn hour_objects(objects: &[Object], hour_s: i64) -> Vec<Object> {
    let hour_end = hour_s + HOUR_S;
    objects
        .iter()
        .filter(|obj| {
            catalog::file_bounds(&obj.key)
                .is_some_and(|(start, end)| start < hour_end && end > hour_s)
        })
        .cloned()
        .collect()
}

/// Canonical SHA-256 hex digest over sorted `(key, size)` pairs for an hour's request files.
/// Matches `computeHourSourceDigest` in `frontend/lib/cloud-engine/sessions-segments.ts`.
pub fn source_digest(objects: &[Object]) -> String {
    let mut entries: Vec<(&str, u64)> = objects.iter().map(|o| (o.key.as_str(), o.size)).collect();
    entries.sort_unstable_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(&b.1)));
    let mut hasher = Sha256::new();
    for (key, size) in entries {
        hasher.update(key.as_bytes());
        hasher.update(b"\t");
        hasher.update(size.to_string().as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}

pub fn digest16(digest_hex: &str) -> &str {
    &digest_hex[..digest_hex.len().min(16)]
}

pub fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("ip", DataType::Utf8, false),
                Field::new("ja4", DataType::Utf8, true),
                Field::new("first_ts", DataType::Int64, false),
                Field::new("last_ts", DataType::Int64, false),
                Field::new("req_count", DataType::Int64, false),
                Field::new("streaming_reqs", DataType::Int64, false),
                Field::new("edge_sid_max", DataType::Utf8, true),
                Field::new("edge_count", DataType::Int64, false),
                Field::new("shield_count", DataType::Int64, false),
                Field::new("asn_min", DataType::Int64, true),
                Field::new("country_min", DataType::Utf8, true),
                Field::new("obs_4xx", DataType::Int64, false),
                Field::new("obs_5xx", DataType::Int64, false),
                Field::new("status_known", DataType::Int64, false),
                Field::new("total_bytes", DataType::Int64, false),
                Field::new("ua_min", DataType::Utf8, true),
            ]))
        })
        .clone()
}

fn status_wire_slot() -> Option<usize> {
    static SLOT: OnceLock<Option<usize>> = OnceLock::new();
    *SLOT.get_or_init(|| {
        crate::catalog::data()["fields"]
            .as_array()?
            .iter()
            .find(|f| f["id"].as_str() == Some("status"))?["wire_slot"]
            .as_u64()
            .and_then(|s| usize::try_from(s).ok())
    })
}

/// Exact Rust equivalent of `sourceFieldCoverageSql(..., "status")` in `source-coverage.ts`.
fn marker_has_status(marker: &str, slot: usize) -> bool {
    let Some((bitmap, custom)) = marker.split_once(':') else {
        return false;
    };
    if bitmap.len() > SOURCE_MARKER_MAX_BITMAP_HEX_LEN
        || bitmap.len() % 2 != 0
        || !bitmap.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return false;
    }
    if custom.len() > SOURCE_MARKER_MAX_CUSTOM_LEN {
        return false;
    }
    if !custom.is_empty() {
        for part in custom.split(',') {
            let name = part.strip_prefix('!').unwrap_or(part);
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            {
                return false;
            }
        }
    }
    let byte_idx = slot / 8;
    let hex_start = byte_idx * 2;
    let Some(hex_pair) = bitmap.get(hex_start..hex_start + 2) else {
        return false;
    };
    u8::from_str_radix(hex_pair, 16).is_ok_and(|byte| (byte & (1 << (slot % 8))) != 0)
}

#[derive(Debug, Clone)]
struct SegmentAcc {
    first_ts: i64,
    last_ts: i64,
    req_count: i64,
    streaming_reqs: i64,
    edge_sid_max: Option<String>,
    edge_count: i64,
    shield_count: i64,
    asn_min: Option<i64>,
    country_min: Option<String>,
    obs_4xx: i64,
    obs_5xx: i64,
    status_known: i64,
    total_bytes: i64,
    ua_min: Option<String>,
}

impl SegmentAcc {
    fn new(ts: i64) -> Self {
        Self {
            first_ts: ts,
            last_ts: ts,
            req_count: 0,
            streaming_reqs: 0,
            edge_sid_max: None,
            edge_count: 0,
            shield_count: 0,
            asn_min: None,
            country_min: None,
            obs_4xx: 0,
            obs_5xx: 0,
            status_known: 0,
            total_bytes: 0,
            ua_min: None,
        }
    }

    fn merge(&mut self, other: Self) {
        self.first_ts = self.first_ts.min(other.first_ts);
        self.last_ts = self.last_ts.max(other.last_ts);
        self.req_count += other.req_count;
        self.streaming_reqs += other.streaming_reqs;
        if let Some(sid) = other.edge_sid_max {
            if self
                .edge_sid_max
                .as_deref()
                .is_none_or(|cur| sid.as_str() > cur)
            {
                self.edge_sid_max = Some(sid);
            }
        }
        self.edge_count += other.edge_count;
        self.shield_count += other.shield_count;
        if let Some(asn) = other.asn_min {
            self.asn_min = Some(self.asn_min.map_or(asn, |cur| cur.min(asn)));
        }
        if let Some(country) = other.country_min {
            if self
                .country_min
                .as_deref()
                .is_none_or(|cur| country.as_str() < cur)
            {
                self.country_min = Some(country);
            }
        }
        self.obs_4xx += other.obs_4xx;
        self.obs_5xx += other.obs_5xx;
        self.status_known += other.status_known;
        self.total_bytes += other.total_bytes;
        if let Some(ua) = other.ua_min {
            if self.ua_min.as_deref().is_none_or(|cur| ua.as_str() < cur) {
                self.ua_min = Some(ua);
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentRow {
    pub ip: String,
    pub ja4: Option<String>,
    pub first_ts: i64,
    pub last_ts: i64,
    pub req_count: i64,
    pub streaming_reqs: i64,
    pub edge_sid_max: Option<String>,
    pub edge_count: i64,
    pub shield_count: i64,
    pub asn_min: Option<i64>,
    pub country_min: Option<String>,
    pub obs_4xx: i64,
    pub obs_5xx: i64,
    pub status_known: i64,
    pub total_bytes: i64,
    pub ua_min: Option<String>,
}

enum StrCol<'a> {
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
}

impl<'a> StrCol<'a> {
    fn from_batch(batch: &'a RecordBatch, name: &str) -> Option<Self> {
        let col = batch.column_by_name(name)?;
        if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
            Some(Self::Utf8(a))
        } else if let Some(a) = col.as_any().downcast_ref::<LargeStringArray>() {
            Some(Self::Large(a))
        } else {
            col.as_any()
                .downcast_ref::<StringViewArray>()
                .map(Self::View)
        }
    }

    fn get(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(a) => a.is_valid(row).then(|| a.value(row)),
            Self::Large(a) => a.is_valid(row).then(|| a.value(row)),
            Self::View(a) => a.is_valid(row).then(|| a.value(row)),
        }
    }
}

enum NumCol<'a> {
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    U64(&'a UInt64Array),
    U32(&'a UInt32Array),
    F64(&'a Float64Array),
}

impl<'a> NumCol<'a> {
    fn from_batch(batch: &'a RecordBatch, name: &str) -> Option<Self> {
        let col = batch.column_by_name(name)?;
        if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
            Some(Self::I64(a))
        } else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
            Some(Self::I32(a))
        } else if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
            Some(Self::U64(a))
        } else if let Some(a) = col.as_any().downcast_ref::<UInt32Array>() {
            Some(Self::U32(a))
        } else {
            col.as_any().downcast_ref::<Float64Array>().map(Self::F64)
        }
    }

    fn get_i64(&self, row: usize) -> Option<i64> {
        match self {
            Self::I64(a) => a.is_valid(row).then(|| a.value(row)),
            Self::I32(a) => a.is_valid(row).then(|| i64::from(a.value(row))),
            Self::U64(a) => {
                if a.is_valid(row) {
                    i64::try_from(a.value(row)).ok()
                } else {
                    None
                }
            }
            Self::U32(a) => a.is_valid(row).then(|| i64::from(a.value(row))),
            Self::F64(a) => a
                .is_valid(row)
                .then(|| a.value(row))
                .filter(|v| v.is_finite())
                .map(|v| v as i64),
        }
    }

    fn get_f64(&self, row: usize) -> Option<f64> {
        match self {
            Self::I64(a) => a.is_valid(row).then(|| a.value(row) as f64),
            Self::I32(a) => a.is_valid(row).then(|| f64::from(a.value(row))),
            Self::U64(a) => a.is_valid(row).then(|| a.value(row) as f64),
            Self::U32(a) => a.is_valid(row).then(|| f64::from(a.value(row))),
            Self::F64(a) => a
                .is_valid(row)
                .then(|| a.value(row))
                .filter(|v| v.is_finite()),
        }
    }
}

enum EdgeCol<'a> {
    Bool(&'a BooleanArray),
    Num(NumCol<'a>),
}

impl<'a> EdgeCol<'a> {
    fn from_batch(batch: &'a RecordBatch) -> Option<Self> {
        let col = batch.column_by_name("edge")?;
        if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
            Some(Self::Bool(a))
        } else {
            NumCol::from_batch(batch, "edge").map(Self::Num)
        }
    }

    fn get(&self, row: usize) -> Option<bool> {
        match self {
            Self::Bool(a) => a.is_valid(row).then(|| a.value(row)),
            Self::Num(n) => match n.get_f64(row) {
                Some(1.0) => Some(true),
                Some(0.0) => Some(false),
                _ => None,
            },
        }
    }
}

enum TsCol<'a> {
    Ms(&'a TimestampMillisecondArray),
    Us(&'a TimestampMicrosecondArray),
    Ns(&'a TimestampNanosecondArray),
}

impl<'a> TsCol<'a> {
    fn from_batch(batch: &'a RecordBatch) -> Option<Self> {
        let col = batch.column_by_name("timestamp")?;
        if let Some(a) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
            Some(Self::Ms(a))
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
            Some(Self::Us(a))
        } else {
            col.as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .map(Self::Ns)
        }
    }

    fn get_ms(&self, row: usize) -> Option<i64> {
        match self {
            Self::Ms(a) => a.is_valid(row).then(|| a.value(row)),
            Self::Us(a) => a.is_valid(row).then(|| a.value(row).div_euclid(1_000)),
            Self::Ns(a) => a.is_valid(row).then(|| a.value(row).div_euclid(1_000_000)),
        }
    }
}

pub struct BuiltSegments {
    pub bytes: Vec<u8>,
    pub rows: u64,
    pub has_ja4: bool,
    pub has_edge: bool,
    pub has_status: bool,
}

struct Aggregator {
    clients: BTreeMap<(String, Option<String>), BTreeMap<i64, SegmentAcc>>,
    est_bytes: usize,
    max_acc_bytes: usize,
    has_ja4: bool,
    has_edge: bool,
    has_status: bool,
    status_slot: Option<usize>,
}

fn charge_bytes(est: &mut usize, max: usize, delta: usize) -> Result<(), &'static str> {
    *est = est.saturating_add(delta);
    if *est > max {
        return Err("memory_budget");
    }
    Ok(())
}

impl Aggregator {
    fn new(max_acc_bytes: usize) -> Self {
        Self {
            clients: BTreeMap::new(),
            est_bytes: 0,
            max_acc_bytes,
            has_ja4: false,
            has_edge: false,
            has_status: false,
            status_slot: status_wire_slot(),
        }
    }

    fn observe_schema(&mut self, file_schema: &arrow_schema::Schema) {
        self.has_ja4 |= file_schema.field_with_name("ja4").is_ok();
        self.has_edge |= file_schema.field_with_name("edge").is_ok();
        self.has_status |= file_schema.field_with_name("status").is_ok();
    }

    fn push_batch(
        &mut self,
        batch: &RecordBatch,
        hour_start_ms: i64,
        hour_end_ms: i64,
    ) -> Result<(), &'static str> {
        let Some(ip_col) = StrCol::from_batch(batch, "ip") else {
            return Ok(());
        };
        let ts_ms_col = NumCol::from_batch(batch, "ts_ms");
        let ts_col = TsCol::from_batch(batch);
        if ts_ms_col.is_none() && ts_col.is_none() {
            return Ok(());
        }
        let ja4_col = StrCol::from_batch(batch, "ja4");
        let cmcd_sid_col = StrCol::from_batch(batch, "cmcd_sid");
        let edge_sid_col = StrCol::from_batch(batch, "edge_sid");
        let edge_col = EdgeCol::from_batch(batch);
        let asn_col = NumCol::from_batch(batch, "asn");
        let country_col = StrCol::from_batch(batch, "country");
        let status_col = NumCol::from_batch(batch, "status");
        let resp_bytes_col = NumCol::from_batch(batch, "resp_bytes");
        let ua_col = StrCol::from_batch(batch, "ua");
        let marker_col = StrCol::from_batch(batch, "_fla_source_fields_v1");
        let has_marker_col = marker_col.is_some();

        for row in 0..batch.num_rows() {
            let Some(ip) = ip_col.get(row).filter(|s| !s.is_empty()) else {
                continue;
            };
            let Some(ts) = ts_ms_col
                .as_ref()
                .and_then(|c| c.get_i64(row))
                .or_else(|| ts_col.as_ref().and_then(|c| c.get_ms(row)))
            else {
                continue;
            };
            if ts < hour_start_ms || ts >= hour_end_ms {
                continue;
            }
            let ja4 = ja4_col.as_ref().and_then(|c| c.get(row));
            let key = (ip.to_owned(), ja4.map(str::to_owned));
            let is_new_client = !self.clients.contains_key(&key);
            if is_new_client {
                charge_bytes(
                    &mut self.est_bytes,
                    self.max_acc_bytes,
                    64 + key.0.len() + key.1.as_ref().map_or(0, String::len),
                )?;
            }
            let minute = ts.div_euclid(MINUTE_MS);
            let minutes = self.clients.entry(key).or_default();
            let is_new_minute = !minutes.contains_key(&minute);
            if is_new_minute {
                charge_bytes(&mut self.est_bytes, self.max_acc_bytes, 192)?;
            }
            let acc = minutes.entry(minute).or_insert_with(|| SegmentAcc::new(ts));
            acc.first_ts = acc.first_ts.min(ts);
            acc.last_ts = acc.last_ts.max(ts);
            acc.req_count += 1;

            if cmcd_sid_col
                .as_ref()
                .and_then(|c| c.get(row))
                .is_some_and(|s| !s.is_empty())
            {
                acc.streaming_reqs += 1;
            }
            if let Some(sid) = edge_sid_col.as_ref().and_then(|c| c.get(row)) {
                if acc.edge_sid_max.as_deref().is_none_or(|cur| sid > cur) {
                    let delta = sid
                        .len()
                        .saturating_sub(acc.edge_sid_max.as_ref().map_or(0, String::len));
                    if delta > 0 {
                        charge_bytes(&mut self.est_bytes, self.max_acc_bytes, delta)?;
                    }
                    acc.edge_sid_max = Some(sid.to_owned());
                }
            }
            if let Some(edge) = edge_col.as_ref().and_then(|c| c.get(row)) {
                if edge {
                    acc.edge_count += 1;
                } else {
                    acc.shield_count += 1;
                }
            }
            if let Some(asn) = asn_col.as_ref().and_then(|c| c.get_i64(row)) {
                acc.asn_min = Some(acc.asn_min.map_or(asn, |cur| cur.min(asn)));
            }
            if let Some(country) = country_col.as_ref().and_then(|c| c.get(row)) {
                if acc.country_min.as_deref().is_none_or(|cur| country < cur) {
                    let delta = country
                        .len()
                        .saturating_sub(acc.country_min.as_ref().map_or(0, String::len));
                    if delta > 0 {
                        charge_bytes(&mut self.est_bytes, self.max_acc_bytes, delta)?;
                    }
                    acc.country_min = Some(country.to_owned());
                }
            }
            if let Some(status) = status_col.as_ref().and_then(|c| c.get_f64(row)) {
                let status_covered = if !has_marker_col {
                    true
                } else {
                    match marker_col.as_ref().and_then(|c| c.get(row)) {
                        None => true,
                        Some(marker) => self
                            .status_slot
                            .is_some_and(|slot| marker_has_status(marker, slot)),
                    }
                };
                if status_covered && status > 0.0 {
                    acc.status_known += 1;
                    if (400.0..500.0).contains(&status) {
                        acc.obs_4xx += 1;
                    } else if status >= 500.0 {
                        acc.obs_5xx += 1;
                    }
                }
            }
            if let Some(bytes) = resp_bytes_col.as_ref().and_then(|c| c.get_i64(row)) {
                acc.total_bytes += bytes;
            }
            if let Some(ua) = ua_col.as_ref().and_then(|c| c.get(row)) {
                if acc.ua_min.as_deref().is_none_or(|cur| ua < cur) {
                    let delta = ua
                        .len()
                        .saturating_sub(acc.ua_min.as_ref().map_or(0, String::len));
                    if delta > 0 {
                        charge_bytes(&mut self.est_bytes, self.max_acc_bytes, delta)?;
                    }
                    acc.ua_min = Some(ua.to_owned());
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> (Vec<SegmentRow>, bool, bool, bool) {
        let mut out = Vec::new();
        for ((ip, ja4), minutes) in self.clients {
            let mut current: Option<SegmentAcc> = None;
            for (_, minute_acc) in minutes {
                match current.as_mut() {
                    Some(prev) if minute_acc.first_ts - prev.last_ts <= GAP_MS => {
                        prev.merge(minute_acc);
                    }
                    Some(_) => {
                        let prev = current.replace(minute_acc).unwrap();
                        out.push(into_row(ip.clone(), ja4.clone(), prev));
                    }
                    None => current = Some(minute_acc),
                }
            }
            if let Some(prev) = current {
                out.push(into_row(ip, ja4, prev));
            }
        }
        out.sort_by(|a, b| {
            a.ip.cmp(&b.ip)
                .then_with(|| a.ja4.cmp(&b.ja4))
                .then_with(|| a.first_ts.cmp(&b.first_ts))
                .then_with(|| a.last_ts.cmp(&b.last_ts))
        });
        (out, self.has_ja4, self.has_edge, self.has_status)
    }
}

fn into_row(ip: String, ja4: Option<String>, acc: SegmentAcc) -> SegmentRow {
    SegmentRow {
        ip,
        ja4,
        first_ts: acc.first_ts,
        last_ts: acc.last_ts,
        req_count: acc.req_count,
        streaming_reqs: acc.streaming_reqs,
        edge_sid_max: acc.edge_sid_max,
        edge_count: acc.edge_count,
        shield_count: acc.shield_count,
        asn_min: acc.asn_min,
        country_min: acc.country_min,
        obs_4xx: acc.obs_4xx,
        obs_5xx: acc.obs_5xx,
        status_known: acc.status_known,
        total_bytes: acc.total_bytes,
        ua_min: acc.ua_min,
    }
}

fn row_group_overlaps_hour(
    meta: &ParquetMetaData,
    rg_idx: usize,
    hour_start_ms: i64,
    hour_end_ms: i64,
) -> bool {
    let group = meta.row_group(rg_idx);
    for col in group.columns() {
        let name = col.column_path().string();
        if name != "ts_ms" && name != "timestamp" {
            continue;
        }
        let Some(Statistics::Int64(stats)) = col.statistics() else {
            continue;
        };
        let (Some(&min_raw), Some(&max_raw)) = (stats.min_opt(), stats.max_opt()) else {
            continue;
        };
        let (min_ms, max_ms) = if name == "ts_ms" {
            (min_raw, max_raw)
        } else {
            use parquet::basic::{LogicalType, TimeUnit};
            match col.column_descr().logical_type_ref() {
                Some(LogicalType::Timestamp(time)) => match time.unit {
                    TimeUnit::MILLIS => (min_raw, max_raw),
                    TimeUnit::MICROS => (min_raw.div_euclid(1_000), max_raw.div_euclid(1_000)),
                    TimeUnit::NANOS => {
                        (min_raw.div_euclid(1_000_000), max_raw.div_euclid(1_000_000))
                    }
                },
                _ => continue,
            }
        };
        return max_ms >= hour_start_ms && min_ms < hour_end_ms;
    }
    true
}

fn ingest_parquet_bytes(
    agg: &mut Aggregator,
    bytes: Bytes,
    hour_start_ms: i64,
    hour_end_ms: i64,
) -> Result<(), &'static str> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|_| "parquet_invalid")?;
    let arrow_schema = builder.schema().clone();
    agg.observe_schema(&arrow_schema);
    let parquet_meta = builder.metadata().clone();
    let parquet_schema = parquet_meta.file_metadata().schema_descr_ptr();
    let col_indices: Vec<usize> = parquet_schema
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(idx, col)| {
            let path = col.path().parts();
            (path.len() == 1 && INPUT_COLUMNS.contains(&path[0].as_str())).then_some(idx)
        })
        .collect();
    if col_indices.is_empty() {
        return Ok(());
    }
    let row_groups: Vec<usize> = (0..parquet_meta.num_row_groups())
        .filter(|&rg| row_group_overlaps_hour(&parquet_meta, rg, hour_start_ms, hour_end_ms))
        .collect();
    if row_groups.is_empty() {
        return Ok(());
    }
    let mask = ProjectionMask::roots(&parquet_schema, col_indices);
    let reader = builder
        .with_projection(mask)
        .with_row_groups(row_groups)
        .with_batch_size(ROW_BATCH_SIZE)
        .build()
        .map_err(|_| "parquet_reader")?;
    for batch_res in reader {
        let batch = batch_res.map_err(|_| "parquet_decode")?;
        agg.push_batch(&batch, hour_start_ms, hour_end_ms)?;
    }
    Ok(())
}

fn encode_segments(
    hour_s: i64,
    source_digest_hex: &str,
    rows: &[SegmentRow],
    has_ja4: bool,
    has_edge: bool,
    has_status: bool,
) -> Result<Vec<u8>, String> {
    let mut ip = StringBuilder::new();
    let mut ja4 = StringBuilder::new();
    let mut first_ts = Int64Builder::new();
    let mut last_ts = Int64Builder::new();
    let mut req_count = Int64Builder::new();
    let mut streaming_reqs = Int64Builder::new();
    let mut edge_sid_max = StringBuilder::new();
    let mut edge_count = Int64Builder::new();
    let mut shield_count = Int64Builder::new();
    let mut asn_min = Int64Builder::new();
    let mut country_min = StringBuilder::new();
    let mut obs_4xx = Int64Builder::new();
    let mut obs_5xx = Int64Builder::new();
    let mut status_known = Int64Builder::new();
    let mut total_bytes = Int64Builder::new();
    let mut ua_min = StringBuilder::new();

    for r in rows {
        ip.append_value(&r.ip);
        ja4.append_option(r.ja4.as_deref());
        first_ts.append_value(r.first_ts);
        last_ts.append_value(r.last_ts);
        req_count.append_value(r.req_count);
        streaming_reqs.append_value(r.streaming_reqs);
        edge_sid_max.append_option(r.edge_sid_max.as_deref());
        edge_count.append_value(r.edge_count);
        shield_count.append_value(r.shield_count);
        asn_min.append_option(r.asn_min);
        country_min.append_option(r.country_min.as_deref());
        obs_4xx.append_value(r.obs_4xx);
        obs_5xx.append_value(r.obs_5xx);
        status_known.append_value(r.status_known);
        total_bytes.append_value(r.total_bytes);
        ua_min.append_option(r.ua_min.as_deref());
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(ip.finish()),
        Arc::new(ja4.finish()),
        Arc::new(first_ts.finish()),
        Arc::new(last_ts.finish()),
        Arc::new(req_count.finish()),
        Arc::new(streaming_reqs.finish()),
        Arc::new(edge_sid_max.finish()),
        Arc::new(edge_count.finish()),
        Arc::new(shield_count.finish()),
        Arc::new(asn_min.finish()),
        Arc::new(country_min.finish()),
        Arc::new(obs_4xx.finish()),
        Arc::new(obs_5xx.finish()),
        Arc::new(status_known.finish()),
        Arc::new(total_bytes.finish()),
        Arc::new(ua_min.finish()),
    ];
    let batch = RecordBatch::try_new(schema(), columns)
        .map_err(|e| format!("session_segments batch: {e}"))?;
    let flag = |b: bool| if b { "1" } else { "0" }.to_owned();
    let metadata = vec![
        KeyValue::new("flp_session_segments".into(), VERSION.to_owned()),
        KeyValue::new("flp_session_segments_hour".into(), hour_s.to_string()),
        KeyValue::new(
            "flp_session_segments_source_digest".into(),
            source_digest_hex.to_owned(),
        ),
        KeyValue::new("flp_session_segments_has_ja4".into(), flag(has_ja4)),
        KeyValue::new("flp_session_segments_has_edge".into(), flag(has_edge)),
        KeyValue::new("flp_session_segments_has_status".into(), flag(has_status)),
    ];
    convert::encode_record_batch(schema(), &batch, metadata)
}

/// Pure builder used by both production compaction and unit tests.
pub fn build_from_parquet_files(
    hour_s: i64,
    source_digest_hex: &str,
    files: &[Bytes],
    max_acc_bytes: usize,
) -> Result<BuiltSegments, &'static str> {
    let hour_start_ms = hour_s.saturating_mul(1_000);
    let hour_end_ms = hour_start_ms.saturating_add(HOUR_MS);
    let mut agg = Aggregator::new(max_acc_bytes);
    for bytes in files {
        ingest_parquet_bytes(&mut agg, bytes.clone(), hour_start_ms, hour_end_ms)?;
    }
    let (rows, has_ja4, has_edge, has_status) = agg.finish();
    let encoded = encode_segments(
        hour_s,
        source_digest_hex,
        &rows,
        has_ja4,
        has_edge,
        has_status,
    )
    .map_err(|_| "encode_failed")?;
    if encoded.len() > MAX_OUTPUT_BYTES {
        return Err("output_budget");
    }
    Ok(BuiltSegments {
        bytes: encoded,
        rows: rows.len() as u64,
        has_ja4,
        has_edge,
        has_status,
    })
}

pub enum HourBuildResult {
    Built { digest16: String },
    AlreadyBuilt { digest16: String },
    Skipped { digest16: String },
    Deferred,
}

fn within_build_limits<R: Runtime>(store: &Store<'_, R>, vcpu_stop_ms: u64) -> bool {
    store.within_wall()
        && store.vcpu_ms() < vcpu_stop_ms
        && store
            .runtime
            .heap_mib()
            .is_none_or(|heap| heap < BUILD_HEAP_STOP_MIB)
        && store
            .runtime
            .linear_memory_high_water_bytes()
            .is_none_or(|bytes| bytes < BUILD_LINEAR_MEMORY_STOP_BYTES)
}

/// Non-blocking closed-hour segment builder invoked after compaction commits.
/// Never fails ingest or compaction; deterministic over-budget hours return `Skipped`.
pub fn maybe_build_hour<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    hour_s: i64,
    objects: &[Object],
    reserve_calls: u32,
) -> HourBuildResult {
    let full_digest = source_digest(objects);
    let d16 = digest16(&full_digest).to_owned();
    if objects.is_empty()
        || objects.len() > MAX_SOURCE_FILES_PER_HOUR
        || objects
            .iter()
            .any(|o| o.size == 0 || o.size > CDN_READ_LIMIT as u64)
    {
        return HourBuildResult::Skipped { digest16: d16 };
    }
    let needed_calls = objects.len() as u32 + 4 + reserve_calls;
    if store.runtime.admin_remaining_calls() < needed_calls {
        return HourBuildResult::Deferred;
    }
    let vcpu_stop_ms = super::compaction::VCPU_STOP_MS.saturating_sub(BUILD_VCPU_RESERVE_MS);
    if !within_build_limits(store, vcpu_stop_ms) {
        return HourBuildResult::Deferred;
    }
    let scope = super::scope(store.service);
    let folder = hour_prefix(&scope, hour_s);
    let existing = match store.list(&folder, None, None, 100, None) {
        Ok(page) => page.objects,
        Err(_) => return HourBuildResult::Deferred,
    };
    if existing
        .iter()
        .any(|obj| parse_segment_name(&obj.key).is_some_and(|(h, d, _)| h == hour_s && d == d16))
    {
        return HourBuildResult::AlreadyBuilt { digest16: d16 };
    }
    let hour_start_ms = hour_s.saturating_mul(1_000);
    let hour_end_ms = hour_start_ms.saturating_add(HOUR_MS);
    let mut agg = Aggregator::new(MAX_ACC_BYTES);
    let mut sorted = objects.to_vec();
    sorted.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    for obj in &sorted {
        if store.runtime.admin_remaining_calls() < reserve_calls + 3
            || !within_build_limits(store, vcpu_stop_ms)
        {
            return HourBuildResult::Deferred;
        }
        let body = match store.get(cdn_key, &obj.key, CDN_READ_LIMIT) {
            Ok(Some(bytes)) => bytes,
            _ => return HourBuildResult::Deferred,
        };
        if let Err(reason) =
            ingest_parquet_bytes(&mut agg, Bytes::from(body), hour_start_ms, hour_end_ms)
        {
            return if reason == "memory_budget" {
                HourBuildResult::Skipped { digest16: d16 }
            } else {
                HourBuildResult::Deferred
            };
        }
    }
    if !within_build_limits(store, vcpu_stop_ms) {
        return HourBuildResult::Deferred;
    }
    let (rows, has_ja4, has_edge, has_status) = agg.finish();
    let encoded = match encode_segments(hour_s, &full_digest, &rows, has_ja4, has_edge, has_status)
    {
        Ok(bytes) if bytes.len() <= MAX_OUTPUT_BYTES => bytes,
        _ => return HourBuildResult::Skipped { digest16: d16 },
    };
    let out_key = segment_key(&scope, hour_s, &d16, rows.len() as u64);
    if store.put_verified(&out_key, encoded).is_err() {
        return HourBuildResult::Deferred;
    }
    for old in existing {
        if old.key != out_key
            && parse_segment_name(&old.key).is_some_and(|(h, _, _)| h == hour_s)
            && store.runtime.admin_remaining_calls() > reserve_calls + 1
        {
            let _ = store.delete(&old.key);
        }
    }
    HourBuildResult::Built { digest16: d16 }
}

/// Parallel hour-folder listing used by `api::files` for `dataset=session_segments`.
pub fn list_hour_files<R: Runtime>(
    store: &Store<'_, R>,
    from_s: i64,
    to_s: i64,
    start_hour: Option<i64>,
    max_calls: u32,
) -> Result<(Vec<serde_json::Value>, Option<i64>), String> {
    if to_s <= from_s {
        return Ok((Vec::new(), None));
    }
    let scope = super::scope(store.service);
    let first_h = super::hour_floor(from_s);
    let last_h = super::hour_floor(to_s - 1);
    let mut h = start_hour.unwrap_or(first_h).max(first_h);
    let mut hours = Vec::new();
    let budget = max_calls.clamp(1, 20) as usize;
    while h <= last_h && hours.len() < budget {
        hours.push(h);
        h += HOUR_S;
    }
    let folders: Vec<String> = hours.iter().map(|&hr| hour_prefix(&scope, hr)).collect();
    let requests: Vec<ListRequest<'_>> = folders
        .iter()
        .map(|folder| ListRequest {
            prefix: folder.as_str(),
            start_after: None,
            token: None,
            max_keys: 32,
            delimiter: None,
        })
        .collect();
    let pages = store.list_many(&requests);
    let mut out = Vec::new();
    for (&hr, page_res) in hours.iter().zip(pages) {
        let page = page_res?;
        for obj in page.objects {
            let Some((parsed_hour, d16, rows)) = parse_segment_name(&obj.key) else {
                continue;
            };
            if parsed_hour != hr {
                continue;
            }
            out.push(serde_json::json!({
                "key": obj.key,
                "start": super::rfc3339(hr),
                "end": super::rfc3339(hr + HOUR_S),
                "size": obj.size,
                "rows": rows,
                "hour": hr,
                "digest16": d16,
            }));
        }
    }
    let next_hour = (h <= last_h).then_some(h);
    Ok((out, next_hour))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{BooleanBuilder, Float64Builder, Int32Builder};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    fn status_marker(has_status: bool) -> String {
        let slot = status_wire_slot().expect("status wire slot");
        let mut bits = [0u8; 32];
        if has_status {
            bits[slot / 8] |= 1 << (slot % 8);
        }
        format!("{}:", hex::encode(bits))
    }

    type TestRow<'a> = (
        i64,
        &'a str,
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
        Option<bool>,
        Option<i64>,
        Option<&'a str>,
        Option<i32>,
        Option<i64>,
        Option<&'a str>,
        Option<String>,
    );

    fn make_source_parquet(hour_s: i64, rows: Vec<TestRow<'_>>) -> Bytes {
        let mut ts = Int64Builder::new();
        let mut ip = StringBuilder::new();
        let mut ja4 = StringBuilder::new();
        let mut cmcd = StringBuilder::new();
        let mut edge_sid = StringBuilder::new();
        let mut edge = BooleanBuilder::new();
        let mut asn = Int64Builder::new();
        let mut country = StringBuilder::new();
        let mut status = Int32Builder::new();
        let mut bytes_b = Int64Builder::new();
        let mut ua = StringBuilder::new();
        let mut marker = StringBuilder::new();
        let mut unused_url = StringBuilder::new();
        let base_ms = hour_s * 1_000;
        for (offset_ms, ip_v, ja4_v, cmcd_v, es_v, edge_v, asn_v, c_v, st_v, rb_v, ua_v, mk_v) in
            rows
        {
            ts.append_value(base_ms + offset_ms);
            ip.append_value(ip_v);
            ja4.append_option(ja4_v);
            cmcd.append_option(cmcd_v);
            edge_sid.append_option(es_v);
            edge.append_option(edge_v);
            asn.append_option(asn_v);
            country.append_option(c_v);
            status.append_option(st_v);
            bytes_b.append_option(rb_v);
            ua.append_option(ua_v);
            marker.append_option(mk_v.as_deref());
            unused_url.append_value("/ignored-url");
        }
        let s = Arc::new(Schema::new(vec![
            Field::new("ts_ms", DataType::Int64, false),
            Field::new("ip", DataType::Utf8, false),
            Field::new("ja4", DataType::Utf8, true),
            Field::new("cmcd_sid", DataType::Utf8, true),
            Field::new("edge_sid", DataType::Utf8, true),
            Field::new("edge", DataType::Boolean, true),
            Field::new("asn", DataType::Int64, true),
            Field::new("country", DataType::Utf8, true),
            Field::new("status", DataType::Int32, true),
            Field::new("resp_bytes", DataType::Int64, true),
            Field::new("ua", DataType::Utf8, true),
            Field::new("_fla_source_fields_v1", DataType::Utf8, true),
            Field::new("url", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            s.clone(),
            vec![
                Arc::new(ts.finish()),
                Arc::new(ip.finish()),
                Arc::new(ja4.finish()),
                Arc::new(cmcd.finish()),
                Arc::new(edge_sid.finish()),
                Arc::new(edge.finish()),
                Arc::new(asn.finish()),
                Arc::new(country.finish()),
                Arc::new(status.finish()),
                Arc::new(bytes_b.finish()),
                Arc::new(ua.finish()),
                Arc::new(marker.finish()),
                Arc::new(unused_url.finish()),
            ],
        )
        .unwrap();
        Bytes::from(convert::encode_record_batch(s, &batch, Vec::new()).unwrap())
    }

    #[test]
    fn segment_name_and_source_digest_round_trip() {
        let hour = 1_767_225_600; // 2026-01-01T00:00:00Z
        let objs = vec![
            Object {
                key: "processed/request/year=2026/month=01/day=01/hour=00/window=1767225600-1767225660-a-n10.parquet".into(),
                size: 512,
                last_modified: None,
            },
            Object {
                key: "processed/request/year=2026/month=01/day=01/hour=00/window=1767225660-1767225720-b-n20.parquet".into(),
                size: 1024,
                last_modified: None,
            },
        ];
        let d1 = source_digest(&objs);
        assert_eq!(d1.len(), 64);
        assert_eq!(
            d1,
            "06f04558bbc7d83d962e901a7ad335db1e014612c98d17ae93921b350f928515"
        );
        let mut rev = objs.clone();
        rev.reverse();
        assert_eq!(d1, source_digest(&rev));
        let key = segment_key("pq/", hour, digest16(&d1), 42);
        assert_eq!(
            parse_segment_name(&key),
            Some((hour, digest16(&d1).to_owned(), 42))
        );
        assert!(parse_segment_name(
            "pq/processed/request/year=2026/month=01/day=01/hour=00/seg-xyz-n1.parquet"
        )
        .is_none());
    }

    #[test]
    fn splits_on_exact_30_min_gap_clips_day_compact_and_preserves_status_coverage() {
        let hour = 1_767_225_600;
        let covered = status_marker(true);
        let missing = status_marker(false);
        let src = make_source_parquet(
            hour,
            vec![
                // Before hour (must be clipped out).
                (
                    -1_000,
                    "192.0.2.1",
                    Some("j1"),
                    None,
                    None,
                    Some(true),
                    Some(64500),
                    Some("US"),
                    Some(200),
                    Some(10),
                    Some("B"),
                    Some(covered.clone()),
                ),
                // Inside hour: exact 1_800_000 ms gap keeps one segment.
                (
                    0,
                    "192.0.2.1",
                    Some("j1"),
                    Some("s1"),
                    Some("e1"),
                    Some(true),
                    Some(64510),
                    Some("US"),
                    Some(200),
                    Some(100),
                    Some("Z"),
                    Some(covered.clone()),
                ),
                (
                    1_800_000,
                    "192.0.2.1",
                    Some("j1"),
                    Some(""),
                    Some("e9"),
                    Some(false),
                    Some(64500),
                    Some("CA"),
                    Some(404),
                    Some(200),
                    Some("A"),
                    Some(covered.clone()),
                ),
                // Missing status marker row on second client -> status_known=1, req_count=2.
                (
                    10_000,
                    "192.0.2.2",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(500),
                    Some(50),
                    Some("U"),
                    Some(covered.clone()),
                ),
                (
                    11_000,
                    "192.0.2.2",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(404),
                    Some(25),
                    None,
                    Some(missing.clone()),
                ),
                // Status=0 with covered marker counts as unknown.
                (
                    20_000,
                    "192.0.2.3",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(0),
                    Some(10),
                    None,
                    Some(covered.clone()),
                ),
                // Invalid marker counts as unknown.
                (
                    20_000,
                    "192.0.2.4",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(200),
                    Some(10),
                    None,
                    Some("bad".into()),
                ),
                // Exact 1_800_001 ms gap splits into two segments.
                (
                    0,
                    "192.0.2.5",
                    Some("j5"),
                    None,
                    None,
                    Some(true),
                    Some(1),
                    Some("US"),
                    Some(200),
                    Some(1),
                    Some("ua1"),
                    Some(covered.clone()),
                ),
                (
                    1_800_001,
                    "192.0.2.5",
                    Some("j5"),
                    None,
                    None,
                    Some(false),
                    Some(2),
                    Some("DE"),
                    Some(503),
                    Some(2),
                    Some("ua0"),
                    Some(covered),
                ),
                // At exact hour_end (exclusive, must be clipped out).
                (
                    3_600_000,
                    "192.0.2.9",
                    None,
                    None,
                    None,
                    Some(true),
                    Some(1),
                    Some("US"),
                    Some(200),
                    Some(1),
                    Some("x"),
                    None,
                ),
            ],
        );
        let built = build_from_parquet_files(hour, "abcd", &[src], MAX_ACC_BYTES).unwrap();
        assert_eq!(built.rows, 6);
        assert!(built.has_ja4 && built.has_edge && built.has_status);

        let meta_reader =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(built.bytes.clone())).unwrap();
        let file_kv: BTreeMap<_, _> = meta_reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .map(|kv| (kv.key.as_str(), kv.value.as_deref()))
            .collect();
        assert_eq!(file_kv.get("flp_session_segments"), Some(&Some("1")));
        assert_eq!(
            file_kv.get("flp_session_segments_hour"),
            Some(&Some("1767225600"))
        );
        assert_eq!(
            file_kv.get("flp_session_segments_source_digest"),
            Some(&Some("abcd"))
        );
        assert_eq!(
            file_kv.get("flp_session_segments_has_ja4"),
            Some(&Some("1"))
        );
        assert_eq!(
            file_kv.get("flp_session_segments_has_edge"),
            Some(&Some("1"))
        );
        assert_eq!(
            file_kv.get("flp_session_segments_has_status"),
            Some(&Some("1"))
        );

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(built.bytes))
            .unwrap()
            .build()
            .unwrap();

        let batches: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
        let b = &batches[0];
        let ip = b
            .column_by_name("ip")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let reqs = b
            .column_by_name("req_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let s_reqs = b
            .column_by_name("streaming_reqs")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let es = b
            .column_by_name("edge_sid_max")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let edge_c = b
            .column_by_name("edge_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let shield_c = b
            .column_by_name("shield_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let asn = b
            .column_by_name("asn_min")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let country = b
            .column_by_name("country_min")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let o4 = b
            .column_by_name("obs_4xx")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let o5 = b
            .column_by_name("obs_5xx")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sk = b
            .column_by_name("status_known")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let tb = b
            .column_by_name("total_bytes")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ua = b
            .column_by_name("ua_min")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(ip.value(0), "192.0.2.1");
        assert_eq!(
            (
                reqs.value(0),
                s_reqs.value(0),
                edge_c.value(0),
                shield_c.value(0)
            ),
            (2, 1, 1, 1)
        );
        assert_eq!(
            (es.value(0), asn.value(0), country.value(0), ua.value(0)),
            ("e9", 64500, "CA", "A")
        );
        assert_eq!(
            (o4.value(0), o5.value(0), sk.value(0), tb.value(0)),
            (1, 0, 2, 300)
        );

        assert_eq!(ip.value(1), "192.0.2.2");
        assert_eq!(
            (reqs.value(1), o4.value(1), o5.value(1), sk.value(1)),
            (2, 0, 1, 1)
        );

        assert_eq!(ip.value(2), "192.0.2.3");
        assert_eq!((reqs.value(2), sk.value(2)), (1, 0));

        assert_eq!(ip.value(3), "192.0.2.4");
        assert_eq!((reqs.value(3), sk.value(3)), (1, 0));

        assert_eq!((ip.value(4), ip.value(5)), ("192.0.2.5", "192.0.2.5"));
        assert_eq!((reqs.value(4), reqs.value(5)), (1, 1));
    }

    #[test]
    fn memory_budget_skips_instead_of_truncating_and_handles_missing_optional_cols() {
        let hour = 1_767_225_600;
        let src = make_source_parquet(
            hour,
            vec![
                (
                    0,
                    "192.0.2.1",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(200),
                    Some(10),
                    None,
                    None,
                ),
                (
                    1_000,
                    "192.0.2.2",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(200),
                    Some(10),
                    None,
                    None,
                ),
            ],
        );
        assert_eq!(
            build_from_parquet_files(hour, "abcd", &[src], 100).err(),
            Some("memory_budget")
        );

        // Minimal schema lacking ja4, edge, status, and _fla_source_fields_v1.
        let mut ts = Float64Builder::new();
        let mut ip = StringBuilder::new();
        ts.append_value((hour * 1_000) as f64);
        ip.append_value("198.51.100.7");
        let s = Arc::new(Schema::new(vec![
            Field::new("ts_ms", DataType::Float64, false),
            Field::new("ip", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            s.clone(),
            vec![Arc::new(ts.finish()), Arc::new(ip.finish())],
        )
        .unwrap();
        let min_src = Bytes::from(convert::encode_record_batch(s, &batch, Vec::new()).unwrap());
        let built = build_from_parquet_files(hour, "0123", &[min_src], MAX_ACC_BYTES).unwrap();
        assert_eq!(built.rows, 1);
        assert!(!built.has_ja4 && !built.has_edge && !built.has_status);
    }

    #[test]
    fn marker_has_status_matches_source_coverage_rules() {
        let slot = status_wire_slot().unwrap();
        assert!(marker_has_status(&status_marker(true), slot));
        assert!(!marker_has_status(&status_marker(false), slot));
        assert!(!marker_has_status(":", slot));
        assert!(!marker_has_status("08:bad-name", slot));
        let mut long_custom = String::from("08:");
        long_custom.push_str(&"a".repeat(SOURCE_MARKER_MAX_CUSTOM_LEN + 1));
        assert!(!marker_has_status(&long_custom, slot));
    }
}
