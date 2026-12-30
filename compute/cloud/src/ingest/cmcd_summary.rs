//! Per-window CMCD summary Parquet, written by the ingest worker next to CMCD-bearing request
//! windows at `processed/<table>/cmcd_summary/<window naming>`.
//!
//! Keeps CMCD metrics out of the main summary's 128-column budget and hour-merge path.

use super::arrow::{cell, col};
use super::convert::{self, FastMap};
use super::hist::Hist;
use super::hll::Hll;
use arrow_array::{
    builder::{BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder},
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, StringViewArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::file::metadata::KeyValue;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

pub const CMCD_SUMMARY_VERSION: &str = "2";
const MAX_SAMPLE_WEIGHT: f64 = ((1u64 << 53) - 1) as f64;

fn canonical_sample_prob(raw: Option<f64>) -> (f64, f64) {
    if let Some(p) = raw.filter(|p| p.is_finite() && *p > 0.0 && *p <= 1.0) {
        let w = 1.0 / p;
        if w.is_finite() && w <= MAX_SAMPLE_WEIGHT {
            return (p, w);
        }
    }
    (1.0, 1.0)
}
pub const SERIES_STEP_MS: i64 = super::summary::SERIES_STEP_MS;
pub const SESSION_K: usize = 2000;
pub const CONTENT_K: usize = 500;
pub const COUNTRY_K: usize = 300;
pub const ASN_K: usize = 500;
pub const STATUS_PIVOT_K: usize = 16;
pub const BUNDLE_STATUS_PIVOT_CAP: usize = 64;
pub const S_SESSION_K: usize = 500;
pub const S_CONTENT_K: usize = 100;
pub const S_COUNTRY_K: usize = 50;
pub const S_ASN_K: usize = 50;

fn encode_status_key(status: &str, orig_key: &str) -> String {
    serde_json::to_string(&(status, orig_key)).expect("serializing status key strings")
}

fn decode_status_key(raw: &str) -> Option<(String, String)> {
    serde_json::from_str::<(String, String)>(raw).ok()
}

fn is_status_pivot_kind(kind: &str) -> bool {
    matches!(
        kind,
        "s_bucket"
            | "s_session"
            | "s_content"
            | "s_country"
            | "s_asn"
            | "s_ot"
            | "s_sf"
            | "s_dim_totals"
    )
}

pub fn cmcd_summary_prefix(scope: &str, table: &str) -> String {
    format!("{scope}processed/{table}/cmcd_summary/")
}

pub fn cmcd_summary_key(prefix: &str, start: i64, end: i64, run_id: &str, rows: u64) -> String {
    super::processed_key(prefix, start, end, run_id, rows)
}

fn col_has_cmcd_value(col: &ArrayRef) -> bool {
    if col.null_count() >= col.len() {
        return false;
    }
    match col.data_type() {
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .is_some_and(|a| (0..a.len()).any(|i| a.is_valid(i) && !a.value(i).is_empty())),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .is_some_and(|a| (0..a.len()).any(|i| a.is_valid(i) && !a.value(i).is_empty())),
        DataType::Utf8View => col
            .as_any()
            .downcast_ref::<StringViewArray>()
            .is_some_and(|a| (0..a.len()).any(|i| a.is_valid(i) && !a.value(i).is_empty())),
        _ => true,
    }
}

pub(super) const MARKERS: [&str; 4] = ["cmcd_sid", "cmcd_br", "cmcd_bl", "cmcd_ot"];

/// True when any non-slot-only custom column matches a raw CMCD base-filter marker.
pub(super) fn schema_has_cmcd(custom: &[super::convert::CustomColumn]) -> bool {
    custom
        .iter()
        .any(|col| !col.slot_only && MARKERS.contains(&col.name.as_str()))
}

/// True when any batch carries at least one non-null (and for string columns, non-empty) value in
/// `cmcd_sid`, `cmcd_br`, `cmcd_bl`, or `cmcd_ot` (the raw CMCD base filter).
pub fn batches_have_cmcd(batches: &[&RecordBatch]) -> bool {
    batches.iter().any(|batch| {
        MARKERS
            .iter()
            .any(|name| batch.column_by_name(name).is_some_and(col_has_cmcd_value))
    })
}

pub fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("kind", DataType::Utf8, false),
                Field::new("bucket", DataType::Int64, true),
                Field::new("key", DataType::Utf8, true),
                Field::new("label", DataType::Utf8, true),
                Field::new("truncated", DataType::Boolean, true),
                Field::new("reqs", DataType::Float64, true),
                Field::new("sid_hll", DataType::Binary, true),
                Field::new("rebuffer_events", DataType::Float64, true),
                Field::new("rebuffer_sid_hll", DataType::Binary, true),
                Field::new("has_bs", DataType::Float64, true),
                Field::new("has_su", DataType::Float64, true),
                Field::new("has_ot", DataType::Float64, true),
                Field::new("has_bl", DataType::Float64, true),
                Field::new("has_br", DataType::Float64, true),
                Field::new("has_mtp", DataType::Float64, true),
                Field::new("has_cid", DataType::Float64, true),
                Field::new("br_sum", DataType::Float64, true),
                Field::new("br_n", DataType::Float64, true),
                Field::new("tb_sum", DataType::Float64, true),
                Field::new("tb_n", DataType::Float64, true),
                Field::new("bl_sum", DataType::Float64, true),
                Field::new("bl_n", DataType::Float64, true),
                Field::new("mtp_sum", DataType::Float64, true),
                Field::new("mtp_n", DataType::Float64, true),
                Field::new("v_br_sum", DataType::Float64, true),
                Field::new("v_br_n", DataType::Float64, true),
                Field::new("v_tb_sum", DataType::Float64, true),
                Field::new("v_tb_n", DataType::Float64, true),
                Field::new("v_bl_sum", DataType::Float64, true),
                Field::new("v_bl_n", DataType::Float64, true),
                Field::new("util_sum", DataType::Float64, true),
                Field::new("util_n", DataType::Float64, true),
                Field::new("util_all_sum", DataType::Float64, true),
                Field::new("util_all_n", DataType::Float64, true),
                Field::new("startup_requests", DataType::Float64, true),
                Field::new("su_bl_sum", DataType::Float64, true),
                Field::new("su_bl_n", DataType::Float64, true),
                Field::new("su_ttfb_sum", DataType::Float64, true),
                Field::new("su_ttfb_n", DataType::Float64, true),
                Field::new("v_bl_hist", DataType::Binary, true),
                Field::new("bl_hist", DataType::Binary, true),
                Field::new("v_mtp_hist", DataType::Binary, true),
                Field::new("mtp_hist", DataType::Binary, true),
                Field::new("min_ts", DataType::Int64, true),
                Field::new("max_ts", DataType::Int64, true),
                Field::new("first_ts", DataType::Int64, true),
                Field::new("last_ts", DataType::Int64, true),
            ]))
        })
        .clone()
}

fn get_non_empty_str(col: Option<&StringArray>, i: usize) -> Option<&str> {
    cell(col, i).filter(|s| !s.is_empty())
}

fn source_marker_has_cmcd_sid(marker: &str) -> bool {
    crate::catalog::source_marker_bytes(marker).is_some()
        && marker
            .split_once(':')
            .is_some_and(|(_, custom)| custom.split(',').any(|entry| entry == "cmcd_sid"))
}

enum NumCol<'a> {
    Int(&'a Int64Array),
    Float(&'a Float64Array),
}

impl<'a> NumCol<'a> {
    fn new(batch: &'a RecordBatch, name: &str) -> Option<Self> {
        let any = batch.column_by_name(name)?.as_any();
        if let Some(a) = any.downcast_ref::<Int64Array>() {
            Some(Self::Int(a))
        } else {
            any.downcast_ref::<Float64Array>().map(Self::Float)
        }
    }

    fn get(&self, i: usize) -> Option<f64> {
        match self {
            Self::Int(a) => a.is_valid(i).then(|| a.value(i) as f64),
            Self::Float(a) => a.is_valid(i).then(|| a.value(i)).filter(|v| v.is_finite()),
        }
    }

    fn get_i64(&self, i: usize) -> Option<i64> {
        match self {
            Self::Int(a) => a.is_valid(i).then(|| a.value(i)),
            Self::Float(a) => a
                .is_valid(i)
                .then(|| a.value(i))
                .filter(|v| v.is_finite())
                .map(|v| v.round() as i64),
        }
    }
}

enum BoolCol<'a> {
    Bool(&'a BooleanArray),
    Int(&'a Int64Array),
}

impl<'a> BoolCol<'a> {
    fn new(batch: &'a RecordBatch, name: &str) -> Option<Self> {
        let any = batch.column_by_name(name)?.as_any();
        if let Some(a) = any.downcast_ref::<BooleanArray>() {
            Some(Self::Bool(a))
        } else {
            any.downcast_ref::<Int64Array>().map(Self::Int)
        }
    }

    fn get(&self, i: usize) -> Option<bool> {
        match self {
            Self::Bool(a) => a.is_valid(i).then(|| a.value(i)),
            Self::Int(a) => a.is_valid(i).then(|| a.value(i) != 0),
        }
    }
}

#[derive(Default)]
struct BucketAgg {
    reqs: f64,
    sid_hll: Hll,
    rebuffer_events: f64,
    rebuffer_sid_hll: Hll,
    has_bs: f64,
    has_su: f64,
    has_ot: f64,
    has_bl: f64,
    has_br: f64,
    has_mtp: f64,
    has_cid: f64,
    br_sum: f64,
    br_n: f64,
    tb_sum: f64,
    tb_n: f64,
    bl_sum: f64,
    bl_n: f64,
    mtp_sum: f64,
    mtp_n: f64,
    v_br_sum: f64,
    v_br_n: f64,
    v_tb_sum: f64,
    v_tb_n: f64,
    v_bl_sum: f64,
    v_bl_n: f64,
    util_sum: f64,
    util_n: f64,
    util_all_sum: f64,
    util_all_n: f64,
    startup_requests: f64,
    su_bl_sum: f64,
    su_bl_n: f64,
    su_ttfb_sum: f64,
    su_ttfb_n: f64,
    v_bl_hist: Hist,
    bl_hist: Hist,
    v_mtp_hist: Hist,
    mtp_hist: Hist,
    min_ts: Option<i64>,
    max_ts: Option<i64>,
}

struct SessionAgg {
    first_ts: i64,
    last_ts: i64,
    reqs: f64,
}

#[derive(Default)]
struct ContentAgg {
    reqs: f64,
    sid_hll: Hll,
    rebuffer_sid_hll: Hll,
    has_bs: f64,
    v_br_sum: f64,
    v_br_n: f64,
    br_sum: f64,
    br_n: f64,
    v_bl_sum: f64,
    v_bl_n: f64,
    bl_sum: f64,
    bl_n: f64,
}

#[derive(Default)]
struct CountryAgg {
    reqs: f64,
    sid_hll: Hll,
    rebuffer_events: f64,
    rebuffer_sid_hll: Hll,
    has_bs: f64,
    v_mtp_hist: Hist,
    mtp_hist: Hist,
}

#[derive(Default)]
struct AsnAgg {
    reqs: f64,
    label: Option<String>,
    sid_hll: Hll,
    rebuffer_events: f64,
    rebuffer_sid_hll: Hll,
    has_bs: f64,
    v_br_sum: f64,
    v_br_n: f64,
    br_sum: f64,
    br_n: f64,
    v_bl_sum: f64,
    v_bl_n: f64,
    bl_sum: f64,
    bl_n: f64,
    mtp_sum: f64,
    mtp_n: f64,
}

fn hll_opt(hll: &Hll) -> Option<Vec<u8>> {
    match hll {
        Hll::Sparse(_, entries) if entries.is_empty() => None,
        _ => Some(hll.to_bytes()),
    }
}

fn hist_opt(hist: &Hist) -> Option<Vec<u8>> {
    hist.to_bytes()
}

fn scaled_hist_val(v: f64) -> i64 {
    (v * 1000.0).round() as i64
}

fn top_keys<K: Ord + Clone>(
    items: impl Iterator<Item = (K, f64)>,
    limit: usize,
) -> (Vec<K>, usize, bool) {
    let mut ranked: Vec<(f64, K)> = items.map(|(k, reqs)| (reqs, k)).collect();
    let total = ranked.len();
    let truncated = total > limit;
    let cmp = |(ra, ka): &(f64, K), (rb, kb): &(f64, K)| rb.total_cmp(ra).then_with(|| ka.cmp(kb));
    if truncated {
        ranked.select_nth_unstable_by(limit, cmp);
        ranked.truncate(limit);
    }
    ranked.sort_unstable_by(cmp);
    (
        ranked.into_iter().map(|(_, k)| k).collect(),
        total,
        truncated,
    )
}

#[derive(Default)]
struct RowOut {
    kind: String,
    bucket: Option<i64>,
    key: Option<String>,
    label: Option<String>,
    truncated: Option<bool>,
    reqs: Option<f64>,
    sid_hll: Option<Vec<u8>>,
    rebuffer_events: Option<f64>,
    rebuffer_sid_hll: Option<Vec<u8>>,
    has_bs: Option<f64>,
    has_su: Option<f64>,
    has_ot: Option<f64>,
    has_bl: Option<f64>,
    has_br: Option<f64>,
    has_mtp: Option<f64>,
    has_cid: Option<f64>,
    br_sum: Option<f64>,
    br_n: Option<f64>,
    tb_sum: Option<f64>,
    tb_n: Option<f64>,
    bl_sum: Option<f64>,
    bl_n: Option<f64>,
    mtp_sum: Option<f64>,
    mtp_n: Option<f64>,
    v_br_sum: Option<f64>,
    v_br_n: Option<f64>,
    v_tb_sum: Option<f64>,
    v_tb_n: Option<f64>,
    v_bl_sum: Option<f64>,
    v_bl_n: Option<f64>,
    util_sum: Option<f64>,
    util_n: Option<f64>,
    util_all_sum: Option<f64>,
    util_all_n: Option<f64>,
    startup_requests: Option<f64>,
    su_bl_sum: Option<f64>,
    su_bl_n: Option<f64>,
    su_ttfb_sum: Option<f64>,
    su_ttfb_n: Option<f64>,
    v_bl_hist: Option<Vec<u8>>,
    bl_hist: Option<Vec<u8>>,
    v_mtp_hist: Option<Vec<u8>>,
    mtp_hist: Option<Vec<u8>>,
    min_ts: Option<i64>,
    max_ts: Option<i64>,
    first_ts: Option<i64>,
    last_ts: Option<i64>,
}

#[derive(Default)]
struct PivotAgg {
    reqs: f64,
    br_reqs: f64,
    st_reqs: f64,
    buckets: BTreeMap<i64, BucketAgg>,
    sessions: FastMap<String, SessionAgg>,
    contents: FastMap<String, ContentAgg>,
    countries: FastMap<String, CountryAgg>,
    asns: FastMap<i64, AsnAgg>,
    ots: BTreeMap<String, f64>,
    sfs: BTreeMap<String, (f64, Hll)>,
}

struct RowInput<'a> {
    ts_ms: i64,
    bucket5: i64,
    weight: f64,
    sid_non_empty: Option<&'a str>,
    sid_hash: Option<u64>,
    cid: Option<&'a str>,
    br: Option<f64>,
    tb: Option<f64>,
    bl: Option<f64>,
    bs: Option<bool>,
    mtp: Option<f64>,
    ot_non_empty: Option<&'a str>,
    sf: Option<&'a str>,
    has_st: bool,
    su: Option<bool>,
    country: Option<&'a str>,
    asn: Option<i64>,
    as_name: Option<&'a str>,
    ttfb_ms: Option<f64>,
}

impl PivotAgg {
    fn record(&mut self, r: &RowInput<'_>) {
        let is_video = r.ot_non_empty == Some("v");
        let is_rebuf = r.bs == Some(true);
        let is_su = r.su == Some(true);
        let w = r.weight;

        self.reqs += w;
        if r.br.is_some() {
            self.br_reqs += w;
        }
        if r.has_st {
            self.st_reqs += w;
        }

        let b = self.buckets.entry(r.bucket5).or_default();
        b.reqs += w;
        b.min_ts = Some(b.min_ts.map_or(r.ts_ms, |m| m.min(r.ts_ms)));
        b.max_ts = Some(b.max_ts.map_or(r.ts_ms, |m| m.max(r.ts_ms)));
        if let Some(h) = r.sid_hash {
            b.sid_hll.add_hash(h);
            if is_rebuf {
                b.rebuffer_sid_hll.add_hash(h);
            }
        }
        if is_rebuf {
            b.rebuffer_events += w;
        }
        if r.bs.is_some() {
            b.has_bs += w;
        }
        if r.su.is_some() {
            b.has_su += w;
        }
        if r.ot_non_empty.is_some() {
            b.has_ot += w;
        }
        if r.bl.is_some() {
            b.has_bl += w;
        }
        if r.br.is_some() {
            b.has_br += w;
        }
        if r.mtp.is_some() {
            b.has_mtp += w;
        }
        if r.cid.is_some() {
            b.has_cid += w;
        }
        if let Some(v) = r.br {
            b.br_sum += v * w;
            b.br_n += w;
            if is_video {
                b.v_br_sum += v * w;
                b.v_br_n += w;
            }
        }
        if let Some(v) = r.tb {
            b.tb_sum += v * w;
            b.tb_n += w;
            if is_video {
                b.v_tb_sum += v * w;
                b.v_tb_n += w;
            }
        }
        if let Some(v) = r.bl {
            b.bl_sum += v * w;
            b.bl_n += w;
            let hv = scaled_hist_val(v);
            b.bl_hist.add_weight(hv, w);
            if is_video {
                b.v_bl_sum += v * w;
                b.v_bl_n += w;
                b.v_bl_hist.add_weight(hv, w);
            }
        }
        if let Some(v) = r.mtp {
            b.mtp_sum += v * w;
            b.mtp_n += w;
            let hv = scaled_hist_val(v);
            b.mtp_hist.add_weight(hv, w);
            if is_video {
                b.v_mtp_hist.add_weight(hv, w);
            }
        }
        if let (Some(br_v), Some(tb_v)) = (r.br, r.tb) {
            if tb_v > 0.0 {
                let ratio = br_v / tb_v;
                b.util_all_sum += ratio * w;
                b.util_all_n += w;
                if is_video {
                    b.util_sum += ratio * w;
                    b.util_n += w;
                }
            }
        }
        if is_su {
            b.startup_requests += w;
            if let Some(v) = r.bl {
                b.su_bl_sum += v * w;
                b.su_bl_n += w;
            }
            if let Some(v) = r.ttfb_ms {
                b.su_ttfb_sum += v * w;
                b.su_ttfb_n += w;
            }
        }

        if let Some(s) = r.sid_non_empty {
            self.sessions
                .entry(s.to_owned())
                .and_modify(|agg| {
                    agg.first_ts = agg.first_ts.min(r.ts_ms);
                    agg.last_ts = agg.last_ts.max(r.ts_ms);
                    agg.reqs += w;
                })
                .or_insert(SessionAgg {
                    first_ts: r.ts_ms,
                    last_ts: r.ts_ms,
                    reqs: w,
                });
        }

        if let Some(c) = r.cid {
            let agg = self.contents.entry(c.to_owned()).or_default();
            agg.reqs += w;
            if let Some(h) = r.sid_hash {
                agg.sid_hll.add_hash(h);
                if is_rebuf {
                    agg.rebuffer_sid_hll.add_hash(h);
                }
            }
            if r.bs.is_some() {
                agg.has_bs += w;
            }
            if let Some(v) = r.br {
                agg.br_sum += v * w;
                agg.br_n += w;
                if is_video {
                    agg.v_br_sum += v * w;
                    agg.v_br_n += w;
                }
            }
            if let Some(v) = r.bl {
                agg.bl_sum += v * w;
                agg.bl_n += w;
                if is_video {
                    agg.v_bl_sum += v * w;
                    agg.v_bl_n += w;
                }
            }
        }

        if let Some(country) = r.country {
            let agg = self.countries.entry(country.to_owned()).or_default();
            agg.reqs += w;
            if let Some(h) = r.sid_hash {
                agg.sid_hll.add_hash(h);
                if is_rebuf {
                    agg.rebuffer_sid_hll.add_hash(h);
                }
            }
            if is_rebuf {
                agg.rebuffer_events += w;
            }
            if r.bs.is_some() {
                agg.has_bs += w;
            }
            if let Some(v) = r.mtp {
                let hv = scaled_hist_val(v);
                agg.mtp_hist.add_weight(hv, w);
                if is_video {
                    agg.v_mtp_hist.add_weight(hv, w);
                }
            }
        }

        if let Some(asn) = r.asn {
            let agg = self.asns.entry(asn).or_default();
            agg.reqs += w;
            if let Some(name) = r.as_name {
                match &agg.label {
                    Some(cur) if cur.as_str() <= name => {}
                    _ => agg.label = Some(name.to_owned()),
                }
            }
            if let Some(h) = r.sid_hash {
                agg.sid_hll.add_hash(h);
                if is_rebuf {
                    agg.rebuffer_sid_hll.add_hash(h);
                }
            }
            if is_rebuf {
                agg.rebuffer_events += w;
            }
            if r.bs.is_some() {
                agg.has_bs += w;
            }
            if let Some(v) = r.br {
                agg.br_sum += v * w;
                agg.br_n += w;
                if is_video {
                    agg.v_br_sum += v * w;
                    agg.v_br_n += w;
                }
            }
            if let Some(v) = r.bl {
                agg.bl_sum += v * w;
                agg.bl_n += w;
                if is_video {
                    agg.v_bl_sum += v * w;
                    agg.v_bl_n += w;
                }
            }
            if let Some(v) = r.mtp {
                agg.mtp_sum += v * w;
                agg.mtp_n += w;
            }
        }

        if let Some(o) = r.ot_non_empty {
            *self.ots.entry(o.to_owned()).or_default() += w;
        }
        if let Some(s) = r.sf {
            let entry = self.sfs.entry(s.to_owned()).or_default();
            entry.0 += w;
            if let Some(h) = r.sid_hash {
                entry.1.add_hash(h);
            }
        }
    }
}

#[derive(Default)]
struct DimTotalsAcc {
    session: (i64, bool),
    content: (i64, bool),
    country: (i64, bool),
    asn: (i64, bool),
}

fn emit_pivot_rows(
    agg: PivotAgg,
    status: Option<&str>,
    session_k: usize,
    content_k: usize,
    country_k: usize,
    asn_k: usize,
    rows: &mut Vec<RowOut>,
) -> DimTotalsAcc {
    let kind_name = |base: &str| match status {
        Some(_) => format!("s_{base}"),
        None => base.to_owned(),
    };
    let key_val = |orig: &str| match status {
        Some(st) => encode_status_key(st, orig),
        None => orig.to_owned(),
    };
    let bucket_key = status.map(|st| encode_status_key(st, ""));

    for (bucket, b) in agg.buckets {
        rows.push(RowOut {
            kind: kind_name("bucket"),
            bucket: Some(bucket),
            key: bucket_key.clone(),
            reqs: Some(b.reqs),
            sid_hll: hll_opt(&b.sid_hll),
            rebuffer_events: Some(b.rebuffer_events),
            rebuffer_sid_hll: hll_opt(&b.rebuffer_sid_hll),
            has_bs: Some(b.has_bs),
            has_su: Some(b.has_su),
            has_ot: Some(b.has_ot),
            has_bl: Some(b.has_bl),
            has_br: Some(b.has_br),
            has_mtp: Some(b.has_mtp),
            has_cid: Some(b.has_cid),
            br_sum: Some(b.br_sum),
            br_n: Some(b.br_n),
            tb_sum: Some(b.tb_sum),
            tb_n: Some(b.tb_n),
            bl_sum: Some(b.bl_sum),
            bl_n: Some(b.bl_n),
            mtp_sum: Some(b.mtp_sum),
            mtp_n: Some(b.mtp_n),
            v_br_sum: Some(b.v_br_sum),
            v_br_n: Some(b.v_br_n),
            v_tb_sum: Some(b.v_tb_sum),
            v_tb_n: Some(b.v_tb_n),
            v_bl_sum: Some(b.v_bl_sum),
            v_bl_n: Some(b.v_bl_n),
            util_sum: Some(b.util_sum),
            util_n: Some(b.util_n),
            util_all_sum: Some(b.util_all_sum),
            util_all_n: Some(b.util_all_n),
            startup_requests: Some(b.startup_requests),
            su_bl_sum: Some(b.su_bl_sum),
            su_bl_n: Some(b.su_bl_n),
            su_ttfb_sum: Some(b.su_ttfb_sum),
            su_ttfb_n: Some(b.su_ttfb_n),
            v_bl_hist: hist_opt(&b.v_bl_hist),
            bl_hist: hist_opt(&b.bl_hist),
            v_mtp_hist: hist_opt(&b.v_mtp_hist),
            mtp_hist: hist_opt(&b.mtp_hist),
            min_ts: b.min_ts,
            max_ts: b.max_ts,
            ..Default::default()
        });
    }

    let (kept_sessions, total_sessions, trunc_sessions) = top_keys(
        agg.sessions.iter().map(|(k, v)| (k.clone(), v.reqs)),
        session_k,
    );
    if status.is_none() {
        rows.push(RowOut {
            kind: "totals".into(),
            key: Some("session".into()),
            truncated: Some(trunc_sessions),
            reqs: Some(total_sessions as f64),
            ..Default::default()
        });
    }
    for k in kept_sessions {
        let s = &agg.sessions[&k];
        rows.push(RowOut {
            kind: kind_name("session"),
            key: Some(key_val(&k)),
            reqs: Some(s.reqs),
            first_ts: Some(s.first_ts),
            last_ts: Some(s.last_ts),
            ..Default::default()
        });
    }

    let (kept_contents, total_contents, trunc_contents) = top_keys(
        agg.contents.iter().map(|(k, v)| (k.clone(), v.reqs)),
        content_k,
    );
    if status.is_none() {
        rows.push(RowOut {
            kind: "totals".into(),
            key: Some("content".into()),
            truncated: Some(trunc_contents),
            reqs: Some(total_contents as f64),
            ..Default::default()
        });
    }
    for k in kept_contents {
        let c = &agg.contents[&k];
        rows.push(RowOut {
            kind: kind_name("content"),
            key: Some(key_val(&k)),
            reqs: Some(c.reqs),
            sid_hll: hll_opt(&c.sid_hll),
            rebuffer_sid_hll: hll_opt(&c.rebuffer_sid_hll),
            has_bs: Some(c.has_bs),
            v_br_sum: Some(c.v_br_sum),
            v_br_n: Some(c.v_br_n),
            br_sum: Some(c.br_sum),
            br_n: Some(c.br_n),
            v_bl_sum: Some(c.v_bl_sum),
            v_bl_n: Some(c.v_bl_n),
            bl_sum: Some(c.bl_sum),
            bl_n: Some(c.bl_n),
            ..Default::default()
        });
    }

    let (kept_countries, total_countries, trunc_countries) = top_keys(
        agg.countries.iter().map(|(k, v)| (k.clone(), v.reqs)),
        country_k,
    );
    if status.is_none() {
        rows.push(RowOut {
            kind: "totals".into(),
            key: Some("country".into()),
            truncated: Some(trunc_countries),
            reqs: Some(total_countries as f64),
            ..Default::default()
        });
    }
    for k in kept_countries {
        let c = &agg.countries[&k];
        rows.push(RowOut {
            kind: kind_name("country"),
            key: Some(key_val(&k)),
            reqs: Some(c.reqs),
            sid_hll: hll_opt(&c.sid_hll),
            rebuffer_events: Some(c.rebuffer_events),
            rebuffer_sid_hll: hll_opt(&c.rebuffer_sid_hll),
            has_bs: Some(c.has_bs),
            v_mtp_hist: hist_opt(&c.v_mtp_hist),
            mtp_hist: hist_opt(&c.mtp_hist),
            ..Default::default()
        });
    }

    let (kept_asns, total_asns, trunc_asns) =
        top_keys(agg.asns.iter().map(|(k, v)| (*k, v.reqs)), asn_k);
    if status.is_none() {
        rows.push(RowOut {
            kind: "totals".into(),
            key: Some("asn".into()),
            truncated: Some(trunc_asns),
            reqs: Some(total_asns as f64),
            ..Default::default()
        });
    }
    for k in kept_asns {
        let a = &agg.asns[&k];
        let k_str = k.to_string();
        rows.push(RowOut {
            kind: kind_name("asn"),
            key: Some(key_val(&k_str)),
            label: a.label.clone(),
            reqs: Some(a.reqs),
            sid_hll: hll_opt(&a.sid_hll),
            rebuffer_events: Some(a.rebuffer_events),
            rebuffer_sid_hll: hll_opt(&a.rebuffer_sid_hll),
            has_bs: Some(a.has_bs),
            v_br_sum: Some(a.v_br_sum),
            v_br_n: Some(a.v_br_n),
            br_sum: Some(a.br_sum),
            br_n: Some(a.br_n),
            v_bl_sum: Some(a.v_bl_sum),
            v_bl_n: Some(a.v_bl_n),
            bl_sum: Some(a.bl_sum),
            bl_n: Some(a.bl_n),
            mtp_sum: Some(a.mtp_sum),
            mtp_n: Some(a.mtp_n),
            ..Default::default()
        });
    }

    for (k, reqs) in agg.ots {
        rows.push(RowOut {
            kind: kind_name("ot"),
            key: Some(key_val(&k)),
            reqs: Some(reqs),
            ..Default::default()
        });
    }

    for (k, (reqs, hll)) in agg.sfs {
        rows.push(RowOut {
            kind: kind_name("sf"),
            key: Some(key_val(&k)),
            reqs: Some(reqs),
            sid_hll: hll_opt(&hll),
            ..Default::default()
        });
    }

    if let Some(st) = status {
        rows.push(RowOut {
            kind: "s_dim_totals".into(),
            key: Some(encode_status_key(st, "bitrate_ladder")),
            truncated: Some(false),
            reqs: Some(agg.br_reqs),
            ..Default::default()
        });
        rows.push(RowOut {
            kind: "s_dim_totals".into(),
            key: Some(encode_status_key(st, "stream_type_dist")),
            truncated: Some(false),
            reqs: Some(agg.st_reqs),
            ..Default::default()
        });
    }

    DimTotalsAcc {
        session: (total_sessions as i64, trunc_sessions),
        content: (total_contents as i64, trunc_contents),
        country: (total_countries as i64, trunc_countries),
        asn: (total_asns as i64, trunc_asns),
    }
}

pub fn write_cmcd_summary(
    batches: &[&RecordBatch],
    _window_start_s: i64,
) -> Result<Vec<u8>, String> {
    let mut unfiltered = PivotAgg::default();
    let mut status_aggs: FastMap<i64, PivotAgg> = FastMap::default();
    let mut saw_cmcd_row = false;
    let mut all_sid_captured = true;
    let mut all_status_captured = true;
    let mut sid_reqs: f64 = 0.0;
    let mut min_sample_prob: f64 = 1.0;

    for batch in batches {
        let ts_ms_col = NumCol::new(batch, "ts_ms");
        let ts_col: Option<&TimestampMillisecondArray> = batch
            .column_by_name("timestamp")
            .and_then(|c| c.as_any().downcast_ref());

        let source_col = col::<StringArray>(batch, "_fla_source_fields_v1");
        let sample_prob_col = col::<Float64Array>(batch, "sample_prob");
        let status_col = NumCol::new(batch, "status");
        let sid_col = col::<StringArray>(batch, "cmcd_sid");
        let cid_col = col::<StringArray>(batch, "cmcd_cid");
        let br_col = NumCol::new(batch, "cmcd_br");
        let tb_col = NumCol::new(batch, "cmcd_tb");
        let bl_col = NumCol::new(batch, "cmcd_bl");
        let bs_col = BoolCol::new(batch, "cmcd_bs");
        let mtp_col = NumCol::new(batch, "cmcd_mtp");
        let ot_col = col::<StringArray>(batch, "cmcd_ot");
        let sf_col = col::<StringArray>(batch, "cmcd_sf");
        let st_col = col::<StringArray>(batch, "cmcd_st");
        let su_col = BoolCol::new(batch, "cmcd_su");

        let geo_country_col = col::<StringArray>(batch, "geo_country");
        let country_col = col::<StringArray>(batch, "country");
        let client_asn_col = NumCol::new(batch, "client_asn");
        let asn_col = NumCol::new(batch, "asn");
        let as_name_col = col::<StringArray>(batch, "as_name");

        let ttfb_ms_col = NumCol::new(batch, "ttfb_ms");
        let ttfb_col = NumCol::new(batch, "ttfb");
        let time_elapsed_usec_col = NumCol::new(batch, "time_elapsed_usec");
        let elapsed_col = NumCol::new(batch, "elapsed");

        for i in 0..batch.num_rows() {
            let sid = get_non_empty_str(sid_col, i);
            let br = br_col.as_ref().and_then(|c| c.get(i));
            let bl = bl_col.as_ref().and_then(|c| c.get(i));
            let ot = get_non_empty_str(ot_col, i);
            if sid.is_none() && br.is_none() && bl.is_none() && ot.is_none() {
                continue;
            }
            let Some(ts_ms) = ts_ms_col
                .as_ref()
                .and_then(|c| c.get_i64(i))
                .or_else(|| ts_col.and_then(|c| c.is_valid(i).then(|| c.value(i))))
            else {
                continue;
            };
            saw_cmcd_row = true;
            let (prob, weight) = canonical_sample_prob(cell(sample_prob_col, i));
            if prob < 1.0 {
                min_sample_prob = min_sample_prob.min(prob);
            }
            let marker = cell(source_col, i);
            all_sid_captured &= sid.is_some() || marker.is_some_and(source_marker_has_cmcd_sid);
            all_status_captured &= status_col.is_some();
            if sid.is_some() {
                sid_reqs += weight;
            }
            let su = su_col.as_ref().and_then(|c| c.get(i));
            let ttfb_ms = (su == Some(true))
                .then(|| {
                    ttfb_ms_col
                        .as_ref()
                        .and_then(|c| c.get(i))
                        .or_else(|| ttfb_col.as_ref().and_then(|c| c.get(i)).map(|v| v * 1000.0))
                        .or_else(|| {
                            time_elapsed_usec_col
                                .as_ref()
                                .and_then(|c| c.get(i))
                                .map(|v| v / 1000.0)
                        })
                        .or_else(|| {
                            elapsed_col
                                .as_ref()
                                .and_then(|c| c.get(i))
                                .map(|v| v / 1000.0)
                        })
                })
                .flatten();
            let input = RowInput {
                ts_ms,
                bucket5: ts_ms - ts_ms.rem_euclid(SERIES_STEP_MS),
                weight,
                sid_non_empty: sid,
                sid_hash: sid.map(super::hll::hash),
                cid: get_non_empty_str(cid_col, i),
                br,
                tb: tb_col.as_ref().and_then(|c| c.get(i)),
                bl,
                bs: bs_col.as_ref().and_then(|c| c.get(i)),
                mtp: mtp_col.as_ref().and_then(|c| c.get(i)),
                ot_non_empty: ot,
                sf: get_non_empty_str(sf_col, i),
                has_st: get_non_empty_str(st_col, i).is_some(),
                su,
                country: get_non_empty_str(geo_country_col, i)
                    .or_else(|| get_non_empty_str(country_col, i)),
                asn: client_asn_col
                    .as_ref()
                    .and_then(|c| c.get_i64(i))
                    .or_else(|| asn_col.as_ref().and_then(|c| c.get_i64(i))),
                as_name: get_non_empty_str(as_name_col, i),
                ttfb_ms,
            };
            unfiltered.record(&input);
            if all_status_captured {
                if let Some(status) = status_col.as_ref().and_then(|c| c.get_i64(i)) {
                    status_aggs.entry(status).or_default().record(&input);
                }
            }
        }
    }

    let br_reqs = unfiltered.br_reqs;
    let st_reqs = unfiltered.st_reqs;
    let mut rows: Vec<RowOut> = Vec::new();
    emit_pivot_rows(
        unfiltered, None, SESSION_K, CONTENT_K, COUNTRY_K, ASN_K, &mut rows,
    );

    if saw_cmcd_row {
        if all_sid_captured {
            rows.push(RowOut {
                kind: "dim_totals".into(),
                key: Some("cmcd_sid".into()),
                truncated: Some(false),
                reqs: Some(sid_reqs),
                ..Default::default()
            });
        }
        rows.push(RowOut {
            kind: "dim_totals".into(),
            key: Some("bitrate_ladder".into()),
            truncated: Some(false),
            reqs: Some(br_reqs),
            ..Default::default()
        });
        rows.push(RowOut {
            kind: "dim_totals".into(),
            key: Some("stream_type_dist".into()),
            truncated: Some(false),
            reqs: Some(st_reqs),
            ..Default::default()
        });

        if all_status_captured {
            let (kept_statuses, total_statuses, trunc_statuses) = top_keys(
                status_aggs.iter().map(|(s, a)| (*s, a.reqs)),
                STATUS_PIVOT_K,
            );
            rows.push(RowOut {
                kind: "totals".into(),
                key: Some("status_pivot".into()),
                truncated: Some(trunc_statuses),
                reqs: Some(total_statuses as f64),
                ..Default::default()
            });
            rows.push(RowOut {
                kind: "dim_totals".into(),
                key: Some("status_pivot".into()),
                truncated: Some(false),
                reqs: Some(total_statuses as f64),
                ..Default::default()
            });
            let mut s_totals = DimTotalsAcc::default();
            for st in kept_statuses {
                if let Some(agg) = status_aggs.remove(&st) {
                    let st_str = st.to_string();
                    let d = emit_pivot_rows(
                        agg,
                        Some(&st_str),
                        S_SESSION_K,
                        S_CONTENT_K,
                        S_COUNTRY_K,
                        S_ASN_K,
                        &mut rows,
                    );
                    s_totals.session.0 += d.session.0;
                    s_totals.session.1 |= d.session.1;
                    s_totals.content.0 += d.content.0;
                    s_totals.content.1 |= d.content.1;
                    s_totals.country.0 += d.country.0;
                    s_totals.country.1 |= d.country.1;
                    s_totals.asn.0 += d.asn.0;
                    s_totals.asn.1 |= d.asn.1;
                }
            }
            for (name, (reqs, trunc)) in [
                ("s_session", s_totals.session),
                ("s_content", s_totals.content),
                ("s_country", s_totals.country),
                ("s_asn", s_totals.asn),
            ] {
                rows.push(RowOut {
                    kind: "totals".into(),
                    key: Some(name.into()),
                    truncated: Some(trunc),
                    reqs: Some(reqs as f64),
                    ..Default::default()
                });
            }
        }
    }

    let batch = build_batch(&rows)?;
    let mut metadata = vec![KeyValue::new(
        "flp_cmcd_summary".to_string(),
        CMCD_SUMMARY_VERSION.to_string(),
    )];
    if min_sample_prob < 1.0 {
        metadata.push(KeyValue::new(
            "flp_cmcd_summary_min_sample_prob".to_string(),
            min_sample_prob.to_string(),
        ));
    }
    convert::encode_record_batch(schema(), &batch, metadata)
}

fn build_batch(rows: &[RowOut]) -> Result<RecordBatch, String> {
    let n = rows.len();
    let mut kind = StringBuilder::with_capacity(n, n * 8);
    let mut bucket = Int64Builder::with_capacity(n);
    let mut key = StringBuilder::with_capacity(n, n * 16);
    let mut label = StringBuilder::with_capacity(n, n * 16);
    let mut truncated = BooleanBuilder::with_capacity(n);
    let mut reqs = Float64Builder::with_capacity(n);
    let mut sid_hll = BinaryBuilder::with_capacity(n, n * 32);
    let mut rebuffer_events = Float64Builder::with_capacity(n);
    let mut rebuffer_sid_hll = BinaryBuilder::with_capacity(n, n * 32);
    let mut has_bs = Float64Builder::with_capacity(n);
    let mut has_su = Float64Builder::with_capacity(n);
    let mut has_ot = Float64Builder::with_capacity(n);
    let mut has_bl = Float64Builder::with_capacity(n);
    let mut has_br = Float64Builder::with_capacity(n);
    let mut has_mtp = Float64Builder::with_capacity(n);
    let mut has_cid = Float64Builder::with_capacity(n);
    let mut br_sum = Float64Builder::with_capacity(n);
    let mut br_n = Float64Builder::with_capacity(n);
    let mut tb_sum = Float64Builder::with_capacity(n);
    let mut tb_n = Float64Builder::with_capacity(n);
    let mut bl_sum = Float64Builder::with_capacity(n);
    let mut bl_n = Float64Builder::with_capacity(n);
    let mut mtp_sum = Float64Builder::with_capacity(n);
    let mut mtp_n = Float64Builder::with_capacity(n);
    let mut v_br_sum = Float64Builder::with_capacity(n);
    let mut v_br_n = Float64Builder::with_capacity(n);
    let mut v_tb_sum = Float64Builder::with_capacity(n);
    let mut v_tb_n = Float64Builder::with_capacity(n);
    let mut v_bl_sum = Float64Builder::with_capacity(n);
    let mut v_bl_n = Float64Builder::with_capacity(n);
    let mut util_sum = Float64Builder::with_capacity(n);
    let mut util_n = Float64Builder::with_capacity(n);
    let mut util_all_sum = Float64Builder::with_capacity(n);
    let mut util_all_n = Float64Builder::with_capacity(n);
    let mut startup_requests = Float64Builder::with_capacity(n);
    let mut su_bl_sum = Float64Builder::with_capacity(n);
    let mut su_bl_n = Float64Builder::with_capacity(n);
    let mut su_ttfb_sum = Float64Builder::with_capacity(n);
    let mut su_ttfb_n = Float64Builder::with_capacity(n);
    let mut v_bl_hist = BinaryBuilder::with_capacity(n, n * 32);
    let mut bl_hist = BinaryBuilder::with_capacity(n, n * 32);
    let mut v_mtp_hist = BinaryBuilder::with_capacity(n, n * 32);
    let mut mtp_hist = BinaryBuilder::with_capacity(n, n * 32);
    let mut min_ts = Int64Builder::with_capacity(n);
    let mut max_ts = Int64Builder::with_capacity(n);
    let mut first_ts = Int64Builder::with_capacity(n);
    let mut last_ts = Int64Builder::with_capacity(n);

    for r in rows {
        kind.append_value(&r.kind);
        bucket.append_option(r.bucket);
        key.append_option(r.key.as_deref());
        label.append_option(r.label.as_deref());
        truncated.append_option(r.truncated);
        reqs.append_option(r.reqs);
        sid_hll.append_option(r.sid_hll.as_deref());
        rebuffer_events.append_option(r.rebuffer_events);
        rebuffer_sid_hll.append_option(r.rebuffer_sid_hll.as_deref());
        has_bs.append_option(r.has_bs);
        has_su.append_option(r.has_su);
        has_ot.append_option(r.has_ot);
        has_bl.append_option(r.has_bl);
        has_br.append_option(r.has_br);
        has_mtp.append_option(r.has_mtp);
        has_cid.append_option(r.has_cid);
        br_sum.append_option(r.br_sum);
        br_n.append_option(r.br_n);
        tb_sum.append_option(r.tb_sum);
        tb_n.append_option(r.tb_n);
        bl_sum.append_option(r.bl_sum);
        bl_n.append_option(r.bl_n);
        mtp_sum.append_option(r.mtp_sum);
        mtp_n.append_option(r.mtp_n);
        v_br_sum.append_option(r.v_br_sum);
        v_br_n.append_option(r.v_br_n);
        v_tb_sum.append_option(r.v_tb_sum);
        v_tb_n.append_option(r.v_tb_n);
        v_bl_sum.append_option(r.v_bl_sum);
        v_bl_n.append_option(r.v_bl_n);
        util_sum.append_option(r.util_sum);
        util_n.append_option(r.util_n);
        util_all_sum.append_option(r.util_all_sum);
        util_all_n.append_option(r.util_all_n);
        startup_requests.append_option(r.startup_requests);
        su_bl_sum.append_option(r.su_bl_sum);
        su_bl_n.append_option(r.su_bl_n);
        su_ttfb_sum.append_option(r.su_ttfb_sum);
        su_ttfb_n.append_option(r.su_ttfb_n);
        v_bl_hist.append_option(r.v_bl_hist.as_deref());
        bl_hist.append_option(r.bl_hist.as_deref());
        v_mtp_hist.append_option(r.v_mtp_hist.as_deref());
        mtp_hist.append_option(r.mtp_hist.as_deref());
        min_ts.append_option(r.min_ts);
        max_ts.append_option(r.max_ts);
        first_ts.append_option(r.first_ts);
        last_ts.append_option(r.last_ts);
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(kind.finish()),
        Arc::new(bucket.finish()),
        Arc::new(key.finish()),
        Arc::new(label.finish()),
        Arc::new(truncated.finish()),
        Arc::new(reqs.finish()),
        Arc::new(sid_hll.finish()),
        Arc::new(rebuffer_events.finish()),
        Arc::new(rebuffer_sid_hll.finish()),
        Arc::new(has_bs.finish()),
        Arc::new(has_su.finish()),
        Arc::new(has_ot.finish()),
        Arc::new(has_bl.finish()),
        Arc::new(has_br.finish()),
        Arc::new(has_mtp.finish()),
        Arc::new(has_cid.finish()),
        Arc::new(br_sum.finish()),
        Arc::new(br_n.finish()),
        Arc::new(tb_sum.finish()),
        Arc::new(tb_n.finish()),
        Arc::new(bl_sum.finish()),
        Arc::new(bl_n.finish()),
        Arc::new(mtp_sum.finish()),
        Arc::new(mtp_n.finish()),
        Arc::new(v_br_sum.finish()),
        Arc::new(v_br_n.finish()),
        Arc::new(v_tb_sum.finish()),
        Arc::new(v_tb_n.finish()),
        Arc::new(v_bl_sum.finish()),
        Arc::new(v_bl_n.finish()),
        Arc::new(util_sum.finish()),
        Arc::new(util_n.finish()),
        Arc::new(util_all_sum.finish()),
        Arc::new(util_all_n.finish()),
        Arc::new(startup_requests.finish()),
        Arc::new(su_bl_sum.finish()),
        Arc::new(su_bl_n.finish()),
        Arc::new(su_ttfb_sum.finish()),
        Arc::new(su_ttfb_n.finish()),
        Arc::new(v_bl_hist.finish()),
        Arc::new(bl_hist.finish()),
        Arc::new(v_mtp_hist.finish()),
        Arc::new(mtp_hist.finish()),
        Arc::new(min_ts.finish()),
        Arc::new(max_ts.finish()),
        Arc::new(first_ts.finish()),
        Arc::new(last_ts.finish()),
    ];
    RecordBatch::try_new(schema(), columns).map_err(|e| format!("cmcd_summary batch: {e}"))
}

/// Summed weighted count columns of a merged row, after `reqs` (Int64 in v1, Float64 in v2).
const COUNT_SUMS: [&str; 20] = [
    "rebuffer_events",
    "has_bs",
    "has_su",
    "has_ot",
    "has_bl",
    "has_br",
    "has_mtp",
    "has_cid",
    "br_n",
    "tb_n",
    "bl_n",
    "mtp_n",
    "v_br_n",
    "v_tb_n",
    "v_bl_n",
    "util_n",
    "util_all_n",
    "startup_requests",
    "su_bl_n",
    "su_ttfb_n",
];
const FLOAT_SUMS: [&str; 11] = [
    "br_sum",
    "tb_sum",
    "bl_sum",
    "mtp_sum",
    "v_br_sum",
    "v_tb_sum",
    "v_bl_sum",
    "util_sum",
    "util_all_sum",
    "su_bl_sum",
    "su_ttfb_sum",
];
const HLLS: [&str; 2] = ["sid_hll", "rebuffer_sid_hll"];
const HISTS: [&str; 4] = ["v_bl_hist", "bl_hist", "v_mtp_hist", "mtp_hist"];
const MINS: [&str; 2] = ["min_ts", "first_ts"];
const MAXES: [&str; 2] = ["max_ts", "last_ts"];

/// Memory bounds of a bundle accumulator per row kind: far above what an hour of window
/// summaries keeps (`SESSION_K`, `CONTENT_K`, ... per window), so they bind only on a runaway
/// hour or day. Past one, the rows with the fewest requests go and `totals.truncated` is set.
pub const BUNDLE_SESSION_CAP: usize = 100_000;
const BUNDLE_ROW_CAP: usize = 20_000;

/// One merged non-session row.
#[derive(Default, Clone)]
struct MergeRow {
    label: Option<String>,
    reqs: Option<f64>,
    counts: [Option<f64>; COUNT_SUMS.len()],
    floats: [Option<f64>; FLOAT_SUMS.len()],
    hlls: [Option<Hll>; HLLS.len()],
    hists: [Option<Hist>; HISTS.len()],
    mins: [Option<i64>; MINS.len()],
    maxes: [Option<i64>; MAXES.len()],
}

/// `(kind, bucket, key)` of a merged row.
type RowKey = (String, Option<i64>, Option<String>);

/// Lossless merge of CMCD window summaries into an hour or day bundle, in the window schema:
/// a reader merging the bundle gets what it gets merging its windows, since every metric it
/// reads is a sum, a min/max, a sketch union or a histogram sum per `(kind, bucket, key)`, and
/// `asn` labels keep the smallest non-empty one as readers do. `totals` rows keep `truncated`
/// set when any source (or a cap here) dropped rows of that kind.
#[derive(Clone)]
pub struct BundleAcc {
    rows: BTreeMap<RowKey, MergeRow>,
    /// `(reqs, first_ts, last_ts)` per session id.
    sessions: BTreeMap<String, (f64, Option<i64>, Option<i64>)>,
    /// `(truncated, reqs)` per `totals` key.
    totals: BTreeMap<String, (bool, i64)>,
    /// Number of folded source files.
    sources: u64,
    /// `dim_totals` key -> `(sources_with_key, sum_of_reqs)`.
    dim_totals: BTreeMap<String, (u64, f64)>,
    /// Minimum canonical `sample_prob` observed across folded sources.
    min_sample_prob: f64,
}

impl Default for BundleAcc {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            sessions: BTreeMap::new(),
            totals: BTreeMap::new(),
            sources: 0,
            dim_totals: BTreeMap::new(),
            min_sample_prob: 1.0,
        }
    }
}

fn add<T: std::ops::Add<Output = T> + Copy>(into: &mut Option<T>, v: Option<T>) {
    if let Some(v) = v {
        *into = Some(into.map_or(v, |a| a + v));
    }
}

struct Read<'a> {
    batch: &'a RecordBatch,
}

impl<'a> Read<'a> {
    fn col<T: 'static>(&self, name: &str) -> Option<&'a T> {
        col(self.batch, name)
    }
    fn i(&self, name: &str) -> Option<&'a Int64Array> {
        self.col(name)
    }
}

fn opt_i(col: Option<&Int64Array>, i: usize) -> Option<i64> {
    col.and_then(|a| a.is_valid(i).then(|| a.value(i)))
}

fn opt_f(col: Option<&Float64Array>, i: usize) -> Option<f64> {
    col.and_then(|a| a.is_valid(i).then(|| a.value(i)))
        .filter(|v| v.is_finite())
}

fn opt_bin(col: Option<&arrow_array::BinaryArray>, i: usize) -> Option<&[u8]> {
    col.and_then(|a| a.is_valid(i).then(|| a.value(i)))
}

impl BundleAcc {
    pub(super) fn parse_source_meta(
        &mut self,
        meta_kv: Option<&Vec<KeyValue>>,
    ) -> Result<(), String> {
        let version = meta_kv.and_then(|kv| {
            kv.iter()
                .find(|entry| entry.key == "flp_cmcd_summary")
                .and_then(|entry| entry.value.as_deref())
        });
        if !matches!(version, Some("1") | Some(CMCD_SUMMARY_VERSION)) {
            return Err("cmcd_summary_version_unsupported".into());
        }
        if let Some(raw_prob) = meta_kv.and_then(|kv| {
            kv.iter()
                .find(|entry| entry.key == "flp_cmcd_summary_min_sample_prob")
                .and_then(|entry| entry.value.as_deref())
        }) {
            if let Ok(parsed) = raw_prob.parse::<f64>() {
                let (p, _) = canonical_sample_prob(Some(parsed));
                self.min_sample_prob = self.min_sample_prob.min(p);
            }
        }
        Ok(())
    }

    pub(super) fn fold_row_group_reader<R: parquet::file::reader::ChunkReader + 'static>(
        &mut self,
        reader: R,
        metadata: &parquet::arrow::arrow_reader::ArrowReaderMetadata,
        rg_idx: usize,
        seen_dims: &mut BTreeMap<String, f64>,
    ) -> Result<(), String> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, metadata.clone())
            .with_row_groups(vec![rg_idx])
            .build()
            .map_err(|_| "cmcd_summary_unreadable")?;
        for batch in reader {
            let batch = batch.map_err(|_| "cmcd_summary_unreadable")?;
            self.fold_batch(&batch, seen_dims)?;
        }
        Ok(())
    }

    pub(super) fn finish_source(&mut self, seen_dims: BTreeMap<String, f64>) {
        self.sources += 1;
        for (name, n) in seen_dims {
            let entry = self.dim_totals.entry(name).or_insert((0, 0.0));
            entry.0 += 1;
            entry.1 += n;
        }
    }

    /// Folds one window summary or bundle (v1 Int64 or v2 Float64).
    pub fn fold(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        use parquet::arrow::arrow_reader::ArrowReaderMetadata;
        let pq_bytes = bytes::Bytes::from(bytes);
        let metadata = ArrowReaderMetadata::load(&pq_bytes, Default::default())
            .map_err(|_| "cmcd_summary_unreadable")?;
        self.parse_source_meta(metadata.metadata().file_metadata().key_value_metadata())?;
        let mut seen_dims: BTreeMap<String, f64> = BTreeMap::new();
        for rg_idx in 0..metadata.metadata().num_row_groups() {
            self.fold_row_group_reader(pq_bytes.clone(), &metadata, rg_idx, &mut seen_dims)?;
        }
        self.finish_source(seen_dims);
        Ok(())
    }

    fn fold_batch(
        &mut self,
        batch: &RecordBatch,
        seen_dims: &mut BTreeMap<String, f64>,
    ) -> Result<(), String> {
        let r = Read { batch };
        let kind = r
            .col::<StringArray>("kind")
            .ok_or("cmcd_summary_unreadable")?;
        let key = r.col::<StringArray>("key");
        let label = r.col::<StringArray>("label");
        let truncated = r.col::<BooleanArray>("truncated");
        let bucket = r.i("bucket");
        let reqs = NumCol::new(batch, "reqs");
        let counts: Vec<_> = COUNT_SUMS.iter().map(|c| NumCol::new(batch, c)).collect();
        let floats: Vec<_> = FLOAT_SUMS
            .iter()
            .map(|c| r.col::<Float64Array>(c))
            .collect();
        let hlls: Vec<_> = HLLS
            .iter()
            .map(|c| r.col::<arrow_array::BinaryArray>(c))
            .collect();
        let hists: Vec<_> = HISTS
            .iter()
            .map(|c| r.col::<arrow_array::BinaryArray>(c))
            .collect();
        let mins: Vec<_> = MINS.iter().map(|c| r.i(c)).collect();
        let maxes: Vec<_> = MAXES.iter().map(|c| r.i(c)).collect();
        for i in 0..batch.num_rows() {
            if !kind.is_valid(i) {
                continue;
            }
            let k = kind.value(i);
            let key_at = cell(key, i);
            match k {
                "totals" => {
                    let Some(name) = key_at else { continue };
                    let t = self.totals.entry(name.to_owned()).or_default();
                    t.0 |= truncated.is_some_and(|a| a.is_valid(i) && a.value(i));
                    // `totals` stores per-window distinct-key counts (session, content, country,
                    // asn, status_pivot) that can overlap across windows, so `max` is a valid
                    // lower bound whereas summing would over-count shared keys.
                    t.1 =
                        t.1.max(reqs.as_ref().and_then(|c| c.get_i64(i)).unwrap_or(0));
                }
                "dim_totals" => {
                    let Some(name) = key_at else { continue };
                    let n = reqs.as_ref().and_then(|c| c.get(i)).unwrap_or(0.0);
                    seen_dims
                        .entry(name.to_owned())
                        .and_modify(|cur| *cur += n)
                        .or_insert(n);
                }
                "session" => {
                    let Some(sid) = key_at else { continue };
                    let s = self
                        .sessions
                        .entry(sid.to_owned())
                        .or_insert((0.0, None, None));
                    s.0 += reqs.as_ref().and_then(|c| c.get(i)).unwrap_or(0.0);
                    if let Some(f) = opt_i(mins[1], i) {
                        s.1 = Some(s.1.map_or(f, |a| a.min(f)));
                    }
                    if let Some(l) = opt_i(maxes[1], i) {
                        s.2 = Some(s.2.map_or(l, |a| a.max(l)));
                    }
                }
                _ => {
                    let row = self
                        .rows
                        .entry((k.to_owned(), opt_i(bucket, i), key_at.map(str::to_owned)))
                        .or_default();
                    if let Some(l) = cell(label, i) {
                        let better = match row.label.as_deref() {
                            None => true,
                            Some(cur) => !l.is_empty() && (cur.is_empty() || l < cur),
                        };
                        if better {
                            row.label = Some(l.to_owned());
                        }
                    }
                    add(&mut row.reqs, reqs.as_ref().and_then(|c| c.get(i)));
                    for (n, col) in counts.iter().enumerate() {
                        add(&mut row.counts[n], col.as_ref().and_then(|c| c.get(i)));
                    }
                    for (n, col) in floats.iter().enumerate() {
                        add(&mut row.floats[n], opt_f(*col, i));
                    }
                    for (n, col) in hlls.iter().enumerate() {
                        if let Some(blob) = opt_bin(*col, i) {
                            let hll = row.hlls[n].get_or_insert_with(Hll::default);
                            if !hll.merge_bytes(blob) {
                                return Err("cmcd_summary_sketch_invalid".into());
                            }
                        }
                    }
                    for (n, col) in hists.iter().enumerate() {
                        if let Some(blob) = opt_bin(*col, i) {
                            let hist = row.hists[n].get_or_insert_with(Hist::default);
                            if !hist.merge_bytes(blob) {
                                return Err("cmcd_summary_hist_invalid".into());
                            }
                        }
                    }
                    for (n, col) in mins.iter().enumerate() {
                        if let Some(v) = opt_i(*col, i) {
                            row.mins[n] = Some(row.mins[n].map_or(v, |a| a.min(v)));
                        }
                    }
                    for (n, col) in maxes.iter().enumerate() {
                        if let Some(v) = opt_i(*col, i) {
                            row.maxes[n] = Some(row.maxes[n].map_or(v, |a| a.max(v)));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Applies the memory caps: per kind, the rows with the most requests (then the smallest key)
    /// stay. Buckets and low-cardinality status-pivot dimensions are never cut by `BUNDLE_ROW_CAP`;
    /// status-pivoted high-cardinality dimensions are capped per status, and distinct statuses
    /// above `BUNDLE_STATUS_PIVOT_CAP` drop the lowest-request statuses.
    pub fn prune(&mut self) {
        if self.sessions.len() > BUNDLE_SESSION_CAP {
            let mut ranked: Vec<(f64, String)> = self
                .sessions
                .iter()
                .map(|(k, s)| (s.0, k.clone()))
                .collect();
            ranked.select_nth_unstable_by(BUNDLE_SESSION_CAP, |(ra, ka), (rb, kb)| {
                rb.total_cmp(ra).then_with(|| ka.cmp(kb))
            });
            for (_, k) in &ranked[BUNDLE_SESSION_CAP..] {
                self.sessions.remove(k);
            }
            self.totals.entry("session".into()).or_default().0 = true;
        }
        let mut status_bucket_reqs: BTreeMap<String, f64> = BTreeMap::new();
        let mut all_statuses: std::collections::BTreeSet<String> =
            std::collections::BTreeSet::new();
        for ((kind, _, key), row) in &self.rows {
            if is_status_pivot_kind(kind) {
                if let Some((st, _)) = key.as_deref().and_then(decode_status_key) {
                    if kind == "s_bucket" {
                        *status_bucket_reqs.entry(st.clone()).or_default() +=
                            row.reqs.unwrap_or(0.0);
                    }
                    all_statuses.insert(st);
                }
            }
        }
        if all_statuses.len() > BUNDLE_STATUS_PIVOT_CAP {
            let (kept, total_statuses, _) = top_keys(
                all_statuses.into_iter().map(|st| {
                    let reqs = status_bucket_reqs.get(&st).copied().unwrap_or(0.0);
                    (st, reqs)
                }),
                BUNDLE_STATUS_PIVOT_CAP,
            );
            let kept_set: std::collections::BTreeSet<String> = kept.into_iter().collect();
            self.rows.retain(|(kind, _, key), _| {
                !is_status_pivot_kind(kind)
                    || key
                        .as_deref()
                        .and_then(decode_status_key)
                        .is_some_and(|(st, _)| kept_set.contains(&st))
            });
            let t = self.totals.entry("status_pivot".into()).or_default();
            t.0 = true;
            t.1 = t.1.max(total_statuses as i64);
        }
        for (target_kind, cap) in [
            ("s_session", S_SESSION_K),
            ("s_content", S_CONTENT_K),
            ("s_country", S_COUNTRY_K),
            ("s_asn", S_ASN_K),
        ] {
            let mut by_status: BTreeMap<String, Vec<(f64, RowKey)>> = BTreeMap::new();
            for (k, row) in &self.rows {
                if k.0 == target_kind {
                    if let Some((st, _)) = k.2.as_deref().and_then(decode_status_key) {
                        by_status
                            .entry(st)
                            .or_default()
                            .push((row.reqs.unwrap_or(0.0), k.clone()));
                    }
                }
            }
            let mut pruned_any = false;
            for mut ranked in by_status.into_values() {
                if ranked.len() > cap {
                    ranked.select_nth_unstable_by(cap, |(ra, ka), (rb, kb)| {
                        rb.total_cmp(ra).then_with(|| ka.cmp(kb))
                    });
                    for (_, k) in &ranked[cap..] {
                        self.rows.remove(k);
                    }
                    pruned_any = true;
                }
            }
            if pruned_any {
                self.totals.entry(target_kind.into()).or_default().0 = true;
            }
        }
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for (kind, _, _) in self.rows.keys() {
            *counts.entry(kind.as_str()).or_default() += 1;
        }
        let over: Vec<String> = counts
            .into_iter()
            .filter(|(kind, n)| {
                *kind != "bucket" && !is_status_pivot_kind(kind) && *n > BUNDLE_ROW_CAP
            })
            .map(|(kind, _)| kind.to_owned())
            .collect();
        for kind in over {
            let mut ranked: Vec<(f64, RowKey)> = self
                .rows
                .iter()
                .filter(|(k, _)| k.0 == kind)
                .map(|(k, row)| (row.reqs.unwrap_or(0.0), k.clone()))
                .collect();
            ranked.select_nth_unstable_by(BUNDLE_ROW_CAP, |(ra, ka), (rb, kb)| {
                rb.total_cmp(ra).then_with(|| ka.cmp(kb))
            });
            for (_, k) in &ranked[BUNDLE_ROW_CAP..] {
                self.rows.remove(k);
            }
            self.totals.entry(kind).or_default().0 = true;
        }
    }

    /// The merged rows as a CMCD summary Parquet file.
    pub fn write(&self) -> Result<Vec<u8>, String> {
        let has_status_pivot = self.sources > 0
            && self
                .dim_totals
                .get("status_pivot")
                .is_some_and(|(count, _)| *count == self.sources);
        let mut kept: BTreeMap<&str, i64> = BTreeMap::new();
        for (kind, _, _) in self.rows.keys() {
            if !has_status_pivot && is_status_pivot_kind(kind) {
                continue;
            }
            *kept.entry(kind.as_str()).or_default() += 1;
        }
        kept.insert("session", self.sessions.len() as i64);
        let mut out = Vec::with_capacity(self.rows.len() + self.sessions.len() + 8);
        for (name, (truncated, reqs)) in &self.totals {
            if !has_status_pivot && (name == "status_pivot" || is_status_pivot_kind(name)) {
                continue;
            }
            out.push(RowOut {
                kind: "totals".into(),
                key: Some(name.clone()),
                truncated: Some(*truncated),
                reqs: Some((*reqs).max(kept.get(name.as_str()).copied().unwrap_or(0)) as f64),
                ..Default::default()
            });
        }
        for (name, (count, reqs)) in &self.dim_totals {
            if *count == self.sources && self.sources > 0 {
                out.push(RowOut {
                    kind: "dim_totals".into(),
                    key: Some(name.clone()),
                    truncated: Some(false),
                    reqs: Some(*reqs),
                    ..Default::default()
                });
            }
        }
        for (sid, (reqs, first, last)) in &self.sessions {
            out.push(RowOut {
                kind: "session".into(),
                key: Some(sid.clone()),
                reqs: Some(*reqs),
                first_ts: *first,
                last_ts: *last,
                ..Default::default()
            });
        }
        for ((kind, bucket, key), row) in &self.rows {
            if !has_status_pivot && is_status_pivot_kind(kind) {
                continue;
            }
            let mut o = RowOut {
                kind: kind.clone(),
                bucket: *bucket,
                key: key.clone(),
                label: row.label.clone(),
                reqs: row.reqs,
                ..Default::default()
            };
            let [rebuffer_events, has_bs, has_su, has_ot, has_bl, has_br, has_mtp, has_cid, br_n, tb_n, bl_n, mtp_n, v_br_n, v_tb_n, v_bl_n, util_n, util_all_n, startup_requests, su_bl_n, su_ttfb_n] =
                row.counts;
            (o.rebuffer_events, o.has_bs, o.has_su, o.has_ot, o.has_bl) =
                (rebuffer_events, has_bs, has_su, has_ot, has_bl);
            (o.has_br, o.has_mtp, o.has_cid) = (has_br, has_mtp, has_cid);
            (o.br_n, o.tb_n, o.bl_n, o.mtp_n) = (br_n, tb_n, bl_n, mtp_n);
            (o.v_br_n, o.v_tb_n, o.v_bl_n) = (v_br_n, v_tb_n, v_bl_n);
            (o.util_n, o.util_all_n, o.startup_requests) = (util_n, util_all_n, startup_requests);
            (o.su_bl_n, o.su_ttfb_n) = (su_bl_n, su_ttfb_n);
            let [br_sum, tb_sum, bl_sum, mtp_sum, v_br_sum, v_tb_sum, v_bl_sum, util_sum, util_all_sum, su_bl_sum, su_ttfb_sum] =
                row.floats;
            (o.br_sum, o.tb_sum, o.bl_sum, o.mtp_sum) = (br_sum, tb_sum, bl_sum, mtp_sum);
            (o.v_br_sum, o.v_tb_sum, o.v_bl_sum) = (v_br_sum, v_tb_sum, v_bl_sum);
            (o.util_sum, o.util_all_sum) = (util_sum, util_all_sum);
            (o.su_bl_sum, o.su_ttfb_sum) = (su_bl_sum, su_ttfb_sum);
            let hll = |h: &Option<Hll>| h.as_ref().and_then(hll_opt);
            let hist = |h: &Option<Hist>| h.as_ref().and_then(hist_opt);
            (o.sid_hll, o.rebuffer_sid_hll) = (hll(&row.hlls[0]), hll(&row.hlls[1]));
            (o.v_bl_hist, o.bl_hist) = (hist(&row.hists[0]), hist(&row.hists[1]));
            (o.v_mtp_hist, o.mtp_hist) = (hist(&row.hists[2]), hist(&row.hists[3]));
            (o.min_ts, o.first_ts) = (row.mins[0], row.mins[1]);
            (o.max_ts, o.last_ts) = (row.maxes[0], row.maxes[1]);
            out.push(o);
        }
        let batch = build_batch(&out)?;
        let mut metadata = vec![KeyValue::new(
            "flp_cmcd_summary".to_string(),
            CMCD_SUMMARY_VERSION.to_string(),
        )];
        if self.min_sample_prob < 1.0 {
            metadata.push(KeyValue::new(
                "flp_cmcd_summary_min_sample_prob".to_string(),
                self.min_sample_prob.to_string(),
            ));
        }
        convert::encode_record_batch(schema(), &batch, metadata)
    }
}

/// Merges CMCD window summaries (or bundles) the way `bundle::cmcd_summary_bundle` does,
/// folding in file order with the caps applied after each fold.
pub fn merge_windows(sources: &[&[u8]]) -> Result<Vec<u8>, String> {
    let mut acc = BundleAcc::default();
    for source in sources {
        acc.fold(source.to_vec())?;
        acc.prune();
    }
    acc.write()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{LargeStringArray, StringViewArray};
    use arrow_schema::TimeUnit;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn column_accessors_read_typed_cells_and_skip_nulls() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "s",
                Arc::new(StringArray::from(vec![Some("a"), None, Some("")])) as ArrayRef,
            ),
            (
                "i",
                Arc::new(Int64Array::from(vec![Some(4), None, Some(0)])) as ArrayRef,
            ),
        ])
        .unwrap();
        assert!(
            col::<StringArray>(&batch, "i").is_none()
                && col::<StringArray>(&batch, "missing").is_none()
        );
        let s = col::<StringArray>(&batch, "s");
        assert_eq!(
            (0..3).map(|r| cell(s, r)).collect::<Vec<_>>(),
            [Some("a"), None, Some("")]
        );
        assert_eq!(
            (0..3).map(|r| get_non_empty_str(s, r)).collect::<Vec<_>>(),
            [Some("a"), None, None]
        );
        let read = Read { batch: &batch };
        assert!(read.i("s").is_none() && read.col::<StringArray>("i").is_none());
        assert_eq!(read.i("i").map(|a| a.value(0)), Some(4));
    }

    fn empty_string_cmcd_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                false,
            ),
            Field::new("cmcd_sid", DataType::Utf8, true),
            Field::new("cmcd_ot", DataType::Utf8, true),
            Field::new("cmcd_br", DataType::Int64, true),
            Field::new("cmcd_bl", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    TimestampMillisecondArray::from(vec![1_800_000_001_000, 1_800_000_002_000])
                        .with_timezone("UTC"),
                ),
                Arc::new(StringArray::from(vec![Some(""), Some("")])),
                Arc::new(StringArray::from(vec![Some(""), Some("")])),
                Arc::new(Int64Array::from(vec![None, None])),
                Arc::new(Int64Array::from(vec![None, None])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn empty_string_cmcd_sid_and_ot_are_not_cmcd() {
        let batch = empty_string_cmcd_batch();
        assert!(!batches_have_cmcd(&[&batch]));

        let large_schema = Arc::new(Schema::new(vec![
            Field::new("cmcd_sid", DataType::LargeUtf8, true),
            Field::new("cmcd_ot", DataType::Utf8View, true),
        ]));
        let large_batch = RecordBatch::try_new(
            large_schema,
            vec![
                Arc::new(LargeStringArray::from(vec![Some(""), None])),
                Arc::new(StringViewArray::from(vec![Some(""), Some("")])),
            ],
        )
        .unwrap();
        assert!(!batches_have_cmcd(&[&large_batch]));
    }

    #[test]
    fn schema_has_cmcd_ignores_slot_only_and_unrelated_columns() {
        use super::super::convert::{CustomColumn, Kind};
        let col = |name: &str, slot_only: bool| CustomColumn {
            name: name.into(),
            kind: Kind::Utf8,
            slot_only,
            legacy_slot: None,
        };
        assert!(!schema_has_cmcd(&[]));
        assert!(!schema_has_cmcd(&[col("tenant", false)]));
        assert!(!schema_has_cmcd(&[col("cmcd_sid", true)]));
        assert!(schema_has_cmcd(&[col("cmcd_bl", false)]));
    }

    #[test]
    fn write_cmcd_summary_skips_empty_string_non_cmcd_rows() {
        let batch = empty_string_cmcd_batch();
        let bytes = write_cmcd_summary(&[&batch], 1_800_000_000).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut non_totals_rows = 0usize;
        for out_batch in reader {
            let out_batch = out_batch.unwrap();
            let kind = out_batch
                .column_by_name("kind")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..out_batch.num_rows() {
                if kind.value(i) != "totals" {
                    non_totals_rows += 1;
                }
            }
        }
        assert_eq!(non_totals_rows, 0);
    }

    struct CmcdRowSpec<'a> {
        ts_ms: i64,
        status: Option<i64>,
        sid: Option<&'a str>,
        cid: Option<&'a str>,
        br: Option<f64>,
        tb: Option<f64>,
        bl: Option<f64>,
        bs: Option<bool>,
        mtp: Option<f64>,
        ot: Option<&'a str>,
        sf: Option<&'a str>,
        st: Option<&'a str>,
        su: Option<bool>,
        geo_country: Option<&'a str>,
        client_asn: Option<i64>,
        as_name: Option<&'a str>,
        ttfb_ms: Option<f64>,
        marker: Option<&'a str>,
    }

    fn make_cmcd_batch(rows: &[CmcdRowSpec<'_>], include_status: bool) -> RecordBatch {
        let mut fields = vec![
            Field::new("ts_ms", DataType::Int64, true),
            Field::new("cmcd_sid", DataType::Utf8, true),
            Field::new("cmcd_cid", DataType::Utf8, true),
            Field::new("cmcd_br", DataType::Float64, true),
            Field::new("cmcd_tb", DataType::Float64, true),
            Field::new("cmcd_bl", DataType::Float64, true),
            Field::new("cmcd_bs", DataType::Boolean, true),
            Field::new("cmcd_mtp", DataType::Float64, true),
            Field::new("cmcd_ot", DataType::Utf8, true),
            Field::new("cmcd_sf", DataType::Utf8, true),
            Field::new("cmcd_st", DataType::Utf8, true),
            Field::new("cmcd_su", DataType::Boolean, true),
            Field::new("geo_country", DataType::Utf8, true),
            Field::new("client_asn", DataType::Int64, true),
            Field::new("as_name", DataType::Utf8, true),
            Field::new("ttfb_ms", DataType::Float64, true),
            Field::new("_fla_source_fields_v1", DataType::Utf8, true),
        ];
        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| Some(r.ts_ms)).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.sid).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.cid).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.br).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.tb).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.bl).collect::<Vec<_>>(),
            )),
            Arc::new(BooleanArray::from(
                rows.iter().map(|r| r.bs).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.mtp).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.ot).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.sf).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.st).collect::<Vec<_>>(),
            )),
            Arc::new(BooleanArray::from(
                rows.iter().map(|r| r.su).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.geo_country).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.client_asn).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.as_name).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.ttfb_ms).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.marker).collect::<Vec<_>>(),
            )),
        ];
        if include_status {
            fields.push(Field::new("status", DataType::Int64, true));
            cols.push(Arc::new(Int64Array::from(
                rows.iter().map(|r| r.status).collect::<Vec<_>>(),
            )));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    #[derive(Clone, Debug, PartialEq)]
    enum Val {
        Null,
        Bool(bool),
        I64(i64),
        F64(u64),
        Str(String),
        Bin(Vec<u8>),
    }

    type DecodedRow = BTreeMap<String, Val>;

    fn decode_summary_rows(bytes: &[u8]) -> BTreeMap<RowKey, DecodedRow> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut out = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            let kind = col::<StringArray>(&batch, "kind").unwrap();
            let bucket = col::<Int64Array>(&batch, "bucket");
            let key = col::<StringArray>(&batch, "key");
            for i in 0..batch.num_rows() {
                let rk = (
                    kind.value(i).to_owned(),
                    opt_i(bucket, i),
                    cell(key, i).map(str::to_owned),
                );
                let mut row = DecodedRow::new();
                for (col_idx, field) in batch.schema().fields().iter().enumerate() {
                    let name = field.name().clone();
                    if matches!(name.as_str(), "kind" | "bucket" | "key") {
                        continue;
                    }
                    let c = batch.column(col_idx);
                    let v = if c.is_null(i) {
                        Val::Null
                    } else {
                        match field.data_type() {
                            DataType::Boolean => Val::Bool(
                                c.as_any().downcast_ref::<BooleanArray>().unwrap().value(i),
                            ),
                            DataType::Int64 => {
                                Val::I64(c.as_any().downcast_ref::<Int64Array>().unwrap().value(i))
                            }
                            DataType::Float64 => Val::F64(
                                c.as_any()
                                    .downcast_ref::<Float64Array>()
                                    .unwrap()
                                    .value(i)
                                    .to_bits(),
                            ),
                            DataType::Utf8 => Val::Str(
                                c.as_any()
                                    .downcast_ref::<StringArray>()
                                    .unwrap()
                                    .value(i)
                                    .to_owned(),
                            ),
                            DataType::Binary => Val::Bin(
                                c.as_any()
                                    .downcast_ref::<arrow_array::BinaryArray>()
                                    .unwrap()
                                    .value(i)
                                    .to_vec(),
                            ),
                            other => panic!("unexpected type {other:?}"),
                        }
                    };
                    row.insert(name, v);
                }
                assert!(out.insert(rk, row).is_none(), "duplicate RowKey in summary");
            }
        }
        out
    }

    fn row_spec<'a>(ts_ms: i64, status: Option<i64>, sid: &'a str) -> CmcdRowSpec<'a> {
        CmcdRowSpec {
            ts_ms,
            status,
            sid: Some(sid),
            cid: None,
            br: None,
            tb: None,
            bl: None,
            bs: None,
            mtp: None,
            ot: None,
            sf: None,
            st: None,
            su: None,
            geo_country: None,
            client_asn: None,
            as_name: None,
            ttfb_ms: None,
            marker: None,
        }
    }

    #[test]
    fn status_pivot_round_trip_matches_filtered_unfiltered_summary() {
        assert_eq!(schema().fields().len(), 47);
        assert_eq!(CMCD_SUMMARY_VERSION, "2");

        let t0 = 1_800_000_000_000i64;
        let all_specs = vec![
            CmcdRowSpec {
                ts_ms: t0 + 1_000,
                status: Some(200),
                sid: Some("s\"1"),
                cid: Some("cid\"a"),
                br: Some(2500.0),
                tb: Some(5000.0),
                bl: Some(4000.0),
                bs: Some(false),
                mtp: Some(8000.0),
                ot: Some("v"),
                sf: Some("h"),
                st: Some("v"),
                su: Some(true),
                geo_country: Some("US"),
                client_asn: Some(13335),
                as_name: Some("ZetaNet"),
                ttfb_ms: Some(42.5),
                marker: None,
            },
            CmcdRowSpec {
                ts_ms: t0 + 301_000,
                status: Some(200),
                sid: Some("s\"1"),
                cid: Some("cid\"a"),
                br: Some(1500.0),
                tb: Some(5000.0),
                bl: Some(1000.0),
                bs: Some(true),
                mtp: Some(6000.0),
                ot: Some("v"),
                sf: Some("h"),
                st: Some("l"),
                su: Some(false),
                geo_country: Some("US"),
                client_asn: Some(13335),
                as_name: Some("AlphaNet"),
                ttfb_ms: None,
                marker: None,
            },
            CmcdRowSpec {
                ts_ms: t0 + 5_000,
                status: Some(404),
                sid: Some("s404"),
                cid: None,
                br: None,
                tb: None,
                bl: Some(500.0),
                bs: None,
                mtp: None,
                ot: Some("a"),
                sf: Some("d"),
                st: None,
                su: None,
                geo_country: Some("CA"),
                client_asn: Some(15169),
                as_name: Some("Example"),
                ttfb_ms: None,
                marker: None,
            },
            CmcdRowSpec {
                ts_ms: t0 + 9_000,
                status: None,
                sid: Some("snull"),
                cid: None,
                br: Some(900.0),
                tb: None,
                bl: None,
                bs: None,
                mtp: None,
                ot: Some("v"),
                sf: None,
                st: None,
                su: None,
                geo_country: None,
                client_asn: None,
                as_name: None,
                ttfb_ms: None,
                marker: None,
            },
        ];

        let full_batch = make_cmcd_batch(&all_specs, true);
        let full_bytes = write_cmcd_summary(&[&full_batch], 1_800_000_000).unwrap();
        let full_rows = decode_summary_rows(&full_bytes);
        assert_eq!(
            full_rows[&("dim_totals".into(), None, Some("status_pivot".into()))]["reqs"],
            Val::F64(2.0_f64.to_bits())
        );
        assert_eq!(
            full_rows[&("totals".into(), None, Some("status_pivot".into()))]["truncated"],
            Val::Bool(false)
        );
        assert_eq!(
            full_rows[&("totals".into(), None, Some("status_pivot".into()))]["reqs"],
            Val::F64(2.0_f64.to_bits())
        );
        assert_eq!(
            full_rows[&(
                "s_dim_totals".into(),
                None,
                Some(encode_status_key("200", "bitrate_ladder"))
            )]["reqs"],
            Val::F64(2.0_f64.to_bits())
        );
        assert_eq!(
            full_rows[&(
                "s_dim_totals".into(),
                None,
                Some(encode_status_key("200", "stream_type_dist"))
            )]["reqs"],
            Val::F64(2.0_f64.to_bits())
        );
        assert_eq!(
            full_rows[&(
                "s_dim_totals".into(),
                None,
                Some(encode_status_key("404", "bitrate_ladder"))
            )]["reqs"],
            Val::F64(0.0_f64.to_bits())
        );
        assert_eq!(
            full_rows[&(
                "s_dim_totals".into(),
                None,
                Some(encode_status_key("404", "stream_type_dist"))
            )]["reqs"],
            Val::F64(0.0_f64.to_bits())
        );

        for target_status in [200i64, 404i64] {
            let status_str = target_status.to_string();
            let filtered_specs: Vec<_> = all_specs
                .iter()
                .filter(|r| r.status == Some(target_status))
                .map(|r| CmcdRowSpec { ..*r })
                .collect();
            let filtered_batch = make_cmcd_batch(&filtered_specs, true);
            let filtered_bytes = write_cmcd_summary(&[&filtered_batch], 1_800_000_000).unwrap();
            let filtered_rows = decode_summary_rows(&filtered_bytes);

            let expected: BTreeMap<RowKey, DecodedRow> = filtered_rows
                .into_iter()
                .filter(|((kind, _, _), _)| {
                    matches!(
                        kind.as_str(),
                        "bucket" | "session" | "content" | "country" | "asn" | "ot" | "sf"
                    )
                })
                .collect();
            let actual: BTreeMap<RowKey, DecodedRow> = full_rows
                .iter()
                .filter_map(|((kind, bucket, key), row)| {
                    if !matches!(
                        kind.as_str(),
                        "s_bucket"
                            | "s_session"
                            | "s_content"
                            | "s_country"
                            | "s_asn"
                            | "s_ot"
                            | "s_sf"
                    ) {
                        return None;
                    }
                    let (st, orig) = decode_status_key(key.as_deref()?)?;
                    if st != status_str {
                        return None;
                    }
                    let mapped_kind = kind[2..].to_owned();
                    let mapped_key = (mapped_kind != "bucket").then_some(orig);
                    Some(((mapped_kind, *bucket, mapped_key), row.clone()))
                })
                .collect();
            assert_eq!(actual.len(), expected.len());
            for (rk, exp_row) in &expected {
                let act_row = &actual[rk];
                for (col_name, exp_val) in exp_row {
                    assert_eq!(
                        &act_row[col_name], exp_val,
                        "status {target_status} {rk:?} {col_name}"
                    );
                }
            }
        }
        assert_eq!(
            full_rows[&(
                "s_asn".into(),
                None,
                Some(encode_status_key("200", "13335"))
            )]["label"],
            Val::Str("AlphaNet".into())
        );

        let no_status_batch = make_cmcd_batch(&all_specs, false);
        let no_status_bytes = write_cmcd_summary(&[&no_status_batch], 1_800_000_000).unwrap();
        let no_status_rows = decode_summary_rows(&no_status_bytes);
        assert!(!no_status_rows.contains_key(&(
            "dim_totals".into(),
            None,
            Some("status_pivot".into())
        )));
        assert!(!no_status_rows.contains_key(&(
            "totals".into(),
            None,
            Some("status_pivot".into())
        )));
        assert!(no_status_rows
            .keys()
            .all(|(k, _, _)| !is_status_pivot_kind(k)));

        // Mixed batch (one with status column, one without) omits status pivot.
        let mixed_bytes =
            write_cmcd_summary(&[&full_batch, &no_status_batch], 1_800_000_000).unwrap();
        let mixed_rows = decode_summary_rows(&mixed_bytes);
        assert!(!mixed_rows.contains_key(&(
            "dim_totals".into(),
            None,
            Some("status_pivot".into())
        )));
        assert!(mixed_rows.keys().all(|(k, _, _)| !is_status_pivot_kind(k)));
    }

    #[test]
    fn status_pivot_enforces_per_window_and_bundle_caps() {
        let t0 = 1_800_000_000_000i64;

        // Per-window STATUS_PIVOT_K = 16 cap.
        let mut many_statuses = Vec::new();
        for s in 0..(STATUS_PIVOT_K + 2) {
            let code = 200 + s as i64;
            let count = if s < STATUS_PIVOT_K { 2 } else { 1 };
            for j in 0..count {
                many_statuses.push(row_spec(t0 + j, Some(code), "s1"));
            }
        }
        let status_cap_batch = make_cmcd_batch(&many_statuses, true);
        let status_cap_bytes = write_cmcd_summary(&[&status_cap_batch], 1_800_000_000).unwrap();
        let status_cap_rows = decode_summary_rows(&status_cap_bytes);
        assert_eq!(
            status_cap_rows[&("totals".into(), None, Some("status_pivot".into()))]["truncated"],
            Val::Bool(true)
        );
        assert_eq!(
            status_cap_rows[&("totals".into(), None, Some("status_pivot".into()))]["reqs"],
            Val::F64(((STATUS_PIVOT_K + 2) as f64).to_bits())
        );
        let kept_status_buckets = status_cap_rows
            .keys()
            .filter(|(k, _, _)| k == "s_bucket")
            .count();
        assert_eq!(kept_status_buckets, STATUS_PIVOT_K);

        // Per-window per-status dimension caps keep unfiltered dims intact and status_pivot untruncated.
        let sids: Vec<String> = (0..505).map(|i| format!("sid-{i:04}")).collect();
        let cids: Vec<String> = (0..105).map(|i| format!("cid-{i:04}")).collect();
        let countries: Vec<String> = (0..55).map(|i| format!("C{i:02}")).collect();
        let mut dim_cap_specs = Vec::new();
        for i in 0..505 {
            dim_cap_specs.push(CmcdRowSpec {
                cid: Some(&cids[i % 105]),
                geo_country: Some(&countries[i % 55]),
                client_asn: Some(1000 + (i % 55) as i64),
                ..row_spec(t0 + i as i64, Some(200), &sids[i])
            });
        }
        let dim_cap_batch = make_cmcd_batch(&dim_cap_specs, true);
        let dim_cap_bytes = write_cmcd_summary(&[&dim_cap_batch], 1_800_000_000).unwrap();
        let dim_cap_rows = decode_summary_rows(&dim_cap_bytes);
        assert_eq!(
            dim_cap_rows[&("totals".into(), None, Some("status_pivot".into()))]["truncated"],
            Val::Bool(false)
        );
        for (kind, cap, total) in [
            ("s_session", S_SESSION_K, 505),
            ("s_content", S_CONTENT_K, 105),
            ("s_country", S_COUNTRY_K, 55),
            ("s_asn", S_ASN_K, 55),
        ] {
            assert_eq!(
                dim_cap_rows.keys().filter(|(k, _, _)| k == kind).count(),
                cap
            );
            assert_eq!(
                dim_cap_rows[&("totals".into(), None, Some(kind.into()))]["truncated"],
                Val::Bool(true)
            );
            assert_eq!(
                dim_cap_rows[&("totals".into(), None, Some(kind.into()))]["reqs"],
                Val::F64((total as f64).to_bits())
            );
        }
        assert_eq!(
            dim_cap_rows
                .keys()
                .filter(|(k, _, _)| k == "session")
                .count(),
            505
        );
        assert_eq!(
            dim_cap_rows[&("totals".into(), None, Some("session".into()))]["truncated"],
            Val::Bool(false)
        );

        // BundleAcc::prune enforces per-status caps without mixing statuses or dropping s_bucket.
        let mut acc = BundleAcc::default();
        let sids_a: Vec<String> = (0..300).map(|i| format!("a-{i:04}")).collect();
        let sids_b: Vec<String> = (0..300).map(|i| format!("b-{i:04}")).collect();
        let cids_a: Vec<String> = (0..60).map(|i| format!("ca-{i:03}")).collect();
        let cids_b: Vec<String> = (0..60).map(|i| format!("cb-{i:03}")).collect();
        let ctry_a: Vec<String> = (0..30).map(|i| format!("A{i:02}")).collect();
        let ctry_b: Vec<String> = (0..30).map(|i| format!("B{i:02}")).collect();
        let specs_a: Vec<_> = (0..300)
            .map(|i| CmcdRowSpec {
                cid: Some(&cids_a[i % 60]),
                geo_country: Some(&ctry_a[i % 30]),
                client_asn: Some(1000 + (i % 30) as i64),
                ..row_spec(t0 + i as i64, Some(200), &sids_a[i])
            })
            .chain((0..250).map(|i| row_spec(t0 + i as i64, Some(404), &sids_a[i])))
            .collect();
        let specs_b: Vec<_> = (0..300)
            .map(|i| CmcdRowSpec {
                cid: Some(&cids_b[i % 60]),
                geo_country: Some(&ctry_b[i % 30]),
                client_asn: Some(2000 + (i % 30) as i64),
                ..row_spec(t0 + i as i64, Some(200), &sids_b[i])
            })
            .collect();
        let win_a = write_cmcd_summary(&[&make_cmcd_batch(&specs_a, true)], 1_800_000_000).unwrap();
        let win_b = write_cmcd_summary(&[&make_cmcd_batch(&specs_b, true)], 1_800_000_000).unwrap();
        acc.fold(win_a).unwrap();
        acc.fold(win_b).unwrap();
        // Verify s_bucket survives prune even past BUNDLE_ROW_CAP.
        for extra in 0..(BUNDLE_ROW_CAP + 5) {
            let bucket = t0 + (extra as i64 + 1) * SERIES_STEP_MS;
            acc.rows
                .entry((
                    "s_bucket".into(),
                    Some(bucket),
                    Some(encode_status_key("200", "")),
                ))
                .or_default()
                .reqs = Some(1.0);
        }
        acc.prune();
        let pruned_rows = decode_summary_rows(&acc.write().unwrap());
        let count_for = |kind: &str, st: &str| {
            pruned_rows
                .keys()
                .filter(|(k, _, key)| {
                    k == kind
                        && key
                            .as_deref()
                            .and_then(decode_status_key)
                            .is_some_and(|(s, _)| s == st)
                })
                .count()
        };
        assert_eq!(count_for("s_session", "200"), S_SESSION_K);
        assert_eq!(count_for("s_session", "404"), 250);
        assert_eq!(count_for("s_content", "200"), S_CONTENT_K);
        assert_eq!(count_for("s_country", "200"), S_COUNTRY_K);
        assert_eq!(count_for("s_asn", "200"), S_ASN_K);
        assert_eq!(count_for("s_bucket", "200"), BUNDLE_ROW_CAP + 6);
        assert_eq!(
            pruned_rows[&("totals".into(), None, Some("s_session".into()))]["truncated"],
            Val::Bool(true)
        );
        assert_eq!(
            pruned_rows[&("totals".into(), None, Some("status_pivot".into()))]["truncated"],
            Val::Bool(false)
        );

        // BundleAcc::prune drops lowest-request statuses past BUNDLE_STATUS_PIVOT_CAP.
        let mut status_acc = BundleAcc::default();
        let mut win_sources = Vec::new();
        for batch_idx in 0..6 {
            let mut batch_specs = Vec::new();
            for offset in 0..11 {
                let code = 200 + (batch_idx * 11 + offset) as i64;
                let reps = if batch_idx == 5 && offset >= 9 { 1 } else { 3 };
                for j in 0..reps {
                    batch_specs.push(row_spec(t0 + j, Some(code), "s1"));
                }
            }
            win_sources.push(
                write_cmcd_summary(&[&make_cmcd_batch(&batch_specs, true)], 1_800_000_000).unwrap(),
            );
        }
        for src in win_sources {
            status_acc.fold(src).unwrap();
            status_acc.prune();
        }
        let capped_rows = decode_summary_rows(&status_acc.write().unwrap());
        let kept_statuses: std::collections::BTreeSet<String> = capped_rows
            .keys()
            .filter_map(|(k, _, key)| {
                (k == "s_bucket")
                    .then(|| decode_status_key(key.as_deref()?))
                    .flatten()
                    .map(|(st, _)| st)
            })
            .collect();
        assert_eq!(kept_statuses.len(), BUNDLE_STATUS_PIVOT_CAP);
        assert!(!kept_statuses.contains("264"));
        assert!(!kept_statuses.contains("265"));
        assert!(capped_rows.keys().all(|(k, _, key)| {
            !is_status_pivot_kind(k)
                || decode_status_key(key.as_deref().unwrap())
                    .is_some_and(|(st, _)| kept_statuses.contains(&st))
        }));
        assert_eq!(
            capped_rows[&("totals".into(), None, Some("status_pivot".into()))]["truncated"],
            Val::Bool(true)
        );
        assert_eq!(
            capped_rows[&("totals".into(), None, Some("status_pivot".into()))]["reqs"],
            Val::F64(66.0_f64.to_bits())
        );
    }

    #[test]
    fn mixed_old_and_new_bundle_merge_drops_status_pivot() {
        let t0 = 1_800_000_000_000i64;
        let specs = [CmcdRowSpec {
            br: Some(2000.0),
            ..row_spec(t0 + 1_000, Some(200), "s1")
        }];
        let new_win = write_cmcd_summary(&[&make_cmcd_batch(&specs, true)], 1_800_000_000).unwrap();
        let old_win =
            write_cmcd_summary(&[&make_cmcd_batch(&specs, false)], 1_800_000_000).unwrap();

        for sources in [
            vec![new_win.as_slice(), old_win.as_slice()],
            vec![old_win.as_slice(), new_win.as_slice()],
        ] {
            let merged = merge_windows(&sources).unwrap();
            let rows = decode_summary_rows(&merged);
            assert!(rows.contains_key(&("dim_totals".into(), None, Some("bitrate_ladder".into()))));
            assert!(!rows.contains_key(&("dim_totals".into(), None, Some("status_pivot".into()))));
            assert!(!rows.contains_key(&("totals".into(), None, Some("status_pivot".into()))));
            assert!(rows.keys().all(|(k, _, _)| !is_status_pivot_kind(k)));
            assert!(rows.keys().all(|(k, _, key)| {
                k != "totals" || !key.as_deref().is_some_and(is_status_pivot_kind)
            }));
            assert_eq!(
                rows[&("bucket".into(), Some(t0), None)]["reqs"],
                Val::F64(2.0_f64.to_bits())
            );
        }
    }

    #[test]
    fn null_ts_dropped_version_checked_and_totals_uses_max() {
        let t0 = 1_800_000_000_000i64;
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("ts_ms", arrow_schema::DataType::Int64, true),
            arrow_schema::Field::new("cmcd_sid", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("cmcd_br", arrow_schema::DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![None, Some(t0 + 1_000)])),
                Arc::new(StringArray::from(vec![Some("drop"), Some("keep")])),
                Arc::new(Float64Array::from(vec![Some(1000.0), Some(2000.0)])),
            ],
        )
        .unwrap();
        let bytes = write_cmcd_summary(&[&batch], 1_800_000_000).unwrap();
        let rows = decode_summary_rows(&bytes);
        assert_eq!(
            rows[&("bucket".into(), Some(t0), None)]["reqs"],
            Val::F64(1.0_f64.to_bits())
        );
        assert!(rows.contains_key(&("session".into(), None, Some("keep".into()))));
        assert!(!rows.contains_key(&("session".into(), None, Some("drop".into()))));

        // Missing/wrong flp_cmcd_summary version is rejected by BundleAcc::fold.
        let bad = convert::encode_record_batch(
            super::schema(),
            &build_batch(&[]).unwrap(),
            vec![KeyValue::new("flp_cmcd_summary".into(), "999".to_string())],
        )
        .unwrap();
        let mut acc = BundleAcc::default();
        assert_eq!(
            acc.fold(bad).unwrap_err(),
            "cmcd_summary_version_unsupported"
        );

        // Overlapping distinct sessions across two windows keep `max` in totals["session"].reqs.
        let w1 = write_cmcd_summary(
            &[&make_cmcd_batch(
                &[row_spec(t0 + 1_000, Some(200), "s1")],
                true,
            )],
            1_800_000_000,
        )
        .unwrap();
        let w2 = write_cmcd_summary(
            &[&make_cmcd_batch(
                &[
                    row_spec(t0 + 2_000, Some(200), "s1"),
                    row_spec(t0 + 3_000, Some(200), "s2"),
                ],
                true,
            )],
            1_800_000_000,
        )
        .unwrap();
        let merged = merge_windows(&[w1.as_slice(), w2.as_slice()]).unwrap();
        let merged_rows = decode_summary_rows(&merged);
        assert_eq!(
            merged_rows[&("totals".into(), None, Some("session".into()))]["reqs"],
            Val::F64(2.0_f64.to_bits())
        );
    }

    #[test]
    fn v2_weights_sample_prob_and_dual_reads_v1_int64() {
        let t0 = 1_800_000_000_000i64;
        let schema_v2 = Arc::new(Schema::new(vec![
            Field::new("ts_ms", DataType::Int64, true),
            Field::new("cmcd_sid", DataType::Utf8, true),
            Field::new("cmcd_br", DataType::Float64, true),
            Field::new("cmcd_tb", DataType::Float64, true),
            Field::new("cmcd_bl", DataType::Float64, true),
            Field::new("cmcd_bs", DataType::Boolean, true),
            Field::new("cmcd_ot", DataType::Utf8, true),
            Field::new("sample_prob", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema_v2,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(t0 + 1_000),
                    Some(t0 + 2_000),
                    Some(t0 + 3_000),
                    Some(t0 + 4_000),
                    Some(t0 + 5_000),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("s1"),
                    Some("s2"),
                    Some("s3"),
                    Some("s4"),
                    Some("s5"),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(1000.0),
                    Some(2000.0),
                    Some(500.0),
                    Some(500.0),
                    Some(500.0),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(2000.0),
                    Some(4000.0),
                    None,
                    None,
                    None,
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(3000.0),
                    Some(1000.0),
                    None,
                    None,
                    None,
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    None,
                    None,
                ])),
                Arc::new(StringArray::from(vec![
                    Some("v"),
                    Some("v"),
                    Some("v"),
                    Some("v"),
                    Some("v"),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(0.5),
                    Some(0.25),
                    Some(0.0),
                    Some(f64::NAN),
                    Some(1e-20),
                ])),
            ],
        )
        .unwrap();
        let v2_bytes = write_cmcd_summary(&[&batch], 1_800_000_000).unwrap();
        let kv_of = |data: &[u8]| -> BTreeMap<String, Option<String>> {
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(data))
                .unwrap()
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .map(|kv| (kv.key.clone(), kv.value.clone()))
                .collect()
        };
        let kv = kv_of(&v2_bytes);
        assert_eq!(
            kv.get("flp_cmcd_summary").and_then(|v| v.as_deref()),
            Some("2")
        );
        assert_eq!(
            kv.get("flp_cmcd_summary_min_sample_prob")
                .and_then(|v| v.as_deref()),
            Some("0.25")
        );
        let rows = decode_summary_rows(&v2_bytes);
        let bucket = &rows[&("bucket".into(), Some(t0), None)];
        // Weights: 2 + 4 + 1 + 1 + 1 = 9
        assert_eq!(bucket["reqs"], Val::F64(9.0_f64.to_bits()));
        assert_eq!(bucket["rebuffer_events"], Val::F64(2.0_f64.to_bits()));
        assert_eq!(bucket["br_n"], Val::F64(9.0_f64.to_bits()));
        assert_eq!(bucket["br_sum"], Val::F64(11500.0_f64.to_bits()));
        assert_eq!(bucket["bl_sum"], Val::F64(10000.0_f64.to_bits()));
        assert_eq!(bucket["util_n"], Val::F64(6.0_f64.to_bits()));
        assert_eq!(bucket["util_sum"], Val::F64(3.0_f64.to_bits()));
        assert_eq!(
            rows[&("totals".into(), None, Some("session".into()))]["reqs"],
            Val::F64(5.0_f64.to_bits())
        );

        // Dual-read a synthetic v1 Int64 summary alongside v2 weighted summary.
        let v1_fields: Vec<Field> = schema()
            .fields()
            .iter()
            .map(|f| {
                if f.name() == "reqs" || COUNT_SUMS.contains(&f.name().as_str()) {
                    Field::new(f.name(), DataType::Int64, f.is_nullable())
                } else {
                    f.as_ref().clone()
                }
            })
            .collect();
        let v1_schema = Arc::new(Schema::new(v1_fields));
        let v1_cols: Vec<ArrayRef> = v1_schema
            .fields()
            .iter()
            .map(|f| match f.name().as_str() {
                "kind" => Arc::new(StringArray::from(vec!["bucket", "totals"])) as ArrayRef,
                "bucket" => Arc::new(Int64Array::from(vec![Some(t0), None])) as ArrayRef,
                "key" => Arc::new(StringArray::from(vec![None, Some("session")])) as ArrayRef,
                "truncated" => Arc::new(BooleanArray::from(vec![None, Some(false)])) as ArrayRef,
                "reqs" => Arc::new(Int64Array::from(vec![Some(3), Some(7)])) as ArrayRef,
                "br_n" => Arc::new(Int64Array::from(vec![Some(3), None])) as ArrayRef,
                "br_sum" => Arc::new(Float64Array::from(vec![Some(300.0), None])) as ArrayRef,
                _ => arrow_array::new_null_array(f.data_type(), 2),
            })
            .collect();
        let v1_batch = RecordBatch::try_new(v1_schema.clone(), v1_cols).unwrap();
        let v1_bytes = convert::encode_record_batch(
            v1_schema,
            &v1_batch,
            vec![KeyValue::new("flp_cmcd_summary".into(), "1".to_string())],
        )
        .unwrap();

        let merged = merge_windows(&[&v1_bytes, &v2_bytes]).unwrap();
        let merged_kv = kv_of(&merged);
        assert_eq!(
            merged_kv.get("flp_cmcd_summary").and_then(|v| v.as_deref()),
            Some("2")
        );
        assert_eq!(
            merged_kv
                .get("flp_cmcd_summary_min_sample_prob")
                .and_then(|v| v.as_deref()),
            Some("0.25")
        );
        let merged_rows = decode_summary_rows(&merged);
        assert_eq!(
            merged_rows[&("bucket".into(), Some(t0), None)]["reqs"],
            Val::F64(12.0_f64.to_bits())
        );
        assert_eq!(
            merged_rows[&("bucket".into(), Some(t0), None)]["br_sum"],
            Val::F64(11800.0_f64.to_bits())
        );
        assert_eq!(
            merged_rows[&("totals".into(), None, Some("session".into()))]["reqs"],
            Val::F64(7.0_f64.to_bits())
        );
    }
}
