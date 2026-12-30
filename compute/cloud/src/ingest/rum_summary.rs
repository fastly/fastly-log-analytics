//! Per-window RUM summary (`processed/rum/summary/`), summarizing `client_vitals` and
//! `client_errors` batches for `frontend/lib/cloud-engine/rum-rollup.ts`.

use super::arrow::{cell, col};
use super::{
    convert,
    hist::Hist,
    hll::{self, Hll},
};
use arrow_array::{
    builder::{
        BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
        TimestampMillisecondBuilder,
    },
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, file::metadata::KeyValue};
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

pub const VERSION: &str = "2";
pub const BUCKET_MS: i64 = 300_000;
const HOUR_MS: i64 = 3_600_000;
pub const PAGE_K: usize = 500;
pub const ENV_K: usize = 200;
pub const ERROR_K: usize = 500;
pub const MAX_METRIC_ENTRIES: usize = 512;

fn canonical_sample_rate(raw: Option<f64>) -> (f64, f64) {
    if let Some(sr) = raw.filter(|v| v.is_finite() && *v > 0.0 && *v < 1.0) {
        let w = 1.0 / sr;
        if w.is_finite() {
            return (sr, w);
        }
    }
    (1.0, 1.0)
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
}

fn is_priority_metric(metric: &str) -> bool {
    matches!(
        metric,
        "LCP" | "CLS" | "INP" | "FCP" | "TTFB" | "PAGE_LOAD" | "PAGEVIEW" | "LOG" | "TTLB"
    )
}

fn cmp_metric(
    ((ba, ma), aa): &((i64, String), MetricAgg),
    ((bb, mb), ab): &((i64, String), MetricAgg),
) -> std::cmp::Ordering {
    is_priority_metric(mb)
        .cmp(&is_priority_metric(ma))
        .then_with(|| ab.count.total_cmp(&aa.count))
        .then_with(|| ba.cmp(bb))
        .then_with(|| ma.cmp(mb))
}

pub fn prefix(scope: &str) -> String {
    format!("{scope}processed/rum/summary/")
}

pub fn key(prefix: &str, start: i64, end: i64, run_id: &str, rows: u64) -> String {
    super::summary::summary_key(prefix, start, end, run_id, rows)
}

pub fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("kind", DataType::Utf8, false),
                Field::new(
                    "bucket",
                    DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                    true,
                ),
                Field::new("key", DataType::Utf8, true),
                Field::new("count", DataType::Float64, true),
                Field::new("good", DataType::Float64, true),
                Field::new("poor", DataType::Float64, true),
                Field::new("value_hist", DataType::Binary, true),
                Field::new("lcp_hist", DataType::Binary, true),
                Field::new("cls_hist", DataType::Binary, true),
                Field::new("inp_hist", DataType::Binary, true),
                Field::new("cid_hll", DataType::Binary, true),
                Field::new("msg_hll", DataType::Binary, true),
                Field::new("min_line", DataType::Int64, true),
                Field::new("min_col", DataType::Int64, true),
                Field::new(
                    "last_ts",
                    DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                    true,
                ),
                Field::new("truncated", DataType::Boolean, true),
                Field::new("load_sum_ms", DataType::Float64, true),
                Field::new("load_count_w", DataType::Float64, true),
            ]))
        })
        .clone()
}

fn thresholds(metric: &str) -> (f64, f64) {
    match metric {
        "LCP" => (2500.0, 4000.0),
        "CLS" => (0.1, 0.25),
        "INP" => (200.0, 500.0),
        "FCP" => (1800.0, 3000.0),
        "TTFB" => (800.0, 1800.0),
        _ => (2500.0, 4000.0),
    }
}

fn scale_metric(metric: &str, value: f64) -> i64 {
    let scaled = if metric == "CLS" {
        value * 1_000_000.0
    } else {
        value * 1_000.0
    };
    scaled.round() as i64
}

#[derive(Default)]
struct MetricAgg {
    count: f64,
    good: f64,
    poor: f64,
    hist: Hist,
}

fn beacon_id_for_row(req_id: Option<&str>, cid: Option<&str>, row_ts_ms: i64) -> Option<String> {
    if let Some(rid) = req_id.filter(|s| !s.is_empty()) {
        return Some(rid.to_owned());
    }
    if let Some(c) = cid.filter(|s| !s.is_empty()) {
        let sec = (row_ts_ms as f64 / 1000.0).round() as i64;
        return Some(format!("{c}_{sec}"));
    }
    None
}

#[derive(Default)]
struct VitalsTotalAgg {
    count: f64,
    cid_hll: Hll,
}

#[derive(Default)]
struct PageAgg {
    count: f64,
    errors: f64,
    load_sum_ms: f64,
    load_count_w: f64,
    lcp: Hist,
    cls: Hist,
    inp: Hist,
}

fn cmp_page(ka: &str, va: &PageAgg, kb: &str, vb: &PageAgg) -> std::cmp::Ordering {
    let has_views_a = va.count > 0.0;
    let has_views_b = vb.count > 0.0;
    let err_rate_a = va.errors / (va.count + va.errors).max(1.0);
    let err_rate_b = vb.errors / (vb.count + vb.errors).max(1.0);
    let avg_load_a = if va.load_count_w > 0.0 {
        va.load_sum_ms / va.load_count_w
    } else {
        -1.0
    };
    let avg_load_b = if vb.load_count_w > 0.0 {
        vb.load_sum_ms / vb.load_count_w
    } else {
        -1.0
    };
    has_views_b
        .cmp(&has_views_a)
        .then_with(|| err_rate_b.total_cmp(&err_rate_a))
        .then_with(|| avg_load_b.total_cmp(&avg_load_a))
        .then_with(|| vb.count.total_cmp(&va.count))
        .then_with(|| ka.cmp(kb))
}

#[derive(Default)]
struct ErrorsTotalAgg {
    count: f64,
    cid_hll: Hll,
    msg_hll: Hll,
}

#[derive(Default)]
struct ErrorAgg {
    count: f64,
    min_line: Option<i64>,
    min_col: Option<i64>,
    cid_hll: Hll,
    last_ts: Option<i64>,
}

struct Out {
    kind: StringBuilder,
    bucket: TimestampMillisecondBuilder,
    key: StringBuilder,
    count: Float64Builder,
    good: Float64Builder,
    poor: Float64Builder,
    value_hist: BinaryBuilder,
    lcp_hist: BinaryBuilder,
    cls_hist: BinaryBuilder,
    inp_hist: BinaryBuilder,
    cid_hll: BinaryBuilder,
    msg_hll: BinaryBuilder,
    min_line: Int64Builder,
    min_col: Int64Builder,
    last_ts: TimestampMillisecondBuilder,
    truncated: BooleanBuilder,
    load_sum_ms: Float64Builder,
    load_count_w: Float64Builder,
}

impl Out {
    fn new() -> Self {
        Self {
            kind: StringBuilder::new(),
            bucket: TimestampMillisecondBuilder::new().with_timezone("UTC"),
            key: StringBuilder::new(),
            count: Float64Builder::new(),
            good: Float64Builder::new(),
            poor: Float64Builder::new(),
            value_hist: BinaryBuilder::new(),
            lcp_hist: BinaryBuilder::new(),
            cls_hist: BinaryBuilder::new(),
            inp_hist: BinaryBuilder::new(),
            cid_hll: BinaryBuilder::new(),
            msg_hll: BinaryBuilder::new(),
            min_line: Int64Builder::new(),
            min_col: Int64Builder::new(),
            last_ts: TimestampMillisecondBuilder::new().with_timezone("UTC"),
            truncated: BooleanBuilder::new(),
            load_sum_ms: Float64Builder::new(),
            load_count_w: Float64Builder::new(),
        }
    }

    fn finish(mut self) -> Result<RecordBatch, String> {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(self.kind.finish()),
            Arc::new(self.bucket.finish()),
            Arc::new(self.key.finish()),
            Arc::new(self.count.finish()),
            Arc::new(self.good.finish()),
            Arc::new(self.poor.finish()),
            Arc::new(self.value_hist.finish()),
            Arc::new(self.lcp_hist.finish()),
            Arc::new(self.cls_hist.finish()),
            Arc::new(self.inp_hist.finish()),
            Arc::new(self.cid_hll.finish()),
            Arc::new(self.msg_hll.finish()),
            Arc::new(self.min_line.finish()),
            Arc::new(self.min_col.finish()),
            Arc::new(self.last_ts.finish()),
            Arc::new(self.truncated.finish()),
            Arc::new(self.load_sum_ms.finish()),
            Arc::new(self.load_count_w.finish()),
        ];
        RecordBatch::try_new(schema(), arrays).map_err(|_| "rum_summary_batch".into())
    }
}

fn push_opt_bin(builder: &mut BinaryBuilder, bytes: Option<&[u8]>) {
    match bytes {
        Some(b) => builder.append_value(b),
        None => builder.append_null(),
    }
}

fn top_k<K: Ord + Clone, V>(
    map: BTreeMap<K, V>,
    k: usize,
    count_of: impl Fn(&V) -> f64,
) -> (Vec<(K, V)>, bool) {
    let truncated = map.len() > k;
    let mut items: Vec<(K, V)> = map.into_iter().collect();
    items.sort_by(|(ka, va), (kb, vb)| {
        count_of(vb)
            .total_cmp(&count_of(va))
            .then_with(|| ka.cmp(kb))
    });
    items.truncate(k);
    (items, truncated)
}

/// Accumulator that merges `rum_summary` window files (or bundles) into an hour, open-hour or
/// day bundle with the same `flp_rum_summary` schema and version.
pub struct BundleAcc {
    metrics: BTreeMap<(i64, String), MetricAgg>,
    /// Metrics are kept per hour, because a bucket per 5 minutes was too many for the cap.
    hourly_metrics: bool,
    /// Entries were dropped past `MAX_METRIC_ENTRIES` even after collapsing to 1h buckets.
    metrics_truncated: bool,
    vitals_totals: BTreeMap<i64, VitalsTotalAgg>,
    beacons: BTreeMap<(i64, String), Hll>,
    pages: BTreeMap<String, PageAgg>,
    pages_truncated: bool,
    envs: [BTreeMap<String, f64>; 3],
    envs_truncated: [bool; 3],
    errors_totals: BTreeMap<i64, ErrorsTotalAgg>,
    error_rows: BTreeMap<(String, String), ErrorAgg>,
    errors_truncated: bool,
    sampled_unweighted: bool,
    min_sample_rate: f64,
}

impl Default for BundleAcc {
    fn default() -> Self {
        Self {
            metrics: BTreeMap::new(),
            hourly_metrics: false,
            metrics_truncated: false,
            vitals_totals: BTreeMap::new(),
            beacons: BTreeMap::new(),
            pages: BTreeMap::new(),
            pages_truncated: false,
            envs: [BTreeMap::new(), BTreeMap::new(), BTreeMap::new()],
            envs_truncated: [false; 3],
            errors_totals: BTreeMap::new(),
            error_rows: BTreeMap::new(),
            errors_truncated: false,
            sampled_unweighted: false,
            min_sample_rate: 1.0,
        }
    }
}

fn merge_hist_opt(target: &mut Hist, blob: Option<&[u8]>) -> Result<(), String> {
    if let Some(bytes) = blob {
        if !target.merge_bytes(bytes) {
            return Err("rum_summary_hist_invalid".into());
        }
    }
    Ok(())
}

fn merge_hll_opt(target: &mut Hll, blob: Option<&[u8]>) -> Result<(), String> {
    if let Some(bytes) = blob {
        if !target.merge_bytes(bytes) {
            return Err("rum_summary_sketch_invalid".into());
        }
    }
    Ok(())
}

impl BundleAcc {
    pub(super) fn parse_source_meta(
        &mut self,
        meta_kv: Option<&Vec<KeyValue>>,
    ) -> Result<(bool, bool), String> {
        let version = meta_kv.and_then(|kv| {
            kv.iter()
                .find(|entry| entry.key == "flp_rum_summary")
                .and_then(|entry| entry.value.as_deref())
        });
        if !matches!(version, Some("1") | Some(VERSION)) {
            return Err("rum_summary_version_unsupported".into());
        }
        let is_v1 = version == Some("1");
        let weighted_kv = meta_kv.is_some_and(|kv| {
            kv.iter().any(|entry| {
                entry.key == "flp_rum_summary_weighted" && entry.value.as_deref() == Some("1")
            })
        });
        if let Some(raw_sr) = meta_kv.and_then(|kv| {
            kv.iter()
                .find(|entry| entry.key == "flp_rum_summary_min_sample_rate")
                .and_then(|entry| entry.value.as_deref())
        }) {
            if let Ok(parsed) = raw_sr.parse::<f64>() {
                let (sr, _) = canonical_sample_rate(Some(parsed));
                self.min_sample_rate = self.min_sample_rate.min(sr);
            }
        }
        if meta_kv.is_some_and(|kv| {
            kv.iter().any(|entry| {
                entry.key == "flp_rum_summary_metrics_hourly" && entry.value.as_deref() == Some("1")
            })
        }) {
            self.hourly_metrics = true;
        }
        if meta_kv.is_some_and(|kv| {
            kv.iter().any(|entry| {
                entry.key == "flp_rum_summary_metrics_truncated"
                    && entry.value.as_deref() == Some("1")
            })
        }) {
            self.metrics_truncated = true;
        }
        Ok((is_v1, weighted_kv))
    }

    pub(super) fn fold_row_group_reader<R: parquet::file::reader::ChunkReader + 'static>(
        &mut self,
        reader: R,
        metadata: &parquet::arrow::arrow_reader::ArrowReaderMetadata,
        rg_idx: usize,
        is_v1: bool,
        weighted_kv: bool,
    ) -> Result<(), String> {
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, metadata.clone())
            .with_row_groups(vec![rg_idx])
            .build()
            .map_err(|_| "rum_summary_unreadable")?;
        for batch in reader {
            let batch = batch.map_err(|_| "rum_summary_unreadable")?;
            self.fold_batch(&batch, is_v1, weighted_kv)?;
        }
        Ok(())
    }

    /// Folds one `rum_summary` Parquet object (v1 Int64 or v2 Float64) into this accumulator.
    pub fn fold(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        use parquet::arrow::arrow_reader::ArrowReaderMetadata;
        let pq_bytes = Bytes::from(bytes);
        let metadata = ArrowReaderMetadata::load(&pq_bytes, Default::default())
            .map_err(|_| "rum_summary_unreadable")?;
        let (is_v1, weighted_kv) =
            self.parse_source_meta(metadata.metadata().file_metadata().key_value_metadata())?;
        for rg_idx in 0..metadata.metadata().num_row_groups() {
            self.fold_row_group_reader(pq_bytes.clone(), &metadata, rg_idx, is_v1, weighted_kv)?;
        }
        Ok(())
    }

    fn fold_batch(
        &mut self,
        batch: &RecordBatch,
        is_v1: bool,
        weighted_kv: bool,
    ) -> Result<(), String> {
        let kinds = col::<StringArray>(batch, "kind").ok_or("rum_summary_unreadable")?;
        let buckets = col::<TimestampMillisecondArray>(batch, "bucket");
        let keys = col::<StringArray>(batch, "key");
        let counts = NumCol::new(batch, "count");
        let goods = NumCol::new(batch, "good");
        let poors = NumCol::new(batch, "poor");
        let value_hists = col::<BinaryArray>(batch, "value_hist");
        let lcp_hists = col::<BinaryArray>(batch, "lcp_hist");
        let cls_hists = col::<BinaryArray>(batch, "cls_hist");
        let inp_hists = col::<BinaryArray>(batch, "inp_hist");
        let cid_hlls = col::<BinaryArray>(batch, "cid_hll");
        let msg_hlls = col::<BinaryArray>(batch, "msg_hll");
        let min_lines = col::<Int64Array>(batch, "min_line");
        let min_cols = col::<Int64Array>(batch, "min_col");
        let load_sum_ms_col = NumCol::new(batch, "load_sum_ms");
        let load_count_w_col = NumCol::new(batch, "load_count_w");
        let last_ts_col = col::<TimestampMillisecondArray>(batch, "last_ts");
        let truncated = col::<BooleanArray>(batch, "truncated");

        for row in 0..batch.num_rows() {
            if kinds.is_null(row) {
                continue;
            }
            match kinds.value(row) {
                "metric" => {
                    let Some(bucket5) = cell(buckets, row) else {
                        continue;
                    };
                    let Some(metric) = cell(keys, row) else {
                        continue;
                    };
                    self.hourly_metrics |= cell(truncated, row) == Some(true);
                    let entry = self
                        .metrics
                        .entry((bucket5, metric.to_owned()))
                        .or_default();
                    entry.count += counts.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    entry.good += goods.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    entry.poor += poors.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    merge_hist_opt(&mut entry.hist, cell(value_hists, row))?;
                }
                "vitals_total" => {
                    let Some(bucket5) = cell(buckets, row) else {
                        continue;
                    };
                    let entry = self.vitals_totals.entry(bucket5).or_default();
                    entry.count += counts.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    merge_hll_opt(&mut entry.cid_hll, cell(cid_hlls, row))?;
                }
                "beacon" => {
                    let Some(bucket5) = cell(buckets, row) else {
                        continue;
                    };
                    let Some(cat) = cell(keys, row) else {
                        continue;
                    };
                    let entry = self.beacons.entry((bucket5, cat.to_owned())).or_default();
                    merge_hll_opt(entry, cell(cid_hlls, row))?;
                }
                "page" => {
                    let path = cell(keys, row).unwrap_or("/");
                    if cell(truncated, row) == Some(true) {
                        self.pages_truncated = true;
                    }
                    let entry = self.pages.entry(path.to_owned()).or_default();
                    entry.count += counts.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    entry.errors += poors.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    let load_sum = load_sum_ms_col
                        .as_ref()
                        .and_then(|c| c.get(row))
                        .or_else(|| {
                            is_v1
                                .then(|| cell(min_lines, row))
                                .flatten()
                                .map(|v| v as f64 / 1000.0)
                        })
                        .unwrap_or(0.0);
                    let load_cnt = load_count_w_col
                        .as_ref()
                        .and_then(|c| c.get(row))
                        .or_else(|| {
                            is_v1
                                .then(|| cell(min_cols, row))
                                .flatten()
                                .map(|v| v as f64)
                        })
                        .unwrap_or(0.0);
                    entry.load_sum_ms += load_sum;
                    entry.load_count_w += load_cnt;
                    merge_hist_opt(&mut entry.lcp, cell(lcp_hists, row))?;
                    merge_hist_opt(&mut entry.cls, cell(cls_hists, row))?;
                    merge_hist_opt(&mut entry.inp, cell(inp_hists, row))?;
                }
                "env" => {
                    let Some(raw_key) = cell(keys, row) else {
                        continue;
                    };
                    let Ok([dim, val]) = serde_json::from_str::<[String; 2]>(raw_key) else {
                        continue;
                    };
                    let idx = match dim.as_str() {
                        "browser" => 0,
                        "os" => 1,
                        "device" => 2,
                        _ => continue,
                    };
                    if cell(truncated, row) == Some(true) {
                        self.envs_truncated[idx] = true;
                    }
                    *self.envs[idx].entry(val).or_default() +=
                        counts.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                }
                "errors_total" => {
                    let Some(bucket5) = cell(buckets, row) else {
                        continue;
                    };
                    let entry = self.errors_totals.entry(bucket5).or_default();
                    entry.count += counts.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    merge_hll_opt(&mut entry.cid_hll, cell(cid_hlls, row))?;
                    merge_hll_opt(&mut entry.msg_hll, cell(msg_hlls, row))?;
                }
                "error" => {
                    let Some(raw_key) = cell(keys, row) else {
                        continue;
                    };
                    let Ok([message, file]) = serde_json::from_str::<[String; 2]>(raw_key) else {
                        continue;
                    };
                    if cell(truncated, row) == Some(true) {
                        self.errors_truncated = true;
                    }
                    let entry = self.error_rows.entry((message, file)).or_default();
                    entry.count += counts.as_ref().and_then(|c| c.get(row)).unwrap_or(0.0);
                    if let Some(l) = cell(min_lines, row) {
                        entry.min_line = Some(entry.min_line.map_or(l, |cur| cur.min(l)));
                    }
                    if let Some(c) = cell(min_cols, row) {
                        entry.min_col = Some(entry.min_col.map_or(c, |cur| cur.min(c)));
                    }
                    merge_hll_opt(&mut entry.cid_hll, cell(cid_hlls, row))?;
                    if let Some(t) = cell(last_ts_col, row) {
                        entry.last_ts = Some(entry.last_ts.map_or(t, |cur| cur.max(t)));
                    }
                }
                "sampled" if !weighted_kv => {
                    self.sampled_unweighted = true;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Trims every map to its schema cap so folding and resuming from a partial give identical
    /// state and bytes.
    pub fn prune(&mut self) {
        self.hourly_metrics |= self.metrics.len() > MAX_METRIC_ENTRIES;
        if self.hourly_metrics {
            // A day of 5-minute buckets is over the cap with two metrics. Hours lose no request.
            let mut hours = BTreeMap::<(i64, String), MetricAgg>::new();
            for ((bucket, metric), agg) in std::mem::take(&mut self.metrics) {
                let hour = hours
                    .entry((bucket - bucket.rem_euclid(HOUR_MS), metric))
                    .or_default();
                hour.count += agg.count;
                hour.good += agg.good;
                hour.poor += agg.poor;
                hour.hist.merge(&agg.hist);
            }
            self.metrics = hours;
        }
        if self.metrics.len() > MAX_METRIC_ENTRIES {
            let mut items: Vec<((i64, String), MetricAgg)> =
                std::mem::take(&mut self.metrics).into_iter().collect();
            items.sort_by(cmp_metric);
            items.truncate(MAX_METRIC_ENTRIES);
            self.metrics = items.into_iter().collect();
            self.metrics_truncated = true;
        }
        if self.pages.len() > PAGE_K {
            let mut items: Vec<(String, PageAgg)> =
                std::mem::take(&mut self.pages).into_iter().collect();
            items.sort_by(|(ka, va), (kb, vb)| cmp_page(ka, va, kb, vb));
            items.truncate(PAGE_K);
            self.pages = items.into_iter().collect();
            self.pages_truncated = true;
        }
        for idx in 0..3 {
            if self.envs[idx].len() > ENV_K {
                let (kept, trunc) = top_k(std::mem::take(&mut self.envs[idx]), ENV_K, |&c| c);
                self.envs[idx] = kept.into_iter().collect();
                self.envs_truncated[idx] |= trunc;
            }
        }
        if self.error_rows.len() > ERROR_K {
            let (kept, trunc) = top_k(std::mem::take(&mut self.error_rows), ERROR_K, |e| e.count);
            self.error_rows = kept.into_iter().collect();
            self.errors_truncated |= trunc;
        }
    }

    /// Encodes the pruned state as a `rum_summary` Parquet file.
    pub fn write(&self) -> Result<Vec<u8>, String> {
        let mut out = Out::new();

        for ((bucket, metric), agg) in &self.metrics {
            out.kind.append_value("metric");
            out.bucket.append_value(*bucket);
            out.key.append_value(metric);
            out.count.append_value(agg.count);
            out.good.append_value(agg.good);
            out.poor.append_value(agg.poor);
            let blob = agg.hist.to_bytes();
            push_opt_bin(&mut out.value_hist, blob.as_deref());
            out.lcp_hist.append_null();
            out.cls_hist.append_null();
            out.inp_hist.append_null();
            out.cid_hll.append_null();
            out.msg_hll.append_null();
            out.min_line.append_null();
            out.min_col.append_null();
            out.last_ts.append_null();
            // Tells readers and later merges that `bucket` is an hour.
            out.truncated
                .append_option(self.hourly_metrics.then_some(true));
            out.load_sum_ms.append_null();
            out.load_count_w.append_null();
        }

        for (bucket5, agg) in &self.vitals_totals {
            out.kind.append_value("vitals_total");
            out.bucket.append_value(*bucket5);
            out.key.append_null();
            out.count.append_value(agg.count);
            out.good.append_null();
            out.poor.append_null();
            out.value_hist.append_null();
            out.lcp_hist.append_null();
            out.cls_hist.append_null();
            out.inp_hist.append_null();
            out.cid_hll.append_value(agg.cid_hll.to_bytes());
            out.msg_hll.append_null();
            out.min_line.append_null();
            out.min_col.append_null();
            out.last_ts.append_null();
            out.truncated.append_null();
            out.load_sum_ms.append_null();
            out.load_count_w.append_null();
        }

        for ((bucket5, cat), hll) in &self.beacons {
            out.kind.append_value("beacon");
            out.bucket.append_value(*bucket5);
            out.key.append_value(cat);
            out.count.append_null();
            out.good.append_null();
            out.poor.append_null();
            out.value_hist.append_null();
            out.lcp_hist.append_null();
            out.cls_hist.append_null();
            out.inp_hist.append_null();
            out.cid_hll.append_value(hll.to_bytes());
            out.msg_hll.append_null();
            out.min_line.append_null();
            out.min_col.append_null();
            out.last_ts.append_null();
            out.truncated.append_null();
            out.load_sum_ms.append_null();
            out.load_count_w.append_null();
        }

        let pages_truncated = self.pages_truncated || self.pages.len() > PAGE_K;
        let mut pages: Vec<(&String, &PageAgg)> = self.pages.iter().collect();
        pages.sort_by(|(ka, va), (kb, vb)| cmp_page(ka, va, kb, vb));
        pages.truncate(PAGE_K);
        for (path, agg) in pages {
            out.kind.append_value("page");
            out.bucket.append_null();
            out.key.append_value(path);
            out.count.append_value(agg.count);
            out.good.append_null();
            if agg.errors > 0.0 {
                out.poor.append_value(agg.errors);
            } else {
                out.poor.append_null();
            }
            out.value_hist.append_null();
            let lcp = agg.lcp.to_bytes();
            let cls = agg.cls.to_bytes();
            let inp = agg.inp.to_bytes();
            push_opt_bin(&mut out.lcp_hist, lcp.as_deref());
            push_opt_bin(&mut out.cls_hist, cls.as_deref());
            push_opt_bin(&mut out.inp_hist, inp.as_deref());
            out.cid_hll.append_null();
            out.msg_hll.append_null();
            out.min_line.append_null();
            out.min_col.append_null();
            out.last_ts.append_null();
            out.truncated.append_value(pages_truncated);
            if agg.load_count_w > 0.0 {
                out.load_sum_ms.append_value(agg.load_sum_ms);
                out.load_count_w.append_value(agg.load_count_w);
            } else {
                out.load_sum_ms.append_null();
                out.load_count_w.append_null();
            }
        }

        for (idx, dim) in ["browser", "os", "device"].into_iter().enumerate() {
            let map = &self.envs[idx];
            let env_truncated = self.envs_truncated[idx] || map.len() > ENV_K;
            let mut items: Vec<(&String, &f64)> = map.iter().collect();
            items.sort_by(|(ka, va), (kb, vb)| vb.total_cmp(va).then_with(|| ka.cmp(kb)));
            items.truncate(ENV_K);
            for (value, &count) in items {
                let key = serde_json::to_string(&[dim, value.as_str()]).expect("strings serialize");
                out.kind.append_value("env");
                out.bucket.append_null();
                out.key.append_value(&key);
                out.count.append_value(count);
                out.good.append_null();
                out.poor.append_null();
                out.value_hist.append_null();
                out.lcp_hist.append_null();
                out.cls_hist.append_null();
                out.inp_hist.append_null();
                out.cid_hll.append_null();
                out.msg_hll.append_null();
                out.min_line.append_null();
                out.min_col.append_null();
                out.last_ts.append_null();
                out.truncated.append_value(env_truncated);
                out.load_sum_ms.append_null();
                out.load_count_w.append_null();
            }
        }

        for (bucket5, agg) in &self.errors_totals {
            out.kind.append_value("errors_total");
            out.bucket.append_value(*bucket5);
            out.key.append_null();
            out.count.append_value(agg.count);
            out.good.append_null();
            out.poor.append_null();
            out.value_hist.append_null();
            out.lcp_hist.append_null();
            out.cls_hist.append_null();
            out.inp_hist.append_null();
            out.cid_hll.append_value(agg.cid_hll.to_bytes());
            out.msg_hll.append_value(agg.msg_hll.to_bytes());
            out.min_line.append_null();
            out.min_col.append_null();
            out.last_ts.append_null();
            out.truncated.append_null();
            out.load_sum_ms.append_null();
            out.load_count_w.append_null();
        }

        let errors_truncated = self.errors_truncated || self.error_rows.len() > ERROR_K;
        let mut error_items: Vec<(&(String, String), &ErrorAgg)> = self.error_rows.iter().collect();
        error_items
            .sort_by(|(ka, va), (kb, vb)| vb.count.total_cmp(&va.count).then_with(|| ka.cmp(kb)));
        error_items.truncate(ERROR_K);
        for ((message, file), agg) in error_items {
            let key = serde_json::to_string(&[message.as_str(), file.as_str()])
                .expect("strings serialize");
            out.kind.append_value("error");
            out.bucket.append_null();
            out.key.append_value(&key);
            out.count.append_value(agg.count);
            out.good.append_null();
            out.poor.append_null();
            out.value_hist.append_null();
            out.lcp_hist.append_null();
            out.cls_hist.append_null();
            out.inp_hist.append_null();
            out.cid_hll.append_value(agg.cid_hll.to_bytes());
            out.msg_hll.append_null();
            match agg.min_line {
                Some(l) => out.min_line.append_value(l),
                None => out.min_line.append_null(),
            }
            match agg.min_col {
                Some(c) => out.min_col.append_value(c),
                None => out.min_col.append_null(),
            }
            match agg.last_ts {
                Some(t) => out.last_ts.append_value(t),
                None => out.last_ts.append_null(),
            }
            out.truncated.append_value(errors_truncated);
            out.load_sum_ms.append_null();
            out.load_count_w.append_null();
        }

        if self.sampled_unweighted {
            out.kind.append_value("sampled");
            out.bucket.append_null();
            out.key.append_null();
            out.count.append_value(1.0);
            out.good.append_null();
            out.poor.append_null();
            out.value_hist.append_null();
            out.lcp_hist.append_null();
            out.cls_hist.append_null();
            out.inp_hist.append_null();
            out.cid_hll.append_null();
            out.msg_hll.append_null();
            out.min_line.append_null();
            out.min_col.append_null();
            out.last_ts.append_null();
            out.truncated.append_null();
            out.load_sum_ms.append_null();
            out.load_count_w.append_null();
        }

        let batch = out.finish()?;
        let mut metadata = vec![KeyValue::new("flp_rum_summary".into(), VERSION.to_string())];
        if !self.sampled_unweighted {
            metadata.push(KeyValue::new(
                "flp_rum_summary_weighted".into(),
                "1".to_string(),
            ));
        }
        if self.min_sample_rate < 1.0 {
            metadata.push(KeyValue::new(
                "flp_rum_summary_min_sample_rate".into(),
                self.min_sample_rate.to_string(),
            ));
        }
        if self.hourly_metrics {
            metadata.push(KeyValue::new(
                "flp_rum_summary_metrics_hourly".into(),
                "1".to_string(),
            ));
        }
        if self.metrics_truncated {
            metadata.push(KeyValue::new(
                "flp_rum_summary_metrics_truncated".into(),
                "1".to_string(),
            ));
        }
        convert::encode_record_batch(schema(), &batch, metadata)
    }
}

/// Merges RUM window summaries (or bundles) the way `bundle::rum_summary_bundle` does, folding
/// each in order and pruning between sources.
pub fn merge_windows(sources: &[&[u8]]) -> Result<Vec<u8>, String> {
    let mut acc = BundleAcc::default();
    for source in sources {
        acc.fold((*source).to_vec())?;
        acc.prune();
    }
    acc.write()
}

/// Builds the `rum_summary` Parquet bytes for one window `[start, end)` (seconds).
pub fn write_summary(
    vitals: &[&RecordBatch],
    errors: &[&RecordBatch],
    _start: i64,
) -> Result<Vec<u8>, String> {
    let mut acc = BundleAcc::default();

    for batch in vitals {
        let ts = col::<TimestampMillisecondArray>(batch, "timestamp");
        let name = col::<StringArray>(batch, "metric_name");
        let value = col::<Float64Array>(batch, "metric_value");
        let pathname = col::<StringArray>(batch, "pathname");
        let browser = col::<StringArray>(batch, "browser");
        let os = col::<StringArray>(batch, "os");
        let device = col::<StringArray>(batch, "device");
        let cid = col::<StringArray>(batch, "cid");
        let req_id = col::<StringArray>(batch, "req_id");
        let sample_rate = col::<Float64Array>(batch, "sample_rate");

        for row in 0..batch.num_rows() {
            // A resource timing measures one request, not the page view: it is read raw.
            if cell(name, row).is_some_and(|n| n.eq_ignore_ascii_case("ttlb")) {
                continue;
            }
            let Some(row_ts) = cell(ts, row) else {
                continue;
            };
            let (sr, w) = canonical_sample_rate(cell(sample_rate, row));
            if sr < 1.0 {
                acc.min_sample_rate = acc.min_sample_rate.min(sr);
            }
            let bucket5 = row_ts - row_ts.rem_euclid(BUCKET_MS);
            let vt = acc.vitals_totals.entry(bucket5).or_default();
            vt.count += w;
            if let Some(c) = cell(cid, row) {
                vt.cid_hll.add_hash(hll::hash(c));
            }

            let upper = cell(name, row).unwrap_or("").to_ascii_uppercase();
            if let Some(bid) = beacon_id_for_row(cell(req_id, row), cell(cid, row), row_ts) {
                let bh = hll::hash(&bid);
                acc.beacons
                    .entry((bucket5, "all".into()))
                    .or_default()
                    .add_hash(bh);
                acc.beacons
                    .entry((bucket5, "vitals".into()))
                    .or_default()
                    .add_hash(bh);
                let cat = if upper.starts_with("EVENT_") {
                    "interaction"
                } else {
                    "pageview"
                };
                acc.beacons
                    .entry((bucket5, cat.into()))
                    .or_default()
                    .add_hash(bh);
            }
            let val = cell(value, row).filter(|v| v.is_finite());
            let m = acc.metrics.entry((bucket5, upper.clone())).or_default();
            m.count += w;
            if let Some(v) = val {
                let (good_bound, poor_bound) = thresholds(&upper);
                if v <= good_bound {
                    m.good += w;
                }
                if v > poor_bound {
                    m.poor += w;
                }
                m.hist.add_weight(scale_metric(&upper, v), w);
            }

            let path = cell(pathname, row).unwrap_or("/");
            let p = acc.pages.entry(path.to_owned()).or_default();
            p.count += w;
            if let Some(v) = val {
                match upper.as_str() {
                    "LCP" => p.lcp.add_weight(scale_metric("LCP", v), w),
                    "CLS" => p.cls.add_weight(scale_metric("CLS", v), w),
                    "INP" => p.inp.add_weight(scale_metric("INP", v), w),
                    "PAGE_LOAD" => {
                        let clamped = v.clamp(0.0, 1.0e12);
                        p.load_sum_ms += clamped * w;
                        p.load_count_w += w;
                    }
                    _ => {}
                }
            }

            for (idx, col) in [browser, os, device].into_iter().enumerate() {
                let v = cell(col, row).unwrap_or("Unknown");
                *acc.envs[idx].entry(v.to_owned()).or_default() += w;
            }
        }
    }

    for batch in errors {
        let ts = col::<TimestampMillisecondArray>(batch, "timestamp");
        let pathname = col::<StringArray>(batch, "pathname");
        let msg = col::<StringArray>(batch, "error_message");
        let file = col::<StringArray>(batch, "error_file");
        let line = col::<Int32Array>(batch, "error_line");
        let error_col = col::<Int32Array>(batch, "error_col");
        let cid = col::<StringArray>(batch, "cid");
        let req_id = col::<StringArray>(batch, "req_id");
        let sample_rate = col::<Float64Array>(batch, "sample_rate");

        for row in 0..batch.num_rows() {
            let Some(row_ts) = cell(ts, row) else {
                continue;
            };
            let (sr, w) = canonical_sample_rate(cell(sample_rate, row));
            if sr < 1.0 {
                acc.min_sample_rate = acc.min_sample_rate.min(sr);
            }
            let path = cell(pathname, row).filter(|s| !s.is_empty()).unwrap_or("/");
            acc.pages.entry(path.to_owned()).or_default().errors += w;
            let bucket5 = row_ts - row_ts.rem_euclid(BUCKET_MS);
            if let Some(bid) = beacon_id_for_row(cell(req_id, row), cell(cid, row), row_ts) {
                let bh = hll::hash(&bid);
                acc.beacons
                    .entry((bucket5, "all".into()))
                    .or_default()
                    .add_hash(bh);
                acc.beacons
                    .entry((bucket5, "error".into()))
                    .or_default()
                    .add_hash(bh);
            }
            let et = acc.errors_totals.entry(bucket5).or_default();
            et.count += w;
            if let Some(c) = cell(cid, row) {
                et.cid_hll.add_hash(hll::hash(c));
            }
            if let Some(m) = cell(msg, row) {
                et.msg_hll.add_hash(hll::hash(m));
            }

            let err_msg = cell(msg, row).unwrap_or("Unknown Error");
            let err_file = cell(file, row).unwrap_or("");
            let entry = acc
                .error_rows
                .entry((err_msg.to_owned(), err_file.to_owned()))
                .or_default();
            entry.count += w;
            if let Some(l) = cell(line, row) {
                let l = i64::from(l);
                entry.min_line = Some(entry.min_line.map_or(l, |cur| cur.min(l)));
            }
            if let Some(c) = cell(error_col, row) {
                let c = i64::from(c);
                entry.min_col = Some(entry.min_col.map_or(c, |cur| cur.min(c)));
            }
            if let Some(c) = cell(cid, row) {
                entry.cid_hll.add_hash(hll::hash(c));
            }
            entry.last_ts = Some(entry.last_ts.map_or(row_ts, |cur| cur.max(row_ts)));
        }
    }

    acc.prune();
    acc.write()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{Float64Builder, StringBuilder, TimestampMillisecondBuilder};

    fn accessor_batch() -> RecordBatch {
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "s",
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some(""),
                    Some("d"),
                ])),
            ),
            (
                "f",
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    None,
                    Some(f64::NAN),
                    Some(f64::INFINITY),
                ])),
            ),
            (
                "i32",
                Arc::new(Int32Array::from(vec![Some(-3), None, Some(0), Some(9)])),
            ),
            (
                "i64",
                Arc::new(Int64Array::from(vec![Some(-3), None, Some(0), Some(9)])),
            ),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(5),
                    None,
                    Some(0),
                    Some(-1),
                ])),
            ),
            (
                "bin",
                Arc::new(BinaryArray::from(vec![
                    Some(&b"x"[..]),
                    None,
                    Some(&b""[..]),
                    Some(&b"yz"[..]),
                ])),
            ),
            (
                "b",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(false),
                    Some(true),
                ])),
            ),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    }

    #[test]
    fn column_accessors_read_typed_cells_and_skip_nulls() {
        let batch = accessor_batch();
        assert!(
            col::<StringArray>(&batch, "f").is_none()
                && col::<StringArray>(&batch, "missing").is_none()
        );
        assert!(
            col::<Float64Array>(&batch, "s").is_none()
                && col::<Int32Array>(&batch, "i64").is_none()
        );
        assert!(
            col::<TimestampMillisecondArray>(&batch, "i64").is_none()
                && col::<Int64Array>(&batch, "i32").is_none()
        );
        assert!(
            col::<BinaryArray>(&batch, "s").is_none() && col::<BooleanArray>(&batch, "s").is_none()
        );
        let rows = 0..4;
        let s = col::<StringArray>(&batch, "s");
        assert_eq!(
            rows.clone().map(|r| cell(s, r)).collect::<Vec<_>>(),
            [Some("a"), None, Some(""), Some("d")]
        );
        let f = col::<Float64Array>(&batch, "f");
        assert_eq!(
            rows.clone()
                .map(|r| cell(f, r).filter(|v| v.is_finite()))
                .collect::<Vec<_>>(),
            [Some(1.5), None, None, None]
        );
        let i = col::<Int32Array>(&batch, "i32");
        assert_eq!(
            rows.clone().map(|r| cell(i, r)).collect::<Vec<_>>(),
            [Some(-3), None, Some(0), Some(9)]
        );
        let l = col::<Int64Array>(&batch, "i64");
        assert_eq!(
            rows.clone().map(|r| cell(l, r)).collect::<Vec<_>>(),
            [Some(-3), None, Some(0), Some(9)]
        );
        let ts = col::<TimestampMillisecondArray>(&batch, "ts");
        assert_eq!(
            rows.clone().map(|r| cell(ts, r)).collect::<Vec<_>>(),
            [Some(5), None, Some(0), Some(-1)]
        );
        let bin = col::<BinaryArray>(&batch, "bin");
        assert_eq!(
            rows.clone().map(|r| cell(bin, r)).collect::<Vec<_>>(),
            [Some(&b"x"[..]), None, Some(&b""[..]), Some(&b"yz"[..])]
        );
        let b = col::<BooleanArray>(&batch, "b");
        assert_eq!(
            rows.clone().map(|r| cell(b, r)).collect::<Vec<_>>(),
            [Some(true), None, Some(false), Some(true)]
        );
        assert_eq!(cell(None::<&StringArray>, 0), None);
        assert_eq!(cell(None::<&Float64Array>, 0), None);
    }

    fn make_many_metrics_batch(start_s: i64, names: &[(&str, usize)]) -> RecordBatch {
        let mut ts = TimestampMillisecondBuilder::new().with_timezone("UTC");
        let mut name = StringBuilder::new();
        let mut value = Float64Builder::new();
        let mut rating = StringBuilder::new();
        let mut pathname = StringBuilder::new();
        let mut browser = StringBuilder::new();
        let mut os = StringBuilder::new();
        let mut device = StringBuilder::new();
        let mut cid = StringBuilder::new();
        let mut req_id = StringBuilder::new();
        let mut city = StringBuilder::new();
        let mut region = StringBuilder::new();
        let mut country = StringBuilder::new();
        let mut pop = StringBuilder::new();
        let mut tls = StringBuilder::new();
        let mut resource_url = StringBuilder::new();
        let mut asn = StringBuilder::new();
        let mut ttfb = Float64Builder::new();
        let mut sample_rate = Float64Builder::new();

        for &(metric_name, count) in names {
            for _ in 0..count {
                ts.append_value(start_s * 1000);
                name.append_value(metric_name);
                value.append_value(100.0);
                rating.append_value("good");
                pathname.append_value("/");
                browser.append_value("Chrome");
                os.append_value("Linux");
                device.append_value("Desktop");
                cid.append_value("c1");
                req_id.append_null();
                city.append_null();
                region.append_null();
                country.append_value("US");
                pop.append_null();
                tls.append_null();
                resource_url.append_null();
                asn.append_null();
                ttfb.append_null();
                sample_rate.append_value(1.0);
            }
        }

        RecordBatch::try_new(
            super::super::rum::vitals_schema(),
            vec![
                Arc::new(ts.finish()),
                Arc::new(name.finish()),
                Arc::new(value.finish()),
                Arc::new(rating.finish()),
                Arc::new(pathname.finish()),
                Arc::new(browser.finish()),
                Arc::new(os.finish()),
                Arc::new(device.finish()),
                Arc::new(cid.finish()),
                Arc::new(req_id.finish()),
                Arc::new(city.finish()),
                Arc::new(region.finish()),
                Arc::new(country.finish()),
                Arc::new(pop.finish()),
                Arc::new(tls.finish()),
                Arc::new(resource_url.finish()),
                Arc::new(asn.finish()),
                Arc::new(ttfb.finish()),
                Arc::new(sample_rate.finish()),
            ],
        )
        .unwrap()
    }

    #[test]
    fn bundle_acc_caps_metrics_while_retaining_priority_metrics_and_convergence() {
        let start = 1_800_000_000;
        let priority = [
            "LCP",
            "CLS",
            "INP",
            "FCP",
            "TTFB",
            "PAGE_LOAD",
            "PAGEVIEW",
            "LOG",
            "TTLB",
        ];
        let mut entries: Vec<(String, usize)> =
            priority.iter().map(|&p| (p.to_string(), 1)).collect();
        for i in 0..600 {
            entries.push((format!("CUSTOM_{i:04}"), 10 + (i % 5)));
        }
        let refs: Vec<(&str, usize)> = entries.iter().map(|(s, c)| (s.as_str(), *c)).collect();
        let b1 = make_many_metrics_batch(start, &refs[..305]);
        let b2 = make_many_metrics_batch(start, &refs[305..]);

        let bytes = write_summary(&[&b1, &b2], &[], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone()))
            .unwrap()
            .build()
            .unwrap();
        let mut metric_names = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let kinds = col::<StringArray>(&batch, "kind").unwrap();
            let keys = col::<StringArray>(&batch, "key").unwrap();
            for row in 0..batch.num_rows() {
                if kinds.value(row) == "metric" {
                    metric_names.push(keys.value(row).to_string());
                }
            }
        }
        assert!(
            metric_names.len() <= 512,
            "expected <= 512 metrics, got {}",
            metric_names.len()
        );
        for p in priority {
            if p != "TTLB" {
                assert!(
                    metric_names.iter().any(|m| m == p),
                    "priority metric {p} must be retained"
                );
            }
        }

        let mut acc = BundleAcc::default();
        acc.fold(bytes.clone()).unwrap();
        acc.prune();
        assert!(acc.metrics.len() <= MAX_METRIC_ENTRIES);

        // Convergence: folding individual windows + pruning + resuming matches one-shot write_summary.
        let w1 = write_summary(&[&b1], &[], start).unwrap();
        let w2 = write_summary(&[&b2], &[], start).unwrap();
        let merged = merge_windows(&[&w1, &w2]).unwrap();
        assert_eq!(merged, bytes);

        let mut resumed = BundleAcc::default();
        resumed.fold(w1).unwrap();
        resumed.prune();
        let partial = resumed.write().unwrap();
        let mut resumed2 = BundleAcc::default();
        resumed2.fold(partial).unwrap();
        resumed2.fold(w2).unwrap();
        resumed2.prune();
        assert_eq!(resumed2.write().unwrap(), bytes);
    }

    /// `(bucket, metric) -> (count, whether the bucket is an hour)` of a summary's metric rows.
    fn metric_rows(bytes: &[u8]) -> BTreeMap<(i64, String), (f64, bool)> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.to_vec()))
            .unwrap()
            .build()
            .unwrap();
        let mut rows = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            let kinds = col::<StringArray>(&batch, "kind").unwrap();
            for row in (0..batch.num_rows()).filter(|&row| kinds.value(row) == "metric") {
                let bucket = cell(col::<TimestampMillisecondArray>(&batch, "bucket"), row).unwrap();
                let metric = cell(col::<StringArray>(&batch, "key"), row).unwrap();
                let count = cell(col::<Float64Array>(&batch, "count"), row).unwrap();
                let hourly = cell(col::<BooleanArray>(&batch, "truncated"), row) == Some(true);
                rows.insert((bucket, metric.to_owned()), (count, hourly));
            }
        }
        rows
    }

    #[test]
    fn a_day_of_metrics_is_kept_by_hour_instead_of_losing_its_quieter_periods() {
        let start = 1_800_057_600;
        let names = [("LCP", 1), ("CLS", 2), ("INP", 3)];
        let hours: Vec<Vec<u8>> = (0..24)
            .map(|hour| {
                let windows: Vec<RecordBatch> = (0..12)
                    .map(|m| make_many_metrics_batch(start + hour * 3600 + m * 300, &names))
                    .collect();
                let bytes = write_summary(&windows.iter().collect::<Vec<_>>(), &[], start).unwrap();
                let rows = metric_rows(&bytes);
                assert_eq!(rows.len(), 12 * names.len());
                assert!(rows.values().all(|(_, hourly)| !hourly));
                bytes
            })
            .collect();
        let sources: Vec<&[u8]> = hours.iter().map(Vec::as_slice).collect();
        let day = merge_windows(&sources).unwrap();
        let expected = (0..24)
            .flat_map(|hour| {
                names.map(|(name, count)| {
                    let bucket = (start + hour * 3600) * 1000;
                    ((bucket, name.to_owned()), (12.0 * count as f64, true))
                })
            })
            .collect();
        assert_eq!(metric_rows(&day), expected);

        // A merge cut short after any hour, before or past the cap, ends in the same bytes.
        for cut in [3, 20] {
            let partial = merge_windows(&sources[..cut]).unwrap();
            let rest: Vec<&[u8]> = std::iter::once(partial.as_slice())
                .chain(sources[cut..].iter().copied())
                .collect();
            assert_eq!(
                merge_windows(&rest).unwrap(),
                day,
                "resumed after {cut} hours"
            );
        }
    }

    #[test]
    fn write_summary_and_merge_windows_track_distinct_beacon_hlls_across_categories() {
        let start = 1_800_000_000;
        let ts = start * 1000;
        let v_batch = RecordBatch::try_new(
            super::super::rum::vitals_schema(),
            vec![
                Arc::new(
                    TimestampMillisecondArray::from(vec![ts, ts, ts, ts]).with_timezone("UTC"),
                ),
                Arc::new(StringArray::from(vec![
                    "TIME_TO_FIRST_BYTE",
                    "LCP",
                    "EVENT_CLICK",
                    "EVENT_SCROLL",
                ])),
                Arc::new(Float64Array::from(vec![120.0, 1200.0, 10.0, 20.0])),
                Arc::new(StringArray::from(vec!["good", "good", "good", "good"])),
                Arc::new(StringArray::from(vec!["/", "/", "/", "/"])),
                Arc::new(StringArray::from(vec![
                    "Chrome", "Chrome", "Chrome", "Chrome",
                ])),
                Arc::new(StringArray::from(vec!["Linux", "Linux", "Linux", "Linux"])),
                Arc::new(StringArray::from(vec![
                    "Desktop", "Desktop", "Desktop", "Desktop",
                ])),
                Arc::new(StringArray::from(vec!["cid-1", "cid-1", "cid-1", "cid-2"])),
                Arc::new(StringArray::from(vec![
                    Some("req-1"),
                    Some("req-1"),
                    Some("req-1"),
                    Some("req-2"),
                ])),
                Arc::new(StringArray::from(vec![None::<&str>; 4])),
                Arc::new(StringArray::from(vec![None::<&str>; 4])),
                Arc::new(StringArray::from(vec![Some("US"); 4])),
                Arc::new(StringArray::from(vec![None::<&str>; 4])),
                Arc::new(StringArray::from(vec![None::<&str>; 4])),
                Arc::new(StringArray::from(vec![None::<&str>; 4])),
                Arc::new(StringArray::from(vec![None::<&str>; 4])),
                Arc::new(Float64Array::from(vec![None::<f64>; 4])),
                Arc::new(Float64Array::from(vec![1.0, 1.0, 1.0, 1.0])),
            ],
        )
        .unwrap();
        let e_batch = RecordBatch::try_new(
            super::super::rum::errors_schema(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts, ts]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["Boom", "Boom2"])),
                Arc::new(StringArray::from(vec!["app.js", "app.js"])),
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["/", "/"])),
                Arc::new(StringArray::from(vec!["Chrome", "Chrome"])),
                Arc::new(StringArray::from(vec!["Linux", "Linux"])),
                Arc::new(StringArray::from(vec!["Desktop", "Desktop"])),
                Arc::new(StringArray::from(vec!["cid-1", "cid-3"])),
                Arc::new(StringArray::from(vec![Some("req-1"), None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![Some("US"); 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(Float64Array::from(vec![None::<f64>; 2])),
                Arc::new(Float64Array::from(vec![1.0, 1.0])),
            ],
        )
        .unwrap();

        let bytes = write_summary(&[&v_batch], &[&e_batch], start).unwrap();
        let merged = merge_windows(&[&bytes]).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(merged))
            .unwrap()
            .build()
            .unwrap();
        let mut beacon_counts = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            let kinds = col::<StringArray>(&batch, "kind").unwrap();
            let keys = col::<StringArray>(&batch, "key").unwrap();
            let cid_hlls = col::<BinaryArray>(&batch, "cid_hll").unwrap();
            for row in 0..batch.num_rows() {
                if kinds.value(row) == "beacon" {
                    let hll = Hll::from_bytes(cid_hlls.value(row)).unwrap();
                    beacon_counts.insert(keys.value(row).to_string(), hll.count());
                }
            }
        }
        assert_eq!(beacon_counts.get("all").copied(), Some(3));
        assert_eq!(beacon_counts.get("vitals").copied(), Some(2));
        assert_eq!(beacon_counts.get("pageview").copied(), Some(1));
        assert_eq!(beacon_counts.get("interaction").copied(), Some(2));
        assert_eq!(beacon_counts.get("error").copied(), Some(2));
    }

    #[test]
    fn ttlb_case_insensitive_null_ts_dropped_and_hourly_vs_truncated_separate() {
        let start = 1_800_057_600i64;
        let ts = Some(start * 1000 + 1_000);
        let v_batch = RecordBatch::try_new(
            super::super::rum::vitals_schema(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts, None, ts]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["TTLB", "LCP", "INP"])),
                Arc::new(Float64Array::from(vec![100.0, 2000.0, 150.0])),
                Arc::new(StringArray::from(vec!["good"; 3])),
                Arc::new(StringArray::from(vec!["/", "/drop", "/keep"])),
                Arc::new(StringArray::from(vec!["Chrome"; 3])),
                Arc::new(StringArray::from(vec!["Linux"; 3])),
                Arc::new(StringArray::from(vec!["Desktop"; 3])),
                Arc::new(StringArray::from(vec!["c1", "c2", "c3"])),
                Arc::new(StringArray::from(vec![None::<&str>; 3])),
                Arc::new(StringArray::from(vec![None::<&str>; 3])),
                Arc::new(StringArray::from(vec![None::<&str>; 3])),
                Arc::new(StringArray::from(vec![Some("US"); 3])),
                Arc::new(StringArray::from(vec![None::<&str>; 3])),
                Arc::new(StringArray::from(vec![None::<&str>; 3])),
                Arc::new(StringArray::from(vec![None::<&str>; 3])),
                Arc::new(StringArray::from(vec![None::<&str>; 3])),
                Arc::new(Float64Array::from(vec![None::<f64>; 3])),
                Arc::new(Float64Array::from(vec![1.0, 0.5, 1.0])),
            ],
        )
        .unwrap();
        let e_batch = RecordBatch::try_new(
            super::super::rum::errors_schema(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![None]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["DroppedErr"])),
                Arc::new(StringArray::from(vec!["app.js"])),
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["/drop-err"])),
                Arc::new(StringArray::from(vec!["Chrome"])),
                Arc::new(StringArray::from(vec!["Linux"])),
                Arc::new(StringArray::from(vec!["Desktop"])),
                Arc::new(StringArray::from(vec!["c9"])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some("US")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(Float64Array::from(vec![None::<f64>])),
                Arc::new(Float64Array::from(vec![0.5])),
            ],
        )
        .unwrap();
        let bytes = write_summary(&[&v_batch], &[&e_batch], start).unwrap();
        let metrics = metric_rows(&bytes);
        assert_eq!(metrics.len(), 1);
        assert!(metrics.contains_key(&(start * 1000, "INP".to_string())));

        // Verify hourly-without-drop sets metrics_hourly=1 and omits metrics_truncated.
        let names = [("LCP", 1), ("CLS", 2), ("INP", 3)];
        let hours: Vec<Vec<u8>> = (0..24)
            .map(|h| {
                let ws: Vec<RecordBatch> = (0..12)
                    .map(|m| make_many_metrics_batch(start + h * 3600 + m * 300, &names))
                    .collect();
                write_summary(&ws.iter().collect::<Vec<_>>(), &[], start).unwrap()
            })
            .collect();
        let day = merge_windows(&hours.iter().map(Vec::as_slice).collect::<Vec<_>>()).unwrap();
        let kv_of = |data: &[u8]| -> BTreeMap<String, Option<String>> {
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data.to_vec()))
                .unwrap()
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .map(|kv| (kv.key.clone(), kv.value.clone()))
                .collect()
        };
        let day_kv = kv_of(&day);
        assert_eq!(
            day_kv
                .get("flp_rum_summary_metrics_hourly")
                .and_then(|v| v.as_deref()),
            Some("1")
        );
        assert!(!day_kv.contains_key("flp_rum_summary_metrics_truncated"));

        // Verify dropping past MAX_METRIC_ENTRIES even after hourly collapse sets metrics_truncated=1.
        let mut big_acc = BundleAcc::default();
        for i in 0..(MAX_METRIC_ENTRIES + 5) {
            big_acc.metrics.insert(
                (start * 1000, format!("CUSTOM_{i}")),
                MetricAgg {
                    count: 1.0,
                    ..Default::default()
                },
            );
        }
        big_acc.prune();
        let big = big_acc.write().unwrap();
        let big_kv = kv_of(&big);
        assert_eq!(
            big_kv
                .get("flp_rum_summary_metrics_hourly")
                .and_then(|v| v.as_deref()),
            Some("1")
        );
        assert_eq!(
            big_kv
                .get("flp_rum_summary_metrics_truncated")
                .and_then(|v| v.as_deref()),
            Some("1")
        );
    }

    #[test]
    fn v2_weights_sample_rate_keeps_beacons_unweighted_and_dual_reads_v1() {
        let start = 1_800_000_000i64;
        let ts = start * 1000 + 1_000;
        let v_batch = RecordBatch::try_new(
            super::super::rum::vitals_schema(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts, ts]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["PAGE_LOAD", "LCP"])),
                Arc::new(Float64Array::from(vec![2000.0, 1500.0])),
                Arc::new(StringArray::from(vec!["good", "good"])),
                Arc::new(StringArray::from(vec!["/a", "/a"])),
                Arc::new(StringArray::from(vec!["Chrome", "Chrome"])),
                Arc::new(StringArray::from(vec!["Linux", "Linux"])),
                Arc::new(StringArray::from(vec!["Desktop", "Desktop"])),
                Arc::new(StringArray::from(vec!["c1", "c2"])),
                Arc::new(StringArray::from(vec![Some("r1"), Some("r2")])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![Some("US"); 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(StringArray::from(vec![None::<&str>; 2])),
                Arc::new(Float64Array::from(vec![None::<f64>; 2])),
                Arc::new(Float64Array::from(vec![0.5, 0.25])),
            ],
        )
        .unwrap();
        let e_batch = RecordBatch::try_new(
            super::super::rum::errors_schema(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![ts]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["Boom"])),
                Arc::new(StringArray::from(vec!["app.js"])),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![5])),
                Arc::new(StringArray::from(vec!["/a"])),
                Arc::new(StringArray::from(vec!["Chrome"])),
                Arc::new(StringArray::from(vec!["Linux"])),
                Arc::new(StringArray::from(vec!["Desktop"])),
                Arc::new(StringArray::from(vec!["c3"])),
                Arc::new(StringArray::from(vec![Some("r3")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![Some("US")])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(Float64Array::from(vec![None::<f64>])),
                Arc::new(Float64Array::from(vec![0.5])),
            ],
        )
        .unwrap();
        let bytes = write_summary(&[&v_batch], &[&e_batch], start).unwrap();
        let kv_of = |data: &[u8]| -> BTreeMap<String, Option<String>> {
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data.to_vec()))
                .unwrap()
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .map(|kv| (kv.key.clone(), kv.value.clone()))
                .collect()
        };
        let kv = kv_of(&bytes);
        assert_eq!(
            kv.get("flp_rum_summary").and_then(|v| v.as_deref()),
            Some("2")
        );
        assert_eq!(
            kv.get("flp_rum_summary_weighted")
                .and_then(|v| v.as_deref()),
            Some("1")
        );
        assert_eq!(
            kv.get("flp_rum_summary_min_sample_rate")
                .and_then(|v| v.as_deref()),
            Some("0.25")
        );

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone()))
            .unwrap()
            .build()
            .unwrap();
        let mut saw_sampled_row = false;
        let mut vitals_total = 0.0;
        let mut errors_total = 0.0;
        let mut beacon_all = 0u64;
        let mut page_a = (0.0, 0.0, None::<f64>, None::<f64>, true, true);
        let mut err_row = (0.0, None::<i64>, None::<i64>);
        for batch in reader {
            let batch = batch.unwrap();
            let kinds = col::<StringArray>(&batch, "kind").unwrap();
            let keys = col::<StringArray>(&batch, "key");
            let counts = col::<Float64Array>(&batch, "count");
            let poors = col::<Float64Array>(&batch, "poor");
            let min_lines = col::<Int64Array>(&batch, "min_line");
            let min_cols = col::<Int64Array>(&batch, "min_col");
            let load_sum = col::<Float64Array>(&batch, "load_sum_ms");
            let load_cnt = col::<Float64Array>(&batch, "load_count_w");
            let cid_hlls = col::<BinaryArray>(&batch, "cid_hll");
            for i in 0..batch.num_rows() {
                match kinds.value(i) {
                    "sampled" => saw_sampled_row = true,
                    "vitals_total" => vitals_total += cell(counts, i).unwrap_or(0.0),
                    "errors_total" => errors_total += cell(counts, i).unwrap_or(0.0),
                    "beacon" if cell(keys, i) == Some("all") => {
                        beacon_all = Hll::from_bytes(cell(cid_hlls, i).unwrap()).unwrap().count();
                    }
                    "page" if cell(keys, i) == Some("/a") => {
                        page_a = (
                            cell(counts, i).unwrap_or(0.0),
                            cell(poors, i).unwrap_or(0.0),
                            cell(load_sum, i),
                            cell(load_cnt, i),
                            min_lines.is_some_and(|c| c.is_null(i)),
                            min_cols.is_some_and(|c| c.is_null(i)),
                        );
                    }
                    "error" => {
                        err_row = (
                            cell(counts, i).unwrap_or(0.0),
                            cell(min_lines, i),
                            cell(min_cols, i),
                        );
                    }
                    _ => {}
                }
            }
        }
        assert!(!saw_sampled_row);
        assert_eq!(vitals_total, 6.0);
        assert_eq!(errors_total, 2.0);
        assert_eq!(beacon_all, 3);
        assert_eq!(page_a, (6.0, 2.0, Some(4000.0), Some(2.0), true, true));
        assert_eq!(err_row, (2.0, Some(10), Some(5)));

        // Legacy v1 file with kind="sampled" and min_line/min_col page load fallback.
        let v1_schema = Arc::new(Schema::new(vec![
            Field::new("kind", DataType::Utf8, false),
            Field::new(
                "bucket",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("key", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
            Field::new("good", DataType::Int64, true),
            Field::new("poor", DataType::Int64, true),
            Field::new("value_hist", DataType::Binary, true),
            Field::new("lcp_hist", DataType::Binary, true),
            Field::new("cls_hist", DataType::Binary, true),
            Field::new("inp_hist", DataType::Binary, true),
            Field::new("cid_hll", DataType::Binary, true),
            Field::new("msg_hll", DataType::Binary, true),
            Field::new("min_line", DataType::Int64, true),
            Field::new("min_col", DataType::Int64, true),
            Field::new(
                "last_ts",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("truncated", DataType::Boolean, true),
        ]));
        let v1_batch = RecordBatch::try_new(
            v1_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["page", "sampled"])),
                Arc::new(TimestampMillisecondArray::from(vec![None, None]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec![Some("/a"), None])),
                Arc::new(Int64Array::from(vec![Some(1), Some(1)])),
                Arc::new(Int64Array::from(vec![None, None])),
                Arc::new(Int64Array::from(vec![Some(1), None])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
                Arc::new(Int64Array::from(vec![Some(1_500_000), None])),
                Arc::new(Int64Array::from(vec![Some(3), None])),
                Arc::new(TimestampMillisecondArray::from(vec![None, None]).with_timezone("UTC")),
                Arc::new(BooleanArray::from(vec![Some(false), None])),
            ],
        )
        .unwrap();
        let v1_bytes = convert::encode_record_batch(
            v1_schema,
            &v1_batch,
            vec![KeyValue::new("flp_rum_summary".into(), "1".to_string())],
        )
        .unwrap();
        let merged = merge_windows(&[&bytes, &v1_bytes]).unwrap();
        let merged_kv = kv_of(&merged);
        assert_eq!(
            merged_kv.get("flp_rum_summary").and_then(|v| v.as_deref()),
            Some("2")
        );
        assert!(!merged_kv.contains_key("flp_rum_summary_weighted"));
        let mut saw_preserved_sampled = false;
        let mut merged_page_a = (0.0, 0.0, 0.0, 0.0);
        for batch in ParquetRecordBatchReaderBuilder::try_new(Bytes::from(merged))
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let kinds = col::<StringArray>(&batch, "kind").unwrap();
            let keys = col::<StringArray>(&batch, "key");
            let counts = col::<Float64Array>(&batch, "count");
            let poors = col::<Float64Array>(&batch, "poor");
            let load_sum = col::<Float64Array>(&batch, "load_sum_ms");
            let load_cnt = col::<Float64Array>(&batch, "load_count_w");
            for i in 0..batch.num_rows() {
                if kinds.value(i) == "sampled" {
                    saw_sampled_row = true;
                    saw_preserved_sampled = true;
                }
                if kinds.value(i) == "page" && cell(keys, i) == Some("/a") {
                    merged_page_a = (
                        cell(counts, i).unwrap_or(0.0),
                        cell(poors, i).unwrap_or(0.0),
                        cell(load_sum, i).unwrap_or(0.0),
                        cell(load_cnt, i).unwrap_or(0.0),
                    );
                }
            }
        }
        assert!(saw_sampled_row && saw_preserved_sampled);
        assert_eq!(merged_page_a, (7.0, 3.0, 5500.0, 5.0));
    }
}
