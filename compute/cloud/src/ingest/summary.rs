//! Per-window summary Parquet (106 columns), written by the ingest worker next to each window file.
//!
//! One long-format file per window, rows tagged by `bundle`: `time_series`, `overview`,
//! `all_fields` (+ `field_totals`), `all_fields_ip` (only for [`IP_SKETCH_FIELDS`]), `sessions`,
//! `dims`, `series5`, `series1`, `bins`, `assets`, `asset_urls`, `transport`, `origin`, `urls`,
//! `quality`, /security and /fastly-value (`header_ip`, `bot_ua`, `tls_fp`, `value`, `proxy`),
//! /insights and /shielding (`ins_url`, `ins_ip`, `ins_lat`, `ins_asn`, `shield_routes`),
//! `filtered_rollups` (`FilterSlices`), and `sample`. Post-v3 groups write `dim_totals` presence
//! marks, and every metric is an additive sum/count, min/max, histogram, or HLL/ULL sketch.

use super::arrow::{cell, col};
use super::cache_state::{self, CacheState, Outcome};
use super::convert::{self, FastMap};
use super::hist::{self, Hist};
use arrow_array::{
    builder::{
        BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
        TimestampMillisecondBuilder,
    },
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::file::metadata::KeyValue;
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
};

pub const SUMMARY_VERSION: &str = "3";
/// Values kept per field per window in `all_fields`.
pub const TOP_K: usize = 2000;
/// Values per field that also get an IP-spread sketch (fla's hourly `TOP_K`).
pub const IP_TOP_K: usize = 500;
/// fla's `IP_SAMPLE_CAP`: `sample_capped` is set at or above this many distinct IPs.
pub const IP_SAMPLE_CAP: u64 = 5000;
pub const SESSION_K: usize = 2000;
pub const DIM_K: usize = 2000;
pub const URL_K: usize = 4000;
pub const SLOW_URL_RESERVE: usize = 256;
pub const INS_URL_K: usize = 500;
pub const INS_IP_K: usize = 500;
pub const INS_ASN_K: usize = 500;
pub const ASSET_URL_K: usize = 500;
pub const SHIELD_ROUTE_K: usize = 500;
pub(super) const ASSET_RULE_VERSION: u8 = 2;
pub(super) const METRO_CITY: &str = "metro_city";
/// ASNs kept in `series5` per window and hour bundle: 4x the 30 a day bundle writes.
pub const SERIES_ASN_K: usize = 120;
/// Cities kept in `series5` per window and hour bundle (the /network map): 4x the 50 a day
/// bundle writes.
pub const SERIES_CITY_K: usize = 200;
/// `sample` rows per window and bundle.
pub const SAMPLE_K: usize = 300;
/// `header_ip` IPs kept per window and bundle by largest request header: max-merged, the top 10
/// /security shows stay exact.
pub const HEADER_IP_K: usize = 100;
/// `tls_fp` fingerprints and `[fingerprint, country]` pairs kept per window and bundle
/// (/security threat intel shows 50 fingerprints).
pub const TLS_FP_K: usize = 500;
/// `value` bot names, WAF signals and Image Optimizer format pairs kept per window and bundle
/// (/fastly-value shows 20 of each).
pub const VALUE_TOP_K: usize = 200;
/// The `all_fields` field of /security bot efficiency's referral stems (see [`ref_stem`]).
pub const REF_STEM: &str = "_ref_stem";
/// The fields whose `all_fields_ip` distinct-IP sketches a page reads: /security's TLS
/// fingerprints, cipher breakdown, bot efficiency's referral stems, and /insights JA4/JA3.
const DEFAULT_IP_SKETCH_FIELDS: &[&str] =
    &["tls_ciphers_sha", "tls_cipher", REF_STEM, "ja4", "ja3"];

/// Reads `ip_sketch_fields` from `catalog.json` when present, falling back to [`DEFAULT_IP_SKETCH_FIELDS`].
pub fn ip_sketch_fields() -> &'static [&'static str] {
    static IP_SKETCH: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
    IP_SKETCH
        .get_or_init(|| {
            let items: Vec<&'static str> = crate::catalog::data()["ip_sketch_fields"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str())
                .collect();
            if items.is_empty() {
                DEFAULT_IP_SKETCH_FIELDS.to_vec()
            } else {
                items
            }
        })
        .as_slice()
}

/// `series5` and `bins` bucket width in windows and hour bundles; day bundles use an hour.
pub const SERIES_STEP_MS: i64 = 300_000;
/// The step of the `series1` rows: /origin's series below five-minute buckets.
pub const MINUTE_MS: i64 = 60_000;
pub use super::hll::{P as HLL_P, VERSION as HLL_VERSION};

/// Dashboard card fields (`frontend/lib/cloud-engine/dashboard/summaries.ts` `CARD_FIELDS`) plus
/// origin fields (`oip`, `ost`).
const DEFAULT_FIELDS: &[&str] = &[
    "ip",
    "asn",
    "host",
    "url",
    "method",
    "status",
    "cache",
    "proto",
    "ua",
    "referer",
    "resp_header_content_encoding",
    "ttl",
    "age",
    "hits",
    "digest",
    "city",
    "region",
    "country",
    "metro",
    "transport",
    "c_speed",
    "c_type",
    "pop",
    "backend",
    "edge",
    "server_region",
    "tls",
    "is_ipv6",
    "conn_requests",
    "waf_sig_ind",
    "edge_score_reason_ind",
    "waf",
    "waf_resp",
    "waf_ms",
    "p_type",
    "p_desc",
    "ja3",
    "ja4",
    "tls_ciphers_sha",
    "tls_cipher",
    "io_input_format",
    "io_output_format",
    "oip",
    "ost",
];

fn fields_from_catalog(catalog: &serde_json::Value) -> Vec<&str> {
    let recipes = &catalog["categorical_rollups"];
    let mut fields: Vec<&str> = catalog["summary_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|value| value.as_str())
        .filter(|field| recipes.get(*field).is_none())
        .collect();
    if fields.is_empty() && catalog.get("categorical_rollups").is_none() {
        return DEFAULT_FIELDS.to_vec();
    }
    let sources = catalog["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut declared: Vec<_> = recipes
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(field, recipe)| {
            // Unknown options can change count semantics, even under the same version.
            recipe.as_object().is_some_and(|options| options.len() == 6)
                && recipe["version"] == 1
                && recipe["kind"] == "categorical_count"
                && recipe["empty"] == "include"
                && recipe["nulls"] == "omit"
                && recipe["coverage"] == "all_source_markers_v1"
                && sources.iter().any(|source| {
                    source["id"] == field.as_str()
                        && source["duckdb_type"] == "VARCHAR"
                        && source["vcl"].is_string()
                        && source["wire_slot"].as_u64().is_some_and(|slot| {
                            slot < crate::catalog::source_marker_complete_probability_v2_bit()
                                as u64
                        })
                })
        })
        .filter_map(|(field, recipe)| {
            let position = usize::try_from(recipe["position"].as_u64()?).ok()?;
            Some((position, field.as_str()))
        })
        .collect();
    declared.sort_unstable_by_key(|(position, _)| *position);
    for (position, field) in declared {
        if position <= fields.len() {
            fields.insert(position, field);
        }
    }
    fields
}

pub(super) fn declared_rollup(field: &str) -> bool {
    crate::catalog::data()["categorical_rollups"]
        .get(field)
        .is_some()
}

/// Resolves the generated count recipes once, preserving legacy catalog fallback and field order.
pub fn fields() -> &'static [&'static str] {
    static SUMMARY_FIELDS: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
    SUMMARY_FIELDS
        .get_or_init(|| fields_from_catalog(crate::catalog::data()))
        .as_slice()
}

/// `country`, `asn`, `city` and `proto` use the /network keys (a null is `Unknown`, `0` or
/// `Other`; `city` is the JSON `[country, city]`); the others skip null and ''.
pub const DIMS: &[&str] = &[
    "pop", "oip", "edge", "backend", "country", "region", "asn", "city", "proto",
];

/// Low-cardinality single-field filter dimensions written into `filtered_rollups`.
pub const FILTERED_ROLLUP_FIELDS: [&str; 8] = [
    "status",
    "cache",
    "pop",
    "country",
    "proto",
    "method",
    "content_type",
    "edge",
];

const fn filtered_rollup_index(target: &str) -> usize {
    let mut i = 0;
    while i < FILTERED_ROLLUP_FIELDS.len() {
        let candidate = FILTERED_ROLLUP_FIELDS[i].as_bytes();
        let wanted = target.as_bytes();
        if candidate.len() == wanted.len() {
            let mut j = 0;
            let mut eq = true;
            while j < candidate.len() {
                if candidate[j] != wanted[j] {
                    eq = false;
                    break;
                }
                j += 1;
            }
            if eq {
                return i;
            }
        }
        i += 1;
    }
    panic!("FILTERED_ROLLUP_FIELDS missing required entry")
}

const CONTENT_TYPE_ROLLUP_IDX: usize = filtered_rollup_index("content_type");

/// Card fields whose dashboard rollups are also written per value, conditional on it: a
/// `pivot_totals` row per field, then per kept value `slice_overview` (requests, IP sketch),
/// `slice_ts` (the `time_series` columns per minute), `slice_totals` and `slice_fields` (the
/// `field_totals` and `all_fields` of the rows with that value). A dashboard filtered on a pivot
/// sums the matching slices instead of reading raw rows. Single-valued fields only: each row is
/// in at most one slice.
pub const PIVOT_FIELDS: [&str; 1] = ["status"];

/// Values sliced per pivot field, by rows desc then value asc; rows of the others are in no slice
/// and `pivot_totals.truncated` is set.
pub const PIVOT_K: usize = 64;

const _: () = assert!(
    PIVOT_FIELDS.len() == 1 && matches!(PIVOT_FIELDS[0].as_bytes(), b"status"),
    "PIVOT_FIELDS must remain a subset of FILTERED_ROLLUP_FIELDS"
);

pub fn filtered_rollup_cap(field: &str) -> usize {
    match field {
        "status" => 64,
        "cache" | "proto" | "method" => 16,
        "pop" => 200,
        "country" => 250,
        "content_type" => 100,
        "edge" => 2,
        _ => 16,
    }
}

/// `{scope}processed/summary/{table}/`: a tree apart from the window files, so their readers'
/// LIST caps and `window=` parsing never see summaries.
pub fn summary_prefix(scope: &str, table: &str) -> String {
    format!("{scope}processed/summary/{table}/")
}

pub fn summary_key(prefix: &str, start: i64, end: i64, run_id: &str, rows: u64) -> String {
    format!(
        "{prefix}{}summary={start}-{end}-{run_id}-n{rows}.parquet",
        super::hour_dir(start)
    )
}

pub use super::hll::{hash as hll_hash, Hll};

#[derive(Clone, Copy)]
pub(super) enum Ty {
    Utf8,
    I64,
    F64,
    Bool,
    Ts,
    Bin,
}

macro_rules! columns {
    ($($variant:ident = ($name:literal, $ty:ident)),+ $(,)?) => {
        #[derive(Clone, Copy)]
        #[repr(usize)]
        pub(super) enum C { $($variant),+ }
        pub(super) const COLS: &[(&str, Ty)] = &[$(($name, Ty::$ty)),+];
    };
}

columns! {
    Bundle = ("bundle", Utf8),
    Bucket = ("bucket", Ts),
    FieldName = ("field", Utf8),
    Value = ("value", Utf8),
    Count = ("count", I64),
    Truncated = ("truncated", Bool),
    Requests = ("requests", I64),
    Status4xx = ("status_4xx", I64),
    Status5xx = ("status_5xx", I64),
    Hits = ("hits", I64),
    CacheTotal = ("cache_total", I64),
    RespBytesSum = ("resp_bytes_sum", I64),
    TtfbSum = ("ttfb_sum", F64),
    TtfbCount = ("ttfb_count", I64),
    HitRequests = ("hit_requests", I64),
    MissRequests = ("miss_requests", I64),
    PassRequests = ("pass_requests", I64),
    SynthRequests = ("synth_requests", I64),
    OriginRequests = ("origin_requests", I64),
    BandwidthSaved = ("bandwidth_saved_bytes", I64),
    TotalBandwidth = ("total_bandwidth_bytes", I64),
    ShieldHits = ("shield_hit_requests", I64),
    ShieldTotal = ("shield_total_requests", I64),
    ThreatsBlocked = ("threats_blocked", I64),
    HitElapsedSum = ("hit_elapsed_sum", F64),
    HitElapsedCount = ("hit_elapsed_count", I64),
    MissElapsedSum = ("miss_elapsed_sum", F64),
    MissElapsedCount = ("miss_elapsed_count", I64),
    HitTtfbSum = ("hit_ttfb_sum", F64),
    HitTtfbCount = ("hit_ttfb_count", I64),
    MissTtfbSum = ("miss_ttfb_sum", F64),
    MissTtfbCount = ("miss_ttfb_count", I64),
    WaterfallCount = ("waterfall_count", I64),
    WaterfallFirstByteCount = ("waterfall_first_byte_count", I64),
    WaterfallLastByteCount = ("waterfall_last_byte_count", I64),
    EdgeProcessingSum = ("edge_processing_sum", F64),
    OriginWaitSum = ("origin_wait_sum", F64),
    OriginDownloadSum = ("origin_download_sum", F64),
    ClientDownloadSum = ("client_download_sum", F64),
    IpSketch = ("ip_sketch", Bin),
    IpCountObserved = ("ip_count_observed", I64),
    SampleCapped = ("sample_capped", Bool),
    Ip = ("ip", Utf8),
    Ja4 = ("ja4", Utf8),
    FirstTs = ("first_ts", Ts),
    LastTs = ("last_ts", Ts),
    ReqCount = ("req_count", I64),
    Country = ("country", Utf8),
    Asn = ("asn", I64),
    Reqs4xx = ("reqs_4xx", I64),
    Reqs5xx = ("reqs_5xx", I64),
    TotalBytes = ("total_bytes", I64),
    RttSum = ("rtt_sum", I64),
    RttCount = ("rtt_count", I64),
    EdgeCount = ("edge_count", I64),
    ShieldCount = ("shield_count", I64),
    UaMin = ("ua_min", Utf8),
    EdgeSidMax = ("edge_sid_max", Utf8),
    CmcdCount = ("cmcd_count", I64),
    Errors = ("errors", I64),
    CacheHits = ("cache_hits", I64),
    LatUsSum = ("lat_us_sum", F64),
    LatUsCount = ("lat_us_count", I64),
    Ost5xxCount = ("ost_5xx_count", I64),
    OstTotalCount = ("ost_total_count", I64),
    PlossSum = ("ploss_sum", F64),
    PlossCount = ("ploss_count", I64),
    TtfbHist = ("ttfb_hist", Bin),
    ElapsedHist = ("elapsed_hist", Bin),
    RttHist = ("rtt_hist", Bin),
    OttfbHist = ("ottfb_hist", Bin),
    OttlbHist = ("ottlb_hist", Bin),
    Label = ("label", Utf8),
    CwndSum = ("cwnd_sum", F64),
    CwndCount = ("cwnd_count", I64),
    RttvarSum = ("rttvar_sum", F64),
    RttvarCount = ("rttvar_count", I64),
    RetransSum = ("retrans_sum", F64),
    RetransCount = ("retrans_count", I64),
    LatSum = ("lat_sum", F64),
    LonSum = ("lon_sum", F64),
    GeoCount = ("geo_count", I64),
    SampleKey = ("sample_key", I64),
    ElapsedUs = ("elapsed_us", I64),
    OttfbUs = ("ottfb_us", I64),
    DeliveryRateSum = ("delivery_rate_sum", F64),
    DeliveryRateCount = ("delivery_rate_count", I64),
    ElapsedSum = ("elapsed_sum", F64),
    ElapsedCount = ("elapsed_count", I64),
    ObytesHist = ("obytes_hist", Bin),
    OverheadHist = ("overhead_hist", Bin),
    ThroughputSum = ("throughput_sum", F64),
    ThroughputCount = ("throughput_count", I64),
    ValueMax = ("value_max", I64),
    IoInSum = ("io_in_sum", I64),
    IoOutSum = ("io_out_sum", I64),
    RatioSum = ("ratio_sum", F64),
    RatioCount = ("ratio_count", I64),
    RttMin = ("rtt_min", F64),
    TcpRtt = ("tcp_rtt", F64),
    Pop = ("pop", Utf8),
    StatusMin = ("status_min", I64),
    TtlSum = ("ttl_sum", F64),
    Pivot = ("pivot", Utf8),
    PivotValue = ("pivot_value", Utf8),
    AuthAttempts = ("auth_attempts", I64),
    IpTotalReqs = ("ip_total_reqs", I64),
    AuthPathSketch = ("auth_path_sketch", Bin),
    NotFoundPathSketch = ("not_found_path_sketch", Bin),
    CacheStateV2Requests = ("cache_state_v2_requests", I64),
    ErrorRequests = ("error_requests", I64),
}

/// The histogram columns, in [`Lat`] order.
pub(super) const HIST_COLS: [C; 5] = [
    C::TtfbHist,
    C::ElapsedHist,
    C::RttHist,
    C::OttfbHist,
    C::OttlbHist,
];
/// The latencies `dims` keep (no elapsed): indexes into [`HIST_COLS`].
const DIM_HISTS: [usize; 4] = [0, 2, 3, 4];

pub fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(
                COLS.iter()
                    .map(|(name, ty)| {
                        let data_type = match ty {
                            Ty::Utf8 => DataType::Utf8,
                            Ty::I64 => DataType::Int64,
                            Ty::F64 => DataType::Float64,
                            Ty::Bool => DataType::Boolean,
                            Ty::Ts => {
                                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
                            }
                            Ty::Bin => DataType::Binary,
                        };
                        Field::new(*name, data_type, *name != "bundle")
                    })
                    .collect::<Vec<_>>(),
            ))
        })
        .clone()
}

#[derive(Clone, Copy, Default)]
pub(super) enum V<'a> {
    #[default]
    Null,
    S(&'a str),
    I(i64),
    F(f64),
    B(bool),
    Bin(&'a [u8]),
}

enum Col {
    Utf8(StringBuilder),
    I64(Int64Builder),
    F64(Float64Builder),
    Bool(BooleanBuilder),
    Ts(TimestampMillisecondBuilder),
    Bin(BinaryBuilder),
}

pub(super) struct Out {
    cols: Vec<Col>,
    /// Each column's length; a column behind `rows` owes nulls, appended in one run before its
    /// next value or at finish.
    lens: [usize; NCOLS],
    rows: usize,
}

const _: () = assert!(NCOLS <= 128, "Out::push tracks columns in a u128");

impl Col {
    fn append_nulls(&mut self, n: usize) {
        match self {
            Col::Utf8(b) => b.append_nulls(n),
            Col::I64(b) => b.append_nulls(n),
            Col::F64(b) => b.append_nulls(n),
            Col::Bool(b) => b.append_nulls(n),
            Col::Ts(b) => b.append_nulls(n),
            Col::Bin(b) => b.append_nulls(n),
        }
    }
}

const NCOLS: usize = COLS.len();

impl Out {
    pub(super) fn new() -> Self {
        Self {
            cols: COLS
                .iter()
                .map(|(_, ty)| match ty {
                    Ty::Utf8 => Col::Utf8(StringBuilder::new()),
                    Ty::I64 => Col::I64(Int64Builder::new()),
                    Ty::F64 => Col::F64(Float64Builder::new()),
                    Ty::Bool => Col::Bool(BooleanBuilder::new()),
                    Ty::Ts => Col::Ts(TimestampMillisecondBuilder::new().with_timezone("UTC")),
                    Ty::Bin => Col::Bin(BinaryBuilder::new()),
                })
                .collect(),
            lens: [0; NCOLS],
            rows: 0,
        }
    }

    /// Appends one row; a column given twice keeps its last value, and a missing or mistyped value
    /// is null.
    pub(super) fn push(&mut self, values: &[(C, V<'_>)]) {
        let mut seen = 0u128;
        for &(c, value) in values.iter().rev() {
            let c = c as usize;
            if seen & (1 << c) != 0 {
                continue;
            }
            seen |= 1 << c;
            let owed = self.rows - self.lens[c];
            let pushed = match (&mut self.cols[c], value) {
                (Col::Utf8(b), V::S(s)) => {
                    b.append_nulls(owed);
                    b.append_value(s);
                    true
                }
                (Col::I64(b), V::I(i)) => {
                    b.append_nulls(owed);
                    b.append_value(i);
                    true
                }
                (Col::F64(b), V::F(f)) => {
                    b.append_nulls(owed);
                    b.append_value(f);
                    true
                }
                (Col::Bool(b), V::B(x)) => {
                    b.append_nulls(owed);
                    b.append_value(x);
                    true
                }
                (Col::Ts(b), V::I(i)) => {
                    b.append_nulls(owed);
                    b.append_value(i);
                    true
                }
                (Col::Bin(b), V::Bin(x)) => {
                    b.append_nulls(owed);
                    b.append_value(x);
                    true
                }
                _ => false,
            };
            if pushed {
                self.lens[c] = self.rows + 1;
            }
        }
        self.rows += 1;
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub(super) fn len(&self) -> usize {
        self.rows
    }

    pub(super) fn finish(mut self) -> Result<RecordBatch, String> {
        for (col, len) in self.cols.iter_mut().zip(self.lens) {
            col.append_nulls(self.rows - len);
        }
        let arrays: Vec<ArrayRef> = self
            .cols
            .into_iter()
            .map(|col| -> ArrayRef {
                match col {
                    Col::Utf8(mut b) => Arc::new(b.finish()),
                    Col::I64(mut b) => Arc::new(b.finish()),
                    Col::F64(mut b) => Arc::new(b.finish()),
                    Col::Bool(mut b) => Arc::new(b.finish()),
                    Col::Ts(mut b) => Arc::new(b.finish()),
                    Col::Bin(mut b) => Arc::new(b.finish()),
                }
            })
            .collect();
        RecordBatch::try_new(schema(), arrays).map_err(|_| "summary_batch".into())
    }
}

const NO_IP: u32 = u32::MAX;

/// Window-wide dictionary of distinct IP hashes (`u64`) mapped to dense `u32` IDs and their
/// precomputed HLL sparse entries, avoiding repeated MD5 hashing and 8-byte sorting across
/// the 42 `all_fields` passes.
#[derive(Default)]
struct IpTable<'a> {
    by_str: FastMap<&'a str, u32>,
    by_hash: FastMap<u64, u32>,
    entries: Vec<u32>,
}

impl<'a> IpTable<'a> {
    fn intern(&mut self, ip: &'a str) -> u32 {
        if let Some(&id) = self.by_str.get(ip) {
            return id;
        }
        let h = hll_hash(ip);
        let id = *self.by_hash.entry(h).or_insert_with(|| {
            let next = self.entries.len() as u32;
            self.entries.push(super::hll::entry(h));
            next
        });
        self.by_str.insert(ip, id);
        id
    }

    fn sketch_all(&self) -> (Hll, u64) {
        (
            Hll::from_entries(self.entries.clone()),
            self.entries.len() as u64,
        )
    }
}

/// The columns one batch contributes to the summary.
struct Rows<'a> {
    ts: &'a TimestampMillisecondArray,
    live_rows: Vec<usize>,
    sample_prob: Option<&'a Float64Array>,
    ip: Option<&'a StringArray>,
    ip_id: Vec<u32>,
    status: Option<&'a Int64Array>,
    cache: Option<&'a StringArray>,
    resp_bytes: Option<&'a Int64Array>,
    ttfb: Option<&'a Float64Array>,
    elapsed: Option<&'a Int64Array>,
    ottfb: Option<&'a Int64Array>,
    ottlb: Option<&'a Int64Array>,
    waf: Option<&'a BooleanArray>,
    waf_resp: Option<&'a Int64Array>,
    ja4: Option<&'a StringArray>,
    country: Option<&'a StringArray>,
    asn: Option<&'a Int64Array>,
    tcp_rtt: Option<&'a Int64Array>,
    edge: Option<&'a BooleanArray>,
    ua: Option<&'a StringArray>,
    ost: Option<&'a Int64Array>,
    net: NetCols<'a>,
    batch: &'a RecordBatch,
}

impl<'a> Rows<'a> {
    fn new(batch: &'a RecordBatch, ip_table: &mut IpTable<'a>) -> Option<Self> {
        let ts: &TimestampMillisecondArray = col(batch, "timestamp")?;
        let live_rows: Vec<usize> = (0..ts.len()).filter(|&i| ts.is_valid(i)).collect();
        let ip: Option<&StringArray> = col(batch, "ip");
        let mut ip_id = vec![NO_IP; batch.num_rows()];
        if let Some(ip_arr) = ip {
            for &i in &live_rows {
                if ip_arr.is_valid(i) {
                    ip_id[i] = ip_table.intern(ip_arr.value(i));
                }
            }
        }
        Some(Self {
            ts,
            live_rows,
            sample_prob: col(batch, "sample_prob"),
            ip,
            ip_id,
            status: col(batch, "status"),
            cache: col(batch, "cache"),
            resp_bytes: col(batch, "resp_bytes"),
            ttfb: col(batch, "ttfb"),
            elapsed: col(batch, "elapsed"),
            ottfb: col(batch, "ottfb"),
            ottlb: col(batch, "ottlb"),
            waf: col(batch, "waf"),
            waf_resp: col(batch, "waf_resp"),
            ja4: col(batch, "ja4"),
            country: col(batch, "country"),
            asn: col(batch, "asn"),
            tcp_rtt: col(batch, "tcp_rtt"),
            edge: col(batch, "edge"),
            ua: col(batch, "ua"),
            ost: col(batch, "ost"),
            net: NetCols::new(batch),
            batch,
        })
    }

    #[inline]
    fn row_weight(&self, i: usize) -> usize {
        let prob = self
            .sample_prob
            .filter(|a| a.is_valid(i))
            .map(|a| a.value(i))
            .unwrap_or(1.0);
        if !prob.is_finite() || prob <= 0.0 || prob >= 1.0 {
            1
        } else {
            (1.0 / prob.clamp(0.01, 1.0)).round().max(1.0) as usize
        }
    }

    /// Rows fla's `WHERE timestamp >= start AND timestamp < end` keeps: a null timestamp is out.
    #[inline]
    fn live(&self) -> impl Iterator<Item = usize> + '_ {
        self.live_rows
            .iter()
            .copied()
            .flat_map(|i| std::iter::repeat_n(i, self.row_weight(i)))
    }
}

/// A grouped value. Strings borrow from the batch; numbers and booleans render at write time.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Key<'a> {
    S(&'a str),
    I(i64),
    B(bool),
    /// `f64` bits, with -0.0 stored as 0.0.
    F(u64),
}

impl<'a> Key<'a> {
    fn render(&self) -> Cow<'a, str> {
        match self {
            Key::S(s) => Cow::Borrowed(s),
            Key::I(i) => Cow::Owned(i.to_string()),
            Key::B(b) => Cow::Owned(b.to_string()),
            Key::F(bits) => Cow::Owned(f64::from_bits(*bits).to_string()),
        }
    }
}

/// Sorts `items` by `order` and keeps the first `keep`, sorting only those.
fn rank<T>(items: &mut Vec<T>, order: impl Fn(&T, &T) -> std::cmp::Ordering, keep: usize) {
    if keep == 0 {
        items.clear();
        return;
    }
    if items.len() > keep {
        items.select_nth_unstable_by(keep - 1, &order);
        items.truncate(keep);
    }
    items.sort_unstable_by(order);
}

/// The `keep` most counted values, ties by rendered value ascending.
/// Drains `map`, which keeps its capacity for the next field.
fn top<'a, T>(
    map: &mut FastMap<Key<'a>, T>,
    count: impl Fn(&T) -> i64,
    keep: usize,
) -> Vec<(Cow<'a, str>, T)> {
    let mut ranked: Vec<_> = map.drain().map(|(k, v)| (k.render(), v)).collect();
    rank(
        &mut ranked,
        |a, b| count(&b.1).cmp(&count(&a.1)).then_with(|| a.0.cmp(&b.0)),
        keep,
    );
    ranked
}

pub(super) fn effective_virtual_csv_columns(catalog: &serde_json::Value) -> BTreeMap<&str, &str> {
    let mut sources = BTreeMap::from([
        ("waf_sig_ind", "waf_sig"),
        ("edge_score_reason_ind", "edge_score_reason"),
    ]);
    if let Some(columns) = catalog["virtual_csv_columns"].as_object() {
        sources.extend(
            columns
                .iter()
                .filter_map(|(field, source)| Some((field.as_str(), source.as_str()?))),
        );
    }
    sources
}

fn virtual_csv_source(field: &str) -> Option<&'static str> {
    static SOURCES: std::sync::OnceLock<BTreeMap<&'static str, &'static str>> =
        std::sync::OnceLock::new();
    SOURCES
        .get_or_init(|| effective_virtual_csv_columns(crate::catalog::data()))
        .get(field)
        .copied()
}

/// One column resolved and downcast once per batch outside the row loop. All-null columns resolve
/// to `None` so callers skip scanning the batch entirely.
#[derive(Clone, Copy)]
enum FieldCol<'a> {
    CsvSplit(&'a StringArray),
    S(&'a StringArray),
    I(&'a Int64Array),
    B(&'a BooleanArray),
    F(&'a Float64Array),
}

impl<'a> FieldCol<'a> {
    fn resolve(batch: &'a RecordBatch, field: &str) -> Option<Self> {
        if let Some(source) = virtual_csv_source(field) {
            let a = col::<StringArray>(batch, source)?;
            return (a.null_count() < a.len()).then_some(Self::CsvSplit(a));
        }
        let array = batch.column_by_name(field)?;
        if array.null_count() >= array.len() {
            return None;
        }
        let any = array.as_any();
        if let Some(a) = any.downcast_ref::<StringArray>() {
            Some(Self::S(a))
        } else if let Some(a) = any.downcast_ref::<Int64Array>() {
            Some(Self::I(a))
        } else if let Some(a) = any.downcast_ref::<BooleanArray>() {
            Some(Self::B(a))
        } else {
            any.downcast_ref::<Float64Array>().map(Self::F)
        }
    }

    /// Emits each key of row `i` as the dashboard counts them: NULL is skipped, '' is kept unless
    /// `skip_empty` (fla's dims), and floats keep their exact value (`f64` Display, which
    /// round-trips). `waf_sig_ind` is `waf_sig` split on ',' and trimmed, without empty tokens.
    #[inline]
    fn for_each_key(&self, i: usize, skip_empty: bool, mut on_key: impl FnMut(Key<'a>)) {
        match self {
            Self::CsvSplit(a) => {
                if a.is_valid(i) {
                    for s in a
                        .value(i)
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        on_key(Key::S(s));
                    }
                }
            }
            Self::S(a) => {
                if a.is_valid(i) {
                    let s = a.value(i);
                    if !(skip_empty && s.is_empty()) {
                        on_key(Key::S(s));
                    }
                }
            }
            Self::I(a) => {
                if a.is_valid(i) {
                    on_key(Key::I(a.value(i)));
                }
            }
            Self::B(a) => {
                if a.is_valid(i) {
                    on_key(Key::B(a.value(i)));
                }
            }
            Self::F(a) => {
                if a.is_valid(i) {
                    let v = a.value(i);
                    if v.is_finite() {
                        on_key(Key::F(if v == 0.0 { 0.0f64 } else { v }.to_bits()));
                    }
                }
            }
        }
    }
}

#[derive(Default)]
struct Minute {
    requests: i64,
    s4: i64,
    s5: i64,
    hits: i64,
    misses: i64,
    cache_total: i64,
    resp_bytes: i64,
    ttfb_sum: f64,
    ttfb_count: i64,
}

impl Minute {
    #[inline]
    fn add(
        &mut self,
        status: Option<i64>,
        cache: Option<(&str, CacheState)>,
        bytes: Option<i64>,
        ttfb: Option<f64>,
    ) {
        self.requests += 1;
        let s5 = status.is_some_and(|s| (500..=599).contains(&s));
        self.s4 += i64::from(!s5 && status.is_some_and(|s| s >= 400));
        self.s5 += i64::from(s5);
        self.hits += i64::from(cache.is_some_and(|(_, state)| state.is_hit()));
        self.misses += i64::from(cache.is_some_and(|(_, state)| state.outcome == Outcome::Miss));
        self.cache_total += i64::from(cache.is_some());
        self.resp_bytes += bytes.unwrap_or(0);
        if let Some(t) = ttfb {
            self.ttfb_sum += t;
            self.ttfb_count += 1;
        }
    }

    fn push(&self, out: &mut Out, bundle: &str, minute: i64, pivot: Option<(&str, &str)>) {
        let mut row = vec![
            (C::Bundle, V::S(bundle)),
            (C::Bucket, V::I(minute * 60_000)),
            (C::Requests, V::I(self.requests)),
            (C::CacheStateV2Requests, V::I(self.requests)),
            (C::Status4xx, V::I(self.s4)),
            (C::Status5xx, V::I(self.s5)),
            (C::Hits, V::I(self.hits)),
            (C::MissRequests, V::I(self.misses)),
            (C::CacheTotal, V::I(self.cache_total)),
            (C::RespBytesSum, V::I(self.resp_bytes)),
            (C::TtfbSum, V::F(self.ttfb_sum)),
            (C::TtfbCount, V::I(self.ttfb_count)),
        ];
        if let Some((field, value)) = pivot {
            row.push((C::Pivot, V::S(field)));
            row.push((C::PivotValue, V::S(value)));
        }
        out.push(&row);
    }
}

/// No slice: the row's pivot value is null or was cut.
const NO_SLICE: u16 = u16::MAX;

/// One [`PIVOT_FIELDS`] entry of a window: its kept values and, per batch row, the slice the row
/// falls in.
struct Pivot<'a> {
    field: &'static str,
    /// Rows with a non-null value, cut ones included.
    total: i64,
    truncated: bool,
    values: Vec<Cow<'a, str>>,
    /// Per batch, per row: an index into `values`, or [`NO_SLICE`].
    slot: Vec<Vec<u16>>,
    minutes: Vec<BTreeMap<i64, Minute>>,
    ips: Vec<Vec<u32>>,
}

impl<'a> Pivot<'a> {
    fn from_cols(
        field: &'static str,
        rows: &[Rows<'a>],
        cols: &[Option<FieldCol<'a>>],
        cap: usize,
    ) -> Self {
        let mut counted: FastMap<Key<'a>, i64> = FastMap::default();
        for (r, col) in rows.iter().zip(cols) {
            let Some(col) = col else { continue };
            for i in r.live() {
                col.for_each_key(i, false, |key| *counted.entry(key).or_default() += 1);
            }
        }
        let total = counted.values().sum();
        let truncated = counted.len() > cap;
        let mut ranked: Vec<(Key<'a>, Cow<'a, str>, i64)> = counted
            .into_iter()
            .map(|(k, n)| (k, k.render(), n))
            .collect();
        rank(
            &mut ranked,
            |a, b| b.2.cmp(&a.2).then_with(|| a.1.cmp(&b.1)),
            cap,
        );
        let index: FastMap<Key<'a>, u16> = ranked
            .iter()
            .enumerate()
            .map(|(n, (k, _, _))| (*k, n as u16))
            .collect();
        let slot = rows
            .iter()
            .zip(cols)
            .map(|(r, col)| {
                let mut slot = vec![NO_SLICE; r.batch.num_rows()];
                if let Some(col) = col {
                    for i in r.live() {
                        col.for_each_key(i, false, |key| {
                            if let Some(&n) = index.get(&key) {
                                slot[i] = n;
                            }
                        });
                    }
                }
                slot
            })
            .collect();
        let n = ranked.len();
        Self {
            field,
            total,
            truncated,
            values: ranked.into_iter().map(|(_, v, _)| v).collect(),
            slot,
            minutes: (0..n).map(|_| BTreeMap::new()).collect(),
            ips: vec![Vec::new(); n],
        }
    }
}

/// Unified slice state across all [`FILTERED_ROLLUP_FIELDS`], resolving each column once
/// and sharing the extracted `PIVOT_FIELDS` slices for backward compatibility.
struct FilterSlices<'a> {
    cols: Vec<[Option<FieldCol<'a>>; FILTERED_ROLLUP_FIELDS.len()]>,
    pivots: Vec<Pivot<'a>>,
}

impl<'a> FilterSlices<'a> {
    fn new(rows: &[Rows<'a>]) -> Self {
        let cols: Vec<[Option<FieldCol<'a>>; FILTERED_ROLLUP_FIELDS.len()]> = rows
            .iter()
            .map(|r| {
                FILTERED_ROLLUP_FIELDS.map(|f| {
                    if f == "content_type" {
                        None
                    } else {
                        FieldCol::resolve(r.batch, f)
                    }
                })
            })
            .collect();
        let pivots = PIVOT_FIELDS
            .iter()
            .map(|&field| {
                let field_idx = FILTERED_ROLLUP_FIELDS
                    .iter()
                    .position(|&f| f == field)
                    .expect("PIVOT_FIELDS entry must be in FILTERED_ROLLUP_FIELDS");
                let per_batch: Vec<Option<FieldCol<'a>>> =
                    cols.iter().map(|c| c[field_idx]).collect();
                Pivot::from_cols(
                    field,
                    rows,
                    &per_batch,
                    filtered_rollup_cap(field).min(PIVOT_K),
                )
            })
            .collect();
        Self { cols, pivots }
    }
}

#[derive(Default)]
struct Overview {
    requests: i64,
    hit: i64,
    miss: i64,
    pass: i64,
    synth: i64,
    origin: i64,
    saved: i64,
    total_bytes: i64,
    threats: i64,
    hit_elapsed: (f64, i64),
    miss_elapsed: (f64, i64),
    hit_ttfb: (f64, i64),
    miss_ttfb: (f64, i64),
    waterfall: i64,
    waterfall_first_byte: i64,
    waterfall_last_byte: i64,
    edge_processing: f64,
    origin_wait: f64,
    origin_download: f64,
    client_download: f64,
}

#[derive(Default)]
struct Session<'a> {
    first: i64,
    last: i64,
    reqs: i64,
    country: Option<&'a str>,
    asn: Option<i64>,
    r4: i64,
    r5: i64,
    bytes: i64,
    rtt: (i64, i64),
    edge: i64,
    shield: i64,
    ua: Option<&'a str>,
}

fn min_opt<T: PartialOrd + Copy>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if y < x { y } else { x }),
        (x, None) => x,
        (None, y) => y,
    }
}

/// A numeric column of any type (a string parses like DuckDB's `TRY_CAST`), scaled.
#[derive(Clone, Copy)]
enum AnyNum<'a> {
    I(&'a Int64Array),
    F(&'a Float64Array),
    S(&'a StringArray),
}

/// `COALESCE` over numeric columns, each resolved once per batch; absent and all-null columns
/// drop out.
struct Num<'a>(Vec<(AnyNum<'a>, f64)>);

impl<'a> Num<'a> {
    fn new(batch: &'a RecordBatch, names: &[(&str, f64)]) -> Self {
        Self(
            names
                .iter()
                .filter_map(|&(name, scale)| {
                    let a = batch.column_by_name(name)?;
                    if a.null_count() >= a.len() {
                        return None;
                    }
                    let any = a.as_any();
                    let col = if let Some(x) = any.downcast_ref::<Int64Array>() {
                        AnyNum::I(x)
                    } else if let Some(x) = any.downcast_ref::<Float64Array>() {
                        AnyNum::F(x)
                    } else {
                        AnyNum::S(any.downcast_ref::<StringArray>()?)
                    };
                    Some((col, scale))
                })
                .collect(),
        )
    }

    #[inline]
    fn get(&self, i: usize) -> Option<f64> {
        self.0.iter().find_map(|&(col, scale)| {
            let v = match col {
                AnyNum::I(a) => a.is_valid(i).then(|| a.value(i) as f64),
                AnyNum::F(a) => a.is_valid(i).then(|| a.value(i)),
                AnyNum::S(a) => a
                    .is_valid(i)
                    .then(|| a.value(i).trim().parse::<f64>().ok())
                    .flatten(),
            }?;
            v.is_finite().then_some(v * scale)
        })
    }

    fn counter(&self, i: usize) -> Option<f64> {
        self.0.iter().find_map(|&(col, scale)| {
            let value = match col {
                AnyNum::I(a) => a.is_valid(i).then(|| a.value(i) as f64),
                // Legacy floats may already have rounded a fractional token to an integer.
                AnyNum::F(_) => None,
                AnyNum::S(a) => {
                    if a.is_null(i) {
                        return None;
                    }
                    let text = a.value(i).trim_matches(' ');
                    let (whole, fraction) = text
                        .split_once('.')
                        .map_or((text, None), |(whole, frac)| (whole, Some(frac)));
                    if whole.is_empty()
                        || !whole.bytes().all(|byte| byte.is_ascii_digit())
                        || fraction.is_some_and(|frac| {
                            frac.is_empty() || !frac.bytes().all(|byte| byte == b'0')
                        })
                    {
                        return None;
                    }
                    whole.parse::<i64>().ok().map(|value| value as f64)
                }
            }? * scale;
            (value.is_finite() && value >= 0.0 && value.fract() == 0.0).then_some(value)
        })
    }
}

/// `COALESCE` over string columns; with `skip_empty`, `NULLIF(col, '')` each.
struct Str<'a>(Vec<&'a StringArray>);

impl<'a> Str<'a> {
    fn new(batch: &'a RecordBatch, names: &[&str]) -> Self {
        Self(
            names
                .iter()
                .filter_map(|name| col::<StringArray>(batch, name))
                .filter(|a| a.null_count() < a.len())
                .collect(),
        )
    }

    #[inline]
    fn get(&self, i: usize, skip_empty: bool) -> Option<&'a str> {
        self.0.iter().find_map(|a| {
            let v = a.is_valid(i).then(|| a.value(i))?;
            (!(skip_empty && v.is_empty())).then_some(v)
        })
    }
}

/// The batch columns behind the v3 rows, with the dashboard's aliases: the /network,
/// /performance, /security and /assets queries' `COALESCE`s.
struct NetCols<'a> {
    country: Str<'a>,
    city: Str<'a>,
    proto: Str<'a>,
    as_name: Str<'a>,
    asn: Num<'a>,
    rtt: Num<'a>,
    ploss: Num<'a>,
    cwnd: Num<'a>,
    rttvar: Num<'a>,
    retrans: Num<'a>,
    captured_retrans: Num<'a>,
    lat: Num<'a>,
    lon: Num<'a>,
    metro: Num<'a>,
    header: Num<'a>,
    waf_sig: Option<&'a StringArray>,
    asset_type: Str<'a>,
    content_type: Str<'a>,
    url: Str<'a>,
    cache: Str<'a>,
    encoding: Str<'a>,
    body: Num<'a>,
    ttl: Num<'a>,
    ttfb_ms: Num<'a>,
    origin_ms: Num<'a>,
    req_id: Str<'a>,
    rid: Str<'a>,
    prid: Str<'a>,
    /// /network transport's `COALESCE(proto, protocol, 'Unknown')`, RTT and delivery rate.
    transport_proto: Str<'a>,
    transport_rtt: Num<'a>,
    delivery: Num<'a>,
    obytes: Num<'a>,
    /// /network quality's `COALESCE(geo_region, region)`, client-only loss and RTT variance, and
    /// throughput elapsed `COALESCE(time_elapsed_usec, elapsed)`.
    region: Str<'a>,
    client_ploss: Num<'a>,
    client_rttvar: Num<'a>,
    tp_elapsed: Num<'a>,
    /// /security proxies' `COALESCE(rtt_min, tcpi_min_rtt)` and `COALESCE(tcp_rtt, tcpi_rtt)`,
    /// and the plain columns its rows and threat intel read.
    rtt_min: Num<'a>,
    proxy_rtt: Num<'a>,
    pop: Str<'a>,
    server_region: Str<'a>,
    oconnect_ms: Num<'a>,
    plain_city: Str<'a>,
    plain_region: Str<'a>,
    plain_url: Str<'a>,
    referer: Str<'a>,
    ja3: Str<'a>,
    p_type: Str<'a>,
    /// /fastly-value's bot name and Image Optimizer columns.
    bot_name: Str<'a>,
    in_format: Str<'a>,
    out_format: Str<'a>,
    io_in: Num<'a>,
    io_out: Num<'a>,
    c_type: Str<'a>,
    c_speed: Str<'a>,
    conn_requests: Num<'a>,
    edge_sid: Str<'a>,
}

impl<'a> NetCols<'a> {
    fn new(batch: &'a RecordBatch) -> Self {
        Self {
            country: Str::new(batch, &["geo_country", "country"]),
            city: Str::new(batch, &["geo_city", "city"]),
            proto: Str::new(batch, &["protocol", "proto"]),
            as_name: Str::new(batch, &["as_name"]),
            asn: Num::new(batch, &[("client_asn", 1.0), ("asn", 1.0)]),
            rtt: Num::new(
                batch,
                &[
                    ("client_rtt_us", 1.0),
                    ("client_tcpi_rtt", 1.0),
                    ("tcp_rtt", 1.0),
                    ("tcpi_rtt", 1.0),
                ],
            ),
            ploss: Num::new(batch, &[("client_ploss", 1.0), ("ploss", 1.0)]),
            cwnd: Num::new(batch, &[("client_cwnd", 1.0)]),
            rttvar: Num::new(
                batch,
                &[
                    ("client_tcpi_rttvar", 1.0),
                    ("rtt_var", 1.0),
                    ("tcpi_rtt_var", 1.0),
                ],
            ),
            retrans: Num::new(
                batch,
                &[("client_tcpi_delta_retrans", 1.0), ("retrans", 1.0)],
            ),
            captured_retrans: Num::new(batch, &[("retrans", 1.0)]),
            lat: Num::new(batch, &[("lat", 1.0)]),
            lon: Num::new(batch, &[("lon", 1.0)]),
            metro: Num::new(batch, &[("metro", 1.0)]),
            header: Num::new(batch, &[("req_header_bytes", 1.0)]),
            waf_sig: col(batch, "waf_sig"),
            asset_type: Str::new(batch, &["asset_type"]),
            content_type: Str::new(batch, &["content_type"]),
            url: Str::new(batch, &["url", "path"]),
            cache: Str::new(batch, &["cache_status", "cache"]),
            encoding: Str::new(batch, &["content_encoding", "resp_header_content_encoding"]),
            body: Num::new(batch, &[("resp_body_size", 1.0), ("resp_bytes", 1.0)]),
            ttl: Num::new(batch, &[("ttl", 1.0)]),
            ttfb_ms: Num::new(
                batch,
                &[
                    ("ttfb_ms", 1.0),
                    ("ttfb", 1000.0),
                    ("time_to_first_byte_ns", 1e-6),
                    ("time_elapsed_usec", 1e-3),
                    ("elapsed", 1e-3),
                ],
            ),
            origin_ms: Num::new(batch, &[("origin_Whole_ms", 1.0), ("origin_time_ms", 1.0)]),
            req_id: Str::new(batch, &["fastly_req_id", "rid"]),
            rid: Str::new(batch, &["rid"]),
            prid: Str::new(batch, &["prid"]),
            transport_proto: Str::new(batch, &["proto", "protocol"]),
            transport_rtt: Num::new(
                batch,
                &[
                    ("tcp_rtt", 1.0),
                    ("client_rtt_us", 1.0),
                    ("client_tcpi_rtt", 1.0),
                    ("tcpi_rtt", 1.0),
                ],
            ),
            delivery: Num::new(
                batch,
                &[("delivery_rate", 1.0), ("tcpi_delivery_rate", 1.0)],
            ),
            obytes: Num::new(batch, &[("obytes", 1.0)]),
            region: Str::new(batch, &["geo_region", "region"]),
            client_ploss: Num::new(batch, &[("client_ploss", 1.0)]),
            client_rttvar: Num::new(batch, &[("client_tcpi_rttvar", 1.0)]),
            tp_elapsed: Num::new(batch, &[("time_elapsed_usec", 1.0), ("elapsed", 1.0)]),
            rtt_min: Num::new(batch, &[("rtt_min", 1.0), ("tcpi_min_rtt", 1.0)]),
            proxy_rtt: Num::new(batch, &[("tcp_rtt", 1.0), ("tcpi_rtt", 1.0)]),
            pop: Str::new(batch, &["pop"]),
            server_region: Str::new(batch, &["server_region"]),
            oconnect_ms: Num::new(batch, &[("oconnect_ms", 1.0)]),
            plain_city: Str::new(batch, &["city"]),
            plain_region: Str::new(batch, &["region"]),
            plain_url: Str::new(batch, &["url"]),
            referer: Str::new(batch, &["referer"]),
            ja3: Str::new(batch, &["ja3"]),
            p_type: Str::new(batch, &["p_type"]),
            bot_name: Str::new(batch, &["_bot_name"]),
            in_format: Str::new(batch, &["io_input_format"]),
            out_format: Str::new(batch, &["io_output_format"]),
            io_in: Num::new(batch, &[("io_input_bytes", 1.0)]),
            io_out: Num::new(batch, &[("io_output_bytes", 1.0)]),
            c_type: Str::new(batch, &["c_type"]),
            c_speed: Str::new(batch, &["c_speed"]),
            conn_requests: Num::new(batch, &[("conn_requests", 1.0)]),
            edge_sid: Str::new(batch, &["edge_sid"]),
        }
    }
}

/// Latencies in µs, in [`HIST_COLS`] order: TTFB, elapsed, RTT, origin TTFB, origin TTLB, each
/// with its [`hist::slot`].
type Lat = [Option<(i64, i16)>; 5];

/// One row's values for the v3 rows, computed once and shared by every group it lands in.
struct Net<'a> {
    status: Option<i64>,
    s5: bool,
    cache: CacheState,
    bytes: i64,
    lat_us: Option<f64>,
    ost: Option<i64>,
    rtt: Option<i64>,
    ploss: Option<f64>,
    cwnd: Option<f64>,
    rttvar: Option<f64>,
    retrans: bool,
    geo: Option<(f64, f64)>,
    metro: Option<i64>,
    as_name: Option<&'a str>,
    country: &'a str,
    city: &'a str,
    proto: &'a str,
    asn: i64,
    lat: Lat,
}

/// TTFB seconds as whole µs, the histograms' unit.
fn ttfb_us(ttfb: Option<f64>) -> Option<i64> {
    ttfb.map(|t| (t * 1e6).round() as i64)
}

fn lat(v: Option<i64>) -> Option<(i64, i16)> {
    v.map(|v| (v, hist::slot(v)))
}

fn add_lat(hists: &mut [Hist], lat: &Lat, which: &[usize]) {
    for (h, &k) in hists.iter_mut().zip(which) {
        if let Some((v, slot)) = lat[k] {
            h.add_slot(v, slot);
        }
    }
}

#[derive(Default)]
struct Dim<'a> {
    requests: i64,
    errors: i64,
    hits: i64,
    misses: i64,
    bytes: i64,
    lat: (f64, i64),
    ost5: i64,
    ost: i64,
    rtt: (i64, i64),
    ploss: (f64, i64),
    s5: i64,
    cwnd: (f64, i64),
    rttvar: (f64, i64),
    retrans: i64,
    geo: Option<(f64, f64, i64)>,
    label: Option<&'a str>,
    hists: [Hist; 4],
}

impl<'a> Dim<'a> {
    fn add(&mut self, n: &Net<'a>, geo: bool, label: bool) {
        self.requests += 1;
        self.errors += i64::from(n.status.is_some_and(|s| s >= 400 || s == 0));
        self.hits += i64::from(n.cache.is_hit());
        self.misses += i64::from(n.cache.outcome == Outcome::Miss);
        self.bytes += n.bytes;
        if let Some(l) = n.lat_us {
            self.lat.0 += l;
            self.lat.1 += 1;
        }
        if let Some(ost) = n.ost {
            self.ost += 1;
            self.ost5 += i64::from((500..600).contains(&ost));
        }
        if let Some(r) = n.rtt {
            self.rtt.0 += r;
            self.rtt.1 += 1;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p;
            self.ploss.1 += 1;
        }
        self.s5 += i64::from(n.s5);
        if let Some(c) = n.cwnd {
            self.cwnd.0 += c;
            self.cwnd.1 += 1;
        }
        if let Some(v) = n.rttvar {
            self.rttvar.0 += v;
            self.rttvar.1 += 1;
        }
        self.retrans += i64::from(n.retrans);
        if geo {
            let g = self.geo.get_or_insert((0.0, 0.0, 0));
            if let Some((la, lo)) = n.geo {
                g.0 += la;
                g.1 += lo;
                g.2 += 1;
            }
        }
        if label {
            self.label = min_opt(self.label, n.as_name);
        }
        add_lat(&mut self.hists, &n.lat, &DIM_HISTS);
    }
}

#[derive(Default)]
struct FilteredAgg {
    requests: i64,
    errors: i64,
    s5: i64,
    cache_hits: i64,
    hit_requests: i64,
    miss_requests: i64,
    pass_requests: i64,
    error_requests: i64,
    bytes: i64,
    lat: (f64, i64),
    ost5: i64,
    ost: i64,
    rtt: (i64, i64),
    ploss: (f64, i64),
    cwnd: (f64, i64),
    rttvar: (f64, i64),
    retrans: i64,
    elapsed: (f64, i64),
    delivery: (f64, i64),
    hists: [Hist; 5],
}

impl FilteredAgg {
    fn add(&mut self, n: &Net, elapsed: Option<i64>, delivery: Option<f64>) {
        self.requests += 1;
        self.errors += i64::from(n.status.is_some_and(|s| s >= 400 || s == 0));
        self.s5 += i64::from(n.s5);
        self.cache_hits += i64::from(n.cache.is_hit());
        self.hit_requests += i64::from(n.cache.is_hit());
        self.miss_requests += i64::from(n.cache.outcome == Outcome::Miss);
        self.pass_requests += i64::from(n.cache.outcome == Outcome::Pass);
        self.error_requests += i64::from(n.cache.outcome == Outcome::Error);
        self.bytes += n.bytes;
        if let Some(l) = n.lat_us {
            self.lat.0 += l;
            self.lat.1 += 1;
        }
        if let Some(ost) = n.ost {
            self.ost += 1;
            self.ost5 += i64::from((500..600).contains(&ost));
        }
        if let Some(r) = n.rtt {
            self.rtt.0 += r;
            self.rtt.1 += 1;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p;
            self.ploss.1 += 1;
        }
        if let Some(c) = n.cwnd {
            self.cwnd.0 += c;
            self.cwnd.1 += 1;
        }
        if let Some(v) = n.rttvar {
            self.rttvar.0 += v;
            self.rttvar.1 += 1;
        }
        self.retrans += i64::from(n.retrans);
        if let Some(e) = elapsed {
            self.elapsed.0 += e as f64;
            self.elapsed.1 += 1;
        }
        if let Some(d) = delivery {
            self.delivery.0 += d;
            self.delivery.1 += 1;
        }
        add_lat(&mut self.hists, &n.lat, &[0, 1, 2, 3, 4]);
    }

    fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        let blobs = self.hists.each_ref().map(Hist::to_bytes);
        let mut row = vec![
            (C::Bundle, V::S("filtered_rollups")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::CacheStateV2Requests, V::I(self.requests)),
            (C::Count, V::I(self.requests)),
            (C::Errors, V::I(self.errors)),
            (C::Status5xx, V::I(self.s5)),
            (C::CacheHits, V::I(self.cache_hits)),
            (C::HitRequests, V::I(self.hit_requests)),
            (C::MissRequests, V::I(self.miss_requests)),
            (C::PassRequests, V::I(self.pass_requests)),
            (C::ErrorRequests, V::I(self.error_requests)),
            (C::RespBytesSum, V::I(self.bytes)),
            (C::LatUsSum, V::F(self.lat.0)),
            (C::LatUsCount, V::I(self.lat.1)),
            (C::Ost5xxCount, V::I(self.ost5)),
            (C::OstTotalCount, V::I(self.ost)),
            (C::RttSum, V::I(self.rtt.0)),
            (C::RttCount, V::I(self.rtt.1)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::I(self.ploss.1)),
            (C::CwndSum, V::F(self.cwnd.0)),
            (C::CwndCount, V::I(self.cwnd.1)),
            (C::RttvarSum, V::F(self.rttvar.0)),
            (C::RttvarCount, V::I(self.rttvar.1)),
            (C::RetransCount, V::I(self.retrans)),
            (C::ElapsedSum, V::F(self.elapsed.0)),
            (C::ElapsedCount, V::I(self.elapsed.1)),
            (C::DeliveryRateSum, V::F(self.delivery.0)),
            (C::DeliveryRateCount, V::I(self.delivery.1)),
        ];
        push_hists(&mut row, &HIST_COLS, &blobs);
        out.push(&row);
    }
}

#[derive(Default)]
struct Series<'a> {
    requests: i64,
    s5: i64,
    bytes: i64,
    rtt: (i64, i64),
    ploss: (f64, i64),
    label: Option<&'a str>,
    hists: [Hist; 5],
}

impl<'a> Series<'a> {
    fn add(&mut self, n: &Net<'a>, label: bool) {
        self.requests += 1;
        self.s5 += i64::from(n.s5);
        self.bytes += n.bytes;
        if let Some(r) = n.rtt {
            self.rtt.0 += r;
            self.rtt.1 += 1;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p;
            self.ploss.1 += 1;
        }
        if label {
            self.label = min_opt(self.label, n.as_name);
        }
        add_lat(&mut self.hists, &n.lat, &[0, 1, 2, 3, 4]);
    }
}

#[derive(Default)]
struct Asset {
    requests: i64,
    bytes: i64,
    ttfb_ms: f64,
    origin_ms: f64,
    origin_requests: i64,
}

#[derive(Default)]
struct AssetUrl {
    large_requests: i64,
    large_bytes: i64,
    large_status: Option<i64>,
    low_requests: i64,
    low_ttl: f64,
}

/// A `transport` row: /network transport's sums over every row.
#[derive(Default)]
struct Transport {
    requests: i64,
    bytes: i64,
    rtt: Hist,
    ploss: (f64, i64),
    delivery: (f64, i64),
    retrans: i64,
    retrans_samples: i64,
}

impl Transport {
    fn add(
        &mut self,
        bytes: i64,
        rtt: Option<(i64, i16)>,
        ploss: Option<f64>,
        rate: Option<f64>,
        retrans: Option<f64>,
    ) {
        self.requests += 1;
        self.bytes += bytes;
        if let Some((v, slot)) = rtt {
            self.rtt.add_slot(v, slot);
        }
        if let Some(p) = ploss {
            self.ploss.0 += p;
            self.ploss.1 += 1;
        }
        if let Some(r) = rate {
            self.delivery.0 += r;
            self.delivery.1 += 1;
        }
        self.retrans += i64::from(retrans.is_some_and(|v| v > 0.0));
        self.retrans_samples += i64::from(retrans.is_some());
    }

    fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        let rtt = self.rtt.to_bytes();
        let mut row = vec![
            (C::Bundle, V::S("transport")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::RespBytesSum, V::I(self.bytes)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::I(self.ploss.1)),
            (C::DeliveryRateSum, V::F(self.delivery.0)),
            (C::DeliveryRateCount, V::I(self.delivery.1)),
            (C::RetransCount, V::I(self.retrans)),
            (C::Count, V::I(self.retrans_samples)),
        ];
        push_hists(&mut row, &[C::RttHist], std::slice::from_ref(&rtt));
        out.push(&row);
    }
}

/// A `series5` `city` cell: the /network map's requests, 5xx, loss, coordinates, DMA metro code
/// and RTT per bucket and `[COALESCE(geo_country, country), COALESCE(geo_city, city)]`.
#[derive(Default)]
struct MapCell {
    requests: i64,
    s5: i64,
    ploss: (f64, i64),
    geo: (f64, f64, i64),
    metro: Option<i64>,
    rtt: Hist,
}

impl MapCell {
    fn add(&mut self, n: &Net<'_>) {
        self.requests += 1;
        self.s5 += i64::from(n.s5);
        if let Some(p) = n.ploss {
            self.ploss.0 += p;
            self.ploss.1 += 1;
        }
        if let Some((la, lo)) = n.geo {
            self.geo.0 += la;
            self.geo.1 += lo;
            self.geo.2 += 1;
        }
        self.metro = min_opt(self.metro, n.metro);
        if let Some((v, slot)) = n.lat[2] {
            self.rtt.add_slot(v, slot);
        }
    }

    fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        let rtt = self.rtt.to_bytes();
        let metro = self.metro.map(|m| m.to_string());
        let mut row = vec![
            (C::Bundle, V::S("series5")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::CacheStateV2Requests, V::I(self.requests)),
            (C::Status5xx, V::I(self.s5)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::I(self.ploss.1)),
            (C::LatSum, V::F(self.geo.0)),
            (C::LonSum, V::F(self.geo.1)),
            (C::GeoCount, V::I(self.geo.2)),
            (C::Label, opt_s(metro.as_deref())),
        ];
        push_hists(&mut row, &[C::RttHist], std::slice::from_ref(&rtt));
        out.push(&row);
    }
}

/// A `quality` row: /network quality's sums the other rows lack. `overall` counts every row and
/// its throughput; `region` requests and RTT per `[country, region]`; `asn` the client-only loss
/// and RTT variance, over rows that carry either.
#[derive(Default)]
struct Quality {
    requests: i64,
    rtt: (i64, i64),
    rttvar: (f64, i64),
    ploss: (f64, i64),
    throughput: (f64, i64),
}

impl Quality {
    fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        out.push(&[
            (C::Bundle, V::S("quality")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::RttSum, V::I(self.rtt.0)),
            (C::RttCount, V::I(self.rtt.1)),
            (C::RttvarSum, V::F(self.rttvar.0)),
            (C::RttvarCount, V::I(self.rttvar.1)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::I(self.ploss.1)),
            (C::ThroughputSum, V::F(self.throughput.0)),
            (C::ThroughputCount, V::I(self.throughput.1)),
        ]);
    }
}

/// One row's /origin values, over rows with an origin latency (`COALESCE(ottfb, ttfb * 1e6)`).
struct OriginRow {
    lat: (i64, i16),
    miss: bool,
    pass: bool,
    ost: Option<i64>,
    ottlb: Option<i64>,
    overhead: Option<i64>,
    obytes: Option<i64>,
}

/// An `origin` row: the /origin summary's counts and histograms (`overall`), or requests and
/// latency per path leg (`edge`) or POP (`pop`).
#[derive(Default)]
struct Origin {
    requests: i64,
    miss: i64,
    pass: i64,
    ost5: i64,
    ost: i64,
    lat: Hist,
    ottlb: Hist,
    overhead: Hist,
    obytes: Hist,
}

impl Origin {
    fn add(&mut self, o: &OriginRow, full: bool) {
        self.requests += 1;
        self.lat.add_slot(o.lat.0, o.lat.1);
        if !full {
            return;
        }
        self.miss += i64::from(o.miss);
        self.pass += i64::from(o.pass);
        if let Some(s) = o.ost {
            self.ost += 1;
            self.ost5 += i64::from((500..600).contains(&s));
        }
        for (h, v) in [
            (&mut self.ottlb, o.ottlb),
            (&mut self.overhead, o.overhead),
            (&mut self.obytes, o.obytes),
        ] {
            if let Some(v) = v {
                h.add(v);
            }
        }
    }

    fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str, full: bool) {
        let mut row = vec![
            (C::Bundle, V::S("origin")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::CacheStateV2Requests, V::I(self.requests)),
        ];
        if full {
            row.extend([
                (C::MissRequests, V::I(self.miss)),
                (C::PassRequests, V::I(self.pass)),
                (C::Ost5xxCount, V::I(self.ost5)),
                (C::OstTotalCount, V::I(self.ost)),
            ]);
        }
        let blobs = [&self.lat, &self.ottlb, &self.overhead, &self.obytes].map(Hist::to_bytes);
        push_hists(
            &mut row,
            &[C::TtfbHist, C::OttlbHist, C::OverheadHist, C::ObytesHist],
            &blobs,
        );
        out.push(&row);
    }
}

/// A `urls` row: per URL, ASN, or `ttl_bucket`, tracking origin latency for /origin's slow URLs
/// and elapsed time for /performance's rankings.
#[derive(Default)]
struct UrlAgg {
    requests: i64,
    lat: Hist,
    elapsed: Hist,
    elapsed_sum: f64,
}

impl UrlAgg {
    fn add(&mut self, lat: Option<(i64, i16)>, elapsed: Option<(i64, i16)>) {
        self.requests += 1;
        if let Some((v, slot)) = lat {
            self.lat.add_slot(v, slot);
        }
        if let Some((v, slot)) = elapsed {
            self.elapsed.add_slot(v, slot);
            self.elapsed_sum += v as f64;
        }
    }

    fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        let mut row = vec![
            (C::Bundle, V::S("urls")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::CacheStateV2Requests, V::I(self.requests)),
            (C::ElapsedSum, V::F(self.elapsed_sum)),
            (C::ElapsedCount, V::I(self.elapsed.count() as i64)),
        ];
        let blobs = [&self.lat, &self.elapsed].map(Hist::to_bytes);
        push_hists(&mut row, &[C::TtfbHist, C::ElapsedHist], &blobs);
        out.push(&row);
    }
}

/// A `series5` or `series1` `origin` row per path leg: origin latency and OTTLB for /origin's
/// series.
#[derive(Default)]
struct OriginSeries {
    requests: i64,
    lat: Hist,
    ottlb: Hist,
}

/// `requests` per value of one untimed field, cut to the `keep` with the most: `(total,
/// truncated)` and the kept values in order.
fn top_untimed<'a, T>(
    map: FastMap<Cow<'a, str>, T>,
    requests: impl Fn(&T) -> i64,
    keep: usize,
) -> (Vec<(Cow<'a, str>, T)>, i64, bool) {
    let total = map.values().map(&requests).sum();
    let truncated = map.len() > keep;
    let mut ranked: Vec<(Cow<'a, str>, T)> = map.into_iter().collect();
    rank(
        &mut ranked,
        |a, b| {
            requests(&b.1)
                .cmp(&requests(&a.1))
                .then_with(|| a.0.cmp(&b.0))
        },
        keep,
    );
    (ranked, total, truncated)
}

/// Retains `urls/url` and `urls/asn` entries across the union of slowest (`elapsed` max,
/// `elapsed` avg, `ttfb` max) reserves and highest-request entries so high-latency long-tail
/// URLs and ASNs are not evicted. Slow reserves prioritize entries meeting `requests > min_requests`
/// so low-volume spikes do not crowd out entries eligible for Slowest URLs / Slowest Networks.
fn top_urls<'a>(
    map: FastMap<Cow<'a, str>, UrlAgg>,
    keep: usize,
    min_requests: i64,
) -> (Vec<(Cow<'a, str>, UrlAgg)>, i64, bool) {
    let total = map.values().map(|u| u.requests).sum();
    let truncated = map.len() > keep;
    let mut items: Vec<(Cow<'a, str>, UrlAgg)> = map.into_iter().collect();
    if items.len() <= keep {
        items.sort_by(|a, b| b.1.requests.cmp(&a.1.requests).then_with(|| a.0.cmp(&b.0)));
        return (items, total, false);
    }
    let metrics: Vec<(i64, i64, i64, i64)> = items
        .iter()
        .map(|(_, u)| {
            let e_max = if u.elapsed.is_empty() {
                0
            } else {
                u.elapsed.max
            };
            let e_cnt = u.elapsed.count();
            let e_avg = if e_cnt == 0 {
                0
            } else {
                (u.elapsed_sum / e_cnt as f64) as i64
            };
            let t_max = if u.lat.is_empty() { 0 } else { u.lat.max };
            (u.requests, e_max, e_avg, t_max)
        })
        .collect();
    let mut selected = vec![false; items.len()];
    let mut order: Vec<usize> = (0..items.len()).collect();
    let reserve = SLOW_URL_RESERVE.min(keep);
    let eligible_reserve = reserve / 2;
    let unconditional_reserve = reserve - eligible_reserve;
    for cmp_kind in 0..3 {
        for (eligible_only, limit) in [(true, eligible_reserve), (false, unconditional_reserve)] {
            let cmp = |&i: &usize, &j: &usize| -> std::cmp::Ordering {
                let a = metrics[i];
                let b = metrics[j];
                let a_elig = if eligible_only {
                    a.0 > min_requests
                } else if cmp_kind < 2 {
                    a.1 > 0
                } else {
                    a.3 > 0
                };
                let b_elig = if eligible_only {
                    b.0 > min_requests
                } else if cmp_kind < 2 {
                    b.1 > 0
                } else {
                    b.3 > 0
                };
                let ord = match cmp_kind {
                    0 => b.1.cmp(&a.1).then_with(|| b.2.cmp(&a.2)),
                    1 => b.2.cmp(&a.2).then_with(|| b.1.cmp(&a.1)),
                    _ => b.3.cmp(&a.3).then_with(|| b.1.cmp(&a.1)),
                };
                b_elig
                    .cmp(&a_elig)
                    .then(ord)
                    .then_with(|| b.0.cmp(&a.0))
                    .then_with(|| items[i].0.cmp(&items[j].0))
            };
            if limit > 0 && limit < order.len() {
                order.select_nth_unstable_by(limit - 1, cmp);
            }
            for &idx in order.iter().take(limit) {
                selected[idx] = true;
            }
        }
    }
    let already_selected = selected.iter().filter(|&&s| s).count();
    let remaining_quota = keep.saturating_sub(already_selected);
    if remaining_quota > 0 {
        let mut unselected: Vec<usize> = (0..items.len()).filter(|&i| !selected[i]).collect();
        let cmp = |&i: &usize, &j: &usize| {
            let a = metrics[i];
            let b = metrics[j];
            b.0.cmp(&a.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| b.3.cmp(&a.3))
                .then_with(|| items[i].0.cmp(&items[j].0))
        };
        if remaining_quota < unselected.len() {
            unselected.select_nth_unstable_by(remaining_quota - 1, cmp);
        }
        for &idx in unselected.iter().take(remaining_quota) {
            selected[idx] = true;
        }
    }
    let mut kept: Vec<(Cow<'a, str>, UrlAgg)> = items
        .into_iter()
        .zip(selected)
        .filter_map(|(item, keep)| keep.then_some(item))
        .collect();
    kept.sort_by(|a, b| b.1.requests.cmp(&a.1.requests).then_with(|| a.0.cmp(&b.0)));
    (kept, total, truncated)
}

/// `true`, `false` or '' (null): the /origin path leg.
fn leg(edge: Option<bool>) -> &'static str {
    match edge {
        Some(true) => "true",
        Some(false) => "false",
        None => "",
    }
}

/// A `dims` key: a card-style value, or a `city` within its country.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum DimKey<'a> {
    K(Key<'a>),
    City(&'a str, &'a str),
}

impl<'a> DimKey<'a> {
    fn render(&self) -> Cow<'a, str> {
        match self {
            Self::K(k) => k.render(),
            Self::City(country, city) => {
                Cow::Owned(serde_json::to_string(&[country, city]).expect("strings serialize"))
            }
        }
    }
}

/// `security.ts` `buildReqHeaderBucketCaseSql`.
fn header_bin(bytes: f64) -> &'static str {
    match bytes {
        b if b <= 256.0 => "0-256B",
        b if b <= 1024.0 => "256B-1KB",
        b if b <= 4096.0 => "1KB-4KB",
        b if b <= 8192.0 => "4KB-8KB",
        b if b <= 32768.0 => "8KB-32KB",
        _ => ">32KB",
    }
}

fn ends_with_ci(s: &str, suffix: &str) -> bool {
    s.len() >= suffix.len()
        && s.as_bytes()[s.len() - suffix.len()..].eq_ignore_ascii_case(suffix.as_bytes())
}

fn contains_ci(s: &str, needle: &str) -> bool {
    s.as_bytes()
        .windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle.as_bytes()))
}

fn starts_with_ci(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

/// `assets.ts` classifies the path only, not extensions in a query or fragment.
fn asset_path(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or_default()
}

fn url_asset_type(path: &str) -> &'static str {
    let ends = |exts: &[&str]| exts.iter().any(|ext| ends_with_ci(path, ext));
    if ends(&[".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico"]) {
        "Images"
    } else if ends(&[
        ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".txt", ".csv", ".zip", ".tar",
        ".gz", ".tgz", ".rar", ".7z",
    ]) {
        "Documents"
    } else if ends(&[".js", ".mjs", ".css"]) {
        "JavaScript/CSS"
    } else if ends(&[".woff", ".woff2", ".ttf", ".otf", ".eot"]) {
        "Fonts"
    } else if ends(&[".m3u8", ".ts", ".mp4", ".m4s", ".webm"]) {
        "Video"
    } else {
        "API/Dynamic"
    }
}

fn url_compressible(path: &str) -> bool {
    [".js", ".mjs", ".css", ".svg", ".html", ".json"]
        .iter()
        .any(|ext| ends_with_ci(path, ext))
}

fn encoding_norm(encoding: Option<&str>) -> &str {
    match encoding.unwrap_or("") {
        "" => "uncompressed",
        e if contains_ci(e, "br") => "br",
        e if contains_ci(e, "gzip") => "gzip",
        e if contains_ci(e, "zstd") => "zstd",
        e => e,
    }
}

fn encoding_compressed(encoding: Option<&str>) -> bool {
    let e = encoding.unwrap_or("");
    ["gzip", "br", "deflate", "zstd"]
        .iter()
        .any(|c| e.eq_ignore_ascii_case(c))
}

#[cfg(test)]
mod asset_rule_tests {
    use super::*;

    #[test]
    fn assets_follow_the_raw_url_and_encoding_rules() {
        for (url, kind) in [
            ("/a/LOGO.PNG", "Images"),
            ("/r.pdf", "Documents"),
            ("/app.mjs", "JavaScript/CSS"),
            ("/f.woff2", "Fonts"),
            ("/s/seg.ts", "Video"),
            ("/login", "API/Dynamic"),
            ("/x.js?v=1", "JavaScript/CSS"),
        ] {
            assert_eq!(url_asset_type(asset_path(url)), kind, "{url}");
        }
        assert!(
            url_compressible("/i.SVG")
                && url_compressible("/d.json")
                && !url_compressible("/p.png")
        );
        assert_eq!(encoding_norm(None), "uncompressed");
        assert_eq!(encoding_norm(Some("")), "uncompressed");
        assert_eq!(encoding_norm(Some("gzip, br")), "br");
        assert_eq!(encoding_norm(Some("GZIP")), "gzip");
        assert_eq!(encoding_norm(Some("ZSTD")), "zstd");
        assert!(encoding_compressed(Some("Deflate")) && !encoding_compressed(Some("gzip, br")));
    }
}

/// `assets.ts` `DERIVED_ASSET_CTE`'s `derived_asset_type`.
fn asset_type<'a>(
    declared: Option<&'a str>,
    content_type: Option<&str>,
    url: Option<&str>,
) -> &'a str {
    if let Some(t) = declared {
        return t;
    }
    let ct = content_type.unwrap_or("");
    let url = url.unwrap_or("");
    if contains_ci(ct, "javascript") || ends_with_ci(url, ".js") {
        "JavaScript"
    } else if contains_ci(ct, "text/css") || ends_with_ci(url, ".css") {
        "CSS"
    } else if starts_with_ci(ct, "image/") {
        "Image"
    } else if starts_with_ci(ct, "font/") || contains_ci(url, ".woff") {
        "Font"
    } else if starts_with_ci(ct, "video/") || starts_with_ci(ct, "audio/") {
        "Media"
    } else if contains_ci(ct, "application/json") {
        "JSON"
    } else if contains_ci(ct, "text/html") {
        "HTML"
    } else {
        "Other"
    }
}

/// Verified bots as /security counts them: each comma-delimited `VERIFIED-BOT.*`
/// tag, matched case-insensitively and named without its prefix.
fn verified_bots(sig: &str) -> Vec<&str> {
    const PREFIX: &str = "VERIFIED-BOT.";
    sig.split(',')
        .map(str::trim)
        .filter_map(|tag| {
            let (prefix, name) = tag.split_at_checked(PREFIX.len())?;
            (prefix.eq_ignore_ascii_case(PREFIX) && !name.is_empty()).then_some(name)
        })
        .collect()
}

/// `s` lowercased like DuckDB's `lower`, borrowed when it already is.
fn lower(s: &str) -> Cow<'_, str> {
    if s.is_ascii() {
        ascii_case(s, false)
    } else {
        Cow::Owned(s.to_lowercase())
    }
}

/// /security bot efficiency's user agents that never count as human referrals.
const NOT_HUMAN: [&str; 9] = [
    "bot",
    "crawler",
    "spider",
    "slurp",
    "archiver",
    "scraper",
    "externalagent",
    "extended",
    "headless",
];

fn is_crawler_ua(ua: &str) -> bool {
    const TOKENS: [&str; 19] = [
        "bot",
        "crawler",
        "spider",
        "slurp",
        "archiver",
        "scraper",
        "externalagent",
        "extended",
        "other",
        "preview",
        "headless",
        "go-http-client",
        "curl",
        "wget",
        "scrapy",
        "aiohttp",
        "httpx",
        "okhttp",
        "axios",
    ];
    if TOKENS.iter().any(|t| contains_ci(ua, t)) {
        return true;
    }
    let ua_l = lower(ua);
    let mut rest = ua_l.as_bytes();
    while let Some(pos) = rest.windows(7).position(|w| w == b"python-") {
        if rest.get(pos + 7).is_some_and(|&c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'_' | b'.' | b'-')
        }) {
            return true;
        }
        rest = &rest[pos + 7..];
    }
    false
}

/// `regexp_extract(ua_l, '([a-z0-9]+)-(?:user|externalfetcher)', 1)`: the first run of
/// `[a-z0-9]` followed by `-user` or `-externalfetcher`, else ''.
fn agent_stem(ua_l: &str) -> &str {
    let b = ua_l.as_bytes();
    let word = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    let mut i = 0;
    while i < b.len() {
        if !word(b[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < b.len() && word(b[i]) {
            i += 1;
        }
        if b[i..].starts_with(b"-user") || b[i..].starts_with(b"-externalfetcher") {
            return &ua_l[start..i];
        }
    }
    ""
}

/// `regexp_extract(ref_l, 'https?://(?:www\.)?([^/.:;\s]+)', 1)` (RE2, leftmost first): the host's
/// first label after the first `http://` or `https://` that has one, `www.` skipped when a label
/// follows it, else ''.
fn referer_stem(ref_l: &str) -> &str {
    let b = ref_l.as_bytes();
    let label = |from: usize| {
        let end = b[from..]
            .iter()
            .position(|c| {
                matches!(
                    c,
                    b'/' | b'.' | b':' | b';' | b' ' | b'\t' | b'\n' | 0x0c | b'\r'
                )
            })
            .map_or(b.len(), |n| from + n);
        &ref_l[from..end]
    };
    for p in 0..b.len() {
        let after = if b[p..].starts_with(b"https://") {
            p + 8
        } else if b[p..].starts_with(b"http://") {
            p + 7
        } else {
            continue;
        };
        if b[after..].starts_with(b"www.") {
            let stem = label(after + 4);
            if !stem.is_empty() {
                return stem;
            }
        }
        let stem = label(after);
        if !stem.is_empty() {
            return stem;
        }
    }
    ""
}

/// /security bot efficiency's referral stem of one row (`buildSecurityBotEfficiencySql`
/// `ref_extracted`), or `None` when the row is left out: no IP, no referral (a referer other than
/// '' and '-', or an agent naming `-user` or `-externalfetcher`), a non-human agent, or no stem.
pub fn ref_stem(ip: Option<&str>, ua: Option<&str>, referer: Option<&str>) -> Option<String> {
    if ip.unwrap_or("").is_empty() {
        return None;
    }
    let ua_l = lower(ua.unwrap_or(""));
    let referer = referer.unwrap_or("");
    let fetcher = ua_l.contains("-user") || ua_l.contains("-externalfetcher");
    if (!fetcher && matches!(referer, "" | "-")) || NOT_HUMAN.iter().any(|w| ua_l.contains(w)) {
        return None;
    }
    let stem = Some(agent_stem(&ua_l))
        .filter(|s| fetcher && !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| referer_stem(&lower(referer)).to_owned());
    (!stem.is_empty()).then_some(stem)
}

fn ref_stems(r: &Rows) -> Vec<(usize, String)> {
    let referer = &r.net.referer;
    r.live()
        .filter_map(|i| {
            let stem = ref_stem(cell(r.ip, i), cell(r.ua, i), referer.get(i, false))?;
            Some((i, stem))
        })
        .collect()
}

/// /fastly-value's cache class of `COALESCE(NULLIF(cache_status, ''), cache, '')` by classified
/// outcome: `HIT`, `MISS`, `PASS`, `SYNTH` (synthetic) or `ERROR`, '' when empty, else `OTHER`.
fn cache_class(cache: &str) -> &'static str {
    if cache_state::trim(cache).is_empty() {
        return "";
    }
    match cache_state::classify(Some(cache)).outcome {
        Outcome::Hit => "HIT",
        Outcome::Miss => "MISS",
        Outcome::Pass => "PASS",
        Outcome::Synthetic => "SYNTH",
        Outcome::Error => "ERROR",
        Outcome::Other => "OTHER",
    }
}

/// The sample order: FNV-1a 64 of the request id (or of the row's timestamp, URL, IP and
/// position), halved to fit an `i64`.
fn sample_key(
    req_id: Option<&str>,
    ts: i64,
    url: Option<&str>,
    ip: Option<&str>,
    at: usize,
) -> i64 {
    let h = match req_id {
        Some(id) => compute_common::crypto::fnv1a64(id.bytes()),
        None => compute_common::crypto::fnv1a64(
            format!("{ts}|{}|{}|{at}", url.unwrap_or(""), ip.unwrap_or("")).into_bytes(),
        ),
    };
    (h >> 1) as i64
}

/// The `keep` keys of `totals` with the most requests, ties by rendered value ascending.
fn top_keys<K: Copy>(
    totals: impl Iterator<Item = (K, i64, String)>,
    keep: usize,
) -> Vec<(K, String)> {
    let mut ranked: Vec<(K, i64, String)> = totals.collect();
    rank(
        &mut ranked,
        |a, b| b.1.cmp(&a.1).then_with(|| a.2.cmp(&b.2)),
        keep,
    );
    ranked.into_iter().map(|(k, _, s)| (k, s)).collect()
}

#[derive(Default)]
struct FieldAgg {
    count: i64,
    ip_rows: i64,
    ips: Vec<u32>,
    /// Counts per pivot slice, keyed by [`slice_id`]: one hash lookup counts a key for the field
    /// and for its slices.
    slices: Vec<(u32, i64)>,
}

fn slice_id(pivot: usize, slot: u16) -> u32 {
    ((pivot as u32) << 16) | u32::from(slot)
}

type RowSlots = [u16; PIVOT_FIELDS.len()];

#[inline]
fn count_key<'a>(
    aggs: &mut FastMap<Key<'a>, FieldAgg>,
    key: Key<'a>,
    ip_id: u32,
    slots: &RowSlots,
) {
    let agg = aggs.entry(key).or_default();
    agg.count += 1;
    for (p, &slot) in slots.iter().enumerate() {
        if slot != NO_SLICE {
            let id = slice_id(p, slot);
            match agg.slices.iter_mut().find(|(s, _)| *s == id) {
                Some((_, n)) => *n += 1,
                None => agg.slices.push((id, 1)),
            }
        }
    }
    if ip_id != NO_IP {
        agg.ip_rows += 1;
        if agg.ips.last() != Some(&ip_id) {
            agg.ips.push(ip_id);
        }
    }
}

fn sketch_ids(ids: &mut Vec<u32>, entries: &[u32]) -> (Hll, u64) {
    ids.sort_unstable();
    ids.dedup();
    let hll = Hll::from_entries(ids.iter().map(|&id| entries[id as usize]).collect());
    (hll, ids.len() as u64)
}

/// The service's custom card fields: batch columns outside the catalog, minus system-managed
/// CMCD, RUM, edge, load-test (`lt_`) and request-id columns, which never get a dashboard card
/// (fla v3).
fn custom_fields(batches: &[&RecordBatch]) -> Vec<String> {
    let catalog: Vec<&str> = convert::columns().iter().map(|c| c.id).collect();
    let mut names: Vec<String> = Vec::new();
    for b in batches {
        for f in b.schema().fields() {
            let name = f.name().as_str();
            if !catalog.contains(&name)
                && !fields().contains(&name)
                && !crate::catalog::is_cloud_system_column(name)
                && !name.starts_with('_')
                && !names.iter().any(|n| n == name)
            {
                names.push(f.name().clone());
            }
        }
    }
    names.sort_unstable();
    names
}

fn push_hists<'b>(row: &mut Vec<(C, V<'b>)>, cols: &[C], blobs: &'b [Option<Vec<u8>>]) {
    for (&c, blob) in cols.iter().zip(blobs) {
        if let Some(b) = blob {
            row.push((c, V::Bin(b)));
        }
    }
}

fn opt_s(v: Option<&str>) -> V<'_> {
    v.map_or(V::Null, V::S)
}

/// `s` in ASCII upper (or lower) case, borrowed when it already is.
fn ascii_case(s: &str, upper: bool) -> Cow<'_, str> {
    let wrong = |b: &u8| {
        if upper {
            b.is_ascii_lowercase()
        } else {
            b.is_ascii_uppercase()
        }
    };
    if !s.bytes().any(|b| wrong(&b)) {
        Cow::Borrowed(s)
    } else if upper {
        Cow::Owned(s.to_ascii_uppercase())
    } else {
        Cow::Owned(s.to_ascii_lowercase())
    }
}

/// One `dim_totals` row: every request a field of `group` counted, and whether rows were cut.
fn push_total(out: &mut Out, bucket: i64, group: &str, field: &str, total: i64, truncated: bool) {
    out.push(&[
        (C::Bundle, V::S("dim_totals")),
        (C::Bucket, V::I(bucket)),
        (C::FieldName, V::S(field)),
        (C::Value, V::S(group)),
        (C::Requests, V::I(total)),
        (C::Truncated, V::B(truncated)),
    ]);
}

/// `(bucket, value, row)` triples of one field.
type TimedRows<'a, T> = Vec<(i64, Cow<'a, str>, T)>;

/// Timed rows of one field kept to its `keep` values with the most requests over the window.
fn top_timed<'a, T>(
    rows: FastMap<(i64, Cow<'a, str>), T>,
    requests: impl Fn(&T) -> i64,
    keep: usize,
) -> (TimedRows<'a, T>, i64, bool) {
    let mut totals: FastMap<Cow<'a, str>, i64> = FastMap::default();
    for ((_, v), t) in &rows {
        *totals.entry(v.clone()).or_default() += requests(t);
    }
    let total = totals.values().sum();
    let truncated = totals.len() > keep;
    let kept = top_keys(
        totals.into_iter().map(|(v, n)| ((), n, v.into_owned())),
        keep,
    );
    let order: FastMap<&str, usize> = kept
        .iter()
        .enumerate()
        .map(|(at, (_, v))| (v.as_str(), at))
        .collect();
    let mut out: Vec<(usize, i64, Cow<'a, str>, T)> = rows
        .into_iter()
        .filter_map(|((b, v), t)| Some((*order.get(v.as_ref())?, b, v, t)))
        .collect();
    out.sort_unstable_by_key(|r| (r.0, r.1));
    (
        out.into_iter().map(|(_, b, v, t)| (b, v, t)).collect(),
        total,
        truncated,
    )
}

fn series_row<'b>(out: &mut Out, bucket: i64, field: &str, value: &str, s: &Series<'b>) {
    let blobs = s.hists.each_ref().map(Hist::to_bytes);
    let mut row = vec![
        (C::Bundle, V::S("series5")),
        (C::Bucket, V::I(bucket)),
        (C::FieldName, V::S(field)),
        (C::Value, V::S(value)),
        (C::Requests, V::I(s.requests)),
        (C::CacheStateV2Requests, V::I(s.requests)),
        (C::Status5xx, V::I(s.s5)),
        (C::RespBytesSum, V::I(s.bytes)),
        (C::RttSum, V::I(s.rtt.0)),
        (C::RttCount, V::I(s.rtt.1)),
        (C::PlossSum, V::F(s.ploss.0)),
        (C::PlossCount, V::I(s.ploss.1)),
        (C::Label, opt_s(s.label)),
    ];
    push_hists(&mut row, &HIST_COLS, &blobs);
    out.push(&row);
}

/// `(sample_key, timestamp, batch, row)` of a `sample` row.
type SampleAt = (i64, i64, usize, usize);

/// The v3 rows (`dims`, `series5`, `series1`, `bins`, `assets`, `asset_urls`, `transport`,
/// `origin`, `urls`, `quality`, `filtered_rollups`, and their `dim_totals`) in one pass over the
/// rows, returning `sample` rows in order for [`write_sample`].
fn write_v3<'a>(
    rows: &[Rows<'a>],
    bucket: i64,
    out: &mut Out,
    filter_cols: &[[Option<FieldCol<'a>>; FILTERED_ROLLUP_FIELDS.len()]],
) -> (
    Vec<SampleAt>,
    [FastMap<Cow<'a, str>, FilteredAgg>; FILTERED_ROLLUP_FIELDS.len()],
) {
    const FIELD_DIMS: [&str; 5] = ["pop", "oip", "edge", "backend", "region"];
    let mut dims: Vec<FastMap<DimKey, Dim>> = DIMS.iter().map(|_| FastMap::default()).collect();
    let dim_at = |name: &str| DIMS.iter().position(|d| *d == name).expect("a dim");
    let (country_at, asn_at, city_at, proto_at) = (
        dim_at("country"),
        dim_at("asn"),
        dim_at("city"),
        dim_at("proto"),
    );
    let field_at = FIELD_DIMS.map(dim_at);
    let mut overall: BTreeMap<i64, Series> = BTreeMap::new();
    let mut by_proto: FastMap<(i64, Cow<str>), Series> = FastMap::default();
    let mut by_asn: FastMap<(i64, Cow<str>), Series> = FastMap::default();
    let mut header_bins: FastMap<(i64, Cow<str>), i64> = FastMap::default();
    let mut bot_bins: FastMap<(i64, Cow<str>), i64> = FastMap::default();
    // `[asset_type, cache, encoding_norm, compressed, compressible, rule_version]`.
    let mut assets: FastMap<(&str, Cow<str>, &str, bool, bool), Asset> = FastMap::default();
    // Max-heap of the smallest sample keys: (key, ts, batch, row).
    let mut sample: std::collections::BinaryHeap<SampleAt> =
        std::collections::BinaryHeap::with_capacity(SAMPLE_K + 1);
    let mut transport = Transport::default();
    let mut by_transport: FastMap<Cow<str>, Transport> = FastMap::default();
    let mut by_connection: FastMap<&str, Transport> = FastMap::default();
    let mut origin_all = Origin::default();
    let mut origin_legs: FastMap<Cow<str>, Origin> = FastMap::default();
    let mut origin_pops: FastMap<Cow<str>, Origin> = FastMap::default();
    let mut origin_series: FastMap<(i64, Cow<str>), OriginSeries> = FastMap::default();
    let mut by_url: FastMap<Cow<str>, UrlAgg> = FastMap::default();
    let mut by_raw_asn: FastMap<Cow<str>, UrlAgg> = FastMap::default();
    let mut ttl_buckets: FastMap<&'static str, i64> = FastMap::default();
    let mut map_cells: FastMap<(i64, Option<&str>, &str), MapCell> = FastMap::default();
    let mut metro_cells: FastMap<(i64, Option<&str>, &str), MapCell> = FastMap::default();
    let mut quality = Quality::default();
    let mut quality_regions: FastMap<(&str, &str), Quality> = FastMap::default();
    let mut quality_asns: FastMap<i64, Quality> = FastMap::default();
    let mut filtered: [FastMap<Cow<str>, FilteredAgg>; FILTERED_ROLLUP_FIELDS.len()] =
        Default::default();

    for (at, r) in rows.iter().enumerate() {
        let c = &r.net;
        let connection: Option<&StringArray> = col(r.batch, "transport");
        let source: Option<&StringArray> = col(r.batch, "_fla_source_fields_v1");
        let mut previous_source = None;
        let mut retrans_captured = false;
        let field_cols = FIELD_DIMS.map(|d| FieldCol::resolve(r.batch, d));
        let filter_cols = &filter_cols[at];
        let (url_col, asn_col, pop_col) = (
            FieldCol::resolve(r.batch, "url"),
            FieldCol::resolve(r.batch, "asn"),
            FieldCol::resolve(r.batch, "pop"),
        );
        for i in r.live() {
            let marker = cell(source, i);
            if marker != previous_source {
                previous_source = marker;
                retrans_captured = marker
                    .is_some_and(|value| crate::catalog::source_marker_has_field(value, "retrans"));
            }
            let ts = r.ts.value(i);
            let step = ts.div_euclid(SERIES_STEP_MS) * SERIES_STEP_MS;
            let status = cell(r.status, i);
            let cache = cell(r.cache, i);
            let ttfb = cell(r.ttfb, i);
            let elapsed = cell(r.elapsed, i);
            let ottfb = cell(r.ottfb, i);
            let rtt = c.rtt.get(i).map(|v| v.round() as i64);
            let as_name = c.as_name.get(i, false);
            let (country, city) = (c.country.get(i, false), c.city.get(i, false));
            let n = Net {
                status,
                s5: status.is_some_and(|s| (500..=599).contains(&s)),
                cache: cache_state::classify(cache),
                bytes: cell(r.resp_bytes, i).unwrap_or(0),
                lat_us: ottfb.map(|v| v as f64).or_else(|| ttfb.map(|t| t * 1e6)),
                ost: cell(r.ost, i),
                rtt,
                ploss: c.ploss.get(i),
                cwnd: c.cwnd.get(i),
                rttvar: c.rttvar.get(i),
                retrans: c.retrans.get(i).is_some_and(|v| v > 0.0),
                geo: c.lat.get(i).zip(c.lon.get(i)),
                metro: c.metro.get(i).and_then(|v| {
                    let n = v.trunc();
                    (n > 0.0 && n == v && n <= i64::MAX as f64).then_some(n as i64)
                }),
                as_name,
                country: country.unwrap_or("Unknown"),
                city: city.unwrap_or("Unknown"),
                proto: c.proto.get(i, false).unwrap_or("Other"),
                asn: c.asn.get(i).map_or(0, |v| v as i64),
                lat: [
                    lat(ttfb_us(ttfb)),
                    lat(elapsed),
                    lat(rtt),
                    lat(ottfb),
                    lat(cell(r.ottlb, i)),
                ],
            };

            for (k, col) in field_at.iter().zip(&field_cols) {
                if let Some(col) = col {
                    col.for_each_key(i, true, |key| {
                        dims[*k]
                            .entry(DimKey::K(key))
                            .or_default()
                            .add(&n, false, false);
                    });
                }
            }
            dims[country_at]
                .entry(DimKey::K(Key::S(n.country)))
                .or_default()
                .add(&n, false, false);
            dims[asn_at]
                .entry(DimKey::K(Key::I(n.asn)))
                .or_default()
                .add(&n, false, true);
            dims[city_at]
                .entry(DimKey::City(n.country, n.city))
                .or_default()
                .add(&n, true, false);
            dims[proto_at]
                .entry(DimKey::K(Key::S(n.proto)))
                .or_default()
                .add(&n, false, false);

            overall.entry(step).or_default().add(&n, false);
            by_proto
                .entry((step, Cow::Borrowed(n.proto)))
                .or_default()
                .add(&n, false);
            by_asn
                .entry((step, Cow::Owned(n.asn.to_string())))
                .or_default()
                .add(&n, true);
            if let Some(city) = city {
                map_cells.entry((step, country, city)).or_default().add(&n);
                if n.metro.is_some() {
                    metro_cells
                        .entry((step, country, city))
                        .or_default()
                        .add(&n);
                }
            }

            quality.requests += 1;
            if let Some(e) = c.tp_elapsed.get(i).filter(|e| *e > 0.0) {
                quality.throughput.0 += c.body.get(i).unwrap_or(0.0) * 8.0 / e;
                quality.throughput.1 += 1;
            }
            if let Some(country) = country {
                let q = quality_regions
                    .entry((country, c.region.get(i, false).unwrap_or("Unknown")))
                    .or_default();
                q.requests += 1;
                if let Some(r) = n.rtt {
                    q.rtt.0 += r;
                    q.rtt.1 += 1;
                }
            }
            let (client_ploss, client_rttvar) = (c.client_ploss.get(i), c.client_rttvar.get(i));
            if client_ploss.is_some() || client_rttvar.is_some() {
                let q = quality_asns.entry(n.asn).or_default();
                q.requests += 1;
                if let Some(p) = client_ploss {
                    q.ploss.0 += p;
                    q.ploss.1 += 1;
                }
                if let Some(v) = client_rttvar {
                    q.rttvar.0 += v;
                    q.rttvar.1 += 1;
                }
            }

            if let Some(h) = c.header.get(i) {
                *header_bins
                    .entry((step, Cow::Borrowed(header_bin(h))))
                    .or_default() += 1;
            }
            if let Some(sig) = cell(c.waf_sig, i) {
                for bot in verified_bots(sig) {
                    *bot_bins.entry((step, Cow::Borrowed(bot))).or_default() += 1;
                }
            }

            let url = c.url.get(i, false);
            let path = asset_path(url.unwrap_or(""));
            let encoding = c.encoding.get(i, true);
            let a = assets
                .entry((
                    url_asset_type(path),
                    ascii_case(c.cache.get(i, true).unwrap_or("UNKNOWN"), true),
                    encoding_norm(encoding),
                    encoding_compressed(encoding),
                    url_compressible(path),
                ))
                .or_default();
            a.requests += 1;
            a.bytes += c.body.get(i).map_or(0, |v| v as i64);
            a.ttfb_ms += c.ttfb_ms.get(i).unwrap_or(0.0);
            let origin = c.origin_ms.get(i).unwrap_or(0.0);
            a.origin_ms += origin;
            a.origin_requests += i64::from(origin > 0.0);

            let ottlb = cell(r.ottlb, i);
            let origin_lat = if ottfb.is_none() && n.cache.no_origin() {
                None
            } else {
                lat(n.lat_us.map(|v| v.round() as i64))
            };
            let edge = cell(r.edge, i);
            let elapsed_lat = n.lat[1];
            let (body, t_rtt, rate) = (
                c.body.get(i).map_or(0, |v| v as i64),
                lat(c.transport_rtt.get(i).map(|v| v.round() as i64)),
                c.delivery.get(i),
            );
            transport.add(body, t_rtt, n.ploss, rate, c.retrans.get(i));
            by_transport
                .entry(Cow::Borrowed(
                    c.transport_proto.get(i, false).unwrap_or("Unknown"),
                ))
                .or_default()
                .add(body, t_rtt, n.ploss, rate, c.retrans.get(i));
            let connection = match cell(connection, i) {
                Some("tcp") => "tcp",
                Some("quic") => "quic",
                _ => "Unknown",
            };
            let retrans = (connection == "tcp" && retrans_captured)
                .then(|| c.captured_retrans.counter(i))
                .flatten();
            by_connection
                .entry(connection)
                .or_default()
                .add(0, None, None, None, retrans);
            for (k, col) in filter_cols.iter().enumerate() {
                if let Some(col) = col {
                    col.for_each_key(i, true, |key| {
                        filtered[k]
                            .entry(key.render())
                            .or_default()
                            .add(&n, elapsed, rate);
                    });
                }
            }
            if let Some(raw_ct) = c.content_type.get(i, true) {
                let base = raw_ct.split(';').next().unwrap_or(raw_ct).trim();
                if !base.is_empty() {
                    filtered[CONTENT_TYPE_ROLLUP_IDX]
                        .entry(ascii_case(base, false))
                        .or_default()
                        .add(&n, elapsed, rate);
                }
            }
            if let Some(latency) = origin_lat {
                let o = OriginRow {
                    lat: latency,
                    miss: n.cache.outcome == Outcome::Miss,
                    pass: n.cache.outcome == Outcome::Pass,
                    ost: n.ost,
                    ottlb,
                    overhead: elapsed.zip(ottlb).map(|(e, l)| e - l),
                    obytes: c.obytes.get(i).map(|v| v.round() as i64),
                };
                origin_all.add(&o, true);
                origin_legs
                    .entry(Cow::Borrowed(leg(edge)))
                    .or_default()
                    .add(&o, false);
                if let Some(col) = &pop_col {
                    col.for_each_key(i, true, |key| {
                        origin_pops.entry(key.render()).or_default().add(&o, false);
                    });
                }
            }
            let s = origin_series
                .entry((
                    ts.div_euclid(MINUTE_MS) * MINUTE_MS,
                    Cow::Borrowed(leg(edge)),
                ))
                .or_default();
            s.requests += 1;
            if let Some((v, slot)) = origin_lat {
                s.lat.add_slot(v, slot);
            }
            if let Some((v, slot)) = n.lat[4] {
                s.ottlb.add_slot(v, slot);
            }
            if let Some(col) = &url_col {
                col.for_each_key(i, false, |key| {
                    let rendered = key.render();
                    let trimmed = rendered.trim();
                    let url_key = if trimmed.len() == rendered.len() {
                        rendered
                    } else {
                        Cow::Owned(trimmed.to_owned())
                    };
                    by_url
                        .entry(url_key)
                        .or_default()
                        .add(origin_lat, elapsed_lat);
                });
            }
            if let Some(col) = &asn_col {
                col.for_each_key(i, false, |key| {
                    by_raw_asn
                        .entry(key.render())
                        .or_default()
                        .add(None, elapsed_lat);
                });
            }
            if let Some(ttl) = c.ttl.get(i) {
                *ttl_buckets.entry(ttl_bucket(ttl)).or_default() += 1;
            }

            if ttfb.is_some() {
                let key = sample_key(c.req_id.get(i, false), ts, url, cell(r.ip, i), i);
                let entry = (key, ts, at, i);
                if sample.len() < SAMPLE_K {
                    sample.push(entry);
                } else if sample.peek().is_some_and(|top| entry < *top) {
                    sample.pop();
                    sample.push(entry);
                }
            }
        }
    }

    for (k, dim) in DIMS.iter().enumerate() {
        let map = std::mem::take(&mut dims[k]);
        let total: i64 = map.values().map(|d| d.requests).sum();
        let truncated = map.len() > DIM_K;
        let mut ranked: Vec<(DimKey, i64, String)> = Vec::new();
        let mut values: FastMap<DimKey, Dim> = map;
        for (key, d) in &values {
            ranked.push((*key, d.requests, key.render().into_owned()));
        }
        let kept = top_keys(ranked.into_iter(), DIM_K);
        push_total(out, bucket, "dims", dim, total, truncated);
        for (key, value) in &kept {
            let d = values.remove(key).expect("a ranked key");
            let blobs = d.hists.each_ref().map(Hist::to_bytes);
            let mut row = vec![
                (C::Bundle, V::S("dims")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(dim)),
                (C::Value, V::S(value)),
                (C::Requests, V::I(d.requests)),
                (C::CacheStateV2Requests, V::I(d.requests)),
                (C::Errors, V::I(d.errors)),
                (C::CacheHits, V::I(d.hits)),
                (C::MissRequests, V::I(d.misses)),
                (C::RespBytesSum, V::I(d.bytes)),
                (C::LatUsSum, V::F(d.lat.0)),
                (C::LatUsCount, V::I(d.lat.1)),
                (C::Ost5xxCount, V::I(d.ost5)),
                (C::OstTotalCount, V::I(d.ost)),
                (C::RttSum, V::I(d.rtt.0)),
                (C::RttCount, V::I(d.rtt.1)),
                (C::PlossSum, V::F(d.ploss.0)),
                (C::PlossCount, V::I(d.ploss.1)),
                (C::Status5xx, V::I(d.s5)),
                (C::CwndSum, V::F(d.cwnd.0)),
                (C::CwndCount, V::I(d.cwnd.1)),
                (C::RttvarSum, V::F(d.rttvar.0)),
                (C::RttvarCount, V::I(d.rttvar.1)),
                (C::RetransCount, V::I(d.retrans)),
                (C::Label, opt_s(d.label)),
            ];
            if let Some((la, lo, n)) = d.geo {
                row.extend([
                    (C::LatSum, V::F(la)),
                    (C::LonSum, V::F(lo)),
                    (C::GeoCount, V::I(n)),
                ]);
            }
            let cols = DIM_HISTS.map(|h| HIST_COLS[h]);
            push_hists(&mut row, &cols, &blobs);
            out.push(&row);
        }
    }
    drop(dims);

    let total: i64 = overall.values().map(|s| s.requests).sum();
    push_total(out, bucket, "series5", "overall", total, false);
    for (step, s) in &overall {
        series_row(out, *step, "overall", "", s);
    }
    drop(overall);
    let (proto, total, truncated) = top_timed(by_proto, |s| s.requests, DIM_K);
    push_total(out, bucket, "series5", "proto", total, truncated);
    for (step, value, s) in &proto {
        series_row(out, *step, "proto", value, s);
    }
    drop(proto);
    let (asn, total, truncated) = top_timed(by_asn, |s| s.requests, SERIES_ASN_K);
    push_total(out, bucket, "series5", "asn", total, truncated);
    for (step, value, s) in &asn {
        series_row(out, *step, "asn", value, s);
    }
    drop(asn);
    for (field, cells) in [("city", map_cells), (METRO_CITY, metro_cells)] {
        let cells: FastMap<(i64, Cow<str>), MapCell> = cells
            .into_iter()
            .map(|((step, country, city), cell)| {
                let key = serde_json::to_string(&(country, city)).expect("strings serialize");
                ((step, Cow::Owned(key)), cell)
            })
            .collect();
        let (cities, total, truncated) = top_timed(cells, |c| c.requests, SERIES_CITY_K);
        push_total(out, bucket, "series5", field, total, truncated);
        for (step, value, cell) in &cities {
            cell.push(out, *step, field, value);
        }
    }
    // Accumulated per minute; the five-minute rows merge them.
    let mut origin_series5: FastMap<(i64, Cow<str>), OriginSeries> = FastMap::default();
    for ((minute, value), s) in &origin_series {
        let step = minute.div_euclid(SERIES_STEP_MS) * SERIES_STEP_MS;
        let into = origin_series5.entry((step, value.clone())).or_default();
        into.requests += s.requests;
        into.lat.merge(&s.lat);
        into.ottlb.merge(&s.ottlb);
    }
    for (name, series) in [("series5", origin_series5), ("series1", origin_series)] {
        let (legs, total, truncated) = top_timed(series, |s| s.requests, DIM_K);
        push_total(out, bucket, name, "origin", total, truncated);
        for (step, value, s) in &legs {
            let blobs = [&s.lat, &s.ottlb].map(Hist::to_bytes);
            let mut row = vec![
                (C::Bundle, V::S(name)),
                (C::Bucket, V::I(*step)),
                (C::FieldName, V::S("origin")),
                (C::Value, V::S(value)),
                (C::Requests, V::I(s.requests)),
                (C::CacheStateV2Requests, V::I(s.requests)),
            ];
            push_hists(&mut row, &[C::TtfbHist, C::OttlbHist], &blobs);
            out.push(&row);
        }
    }

    for (field, bins) in [("req_header_size", header_bins), ("verified_bot", bot_bins)] {
        let (kept, total, truncated) = top_timed(bins, |n| *n, DIM_K);
        push_total(out, bucket, "bins", field, total, truncated);
        for (step, value, n) in &kept {
            out.push(&[
                (C::Bundle, V::S("bins")),
                (C::Bucket, V::I(*step)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Requests, V::I(*n)),
            ]);
        }
    }

    let total: i64 = assets.values().map(|a| a.requests).sum();
    let truncated = assets.len() > DIM_K;
    let kept = top_keys(
        assets.iter().map(|(k, a)| {
            let value = serde_json::to_string(&(
                k.0,
                k.1.as_ref(),
                k.2,
                u8::from(k.3),
                u8::from(k.4),
                ASSET_RULE_VERSION,
            ))
            .expect("strings serialize");
            (k, a.requests, value)
        }),
        DIM_K,
    );
    push_total(out, bucket, "assets", "asset", total, truncated);
    for (key, value) in &kept {
        let a = &assets[*key];
        out.push(&[
            (C::Bundle, V::S("assets")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("asset")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(a.requests)),
            (C::RespBytesSum, V::I(a.bytes)),
            (C::TtfbSum, V::F(a.ttfb_ms)),
            (C::OriginWaitSum, V::F(a.origin_ms)),
            (C::OriginRequests, V::I(a.origin_requests)),
        ]);
    }
    drop(kept);
    drop(assets);

    push_total(
        out,
        bucket,
        "transport",
        "overall",
        transport.requests,
        false,
    );
    transport.push(out, bucket, "overall", "");
    let (kept, total, truncated) = top_untimed(by_transport, |t| t.requests, DIM_K);
    push_total(out, bucket, "transport", "proto", total, truncated);
    for (value, t) in &kept {
        t.push(out, bucket, "proto", value);
    }
    drop(kept);

    push_total(
        out,
        bucket,
        "transport",
        "connection",
        transport.requests,
        false,
    );
    for (connection, values) in by_connection {
        values.push(out, bucket, "connection", connection);
    }

    push_total(out, bucket, "origin", "overall", origin_all.requests, false);
    origin_all.push(out, bucket, "overall", "", true);
    for (field, map) in [("edge", origin_legs), ("pop", origin_pops)] {
        let (kept, total, truncated) = top_untimed(map, |o| o.requests, DIM_K);
        push_total(out, bucket, "origin", field, total, truncated);
        for (value, o) in &kept {
            o.push(out, bucket, field, value, false);
        }
    }

    let (kept_urls, url_total, url_truncated) = top_urls(by_url, URL_K, 5);
    push_total(out, bucket, "urls", "url", url_total, url_truncated);
    for (value, u) in &kept_urls {
        u.push(out, bucket, "url", value);
    }
    let (kept_asns, asn_total, asn_truncated) = top_urls(by_raw_asn, DIM_K, 10);
    push_total(out, bucket, "urls", "asn", asn_total, asn_truncated);
    for (value, u) in &kept_asns {
        u.push(out, bucket, "asn", value);
    }
    let ttl_total: i64 = ttl_buckets.values().sum();
    push_total(out, bucket, "urls", "ttl_bucket", ttl_total, false);
    for (value, n) in &ttl_buckets {
        out.push(&[
            (C::Bundle, V::S("urls")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ttl_bucket")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(*n)),
            (C::CacheStateV2Requests, V::I(*n)),
        ]);
    }

    push_total(out, bucket, "quality", "overall", quality.requests, false);
    quality.push(out, bucket, "overall", "");
    let regions: FastMap<Cow<str>, Quality> = quality_regions
        .into_iter()
        .map(|(key, q)| {
            let key = serde_json::to_string(&key).expect("strings serialize");
            (Cow::Owned(key), q)
        })
        .collect();
    let asns: FastMap<Cow<str>, Quality> = quality_asns
        .into_iter()
        .map(|(asn, q)| (Cow::Owned(asn.to_string()), q))
        .collect();
    for (field, map) in [("asn", asns), ("region", regions)] {
        let (kept, total, truncated) = top_untimed(map, |q| q.requests, DIM_K);
        push_total(out, bucket, "quality", field, total, truncated);
        for (value, q) in &kept {
            q.push(out, bucket, field, value);
        }
    }

    (sample.into_sorted_vec(), filtered)
}

fn ttl_bucket(ttl: f64) -> &'static str {
    if ttl < 60.0 {
        "< 60s"
    } else if ttl < 3600.0 {
        "1m - 1h"
    } else if ttl < 86400.0 {
        "1h - 1d"
    } else {
        "> 1d"
    }
}

fn write_filtered_rollups(
    mut filtered: [FastMap<Cow<'_, str>, FilteredAgg>; FILTERED_ROLLUP_FIELDS.len()],
    bucket: i64,
    out: &mut Out,
) {
    for (k, &field) in FILTERED_ROLLUP_FIELDS.iter().enumerate() {
        let map = std::mem::take(&mut filtered[k]);
        let (kept, total, truncated) = top_untimed(map, |a| a.requests, filtered_rollup_cap(field));
        push_total(out, bucket, "filtered_rollups", field, total, truncated);
        for (value, agg) in &kept {
            agg.push(out, bucket, field, value);
        }
    }
}

fn write_asset_urls(rows: &[Rows], bucket: i64, out: &mut Out) {
    type AssetUrlKey<'a> = (Cow<'a, str>, Cow<'a, str>, Cow<'a, str>);
    let mut large: FastMap<AssetUrlKey<'_>, AssetUrl> = FastMap::default();
    let mut low: FastMap<AssetUrlKey<'_>, AssetUrl> = FastMap::default();
    for r in rows {
        let c = &r.net;
        for i in r.live() {
            let asset_url: Cow<'_, str> = Cow::Owned(c.url.get(i, false).unwrap_or("/").to_owned());
            let kind: Cow<'_, str> = Cow::Borrowed(asset_type(
                c.asset_type.get(i, true),
                c.content_type.get(i, false),
                Some(asset_url.as_ref()),
            ));
            let encoding: Cow<'_, str> = Cow::Owned(
                ascii_case(c.encoding.get(i, true).unwrap_or("unknown"), false).into_owned(),
            );
            let normalized_cache: Cow<'_, str> =
                Cow::Owned(ascii_case(c.cache.get(i, false).unwrap_or("OTHER"), true).into_owned());
            let large_key = (asset_url.clone(), kind.clone(), encoding);
            if matches!(large_key.2.as_ref(), "none" | "identity")
                && matches!(large_key.1.as_ref(), "JavaScript" | "CSS" | "HTML" | "JSON")
            {
                let entry = large.entry(large_key).or_default();
                entry.large_requests += 1;
                entry.large_bytes += c.body.get(i).unwrap_or(0.0) as i64;
                if let Some(status) = cell(r.status, i) {
                    entry.large_status =
                        Some(entry.large_status.map_or(status, |min| min.min(status)));
                }
            }
            if !cache_state::classify(Some(&normalized_cache)).is_hit() {
                if let Some(ttl) = c.ttl.get(i).filter(|ttl| *ttl < 3600.0) {
                    let entry = low.entry((asset_url, kind, normalized_cache)).or_default();
                    entry.low_requests += 1;
                    entry.low_ttl += ttl;
                }
            }
        }
    }
    for (field, map) in [("large", large), ("low_ttl", low)] {
        let total: i64 = map
            .values()
            .map(|a| {
                if field == "large" {
                    a.large_requests
                } else {
                    a.low_requests
                }
            })
            .sum();
        let mut ranked: Vec<_> = map.into_iter().collect();
        let truncated = ranked.len() > ASSET_URL_K;
        rank(
            &mut ranked,
            |a, b| {
                let ar = if field == "large" {
                    a.1.large_requests
                } else {
                    a.1.low_requests
                };
                let br = if field == "large" {
                    b.1.large_requests
                } else {
                    b.1.low_requests
                };
                br.cmp(&ar).then_with(|| a.0.cmp(&b.0))
            },
            ASSET_URL_K,
        );
        push_total(out, bucket, "asset_urls", field, total, truncated);
        for ((url, kind, value), a) in ranked {
            let key = serde_json::to_string(&[url.as_ref(), kind.as_ref(), value.as_ref()])
                .expect("strings serialize");
            let requests = if field == "large" {
                a.large_requests
            } else {
                a.low_requests
            };
            let mut row = vec![
                (C::Bundle, V::S("asset_urls")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(&key)),
                (C::Requests, V::I(requests)),
                (C::CacheStateV2Requests, V::I(requests)),
            ];
            if field == "large" {
                row.extend([
                    (C::RespBytesSum, V::I(a.large_bytes)),
                    (C::StatusMin, a.large_status.map_or(V::Null, V::I)),
                ]);
            } else {
                row.push((C::TtlSum, V::F(a.low_ttl)));
            }
            out.push(&row);
        }
    }
}

fn write_sample(rows: &[Rows], sample: Vec<SampleAt>, out: &mut Out) {
    for (key, ts, at, i) in sample {
        let r = &rows[at];
        out.push(&[
            (C::Bundle, V::S("sample")),
            (C::Bucket, V::I(ts)),
            (C::Value, opt_s(cell(r.cache, i))),
            (C::TtfbSum, cell(r.ttfb, i).map_or(V::Null, V::F)),
            (C::ElapsedUs, cell(r.elapsed, i).map_or(V::Null, V::I)),
            (C::OttfbUs, cell(r.ottfb, i).map_or(V::Null, V::I)),
            (
                C::RttSum,
                r.net.rtt.get(i).map_or(V::Null, |v| V::I(v.round() as i64)),
            ),
            (C::SampleKey, V::I(key)),
        ]);
    }
}

/// The `value` fields, in write order.
pub const VALUE_FIELDS: [&str; 7] = [
    "cache",
    "shield",
    "io",
    "io_both",
    "bot_name",
    "waf_signal",
    "io_pair",
];

/// Values kept per `value` field per window and bundle.
pub(super) fn value_keep(field: &str) -> usize {
    match field {
        "bot_name" | "waf_signal" | "io_pair" => VALUE_TOP_K,
        _ => DIM_K,
    }
}

const DAY_MS: i64 = 86_400_000;

/// A `bot_ua` or `tls_fp` value: requests, response bytes and the requests with an IP (`bot_ua`)
/// or a proxy type (`tls_fp`).
#[derive(Default)]
struct Tally {
    requests: i64,
    bytes: i64,
    count: i64,
}

/// A `value` row: one value of a /fastly-value field on one UTC day.
#[derive(Default)]
struct ValueAgg {
    requests: i64,
    bytes: (i64, i64),
    elapsed: (f64, i64),
    io: (i64, i64),
    ratio: (f64, i64),
}

impl ValueAgg {
    fn add_body(&mut self, body: Option<f64>) {
        self.requests += 1;
        if let Some(b) = body {
            self.bytes.0 += b as i64;
            self.bytes.1 += 1;
        }
    }

    fn push(&self, out: &mut Out, day: i64, field: &str, value: &str) {
        let mut row = vec![
            (C::Bundle, V::S("value")),
            (C::Bucket, V::I(day)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::CacheStateV2Requests, V::I(self.requests)),
        ];
        match field {
            "cache" => row.extend([
                (C::RespBytesSum, V::I(self.bytes.0)),
                (C::Count, V::I(self.bytes.1)),
                (C::ElapsedSum, V::F(self.elapsed.0)),
                (C::ElapsedCount, V::I(self.elapsed.1)),
            ]),
            "io" => row.extend([
                (C::RespBytesSum, V::I(self.bytes.0)),
                (C::Count, V::I(self.bytes.1)),
            ]),
            "io_both" => row.extend([
                (C::IoInSum, V::I(self.io.0)),
                (C::IoOutSum, V::I(self.io.1)),
            ]),
            "io_pair" => row.extend([
                (C::RatioSum, V::F(self.ratio.0)),
                (C::RatioCount, V::I(self.ratio.1)),
            ]),
            _ => {}
        }
        out.push(&row);
    }
}

/// The /security and /fastly-value rows in one pass over the rows, each with its `dim_totals`:
/// - `header_ip` `ip`: the largest request header (`value_max`) per non-empty IP, top
///   [`HEADER_IP_K`] (/security top IPs by header size);
/// - `bot_ua` `ua`: response bytes, requests and requests with a non-empty IP per non-empty user
///   agent, top [`DIM_K`] by bytes (/security bot efficiency and well-known bots);
/// - `tls_fp` `fp`: requests and proxied requests per `COALESCE(NULLIF(ja3, ''), NULLIF(ja4, ''))`,
///   and `fp_country` the requests per JSON `[fp, country]`, each top [`TLS_FP_K`] (/security
///   threat intel);
/// - `value`: per UTC day, [`VALUE_FIELDS`] (/fastly-value caching, performance, security, bots
///   and Image Optimizer);
/// - `proxy` `sample`: the [`SAMPLE_K`] rows with an RTT minimum and the smallest `sample_key`
///   (the zero-padded value), with /security proxies' columns.
fn write_ext(rows: &[Rows], bucket: i64, out: &mut Out) {
    let mut header_ips: FastMap<Cow<str>, i64> = FastMap::default();
    let mut header_rows = 0i64;
    let mut uas: FastMap<Cow<str>, Tally> = FastMap::default();
    let mut fps: FastMap<Cow<str>, Tally> = FastMap::default();
    let mut fp_countries: FastMap<(&str, &str), Tally> = FastMap::default();
    let mut values: [FastMap<(i64, Cow<str>), ValueAgg>; 7] = Default::default();
    let mut pairs: FastMap<(i64, &str, &str), ValueAgg> = FastMap::default();
    let mut proxy: std::collections::BinaryHeap<(i64, usize, usize)> =
        std::collections::BinaryHeap::with_capacity(SAMPLE_K + 1);
    let mut proxy_rows = 0i64;
    for (at, r) in rows.iter().enumerate() {
        let c = &r.net;
        for i in r.live() {
            let day = r.ts.value(i).div_euclid(DAY_MS) * DAY_MS;
            let ip = cell(r.ip, i).filter(|s| !s.is_empty());
            if let (Some(ip), Some(h)) = (ip, c.header.get(i)) {
                header_rows += 1;
                let h = h as i64;
                header_ips
                    .entry(Cow::Borrowed(ip))
                    .and_modify(|m| *m = (*m).max(h))
                    .or_insert(h);
            }
            if let Some(ua) = cell(r.ua, i).filter(|s| !s.is_empty()) {
                let t = uas.entry(Cow::Borrowed(ua)).or_default();
                t.requests += 1;
                t.bytes += cell(r.resp_bytes, i).unwrap_or(0);
                t.count += i64::from(ip.is_some());
            }
            let fp = c
                .ja3
                .get(i, true)
                .or_else(|| cell(r.ja4, i).filter(|s| !s.is_empty()));
            if let Some(fp) = fp {
                let t = fps.entry(Cow::Borrowed(fp)).or_default();
                t.requests += 1;
                t.count += i64::from(c.p_type.get(i, true).is_some());
                if let Some(country) = cell(r.country, i) {
                    fp_countries.entry((fp, country)).or_default().requests += 1;
                }
            }

            let class = c.cache.get(i, true).map_or("", cache_class);
            let body = c.body.get(i);
            let edge = cell(r.edge, i);
            let v = values[0].entry((day, Cow::Borrowed(class))).or_default();
            v.add_body(body);
            if let Some(e) = c.tp_elapsed.get(i) {
                v.elapsed.0 += e;
                v.elapsed.1 += 1;
            }
            if edge == Some(false) {
                values[1]
                    .entry((day, Cow::Borrowed(class)))
                    .or_default()
                    .requests += 1;
            }
            let out_format = c.out_format.get(i, true);
            if out_format.is_some() {
                values[2]
                    .entry((day, Cow::Borrowed(leg(edge))))
                    .or_default()
                    .add_body(body);
            }
            let io = c.io_in.get(i).zip(c.io_out.get(i));
            if let Some((io_in, io_out)) = io {
                let v = values[3].entry((day, Cow::Borrowed(""))).or_default();
                v.requests += 1;
                v.io.0 += io_in as i64;
                v.io.1 += io_out as i64;
            }
            if let Some(name) = c.bot_name.get(i, true) {
                values[4]
                    .entry((day, Cow::Borrowed(name)))
                    .or_default()
                    .requests += 1;
            }
            if let Some(sig) = cell(c.waf_sig, i) {
                for signal in sig.split(',').filter(|s| !s.is_empty()) {
                    values[5]
                        .entry((day, Cow::Borrowed(signal)))
                        .or_default()
                        .requests += 1;
                }
            }
            if let (Some(input), Some(output)) = (c.in_format.get(i, true), out_format) {
                let v = pairs.entry((day, input, output)).or_default();
                v.requests += 1;
                if let Some((io_in, io_out)) = io.filter(|(_, o)| *o != 0.0) {
                    v.ratio.0 += io_in / io_out;
                    v.ratio.1 += 1;
                }
            }

            if c.rtt_min.get(i).is_some() {
                proxy_rows += 1;
                let key = sample_key(
                    c.req_id.get(i, false),
                    r.ts.value(i),
                    c.url.get(i, false),
                    cell(r.ip, i),
                    i,
                );
                let entry = (key, at, i);
                if proxy.len() < SAMPLE_K {
                    proxy.push(entry);
                } else if proxy.peek().is_some_and(|top| entry < *top) {
                    proxy.pop();
                    proxy.push(entry);
                }
            }
        }
    }

    let (kept, _, truncated) = top_untimed(header_ips, |m| *m, HEADER_IP_K);
    push_total(out, bucket, "header_ip", "ip", header_rows, truncated);
    for (ip, max) in &kept {
        out.push(&[
            (C::Bundle, V::S("header_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip")),
            (C::Value, V::S(ip)),
            (C::ValueMax, V::I(*max)),
        ]);
    }
    drop(kept);

    let crawler_uas: FastMap<Cow<str>, (i64, i64)> = uas
        .iter()
        .filter(|(ua, _)| is_crawler_ua(ua))
        .map(|(ua, t)| (ua.clone(), (t.requests, t.bytes)))
        .collect();
    let (kept_crawlers, total_crawlers, truncated_crawlers) =
        top_untimed(crawler_uas, |&(reqs, _)| reqs, DIM_K);
    push_total(
        out,
        bucket,
        "crawler_ua",
        "ua",
        total_crawlers,
        truncated_crawlers,
    );
    for (ua, (requests, bytes)) in &kept_crawlers {
        out.push(&[
            (C::Bundle, V::S("crawler_ua")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ua")),
            (C::Value, V::S(ua)),
            (C::Requests, V::I(*requests)),
            (C::RespBytesSum, V::I(*bytes)),
        ]);
    }
    drop(kept_crawlers);

    let total = uas.values().map(|t| t.requests).sum();
    let (kept, _, truncated) = top_untimed(uas, |t| t.bytes, DIM_K);
    push_total(out, bucket, "bot_ua", "ua", total, truncated);
    for (ua, t) in &kept {
        out.push(&[
            (C::Bundle, V::S("bot_ua")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ua")),
            (C::Value, V::S(ua)),
            (C::RespBytesSum, V::I(t.bytes)),
            (C::Requests, V::I(t.requests)),
            (C::Count, V::I(t.count)),
        ]);
    }
    drop(kept);

    let countries: FastMap<Cow<str>, Tally> = fp_countries
        .into_iter()
        .map(|(key, t)| {
            let key = serde_json::to_string(&key).expect("strings serialize");
            (Cow::Owned(key), t)
        })
        .collect();
    for (field, map) in [("fp", fps), ("fp_country", countries)] {
        let (kept, total, truncated) = top_untimed(map, |t| t.requests, TLS_FP_K);
        push_total(out, bucket, "tls_fp", field, total, truncated);
        for (value, t) in &kept {
            let count = if field == "fp" {
                V::I(t.count)
            } else {
                V::Null
            };
            out.push(&[
                (C::Bundle, V::S("tls_fp")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Requests, V::I(t.requests)),
                (C::Count, count),
            ]);
        }
    }

    values[6] = pairs
        .into_iter()
        .map(|((day, input, output), v)| {
            let key = serde_json::to_string(&(input, output)).expect("strings serialize");
            ((day, Cow::Owned(key)), v)
        })
        .collect();
    for (field, map) in VALUE_FIELDS.iter().zip(values) {
        let (kept, total, truncated) = top_timed(map, |v| v.requests, value_keep(field));
        push_total(out, bucket, "value", field, total, truncated);
        for (day, value, v) in &kept {
            v.push(out, *day, field, value);
        }
    }

    push_total(
        out,
        bucket,
        "proxy",
        "sample",
        proxy_rows,
        proxy_rows > SAMPLE_K as i64,
    );
    let mut last = None;
    for (key, at, i) in proxy.into_sorted_vec() {
        // Rows sharing a key (a repeated request id) are one row, as a bundle merges them.
        if last.replace(key) == Some(key) {
            continue;
        }
        let (r, c) = (&rows[at], &rows[at].net);
        let num = |v: Option<f64>| v.map_or(V::Null, V::F);
        out.push(&[
            (C::Bundle, V::S("proxy")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("sample")),
            (C::Value, V::S(&format!("{key:019}"))),
            (C::Requests, V::I(1)),
            (C::Ip, opt_s(cell(r.ip, i))),
            (C::Asn, cell(r.asn, i).map_or(V::Null, V::I)),
            (C::RttMin, num(c.rtt_min.get(i))),
            (C::TcpRtt, num(c.proxy_rtt.get(i))),
            (C::LatSum, num(c.lat.get(i))),
            (C::LonSum, num(c.lon.get(i))),
            (C::Pop, opt_s(c.pop.get(i, false))),
            (C::Country, opt_s(cell(r.country, i))),
            (C::Label, opt_s(c.plain_city.get(i, false))),
        ]);
    }
}

const AUTH_TOKENS: [&str; 21] = [
    "login",
    "signin",
    "sign-in",
    "log-in",
    "auth",
    "oauth",
    "openid",
    "token",
    "sso",
    "saml",
    "session",
    "account",
    "password",
    "passwd",
    "passwrd",
    "credential",
    "xmlrpc",
    "mfa",
    "otp",
    "2fa",
    "verify",
];

const NEW_PROBE_TOKENS: [&str; 20] = [
    "admin",
    ".env",
    ".git",
    "wp-",
    "phpmyadmin",
    "config",
    "backup",
    "shell",
    "passwd",
    "xmlrpc",
    "actuator",
    "console",
    "cgi-bin",
    ".php",
    ".asp",
    "../../",
    "swagger",
    "api-docs",
    "graphql",
    "debug",
];

fn is_new_probe_url(url: &str) -> bool {
    !url.is_empty() && NEW_PROBE_TOKENS.iter().any(|tok| contains_ci(url, tok))
}

fn is_deep_url(url: &str) -> bool {
    url.starts_with('/') && url.bytes().filter(|&b| b == b'/').count() >= 3 && !url.contains('.')
}

fn stale_chrome_major(ua: &str) -> Option<&str> {
    if !contains_ci(ua, "chrome")
        || contains_ci(ua, "bot")
        || contains_ci(ua, "crawler")
        || contains_ci(ua, "spider")
    {
        return None;
    }
    let idx = ua.find("Chrome/")?;
    let rest = &ua[idx + "Chrome/".len()..];
    let dot = rest.find('.')?;
    let digits = &rest[..dot];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let major: u32 = digits.parse().ok()?;
    (major < 131).then_some(digits)
}

#[derive(Default)]
struct InsUrlPcrAgg {
    requests: i64,
    uncompressed: i64,
}

#[derive(Default)]
struct InsIpRsaAgg {
    requests: i64,
    count: i64,
    sum: f64,
}

#[derive(Default)]
struct InsUrlAgg {
    requests: i64,
    s5: i64,
    hit: i64,
    miss: i64,
    pass: i64,
}

#[derive(Default)]
struct InsIpAgg {
    denied: i64,
    c404: i64,
}

#[derive(Default)]
struct InsIpWinAgg {
    denied: i64,
    auth_attempts: i64,
    c404: i64,
    total_reqs: i64,
    auth_paths: Option<Hll>,
    not_found_paths: Option<Hll>,
}

#[derive(Default)]
struct InsSketchAgg {
    requests: i64,
    sketch_a: Option<Hll>,
    sketch_b: Option<Hll>,
}

#[derive(Default)]
struct InsIpHistAgg {
    requests: i64,
    sum: f64,
    sketch: Option<Hll>,
    hist: Hist,
}

pub(super) const SOURCE_CAPTURE_PROOF: &str = "!capture:bounded_v1";

fn write_insight_source_coverage(rows: &[Rows], bucket: i64, out: &mut Out) -> bool {
    let fields = crate::catalog::data()["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut common: Option<BTreeSet<String>> = None;
    let mut previous = None;
    for row in rows {
        if row.live_rows.is_empty() {
            continue;
        }
        let Some(values): Option<&StringArray> = col(row.batch, "_fla_source_fields_v1") else {
            return false;
        };
        for &i in &row.live_rows {
            if values.is_null(i) {
                return false;
            }
            let marker = values.value(i);
            if previous == Some(marker) {
                continue;
            }
            previous = Some(marker);
            let Some((_, custom)) = marker.split_once(':') else {
                return false;
            };
            let Some(bits) = crate::catalog::source_marker_bytes(marker) else {
                return false;
            };
            if common.as_ref().is_some_and(BTreeSet::is_empty) {
                continue;
            }
            let mut available = BTreeSet::new();
            for field in fields {
                let (Some(id), Some(slot)) = (field["id"].as_str(), field["wire_slot"].as_u64())
                else {
                    continue;
                };
                if bits
                    .get(slot as usize / 8)
                    .is_some_and(|byte| byte & (1 << (slot % 8)) != 0)
                {
                    available.insert(id.to_owned());
                }
            }
            for entry in custom.split(',').filter(|_| !custom.is_empty()) {
                if !entry.starts_with('!')
                    && !fields.iter().any(|field| {
                        field["id"].as_str() == Some(entry) && field["wire_slot"].as_u64().is_some()
                    })
                {
                    available.insert(entry.to_owned());
                }
            }
            match &mut common {
                Some(existing) => {
                    existing.retain(|name| available.contains(name));
                }
                None => common = Some(available),
            }
        }
    }
    push_total(
        out,
        bucket,
        "ins_source",
        "!source_coverage:complete_v1",
        0,
        false,
    );
    let Some(common) = common.filter(|fields| !fields.is_empty()) else {
        return false;
    };
    push_total(out, bucket, "ins_source", SOURCE_CAPTURE_PROOF, 0, false);
    for field in &common {
        push_total(out, bucket, "ins_source", field, 0, false);
    }
    ["edge", "pop", "prid", "rid"]
        .iter()
        .all(|f| common.contains(*f))
        && (common.contains("ottfb") || common.contains("ttfb"))
}

fn write_insight_sampling_coverage(rows: &[Rows], bucket: i64, out: &mut Out) -> bool {
    let unsampled = rows.iter().all(|row| {
        if row.live_rows.is_empty() {
            return true;
        }
        let Some(markers): Option<&StringArray> = col(row.batch, "_fla_source_fields_v1") else {
            return false;
        };
        if row.sample_prob.is_none() && row.batch.schema().field_with_name("sample_prob").is_ok() {
            return false;
        }
        let mut previous = None;
        let mut enabled = None;
        row.live_rows.iter().all(|&i| {
            if markers.is_null(i) {
                return false;
            }
            let marker = markers.value(i);
            if previous != Some(marker) {
                enabled = crate::catalog::source_marker_complete_probability_v2(marker);
                previous = Some(marker);
            }
            let Some(enabled) = enabled else {
                return false;
            };
            let prob = row
                .sample_prob
                .filter(|prob| prob.is_valid(i))
                .map(|prob| prob.value(i));
            if enabled {
                prob == Some(1.0)
            } else {
                prob.is_none()
            }
        })
    });
    if unsampled {
        push_total(
            out,
            bucket,
            "ins_source",
            "!sampling:unsampled_v2",
            0,
            false,
        );
    }
    unsampled
}

fn write_insight_status_coverage(rows: &[Rows], bucket: i64, out: &mut Out) {
    if rows.iter().all(|row| {
        row.live_rows
            .iter()
            .all(|&i| cell(row.status, i).is_some_and(|status| status > 0))
    }) {
        push_total(out, bucket, "ins_source", "!status:positive_v1", 0, false);
    }
}

/// The /insights and /shielding URL/IP/route rows (`ins_url`, `ins_ip`, and `shield_routes`), in [`GROUPS`] order.
fn write_insights(rows: &[Rows], bucket: i64, out: &mut Out) {
    let mut ins_urls: FastMap<Cow<str>, InsUrlAgg> = FastMap::default();
    let mut ins_url_pcr: FastMap<Cow<str>, InsUrlPcrAgg> = FastMap::default();
    let mut ins_ips: FastMap<Cow<str>, InsIpAgg> = FastMap::default();
    let mut ins_ip_win: FastMap<Cow<str>, InsIpWinAgg> = FastMap::default();
    let mut ins_ip_rsa: FastMap<Cow<str>, InsIpRsaAgg> = FastMap::default();
    let mut fp_cov_ja4: i64 = 0;
    let mut fp_cov_ja3: i64 = 0;
    let mut stale_browsers: FastMap<&str, InsSketchAgg> = FastMap::default();
    let mut ip_ls: FastMap<Cow<str>, InsIpHistAgg> = FastMap::default();
    let mut ip_odc: FastMap<Cow<str>, InsSketchAgg> = FastMap::default();
    let mut ip_ca: FastMap<Cow<str>, InsIpHistAgg> = FastMap::default();
    let mut ip_sh: FastMap<Cow<str>, InsSketchAgg> = FastMap::default();
    let mut rfd_ja4: FastMap<Cow<str>, InsSketchAgg> = FastMap::default();
    let mut rfd_ja3: FastMap<Cow<str>, InsSketchAgg> = FastMap::default();
    for r in rows {
        let url_col = FieldCol::resolve(r.batch, "url");
        for i in r.live() {
            let status = cell(r.status, i);
            let cache = cell(r.cache, i);
            if let Some(col) = &url_col {
                let s5 = i64::from(status.is_some_and(|s| s >= 500));
                let state = cache_state::classify(cache);
                let hit = i64::from(state.is_hit());
                let miss = i64::from(state.outcome == Outcome::Miss);
                let pass = i64::from(state.outcome == Outcome::Pass);
                let has_pcr_encoding = !r.net.encoding.0.is_empty()
                    && status == Some(200)
                    && cell(r.resp_bytes, i).is_some_and(|b| b >= 1024);
                let uncompressed = if has_pcr_encoding {
                    let enc = r.net.encoding.get(i, true).unwrap_or("");
                    !contains_ci(enc, "gzip")
                        && !contains_ci(enc, "br")
                        && !contains_ci(enc, "zstd")
                        && !contains_ci(enc, "deflate")
                } else {
                    false
                };
                col.for_each_key(i, false, |key| {
                    let rendered = key.render();
                    let compressible = has_pcr_encoding
                        && [".js", ".css", ".html", ".json", ".svg", ".xml", ".txt"]
                            .iter()
                            .any(|ext| contains_ci(&rendered, ext));
                    if compressible {
                        let pcr = ins_url_pcr.entry(rendered.clone()).or_default();
                        pcr.requests += 1;
                        if uncompressed {
                            pcr.uncompressed += 1;
                        }
                    }
                    let u = ins_urls.entry(rendered).or_default();
                    u.requests += 1;
                    u.s5 += s5;
                    u.hit += hit;
                    u.miss += miss;
                    u.pass += pass;
                });
            }
            let ip = cell(r.ip, i).filter(|s| !s.is_empty());
            if let Some(ip_s) = ip {
                if !r.net.header.0.is_empty() {
                    let rsa = ins_ip_rsa.entry(Cow::Borrowed(ip_s)).or_default();
                    rsa.requests += 1;
                    if let Some(bytes) = r.net.header.get(i) {
                        rsa.count += 1;
                        rsa.sum += bytes;
                    }
                }
            }
            if cell(r.ja4, i).is_some_and(|s| !s.is_empty()) {
                fp_cov_ja4 += 1;
            }
            if r.net.ja3.get(i, true).is_some() {
                fp_cov_ja3 += 1;
            }
            if let Some(ua) = cell(r.ua, i).filter(|s| !s.is_empty()) {
                if let Some(major) = stale_chrome_major(ua) {
                    let sb = stale_browsers.entry(major).or_default();
                    sb.requests += 1;
                    if let Some(ip_s) = ip {
                        sb.sketch_a
                            .get_or_insert_with(Hll::default)
                            .add_hash(hll_hash(ip_s));
                    }
                }
            }
            let p_type = r.net.p_type.get(i, true);
            if p_type != Some("hosting") {
                let asn_key = r.net.asn.get(i).map(|v| (v as i64).to_string());
                if let Some(fp) = cell(r.ja4, i).filter(|s| !s.is_empty()) {
                    let agg = rfd_ja4.entry(Cow::Borrowed(fp)).or_default();
                    agg.requests += 1;
                    if let Some(ip_s) = ip {
                        agg.sketch_a
                            .get_or_insert_with(Hll::default)
                            .add_hash(hll_hash(ip_s));
                    }
                    if let Some(asn_s) = asn_key.as_deref() {
                        agg.sketch_b
                            .get_or_insert_with(Hll::default)
                            .add_hash(hll_hash(asn_s));
                    }
                }
                if let Some(fp) = r.net.ja3.get(i, true) {
                    let agg = rfd_ja3.entry(Cow::Borrowed(fp)).or_default();
                    agg.requests += 1;
                    if let Some(ip_s) = ip {
                        agg.sketch_a
                            .get_or_insert_with(Hll::default)
                            .add_hash(hll_hash(ip_s));
                    }
                    if let Some(asn_s) = asn_key.as_deref() {
                        agg.sketch_b
                            .get_or_insert_with(Hll::default)
                            .add_hash(hll_hash(asn_s));
                    }
                }
            }
            let Some(ip) = ip else {
                continue;
            };
            let win = ins_ip_win.entry(Cow::Borrowed(ip)).or_default();
            win.total_reqs += 1;
            let raw_url = r.net.plain_url.get(i, true);
            // ASCII case fold differs from RE2's Unicode `i` only for U+212A and U+017F.
            if raw_url.is_some_and(|url| AUTH_TOKENS.iter().any(|tok| contains_ci(url, tok))) {
                win.auth_attempts += 1;
                if let Some(u) = raw_url.filter(|u| !u.is_empty()) {
                    win.auth_paths
                        .get_or_insert_with(Hll::default)
                        .add_hash(hll_hash(u));
                }
                if matches!(status, Some(401 | 403)) {
                    win.denied += 1;
                    ins_ips.entry(Cow::Borrowed(ip)).or_default().denied += 1;
                }
            }
            if status == Some(404) {
                win.c404 += 1;
                ins_ips.entry(Cow::Borrowed(ip)).or_default().c404 += 1;
                if let Some(u) = raw_url.filter(|u| !u.is_empty()) {
                    win.not_found_paths
                        .get_or_insert_with(Hll::default)
                        .add_hash(hll_hash(u));
                }
            }
            if let Some(u) = raw_url.filter(|u| is_new_probe_url(u)) {
                let ls = ip_ls.entry(Cow::Borrowed(ip)).or_default();
                ls.requests += 1;
                ls.sketch
                    .get_or_insert_with(Hll::default)
                    .add_hash(hll_hash(u));
                ls.hist.add(r.ts.value(i).div_euclid(1000));
            }
            if let Some(u) = raw_url.filter(|u| is_deep_url(u)) {
                let no_ref = r
                    .net
                    .referer
                    .get(i, false)
                    .is_none_or(|rf| rf.is_empty() || rf == "-");
                if no_ref {
                    let odc = ip_odc.entry(Cow::Borrowed(ip)).or_default();
                    odc.requests += 1;
                    odc.sketch_a
                        .get_or_insert_with(Hll::default)
                        .add_hash(hll_hash(u));
                }
            }
            if let Some(cr) = r.net.conn_requests.get(i).filter(|&v| v > 0.0) {
                let ca = ip_ca.entry(Cow::Borrowed(ip)).or_default();
                ca.requests += 1;
                ca.sum += cr;
                ca.hist.add(cr.round() as i64);
            }
            if let Some(sid) = r.net.edge_sid.get(i, true) {
                let sh = ip_sh.entry(Cow::Borrowed(ip)).or_default();
                sh.requests += 1;
                sh.sketch_a
                    .get_or_insert_with(Hll::default)
                    .add_hash(hll_hash(sid));
            }
        }
    }

    let (kept, total, truncated) = top_untimed(ins_urls, |u| u.requests, INS_URL_K);
    push_total(out, bucket, "ins_url", "url", total, truncated);
    // Error tracking must not grow with the unbounded pre-cut URL cardinality.
    let mut url_errors: FastMap<&str, i64> =
        kept.iter().map(|(value, _)| (value.as_ref(), 0)).collect();
    for r in rows {
        let Some(col) = FieldCol::resolve(r.batch, "url") else {
            continue;
        };
        for &i in &r.live_rows {
            if cell(r.status, i).is_some_and(|status| status >= 400) {
                col.for_each_key(i, false, |key| {
                    if let Some(count) = url_errors.get_mut(key.render().as_ref()) {
                        *count += r.row_weight(i) as i64;
                    }
                });
            }
        }
    }
    push_total(out, bucket, "ins_source", "!probe_url:errors_v1", 0, false);
    for (value, u) in &kept {
        out.push(&[
            (C::Bundle, V::S("ins_url")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("url")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(u.requests)),
            (C::CacheStateV2Requests, V::I(u.requests)),
            (C::Errors, V::I(url_errors[value.as_ref()])),
            (C::Status5xx, V::I(u.s5)),
            (C::HitRequests, V::I(u.hit)),
            (C::MissRequests, V::I(u.miss)),
            (C::PassRequests, V::I(u.pass)),
        ]);
    }

    let (kept_pcr, total_pcr, truncated_pcr) = top_untimed(ins_url_pcr, |u| u.requests, INS_URL_K);
    push_total(out, bucket, "ins_url", "pcr", total_pcr, truncated_pcr);
    for (value, u) in &kept_pcr {
        out.push(&[
            (C::Bundle, V::S("ins_url")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("pcr")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(u.requests)),
            (C::CacheStateV2Requests, V::I(u.requests)),
            (C::Count, V::I(u.uncompressed)),
        ]);
    }

    let (kept, total, truncated) = top_untimed(ins_ips, |x| x.denied + x.c404, INS_IP_K);
    push_total(out, bucket, "ins_ip", "ip", total, truncated);
    for (value, x) in &kept {
        out.push(&[
            (C::Bundle, V::S("ins_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(x.denied + x.c404)),
            (C::Errors, V::I(x.denied)),
            (C::Count, V::I(x.c404)),
        ]);
    }

    let total_win: i64 = ins_ip_win.values().map(|x| x.total_reqs).sum();
    let truncated_win = ins_ip_win.len() > INS_IP_K;
    let mut ranked_win: Vec<(Cow<str>, InsIpWinAgg)> = ins_ip_win.into_iter().collect();
    rank(
        &mut ranked_win,
        |a, b| {
            (b.1.denied + b.1.c404, b.1.total_reqs)
                .cmp(&(a.1.denied + a.1.c404, a.1.total_reqs))
                .then_with(|| a.0.cmp(&b.0))
        },
        INS_IP_K,
    );
    push_total(out, bucket, "ins_ip", "ip_win", total_win, truncated_win);
    for (value, x) in &ranked_win {
        let auth_blob = x.auth_paths.as_ref().map(Hll::to_bytes);
        let nf_blob = x.not_found_paths.as_ref().map(Hll::to_bytes);
        let mut row = vec![
            (C::Bundle, V::S("ins_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip_win")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(x.denied + x.c404)),
            (C::Errors, V::I(x.denied)),
            (C::Count, V::I(x.c404)),
            (C::AuthAttempts, V::I(x.auth_attempts)),
            (C::IpTotalReqs, V::I(x.total_reqs)),
        ];
        if let Some(b) = auth_blob.as_deref() {
            row.push((C::AuthPathSketch, V::Bin(b)));
        }
        if let Some(b) = nf_blob.as_deref() {
            row.push((C::NotFoundPathSketch, V::Bin(b)));
        }
        out.push(&row);
    }

    let stale_map: FastMap<Cow<str>, InsSketchAgg> = stale_browsers
        .into_iter()
        .map(|(major, agg)| (Cow::Owned(format!("Chrome {major}")), agg))
        .collect();
    push_total(
        out,
        bucket,
        "ins_source",
        "!stale_browser:exact_v1",
        0,
        false,
    );

    for (field, map) in [
        ("stale_browser", stale_map),
        ("ip_odc", ip_odc),
        ("ip_sh", ip_sh),
        ("rfd_ja4", rfd_ja4),
        ("rfd_ja3", rfd_ja3),
    ] {
        let (kept, total, truncated) = top_untimed(map, |x| x.requests, INS_IP_K);
        push_total(out, bucket, "ins_ip", field, total, truncated);
        for (value, x) in &kept {
            let blob_a = x.sketch_a.as_ref().map(Hll::to_bytes);
            let blob_b = x.sketch_b.as_ref().map(Hll::to_bytes);
            let mut row = vec![
                (C::Bundle, V::S("ins_ip")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Requests, V::I(x.requests)),
            ];
            if let Some(b) = blob_a.as_deref() {
                row.push((C::AuthPathSketch, V::Bin(b)));
            }
            if let Some(b) = blob_b.as_deref() {
                row.push((C::NotFoundPathSketch, V::Bin(b)));
            }
            out.push(&row);
        }
    }

    for (field, map) in [("ip_ls", ip_ls), ("ip_ca", ip_ca)] {
        let (kept, total, truncated) = top_untimed(map, |x| x.requests, INS_IP_K);
        push_total(out, bucket, "ins_ip", field, total, truncated);
        for (value, x) in &kept {
            let blob = x.sketch.as_ref().map(Hll::to_bytes);
            let h_blob = x.hist.to_bytes();
            let mut row = vec![
                (C::Bundle, V::S("ins_ip")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Requests, V::I(x.requests)),
            ];
            if field == "ip_ca" {
                row.push((C::ElapsedSum, V::F(x.sum)));
            }
            if let Some(b) = blob.as_deref() {
                row.push((C::AuthPathSketch, V::Bin(b)));
            }
            if let Some(h) = h_blob.as_deref() {
                row.push((C::ElapsedHist, V::Bin(h)));
            }
            out.push(&row);
        }
    }

    let (kept_rsa, total_rsa, truncated_rsa) = top_untimed(ins_ip_rsa, |x| x.sum as i64, INS_IP_K);
    push_total(out, bucket, "ins_ip", "ip_rsa", total_rsa, truncated_rsa);
    for (value, x) in &kept_rsa {
        out.push(&[
            (C::Bundle, V::S("ins_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip_rsa")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(x.requests)),
            (C::Count, V::I(x.count)),
            (C::ElapsedSum, V::F(x.sum)),
        ]);
    }

    push_total(
        out,
        bucket,
        "ins_ip",
        "fp_cov",
        fp_cov_ja4 + fp_cov_ja3,
        false,
    );
    for (field_name, count) in [("ja4", fp_cov_ja4), ("ja3", fp_cov_ja3)] {
        if count > 0 {
            out.push(&[
                (C::Bundle, V::S("ins_ip")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S("fp_cov")),
                (C::Value, V::S(field_name)),
                (C::Requests, V::I(count)),
            ]);
        }
    }
}

#[derive(Default)]
struct InsLatAgg {
    requests: i64,
    elapsed: Hist,
}

impl InsLatAgg {
    fn add(&mut self, elapsed: Option<(i64, i16)>) {
        self.requests += 1;
        if let Some((v, slot)) = elapsed {
            self.elapsed.add_slot(v, slot);
        }
    }

    fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        let blobs = [self.elapsed.to_bytes()];
        let mut row = vec![
            (C::Bundle, V::S("ins_lat")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::I(self.requests)),
            (C::ElapsedCount, V::I(self.elapsed.count() as i64)),
        ];
        push_hists(&mut row, &[C::ElapsedHist], &blobs);
        out.push(&row);
    }
}

#[derive(Default)]
struct InsAsnAgg {
    requests: i64,
    hosting: i64,
}

#[derive(Default)]
struct InsAsnHealthAgg {
    requests: i64,
    ploss: (f64, i64),
    rttvar: (f64, i64),
    retrans: (f64, i64),
}

/// The /insights latency, delivery, ASN hosting, and content-type rows (`ins_lat` over `city`,
/// `pop`, `metro_dr`, `asn_metro` and `ins_asn` over `asn`, `health`, `c_type_mix`), in [`GROUPS`] order.
fn write_insights_lat_asn(rows: &[Rows], bucket: i64, out: &mut Out) {
    let mut cities: FastMap<(&str, Option<&str>, Option<&str>), InsLatAgg> = FastMap::default();
    let mut pops: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    let mut server_regions: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    let mut ottfb_all = InsLatAgg::default();
    let mut ts_connect = InsLatAgg::default();
    let mut ts_read = InsLatAgg::default();
    let mut metro_dr: FastMap<i64, InsLatAgg> = FastMap::default();
    let mut asn_metro: FastMap<(i64, i64), InsLatAgg> = FastMap::default();
    let mut asns: FastMap<Cow<str>, InsAsnAgg> = FastMap::default();
    let mut asn_health: FastMap<Cow<str>, InsAsnHealthAgg> = FastMap::default();
    let mut c_type_mix: FastMap<(&str, Option<&str>), i64> = FastMap::default();
    for r in rows {
        let asn_col = FieldCol::resolve(r.batch, "asn");
        // Insight source markers certify only the wire fields, not custom /network aliases.
        let ploss_col = Num::new(r.batch, &[("ploss", 1.0)]);
        let rttvar_col = Num::new(r.batch, &[("rtt_var", 1.0)]);
        for i in r.live() {
            let elapsed_lat = lat(cell(r.elapsed, i));
            if let Some(city) = r.net.plain_city.get(i, true) {
                let region = r.net.plain_region.get(i, false);
                let country = cell(r.country, i);
                cities
                    .entry((city, region, country))
                    .or_default()
                    .add(elapsed_lat);
            }
            if let Some(pop) = r.net.pop.get(i, true) {
                pops.entry(Cow::Borrowed(pop)).or_default().add(elapsed_lat);
            }
            if let Some(server_region) = r.net.server_region.get(i, true) {
                server_regions
                    .entry(Cow::Borrowed(server_region))
                    .or_default()
                    .add(elapsed_lat);
            }
            let ottfb_us = cell(r.ottfb, i);
            if let Some(us) = ottfb_us {
                ottfb_all.add(lat(Some(us)));
            }
            if let Some(oconnect_ms) = r.net.oconnect_ms.get(i).filter(|v| v.is_finite()) {
                let connect_us = (oconnect_ms * 1000.0).round() as i64;
                ts_connect.add(lat(Some(connect_us)));
                if let Some(us) = ottfb_us {
                    let read_us = (us as f64 - oconnect_ms * 1000.0).max(0.0).round() as i64;
                    ts_read.add(lat(Some(read_us)));
                }
            }
            let metro = r.net.metro.get(i).and_then(|v| {
                let n = v.trunc();
                (n > 0.0 && n == v && n <= i64::MAX as f64).then_some(n as i64)
            });
            if let Some(m) = metro {
                if let Some(dr) = r.net.delivery.get(i).filter(|&v| v > 0.0) {
                    let dr_i = dr.round() as i64;
                    if dr_i > 0 {
                        metro_dr.entry(m).or_default().add(lat(Some(dr_i)));
                    }
                }
                if cell(r.country, i) == Some("US") {
                    if let (Some(asn_v), Some(rtt)) = (
                        cell(r.asn, i).or_else(|| r.net.asn.get(i).map(|v| v as i64)),
                        cell(r.tcp_rtt, i).filter(|&v| v > 0),
                    ) {
                        asn_metro.entry((asn_v, m)).or_default().add(lat(Some(rtt)));
                    }
                }
            }
            if let Some(col) = &asn_col {
                let p_type = r.net.p_type.get(i, true);
                let ploss = ploss_col.get(i);
                let rttvar = rttvar_col.get(i);
                let retrans = r.net.captured_retrans.get(i);
                col.for_each_key(i, false, |key| {
                    let key_s = key.render();
                    if let Some(pt) = p_type {
                        let a = asns.entry(key_s.clone()).or_default();
                        a.requests += 1;
                        a.hosting += i64::from(pt == "hosting");
                    }
                    let h = asn_health.entry(key_s).or_default();
                    h.requests += 1;
                    if let Some(v) = ploss {
                        h.ploss.0 += v;
                        h.ploss.1 += 1;
                    }
                    if let Some(v) = rttvar {
                        h.rttvar.0 += v;
                        h.rttvar.1 += 1;
                    }
                    if let Some(v) = retrans {
                        h.retrans.0 += v;
                        h.retrans.1 += 1;
                    }
                });
            }
            if let Some(c_type) = r.net.c_type.get(i, true) {
                let c_speed = r.net.c_speed.get(i, false);
                *c_type_mix.entry((c_type, c_speed)).or_default() += 1;
            }
        }
    }

    let cities_json: FastMap<Cow<str>, InsLatAgg> = cities
        .into_iter()
        .map(|(k, v)| {
            (
                Cow::Owned(serde_json::to_string(&k).expect("strings serialize")),
                v,
            )
        })
        .collect();
    let (kept_cities, total, truncated) = top_untimed(cities_json, |x| x.requests, SERIES_CITY_K);
    push_total(out, bucket, "ins_lat", "city", total, truncated);
    for (value, x) in &kept_cities {
        x.push(out, bucket, "city", value);
    }

    let (kept_pops, total, truncated) = top_untimed(pops, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "pop", total, truncated);
    for (value, x) in &kept_pops {
        x.push(out, bucket, "pop", value);
    }

    let (kept_regions, total, truncated) = top_untimed(server_regions, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "server_region", total, truncated);
    for (value, x) in &kept_regions {
        x.push(out, bucket, "server_region", value);
    }

    let mut ottfb_map: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    if ottfb_all.requests > 0 {
        ottfb_map.insert(Cow::Borrowed("all"), ottfb_all);
    }
    let (kept_ottfb, total, truncated) = top_untimed(ottfb_map, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "ottfb", total, truncated);
    for (value, x) in &kept_ottfb {
        x.push(out, bucket, "ottfb", value);
    }

    let mut timeout_map: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    if ts_connect.requests > 0 {
        timeout_map.insert(Cow::Borrowed("connect"), ts_connect);
    }
    if ts_read.requests > 0 {
        timeout_map.insert(Cow::Borrowed("read"), ts_read);
    }
    let (kept_ts, total, truncated) = top_untimed(timeout_map, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "timeout_split", total, truncated);
    for (value, x) in &kept_ts {
        x.push(out, bucket, "timeout_split", value);
    }

    let metro_map: FastMap<Cow<str>, InsLatAgg> = metro_dr
        .into_iter()
        .map(|(m, v)| (Cow::Owned(m.to_string()), v))
        .collect();
    let (kept_metros, total, truncated) = top_untimed(metro_map, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "metro_dr", total, truncated);
    for (value, x) in &kept_metros {
        x.push(out, bucket, "metro_dr", value);
    }

    let asn_metro_map: FastMap<Cow<str>, InsLatAgg> = asn_metro
        .into_iter()
        .map(|(k, v)| {
            (
                Cow::Owned(serde_json::to_string(&k).expect("ints serialize")),
                v,
            )
        })
        .collect();
    let (kept_asn_metro, total, truncated) = top_untimed(asn_metro_map, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "asn_metro", total, truncated);
    for (value, x) in &kept_asn_metro {
        x.push(out, bucket, "asn_metro", value);
    }

    let (kept_asns, total, truncated) = top_untimed(asns, |x| x.requests, INS_ASN_K);
    push_total(out, bucket, "ins_asn", "asn", total, truncated);
    for (value, x) in &kept_asns {
        out.push(&[
            (C::Bundle, V::S("ins_asn")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("asn")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(x.requests)),
            (C::Count, V::I(x.hosting)),
        ]);
    }

    let (kept_health, total, truncated) = top_untimed(asn_health, |x| x.requests, INS_ASN_K);
    push_total(out, bucket, "ins_asn", "health", total, truncated);
    for (value, x) in &kept_health {
        out.push(&[
            (C::Bundle, V::S("ins_asn")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("health")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(x.requests)),
            (C::PlossSum, V::F(x.ploss.0)),
            (C::PlossCount, V::I(x.ploss.1)),
            (C::RttvarSum, V::F(x.rttvar.0)),
            (C::RttvarCount, V::I(x.rttvar.1)),
            (C::RetransSum, V::F(x.retrans.0)),
            (C::RetransCount, V::I(x.retrans.1)),
        ]);
    }

    let c_type_map: FastMap<Cow<str>, i64> = c_type_mix
        .into_iter()
        .map(|(k, n)| {
            (
                Cow::Owned(serde_json::to_string(&k).expect("strings serialize")),
                n,
            )
        })
        .collect();
    let (kept_ct, total, truncated) = top_untimed(c_type_map, |n| *n, DIM_K);
    push_total(out, bucket, "ins_asn", "c_type_mix", total, truncated);
    if rows.iter().all(|r| {
        r.live_rows.is_empty()
            || (col::<StringArray>(r.batch, "c_type").is_some()
                && col::<StringArray>(r.batch, "c_speed").is_some())
    }) {
        push_total(out, bucket, "ins_source", "!c_type_mix:exact_v1", 0, false);
    }
    for (value, n) in &kept_ct {
        out.push(&[
            (C::Bundle, V::S("ins_asn")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("c_type_mix")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(*n)),
        ]);
    }
}

#[derive(Default)]
struct ShieldRouteAgg {
    requests: i64,
    overhead: Hist,
    errors: i64,
}

// Only ingest windows carry join inputs. Keep raw request IDs out of summaries and
// put this in a separate column so browser projections never download the index.
pub(super) const SHIELD_JOIN: &str = "shield_join_v1";
pub(super) const SHIELD_LEG_BYTES: usize = 24;
pub(super) const SHIELD_JOIN_LIMIT: usize = 65_536 * SHIELD_LEG_BYTES;

fn shield_legs(rows: &[Rows]) -> Option<Vec<u8>> {
    let count = rows.iter().map(|r| r.live_rows.len()).sum::<usize>();
    if count == 0 || count > SHIELD_JOIN_LIMIT / SHIELD_LEG_BYTES {
        return None;
    }
    let mut legs = Vec::with_capacity(count * SHIELD_LEG_BYTES);
    for r in rows {
        for &i in &r.live_rows {
            let edge = cell(r.edge, i)?;
            let id = (if edge { &r.net.rid } else { &r.net.prid }).get(i, true)?;
            let pop = r.net.pop.get(i, true)?;
            if pop.len() != 3 || !pop.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return None;
            }
            let us = cell(r.ottfb, i).or_else(|| ttfb_us(cell(r.ttfb, i)));
            let time = match us {
                None => u32::MAX,
                Some(v) if (0..i64::from(u32::MAX)).contains(&v) => v as u32,
                _ => return None,
            };
            legs.extend_from_slice(&Sha256::digest(id.as_bytes())[..16]);
            legs.extend(pop.bytes().map(|b| b.to_ascii_uppercase()));
            legs.push(u8::from(edge));
            legs.extend_from_slice(&time.to_le_bytes());
        }
    }
    Some(legs)
}

fn with_shield_legs(batch: RecordBatch, legs: Vec<u8>) -> Result<RecordBatch, String> {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(SHIELD_JOIN, DataType::Binary, true)));
    let mut arrays = batch.columns().to_vec();
    let mut index = BinaryBuilder::with_capacity(batch.num_rows(), legs.len());
    index.append_value(legs);
    index.append_nulls(batch.num_rows() - 1);
    arrays.push(Arc::new(index.finish()));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|_| "summary_batch".into())
}

fn write_shield_routes(rows: &[Rows], bucket: i64, out: &mut Out) {
    let mut shields: FastMap<&str, Vec<(&str, Option<i64>)>> = FastMap::default();
    for r in rows {
        for i in r.live() {
            if leg(cell(r.edge, i)) != "false" {
                continue;
            }
            let Some(prid) = r.net.prid.get(i, true) else {
                continue;
            };
            let pop = r.net.pop.get(i, false).unwrap_or("");
            let us = cell(r.ottfb, i).or_else(|| ttfb_us(cell(r.ttfb, i)));
            shields.entry(prid).or_default().push((pop, us));
        }
    }

    let mut routes: FastMap<Cow<str>, ShieldRouteAgg> = FastMap::default();
    for r in rows {
        for i in r.live() {
            if leg(cell(r.edge, i)) != "true" {
                continue;
            }
            let Some(rid) = r.net.rid.get(i, true) else {
                continue;
            };
            let Some(matched) = shields.get(rid) else {
                continue;
            };
            let e_pop = r.net.pop.get(i, false).unwrap_or("");
            let e_us = cell(r.ottfb, i).or_else(|| ttfb_us(cell(r.ttfb, i)));
            for &(s_pop, s_us) in matched {
                let key = serde_json::to_string(&(e_pop, s_pop)).expect("strings serialize");
                let agg = routes.entry(Cow::Owned(key)).or_default();
                agg.requests += 1;
                if let (Some(e), Some(s)) = (e_us, s_us) {
                    let delta = e - s;
                    agg.overhead.add(delta);
                    if delta < 0 {
                        agg.errors += 1;
                    }
                }
            }
        }
    }

    let (kept, total, truncated) = top_untimed(routes, |x| x.requests, SHIELD_ROUTE_K);
    push_total(out, bucket, "shield_routes", "route", total, truncated);
    for (value, x) in &kept {
        let mut row = vec![
            (C::Bundle, V::S("shield_routes")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("route")),
            (C::Value, V::S(value)),
            (C::Requests, V::I(x.requests)),
            (C::Errors, V::I(x.errors)),
        ];
        let blobs = [&x.overhead].map(Hist::to_bytes);
        push_hists(&mut row, &[C::OverheadHist], &blobs);
        out.push(&row);
    }
}

/// Builds the summary for the rows of one window `[start, end)` (seconds). Deterministic: the
/// same batches in the same order give the same bytes. Heap: one field's value map at a time
/// (about rows x 48 bytes plus 4 bytes per IP row), plus at most `IP_TOP_K` sketches per field
/// (4 bytes per distinct IP while sparse, 4 KiB once dense past 1,024) and `TOP_K` rows per field
/// in the output builders.
pub fn write_summary(batches: &[&RecordBatch], start: i64) -> Result<Vec<u8>, String> {
    let bucket = start * 1000;
    let mut ip_table = IpTable::default();
    let rows: Vec<Rows> = batches
        .iter()
        .filter_map(|b| Rows::new(b, &mut ip_table))
        .collect();
    let mut out = Out::new();

    let mut ov = Overview::default();
    let mut ov_hists: [Hist; 5] = Default::default();
    let mut minutes: BTreeMap<i64, Minute> = BTreeMap::new();
    let mut slices = FilterSlices::new(&rows);
    let pivots = &mut slices.pivots;
    for (b, r) in rows.iter().enumerate() {
        for i in r.live() {
            let status = cell(r.status, i);
            let cache = cell(r.cache, i);
            let bytes = cell(r.resp_bytes, i);
            let ttfb = cell(r.ttfb, i);
            let elapsed = cell(r.elapsed, i);
            let ottfb = cell(r.ottfb, i);
            let ottlb = cell(r.ottlb, i);
            let rtt = r.net.rtt.get(i).map(|v| v.round() as i64);
            for (h, v) in ov_hists
                .iter_mut()
                .zip([ttfb_us(ttfb), elapsed, rtt, ottfb, ottlb])
            {
                if let Some(v) = v {
                    h.add(v);
                }
            }
            let state = cache_state::classify(cache);
            let minute_cache = cache.map(|c| (c, state));
            let minute = r.ts.value(i).div_euclid(60_000);
            minutes
                .entry(minute)
                .or_default()
                .add(status, minute_cache, bytes, ttfb);
            for p in pivots.iter_mut() {
                let s = p.slot[b][i];
                if s != NO_SLICE {
                    let s = usize::from(s);
                    p.minutes[s]
                        .entry(minute)
                        .or_default()
                        .add(status, minute_cache, bytes, ttfb);
                    if r.ip_id[i] != NO_IP {
                        p.ips[s].push(r.ip_id[i]);
                    }
                }
            }

            ov.requests += 1;
            let is_hit = state.is_hit();
            let is_miss = state.outcome == Outcome::Miss;
            ov.hit += i64::from(is_hit);
            ov.miss += i64::from(is_miss);
            ov.pass += i64::from(state.outcome == Outcome::Pass);
            ov.synth += i64::from(state.outcome == Outcome::Synthetic);
            ov.origin += i64::from(matches!(
                state.outcome,
                Outcome::Miss | Outcome::Pass | Outcome::Error
            ));
            if is_hit {
                ov.saved += bytes.unwrap_or(0);
            }
            ov.total_bytes += bytes.unwrap_or(0);
            ov.threats +=
                i64::from(cell(r.waf, i) == Some(true) && cell(r.waf_resp, i) == Some(406));
            if let Some(e) = elapsed {
                if is_hit {
                    ov.hit_elapsed.0 += e as f64;
                    ov.hit_elapsed.1 += 1;
                } else if is_miss {
                    ov.miss_elapsed.0 += e as f64;
                    ov.miss_elapsed.1 += 1;
                }
            }
            if let Some(t) = ttfb {
                if is_hit {
                    ov.hit_ttfb.0 += t;
                    ov.hit_ttfb.1 += 1;
                } else if is_miss {
                    ov.miss_ttfb.0 += t;
                    ov.miss_ttfb.1 += 1;
                }
            }
            if let (Some(t), Some(e)) = (ttfb, elapsed) {
                let no_origin = state.no_origin();
                let ottfb_ms = ottfb
                    .filter(|&v| v >= 0)
                    .map(|v| v as f64 / 1000.0)
                    .or(if no_origin { Some(0.0) } else { None });
                let ottlb_ms = if no_origin && ottfb.is_none() {
                    Some(0.0)
                } else {
                    ottfb_ms.and_then(|_| ottlb.filter(|&v| v >= 0).map(|v| v as f64 / 1000.0))
                };
                let ttfb_ms = t * 1000.0;
                ov.waterfall += 1;
                if let Some(first) = ottfb_ms {
                    ov.waterfall_first_byte += 1;
                    ov.edge_processing += (ttfb_ms - first).max(0.0);
                    ov.origin_wait += first;
                    if let Some(last) = ottlb_ms {
                        ov.waterfall_last_byte += 1;
                        ov.origin_download += (last - first).max(0.0);
                        ov.client_download += (e as f64 / 1000.0 - last.max(ttfb_ms)).max(0.0);
                    }
                }
            }
        }
    }
    let (ip_hll, ip_distinct) = ip_table.sketch_all();
    let ip_blob = ip_hll.to_bytes();
    let mut row = vec![
        (C::Bundle, V::S("overview")),
        (C::Bucket, V::I(bucket)),
        (C::Requests, V::I(ov.requests)),
        (C::CacheStateV2Requests, V::I(ov.requests)),
        (C::HitRequests, V::I(ov.hit)),
        (C::MissRequests, V::I(ov.miss)),
        (C::PassRequests, V::I(ov.pass)),
        (C::SynthRequests, V::I(ov.synth)),
        (C::OriginRequests, V::I(ov.origin)),
        (C::BandwidthSaved, V::I(ov.saved)),
        (C::TotalBandwidth, V::I(ov.total_bytes)),
        (C::ShieldHits, V::I(0)),
        (C::ShieldTotal, V::I(0)),
        (C::ThreatsBlocked, V::I(ov.threats)),
        (C::HitElapsedSum, V::F(ov.hit_elapsed.0)),
        (C::HitElapsedCount, V::I(ov.hit_elapsed.1)),
        (C::MissElapsedSum, V::F(ov.miss_elapsed.0)),
        (C::MissElapsedCount, V::I(ov.miss_elapsed.1)),
        (C::HitTtfbSum, V::F(ov.hit_ttfb.0)),
        (C::HitTtfbCount, V::I(ov.hit_ttfb.1)),
        (C::MissTtfbSum, V::F(ov.miss_ttfb.0)),
        (C::MissTtfbCount, V::I(ov.miss_ttfb.1)),
        (C::WaterfallCount, V::I(ov.waterfall)),
        (C::WaterfallFirstByteCount, V::I(ov.waterfall_first_byte)),
        (C::WaterfallLastByteCount, V::I(ov.waterfall_last_byte)),
        (C::EdgeProcessingSum, V::F(ov.edge_processing)),
        (C::OriginWaitSum, V::F(ov.origin_wait)),
        (C::OriginDownloadSum, V::F(ov.origin_download)),
        (C::ClientDownloadSum, V::F(ov.client_download)),
        (C::IpSketch, V::Bin(&ip_blob)),
        (C::IpCountObserved, V::I(ip_distinct as i64)),
        (C::SampleCapped, V::B(ip_distinct >= IP_SAMPLE_CAP)),
    ];
    let blobs = ov_hists.each_ref().map(Hist::to_bytes);
    push_hists(&mut row, &HIST_COLS, &blobs);
    out.push(&row);
    for (minute, m) in &minutes {
        m.push(&mut out, "time_series", *minute, None);
    }
    drop(minutes);
    for p in pivots.iter_mut() {
        out.push(&[
            (C::Bundle, V::S("pivot_totals")),
            (C::Bucket, V::I(bucket)),
            (C::Pivot, V::S(p.field)),
            (C::Count, V::I(p.total)),
            (C::Truncated, V::B(p.truncated)),
        ]);
        for (s, value) in p.values.iter().enumerate() {
            let at = Some((p.field, value.as_ref()));
            let requests: i64 = p.minutes[s].values().map(|m| m.requests).sum();
            let (hll, _) = sketch_ids(&mut p.ips[s], &ip_table.entries);
            out.push(&[
                (C::Bundle, V::S("slice_overview")),
                (C::Bucket, V::I(bucket)),
                (C::Pivot, V::S(p.field)),
                (C::PivotValue, V::S(value)),
                (C::Requests, V::I(requests)),
                (C::IpSketch, V::Bin(&hll.to_bytes())),
            ]);
            for (minute, m) in &p.minutes[s] {
                m.push(&mut out, "slice_ts", *minute, at);
            }
            p.minutes[s] = BTreeMap::new();
            p.ips[s] = Vec::new();
        }
    }

    let custom = custom_fields(batches);
    let stems: Vec<Vec<(usize, String)>> = rows.iter().map(ref_stems).collect();
    let mut extra: Vec<&str> = custom.iter().map(String::as_str).collect();
    extra.push(REF_STEM);
    extra.sort_unstable();
    let ip_sketch = ip_sketch_fields();
    let mut aggs: FastMap<Key, FieldAgg> = FastMap::default();
    for field in fields().iter().copied().chain(extra) {
        let sketched = ip_sketch.contains(&field);
        for (b, (r, stems)) in rows.iter().zip(&stems).enumerate() {
            let slots = |i: usize| -> RowSlots { std::array::from_fn(|p| pivots[p].slot[b][i]) };
            if field == REF_STEM {
                for (i, stem) in stems {
                    count_key(&mut aggs, Key::S(stem), r.ip_id[*i], &slots(*i));
                }
                continue;
            }
            let Some(col) = FieldCol::resolve(r.batch, field) else {
                continue;
            };
            for i in r.live() {
                let ip_id = if sketched { r.ip_id[i] } else { NO_IP };
                let row = slots(i);
                col.for_each_key(i, false, |key| count_key(&mut aggs, key, ip_id, &row));
            }
        }
        let mut sliced: Vec<Vec<Vec<(Key, i64)>>> = pivots
            .iter()
            .map(|p| vec![Vec::new(); p.values.len()])
            .collect();
        for (key, agg) in &mut aggs {
            for (id, n) in agg.slices.drain(..) {
                sliced[(id >> 16) as usize][(id & 0xffff) as usize].push((*key, n));
            }
        }
        for (p, sliced) in pivots.iter().zip(sliced) {
            for (value, counts) in p.values.iter().zip(sliced) {
                let total: i64 = counts.iter().map(|(_, n)| n).sum();
                if total == 0 {
                    continue;
                }
                let truncated = counts.len() > TOP_K;
                let mut ranked: Vec<(Cow<str>, i64)> =
                    counts.into_iter().map(|(k, n)| (k.render(), n)).collect();
                rank(
                    &mut ranked,
                    |a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)),
                    TOP_K,
                );
                out.push(&[
                    (C::Bundle, V::S("slice_totals")),
                    (C::Bucket, V::I(bucket)),
                    (C::Pivot, V::S(p.field)),
                    (C::PivotValue, V::S(value)),
                    (C::FieldName, V::S(field)),
                    (C::Count, V::I(total)),
                    (C::Truncated, V::B(truncated)),
                ]);
                for (v, n) in &ranked {
                    out.push(&[
                        (C::Bundle, V::S("slice_fields")),
                        (C::Bucket, V::I(bucket)),
                        (C::Pivot, V::S(p.field)),
                        (C::PivotValue, V::S(value)),
                        (C::FieldName, V::S(field)),
                        (C::Value, V::S(v)),
                        (C::Count, V::I(*n)),
                    ]);
                }
            }
        }
        let total: i64 = aggs.values().map(|a| a.count).sum();
        let truncated = aggs.len() > TOP_K;
        let mut ranked = top(&mut aggs, |a| a.count, TOP_K);
        out.push(&[
            (C::Bundle, V::S("field_totals")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Count, V::I(total)),
            (C::Truncated, V::B(truncated)),
        ]);
        for (value, agg) in &ranked {
            out.push(&[
                (C::Bundle, V::S("all_fields")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Count, V::I(agg.count)),
            ]);
        }
        if sketched {
            let ip_total: i64 = ranked
                .iter()
                .take(IP_TOP_K)
                .map(|(_, agg)| agg.ip_rows)
                .sum();
            out.push(&[
                (C::Bundle, V::S("field_ip_totals")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Count, V::I(ip_total)),
                (C::Truncated, V::B(ranked.len() > IP_TOP_K)),
            ]);
        }
        for (value, agg) in ranked.iter_mut().take(IP_TOP_K) {
            if agg.ip_rows == 0 {
                continue;
            }
            let (hll, observed) = sketch_ids(&mut agg.ips, &ip_table.entries);
            out.push(&[
                (C::Bundle, V::S("all_fields_ip")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Count, V::I(agg.ip_rows)),
                (C::IpSketch, V::Bin(&hll.to_bytes())),
                (C::IpCountObserved, V::I(observed as i64)),
                (C::SampleCapped, V::B(observed >= IP_SAMPLE_CAP)),
            ]);
        }
    }

    drop(aggs);
    drop(ip_table);
    let mut sessions: FastMap<(&str, Option<&str>), Session> = FastMap::default();
    for r in &rows {
        for i in r.live() {
            let Some(ip) = cell(r.ip, i) else { continue };
            let ts = r.ts.value(i);
            let s = sessions
                .entry((ip, cell(r.ja4, i)))
                .or_insert_with(|| Session {
                    first: ts,
                    last: ts,
                    ..Default::default()
                });
            s.first = s.first.min(ts);
            s.last = s.last.max(ts);
            s.reqs += 1;
            s.country = min_opt(s.country, cell(r.country, i));
            s.asn = min_opt(s.asn, cell(r.asn, i));
            let status = cell(r.status, i);
            s.r4 += i64::from(status.is_some_and(|x| (400..=499).contains(&x)));
            s.r5 += i64::from(status.is_some_and(|x| x >= 500));
            s.bytes += cell(r.resp_bytes, i).unwrap_or(0);
            if let Some(rtt) = cell(r.tcp_rtt, i) {
                s.rtt.0 += rtt;
                s.rtt.1 += 1;
            }
            match cell(r.edge, i) {
                Some(true) => s.edge += 1,
                Some(false) => s.shield += 1,
                None => {}
            }
            s.ua = min_opt(s.ua, cell(r.ua, i));
        }
    }
    let mut sessions: Vec<_> = sessions.into_iter().collect();
    rank(
        &mut sessions,
        |a, b| b.1.reqs.cmp(&a.1.reqs).then_with(|| a.0.cmp(&b.0)),
        SESSION_K,
    );
    for ((ip, ja4), s) in &sessions {
        out.push(&[
            (C::Bundle, V::S("sessions")),
            (C::Bucket, V::I(bucket)),
            (C::Ip, V::S(ip)),
            (C::Ja4, ja4.map_or(V::Null, V::S)),
            (C::FirstTs, V::I(s.first)),
            (C::LastTs, V::I(s.last)),
            (C::ReqCount, V::I(s.reqs)),
            (C::Country, s.country.map_or(V::Null, V::S)),
            (C::Asn, s.asn.map_or(V::Null, V::I)),
            (C::Reqs4xx, V::I(s.r4)),
            (C::Reqs5xx, V::I(s.r5)),
            (C::TotalBytes, V::I(s.bytes)),
            (C::RttSum, V::I(s.rtt.0)),
            (C::RttCount, V::I(s.rtt.1)),
            (C::EdgeCount, V::I(s.edge)),
            (C::ShieldCount, V::I(s.shield)),
            (C::UaMin, s.ua.map_or(V::Null, V::S)),
            (C::EdgeSidMax, V::Null),
            (C::CmcdCount, V::I(0)),
        ]);
    }
    drop(sessions);

    let (sample, filtered) = write_v3(&rows, bucket, &mut out, &slices.cols);
    write_ext(&rows, bucket, &mut out);
    write_insights(&rows, bucket, &mut out);
    write_asset_urls(&rows, bucket, &mut out);
    write_insights_lat_asn(&rows, bucket, &mut out);
    write_shield_routes(&rows, bucket, &mut out);
    write_filtered_rollups(filtered, bucket, &mut out);
    write_sample(&rows, sample, &mut out);
    let shield_fields = write_insight_source_coverage(&rows, bucket, &mut out);
    let unsampled = write_insight_sampling_coverage(&rows, bucket, &mut out);
    write_insight_status_coverage(&rows, bucket, &mut out);

    let mut batch = out.finish()?;
    if shield_fields && unsampled {
        if let Some(legs) = shield_legs(&rows) {
            batch = with_shield_legs(batch, legs)?;
        }
    }
    convert::encode_record_batch(
        batch.schema(),
        &batch,
        vec![
            KeyValue::new("flp_summary".into(), SUMMARY_VERSION.to_string()),
            KeyValue::new(
                "flp_request_catalog_plan".into(),
                super::request_plan::current_request_catalog_plan_id().to_owned(),
            ),
        ],
    )
}

#[cfg(test)]
mod map_metro_tests {
    use super::*;
    use crate::ingest::bundle::{self, Unit};
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn source_coverage_rejects_oversized_markers_but_preserves_captured_null() {
        let slot = crate::catalog::data()["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["id"] == "method")
            .unwrap()["wire_slot"]
            .as_u64()
            .unwrap() as usize;
        let mut bits = [0u8; 32];
        bits[slot / 8] |= 1 << (slot % 8);
        let encoded = hex::encode(bits);
        let markers = [
            Some(format!("{encoded}:")),
            Some(format!("{}:", hex::encode(&bits[..=slot / 8]))),
            Some(format!("{encoded}:{}", "a".repeat(3200))),
            Some(format!("{encoded}00:")),
            Some(format!("{encoded}:{}", "a".repeat(3201))),
            None,
        ];
        let base = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let timestamp = time::OffsetDateTime::from_unix_timestamp(base + 1)
            .unwrap()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        let observed: Vec<bool> = markers
            .into_iter()
            .map(|marker| {
                let mut row = serde_json::json!({"timestamp": timestamp, "method": null});
                if let Some(marker) = marker {
                    row["_fla_source_fields_v1"] = marker.into();
                }
                let plain = format!("{row}\n");
                let compressed = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
                let converted =
                    convert::convert_object_capped(&compressed, 300, base, u64::MAX, &schema)
                        .unwrap();
                let batch = converted.windows.into_values().next().unwrap();
                let parquet = write_summary(&[&batch], base).unwrap();
                let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
                    .unwrap()
                    .build()
                    .unwrap();
                reader.into_iter().any(|batch| {
                    let batch = batch.unwrap();
                    let bundle = col::<StringArray>(&batch, "bundle").unwrap();
                    let field = col::<StringArray>(&batch, "field").unwrap();
                    let value = col::<StringArray>(&batch, "value").unwrap();
                    (0..batch.num_rows()).any(|i| {
                        bundle.value(i) == "dim_totals"
                            && field.value(i) == "method"
                            && value.value(i) == "ins_source"
                    })
                })
            })
            .collect();
        assert_eq!(observed, [true, true, true, false, false, false]);
    }

    #[test]
    fn verified_bot_tags_are_split_trimmed_and_case_insensitive() {
        assert_eq!(
            verified_bots(" noise, VERIFIED-BOT.Googlebot, verified-bot.BingBot, Search duckbot "),
            vec!["Googlebot", "BingBot"]
        );
    }

    fn read_city_labels(parquet: Vec<u8>) -> BTreeMap<String, Option<String>> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut out = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            let bundle = col::<StringArray>(&batch, "bundle").unwrap();
            let field = col::<StringArray>(&batch, "field").unwrap();
            let value = col::<StringArray>(&batch, "value").unwrap();
            let label = col::<StringArray>(&batch, "label").unwrap();
            for i in 0..batch.num_rows() {
                if bundle.is_valid(i)
                    && bundle.value(i) == "series5"
                    && field.is_valid(i)
                    && field.value(i) == "city"
                    && value.is_valid(i)
                {
                    let l = label.is_valid(i).then(|| label.value(i).to_owned());
                    out.insert(value.value(i).to_owned(), l);
                }
            }
        }
        out
    }

    #[test]
    fn series5_city_records_positive_metro_in_label_and_bundle_preserves_it() {
        let base = 1_800_000_000i64;
        let schema = convert::RequestSchema::new(Vec::new());
        let make_window = |offset: i64, rows: &[serde_json::Value]| -> Vec<u8> {
            let mut plain = Vec::new();
            for row in rows {
                plain.extend_from_slice(row.to_string().as_bytes());
                plain.push(b'\n');
            }
            let gz = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
            let converted =
                convert::convert_object_capped(&gz, 300, base + offset, u64::MAX, &schema).unwrap();
            let batch = converted.windows.into_values().next().unwrap();
            write_summary(&[&batch], base + offset).unwrap()
        };
        let ts = |s: i64| {
            time::OffsetDateTime::from_unix_timestamp(base + s)
                .unwrap()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap()
        };

        let w1 = make_window(
            0,
            &[
                serde_json::json!({"timestamp": ts(1), "country": "US", "city": "New York", "lat": 40.71, "lon": -74.01, "metro": 501}),
                serde_json::json!({"timestamp": ts(2), "country": "US", "city": "Denver", "lat": 39.74, "lon": -104.99, "metro": 0}),
                serde_json::json!({"timestamp": ts(3), "country": "GB", "city": "London", "lat": 51.51, "lon": -0.13}),
            ],
        );
        let w2 = make_window(
            300,
            &[
                serde_json::json!({"timestamp": ts(301), "country": "US", "city": "New York", "lat": 40.71, "lon": -74.01, "metro": 501}),
                serde_json::json!({"timestamp": ts(302), "country": "US", "city": "Denver", "lat": 39.74, "lon": -104.99, "metro": 751}),
            ],
        );

        let w1_labels = read_city_labels(w1.clone());
        assert_eq!(
            w1_labels.get(r#"["US","New York"]"#),
            Some(&Some("501".to_owned()))
        );
        assert_eq!(w1_labels.get(r#"["US","Denver"]"#), Some(&None));
        assert_eq!(w1_labels.get(r#"["GB","London"]"#), Some(&None));

        let hour = bundle::merge(&[w1.as_slice(), w2.as_slice()], base, Unit::Hour).unwrap();
        let hour_labels = read_city_labels(hour.clone());
        assert_eq!(
            hour_labels.get(r#"["US","New York"]"#),
            Some(&Some("501".to_owned()))
        );
        assert_eq!(
            hour_labels.get(r#"["US","Denver"]"#),
            Some(&Some("751".to_owned()))
        );
        assert_eq!(hour_labels.get(r#"["GB","London"]"#), Some(&None));

        let day = bundle::merge(&[hour.as_slice()], base, Unit::Day).unwrap();
        let day_labels = read_city_labels(day);
        assert_eq!(
            day_labels.get(r#"["US","New York"]"#),
            Some(&Some("501".to_owned()))
        );
        assert_eq!(
            day_labels.get(r#"["US","Denver"]"#),
            Some(&Some("751".to_owned()))
        );
        assert_eq!(day_labels.get(r#"["GB","London"]"#), Some(&None));
    }

    #[test]
    fn top_urls_retains_slowest_urls_beyond_alphabetical_cutoff() {
        let mut map: FastMap<Cow<'static, str>, UrlAgg> = FastMap::default();
        for i in 0..(URL_K + 500) {
            let mut u = UrlAgg::default();
            u.add(None, Some(hist_val(1_000)));
            map.insert(Cow::Owned(format!("/a_fast_{i:05}")), u);
        }
        let mut slow_elapsed = UrlAgg::default();
        slow_elapsed.add(None, Some(hist_val(10_111_570)));
        map.insert(Cow::Borrowed("/z_slow_elapsed"), slow_elapsed);

        let mut slow_ttfb = UrlAgg::default();
        slow_ttfb.add(Some(hist_val(8_200_000)), Some(hist_val(2_000)));
        map.insert(Cow::Borrowed("/z_slow_ttfb"), slow_ttfb);

        let (kept, total, truncated) = top_urls(map, URL_K, 5);
        assert!(truncated);
        assert_eq!(total, (URL_K + 502) as i64);
        assert_eq!(kept.len(), URL_K);
        let urls: std::collections::HashSet<&str> = kept.iter().map(|(u, _)| u.as_ref()).collect();
        assert!(urls.contains("/z_slow_elapsed"), "slow elapsed URL evicted");
        assert!(
            urls.contains("/z_slow_ttfb"),
            "slow origin TTFB URL evicted"
        );
    }

    fn hist_val(us: i64) -> (i64, i16) {
        (us, hist::slot(us))
    }

    #[test]
    fn space_saving_preserves_top_k_within_memory_budget_and_merges_associatively() {
        let mut a = SpaceSaving::new();
        let mut b = SpaceSaving::new();
        for i in 0..10_000 {
            a.add(
                format!("/item/{}", i % 5_000),
                if i % 10 == 0 { 20 } else { 1 },
            );
            b.add(
                format!("/item/{}", (i * 7) % 5_000),
                if i % 15 == 0 { 15 } else { 1 },
            );
        }
        assert!(a.counters.len() <= 4096);
        assert!(a.to_bytes().len() < 128 * 1024);

        let mut ab = a.clone();
        ab.merge(&b);
        let mut ba = b.clone();
        ba.merge(&a);
        assert_eq!(ab.to_bytes(), ba.to_bytes());
        assert_eq!(SpaceSaving::from_bytes(&ab.to_bytes()), Some(ab));
    }

    #[test]
    fn crawler_ua_emits_byte_bearing_rows_and_dim_totals_presence_row() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "ua": "GPTBot/1.0",
                "resp_bytes": 1200
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "ua": "GPTBot/1.0",
                "resp_bytes": 800
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "ua": "python-requests/2.31",
                "resp_bytes": 500
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:04Z",
                "ua": "Mozilla/5.0 Chrome/120.0",
                "resp_bytes": 5000
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut crawler_rows = BTreeMap::new();
        let mut dim_total = None;
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let bytes = col::<Int64Array>(&rb, "resp_bytes_sum").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "crawler_ua" && f.value(i) == "ua" {
                    crawler_rows.insert(v.value(i).to_owned(), (reqs.value(i), bytes.value(i)));
                } else if b.value(i) == "dim_totals"
                    && f.value(i) == "ua"
                    && v.value(i) == "crawler_ua"
                {
                    dim_total = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_total, Some(3));
        assert_eq!(crawler_rows.get("GPTBot/1.0"), Some(&(2, 2000)));
        assert_eq!(crawler_rows.get("python-requests/2.31"), Some(&(1, 500)));
        assert!(!crawler_rows.contains_key("Mozilla/5.0 Chrome/120.0"));

        // Empty crawler traffic still emits dim_totals presence row with requests = 0.
        let human_only = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "ua": "Mozilla/5.0 Chrome/120.0",
            "resp_bytes": 100
        })
        .to_string();
        let gz_h = zstd::stream::encode_all(human_only.as_bytes(), 1).unwrap();
        let conv_h = convert::convert_object_capped(&gz_h, 300, start, u64::MAX, &schema).unwrap();
        let batch_h = conv_h.windows.into_values().next().unwrap();
        let pq_h = write_summary(&[&batch_h], start).unwrap();
        let reader_h = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(pq_h))
            .unwrap()
            .build()
            .unwrap();
        let mut saw_presence = None;
        for rb in reader_h {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals" && f.value(i) == "ua" && v.value(i) == "crawler_ua" {
                    saw_presence = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence, Some(0));
    }

    #[test]
    fn ins_lat_server_region_emits_hist_and_dim_totals() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "server_region": "US-East",
                "elapsed": 120_000
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "server_region": "US-East"
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "server_region": "EU-West",
                "elapsed": 450_000
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:04Z",
                "server_region": "",
                "elapsed": 900_000
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut region_rows = BTreeMap::new();
        let mut dim_total = None;
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let ec = col::<Int64Array>(&rb, "elapsed_count").unwrap();
            let eh = rb
                .column_by_name("elapsed_hist")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "ins_lat" && f.value(i) == "server_region" {
                    region_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ec.value(i),
                            !eh.is_null(i) && !eh.value(i).is_empty(),
                        ),
                    );
                } else if b.value(i) == "dim_totals"
                    && f.value(i) == "server_region"
                    && v.value(i) == "ins_lat"
                {
                    dim_total = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_total, Some(3));
        assert_eq!(region_rows.get("US-East"), Some(&(2, 1, true)));
        assert_eq!(region_rows.get("EU-West"), Some(&(1, 1, true)));
        assert!(!region_rows.contains_key(""));

        let empty_plain = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "pop": "ORD",
            "elapsed": 100_000
        })
        .to_string();
        let gz_empty = zstd::stream::encode_all(empty_plain.as_bytes(), 1).unwrap();
        let converted_empty =
            convert::convert_object_capped(&gz_empty, 300, start, u64::MAX, &schema).unwrap();
        let batch_empty = converted_empty.windows.into_values().next().unwrap();
        let parquet_empty = write_summary(&[&batch_empty], start).unwrap();
        let reader_empty =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_empty))
                .unwrap()
                .build()
                .unwrap();
        let mut saw_presence = None;
        for rb in reader_empty {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals"
                    && f.value(i) == "server_region"
                    && v.value(i) == "ins_lat"
                {
                    saw_presence = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence, Some(0));
    }

    #[test]
    fn ins_lat_ottfb_and_timeout_split_emit_hists_and_dim_totals() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "ottfb": 120_000,
                "oconnect_ms": 20
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "ottfb": 200_000
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "oconnect_ms": 15
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut ottfb_rows = BTreeMap::new();
        let mut ts_rows = BTreeMap::new();
        let mut dim_totals = BTreeMap::new();
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let ec = col::<Int64Array>(&rb, "elapsed_count").unwrap();
            let eh = rb
                .column_by_name("elapsed_hist")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "ins_lat" && f.value(i) == "ottfb" {
                    ottfb_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ec.value(i),
                            !eh.is_null(i) && !eh.value(i).is_empty(),
                        ),
                    );
                } else if b.value(i) == "ins_lat" && f.value(i) == "timeout_split" {
                    ts_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ec.value(i),
                            !eh.is_null(i) && !eh.value(i).is_empty(),
                        ),
                    );
                } else if b.value(i) == "dim_totals"
                    && v.value(i) == "ins_lat"
                    && matches!(f.value(i), "ottfb" | "timeout_split")
                {
                    dim_totals.insert(f.value(i).to_owned(), reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_totals.get("ottfb"), Some(&2));
        assert_eq!(dim_totals.get("timeout_split"), Some(&3));
        assert_eq!(ottfb_rows.get("all"), Some(&(2, 2, true)));
        assert_eq!(ts_rows.get("connect"), Some(&(2, 2, true)));
        assert_eq!(ts_rows.get("read"), Some(&(1, 1, true)));

        let empty_plain = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "pop": "ORD",
            "elapsed": 100_000
        })
        .to_string();
        let gz_empty = zstd::stream::encode_all(empty_plain.as_bytes(), 1).unwrap();
        let converted_empty =
            convert::convert_object_capped(&gz_empty, 300, start, u64::MAX, &schema).unwrap();
        let batch_empty = converted_empty.windows.into_values().next().unwrap();
        let parquet_empty = write_summary(&[&batch_empty], start).unwrap();
        let reader_empty =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_empty))
                .unwrap()
                .build()
                .unwrap();
        let mut saw_presence = BTreeMap::new();
        for rb in reader_empty {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals"
                    && v.value(i) == "ins_lat"
                    && matches!(f.value(i), "ottfb" | "timeout_split")
                {
                    saw_presence.insert(f.value(i).to_owned(), reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence.get("ottfb"), Some(&0));
        assert_eq!(saw_presence.get("timeout_split"), Some(&0));
    }

    #[test]
    fn ins_asn_health_emits_aggregates_and_dim_totals() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [
                {"name": "client_ploss", "duckdb_type": "DOUBLE", "enabled": true},
                {"name": "client_tcpi_rttvar", "duckdb_type": "DOUBLE", "enabled": true},
                {"name": "client_tcpi_delta_retrans", "duckdb_type": "DOUBLE", "enabled": true}
            ]
        }));
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "asn": 15169,
                "ploss": 0.1,
                "rtt_var": 50,
                "client_ploss": 0.9,
                "client_tcpi_rttvar": 100000,
                "client_tcpi_delta_retrans": 99,
                "retrans": 2
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "asn": 15169,
                "ploss": 0.2,
                "retrans": 0
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "asn": 13335,
                "client_ploss": 0.5,
                "client_tcpi_delta_retrans": 20,
                "rtt_var": 15
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut health_rows = BTreeMap::new();
        let mut dim_total = None;
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let ps = col::<Float64Array>(&rb, "ploss_sum").unwrap();
            let pc = col::<Int64Array>(&rb, "ploss_count").unwrap();
            let rs = col::<Float64Array>(&rb, "rttvar_sum").unwrap();
            let rc = col::<Int64Array>(&rb, "rttvar_count").unwrap();
            let rts = col::<Float64Array>(&rb, "retrans_sum").unwrap();
            let rtc = col::<Int64Array>(&rb, "retrans_count").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "ins_asn" && f.value(i) == "health" {
                    health_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ps.value(i),
                            pc.value(i),
                            rs.value(i),
                            rc.value(i),
                            rts.value(i),
                            rtc.value(i),
                        ),
                    );
                } else if b.value(i) == "dim_totals"
                    && f.value(i) == "health"
                    && v.value(i) == "ins_asn"
                {
                    dim_total = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_total, Some(3));
        let g = health_rows.get("15169").expect("15169 health row");
        assert_eq!(g.0, 2);
        assert!((g.1 - 0.3).abs() < 1e-9);
        assert_eq!(g.2, 2);
        assert!((g.3 - 50.0).abs() < 1e-9);
        assert_eq!(g.4, 1);
        assert!((g.5 - 2.0).abs() < 1e-9);
        assert_eq!(g.6, 2);

        let c = health_rows.get("13335").expect("13335 health row");
        assert_eq!(c.0, 1);
        assert_eq!(c.2, 0);
        assert!((c.3 - 15.0).abs() < 1e-9);
        assert_eq!(c.4, 1);
        assert_eq!(c.6, 0);

        let empty_plain = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "pop": "ORD",
            "elapsed": 100_000
        })
        .to_string();
        let gz_empty = zstd::stream::encode_all(empty_plain.as_bytes(), 1).unwrap();
        let converted_empty =
            convert::convert_object_capped(&gz_empty, 300, start, u64::MAX, &schema).unwrap();
        let batch_empty = converted_empty.windows.into_values().next().unwrap();
        let parquet_empty = write_summary(&[&batch_empty], start).unwrap();
        let reader_empty =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_empty))
                .unwrap()
                .build()
                .unwrap();
        let mut saw_presence = None;
        for rb in reader_empty {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals" && f.value(i) == "health" && v.value(i) == "ins_asn" {
                    saw_presence = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence, Some(0));
    }
}

#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct SpaceSaving {
    pub counters: Vec<(u64, u64, String)>,
}

impl SpaceSaving {
    pub fn new() -> Self {
        Self {
            counters: Vec::new(),
        }
    }

    pub fn add(&mut self, item: String, count: u64) {
        if let Some(pos) = self.counters.iter().position(|c| c.2 == item) {
            self.counters[pos].0 += count;
            return;
        }
        if self.counters.len() < 4096 {
            self.counters.push((count, 0, item));
        } else {
            let mut min_idx = 0;
            let mut min_val = u64::MAX;
            for (i, c) in self.counters.iter().enumerate() {
                if c.0 < min_val {
                    min_val = c.0;
                    min_idx = i;
                }
            }
            let smallest = &mut self.counters[min_idx];
            smallest.0 += count;
            smallest.1 += count;
            smallest.2 = item;
        }
    }

    fn sort(&mut self) {
        self.counters.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| b.1.cmp(&a.1))
        });
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut sorted = self.clone();
        sorted.sort();
        let mut out = Vec::new();
        out.push(4);
        compute_common::varint::put(&mut out, sorted.counters.len() as u64);
        for (c, e, s) in &sorted.counters {
            compute_common::varint::put(&mut out, *c);
            compute_common::varint::put(&mut out, *e);
            compute_common::varint::put(&mut out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        out
    }

    pub fn from_bytes(blob: &[u8]) -> Option<Self> {
        let mut at = 0;
        if *blob.get(at)? != 4 {
            return None;
        }
        at += 1;
        let n = compute_common::varint::get(blob, &mut at, false)? as usize;
        if n > 4096 {
            return None;
        }
        let mut counters = Vec::with_capacity(n);
        for _ in 0..n {
            let c = compute_common::varint::get(blob, &mut at, false)?;
            let e = compute_common::varint::get(blob, &mut at, false)?;
            let l = compute_common::varint::get(blob, &mut at, false)? as usize;
            if at + l > blob.len() {
                return None;
            }
            let s = String::from_utf8(blob[at..at + l].to_vec()).ok()?;
            at += l;
            counters.push((c, e, s));
        }
        Some(Self { counters })
    }

    pub fn merge(&mut self, other: &Self) {
        let mut merged: std::collections::BTreeMap<&str, (u64, u64, bool)> =
            std::collections::BTreeMap::new();
        let min_self = if self.counters.len() < 4096 {
            0
        } else {
            self.counters.iter().map(|c| c.0).min().unwrap_or(0)
        };
        let min_other = if other.counters.len() < 4096 {
            0
        } else {
            other.counters.iter().map(|c| c.0).min().unwrap_or(0)
        };
        for (c, e, s) in &self.counters {
            merged.insert(s.as_str(), (*c, *e, false));
        }
        for (c_o, e_o, s) in &other.counters {
            if let Some(entry) = merged.get_mut(s.as_str()) {
                entry.0 += *c_o;
                entry.1 += *e_o;
                entry.2 = true;
            } else {
                merged.insert(s.as_str(), (min_self + *c_o, min_self + *e_o, true));
            }
        }
        let mut next_counters: Vec<(u64, u64, String)> = merged
            .into_iter()
            .map(|(s, (c, e, seen_other))| {
                if seen_other {
                    (c, e, s.to_owned())
                } else {
                    (c + min_other, e + min_other, s.to_owned())
                }
            })
            .collect();
        next_counters.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| b.1.cmp(&a.1))
        });
        next_counters.truncate(4096);
        self.counters = next_counters;
    }

    pub fn merge_bytes(&mut self, blob: &[u8]) -> bool {
        if let Some(other) = Self::from_bytes(blob) {
            self.merge(&other);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_summary_field_lists_match_catalog() {
        let cat = crate::catalog::data();
        let expected_fields: Vec<&str> = cat["summary_fields"]
            .as_array()
            .expect("catalog.json summary_fields")
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        let expected_sketches: Vec<&str> = cat["ip_sketch_fields"]
            .as_array()
            .expect("catalog.json ip_sketch_fields")
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(!expected_fields.is_empty());
        assert!(!expected_sketches.is_empty());
        let legacy_fields: Vec<_> = fields()
            .iter()
            .copied()
            .filter(|field| cat["categorical_rollups"].get(*field).is_none())
            .collect();
        assert_eq!(legacy_fields, expected_fields);
        for (field, recipe) in cat["categorical_rollups"].as_object().unwrap() {
            let position = recipe["position"].as_u64().unwrap() as usize;
            assert_eq!(fields()[position], field);
        }
        assert_eq!(ip_sketch_fields(), expected_sketches.as_slice());
        for f in DEFAULT_FIELDS {
            assert!(
                fields().contains(f),
                "DEFAULT_FIELDS entry {f} missing from catalog summary_fields"
            );
        }
        for f in DEFAULT_IP_SKETCH_FIELDS {
            assert!(
                ip_sketch_fields().contains(f),
                "DEFAULT_IP_SKETCH_FIELDS entry {f} missing from catalog ip_sketch_fields"
            );
        }
    }

    /// The browser residuals' `sample` keys are merged with these and the smallest kept, so both
    /// must hash onto the same `[0, 2^63)` scale; `frontend` reads the same vectors.
    #[test]
    fn sample_keys_match_the_shared_browser_vectors() {
        let vectors: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/sample_keys.json")).unwrap();
        assert!(!vectors.is_empty());
        for v in &vectors {
            let input = format!(
                "{}|{}|{}",
                v["ts_ms"].as_i64().unwrap(),
                v["url"].as_str().unwrap_or(""),
                v["row"].as_u64().unwrap()
            );
            let expected: i64 = v["key"].as_str().unwrap().parse().unwrap();
            assert!(expected >= 0, "{input}");
            assert_eq!(
                sample_key(Some(&input), 0, None, None, 0),
                expected,
                "{input}"
            );
        }
    }

    #[test]
    fn categorical_plan_does_not_infer_support_from_legacy_field_flags() {
        for change in [
            serde_json::json!({"version": 2}),
            serde_json::json!({"coverage": "enabled_in_settings"}),
            serde_json::json!({"empty": "count"}),
            serde_json::json!({"nulls": "count"}),
            serde_json::json!({"kind": "sum"}),
            serde_json::json!({"normalization": "fold_case"}),
            serde_json::json!({"position": 500}),
        ] {
            let mut catalog = crate::catalog::data().clone();
            catalog["summary_fields"]
                .as_array_mut()
                .unwrap()
                .push("method".into());
            catalog["categorical_rollups"]["method"]
                .as_object_mut()
                .unwrap()
                .extend(change.as_object().unwrap().clone());
            assert!(!fields_from_catalog(&catalog).contains(&"method"));
        }
        let legacy =
            serde_json::json!({"summary_fields": ["method", "resp_header_content_encoding"]});
        assert_eq!(
            fields_from_catalog(&legacy),
            ["method", "resp_header_content_encoding"]
        );
        assert_eq!(fields_from_catalog(&serde_json::json!({})), DEFAULT_FIELDS);
    }

    #[test]
    fn categorical_plan_cannot_emit_a_zero_for_a_missing_or_incompatible_source() {
        for change in [
            serde_json::json!({"id": "renamed_method"}),
            serde_json::json!({"duckdb_type": "DOUBLE"}),
            serde_json::json!({"wire_slot": 255}),
        ] {
            let mut catalog = crate::catalog::data().clone();
            catalog["fields"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|entry| entry["id"] == "method")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .extend(change.as_object().unwrap().clone());
            let fields = fields_from_catalog(&catalog);
            assert!(!fields.contains(&"method"));
            assert!(fields.contains(&"resp_header_content_encoding"));
        }
    }
}

#[cfg(test)]
mod accessor_tests {
    use super::*;
    use arrow_array::{BinaryArray, Int32Array};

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
        assert!(col::<StringArray>(&batch, "f").is_none());
        assert!(col::<StringArray>(&batch, "missing").is_none());
        let rows = 0..4;
        let s = col::<StringArray>(&batch, "s");
        assert_eq!(
            rows.clone().map(|r| cell(s, r)).collect::<Vec<_>>(),
            [Some("a"), None, Some(""), Some("d")]
        );
        let i = col::<Int64Array>(&batch, "i64");
        assert_eq!(
            rows.clone().map(|r| cell(i, r)).collect::<Vec<_>>(),
            [Some(-3), None, Some(0), Some(9)]
        );
        let f = col::<Float64Array>(&batch, "f");
        let got: Vec<_> = rows.clone().map(|r| cell(f, r)).collect();
        assert_eq!(
            (got[0], got[1], got[3]),
            (Some(1.5), None, Some(f64::INFINITY))
        );
        assert!(got[2].is_some_and(f64::is_nan));
        let b = col::<BooleanArray>(&batch, "b");
        assert_eq!(
            rows.clone().map(|r| cell(b, r)).collect::<Vec<_>>(),
            [Some(true), None, Some(false), Some(true)]
        );
        assert_eq!(cell(None::<&StringArray>, 0), None);
    }
}
