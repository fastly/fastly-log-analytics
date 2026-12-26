//! Summary Parquet schema (111 columns), constants, catalog field resolution, and [`Out`] builder.

use arrow_array::{
    builder::{
        BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
        TimestampMillisecondBuilder,
    },
    ArrayRef, RecordBatch,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

pub const SUMMARY_VERSION: &str = "3";
/// Cap summary Parquet row groups strictly below ArrowWriter's 65,536 auto-split threshold so
/// 111-column null-padding stays small on Wasm heap and `flp_summary_layout` matches 1:1.
pub(in crate::ingest) const MAX_SUMMARY_RG_ROWS: usize = 4_096;
/// Row-group cap for per-window summaries; separate from `MAX_SUMMARY_RG_ROWS` to preserve day-bundle merge headroom.
pub(in crate::ingest) const WINDOW_SUMMARY_RG_ROWS: usize = 16_384;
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
pub(in crate::ingest) const ASSET_RULE_VERSION: u8 = 2;
pub const ASSET_STATUS_K: usize = 250;
pub const ASSET_STATUS_DAY_K: usize = 250;
pub(in crate::ingest) const METRO_CITY: &str = "metro_city";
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
pub(super) const DEFAULT_IP_SKETCH_FIELDS: &[&str] =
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
/// Dashboard card fields (`frontend/lib/cloud-engine/dashboard/summaries.ts` `CARD_FIELDS`) plus
/// origin fields (`oip`, `ost`).
pub(super) const DEFAULT_FIELDS: &[&str] = &[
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
    "req_is_range",
    "digest",
    "content_type",
    "resp_vary",
    "cc_flags",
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
    "fastly_error",
    "ddos_detected",
    "vcl_generation",
    "waf_sig_ind",
    "edge_score_reason_ind",
    "waf",
    "waf_resp",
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

pub(super) fn fields_from_catalog(catalog: &serde_json::Value) -> Vec<&str> {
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

pub(in crate::ingest) fn declared_rollup(field: &str) -> bool {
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

pub(super) const CONTENT_TYPE_ROLLUP_IDX: usize = filtered_rollup_index("content_type");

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

/// Metrics written per [`FILTERED_ROLLUP_FIELDS`] entry in the additive `filtered_value` group.
pub const FILTERED_VALUE_METRICS: [&str; 5] = ["cache", "shield", "proto", "tls", "is_ipv6"];

/// All `filtered_value` field names (`"{filter_field}:{metric}"`), in deterministic write order.
pub const FILTERED_VALUE_FIELDS: [&str; 40] = [
    "status:cache",
    "status:shield",
    "status:proto",
    "status:tls",
    "status:is_ipv6",
    "cache:cache",
    "cache:shield",
    "cache:proto",
    "cache:tls",
    "cache:is_ipv6",
    "pop:cache",
    "pop:shield",
    "pop:proto",
    "pop:tls",
    "pop:is_ipv6",
    "country:cache",
    "country:shield",
    "country:proto",
    "country:tls",
    "country:is_ipv6",
    "proto:cache",
    "proto:shield",
    "proto:proto",
    "proto:tls",
    "proto:is_ipv6",
    "method:cache",
    "method:shield",
    "method:proto",
    "method:tls",
    "method:is_ipv6",
    "content_type:cache",
    "content_type:shield",
    "content_type:proto",
    "content_type:tls",
    "content_type:is_ipv6",
    "edge:cache",
    "edge:shield",
    "edge:proto",
    "edge:tls",
    "edge:is_ipv6",
];

/// Max `(filter_value, dim_value)` pairs kept per `filtered_value` field per window or bundle.
pub fn filtered_value_cap(field: &str) -> usize {
    let (filter_field, metric) = field.split_once(':').unwrap_or((field, ""));
    let metric_cap = match metric {
        "cache" | "shield" => 7,
        "proto" => 5,
        "tls" | "is_ipv6" => 2,
        _ => 7,
    };
    filtered_rollup_cap(filter_field) * metric_cap
}

/// Filter dimensions written into the additive `filtered_net` and `filtered_net_series` groups.
pub const FILTERED_NET_FIELDS: [&str; 1] = ["status"];

/// Top filter values kept per [`FILTERED_NET_FIELDS`] entry in `filtered_net*` groups.
pub const FILTERED_NET_STATUS_K: usize = 16;

/// All `filtered_net` field names in deterministic write order.
pub const FILTERED_NET_GROUP_FIELDS: [&str; 10] = [
    "status:country",
    "status:asn",
    "status:pop",
    "status:proto",
    "status:q_overall",
    "status:q_region",
    "status:q_asn",
    "status:t_overall",
    "status:t_proto",
    "status:t_connection",
];

/// All `filtered_net_series` field names in deterministic write order.
pub const FILTERED_NET_SERIES_FIELDS: [&str; 4] = [
    "status:overall",
    "status:asn",
    "status:city",
    "status:metro_city",
];

/// Max `(status, ...)` keys kept per `filtered_net` field per window or hour bundle.
pub fn filtered_net_cap(field: &str) -> usize {
    match field {
        "status:country" | "status:asn" | "status:pop" | "status:q_region" | "status:q_asn" => 1600,
        "status:proto" | "status:t_proto" => 128,
        "status:t_connection" => 48,
        "status:q_overall" | "status:t_overall" => FILTERED_NET_STATUS_K,
        _ => 16,
    }
}

/// Max `(status, ...)` keys kept per `filtered_net_series` field per window or bundle.
pub fn filtered_net_series_cap(field: &str) -> usize {
    match field {
        "status:overall" => FILTERED_NET_STATUS_K,
        "status:asn" => 300,
        "status:city" | "status:metro_city" => 400,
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
        crate::ingest::hour_dir(start)
    )
}

#[derive(Clone, Copy)]
pub(in crate::ingest) enum Ty {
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
        pub(in crate::ingest) enum C { $($variant),+ }
        pub(in crate::ingest) const COLS: &[(&str, Ty)] = &[$(($name, Ty::$ty)),+];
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
pub(super) const DIM_HISTS: [usize; 4] = [0, 2, 3, 4];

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
pub(in crate::ingest) enum V<'a> {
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

pub(in crate::ingest) struct OutSink {
    writer: crate::ingest::convert::SummaryBatchWriter,
    flush_rows: usize,
    first_shield_legs: Option<Vec<u8>>,
    has_shield_join: bool,
    err: Option<String>,
}

impl OutSink {
    pub(in crate::ingest) fn new(
        writer: crate::ingest::convert::SummaryBatchWriter,
        flush_rows: usize,
        shield_legs: Option<Vec<u8>>,
    ) -> Self {
        let has_shield_join = shield_legs.is_some();
        Self {
            writer,
            flush_rows,
            first_shield_legs: shield_legs,
            has_shield_join,
            err: None,
        }
    }

    fn write(&mut self, mut batch: RecordBatch) {
        if self.err.is_some() || batch.num_rows() == 0 {
            return;
        }
        if self.has_shield_join {
            let mut fields = batch.schema().fields().to_vec();
            fields.push(Arc::new(Field::new(SHIELD_JOIN, DataType::Binary, true)));
            let mut arrays = batch.columns().to_vec();
            let col: ArrayRef = if let Some(legs) = self.first_shield_legs.take() {
                let mut b = BinaryBuilder::with_capacity(batch.num_rows(), legs.len());
                b.append_value(legs);
                b.append_nulls(batch.num_rows() - 1);
                Arc::new(b.finish())
            } else {
                Arc::new(arrow_array::new_null_array(
                    &DataType::Binary,
                    batch.num_rows(),
                ))
            };
            arrays.push(col);
            match RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays) {
                Ok(b) => batch = b,
                Err(_) => {
                    self.err = Some("summary_batch".into());
                    return;
                }
            }
        }
        if let Err(e) = self.writer.write_row_group(&batch) {
            self.err = Some(e);
        }
    }
}

pub(in crate::ingest) struct Out {
    cols: Vec<Col>,
    /// Each column's length; a column behind `rows` owes nulls, appended in one run before its
    /// next value or at finish.
    lens: [usize; NCOLS],
    rows: usize,
    sink: Option<OutSink>,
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
    fn empty_cols() -> Vec<Col> {
        COLS.iter()
            .map(|(_, ty)| match ty {
                Ty::Utf8 => Col::Utf8(StringBuilder::new()),
                Ty::I64 => Col::I64(Int64Builder::new()),
                Ty::F64 => Col::F64(Float64Builder::new()),
                Ty::Bool => Col::Bool(BooleanBuilder::new()),
                Ty::Ts => Col::Ts(TimestampMillisecondBuilder::new().with_timezone("UTC")),
                Ty::Bin => Col::Bin(BinaryBuilder::new()),
            })
            .collect()
    }

    pub(in crate::ingest) fn new() -> Self {
        Self {
            cols: Self::empty_cols(),
            lens: [0; NCOLS],
            rows: 0,
            sink: None,
        }
    }

    pub(in crate::ingest) fn with_sink(sink: OutSink) -> Self {
        Self {
            cols: Self::empty_cols(),
            lens: [0; NCOLS],
            rows: 0,
            sink: Some(sink),
        }
    }

    fn take_batch(&mut self) -> Result<RecordBatch, String> {
        let rows = std::mem::take(&mut self.rows);
        let lens = std::mem::replace(&mut self.lens, [0; NCOLS]);
        let mut cols = std::mem::replace(&mut self.cols, Self::empty_cols());
        for (col, len) in cols.iter_mut().zip(lens) {
            col.append_nulls(rows - len);
        }
        let arrays: Vec<ArrayRef> = cols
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

    pub(in crate::ingest) fn flush(&mut self) {
        if self.rows == 0 || self.sink.is_none() {
            return;
        }
        if self.sink.as_ref().is_some_and(|s| s.err.is_some()) {
            self.rows = 0;
            self.lens = [0; NCOLS];
            self.cols = Self::empty_cols();
            return;
        }
        let batch = match self.take_batch() {
            Ok(b) => b,
            Err(e) => {
                if let Some(s) = self.sink.as_mut() {
                    s.err = Some(e);
                }
                return;
            }
        };
        if let Some(sink) = self.sink.as_mut() {
            sink.write(batch);
        }
    }

    pub(in crate::ingest) fn finish_writer(mut self) -> Result<Vec<u8>, String> {
        self.flush();
        let sink = self.sink.take().ok_or("summary_sink")?;
        if let Some(e) = sink.err {
            return Err(e);
        }
        sink.writer.finish()
    }

    /// Appends one row; a column given twice keeps its last value, and a missing or mistyped value
    /// is null.
    pub(in crate::ingest) fn push(&mut self, values: &[(C, V<'_>)]) {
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
        if self
            .sink
            .as_ref()
            .is_some_and(|s| self.rows >= s.flush_rows)
        {
            self.flush();
        }
    }

    pub(in crate::ingest) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub(in crate::ingest) fn len(&self) -> usize {
        self.rows
    }

    pub(in crate::ingest) fn finish(mut self) -> Result<RecordBatch, String> {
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

pub(in crate::ingest) fn effective_virtual_csv_columns(
    catalog: &serde_json::Value,
) -> BTreeMap<&str, &str> {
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

pub(super) fn virtual_csv_source(field: &str) -> Option<&'static str> {
    static SOURCES: std::sync::OnceLock<BTreeMap<&'static str, &'static str>> =
        std::sync::OnceLock::new();
    SOURCES
        .get_or_init(|| effective_virtual_csv_columns(crate::catalog::data()))
        .get(field)
        .copied()
}

pub(super) fn push_hists<'b>(row: &mut Vec<(C, V<'b>)>, cols: &[C], blobs: &'b [Option<Vec<u8>>]) {
    for (&c, blob) in cols.iter().zip(blobs) {
        if let Some(b) = blob {
            row.push((c, V::Bin(b)));
        }
    }
}

pub(super) fn opt_s(v: Option<&str>) -> V<'_> {
    v.map_or(V::Null, V::S)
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
pub(in crate::ingest) fn value_keep(field: &str) -> usize {
    match field {
        "bot_name" | "waf_signal" | "io_pair" => VALUE_TOP_K,
        _ => DIM_K,
    }
}

pub(super) const DAY_MS: i64 = 86_400_000;

pub(in crate::ingest) const SOURCE_CAPTURE_PROOF: &str = "!capture:bounded_v1";

// Only ingest windows carry join inputs. Keep raw request IDs out of summaries and
// put this in a separate column so browser projections never download the index.
pub(in crate::ingest) const SHIELD_JOIN: &str = "shield_join_v1";
pub(in crate::ingest) const SHIELD_LEG_BYTES: usize = 24;
pub(in crate::ingest) const SHIELD_JOIN_LIMIT: usize = 65_536 * SHIELD_LEG_BYTES;
