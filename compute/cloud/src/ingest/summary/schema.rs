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

pub const SUMMARY_VERSION: &str = "4";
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

/// All `filtered_origin` field names in deterministic write order.
pub const FILTERED_ORIGIN_FIELDS: [&str; 6] = [
    "status:overall",
    "status:edge",
    "status:pop",
    "status:oip",
    "status:url",
    "status:ost",
];

/// All `filtered_origin_series` field names in deterministic write order.
pub const FILTERED_ORIGIN_SERIES_FIELDS: [&str; 1] = ["status:overall"];

/// Max `(status, ...)` keys kept per `filtered_origin` field per window or hour bundle.
pub fn filtered_origin_cap(field: &str) -> usize {
    match field {
        "status:overall" => FILTERED_NET_STATUS_K,
        "status:edge" => FILTERED_NET_STATUS_K * 3,
        "status:pop" | "status:oip" | "status:url" | "status:ost" => 1000,
        _ => 16,
    }
}

/// Max `(status, ...)` keys kept per `filtered_origin_series` field per window or bundle.
pub fn filtered_origin_series_cap(field: &str) -> usize {
    match field {
        "status:overall" => FILTERED_NET_STATUS_K,
        _ => 16,
    }
}

/// All `filtered_perf` field names in deterministic write order.
pub const FILTERED_PERF_FIELDS: [&str; 4] = [
    "status:url",
    "status:asn",
    "status:ttl_bucket",
    "status:waterfall",
];

/// All `filtered_perf_series` field names in deterministic write order.
pub const FILTERED_PERF_SERIES_FIELDS: [&str; 1] = ["status:waterfall"];

/// Max `(status, ...)` keys kept per `filtered_perf` field per window or hour bundle.
pub fn filtered_perf_cap(field: &str) -> usize {
    match field {
        "status:url" | "status:asn" => 1000,
        "status:ttl_bucket" => FILTERED_NET_STATUS_K * 4,
        "status:waterfall" => FILTERED_NET_STATUS_K,
        _ => 16,
    }
}

/// Max `(status, ...)` keys kept per `filtered_perf_series` field per window or bundle.
pub fn filtered_perf_series_cap(field: &str) -> usize {
    match field {
        "status:waterfall" => FILTERED_NET_STATUS_K,
        _ => 16,
    }
}

/// Top header-size IPs kept per status in `filtered_sec/status:header_ip` so each kept status's
/// top 10 stay exact across max-merges.
pub const FILTERED_SEC_HEADER_IP_PER_STATUS: usize = 20;

/// All `filtered_sec` field names in deterministic write order.
pub const FILTERED_SEC_FIELDS: [&str; 8] = [
    "status:overview_bw",
    "status:req_header_size",
    "status:conn_reuse",
    "status:header_ip",
    "status:bot_ua",
    "status:tls_ciphers_sha_ip",
    "status:tls_cipher_ip",
    "status:ref_stem_ip",
];

/// Max `(status, ...)` keys kept per `filtered_sec` field per window or bundle.
pub fn filtered_sec_cap(field: &str) -> usize {
    match field {
        "status:overview_bw" => FILTERED_NET_STATUS_K,
        "status:req_header_size" => FILTERED_NET_STATUS_K * 6,
        "status:conn_reuse" => FILTERED_NET_STATUS_K * 5,
        "status:header_ip" => FILTERED_NET_STATUS_K * FILTERED_SEC_HEADER_IP_PER_STATUS,
        "status:bot_ua" => DIM_K,
        "status:tls_ciphers_sha_ip" | "status:tls_cipher_ip" | "status:ref_stem_ip" => IP_TOP_K,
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
    Count = ("count", F64),
    Truncated = ("truncated", Bool),
    Requests = ("requests", F64),
    Status4xx = ("status_4xx", F64),
    Status5xx = ("status_5xx", F64),
    Hits = ("hits", F64),
    CacheTotal = ("cache_total", F64),
    RespBytesSum = ("resp_bytes_sum", F64),
    TtfbSum = ("ttfb_sum", F64),
    TtfbCount = ("ttfb_count", F64),
    HitRequests = ("hit_requests", F64),
    MissRequests = ("miss_requests", F64),
    PassRequests = ("pass_requests", F64),
    SynthRequests = ("synth_requests", F64),
    OriginRequests = ("origin_requests", F64),
    BandwidthSaved = ("bandwidth_saved_bytes", F64),
    TotalBandwidth = ("total_bandwidth_bytes", F64),
    ShieldHits = ("shield_hit_requests", F64),
    ShieldTotal = ("shield_total_requests", F64),
    ThreatsBlocked = ("threats_blocked", F64),
    HitElapsedSum = ("hit_elapsed_sum", F64),
    HitElapsedCount = ("hit_elapsed_count", F64),
    MissElapsedSum = ("miss_elapsed_sum", F64),
    MissElapsedCount = ("miss_elapsed_count", F64),
    HitTtfbSum = ("hit_ttfb_sum", F64),
    HitTtfbCount = ("hit_ttfb_count", F64),
    MissTtfbSum = ("miss_ttfb_sum", F64),
    MissTtfbCount = ("miss_ttfb_count", F64),
    WaterfallCount = ("waterfall_count", F64),
    WaterfallFirstByteCount = ("waterfall_first_byte_count", F64),
    WaterfallLastByteCount = ("waterfall_last_byte_count", F64),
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
    ReqCount = ("req_count", F64),
    Country = ("country", Utf8),
    Asn = ("asn", I64),
    Reqs4xx = ("reqs_4xx", F64),
    Reqs5xx = ("reqs_5xx", F64),
    TotalBytes = ("total_bytes", F64),
    RttSum = ("rtt_sum", F64),
    RttCount = ("rtt_count", F64),
    EdgeCount = ("edge_count", F64),
    ShieldCount = ("shield_count", F64),
    UaMin = ("ua_min", Utf8),
    EdgeSidMax = ("edge_sid_max", Utf8),
    CmcdCount = ("cmcd_count", F64),
    Errors = ("errors", F64),
    CacheHits = ("cache_hits", F64),
    LatUsSum = ("lat_us_sum", F64),
    LatUsCount = ("lat_us_count", F64),
    Ost5xxCount = ("ost_5xx_count", F64),
    OstTotalCount = ("ost_total_count", F64),
    PlossSum = ("ploss_sum", F64),
    PlossCount = ("ploss_count", F64),
    TtfbHist = ("ttfb_hist", Bin),
    ElapsedHist = ("elapsed_hist", Bin),
    RttHist = ("rtt_hist", Bin),
    OttfbHist = ("ottfb_hist", Bin),
    OttlbHist = ("ottlb_hist", Bin),
    Label = ("label", Utf8),
    CwndSum = ("cwnd_sum", F64),
    CwndCount = ("cwnd_count", F64),
    RttvarSum = ("rttvar_sum", F64),
    RttvarCount = ("rttvar_count", F64),
    RetransSum = ("retrans_sum", F64),
    RetransCount = ("retrans_count", F64),
    LatSum = ("lat_sum", F64),
    LonSum = ("lon_sum", F64),
    GeoCount = ("geo_count", F64),
    SampleKey = ("sample_key", I64),
    ElapsedUs = ("elapsed_us", I64),
    OttfbUs = ("ottfb_us", I64),
    DeliveryRateSum = ("delivery_rate_sum", F64),
    DeliveryRateCount = ("delivery_rate_count", F64),
    ElapsedSum = ("elapsed_sum", F64),
    ElapsedCount = ("elapsed_count", F64),
    ObytesHist = ("obytes_hist", Bin),
    OverheadHist = ("overhead_hist", Bin),
    ThroughputSum = ("throughput_sum", F64),
    ThroughputCount = ("throughput_count", F64),
    ValueMax = ("value_max", I64),
    IoInSum = ("io_in_sum", F64),
    IoOutSum = ("io_out_sum", F64),
    RatioSum = ("ratio_sum", F64),
    RatioCount = ("ratio_count", F64),
    RttMin = ("rtt_min", F64),
    TcpRtt = ("tcp_rtt", F64),
    Pop = ("pop", Utf8),
    StatusMin = ("status_min", I64),
    TtlSum = ("ttl_sum", F64),
    Pivot = ("pivot", Utf8),
    PivotValue = ("pivot_value", Utf8),
    AuthAttempts = ("auth_attempts", F64),
    IpTotalReqs = ("ip_total_reqs", F64),
    AuthPathSketch = ("auth_path_sketch", Bin),
    NotFoundPathSketch = ("not_found_path_sketch", Bin),
    CacheStateV2Requests = ("cache_state_v2_requests", F64),
    ErrorRequests = ("error_requests", F64),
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

    fn finish_array(&mut self) -> ArrayRef {
        match self {
            Col::Utf8(b) => Arc::new(b.finish()),
            Col::I64(b) => Arc::new(b.finish()),
            Col::F64(b) => Arc::new(b.finish()),
            Col::Bool(b) => Arc::new(b.finish()),
            Col::Ts(b) => Arc::new(b.finish()),
            Col::Bin(b) => Arc::new(b.finish()),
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

    pub(in crate::ingest) fn flush(&mut self) {
        let Some(sink) = self.sink.as_mut() else {
            return;
        };
        if self.rows == 0 {
            return;
        }
        if sink.err.is_some() {
            self.rows = 0;
            self.lens = [0; NCOLS];
            self.cols = Self::empty_cols();
            return;
        }
        let rows = std::mem::take(&mut self.rows);
        let lens = std::mem::replace(&mut self.lens, [0; NCOLS]);
        let cols = &mut self.cols;
        let has_shield_join = sink.has_shield_join;
        let first_shield_legs = &mut sink.first_shield_legs;
        let res = sink.writer.write_row_group_with(rows, |idx, field| {
            if idx < NCOLS {
                if lens[idx] == 0 {
                    return Ok(arrow_array::new_null_array(field.data_type(), rows));
                }
                let owed = rows - lens[idx];
                if owed > 0 {
                    cols[idx].append_nulls(owed);
                }
                Ok(cols[idx].finish_array())
            } else if idx == NCOLS && has_shield_join {
                if let Some(legs) = first_shield_legs.take() {
                    let mut b = BinaryBuilder::with_capacity(rows, legs.len());
                    b.append_value(legs);
                    if rows > 1 {
                        b.append_nulls(rows - 1);
                    }
                    Ok(Arc::new(b.finish()))
                } else {
                    Ok(arrow_array::new_null_array(field.data_type(), rows))
                }
            } else {
                Err("summary_batch".into())
            }
        });
        if let Err(e) = res {
            sink.err = Some(e);
            self.cols = Self::empty_cols();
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
                    if owed > 0 {
                        b.append_nulls(owed);
                    }
                    b.append_value(s);
                    true
                }
                (Col::I64(b), V::I(i)) => {
                    if owed > 0 {
                        b.append_nulls(owed);
                    }
                    b.append_value(i);
                    true
                }
                (Col::F64(b), V::F(f)) => {
                    if owed > 0 {
                        b.append_nulls(owed);
                    }
                    b.append_value(f);
                    true
                }
                (Col::Bool(b), V::B(x)) => {
                    if owed > 0 {
                        b.append_nulls(owed);
                    }
                    b.append_value(x);
                    true
                }
                (Col::Ts(b), V::I(i)) => {
                    if owed > 0 {
                        b.append_nulls(owed);
                    }
                    b.append_value(i);
                    true
                }
                (Col::Bin(b), V::Bin(x)) => {
                    if owed > 0 {
                        b.append_nulls(owed);
                    }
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

    pub(in crate::ingest) fn finish_batch(&mut self) -> Result<RecordBatch, String> {
        let rows = std::mem::take(&mut self.rows);
        let lens = std::mem::replace(&mut self.lens, [0; NCOLS]);
        let schema = schema();
        let arrays: Vec<ArrayRef> = self
            .cols
            .iter_mut()
            .zip(lens)
            .zip(schema.fields())
            .map(|((col, len), field)| {
                if len == 0 {
                    return arrow_array::new_null_array(field.data_type(), rows);
                }
                let owed = rows - len;
                if owed > 0 {
                    col.append_nulls(owed);
                }
                col.finish_array()
            })
            .collect();
        RecordBatch::try_new(schema, arrays).map_err(|_| "summary_batch".into())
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

pub(super) struct RowBuf<'a, const N: usize> {
    buf: [(C, V<'a>); N],
    len: usize,
}

impl<'a, const N: usize> RowBuf<'a, N> {
    pub(super) fn new() -> Self {
        Self {
            buf: [(C::Bundle, V::Null); N],
            len: 0,
        }
    }

    pub(super) fn push(&mut self, c: C, v: V<'a>) {
        self.buf[self.len] = (c, v);
        self.len += 1;
    }

    pub(super) fn extend_from_slice(&mut self, items: &[(C, V<'a>)]) {
        let end = self.len + items.len();
        self.buf[self.len..end].copy_from_slice(items);
        self.len = end;
    }

    pub(super) fn as_slice(&self) -> &[(C, V<'a>)] {
        &self.buf[..self.len]
    }
}

pub(super) fn push_hist_bufs<'b, const N: usize>(
    row: &mut RowBuf<'b, N>,
    cols: &[C],
    bufs: &'b [Vec<u8>],
) {
    for (&c, b) in cols.iter().zip(bufs) {
        if !b.is_empty() {
            row.push(c, V::Bin(b));
        }
    }
}

pub(super) fn push_hist_slices<'b, const N: usize>(
    row: &mut RowBuf<'b, N>,
    cols: &[C],
    blobs: &'b [Option<Vec<u8>>],
) {
    for (&c, blob) in cols.iter().zip(blobs) {
        if let Some(b) = blob {
            row.push(c, V::Bin(b));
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, BinaryArray, StringArray, TimestampMillisecondArray};
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    fn append_shield_join(batch: RecordBatch, legs: Option<&[u8]>) -> RecordBatch {
        let mut fields = batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new(SHIELD_JOIN, DataType::Binary, true)));
        let mut arrays = batch.columns().to_vec();
        let col: ArrayRef = if let Some(legs) = legs {
            let mut b = BinaryBuilder::with_capacity(batch.num_rows(), legs.len());
            b.append_value(legs);
            if batch.num_rows() > 1 {
                b.append_nulls(batch.num_rows() - 1);
            }
            Arc::new(b.finish())
        } else {
            arrow_array::new_null_array(&DataType::Binary, batch.num_rows())
        };
        arrays.push(col);
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    #[test]
    fn null_array_preserves_utc_timezone() {
        let ts_ty = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        let arr = arrow_array::new_null_array(&ts_ty, 3);
        assert_eq!(arr.data_type(), &ts_ty);
        assert_eq!(arr.len(), 3);
        assert_eq!(arr.null_count(), 3);

        let empty = arrow_array::new_null_array(&ts_ty, 0);
        assert_eq!(empty.data_type(), &ts_ty);
        assert_eq!(empty.len(), 0);
        assert_eq!(empty.null_count(), 0);
    }

    #[test]
    fn out_flush_streams_row_groups_byte_identically_to_record_batch() {
        let ts_ty = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        let legs = vec![7u8; SHIELD_LEG_BYTES];
        let mut fields = schema().fields().to_vec();
        fields.push(Arc::new(Field::new(SHIELD_JOIN, DataType::Binary, true)));
        let out_schema = Arc::new(Schema::new(fields));

        let rows: Vec<Vec<(C, V<'_>)>> = vec![
            vec![
                (C::Bundle, V::S("overview")),
                (C::Bucket, V::I(1_700_000_000_000)),
                (C::Requests, V::F(10.0)),
                (C::Truncated, V::B(false)),
                (C::TtfbSum, V::F(1.5)),
            ],
            vec![(C::Bundle, V::S("time_series")), (C::Requests, V::F(20.0))],
            vec![
                (C::Bundle, V::S("all_fields")),
                (C::FieldName, V::S("status")),
                (C::Value, V::S("200")),
                (C::Count, V::F(5.0)),
                (C::IpSketch, V::Bin(b"sk")),
            ],
            vec![
                (C::Bundle, V::S("all_fields")),
                (C::Value, V::S("404")),
                (C::Count, V::F(3.0)),
                (C::Truncated, V::B(true)),
                (C::TtfbSum, V::F(2.5)),
            ],
            vec![
                (C::Bundle, V::S("overview")),
                (C::Bucket, V::I(1_700_000_060_000)),
                (C::Requests, V::F(30.0)),
            ],
        ];

        let stream_writer = crate::ingest::convert::SummaryBatchWriter::try_new_with_zstd_level(
            out_schema.clone(),
            vec![],
            true,
            -1,
        )
        .unwrap();
        let mut streamed_out = Out::with_sink(OutSink::new(stream_writer, 2, Some(legs.clone())));
        for row in &rows {
            streamed_out.push(row);
        }
        let streamed = streamed_out.finish_writer().unwrap();

        let mut ref_writer = crate::ingest::convert::SummaryBatchWriter::try_new_with_zstd_level(
            out_schema,
            vec![],
            true,
            -1,
        )
        .unwrap();
        for (rg_idx, chunk) in rows.chunks(2).enumerate() {
            let mut rg = Out::new();
            for row in chunk {
                rg.push(row);
            }
            let batch = append_shield_join(
                rg.finish_batch().unwrap(),
                (rg_idx == 0).then_some(legs.as_slice()),
            );
            ref_writer.write_row_group(&batch).unwrap();
        }
        let reference = ref_writer.finish().unwrap();

        assert_eq!(streamed, reference);

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(streamed)).unwrap();
        assert_eq!(reader.metadata().num_row_groups(), 3);
        assert_eq!(
            reader
                .schema()
                .field_with_name("bucket")
                .unwrap()
                .data_type(),
            &ts_ty
        );
        assert_eq!(
            reader
                .schema()
                .field_with_name(SHIELD_JOIN)
                .unwrap()
                .data_type(),
            &DataType::Binary
        );
        let mut row_idx = 0usize;
        for part in reader.build().unwrap() {
            let batch = part.unwrap();
            let bundles = batch
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let buckets = batch
                .column_by_name("bucket")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let joins = batch
                .column_by_name(SHIELD_JOIN)
                .unwrap()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            for r in 0..batch.num_rows() {
                assert!(!bundles.is_null(r));
                match row_idx {
                    0 => {
                        assert_eq!(buckets.value(r), 1_700_000_000_000);
                        assert_eq!(joins.value(r), legs.as_slice());
                    }
                    4 => {
                        assert_eq!(buckets.value(r), 1_700_000_060_000);
                        assert!(joins.is_null(r));
                    }
                    _ => {
                        assert!(buckets.is_null(r));
                        assert!(joins.is_null(r));
                    }
                }
                row_idx += 1;
            }
        }
        assert_eq!(row_idx, 5);
    }

    #[test]
    fn out_flush_error_resets_builders_cleanly() {
        let mut fields = schema().fields().to_vec();
        fields.push(Arc::new(Field::new(SHIELD_JOIN, DataType::Binary, true)));
        fields.push(Arc::new(Field::new("extra", DataType::Int64, true)));
        let bad_writer = crate::ingest::convert::SummaryBatchWriter::try_new_with_zstd_level(
            Arc::new(Schema::new(fields)),
            vec![],
            true,
            -1,
        )
        .unwrap();
        let mut out = Out::with_sink(OutSink::new(
            bad_writer,
            10,
            Some(vec![1u8; SHIELD_LEG_BYTES]),
        ));
        out.push(&[(C::Bundle, V::S("overview")), (C::Bucket, V::I(123))]);
        out.flush();
        assert!(out.is_empty());
        assert_eq!(out.lens, [0; NCOLS]);
        assert_eq!(out.cols.len(), NCOLS);
        assert_eq!(
            out.sink.as_ref().and_then(|s| s.err.as_deref()),
            Some("summary_batch")
        );
        out.push(&[(C::Bundle, V::S("overview")), (C::Bucket, V::I(456))]);
        assert_eq!(out.finish_writer().unwrap_err(), "summary_batch");
    }

    #[test]
    fn out_finish_batch_reuses_builders_across_row_groups_byte_identically() {
        let chunks: [&[&[(C, V<'_>)]]; 2] = [
            &[
                &[
                    (C::Bundle, V::S("overview")),
                    (C::Bucket, V::I(1_700_000_000_000)),
                    (C::Requests, V::F(10.0)),
                ],
                &[
                    (C::Bundle, V::S("time_series")),
                    (C::Requests, V::F(20.0)),
                    (C::Truncated, V::B(true)),
                ],
            ],
            &[&[
                (C::Bundle, V::S("all_fields")),
                (C::FieldName, V::S("status")),
                (C::Value, V::S("200")),
                (C::Count, V::F(5.0)),
                (C::IpSketch, V::Bin(b"sk")),
            ]],
        ];

        let mut reused_writer =
            crate::ingest::convert::SummaryBatchWriter::try_new_with_zstd_level(
                schema(),
                vec![],
                false,
                -1,
            )
            .unwrap();
        let mut reused = Out::new();
        for chunk in chunks {
            for row in chunk {
                reused.push(row);
            }
            let batch = reused.finish_batch().unwrap();
            reused_writer.write_row_group(&batch).unwrap();
            assert!(reused.is_empty());
        }
        let reused_bytes = reused_writer.finish().unwrap();

        let mut fresh_writer = crate::ingest::convert::SummaryBatchWriter::try_new_with_zstd_level(
            schema(),
            vec![],
            false,
            -1,
        )
        .unwrap();
        for chunk in chunks {
            let mut fresh = Out::new();
            for row in chunk {
                fresh.push(row);
            }
            fresh_writer
                .write_row_group(&fresh.finish_batch().unwrap())
                .unwrap();
        }
        let fresh_bytes = fresh_writer.finish().unwrap();

        assert_eq!(reused_bytes, fresh_bytes);
    }

    #[test]
    fn row_buf_and_push_hist_slices_match_vec_push_hists() {
        let blobs: [Option<Vec<u8>>; 5] = [
            Some(vec![1, 2, 3]),
            None,
            Some(vec![4, 5]),
            None,
            Some(vec![6]),
        ];
        let mut vec_row: Vec<(C, V<'_>)> = vec![
            (C::Bundle, V::S("overview")),
            (C::Bucket, V::I(1_700_000_000_000)),
            (C::Requests, V::F(7.0)),
        ];
        for (&c, blob) in HIST_COLS.iter().zip(&blobs) {
            if let Some(b) = blob {
                vec_row.push((c, V::Bin(b)));
            }
        }

        let mut stack_row: RowBuf<'_, 8> = RowBuf::new();
        stack_row.extend_from_slice(&[
            (C::Bundle, V::S("overview")),
            (C::Bucket, V::I(1_700_000_000_000)),
        ]);
        stack_row.push(C::Requests, V::F(7.0));
        push_hist_slices(&mut stack_row, &HIST_COLS, &blobs);

        let bufs: [Vec<u8>; 5] = blobs.clone().map(Option::unwrap_or_default);
        let mut buf_row: RowBuf<'_, 8> = RowBuf::new();
        buf_row.extend_from_slice(&[
            (C::Bundle, V::S("overview")),
            (C::Bucket, V::I(1_700_000_000_000)),
        ]);
        buf_row.push(C::Requests, V::F(7.0));
        push_hist_bufs(&mut buf_row, &HIST_COLS, &bufs);

        let mut out = Out::new();
        out.push(&vec_row);
        out.push(stack_row.as_slice());
        out.push(buf_row.as_slice());
        let batch = out.finish_batch().unwrap();
        assert_eq!(batch.num_rows(), 3);
        for col in batch.columns() {
            assert_eq!(col.slice(0, 1).as_ref(), col.slice(1, 1).as_ref());
            assert_eq!(col.slice(0, 1).as_ref(), col.slice(2, 1).as_ref());
        }
    }
}
