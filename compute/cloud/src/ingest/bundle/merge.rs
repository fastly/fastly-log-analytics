use super::{
    keys::{Unit, DAY_TOP_K, DAY_URL_K, HOUR_S, SERIES_ASN_TOP_K, SERIES_CITY_TOP_K},
    partial_io::{pack_partial_owned, unpack_partial, PARTIAL_MAGIC, PARTIAL_VERSION},
    shield_join::{overheads_are_ambiguous, ShieldJoin},
};
use crate::ingest::{
    cmcd_summary,
    convert::FastMap,
    hist::Hist,
    request_plan::current_request_catalog_plan_id,
    rum_summary,
    summary::{self, Hll, Out, Ty, C, COLS, DIMS, V},
};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use parquet::{
    arrow::{
        arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder},
        ProjectionMask,
    },
    file::metadata::KeyValue,
};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Range,
    sync::OnceLock,
};

pub(super) use crate::ingest::summary::MAX_SUMMARY_RG_ROWS;

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Cell {
    Null,
    I(i64),
    F(f64),
    S(String),
    /// A non-empty latency histogram.
    H(Box<Hist>),
    /// Prior time buckets rarely overlap the next fold. Keep their validated bytes compact.
    PackedHist(Box<[u8]>),
    /// An HLL++ distinct-item sketch.
    Sketch(Box<Hll>),
}

#[derive(Clone, Copy)]
pub(super) enum Op {
    Sum,
    Min,
    Max,
    /// Histograms add bucket by bucket.
    Merge,
    /// HLL++ sketches union register-by-register.
    MergeHll,
}

use Op::{Max, Merge, MergeHll, Min, Sum};

pub(super) const TS_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Status4xx, Sum),
    (C::Status5xx, Sum),
    (C::Hits, Sum),
    (C::MissRequests, Sum),
    (C::CacheTotal, Sum),
    (C::RespBytesSum, Sum),
    (C::TtfbSum, Sum),
    (C::TtfbCount, Sum),
];

pub(super) const OV_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::HitRequests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::SynthRequests, Sum),
    (C::OriginRequests, Sum),
    (C::BandwidthSaved, Sum),
    (C::TotalBandwidth, Sum),
    (C::ShieldHits, Sum),
    (C::ShieldTotal, Sum),
    (C::ThreatsBlocked, Sum),
    (C::HitElapsedSum, Sum),
    (C::HitElapsedCount, Sum),
    (C::MissElapsedSum, Sum),
    (C::MissElapsedCount, Sum),
    (C::HitTtfbSum, Sum),
    (C::HitTtfbCount, Sum),
    (C::MissTtfbSum, Sum),
    (C::MissTtfbCount, Sum),
    (C::WaterfallCount, Sum),
    (C::EdgeProcessingSum, Sum),
    (C::OriginWaitSum, Sum),
    (C::OriginDownloadSum, Sum),
    (C::ClientDownloadSum, Sum),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
    (C::WaterfallFirstByteCount, Sum),
    (C::WaterfallLastByteCount, Sum),
];

pub(super) const SESSION_COLS: &[(C, Op)] = &[
    (C::FirstTs, Min),
    (C::LastTs, Max),
    (C::ReqCount, Sum),
    (C::Country, Min),
    (C::Asn, Min),
    (C::Reqs4xx, Sum),
    (C::Reqs5xx, Sum),
    (C::TotalBytes, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::EdgeCount, Sum),
    (C::ShieldCount, Sum),
    (C::UaMin, Min),
    (C::EdgeSidMax, Max),
    (C::CmcdCount, Sum),
];
/// Index of `req_count` in `SESSION_COLS`.
const SESSION_REQS: usize = 2;

const DIM_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Errors, Sum),
    (C::CacheHits, Sum),
    (C::MissRequests, Sum),
    (C::RespBytesSum, Sum),
    (C::LatUsSum, Sum),
    (C::LatUsCount, Sum),
    (C::Ost5xxCount, Sum),
    (C::OstTotalCount, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::Status5xx, Sum),
    (C::CwndSum, Sum),
    (C::CwndCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::RetransCount, Sum),
    (C::LatSum, Sum),
    (C::LonSum, Sum),
    (C::GeoCount, Sum),
    (C::Label, Min),
    (C::TtfbHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
];

pub(super) const SERIES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Status5xx, Sum),
    (C::RespBytesSum, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::LatSum, Sum),
    (C::LonSum, Sum),
    (C::GeoCount, Sum),
    (C::Label, Min),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
    (C::MissRequests, Sum),
];

const BIN_COLS: &[(C, Op)] = &[(C::Requests, Sum)];

const TRANSPORT_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::Count, Sum),
    (C::RespBytesSum, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::DeliveryRateSum, Sum),
    (C::DeliveryRateCount, Sum),
    (C::RetransCount, Sum),
    (C::RttHist, Merge),
];

const ORIGIN_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::Ost5xxCount, Sum),
    (C::OstTotalCount, Sum),
    (C::TtfbHist, Merge),
    (C::OttlbHist, Merge),
    (C::OverheadHist, Merge),
    (C::ObytesHist, Merge),
];

const URL_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::ElapsedSum, Sum),
    (C::ElapsedCount, Sum),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
];

const QUALITY_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::ThroughputSum, Sum),
    (C::ThroughputCount, Sum),
];

const ASSET_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::RespBytesSum, Sum),
    (C::TtfbSum, Sum),
    (C::OriginWaitSum, Sum),
    (C::OriginRequests, Sum),
];
const ASSET_URL_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::RespBytesSum, Sum),
    (C::StatusMin, Min),
    (C::TtlSum, Sum),
];

const HEADER_IP_COLS: &[(C, Op)] = &[(C::ValueMax, Max)];

const BOT_UA_COLS: &[(C, Op)] = &[(C::RespBytesSum, Sum), (C::Requests, Sum), (C::Count, Sum)];

const CRAWLER_UA_COLS: &[(C, Op)] = &[(C::Requests, Sum), (C::RespBytesSum, Sum)];

const TLS_FP_COLS: &[(C, Op)] = &[(C::Requests, Sum), (C::Count, Sum)];

const VALUE_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::RespBytesSum, Sum),
    (C::Count, Sum),
    (C::ElapsedSum, Sum),
    (C::ElapsedCount, Sum),
    (C::IoInSum, Sum),
    (C::IoOutSum, Sum),
    (C::RatioSum, Sum),
    (C::RatioCount, Sum),
];

/// One row per sample key (`value`); `requests` is always 1, so ranking keeps the smallest keys.
const PROXY_COLS: &[(C, Op)] = &[
    (C::Requests, Min),
    (C::Ip, Min),
    (C::Asn, Min),
    (C::RttMin, Min),
    (C::TcpRtt, Min),
    (C::LatSum, Min),
    (C::LonSum, Min),
    (C::Pop, Min),
    (C::Country, Min),
    (C::Label, Min),
];

const SAMPLE_COLS: &[(C, Op)] = &[
    (C::Value, Min),
    (C::TtfbSum, Sum),
    (C::ElapsedUs, Sum),
    (C::OttfbUs, Sum),
    (C::RttSum, Sum),
];

/// `ins_url` (`url` field): `Status5xx` is `status >= 500`; `HitRequests`/`MissRequests`/
/// `PassRequests` count the classified cache outcome of the raw `cache` column.
const INS_URL_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Errors, Sum),
    (C::Status5xx, Sum),
    (C::HitRequests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::Count, Sum),
];

/// `ins_ip` (`ip` baseline, `ip_win` window-side auth/404/request counts + HLL path sketches,
/// plus `stale_browser`, `ip_ls`, `ip_odc`, `ip_ca`, `ip_sh`, `rfd_ja4`, `rfd_ja3`).
const INS_IP_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::Errors, Sum),
    (C::Count, Sum),
    (C::AuthAttempts, Sum),
    (C::IpTotalReqs, Sum),
    (C::ElapsedSum, Sum),
    (C::AuthPathSketch, MergeHll),
    (C::NotFoundPathSketch, MergeHll),
    (C::ElapsedHist, Merge),
];

/// `ins_lat` (`city`, `pop`, `metro_dr`, and `asn_metro` fields): /insights latency and delivery baselines (`ElapsedHist` in µs).
const INS_LAT_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::ElapsedCount, Sum),
    (C::ElapsedHist, Merge),
];

/// `ins_asn` (`asn`, `health`, and `c_type_mix` fields): ASN hosting share, network health, and content-type mix baselines for /insights.
const INS_ASN_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::Count, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::RetransSum, Sum),
    (C::RetransCount, Sum),
];

/// `shield_routes` (`route` field): edge `rid` to shield `prid`;
/// `OverheadHist` holds `(edge_ottfb_us - shield_ottfb_us)` and `Errors` counts negative deltas.
const SHIELD_ROUTES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::OverheadHist, Merge),
    (C::Errors, Sum),
];

const FILTERED_ROLLUPS_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Count, Sum),
    (C::Errors, Sum),
    (C::Status5xx, Sum),
    (C::CacheHits, Sum),
    (C::HitRequests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::ErrorRequests, Sum),
    (C::RespBytesSum, Sum),
    (C::LatUsSum, Sum),
    (C::LatUsCount, Sum),
    (C::Ost5xxCount, Sum),
    (C::OstTotalCount, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::CwndSum, Sum),
    (C::CwndCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::RetransCount, Sum),
    (C::ElapsedSum, Sum),
    (C::ElapsedCount, Sum),
    (C::DeliveryRateSum, Sum),
    (C::DeliveryRateCount, Sum),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
];

const FILTERED_NET_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Count, Sum),
    (C::Status5xx, Sum),
    (C::CacheHits, Sum),
    (C::MissRequests, Sum),
    (C::RespBytesSum, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::CwndSum, Sum),
    (C::CwndCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::RetransCount, Sum),
    (C::DeliveryRateSum, Sum),
    (C::DeliveryRateCount, Sum),
    (C::ThroughputSum, Sum),
    (C::ThroughputCount, Sum),
    (C::Label, Min),
    (C::RttHist, Merge),
    (C::TtfbHist, Merge),
];

const FILTERED_NET_SERIES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Status5xx, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::LatSum, Sum),
    (C::LonSum, Sum),
    (C::GeoCount, Sum),
    (C::Label, Min),
    (C::RttHist, Merge),
];

const FILTERED_ORIGIN_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::Ost5xxCount, Sum),
    (C::OstTotalCount, Sum),
    (C::Count, Sum),
    (C::TtfbHist, Merge),
    (C::OttlbHist, Merge),
    (C::OverheadHist, Merge),
    (C::ObytesHist, Merge),
];

const FILTERED_ORIGIN_TTFB_IDX: usize = 7;
const _: () = assert!(matches!(
    FILTERED_ORIGIN_COLS[FILTERED_ORIGIN_TTFB_IDX].0,
    C::TtfbHist
));

const FILTERED_ORIGIN_SERIES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::MissRequests, Sum),
    (C::TtfbHist, Merge),
];

const FILTERED_PERF_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::ElapsedSum, Sum),
    (C::ElapsedCount, Sum),
    (C::ElapsedHist, Merge),
    (C::WaterfallCount, Sum),
    (C::WaterfallFirstByteCount, Sum),
    (C::WaterfallLastByteCount, Sum),
    (C::EdgeProcessingSum, Sum),
    (C::OriginWaitSum, Sum),
    (C::OriginDownloadSum, Sum),
    (C::ClientDownloadSum, Sum),
];

const FILTERED_PERF_ELAPSED_SUM_IDX: usize = 2;
const FILTERED_PERF_ELAPSED_COUNT_IDX: usize = 3;
const FILTERED_PERF_ELAPSED_HIST_IDX: usize = 4;
const _: () = assert!(matches!(
    FILTERED_PERF_COLS[FILTERED_PERF_ELAPSED_SUM_IDX].0,
    C::ElapsedSum
));
const _: () = assert!(matches!(
    FILTERED_PERF_COLS[FILTERED_PERF_ELAPSED_COUNT_IDX].0,
    C::ElapsedCount
));
const _: () = assert!(matches!(
    FILTERED_PERF_COLS[FILTERED_PERF_ELAPSED_HIST_IDX].0,
    C::ElapsedHist
));

const FILTERED_PERF_SERIES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::WaterfallCount, Sum),
    (C::WaterfallFirstByteCount, Sum),
    (C::WaterfallLastByteCount, Sum),
    (C::EdgeProcessingSum, Sum),
    (C::OriginWaitSum, Sum),
    (C::OriginDownloadSum, Sum),
    (C::ClientDownloadSum, Sum),
];

const FILTERED_SEC_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::Count, Sum),
    (C::RespBytesSum, Sum),
    (C::TotalBandwidth, Sum),
    (C::ValueMax, Max),
    (C::IpSketch, MergeHll),
];

const FILTERED_SEC_RESP_BYTES_IDX: usize = 2;
const FILTERED_SEC_VALUE_MAX_IDX: usize = 4;
const _: () = assert!(matches!(
    FILTERED_SEC_COLS[FILTERED_SEC_RESP_BYTES_IDX].0,
    C::RespBytesSum
));
const _: () = assert!(matches!(
    FILTERED_SEC_COLS[FILTERED_SEC_VALUE_MAX_IDX].0,
    C::ValueMax
));

/// A bundle of `(field, value)` rows that sum per value (and, when `timed`, per bucket), cut to
/// the values with the most requests (`cols[0]`) and counted in `dim_totals`.
pub(super) struct Group {
    pub(super) name: &'static str,
    pub(super) cols: &'static [(C, Op)],
    pub(super) timed: bool,
    /// Field write order; others follow by name.
    pub(super) fields: &'static [&'static str],
    /// Fields newer than some version-3 summaries: written only when every source has them
    /// (a `dim_totals` row), so a mix with older sources reads as absent, not as a partial sum.
    pub(super) gated: &'static [&'static str],
}

/// The group of per-minute /origin rows: kept at minutes in hour bundles and dropped from day
/// bundles, which no sub-five-minute series reads.
const MINUTE_GROUP: &str = "series1";

const ORIGIN_SERIES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::TtfbHist, Merge),
    (C::OttlbHist, Merge),
    (C::MissRequests, Sum),
];

pub(super) const GROUPS: [Group; 31] = [
    Group {
        name: "dims",
        cols: DIM_COLS,
        timed: false,
        fields: DIMS,
        gated: &[],
    },
    Group {
        name: "series5",
        cols: SERIES_COLS,
        timed: true,
        fields: &[
            "overall",
            "proto",
            "asn",
            "city",
            summary::METRO_CITY,
            "origin",
        ],
        gated: &["origin", "city", summary::METRO_CITY],
    },
    Group {
        name: MINUTE_GROUP,
        cols: ORIGIN_SERIES_COLS,
        timed: true,
        fields: &["origin"],
        gated: &["origin"],
    },
    Group {
        name: "bins",
        cols: BIN_COLS,
        timed: true,
        fields: &["req_header_size", "verified_bot", "conn_reuse"],
        gated: &[],
    },
    Group {
        name: "assets",
        cols: ASSET_COLS,
        timed: false,
        fields: &["asset", "asset_status"],
        gated: &["asset_status"],
    },
    Group {
        name: "transport",
        cols: TRANSPORT_COLS,
        timed: false,
        fields: &["overall", "proto", "connection"],
        gated: &["overall", "proto", "connection"],
    },
    Group {
        name: "origin",
        cols: ORIGIN_COLS,
        timed: false,
        fields: &["overall", "edge", "pop"],
        gated: &["overall", "edge", "pop"],
    },
    Group {
        name: "urls",
        cols: URL_COLS,
        timed: false,
        fields: &["url", "asn", "ttl_bucket"],
        gated: &["url", "asn", "ttl_bucket"],
    },
    Group {
        name: "quality",
        cols: QUALITY_COLS,
        timed: false,
        fields: &["overall", "asn", "region"],
        gated: &["overall", "asn", "region"],
    },
    Group {
        name: "header_ip",
        cols: HEADER_IP_COLS,
        timed: false,
        fields: &["ip"],
        gated: &["ip"],
    },
    Group {
        name: "crawler_ua",
        cols: CRAWLER_UA_COLS,
        timed: false,
        fields: &["ua"],
        gated: &["ua"],
    },
    Group {
        name: "bot_ua",
        cols: BOT_UA_COLS,
        timed: false,
        fields: &["ua"],
        gated: &["ua"],
    },
    Group {
        name: "tls_fp",
        cols: TLS_FP_COLS,
        timed: false,
        fields: &["fp", "fp_country"],
        gated: &["fp", "fp_country"],
    },
    Group {
        name: "value",
        cols: VALUE_COLS,
        timed: true,
        fields: &summary::VALUE_FIELDS,
        gated: &summary::VALUE_FIELDS,
    },
    Group {
        name: "proxy",
        cols: PROXY_COLS,
        timed: false,
        fields: &["sample"],
        gated: &["sample"],
    },
    Group {
        name: "ins_url",
        cols: INS_URL_COLS,
        timed: false,
        fields: &["url", "pcr"],
        gated: &["url", "pcr"],
    },
    Group {
        name: "ins_ip",
        cols: INS_IP_COLS,
        timed: false,
        fields: &[
            "ip",
            "ip_win",
            "stale_browser",
            "ip_odc",
            "ip_sh",
            "rfd_ja4",
            "rfd_ja3",
            "ip_ls",
            "ip_ca",
            "ip_rsa",
            "fp_cov",
        ],
        gated: &[
            "ip",
            "ip_win",
            "stale_browser",
            "ip_odc",
            "ip_sh",
            "rfd_ja4",
            "rfd_ja3",
            "ip_ls",
            "ip_ca",
            "ip_rsa",
            "fp_cov",
        ],
    },
    Group {
        name: "asset_urls",
        cols: ASSET_URL_COLS,
        timed: false,
        fields: &["large", "low_ttl"],
        gated: &["large", "low_ttl"],
    },
    Group {
        name: "ins_lat",
        cols: INS_LAT_COLS,
        timed: false,
        fields: &[
            "city",
            "pop",
            "server_region",
            "ottfb",
            "timeout_split",
            "metro_dr",
            "asn_metro",
        ],
        gated: &[
            "city",
            "pop",
            "server_region",
            "ottfb",
            "timeout_split",
            "metro_dr",
            "asn_metro",
        ],
    },
    Group {
        name: "ins_asn",
        cols: INS_ASN_COLS,
        timed: false,
        fields: &["asn", "health", "c_type_mix"],
        gated: &["asn", "health", "c_type_mix"],
    },
    Group {
        name: "shield_routes",
        cols: SHIELD_ROUTES_COLS,
        timed: false,
        fields: &["route", SHIELD_ROUTE_PROOF],
        gated: &["route", SHIELD_ROUTE_PROOF],
    },
    Group {
        name: "filtered_rollups",
        cols: FILTERED_ROLLUPS_COLS,
        timed: false,
        fields: &summary::FILTERED_ROLLUP_FIELDS,
        gated: &summary::FILTERED_ROLLUP_FIELDS,
    },
    Group {
        name: "ins_source",
        cols: &[],
        timed: false,
        fields: &[],
        gated: &[],
    },
    Group {
        name: "filtered_value",
        cols: VALUE_COLS,
        timed: true,
        fields: &summary::FILTERED_VALUE_FIELDS,
        gated: &summary::FILTERED_VALUE_FIELDS,
    },
    Group {
        name: "filtered_net",
        cols: FILTERED_NET_COLS,
        timed: false,
        fields: &summary::FILTERED_NET_GROUP_FIELDS,
        gated: &summary::FILTERED_NET_GROUP_FIELDS,
    },
    Group {
        name: "filtered_net_series",
        cols: FILTERED_NET_SERIES_COLS,
        timed: true,
        fields: &summary::FILTERED_NET_SERIES_FIELDS,
        gated: &summary::FILTERED_NET_SERIES_FIELDS,
    },
    Group {
        name: "filtered_origin",
        cols: FILTERED_ORIGIN_COLS,
        timed: false,
        fields: &summary::FILTERED_ORIGIN_FIELDS,
        gated: &summary::FILTERED_ORIGIN_FIELDS,
    },
    Group {
        name: "filtered_origin_series",
        cols: FILTERED_ORIGIN_SERIES_COLS,
        timed: true,
        fields: &summary::FILTERED_ORIGIN_SERIES_FIELDS,
        gated: &summary::FILTERED_ORIGIN_SERIES_FIELDS,
    },
    Group {
        name: "filtered_perf",
        cols: FILTERED_PERF_COLS,
        timed: false,
        fields: &summary::FILTERED_PERF_FIELDS,
        gated: &summary::FILTERED_PERF_FIELDS,
    },
    Group {
        name: "filtered_perf_series",
        cols: FILTERED_PERF_SERIES_COLS,
        timed: true,
        fields: &summary::FILTERED_PERF_SERIES_FIELDS,
        gated: &summary::FILTERED_PERF_SERIES_FIELDS,
    },
    Group {
        name: "filtered_sec",
        cols: FILTERED_SEC_COLS,
        timed: false,
        fields: &summary::FILTERED_SEC_FIELDS,
        gated: &summary::FILTERED_SEC_FIELDS,
    },
];

#[inline]
pub(super) fn group_index(name: &str) -> Option<usize> {
    match name {
        "dims" => Some(0),
        "series5" => Some(1),
        MINUTE_GROUP => Some(2),
        "bins" => Some(3),
        "assets" => Some(4),
        "transport" => Some(5),
        "origin" => Some(6),
        "urls" => Some(7),
        "quality" => Some(8),
        "header_ip" => Some(9),
        "crawler_ua" => Some(10),
        "bot_ua" => Some(11),
        "tls_fp" => Some(12),
        "value" => Some(13),
        "proxy" => Some(14),
        "ins_url" => Some(15),
        "ins_ip" => Some(16),
        "asset_urls" => Some(17),
        "ins_lat" => Some(18),
        "ins_asn" => Some(19),
        "shield_routes" => Some(20),
        "filtered_rollups" => Some(21),
        "ins_source" => Some(22),
        "filtered_value" => Some(23),
        "filtered_net" => Some(24),
        "filtered_net_series" => Some(25),
        "filtered_origin" => Some(26),
        "filtered_origin_series" => Some(27),
        "filtered_perf" => Some(28),
        "filtered_perf_series" => Some(29),
        "filtered_sec" => Some(30),
        _ => None,
    }
}

impl Group {
    /// Candidate values kept per field while folding: 4x what a final bundle writes.
    fn keep(&self, field: &str) -> usize {
        match (self.name, field) {
            ("series5", "asn") => summary::SERIES_ASN_K,
            ("series5", "city" | summary::METRO_CITY) => summary::SERIES_CITY_K,
            ("urls", "url") => summary::URL_K,
            ("header_ip", _) => summary::HEADER_IP_K,
            ("tls_fp", _) => summary::TLS_FP_K,
            ("value", field) => summary::value_keep(field),
            ("asset_urls", _) => summary::ASSET_URL_K,
            ("assets", "asset_status") => summary::ASSET_STATUS_K,
            ("proxy", _) => summary::SAMPLE_K,
            ("ins_url", _) => summary::INS_URL_K,
            ("ins_ip", _) => summary::INS_IP_K,
            ("ins_lat", "city") => summary::SERIES_CITY_K,
            ("ins_asn", _) => summary::INS_ASN_K,
            ("shield_routes", _) => summary::SHIELD_ROUTE_K,
            ("filtered_rollups", field) => summary::filtered_rollup_cap(field),
            ("filtered_value", field) => summary::filtered_value_cap(field),
            ("filtered_net", field) => summary::filtered_net_cap(field),
            ("filtered_net_series", field) => summary::filtered_net_series_cap(field),
            ("filtered_origin", field) => summary::filtered_origin_cap(field),
            ("filtered_origin_series", field) => summary::filtered_origin_series_cap(field),
            ("filtered_perf", field) => summary::filtered_perf_cap(field),
            ("filtered_perf_series", field) => summary::filtered_perf_series_cap(field),
            ("filtered_sec", field) => summary::filtered_sec_cap(field),
            _ => summary::DIM_K,
        }
    }

    /// Values a final bundle writes per field: an hour keeps the folding candidates, since day
    /// bundles fold hour bundles; a day writes the planned K.
    fn written(&self, field: &str, unit: Unit) -> usize {
        match unit {
            Unit::Hour => self.keep(field),
            Unit::Day if self.name == "series5" && field == "asn" => SERIES_ASN_TOP_K,
            Unit::Day
                if self.name == "series5" && matches!(field, "city" | summary::METRO_CITY) =>
            {
                SERIES_CITY_TOP_K
            }
            Unit::Day if self.name == "urls" && (field == "url" || field == "asn") => DAY_URL_K,
            Unit::Day if self.name == "filtered_origin" && field == "status:url" => DAY_URL_K,
            Unit::Day
                if self.name == "filtered_perf"
                    && (field == "status:url" || field == "status:asn") =>
            {
                DAY_URL_K
            }
            Unit::Day if self.name == "proxy" => summary::SAMPLE_K,
            Unit::Day if self.name == "assets" && field == "asset_status" => {
                summary::ASSET_STATUS_DAY_K
            }
            Unit::Day if self.name == "ins_lat" => self.keep(field),
            Unit::Day => self.keep(field).min(DAY_TOP_K),
        }
    }
}

pub(super) fn merge_cell(into: &mut Cell, from: Cell, op: Op) {
    match (into, from, op) {
        (_, Cell::Null, _) => {}
        (into @ Cell::Null, from, _) => *into = from,
        (Cell::I(a), Cell::I(b), Sum) => *a = a.saturating_add(b),
        (Cell::F(a), Cell::F(b), Sum) => *a += b,
        (Cell::I(a), Cell::I(b), Min) => *a = (*a).min(b),
        (Cell::F(a), Cell::F(b), Min) => *a = a.min(b),
        (Cell::I(a), Cell::I(b), Max) => *a = (*a).max(b),
        (Cell::S(a), Cell::S(b), Min) if b < *a => *a = b,
        (Cell::S(a), Cell::S(b), Max) if b > *a => *a = b,
        (Cell::H(a), Cell::H(b), Merge) => a.merge(&b),
        (cell @ Cell::PackedHist(_), from, Merge) => {
            let Cell::PackedHist(bytes) = &*cell else {
                return;
            };
            if let Some(mut hist) = Hist::from_bytes_for_merge(bytes) {
                match &from {
                    Cell::PackedHist(other) => {
                        hist.merge_bytes(other);
                    }
                    Cell::H(other) => hist.merge(other),
                    _ => {}
                }
                *cell = Cell::H(Box::new(hist));
            }
        }
        (Cell::H(a), Cell::PackedHist(other), Merge) => {
            a.merge_bytes(&other);
        }
        (Cell::Sketch(a), Cell::Sketch(b), MergeHll) => a.merge(&b),
        _ => {}
    }
}

pub(super) fn int(cell: &Cell) -> i64 {
    match cell {
        Cell::I(i) => *i,
        _ => 0,
    }
}

pub(super) fn num(cell: &Cell) -> f64 {
    match cell {
        Cell::F(f) => *f,
        Cell::I(i) => *i as f64,
        _ => 0.0,
    }
}

#[derive(Clone, Copy, PartialEq)]
struct OrdF64(f64);

impl OrdF64 {
    #[inline]
    fn new(v: f64) -> Self {
        Self(if v == 0.0 { 0.0 } else { v })
    }
}

impl Eq for OrdF64 {}

impl PartialOrd for OrdF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[inline]
fn cmp_f64_desc(a: f64, b: f64) -> Ordering {
    OrdF64::new(b).cmp(&OrdF64::new(a))
}

#[derive(Clone, Copy)]
pub(super) enum TypedCol<'a> {
    None,
    Utf8(&'a StringArray),
    I64(&'a Int64Array),
    Ts(&'a TimestampMillisecondArray),
    F64(&'a Float64Array),
    Bool(&'a BooleanArray),
    Bin(&'a BinaryArray),
}

/// The `C` index of each summary column name.
fn col_index() -> &'static FastMap<&'static str, usize> {
    static INDEX: OnceLock<FastMap<&str, usize>> = OnceLock::new();
    INDEX.get_or_init(|| {
        let names = COLS.iter().map(|&(name, _)| name);
        names.enumerate().map(|(i, name)| (name, i)).collect()
    })
}

#[derive(Default)]
struct MergeScratch {
    hist: Vec<crate::ingest::hist::Bucket>,
    hll: Vec<u32>,
}

/// A source's columns, pre-downcast once per `RecordBatch` by `C` index.
pub(super) struct Cols<'a>(pub(super) [TypedCol<'a>; COLS.len()]);

impl<'a> Cols<'a> {
    pub(super) fn new(batch: &'a RecordBatch) -> Self {
        let mut cols = [TypedCol::None; COLS.len()];
        for (field, arr) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            let Some(&idx) = col_index().get(field.name().as_str()) else {
                continue;
            };
            let any = arr.as_any();
            cols[idx] = if let Some(a) = any.downcast_ref::<StringArray>() {
                TypedCol::Utf8(a)
            } else if let Some(a) = any.downcast_ref::<Int64Array>() {
                TypedCol::I64(a)
            } else if let Some(a) = any.downcast_ref::<TimestampMillisecondArray>() {
                TypedCol::Ts(a)
            } else if let Some(a) = any.downcast_ref::<Float64Array>() {
                TypedCol::F64(a)
            } else if let Some(a) = any.downcast_ref::<BooleanArray>() {
                TypedCol::Bool(a)
            } else if let Some(a) = any.downcast_ref::<BinaryArray>() {
                TypedCol::Bin(a)
            } else {
                TypedCol::None
            };
        }
        Self(cols)
    }

    #[inline]
    pub(super) fn s(&self, c: C, i: usize) -> Option<&'a str> {
        match self.0[c as usize] {
            TypedCol::Utf8(a) if a.is_valid(i) => Some(a.value(i)),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn i(&self, c: C, i: usize) -> Option<i64> {
        match self.0[c as usize] {
            TypedCol::I64(a) if a.is_valid(i) => Some(a.value(i)),
            TypedCol::Ts(a) if a.is_valid(i) => Some(a.value(i)),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn num(&self, c: C, i: usize) -> Option<f64> {
        match self.0[c as usize] {
            TypedCol::F64(a) if a.is_valid(i) => Some(a.value(i)),
            TypedCol::I64(a) if a.is_valid(i) => Some(a.value(i) as f64),
            _ => None,
        }
    }

    #[inline]
    fn b(&self, c: C, i: usize) -> bool {
        match self.0[c as usize] {
            TypedCol::Bool(a) if a.is_valid(i) => a.value(i),
            _ => false,
        }
    }

    #[inline]
    fn bin(&self, c: C, i: usize) -> Option<&'a [u8]> {
        match self.0[c as usize] {
            TypedCol::Bin(a) if a.is_valid(i) => Some(a.value(i)),
            _ => None,
        }
    }

    #[inline]
    fn cell(&self, c: C, op: Op, i: usize) -> Cell {
        match (COLS[c as usize].1, op) {
            (Ty::Utf8, _) => self.s(c, i).map_or(Cell::Null, |s| Cell::S(s.to_owned())),
            (Ty::I64 | Ty::Ts, _) => self.i(c, i).map_or(Cell::Null, Cell::I),
            (Ty::F64, _) => self.num(c, i).map_or(Cell::Null, Cell::F),
            (Ty::Bin, MergeHll) => self
                .bin(c, i)
                .and_then(Hll::from_bytes)
                .map_or(Cell::Null, |h| Cell::Sketch(Box::new(h))),
            (Ty::Bin, _) => match self.bin(c, i) {
                Some(blob) if Hist::can_forward(blob) => Cell::PackedHist(blob.into()),
                _ => self.hist(c, i).map_or(Cell::Null, |h| Cell::H(Box::new(h))),
            },
            (Ty::Bool, _) => Cell::Null,
        }
    }

    /// A histogram cell; an empty or unreadable one is null.
    fn hist(&self, c: C, i: usize) -> Option<Hist> {
        self.bin(c, i)
            .and_then(Hist::from_bytes)
            .filter(|h| !h.is_empty())
    }

    fn cells(&self, cols: &[(C, Op)], i: usize) -> Vec<Cell> {
        cols.iter().map(|(c, op)| self.cell(*c, *op, i)).collect()
    }

    fn merge_into(
        &self,
        into: &mut [Cell],
        cols: &[(C, Op)],
        i: usize,
        scratch: &mut MergeScratch,
    ) {
        for (cell, (c, op)) in into.iter_mut().zip(cols) {
            match COLS[*c as usize].1 {
                Ty::I64 | Ty::Ts => {
                    if let Some(b) = self.i(*c, i) {
                        merge_cell(cell, Cell::I(b), *op);
                    }
                }
                Ty::F64 => {
                    if let Some(b) = self.num(*c, i) {
                        merge_cell(cell, Cell::F(b), *op);
                    }
                }
                Ty::Utf8 => {
                    if let Some(b) = self.s(*c, i) {
                        match (cell, *op) {
                            (cell @ Cell::Null, _) => *cell = Cell::S(b.to_owned()),
                            (Cell::S(a), Min) if b < a.as_str() => {
                                a.clear();
                                a.push_str(b);
                            }
                            (Cell::S(a), Max) if b > a.as_str() => {
                                a.clear();
                                a.push_str(b);
                            }
                            _ => {}
                        }
                    }
                }
                Ty::Bin => match (&mut *cell, *op) {
                    (Cell::PackedHist(bytes), Merge) => {
                        let Some(blob) = self.bin(*c, i) else {
                            continue;
                        };
                        if let Some(mut hist) = Hist::from_bytes_for_merge(bytes) {
                            hist.merge_bytes_with(blob, &mut scratch.hist);
                            *cell = Cell::H(Box::new(hist));
                        }
                    }
                    (Cell::H(a), _) => {
                        if let Some(blob) = self.bin(*c, i) {
                            a.merge_bytes_with(blob, &mut scratch.hist);
                        }
                    }
                    (Cell::Sketch(a), MergeHll) => {
                        if let Some(blob) = self.bin(*c, i) {
                            a.merge_bytes_with(blob, &mut scratch.hll);
                        }
                    }
                    (cell, MergeHll) => {
                        if let Some(h) = self.bin(*c, i).and_then(Hll::from_bytes) {
                            *cell = Cell::Sketch(Box::new(h));
                        }
                    }
                    (cell, _) => match self.bin(*c, i) {
                        Some(blob) if Hist::can_forward(blob) => {
                            *cell = Cell::PackedHist(blob.into());
                        }
                        _ => {
                            if let Some(h) = self.hist(*c, i) {
                                *cell = Cell::H(Box::new(h));
                            }
                        }
                    },
                },
                Ty::Bool => {}
            }
        }
    }
}

#[derive(Default)]
pub(super) struct FieldVal {
    pub(super) count: f64,
    pub(super) ip_rows: f64,
    pub(super) sketch: Option<Box<Hll>>,
    pub(super) capped: bool,
}

#[derive(Default)]
pub(super) struct FieldAcc {
    pub(super) total: f64,
    pub(super) truncated: bool,
    pub(super) values: FastMap<String, FieldVal>,
    /// Folded sources (weighted like `Acc::sources`) that summarized this field.
    pub(super) sources: u64,
    pub(super) pruned: bool,
    pub(super) sketches_pruned: bool,
}

pub(super) type SessionKey = (String, Option<String>);

/// Per-value rows for a [`GroupAcc`]: untimed groups store one row directly per value.
pub(super) enum GroupRows {
    Untimed(FastMap<String, Vec<Cell>>),
    Timed(FastMap<String, BTreeMap<i64, Vec<Cell>>>),
}

impl Default for GroupRows {
    fn default() -> Self {
        Self::Untimed(FastMap::default())
    }
}

impl GroupRows {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Untimed(map) => map.len(),
            Self::Timed(map) => map.len(),
        }
    }

    #[cfg(test)]
    pub(super) fn untimed(&self) -> &FastMap<String, Vec<Cell>> {
        match self {
            Self::Untimed(map) => map,
            Self::Timed(_) => panic!("expected untimed group rows"),
        }
    }

    #[cfg(test)]
    pub(super) fn untimed_mut(&mut self) -> &mut FastMap<String, Vec<Cell>> {
        match self {
            Self::Untimed(map) => map,
            Self::Timed(_) => panic!("expected untimed group rows"),
        }
    }

    #[cfg(test)]
    pub(super) fn timed(&self) -> &FastMap<String, BTreeMap<i64, Vec<Cell>>> {
        match self {
            Self::Timed(map) => map,
            Self::Untimed(_) => panic!("expected timed group rows"),
        }
    }

    #[cfg(test)]
    pub(super) fn timed_mut(&mut self) -> &mut FastMap<String, BTreeMap<i64, Vec<Cell>>> {
        match self {
            Self::Timed(map) => map,
            Self::Untimed(_) => panic!("expected timed group rows"),
        }
    }
}

/// One field of a [`Group`]: per value, summed cells (per bucket when timed).
#[derive(Default)]
pub(super) struct GroupAcc {
    /// Requests of every value, including cut ones.
    pub(super) total: f64,
    pub(super) truncated: bool,
    pub(super) values: GroupRows,
    /// Folded sources (weighted like `Acc::sources`) with this field's `dim_totals` row.
    pub(super) sources: u64,
    pub(super) pruned: bool,
}

impl GroupAcc {
    pub(super) fn new(timed: bool) -> Self {
        Self {
            values: if timed {
                GroupRows::Timed(FastMap::default())
            } else {
                GroupRows::Untimed(FastMap::default())
            },
            ..Default::default()
        }
    }

    pub(super) fn requests_cells(c: &[Cell]) -> f64 {
        num(&c[0])
    }

    pub(super) fn requests(rows: &BTreeMap<i64, Vec<Cell>>) -> f64 {
        rows.values().map(|c| Self::requests_cells(c)).sum()
    }

    fn ip_win_score(c: &[Cell]) -> (OrdF64, OrdF64) {
        let suspicious = num(c.first().unwrap_or(&Cell::Null));
        let total = num(c.get(4).unwrap_or(&Cell::Null));
        (OrdF64::new(suspicious), OrdF64::new(total))
    }

    fn ip_rsa_score(c: &[Cell]) -> OrdF64 {
        let v = match c.get(5) {
            Some(Cell::F(v)) if v.is_finite() => *v,
            Some(Cell::I(v)) => *v as f64,
            _ => 0.0,
        };
        OrdF64::new(v)
    }

    /// `(requests, elapsed_max_us, elapsed_avg_us, ttfb_max_us)` for a `urls/url` entry (`URL_COLS`).
    pub(super) fn url_metrics(c: &[Cell]) -> (f64, i64, i64, i64) {
        let cell_max = |cell: Option<&Cell>| match cell {
            Some(Cell::H(h)) if !h.is_empty() => Some(h.max),
            Some(Cell::PackedHist(bytes)) => Hist::packed_max(bytes),
            _ => None,
        };
        let reqs = num(c.first().unwrap_or(&Cell::Null));
        let elapsed_sum = match c.get(2) {
            Some(Cell::F(s)) => *s,
            _ => 0.0,
        };
        let elapsed_cnt = c.get(3).map_or(0.0, num);
        let ttfb_max = cell_max(c.get(4)).unwrap_or(0);
        let elapsed_max = cell_max(c.get(5)).unwrap_or(0);
        let elapsed_avg = if elapsed_cnt > 0.0 {
            (elapsed_sum / elapsed_cnt) as i64
        } else {
            0
        };
        (reqs, elapsed_max, elapsed_avg, ttfb_max)
    }

    /// `(requests, elapsed_max_us, elapsed_avg_us, 0)` for a `filtered_perf` `status:url`/`status:asn` entry.
    fn elapsed_metrics(c: &[Cell]) -> (f64, i64, i64, i64) {
        let reqs = num(c.first().unwrap_or(&Cell::Null));
        let elapsed_sum = match c.get(FILTERED_PERF_ELAPSED_SUM_IDX) {
            Some(Cell::F(s)) => *s,
            _ => 0.0,
        };
        let elapsed_cnt = c.get(FILTERED_PERF_ELAPSED_COUNT_IDX).map_or(0.0, num);
        let elapsed_max = match c.get(FILTERED_PERF_ELAPSED_HIST_IDX) {
            Some(Cell::H(h)) if !h.is_empty() => h.max,
            Some(Cell::PackedHist(bytes)) => Hist::packed_max(bytes).unwrap_or(0),
            _ => 0,
        };
        let elapsed_avg = if elapsed_cnt > 0.0 {
            (elapsed_sum / elapsed_cnt) as i64
        } else {
            0
        };
        (reqs, elapsed_max, elapsed_avg, 0)
    }

    fn url_selection_flags(
        entries: &[(&String, &[Cell])],
        cut: usize,
        min_requests: f64,
        mode: UrlSelectionMode,
    ) -> Vec<bool> {
        let n = entries.len();
        if n <= cut {
            return vec![true; n];
        }
        let metrics: Vec<(f64, i64, i64, i64)> = entries
            .iter()
            .map(|(_, cells)| match mode {
                UrlSelectionMode::TtfbOnly => {
                    let ttfb_max = match cells.get(FILTERED_ORIGIN_TTFB_IDX) {
                        Some(Cell::H(h)) if !h.is_empty() => h.max,
                        Some(Cell::PackedHist(bytes)) => Hist::packed_max(bytes).unwrap_or(0),
                        _ => 0,
                    };
                    (num(cells.first().unwrap_or(&Cell::Null)), 0, 0, ttfb_max)
                }
                UrlSelectionMode::ElapsedOnly => Self::elapsed_metrics(cells),
                UrlSelectionMode::Full => Self::url_metrics(cells),
            })
            .collect();
        let mut selected = vec![false; n];
        let mut order: Vec<usize> = (0..n).collect();
        let reserve = summary::SLOW_URL_RESERVE.min(cut);
        let eligible_reserve = reserve / 2;
        let unconditional_reserve = reserve - eligible_reserve;
        let cmp_kinds = match mode {
            UrlSelectionMode::Full => 0..3,
            UrlSelectionMode::TtfbOnly => 2..3,
            UrlSelectionMode::ElapsedOnly => 0..2,
        };
        for cmp_kind in cmp_kinds {
            for (eligible_only, limit) in [(true, eligible_reserve), (false, unconditional_reserve)]
            {
                let cmp = |&i: &usize, &j: &usize| -> Ordering {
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
                        .then_with(|| cmp_f64_desc(a.0, b.0))
                        .then_with(|| entries[i].0.cmp(entries[j].0))
                };
                if limit > 0 && limit < order.len() {
                    order.select_nth_unstable_by(limit - 1, cmp);
                }
                for &idx in order.iter().take(limit) {
                    selected[idx] = true;
                }
            }
        }
        let quota = cut.saturating_sub(selected.iter().filter(|&&s| s).count());
        if quota > 0 {
            let mut rest: Vec<usize> = (0..n).filter(|&i| !selected[i]).collect();
            let cmp = |&i: &usize, &j: &usize| {
                let a = metrics[i];
                let b = metrics[j];
                cmp_f64_desc(a.0, b.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| b.3.cmp(&a.3))
                    .then_with(|| entries[i].0.cmp(entries[j].0))
            };
            if quota < rest.len() {
                rest.select_nth_unstable_by(quota - 1, cmp);
            }
            for &idx in rest.iter().take(quota) {
                selected[idx] = true;
            }
        }
        selected
    }

    fn retain_urls_with(&mut self, keep: usize, min_requests: f64, mode: UrlSelectionMode) -> bool {
        let GroupRows::Untimed(map) = &mut self.values else {
            unreachable!("urls group is untimed");
        };
        if map.len() <= keep {
            return false;
        }
        if keep == 0 {
            map.clear();
            return true;
        }
        let drained: Vec<(String, Vec<Cell>)> = map.drain().collect();
        let entries: Vec<(&String, &[Cell])> =
            drained.iter().map(|(k, c)| (k, c.as_slice())).collect();
        let selected = Self::url_selection_flags(&entries, keep, min_requests, mode);
        drop(entries);
        for (entry, keep_flag) in drained.into_iter().zip(selected) {
            if keep_flag {
                map.insert(entry.0, entry.1);
            }
        }
        true
    }

    pub(super) fn ranked_urls_with(
        &self,
        cut: usize,
        min_requests: f64,
        mode: UrlSelectionMode,
    ) -> Vec<(&String, &[Cell])> {
        let GroupRows::Untimed(map) = &self.values else {
            unreachable!("urls group is untimed");
        };
        let entries: Vec<(&String, &[Cell])> = map.iter().map(|(k, c)| (k, c.as_slice())).collect();
        let selected = Self::url_selection_flags(&entries, cut, min_requests, mode);
        let mut kept: Vec<_> = entries
            .into_iter()
            .zip(selected)
            .filter(|&(_, keep_flag)| keep_flag)
            .map(|(entry, _)| (Self::requests_cells(entry.1), entry.0, entry.1))
            .collect();
        kept.sort_unstable_by(|a, b| cmp_f64_desc(a.0, b.0).then_with(|| a.1.cmp(b.1)));
        kept.into_iter().map(|(_, v, cells)| (v, cells)).collect()
    }

    pub(super) fn ranked_urls(&self, cut: usize, min_requests: f64) -> Vec<(&String, &[Cell])> {
        self.ranked_urls_with(cut, min_requests, UrlSelectionMode::Full)
    }

    /// Untimed values by `score desc, value asc`.
    fn ranked_untimed_by<R: Ord>(
        map: &FastMap<String, Vec<Cell>>,
        score: impl Fn(&[Cell]) -> R,
    ) -> Vec<(&String, &[Cell])> {
        let mut ranked: Vec<_> = map
            .iter()
            .map(|(v, cells)| (score(cells), v, cells.as_slice()))
            .collect();
        ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
        ranked.into_iter().map(|(_, v, cells)| (v, cells)).collect()
    }

    fn json_pair_first(key: &str) -> std::borrow::Cow<'_, str> {
        if let Some(rest) = key.strip_prefix("[\"") {
            let bytes = rest.as_bytes();
            if let Some(end) = bytes.iter().position(|&b| b == b'"' || b == b'\\') {
                if bytes[end] == b'"' {
                    return std::borrow::Cow::Borrowed(&rest[..end]);
                }
            }
        }
        serde_json::from_str::<(String, String)>(key)
            .map(|(a, _)| std::borrow::Cow::Owned(a))
            .unwrap_or(std::borrow::Cow::Borrowed(key))
    }

    fn retain_header_ip_per_status(
        map: &mut FastMap<String, Vec<Cell>>,
        per_status: usize,
    ) -> bool {
        if map.len() <= per_status {
            return false;
        }
        let mut counts: FastMap<std::borrow::Cow<'_, str>, usize> = FastMap::default();
        let mut needs_prune = false;
        for k in map.keys() {
            let count = counts.entry(Self::json_pair_first(k)).or_insert(0);
            *count += 1;
            if *count > per_status {
                needs_prune = true;
            }
        }
        if !needs_prune {
            return false;
        }
        drop(counts);
        let drained: Vec<(String, Vec<Cell>)> = map.drain().collect();
        let mut keep = vec![true; drained.len()];
        {
            let mut by_status: FastMap<std::borrow::Cow<'_, str>, Vec<(i64, usize)>> =
                FastMap::default();
            for (idx, (k, cells)) in drained.iter().enumerate() {
                let max_h = int(cells.get(FILTERED_SEC_VALUE_MAX_IDX).unwrap_or(&Cell::Null));
                by_status
                    .entry(Self::json_pair_first(k))
                    .or_default()
                    .push((max_h, idx));
            }
            for mut list in by_status.into_values() {
                if list.len() <= per_status {
                    continue;
                }
                list.sort_unstable_by(|a, b| {
                    b.0.cmp(&a.0)
                        .then_with(|| drained[a.1].0.cmp(&drained[b.1].0))
                });
                for (_, idx) in list.into_iter().skip(per_status) {
                    keep[idx] = false;
                }
            }
        }
        for (entry, keep_flag) in drained.into_iter().zip(keep) {
            if keep_flag {
                map.insert(entry.0, entry.1);
            }
        }
        true
    }

    fn ranked_header_ip_per_status(
        map: &FastMap<String, Vec<Cell>>,
        per_status: usize,
    ) -> (Vec<(&String, &[Cell])>, bool) {
        type HeaderIpBucket<'a> = Vec<(i64, &'a String, &'a [Cell])>;
        let mut by_status: FastMap<std::borrow::Cow<'_, str>, HeaderIpBucket<'_>> =
            FastMap::default();
        for (k, cells) in map {
            let max_h = int(cells.get(FILTERED_SEC_VALUE_MAX_IDX).unwrap_or(&Cell::Null));
            by_status
                .entry(Self::json_pair_first(k))
                .or_default()
                .push((max_h, k, cells.as_slice()));
        }
        let mut truncated = false;
        let mut kept: Vec<(i64, &String, &[Cell])> = Vec::new();
        for mut list in by_status.into_values() {
            if list.len() > per_status {
                truncated = true;
            }
            list.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
            list.truncate(per_status);
            kept.extend(list);
        }
        kept.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
        (
            kept.into_iter().map(|(_, v, cells)| (v, cells)).collect(),
            truncated,
        )
    }

    /// Timed values by `(requests desc, value asc)`.
    fn ranked_timed(
        map: &FastMap<String, BTreeMap<i64, Vec<Cell>>>,
    ) -> Vec<(&String, &BTreeMap<i64, Vec<Cell>>)> {
        let mut ranked: Vec<_> = map
            .iter()
            .map(|(v, rows)| (Self::requests(rows), v, rows))
            .collect();
        ranked.sort_unstable_by(|a, b| cmp_f64_desc(a.0, b.0).then_with(|| a.1.cmp(b.1)));
        ranked.into_iter().map(|(_, v, rows)| (v, rows)).collect()
    }
}

/// `(sample_key, timestamp ms, cells)`.
pub(super) type SampleRow = (i64, i64, Vec<Cell>);

/// A `slice_totals` field of one slice and its `slice_fields` counts.
#[derive(Default)]
pub(super) struct SliceField {
    pub(super) total: f64,
    pub(super) truncated: bool,
    pub(super) values: FastMap<String, f64>,
    pub(super) pruned: bool,
}

/// The dashboard rollups of the rows with one pivot value (see [`summary::PIVOT_FIELDS`]).
#[derive(Default)]
pub(super) struct SliceAcc {
    pub(super) requests: f64,
    pub(super) ips: Hll,
    pub(super) minutes: BTreeMap<i64, Vec<Cell>>,
    pub(super) fields: BTreeMap<String, SliceField>,
}

/// One pivot field's slices.
#[derive(Default)]
pub(super) struct PivotAcc {
    /// Rows with a non-null value, cut values included.
    pub(super) total: f64,
    pub(super) truncated: bool,
    pub(super) values: FastMap<String, SliceAcc>,
    /// Folded sources (weighted like `Acc::sources`) with this pivot's `pivot_totals` row.
    pub(super) sources: u64,
    pub(super) pruned: bool,
}

/// Slice groups, written together in one row group that the unfiltered dashboard skips.
const SLICE_GROUPS: &[&str] = &[
    "pivot_totals",
    "slice_overview",
    "slice_ts",
    "slice_totals",
    "slice_fields",
];

pub(in crate::ingest) const SHIELD_ROUTE_PROOF: &str = "!complete_v2";
/// The `shield_routes` field that counts a build's settled pairs until its join completes.
pub(super) const PENDING_ROUTES: &str = "!pending";

/// The merge state of a bundle under construction.
pub(super) struct Acc {
    pub(super) shield_join: Option<ShieldJoin>,
    /// Per hour bucket (ms): sums, IP sketch, `sample_capped` of any source.
    pub(super) overview: BTreeMap<i64, (Vec<Cell>, Hll, bool)>,
    pub(super) minutes: BTreeMap<i64, Vec<Cell>>,
    pub(super) fields: BTreeMap<String, FieldAcc>,
    /// Sources with explicit uncut IP coverage. Pruning resets the count so later folds cannot
    /// certify sketches that have already lost contributions.
    pub(super) field_ip_sources: BTreeMap<String, u64>,
    pub(super) sessions: FastMap<SessionKey, Vec<Cell>>,
    /// Per [`GROUPS`] entry, per field.
    pub(super) groups: [BTreeMap<String, GroupAcc>; GROUPS.len()],
    /// The lowest [`summary::SAMPLE_K`] sample rows, by `(key, timestamp)`.
    pub(super) sample: Vec<SampleRow>,
    /// Per [`summary::PIVOT_FIELDS`] entry.
    pub(super) pivots: BTreeMap<String, PivotAcc>,
    /// A source of another summary version was folded in: the bundle is written as `mixed`,
    /// which readers skip.
    pub(super) foreign: bool,
    pub(super) min_sample_prob: f64,
    pub(super) weights_exact: bool,
    /// Bucket width (ms) of timed group rows: five minutes in an hour bundle, an hour in a day
    /// bundle.
    pub(super) step: i64,
    /// Window summaries folded in, counting a resumed partial as the sources it covers.
    pub(super) sources: u64,
    /// Sources that prove they contain no requests, and therefore require no field coverage.
    pub(super) empty_sources: u64,
    pub(super) sessions_pruned: bool,
    pub(super) sample_pruned: bool,
    defer_hist_repack: bool,
    hist_memory_pressure: bool,
}

impl Default for Acc {
    fn default() -> Self {
        Self::new(Unit::Hour)
    }
}

/// Keeps the `k` entries of `map` with the highest `count`, ties to the lowest key, in place:
/// it finds the k-th entry and retains everything ordered at or before it, so nothing is
/// moved or rehashed. True if any were cut.
fn retain_top_by<K: Ord + Clone + std::hash::Hash, V, S: std::hash::BuildHasher, R: Ord>(
    map: &mut HashMap<K, V, S>,
    k: usize,
    score: impl Fn(&V) -> R,
) -> bool {
    if map.len() <= k {
        return false;
    }
    if k == 0 {
        map.clear();
        return true;
    }
    let mut ranked: Vec<(R, &K)> = map.iter().map(|(key, v)| (score(v), key)).collect();
    let (_, &mut (_, threshold_key), _) =
        ranked.select_nth_unstable_by(k - 1, |a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    let key = threshold_key.clone();
    let keep = score(map.get(&key).expect("threshold key present"));
    drop(ranked);
    map.retain(|k, v| {
        let c = score(v);
        c > keep || (c == keep && *k <= key)
    });
    true
}

fn retain_top<K: Ord + Clone + std::hash::Hash, V, S: std::hash::BuildHasher>(
    map: &mut HashMap<K, V, S>,
    k: usize,
    count: impl Fn(&V) -> f64,
) -> bool {
    retain_top_by(map, k, |v| OrdF64::new(count(v)))
}

fn col_bit(c: C) -> u128 {
    1u128 << (c as usize)
}

fn ops_mask(cols: &[(C, Op)]) -> u128 {
    cols.iter().fold(0u128, |m, &(c, _)| m | col_bit(c))
}

fn group_col_mask(name: &str) -> Option<(u128, bool)> {
    let base = col_bit(C::Bundle);
    let mask = match name {
        "overview" => {
            return Some((
                base | col_bit(C::Bucket)
                    | col_bit(C::Requests)
                    | col_bit(C::IpSketch)
                    | col_bit(C::IpCountObserved)
                    | col_bit(C::SampleCapped)
                    | ops_mask(OV_COLS),
                true,
            ));
        }
        "time_series" => base | col_bit(C::Bucket) | ops_mask(TS_COLS),
        "field_totals" | "field_ip_totals" => {
            base | col_bit(C::FieldName) | col_bit(C::Count) | col_bit(C::Truncated)
        }
        "all_fields" => base | col_bit(C::FieldName) | col_bit(C::Value) | col_bit(C::Count),
        "all_fields_ip" => {
            base | col_bit(C::FieldName)
                | col_bit(C::Value)
                | col_bit(C::Count)
                | col_bit(C::IpSketch)
                | col_bit(C::IpCountObserved)
                | col_bit(C::SampleCapped)
        }
        "pivot_totals" => base | col_bit(C::Pivot) | col_bit(C::Count) | col_bit(C::Truncated),
        "slice_overview" => {
            base | col_bit(C::Pivot)
                | col_bit(C::PivotValue)
                | col_bit(C::Requests)
                | col_bit(C::IpSketch)
        }
        "slice_ts" => {
            base | col_bit(C::Bucket)
                | col_bit(C::Pivot)
                | col_bit(C::PivotValue)
                | ops_mask(TS_COLS)
        }
        "slice_totals" => {
            base | col_bit(C::Pivot)
                | col_bit(C::PivotValue)
                | col_bit(C::FieldName)
                | col_bit(C::Count)
                | col_bit(C::Truncated)
        }
        "slice_fields" => {
            base | col_bit(C::Pivot)
                | col_bit(C::PivotValue)
                | col_bit(C::FieldName)
                | col_bit(C::Value)
                | col_bit(C::Count)
        }
        "sessions" => base | col_bit(C::Ip) | col_bit(C::Ja4) | ops_mask(SESSION_COLS),
        "sample" => base | col_bit(C::SampleKey) | col_bit(C::Bucket) | ops_mask(SAMPLE_COLS),
        "dim_totals" => {
            base | col_bit(C::FieldName)
                | col_bit(C::Value)
                | col_bit(C::Requests)
                | col_bit(C::Truncated)
        }
        other => {
            let idx = group_index(other)?;
            base | col_bit(C::Bucket)
                | col_bit(C::FieldName)
                | col_bit(C::Value)
                | col_bit(C::Requests)
                | col_bit(C::Truncated)
                | ops_mask(GROUPS[idx].cols)
        }
    };
    Some((mask, false))
}

fn layout_rg_mask(groups: &[String]) -> Option<(u128, bool)> {
    if groups.is_empty() {
        return None;
    }
    let mut mask = 0u128;
    let mut shield_join = false;
    for name in groups {
        let (gm, sj) = group_col_mask(name)?;
        mask |= gm;
        shield_join |= sj;
    }
    Some((mask, shield_join))
}

fn parse_layout_rgs_from_kv(kv: &[KeyValue]) -> Option<Vec<Vec<String>>> {
    let raw = kv
        .iter()
        .find(|kv| kv.key == "flp_summary_layout")?
        .value
        .as_deref()?;
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    if val["v"].as_u64() != Some(1) {
        return None;
    }
    let arr = val["rg"].as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        let names = entry
            .as_array()?
            .iter()
            .map(|v| v.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()?;
        out.push(names);
    }
    Some(out)
}

fn parse_ins_source_from_kv(kv: &[KeyValue]) -> Option<Vec<String>> {
    let raw = kv
        .iter()
        .find(|kv| kv.key == INS_SOURCE_META_KEY)?
        .value
        .as_deref()?;
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    if val["v"].as_u64() != Some(1) {
        return None;
    }
    val["f"]
        .as_array()?
        .iter()
        .map(|v| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned))
        .collect()
}

fn parse_layout_rgs(metadata: &ArrowReaderMetadata) -> Option<Vec<Vec<String>>> {
    parse_layout_rgs_from_kv(metadata.metadata().file_metadata().key_value_metadata()?)
}

const SUMMARY_INDEX_COL_THRESHOLDS: &[u64] = &[4 * 1024, 8 * 1024, 16 * 1024, 32 * 1024, 64 * 1024];

type SummaryIndexColSpans = (Vec<String>, Vec<Vec<(usize, u64, u64)>>);

fn build_summary_index_col_spans(
    pq_meta: &parquet::file::metadata::ParquetMetaData,
    rg_bytes: &[(u64, u64)],
    min_col_bytes: u64,
) -> Option<SummaryIndexColSpans> {
    let mut cols: Vec<String> = Vec::new();
    let mut col_ids: HashMap<&str, usize> = HashMap::new();
    let mut rg_cols: Vec<Vec<(usize, u64, u64)>> = Vec::with_capacity(pq_meta.num_row_groups());
    for (rg_meta, &(rg_start, rg_end)) in pq_meta.row_groups().iter().zip(rg_bytes) {
        let mut raw: Vec<(&str, u64, u64)> = Vec::new();
        for col_idx in 0..rg_meta.num_columns() {
            let col_meta = rg_meta.column(col_idx);
            let path = col_meta.column_descr().path().parts();
            if path.len() != 1 {
                continue;
            }
            let (start, length) = col_meta.byte_range();
            if length < min_col_bytes {
                continue;
            }
            let end = start.checked_add(length)?;
            if start < rg_start || end > rg_end {
                return None;
            }
            raw.push((path[0].as_str(), start, end));
        }
        raw.sort_unstable_by_key(|&(_, start, end)| (start, end));
        let mut entries = Vec::with_capacity(raw.len());
        let mut prev_end = rg_start;
        for (name, start, end) in raw {
            if start < prev_end {
                return None;
            }
            let id = *col_ids.entry(name).or_insert_with(|| {
                let next = cols.len();
                cols.push(name.to_owned());
                next
            });
            entries.push((id, start, end));
            prev_end = end;
        }
        rg_cols.push(entries);
    }
    (!cols.is_empty()).then_some((cols, rg_cols))
}

fn attach_col_spans_within_budget(
    index: &mut crate::ingest::catalog::bundles::SummaryIndex,
    pq_meta: &parquet::file::metadata::ParquetMetaData,
) -> bool {
    use crate::ingest::catalog::bundles::SUMMARY_INDEX_MAX_BYTES;
    for &threshold in SUMMARY_INDEX_COL_THRESHOLDS {
        let Some((cols, rg_cols)) =
            build_summary_index_col_spans(pq_meta, &index.rg_bytes, threshold)
        else {
            index.cols = None;
            index.rg_cols = None;
            return serde_json::to_vec(index).is_ok_and(|b| b.len() <= SUMMARY_INDEX_MAX_BYTES);
        };
        index.cols = Some(cols);
        index.rg_cols = Some(rg_cols);
        if serde_json::to_vec(index).is_ok_and(|b| b.len() <= SUMMARY_INDEX_MAX_BYTES) {
            return true;
        }
    }
    index.cols = None;
    index.rg_cols = None;
    serde_json::to_vec(index).is_ok_and(|b| b.len() <= SUMMARY_INDEX_MAX_BYTES)
}

/// Extracts a compact [`SummaryIndex`](crate::ingest::catalog::bundles::SummaryIndex) from a
/// finished request summary bundle. Returns `None` when `flp_summary_layout` is absent (such as
/// CMCD/RUM bundles), byte ranges are invalid, or the serialized index exceeds
/// [`SUMMARY_INDEX_MAX_BYTES`](crate::ingest::catalog::bundles::SUMMARY_INDEX_MAX_BYTES).
pub(super) fn extract_summary_index(
    bytes: &[u8],
) -> Option<crate::ingest::catalog::bundles::SummaryIndex> {
    use crate::ingest::catalog::bundles::SummaryIndex;
    let size = bytes.len() as u64;
    let footer_len = crate::ingest::file_metadata::parquet_footer_len(bytes)?;
    let data_end = size - footer_len - 8;
    let footer_bytes = &bytes[data_end as usize..bytes.len() - 8];
    let pq_meta =
        parquet::file::metadata::ParquetMetaDataReader::decode_metadata(footer_bytes).ok()?;
    let kv = pq_meta.file_metadata().key_value_metadata()?;
    let rg = parse_layout_rgs_from_kv(kv)?;
    if rg.is_empty() || rg.len() != pq_meta.num_row_groups() {
        return None;
    }
    let mut rg_bytes = Vec::with_capacity(pq_meta.num_row_groups());
    for rg_meta in pq_meta.row_groups() {
        let mut min_start = u64::MAX;
        let mut max_end = 0u64;
        for col_idx in 0..rg_meta.num_columns() {
            let (start, length) = rg_meta.column(col_idx).byte_range();
            if length == 0 {
                continue;
            }
            let end = start.checked_add(length)?;
            if start < 4 || end > data_end {
                return None;
            }
            min_start = min_start.min(start);
            max_end = max_end.max(end);
        }
        if min_start >= max_end {
            return None;
        }
        rg_bytes.push((min_start, max_end));
    }
    let ins_source = parse_ins_source_from_kv(kv);
    let mut index = SummaryIndex {
        footer_len,
        rg,
        rg_bytes,
        ins_source,
        cols: None,
        rg_cols: None,
    };
    if !attach_col_spans_within_budget(&mut index, &pq_meta) && index.ins_source.is_some() {
        index.ins_source = None;
        attach_col_spans_within_budget(&mut index, &pq_meta);
    }
    index.is_valid_for(size).then_some(index)
}

const BIN_ASSET_GROUPS: &[&str] = &["bins", "assets"];
const NETWORK_GROUPS: &[&str] = &["transport", "quality", "sample"];
const SECURITY_GROUPS: &[&str] = &["header_ip", "bot_ua", "tls_fp", "proxy"];
const INSIGHTS_GROUPS: &[&str] = &["crawler_ua", "ins_url", "ins_ip", "ins_lat", "ins_asn"];
const INS_SOURCE_META_KEY: &str = "flp_ins_source";
// Stay far below FOOTER_PROBE_BYTES (256 KiB); readers fall back to the row group when omitted.
const MAX_INS_SOURCE_META_BYTES: usize = 16 * 1024;

/// Consumer-grouped row-group sections for the `GROUPS` + `sample` tail of a bundle:
/// groups read exclusively by one page share a row group to avoid extra 111-column footers,
/// while distinct consumers (`origin`, `urls`, `value`, `shield_routes`, `filtered_rollups`,
/// `filtered_value`, `filtered_net` + `filtered_net_series`,
/// `filtered_origin` + `filtered_origin_series`, `filtered_perf` + `filtered_perf_series`,
/// `filtered_sec`, `ins_source`, `asset_urls`, `series1`) stay isolated.
/// Ordered so `/performance` (`overview`/`FIELD_GROUPS`/`ins_source`/`urls`), `/origin`
/// (`FIELD_GROUPS`/`ins_source`/`urls`/`origin`/`series5`/`dims`), `/network`
/// (`series5`/`dims`/`shield_routes`/`NETWORK_GROUPS`), and `shielding-preflight`
/// (`series5`/`dims`/`shield_routes`) avoid bridging unrelated sections. `write()` splits at
/// index 2 (`value`, `BIN_ASSET_GROUPS`) before `overview`/`FIELD_GROUPS` and at `len - 2`
/// (`asset_urls`, `series1`) after `SLICE_GROUPS`/`sessions`.
const GROUP_SECTIONS: &[&[&str]] = &[
    &["value"],
    BIN_ASSET_GROUPS,
    &["ins_source"],
    &["urls"],
    &["origin"],
    &["series5"],
    &["dims"],
    &["shield_routes"],
    NETWORK_GROUPS,
    INSIGHTS_GROUPS,
    &["filtered_rollups"],
    &["filtered_value"],
    &["filtered_net", "filtered_net_series"],
    &["filtered_origin", "filtered_origin_series"],
    &["filtered_perf", "filtered_perf_series"],
    &["filtered_sec"],
    SECURITY_GROUPS,
    &["asset_urls"],
    &[MINUTE_GROUP],
];

#[derive(Clone, Copy)]
pub(super) enum UrlSelectionMode {
    Full,
    TtfbOnly,
    ElapsedOnly,
}

impl Acc {
    pub(super) fn new(unit: Unit) -> Self {
        Self {
            shield_join: matches!(unit, Unit::Hour).then(ShieldJoin::default),
            overview: BTreeMap::new(),
            minutes: BTreeMap::new(),
            fields: BTreeMap::new(),
            field_ip_sources: BTreeMap::new(),
            sessions: FastMap::default(),
            groups: Default::default(),
            sample: Vec::new(),
            pivots: BTreeMap::new(),
            foreign: false,
            min_sample_prob: 1.0,
            weights_exact: true,
            step: match unit {
                Unit::Hour => summary::SERIES_STEP_MS,
                Unit::Day => HOUR_S * 1000,
            },
            sources: 0,
            empty_sources: 0,
            sessions_pruned: false,
            sample_pruned: false,
            defer_hist_repack: false,
            hist_memory_pressure: false,
        }
    }

    /// Runs `f` on the hour's shield join, if it still has one, and the routes it has paired.
    fn with_join<T>(&mut self, f: impl FnOnce(&mut ShieldJoin, &mut GroupAcc) -> T) -> Option<T> {
        let mut join = self.shield_join.take()?;
        let group = group_index("shield_routes")?;
        let routes = self.group_acc(group, PENDING_ROUTES);
        routes.pruned = false;
        let result = f(&mut join, routes);
        self.shield_join = Some(join);
        Some(result)
    }

    pub(super) fn group_acc(&mut self, group: usize, field: &str) -> &mut GroupAcc {
        let timed = GROUPS[group].timed;
        let fields = &mut self.groups[group];
        if !fields.contains_key(field) {
            fields.insert(field.to_owned(), GroupAcc::new(timed));
        }
        fields.get_mut(field).expect("inserted")
    }

    /// Folds one source that stands for `weight` window summaries (a resumed partial covers
    /// several; a day bundle's hour bundle counts as one).
    pub(super) fn fold(&mut self, bytes: Vec<u8>, weight: u64) -> Result<(), String> {
        let pq_bytes = bytes::Bytes::from(bytes);
        let metadata = ArrowReaderMetadata::load(&pq_bytes, Default::default())
            .map_err(|_| "summary_unreadable".to_string())?;
        let mut source = SourceFoldState::new(&metadata);
        let mut scratch = MergeScratch::default();
        for rg_idx in 0..metadata.metadata().num_row_groups() {
            let Some(roots) = source.projected_roots(&metadata, rg_idx) else {
                continue;
            };
            self.fold_row_group_reader(
                pq_bytes.clone(),
                &metadata,
                rg_idx,
                roots.as_deref(),
                &mut source,
                &mut scratch,
            )?;
        }
        source.finish(self, weight);
        Ok(())
    }

    pub(super) fn fold_ranged(
        &mut self,
        size: u64,
        weight: u64,
        fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
        can_fetch: &dyn Fn(u32) -> bool,
        max_fresh_calls: u32,
    ) -> Result<super::range_read::Ranged<()>, String> {
        use super::range_read::{build_rg_plan, fold_planned_row_groups, read_footer, Ranged};
        let (metadata, data_end) = match read_footer(size, "summary_unreadable", fetch, can_fetch)?
        {
            Ranged::Ok(pair) => pair,
            Ranged::Deferred => return Ok(Ranged::Deferred),
            Ranged::Vanished { mutated } => return Ok(Ranged::Vanished { mutated }),
        };
        let mut source = SourceFoldState::new(&metadata);
        let mut plans = Vec::with_capacity(metadata.metadata().num_row_groups());
        for rg_idx in 0..metadata.metadata().num_row_groups() {
            let Some(roots) = source.projected_roots(&metadata, rg_idx) else {
                continue;
            };
            let rg_meta = metadata.metadata().row_group(rg_idx);
            if let Some(plan) = build_rg_plan(
                rg_idx,
                rg_meta,
                roots,
                data_end,
                crate::ingest::storage::CDN_READ_LIMIT as u64,
                "summary_unreadable",
                "summary_row_group_too_large",
            )? {
                plans.push(plan);
            }
        }
        let mut scratch = MergeScratch::default();
        match fold_planned_row_groups(
            size,
            plans,
            fetch,
            can_fetch,
            max_fresh_calls,
            |reader, plan| {
                self.fold_row_group_reader(
                    reader,
                    &metadata,
                    plan.rg_idx,
                    plan.root_indices.as_deref(),
                    &mut source,
                    &mut scratch,
                )
            },
        )? {
            Ranged::Ok(()) => {
                source.finish(self, weight);
                Ok(Ranged::Ok(()))
            }
            Ranged::Deferred => Ok(Ranged::Deferred),
            Ranged::Vanished { mutated } => Ok(Ranged::Vanished { mutated }),
        }
    }

    fn fold_row_group_reader<R: parquet::file::reader::ChunkReader + 'static>(
        &mut self,
        reader: R,
        metadata: &ArrowReaderMetadata,
        rg_idx: usize,
        roots: Option<&[usize]>,
        source: &mut SourceFoldState,
        scratch: &mut MergeScratch,
    ) -> Result<(), String> {
        let mut builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(reader, metadata.clone())
                .with_row_groups(vec![rg_idx])
                .with_batch_size(1024);
        if let Some(root_indices) = roots {
            builder = builder.with_projection(ProjectionMask::roots(
                metadata.parquet_schema(),
                root_indices.iter().copied(),
            ));
        }
        let reader = builder
            .build()
            .map_err(|_| "summary_unreadable".to_string())?;
        for batch in reader {
            let batch = batch.map_err(|_| "summary_unreadable".to_string())?;
            let cols = Cols::new(&batch);
            let mut next = 0;
            while next < batch.num_rows() {
                let i = next;
                next += 1;
                let Some(bundle) = cols.s(C::Bundle, i) else {
                    continue;
                };
                match bundle {
                    // Most rows are values of a field or slice, listed together.
                    "all_fields" => {
                        next = self.fold_field_values(&cols, i..batch.num_rows());
                        continue;
                    }
                    "slice_fields" => {
                        next = self.fold_slice_values(&cols, i..batch.num_rows());
                        continue;
                    }
                    "overview" => {
                        self.shield_join = self.shield_join.take().and_then(|mut join| {
                            let index = crate::ingest::arrow::col::<BinaryArray>(
                                &batch,
                                summary::SHIELD_JOIN,
                            );
                            let data = crate::ingest::arrow::cell(index, i)?;
                            if source.saw_overview
                                || cols.num(C::Requests, i)?
                                    != (data.len() / summary::SHIELD_LEG_BYTES) as f64
                            {
                                return None;
                            }
                            let g = group_index("shield_routes")?;
                            join.push(
                                cols.i(C::Bucket, i)?,
                                data,
                                self.group_acc(g, PENDING_ROUTES),
                            )?;
                            Some(join)
                        });
                        source.saw_overview = true;
                        source.empty_overview &= cols.num(C::Requests, i) == Some(0.0);
                    }
                    "field_totals" => {
                        let f = cols.s(C::FieldName, i).unwrap_or_default();
                        if !source.seen.contains(f) {
                            source.seen.insert(f.to_owned());
                        }
                    }
                    "field_ip_totals" => {
                        let f = cols.s(C::FieldName, i).unwrap_or_default();
                        let complete = matches!(
                            cols.0[C::Truncated as usize],
                            TypedCol::Bool(a) if a.is_valid(i) && !a.value(i)
                        );
                        source
                            .seen_field_ips
                            .entry(f.to_owned())
                            .and_modify(|held| *held &= complete)
                            .or_insert(complete);
                    }
                    "pivot_totals" => {
                        if let Some(p) = cols.s(C::Pivot, i) {
                            if !source.seen_pivots.contains(p) {
                                source.seen_pivots.insert(p.to_owned());
                            }
                        }
                    }
                    "dim_totals" => {
                        let g = cols.s(C::Value, i).unwrap_or_default();
                        let field = cols.s(C::FieldName, i).unwrap_or_default();
                        if g == "ins_source" && field == "!sampling:unsampled_v2" {
                            source.saw_unsampled_v2 = true;
                        }
                        if let Some(g) = group_index(g).filter(|&idx| self.holds(&GROUPS[idx])) {
                            source.seen_groups.insert((g, field.to_owned()));
                        }
                    }
                    _ => {}
                }
                self.fold_row_with(&cols, i, bundle, scratch);
            }
        }
        Ok(())
    }

    /// A gated field (see [`Group::gated`]) that some source lacks is left out.
    /// False for [`MINUTE_GROUP`] in a day bundle.
    pub(super) fn holds(&self, group: &Group) -> bool {
        group.name != MINUTE_GROUP || self.step == summary::SERIES_STEP_MS
    }

    pub(super) fn covered(&self, field: &str, acc: &FieldAcc) -> bool {
        // A captured field can predate its counter. Require an explicit total, including zero.
        acc.sources >= self.sources
            && (!summary::declared_rollup(field) || summary::fields().contains(&field))
    }

    fn slice_acc(&mut self, cols: &Cols<'_>, i: usize) -> Option<&mut SliceAcc> {
        let pivot = cols.s(C::Pivot, i)?;
        let value = cols.s(C::PivotValue, i)?;
        if !self.pivots.contains_key(pivot) {
            self.pivots.insert(pivot.to_owned(), PivotAcc::default());
        }
        let acc = self.pivots.get_mut(pivot).expect("inserted");
        acc.pruned = false;
        if !acc.values.contains_key(value) {
            acc.values.insert(value.to_owned(), SliceAcc::default());
        }
        acc.values.get_mut(value)
    }

    fn field_acc(&mut self, field: &str) -> &mut FieldAcc {
        if !self.fields.contains_key(field) {
            self.fields.insert(field.to_owned(), FieldAcc::default());
        }
        self.fields.get_mut(field).expect("inserted")
    }

    /// Folds the `all_fields` rows of one field at the start of `rows`; returns the row after.
    fn fold_field_values(&mut self, cols: &Cols<'_>, rows: Range<usize>) -> usize {
        let field = cols.s(C::FieldName, rows.start);
        let name = field.unwrap_or_default();
        let acc = if let Some(acc) = self.fields.get_mut(name) {
            acc
        } else {
            self.fields.insert(
                name.to_owned(),
                FieldAcc {
                    sketches_pruned: true,
                    ..FieldAcc::default()
                },
            );
            self.fields.get_mut(name).expect("inserted")
        };
        acc.pruned = false;
        for i in rows.clone() {
            if cols.s(C::Bundle, i) != Some("all_fields") || cols.s(C::FieldName, i) != field {
                return i;
            }
            let value = cols.s(C::Value, i).unwrap_or_default();
            let count = cols.num(C::Count, i).unwrap_or_default();
            if let Some(v) = acc.values.get_mut(value) {
                v.count += count;
            } else {
                acc.values.insert(
                    value.to_owned(),
                    FieldVal {
                        count,
                        ..FieldVal::default()
                    },
                );
            }
        }
        rows.end
    }

    /// Folds the `slice_fields` rows of one slice's field at the start of `rows`; returns the row
    /// after.
    fn fold_slice_values(&mut self, cols: &Cols<'_>, rows: Range<usize>) -> usize {
        let key = |i| [C::Bundle, C::Pivot, C::PivotValue, C::FieldName].map(|c| cols.s(c, i));
        let run = key(rows.start);
        let Some(slice) = self.slice_acc(cols, rows.start) else {
            return rows.start + 1;
        };
        let field = run[3].unwrap_or_default();
        if !slice.fields.contains_key(field) {
            slice.fields.insert(field.to_owned(), SliceField::default());
        }
        let acc = slice.fields.get_mut(field).expect("inserted");
        acc.pruned = false;
        for i in rows.clone() {
            if key(i) != run {
                return i;
            }
            let value = cols.s(C::Value, i).unwrap_or_default();
            let count = cols.num(C::Count, i).unwrap_or_default();
            match acc.values.get_mut(value) {
                Some(n) => *n += count,
                None => {
                    acc.values.insert(value.to_owned(), count);
                }
            }
        }
        rows.end
    }

    #[cfg(test)]
    pub(super) fn fold_row(&mut self, cols: &Cols<'_>, i: usize, bundle: &str) {
        let mut scratch = MergeScratch::default();
        self.fold_row_with(cols, i, bundle, &mut scratch);
    }

    fn fold_row_with(
        &mut self,
        cols: &Cols<'_>,
        i: usize,
        bundle: &str,
        scratch: &mut MergeScratch,
    ) {
        let f_str = cols.s(C::FieldName, i).unwrap_or_default();
        let v_str = cols.s(C::Value, i).unwrap_or_default();
        match bundle {
            "overview" => {
                let hour = cols
                    .i(C::Bucket, i)
                    .unwrap_or_default()
                    .div_euclid(HOUR_S * 1000)
                    * HOUR_S
                    * 1000;
                let entry = self
                    .overview
                    .entry(hour)
                    .or_insert_with(|| (vec![Cell::Null; OV_COLS.len()], Hll::default(), false));
                cols.merge_into(&mut entry.0, OV_COLS, i, scratch);
                if let Some(blob) = cols.bin(C::IpSketch, i) {
                    entry.1.merge_bytes_with(blob, &mut scratch.hll);
                }
                entry.2 |= cols.b(C::SampleCapped, i);
            }
            "time_series" => {
                let minute = cols.i(C::Bucket, i).unwrap_or_default();
                let entry = self
                    .minutes
                    .entry(minute)
                    .or_insert_with(|| vec![Cell::Null; TS_COLS.len()]);
                cols.merge_into(entry, TS_COLS, i, scratch);
            }
            "field_totals" => {
                let acc = self.field_acc(f_str);
                acc.total += cols.num(C::Count, i).unwrap_or_default();
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "all_fields" => {
                self.fold_field_values(cols, i..i + 1);
            }
            "slice_fields" => {
                self.fold_slice_values(cols, i..i + 1);
            }
            "all_fields_ip" => {
                if !summary::ip_sketch_fields().contains(&f_str) {
                    return;
                }
                let acc = self.field_acc(f_str);
                acc.pruned = false;
                acc.sketches_pruned = false;
                let v = if let Some(v) = acc.values.get_mut(v_str) {
                    v
                } else {
                    acc.values.entry(v_str.to_owned()).or_default()
                };
                v.ip_rows += cols.num(C::Count, i).unwrap_or_default();
                let sketch = v.sketch.get_or_insert_with(Box::default);
                if let Some(blob) = cols.bin(C::IpSketch, i) {
                    sketch.merge_bytes_with(blob, &mut scratch.hll);
                }
                v.capped |= cols.b(C::SampleCapped, i);
            }
            "sessions" => {
                let Some(ip) = cols.s(C::Ip, i) else { return };
                let key = (ip.to_owned(), cols.s(C::Ja4, i).map(str::to_owned));
                self.sessions_pruned = false;
                match self.sessions.get_mut(&key) {
                    Some(cells) => cols.merge_into(cells, SESSION_COLS, i, scratch),
                    None => {
                        self.sessions.insert(key, cols.cells(SESSION_COLS, i));
                    }
                }
            }
            "dim_totals" => {
                let Some(g) = group_index(v_str).filter(|&idx| self.holds(&GROUPS[idx])) else {
                    return;
                };
                let acc = self.group_acc(g, f_str);
                acc.total += cols.num(C::Requests, i).unwrap_or_default();
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "pivot_totals" => {
                let Some(pivot) = cols.s(C::Pivot, i) else {
                    return;
                };
                if !self.pivots.contains_key(pivot) {
                    self.pivots.insert(pivot.to_owned(), PivotAcc::default());
                }
                let acc = self.pivots.get_mut(pivot).expect("inserted");
                acc.total += cols.num(C::Count, i).unwrap_or_default();
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "slice_overview" => {
                let Some(slice) = self.slice_acc(cols, i) else {
                    return;
                };
                slice.requests += cols.num(C::Requests, i).unwrap_or_default();
                if let Some(blob) = cols.bin(C::IpSketch, i) {
                    slice.ips.merge_bytes_with(blob, &mut scratch.hll);
                }
            }
            "slice_ts" => {
                let minute = cols.i(C::Bucket, i).unwrap_or_default();
                let Some(slice) = self.slice_acc(cols, i) else {
                    return;
                };
                match slice.minutes.get_mut(&minute) {
                    Some(cells) => cols.merge_into(cells, TS_COLS, i, scratch),
                    None => {
                        slice.minutes.insert(minute, cols.cells(TS_COLS, i));
                    }
                }
            }
            "slice_totals" => {
                let Some(slice) = self.slice_acc(cols, i) else {
                    return;
                };
                if !slice.fields.contains_key(f_str) {
                    slice.fields.insert(f_str.to_owned(), SliceField::default());
                }
                let acc = slice.fields.get_mut(f_str).expect("inserted");
                acc.total += cols.num(C::Count, i).unwrap_or_default();
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "sample" => {
                self.sample_pruned = false;
                self.sample.push((
                    cols.i(C::SampleKey, i).unwrap_or_default(),
                    cols.i(C::Bucket, i).unwrap_or_default(),
                    cols.cells(SAMPLE_COLS, i),
                ));
            }
            name => {
                let Some(g) = group_index(name).filter(|&idx| self.holds(&GROUPS[idx])) else {
                    return;
                };
                let group = &GROUPS[g];
                let step = if group.name == MINUTE_GROUP {
                    summary::MINUTE_MS
                } else {
                    self.step
                };
                let acc = self.group_acc(g, f_str);
                acc.pruned = false;
                if group.timed {
                    let bucket = cols.i(C::Bucket, i).unwrap_or_default().div_euclid(step) * step;
                    let GroupRows::Timed(map) = &mut acc.values else {
                        unreachable!("timed group must hold timed rows");
                    };
                    match map.get_mut(v_str) {
                        Some(rows) => match rows.get_mut(&bucket) {
                            Some(cells) => cols.merge_into(cells, group.cols, i, scratch),
                            None => {
                                rows.insert(bucket, cols.cells(group.cols, i));
                            }
                        },
                        None => {
                            map.insert(
                                v_str.to_owned(),
                                BTreeMap::from([(bucket, cols.cells(group.cols, i))]),
                            );
                        }
                    }
                } else {
                    let GroupRows::Untimed(map) = &mut acc.values else {
                        unreachable!("untimed group must hold untimed rows");
                    };
                    match map.get_mut(v_str) {
                        Some(cells) => cols.merge_into(cells, group.cols, i, scratch),
                        None => {
                            map.insert(v_str.to_owned(), cols.cells(group.cols, i));
                        }
                    }
                }
            }
        }
    }

    /// The cut applied after every fold, so the state depends only on the sources and their
    /// order, never on where an execution stopped.
    pub(super) fn prune(&mut self) {
        for (field, acc) in &mut self.fields {
            if !acc.pruned {
                if retain_top(&mut acc.values, summary::TOP_K, |v| v.count) {
                    acc.truncated = true;
                    if let Some(sources) = self.field_ip_sources.get_mut(field) {
                        *sources = 0;
                    }
                }
                acc.pruned = true;
            }
            if !acc.sketches_pruned {
                if acc.values.len() > summary::IP_TOP_K {
                    let mut sketched: Vec<(&String, &mut FieldVal)> = acc
                        .values
                        .iter_mut()
                        .filter(|(_, v)| v.sketch.is_some())
                        .collect();
                    if sketched.len() > summary::IP_TOP_K {
                        if let Some(sources) = self.field_ip_sources.get_mut(field) {
                            *sources = 0;
                        }
                        sketched.select_nth_unstable_by(summary::IP_TOP_K - 1, |a, b| {
                            cmp_f64_desc(a.1.count, b.1.count).then_with(|| a.0.cmp(b.0))
                        });
                        for (_, v) in &mut sketched[summary::IP_TOP_K..] {
                            v.ip_rows = 0.0;
                            v.sketch = None;
                            v.capped = false;
                        }
                    }
                }
                acc.sketches_pruned = true;
            }
        }
        if !self.sessions_pruned {
            retain_top(&mut self.sessions, summary::SESSION_K, |v| {
                num(&v[SESSION_REQS])
            });
            self.sessions_pruned = true;
        }
        for (group, fields) in GROUPS.iter().zip(&mut self.groups) {
            for (field, acc) in fields.iter_mut() {
                if acc.pruned {
                    continue;
                }
                let cut = group.keep(field);
                let cut_any = if group.name == "urls" && field == "url" {
                    acc.retain_urls_with(cut, 5.0, UrlSelectionMode::Full)
                } else if group.name == "urls" && field == "asn" {
                    acc.retain_urls_with(cut, 10.0, UrlSelectionMode::Full)
                } else if group.name == "filtered_origin" && field == "status:url" {
                    acc.retain_urls_with(cut, 5.0, UrlSelectionMode::TtfbOnly)
                } else if group.name == "filtered_perf" && field == "status:url" {
                    acc.retain_urls_with(cut, 5.0, UrlSelectionMode::ElapsedOnly)
                } else if group.name == "filtered_perf" && field == "status:asn" {
                    acc.retain_urls_with(cut, 10.0, UrlSelectionMode::ElapsedOnly)
                } else if group.name == "filtered_sec" && field == "status:header_ip" {
                    let GroupRows::Untimed(map) = &mut acc.values else {
                        unreachable!("filtered_sec group is untimed");
                    };
                    GroupAcc::retain_header_ip_per_status(
                        map,
                        summary::FILTERED_SEC_HEADER_IP_PER_STATUS,
                    )
                } else if group.name == "filtered_sec" && field == "status:bot_ua" {
                    let GroupRows::Untimed(map) = &mut acc.values else {
                        unreachable!("filtered_sec group is untimed");
                    };
                    retain_top_by(map, cut, |c| {
                        OrdF64::new(num(c
                            .get(FILTERED_SEC_RESP_BYTES_IDX)
                            .unwrap_or(&Cell::Null)))
                    })
                } else if group.name == "ins_ip" && field == "ip_win" {
                    let GroupRows::Untimed(map) = &mut acc.values else {
                        unreachable!("ins_ip group is untimed");
                    };
                    retain_top_by(map, cut, |c| GroupAcc::ip_win_score(c))
                } else if group.name == "ins_ip" && field == "ip_rsa" {
                    let GroupRows::Untimed(map) = &mut acc.values else {
                        unreachable!("ins_ip group is untimed");
                    };
                    retain_top_by(map, cut, |c| GroupAcc::ip_rsa_score(c))
                } else {
                    match &mut acc.values {
                        GroupRows::Untimed(map) => {
                            retain_top(map, cut, |c| GroupAcc::requests_cells(c))
                        }
                        GroupRows::Timed(map) => retain_top(map, cut, GroupAcc::requests),
                    }
                };
                if cut_any {
                    acc.truncated = true;
                }
                acc.pruned = true;
            }
        }
        if !self.sample_pruned {
            self.sample.sort_by_key(|r| (r.0, r.1));
            self.sample.dedup_by_key(|r| r.0);
            if self.sample.len() > summary::SAMPLE_K {
                self.sample.truncate(summary::SAMPLE_K);
            }
            self.sample_pruned = true;
        }
        for pivot in self.pivots.values_mut() {
            if pivot.pruned {
                continue;
            }
            if retain_top(&mut pivot.values, summary::PIVOT_K, |s| s.requests) {
                pivot.truncated = true;
            }
            for slice in pivot.values.values_mut() {
                for acc in slice.fields.values_mut() {
                    if acc.pruned {
                        continue;
                    }
                    if retain_top(&mut acc.values, summary::TOP_K, |n| *n) {
                        acc.truncated = true;
                    }
                    acc.pruned = true;
                }
            }
            pivot.pruned = true;
        }
        if self.step == HOUR_S * 1000 && (!self.defer_hist_repack || self.hist_memory_pressure) {
            self.repack_hists();
        }
    }

    pub(super) fn repack_hists(&mut self) {
        let mut scratch = Vec::new();
        let pack_row = |cells: &mut [Cell], scratch: &mut Vec<u8>| {
            for cell in cells {
                if let Cell::H(h) = cell {
                    scratch.clear();
                    *cell = if h.encode_into(scratch) {
                        Cell::PackedHist(scratch.as_slice().into())
                    } else {
                        Cell::Null
                    };
                }
            }
        };
        for (cells, _, _) in self.overview.values_mut() {
            pack_row(cells, &mut scratch);
        }
        for (group, fields) in GROUPS.iter().zip(&mut self.groups) {
            if !group.cols.iter().any(|(_, op)| matches!(op, Merge)) {
                continue;
            }
            for acc in fields.values_mut() {
                match &mut acc.values {
                    GroupRows::Untimed(map) => {
                        for cells in map.values_mut() {
                            pack_row(cells, &mut scratch);
                        }
                    }
                    GroupRows::Timed(map) => {
                        for rows in map.values_mut() {
                            for cells in rows.values_mut() {
                                pack_row(cells, &mut scratch);
                            }
                        }
                    }
                }
            }
        }
    }

    /// A final bundle of `unit` or a partial (`None`: the whole state, flags as folded).
    /// Consumes `self` and streams each row group into Parquet so prior sections drop from the
    /// heap before subsequent Arrow arrays or ZSTD compression buffers are allocated.
    pub(super) fn write(
        mut self,
        start: i64,
        unit: Option<Unit>,
        label: &str,
    ) -> Result<Vec<u8>, String> {
        const FIELD_GROUPS: &[&str] = &[
            "field_totals",
            "field_ip_totals",
            "all_fields",
            "all_fields_ip",
        ];
        let bucket = start * 1000;
        let fin = unit.is_some();
        let top_k = unit.map(Unit::top_k);
        let sources = self.sources;
        let foreign = self.foreign;
        let routes = &mut self.groups[group_index("shield_routes").expect("shield group")];
        routes.remove("!complete_v1");
        let mut joined = routes.remove(PENDING_ROUTES).unwrap_or_default();
        if let Some(mut join) = self.shield_join.take() {
            if sources > 0
                && !foreign
                && !joined.truncated
                && join.finish(&mut joined).is_some()
                && join.early.is_empty()
                && !overheads_are_ambiguous(&joined)
            {
                joined.sources = sources;
                routes.insert("route".into(), joined);
                routes.insert(
                    SHIELD_ROUTE_PROOF.into(),
                    GroupAcc {
                        sources,
                        ..Default::default()
                    },
                );
            }
        }
        if !routes.get("route").is_some_and(|r| {
            r.sources == sources && !r.truncated && r.values.len() <= summary::SHIELD_ROUTE_K
        }) {
            routes.remove(SHIELD_ROUTE_PROOF);
        }
        let mut kv = vec![
            KeyValue::new(
                "flp_summary".into(),
                if foreign {
                    "mixed".to_owned()
                } else {
                    summary::SUMMARY_VERSION.to_string()
                },
            ),
            KeyValue::new(
                "flp_bundle".into(),
                if fin {
                    label.to_owned()
                } else {
                    format!("{label}_partial")
                },
            ),
        ];
        if !foreign && self.min_sample_prob < 1.0 {
            kv.push(KeyValue::new(
                "flp_summary_min_sample_prob".into(),
                self.min_sample_prob.to_string(),
            ));
        }
        if !foreign && self.sources > 0 && self.weights_exact {
            kv.push(KeyValue::new(
                "flp_summary_weights_exact".into(),
                "1".to_string(),
            ));
        }
        let mut writer = crate::ingest::convert::SummaryBatchWriter::try_new_with_zstd_level(
            summary::schema(),
            kv,
            false,
            -1,
        )?;
        let mut out = Out::new();
        let mut blob_buf = Vec::new();
        let mut blob_spans: Vec<Option<(usize, usize)>> = Vec::new();
        let mut hll_buf = Vec::new();
        let mut layout_rg: Vec<&'static [&'static str]> = Vec::new();
        let flush_group = |out: &mut Out,
                           groups: &'static [&'static str],
                           writer: &mut crate::ingest::convert::SummaryBatchWriter,
                           layout_rg: &mut Vec<&'static [&'static str]>|
         -> Result<(), String> {
            if !out.is_empty() {
                let batch = out.finish_batch()?;
                writer.write_row_group(&batch)?;
                layout_rg.push(groups);
            }
            Ok(())
        };
        let flush_if_full = |out: &mut Out,
                             groups: &'static [&'static str],
                             writer: &mut crate::ingest::convert::SummaryBatchWriter,
                             layout_rg: &mut Vec<&'static [&'static str]>|
         -> Result<(), String> {
            if out.len() >= MAX_SUMMARY_RG_ROWS {
                flush_group(out, groups, writer, layout_rg)?;
            }
            Ok(())
        };
        let row = |out: &mut Out,
                   head: &[(C, V<'_>)],
                   cols: &[(C, Op)],
                   cells: &[Cell],
                   blob_buf: &mut Vec<u8>,
                   blob_spans: &mut Vec<Option<(usize, usize)>>| {
            blob_buf.clear();
            let encode_cell = |cell: &Cell, buf: &mut Vec<u8>| -> Option<(usize, usize)> {
                let start = buf.len();
                match cell {
                    Cell::H(h) => h.encode_into(buf).then_some((start, buf.len())),
                    Cell::Sketch(s) => {
                        s.encode_into(buf);
                        Some((start, buf.len()))
                    }
                    _ => None,
                }
            };
            if cells.len() <= 40 && head.len() + cols.len() <= 48 {
                let mut spans = [None; 40];
                for (slot, cell) in spans.iter_mut().zip(cells) {
                    *slot = encode_cell(cell, blob_buf);
                }
                let mut values = [(C::Bundle, V::Null); 48];
                let mut n = head.len();
                values[..n].copy_from_slice(head);
                for (((c, _), cell), span) in cols.iter().zip(cells).zip(&spans) {
                    values[n] = (
                        *c,
                        match cell {
                            Cell::Null => V::Null,
                            Cell::I(i) => V::I(*i),
                            Cell::F(f) => V::F(*f),
                            Cell::S(s) => V::S(s),
                            Cell::PackedHist(bytes) => V::Bin(bytes),
                            Cell::H(_) | Cell::Sketch(_) => {
                                span.map_or(V::Null, |(s, e)| V::Bin(&blob_buf[s..e]))
                            }
                        },
                    );
                    n += 1;
                }
                out.push(&values[..n]);
                return;
            }
            blob_spans.clear();
            blob_spans.extend(cells.iter().map(|cell| encode_cell(cell, blob_buf)));
            let mut values: Vec<(C, V<'_>)> = Vec::with_capacity(head.len() + cols.len());
            values.extend_from_slice(head);
            values.extend(cols.iter().zip(cells).zip(blob_spans.iter()).map(
                |(((c, _), cell), span)| {
                    (
                        *c,
                        match cell {
                            Cell::Null => V::Null,
                            Cell::I(i) => V::I(*i),
                            Cell::F(f) => V::F(*f),
                            Cell::S(s) => V::S(s),
                            Cell::PackedHist(bytes) => V::Bin(bytes),
                            Cell::H(_) | Cell::Sketch(_) => {
                                span.map_or(V::Null, |(s, e)| V::Bin(&blob_buf[s..e]))
                            }
                        },
                    )
                },
            ));
            out.push(&values);
        };
        fn ordered(names: Vec<String>, known: &[&str]) -> Vec<String> {
            let mut known_items: Vec<(usize, String)> = Vec::new();
            let mut rest: Vec<String> = Vec::new();
            for name in names {
                if let Some(pos) = known.iter().position(|k| *k == name.as_str()) {
                    known_items.push((pos, name));
                } else {
                    rest.push(name);
                }
            }
            known_items.sort_unstable_by_key(|(pos, _)| *pos);
            rest.sort_unstable();
            let mut out = Vec::with_capacity(known_items.len() + rest.len());
            out.extend(known_items.into_iter().map(|(_, name)| name));
            out.extend(rest);
            out
        }
        let mut groups_arr = std::mem::take(&mut self.groups);
        let mut sample_rows = std::mem::take(&mut self.sample);
        let mut ins_source_fields: Option<Vec<String>> = Some(Vec::new());
        let empty_sources = self.empty_sources;
        let mut flush_sections = |sections: &[&'static [&'static str]],
                                  out: &mut Out,
                                  blob_buf: &mut Vec<u8>,
                                  blob_spans: &mut Vec<Option<(usize, usize)>>,
                                  writer: &mut crate::ingest::convert::SummaryBatchWriter,
                                  layout_rg: &mut Vec<&'static [&'static str]>,
                                  ins_source_fields: &mut Option<Vec<String>>|
         -> Result<(), String> {
            for &section_groups in sections {
                for &group_name in section_groups {
                    if group_name == "sample" {
                        let mut sample = std::mem::take(&mut sample_rows);
                        sample.sort_by_key(|r| (r.0, r.1));
                        sample.dedup_by_key(|r| r.0);
                        for (key, ts, cells) in sample.into_iter().take(summary::SAMPLE_K) {
                            row(
                                out,
                                &[
                                    (C::Bundle, V::S("sample")),
                                    (C::Bucket, V::I(ts)),
                                    (C::SampleKey, V::I(key)),
                                ],
                                SAMPLE_COLS,
                                &cells,
                                blob_buf,
                                blob_spans,
                            );
                            flush_if_full(out, section_groups, writer, layout_rg)?;
                        }
                        continue;
                    }
                    let Some(idx) = group_index(group_name) else {
                        return Err(format!("unknown summary group: {group_name}"));
                    };
                    let group = &GROUPS[idx];
                    let mut fields = std::mem::take(&mut groups_arr[idx]);
                    let required_sources = if group.name == "ins_source" {
                        sources.saturating_sub(empty_sources)
                    } else {
                        sources
                    };
                    // Old v3 summaries and partials lost the original bitmap length. Only
                    // field claims depend on that validation, not the independent `!` proofs.
                    // `!sampling:unsampled_v2` also verifies a 32-byte bounded bitmap on every source.
                    let has_bounded_capture = fields
                        .get(summary::SOURCE_CAPTURE_PROOF)
                        .is_some_and(|proof| proof.sources >= required_sources)
                        || fields
                            .get("!sampling:unsampled_v2")
                            .is_some_and(|proof| proof.sources >= sources);
                    if group.name == "ins_source" && !has_bounded_capture {
                        fields.retain(|field, _| field.starts_with('!'));
                    }
                    let field_keys: Vec<String> = fields.keys().cloned().collect();
                    for field in ordered(field_keys, group.fields) {
                        let Some(acc) = fields.remove(&field) else {
                            continue;
                        };
                        if (group.name == "ins_source" || group.gated.contains(&field.as_str()))
                            && acc.sources < required_sources
                        {
                            continue;
                        }
                        debug_assert_eq!(matches!(acc.values, GroupRows::Timed(_)), group.timed);
                        let cut = unit.map_or(acc.values.len(), |u| group.written(&field, u));
                        match &acc.values {
                            GroupRows::Untimed(map) => {
                                let (mut ranked, extra_trunc) = if group.name == "urls"
                                    && field == "url"
                                {
                                    (acc.ranked_urls(cut, 5.0), false)
                                } else if group.name == "urls" && field == "asn" {
                                    (acc.ranked_urls(cut, 10.0), false)
                                } else if group.name == "filtered_origin" && field == "status:url" {
                                    (
                                        acc.ranked_urls_with(cut, 5.0, UrlSelectionMode::TtfbOnly),
                                        false,
                                    )
                                } else if group.name == "filtered_perf" && field == "status:url" {
                                    (
                                        acc.ranked_urls_with(
                                            cut,
                                            5.0,
                                            UrlSelectionMode::ElapsedOnly,
                                        ),
                                        false,
                                    )
                                } else if group.name == "filtered_perf" && field == "status:asn" {
                                    (
                                        acc.ranked_urls_with(
                                            cut,
                                            10.0,
                                            UrlSelectionMode::ElapsedOnly,
                                        ),
                                        false,
                                    )
                                } else if group.name == "filtered_sec"
                                    && field == "status:header_ip"
                                {
                                    GroupAcc::ranked_header_ip_per_status(
                                        map,
                                        summary::FILTERED_SEC_HEADER_IP_PER_STATUS,
                                    )
                                } else if group.name == "filtered_sec" && field == "status:bot_ua" {
                                    (
                                        GroupAcc::ranked_untimed_by(map, |c| {
                                            OrdF64::new(num(c
                                                .get(FILTERED_SEC_RESP_BYTES_IDX)
                                                .unwrap_or(&Cell::Null)))
                                        }),
                                        false,
                                    )
                                } else if group.name == "ins_ip" && field == "ip_win" {
                                    (
                                        GroupAcc::ranked_untimed_by(map, GroupAcc::ip_win_score),
                                        false,
                                    )
                                } else if group.name == "ins_ip" && field == "ip_rsa" {
                                    (
                                        GroupAcc::ranked_untimed_by(map, GroupAcc::ip_rsa_score),
                                        false,
                                    )
                                } else {
                                    (
                                        GroupAcc::ranked_untimed_by(map, |c| {
                                            OrdF64::new(GroupAcc::requests_cells(c))
                                        }),
                                        false,
                                    )
                                };
                                let truncated = acc.truncated || extra_trunc || ranked.len() > cut;
                                ranked.truncate(cut);
                                if group.name == "ins_source" {
                                    if truncated
                                        || acc.total != 0.0
                                        || !ranked.is_empty()
                                        || field.is_empty()
                                    {
                                        *ins_source_fields = None;
                                    } else if let Some(list) = ins_source_fields.as_mut() {
                                        list.push(field.clone());
                                    }
                                }
                                out.push(&[
                                    (C::Bundle, V::S("dim_totals")),
                                    (C::Bucket, V::I(bucket)),
                                    (C::FieldName, V::S(&field)),
                                    (C::Value, V::S(group.name)),
                                    (C::Requests, V::F(acc.total)),
                                    (C::Truncated, V::B(truncated)),
                                ]);
                                flush_if_full(out, section_groups, writer, layout_rg)?;
                                for (value, cells) in ranked {
                                    row(
                                        out,
                                        &[
                                            (C::Bundle, V::S(group.name)),
                                            (C::Bucket, V::I(bucket)),
                                            (C::FieldName, V::S(&field)),
                                            (C::Value, V::S(value)),
                                        ],
                                        group.cols,
                                        cells,
                                        blob_buf,
                                        blob_spans,
                                    );
                                    flush_if_full(out, section_groups, writer, layout_rg)?;
                                }
                            }
                            GroupRows::Timed(map) => {
                                let mut ranked = GroupAcc::ranked_timed(map);
                                let truncated = acc.truncated || ranked.len() > cut;
                                ranked.truncate(cut);
                                out.push(&[
                                    (C::Bundle, V::S("dim_totals")),
                                    (C::Bucket, V::I(bucket)),
                                    (C::FieldName, V::S(&field)),
                                    (C::Value, V::S(group.name)),
                                    (C::Requests, V::F(acc.total)),
                                    (C::Truncated, V::B(truncated)),
                                ]);
                                flush_if_full(out, section_groups, writer, layout_rg)?;
                                for (value, rows) in ranked {
                                    for (b, cells) in rows {
                                        row(
                                            out,
                                            &[
                                                (C::Bundle, V::S(group.name)),
                                                (C::Bucket, V::I(*b)),
                                                (C::FieldName, V::S(&field)),
                                                (C::Value, V::S(value)),
                                            ],
                                            group.cols,
                                            cells,
                                            blob_buf,
                                            blob_spans,
                                        );
                                        flush_if_full(out, section_groups, writer, layout_rg)?;
                                    }
                                }
                            }
                        }
                    }
                    drop(fields);
                }
                flush_group(out, section_groups, writer, layout_rg)?;
            }
            Ok(())
        };
        let (pre_overview, rest_sections) = GROUP_SECTIONS.split_at(2);
        let (mid_sections, post_session) = rest_sections.split_at(rest_sections.len() - 2);
        flush_sections(
            pre_overview,
            &mut out,
            &mut blob_buf,
            &mut blob_spans,
            &mut writer,
            &mut layout_rg,
            &mut ins_source_fields,
        )?;
        for (hour, (cells, hll, capped)) in std::mem::take(&mut self.overview) {
            let observed = fin.then(|| hll.count());
            hll_buf.clear();
            hll.encode_into(&mut hll_buf);
            row(
                &mut out,
                &[
                    (C::Bundle, V::S("overview")),
                    (C::Bucket, V::I(hour)),
                    (C::IpSketch, V::Bin(&hll_buf)),
                    (
                        C::IpCountObserved,
                        observed.map_or(V::Null, |o| V::I(o as i64)),
                    ),
                    (
                        C::SampleCapped,
                        V::B(capped || observed.is_some_and(|o| o >= summary::IP_SAMPLE_CAP)),
                    ),
                ],
                OV_COLS,
                &cells,
                &mut blob_buf,
                &mut blob_spans,
            );
            flush_if_full(
                &mut out,
                &["overview", "time_series"],
                &mut writer,
                &mut layout_rg,
            )?;
        }
        for (minute, cells) in std::mem::take(&mut self.minutes) {
            row(
                &mut out,
                &[(C::Bundle, V::S("time_series")), (C::Bucket, V::I(minute))],
                TS_COLS,
                &cells,
                &mut blob_buf,
                &mut blob_spans,
            );
            flush_if_full(
                &mut out,
                &["overview", "time_series"],
                &mut writer,
                &mut layout_rg,
            )?;
        }
        flush_group(
            &mut out,
            &["overview", "time_series"],
            &mut writer,
            &mut layout_rg,
        )?;
        let summary_fields = summary::fields();
        let ip_sketch_fields = summary::ip_sketch_fields();
        let mut fields_map = std::mem::take(&mut self.fields);
        let covered_fields: BTreeSet<String> = fields_map
            .iter()
            .filter(|(field, acc)| self.covered(field, acc))
            .map(|(field, _)| field.clone())
            .collect();
        let field_keys: Vec<String> = fields_map.keys().cloned().collect();
        let field_ip_sources = std::mem::take(&mut self.field_ip_sources);
        for field in ordered(field_keys, summary_fields) {
            let Some(acc) = fields_map.remove(&field) else {
                continue;
            };
            if !covered_fields.contains(&field) {
                continue;
            }
            let mut ranked: Vec<(String, FieldVal)> = acc.values.into_iter().collect();
            ranked.sort_unstable_by(|a, b| {
                cmp_f64_desc(a.1.count, b.1.count).then_with(|| a.0.cmp(&b.0))
            });
            let cut = top_k.unwrap_or(ranked.len());
            let truncated = acc.truncated || ranked.len() > cut;
            ranked.truncate(cut);
            out.push(&[
                (C::Bundle, V::S("field_totals")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(&field)),
                (C::Count, V::F(acc.total)),
                (C::Truncated, V::B(truncated)),
            ]);
            flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            for (value, v) in &ranked {
                out.push(&[
                    (C::Bundle, V::S("all_fields")),
                    (C::Bucket, V::I(bucket)),
                    (C::FieldName, V::S(&field)),
                    (C::Value, V::S(value)),
                    (C::Count, V::F(v.count)),
                ]);
                flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            }
            let field_sources = acc.sources;
            let ip_covered = field_ip_sources
                .get(&field)
                .is_some_and(|&s| s >= field_sources && field_sources > 0);
            let emit_ip_sketches = ip_sketch_fields.contains(&field.as_str()) && ip_covered;
            if !emit_ip_sketches {
                continue;
            }
            let sketched = if fin { summary::IP_TOP_K } else { ranked.len() };
            if ip_covered {
                let ip_total: f64 = ranked.iter().take(sketched).map(|(_, v)| v.ip_rows).sum();
                out.push(&[
                    (C::Bundle, V::S("field_ip_totals")),
                    (C::Bucket, V::I(bucket)),
                    (C::FieldName, V::S(&field)),
                    (C::Count, V::F(ip_total)),
                    (C::Truncated, V::B(truncated || ranked.len() > sketched)),
                ]);
                flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            }
            for (value, v) in ranked.iter().take(sketched) {
                let Some(hll) = &v.sketch else { continue };
                let observed = fin.then(|| hll.count());
                hll_buf.clear();
                hll.encode_into(&mut hll_buf);
                out.push(&[
                    (C::Bundle, V::S("all_fields_ip")),
                    (C::Bucket, V::I(bucket)),
                    (C::FieldName, V::S(&field)),
                    (C::Value, V::S(value)),
                    (C::Count, V::F(v.ip_rows)),
                    (C::IpSketch, V::Bin(&hll_buf)),
                    (
                        C::IpCountObserved,
                        observed.map_or(V::Null, |o| V::I(o as i64)),
                    ),
                    (
                        C::SampleCapped,
                        V::B(v.capped || observed.is_some_and(|o| o >= summary::IP_SAMPLE_CAP)),
                    ),
                ]);
                flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            }
        }
        drop(fields_map);
        flush_group(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
        flush_sections(
            mid_sections,
            &mut out,
            &mut blob_buf,
            &mut blob_spans,
            &mut writer,
            &mut layout_rg,
            &mut ins_source_fields,
        )?;
        for (pivot, acc) in std::mem::take(&mut self.pivots) {
            if acc.sources < sources {
                continue;
            }
            out.push(&[
                (C::Bundle, V::S("pivot_totals")),
                (C::Bucket, V::I(bucket)),
                (C::Pivot, V::S(&pivot)),
                (C::Count, V::F(acc.total)),
                (C::Truncated, V::B(acc.truncated)),
            ]);
            flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
            let mut values: Vec<(String, SliceAcc)> = acc.values.into_iter().collect();
            values.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            for (value, slice) in values {
                let head = [(C::Pivot, V::S(&pivot)), (C::PivotValue, V::S(&value))];
                hll_buf.clear();
                slice.ips.encode_into(&mut hll_buf);
                out.push(&[
                    (C::Bundle, V::S("slice_overview")),
                    (C::Bucket, V::I(bucket)),
                    head[0],
                    head[1],
                    (C::Requests, V::F(slice.requests)),
                    (C::IpSketch, V::Bin(&hll_buf)),
                ]);
                flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                for (minute, cells) in slice.minutes {
                    row(
                        &mut out,
                        &[
                            (C::Bundle, V::S("slice_ts")),
                            (C::Bucket, V::I(minute)),
                            head[0],
                            head[1],
                        ],
                        TS_COLS,
                        &cells,
                        &mut blob_buf,
                        &mut blob_spans,
                    );
                    flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                }
                for (field, f) in slice.fields {
                    if !covered_fields.contains(&field) {
                        continue;
                    }
                    let mut ranked: Vec<(String, f64)> = f.values.into_iter().collect();
                    ranked.sort_unstable_by(|a, b| {
                        cmp_f64_desc(a.1, b.1).then_with(|| a.0.cmp(&b.0))
                    });
                    let cut = top_k.unwrap_or(ranked.len());
                    let truncated = f.truncated || ranked.len() > cut;
                    ranked.truncate(cut);
                    out.push(&[
                        (C::Bundle, V::S("slice_totals")),
                        (C::Bucket, V::I(bucket)),
                        head[0],
                        head[1],
                        (C::FieldName, V::S(&field)),
                        (C::Count, V::F(f.total)),
                        (C::Truncated, V::B(truncated)),
                    ]);
                    flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                    for (v, n) in ranked {
                        out.push(&[
                            (C::Bundle, V::S("slice_fields")),
                            (C::Bucket, V::I(bucket)),
                            head[0],
                            head[1],
                            (C::FieldName, V::S(&field)),
                            (C::Value, V::S(&v)),
                            (C::Count, V::F(n)),
                        ]);
                        flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                    }
                }
            }
        }
        drop(covered_fields);
        flush_group(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
        let mut sessions: Vec<(SessionKey, Vec<Cell>)> =
            std::mem::take(&mut self.sessions).into_iter().collect();
        sessions.sort_unstable_by(|a, b| {
            cmp_f64_desc(num(&a.1[SESSION_REQS]), num(&b.1[SESSION_REQS]))
                .then_with(|| a.0.cmp(&b.0))
        });
        sessions.truncate(summary::SESSION_K);
        for ((ip, ja4), cells) in sessions {
            row(
                &mut out,
                &[
                    (C::Bundle, V::S("sessions")),
                    (C::Bucket, V::I(bucket)),
                    (C::Ip, V::S(&ip)),
                    (C::Ja4, ja4.as_deref().map_or(V::Null, V::S)),
                ],
                SESSION_COLS,
                &cells,
                &mut blob_buf,
                &mut blob_spans,
            );
            flush_if_full(&mut out, &["sessions"], &mut writer, &mut layout_rg)?;
        }
        flush_group(&mut out, &["sessions"], &mut writer, &mut layout_rg)?;
        flush_sections(
            post_session,
            &mut out,
            &mut blob_buf,
            &mut blob_spans,
            &mut writer,
            &mut layout_rg,
            &mut ins_source_fields,
        )?;
        drop(groups_arr);
        drop(sample_rows);
        let layout_json = serde_json::json!({ "v": 1, "rg": layout_rg }).to_string();
        writer.append_metadata(KeyValue::new("flp_summary_layout".into(), layout_json));
        if let Some(fields) = ins_source_fields {
            let ins_json = serde_json::json!({ "v": 1, "f": fields }).to_string();
            if ins_json.len() <= MAX_INS_SOURCE_META_BYTES {
                writer.append_metadata(KeyValue::new(INS_SOURCE_META_KEY.into(), ins_json));
            }
        }
        writer.finish()
    }
}

/// Merges `sources` (window summaries for an hour, hour bundles for a day), in the order given,
/// into the bundle starting at `start` (seconds). The stage folds sources in file-name order.
pub fn merge(sources: &[&[u8]], start: i64, unit: Unit) -> Result<Vec<u8>, String> {
    let mut acc = Acc::new(unit);
    acc.defer_hist_repack = true;
    for source in sources {
        acc.fold(source.to_vec(), 1)?;
        acc.prune();
    }
    acc.write(start, Some(unit), unit.label())
}

#[derive(Clone, Copy)]
enum ColRole {
    Other,
    ShieldJoin,
    Known(u128),
}

struct SourceFoldState {
    is_v3: bool,
    is_v4: bool,
    source_min_prob: f64,
    v4_exact: bool,
    saw_unsampled_v2: bool,
    flat_schema: bool,
    layout_rgs: Option<Vec<Vec<String>>>,
    col_roles: Option<Vec<ColRole>>,
    seen: BTreeSet<String>,
    seen_field_ips: BTreeMap<String, bool>,
    seen_groups: BTreeSet<(usize, String)>,
    seen_pivots: BTreeSet<String>,
    saw_overview: bool,
    empty_overview: bool,
}

impl SourceFoldState {
    fn new(metadata: &ArrowReaderMetadata) -> Self {
        let kv_meta = metadata.metadata().file_metadata().key_value_metadata();
        let kv = |key: &str| {
            kv_meta
                .and_then(|kvs| kvs.iter().find(|kv| kv.key == key))
                .and_then(|kv| kv.value.as_deref())
        };
        let version = kv("flp_summary");
        let is_v3 = version == Some("3");
        let is_v4 = version == Some("4");
        let source_min_prob = if is_v4 {
            kv("flp_summary_min_sample_prob")
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|p| p.is_finite() && *p > 0.0 && *p <= 1.0)
                .unwrap_or(1.0)
        } else {
            1.0
        };
        let v4_exact = is_v4 && kv("flp_summary_weights_exact") == Some("1");
        let pq_schema = metadata.parquet_schema();
        let flat_schema = pq_schema.num_columns() == metadata.schema().fields().len();
        let layout_rgs = flat_schema.then(|| parse_layout_rgs(metadata)).flatten();
        let col_roles = if flat_schema && layout_rgs.is_some() {
            let idx_map = col_index();
            Some(
                (0..pq_schema.num_columns())
                    .map(|col_idx| {
                        let col_desc = pq_schema.column(col_idx);
                        let col_name = col_desc.name();
                        if col_name == summary::SHIELD_JOIN {
                            ColRole::ShieldJoin
                        } else if let Some(&ci) = idx_map.get(col_name) {
                            ColRole::Known(1u128 << ci)
                        } else {
                            ColRole::Other
                        }
                    })
                    .collect(),
            )
        } else {
            None
        };
        Self {
            is_v3,
            is_v4,
            source_min_prob,
            v4_exact,
            saw_unsampled_v2: false,
            flat_schema,
            layout_rgs,
            col_roles,
            seen: BTreeSet::new(),
            seen_field_ips: BTreeMap::new(),
            seen_groups: BTreeSet::new(),
            seen_pivots: BTreeSet::new(),
            saw_overview: false,
            empty_overview: true,
        }
    }

    /// `None` skips the row group; `Some(None)` reads all columns without a projection mask.
    fn projected_roots(
        &self,
        metadata: &ArrowReaderMetadata,
        rg_idx: usize,
    ) -> Option<Option<Vec<usize>>> {
        let rg_meta = metadata.metadata().row_group(rg_idx);
        let num_rows = rg_meta.num_rows();
        if num_rows <= 0 {
            return None;
        }
        let pq_schema = metadata.parquet_schema();
        if !self.flat_schema || rg_meta.num_columns() != pq_schema.num_columns() {
            return Some(None);
        }
        let layout_mask = self
            .layout_rgs
            .as_ref()
            .and_then(|rgs| rgs.get(rg_idx))
            .and_then(|names| layout_rg_mask(names));
        let mut root_indices = Vec::new();
        for col_idx in 0..pq_schema.num_columns() {
            if let (Some((mask, shield_join)), Some(roles)) =
                (layout_mask, self.col_roles.as_deref())
            {
                let keep = match roles[col_idx] {
                    ColRole::ShieldJoin => shield_join,
                    ColRole::Known(bit) => mask & bit != 0,
                    ColRole::Other => true,
                };
                if !keep {
                    continue;
                }
            }
            let non_null = rg_meta
                .column(col_idx)
                .statistics()
                .and_then(|s| s.null_count_opt())
                .is_none_or(|nc| (nc as i64) < num_rows);
            if non_null {
                root_indices.push(col_idx);
            }
        }
        if root_indices.is_empty() {
            None
        } else {
            Some(Some(root_indices))
        }
    }

    fn finish(self, acc: &mut Acc, weight: u64) {
        acc.foreign |= !(self.is_v3 || self.is_v4);
        for field in self.seen {
            let entry = acc.fields.entry(field).or_default();
            entry.sources = entry.sources.saturating_add(weight);
        }
        for (field, complete) in self.seen_field_ips {
            let entry = acc.field_ip_sources.entry(field).or_insert(0);
            if complete {
                *entry = entry.saturating_add(weight);
            }
        }
        for (g, field) in self.seen_groups {
            let entry = acc.group_acc(g, &field);
            entry.sources = entry.sources.saturating_add(weight);
        }
        for pivot in self.seen_pivots {
            let entry = acc.pivots.entry(pivot).or_default();
            entry.sources = entry.sources.saturating_add(weight);
        }
        let source_exact = self.v4_exact || (self.is_v3 && self.saw_unsampled_v2);
        acc.weights_exact &= source_exact;
        if self.is_v4 {
            acc.min_sample_prob = acc.min_sample_prob.min(self.source_min_prob);
        }
        acc.sources = acc.sources.saturating_add(weight);
        if !self.saw_overview {
            acc.shield_join = None;
        }
        if self.saw_overview && self.empty_overview {
            acc.empty_sources = acc.empty_sources.saturating_add(weight);
        }
    }
}

/// What a bundle build folds sources into: request summaries ([`Acc`]), CMCD summaries
/// ([`cmcd_summary::BundleAcc`]), or RUM summaries ([`rum_summary::BundleAcc`]). Folding a source
/// then pruning must give the same state whether or not the build was resumed from a partial.
pub(super) trait Fold: Sized {
    fn fresh(unit: Unit) -> Self;
    fn supports_tree_fold() -> bool {
        false
    }
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String>;
    fn fold_source_ranged(
        &mut self,
        _size: u64,
        _fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
        _can_fetch: &dyn Fn(u32) -> bool,
        _max_fresh_calls: u32,
    ) -> Result<super::range_read::Ranged<()>, String> {
        Err("cdn_range_unavailable".into())
    }
    /// The empty state of a tree-fold node whose sources follow others of its hour.
    fn fresh_after(unit: Unit) -> Self {
        Self::fresh(unit)
    }
    /// Whether this accumulator matches the `starts_after` position required to retain a
    /// tree-fold node for reuse in the enclosing hour bundle.
    fn starts_after_matches(&self, _starts_after: bool) -> bool {
        true
    }
    /// Merges the packed partial of the sources after this state's, for [`Self::supports_tree_fold`].
    fn absorb_packed(&mut self, _objects: Vec<Vec<u8>>) -> Result<(), String> {
        Err("partial_unreadable".into())
    }
    fn prune_state(&mut self);
    fn set_hist_repack_mode(&mut self, _defer_repack: bool, _memory_pressure: bool) {}
    /// A raw partial, starting with [`PARTIAL_MAGIC`].
    fn encode(&self) -> Result<Vec<u8>, String>;
    fn decode(raw: &[u8], unit: Unit) -> Result<Self, String>;
    fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        pack_partial_owned(self.encode()?, limit)
    }
    fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        self.encode_packed_ref(limit)
    }
    fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
        Self::decode(&unpack_partial(&objects)?, unit)
    }
    /// Whether an hour's bundle also depends on the end of the hour before.
    const JOINS_HOURS: bool = false;
    /// Whether the hour's first requests may belong with the last ones of the hour before.
    fn needs_previous_hour(&mut self) -> bool {
        false
    }
    /// Joins those to the hour before's [`Self::hour_end`].
    fn join_previous_hour(&mut self, _hour_end: &[u8]) {}
    /// What the next hour's bundle needs of this whole hour, which ends at `end_s`.
    fn hour_end(&self, _end_s: i64) -> Option<Vec<u8>> {
        None
    }
    fn finish(self, start: i64, unit: Unit) -> Result<Vec<u8>, String>;
    /// What a partial's bytes mean; it names the partial (see [`partial_fp`]).
    fn layout() -> String;
}

impl Fold for Acc {
    fn fresh(unit: Unit) -> Self {
        Acc::new(unit)
    }
    fn supports_tree_fold() -> bool {
        true
    }
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        self.fold(bytes, 1)
    }
    fn fold_source_ranged(
        &mut self,
        size: u64,
        fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
        can_fetch: &dyn Fn(u32) -> bool,
        max_fresh_calls: u32,
    ) -> Result<super::range_read::Ranged<()>, String> {
        self.fold_ranged(size, 1, fetch, can_fetch, max_fresh_calls)
    }
    fn fresh_after(unit: Unit) -> Self {
        let mut acc = Acc::new(unit);
        if let Some(join) = &mut acc.shield_join {
            *join = ShieldJoin::following();
        }
        acc
    }
    fn starts_after_matches(&self, starts_after: bool) -> bool {
        self.shield_join
            .as_ref()
            .is_none_or(|join| join.follows == starts_after)
    }
    fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
        Acc::absorb_packed(self, objects)
    }
    fn prune_state(&mut self) {
        self.prune()
    }
    fn set_hist_repack_mode(&mut self, defer_repack: bool, memory_pressure: bool) {
        self.defer_hist_repack = defer_repack;
        self.hist_memory_pressure = memory_pressure;
    }
    fn encode(&self) -> Result<Vec<u8>, String> {
        Ok(self.encode_partial())
    }
    fn decode(raw: &[u8], unit: Unit) -> Result<Self, String> {
        Acc::decode_partial(raw, unit)
    }
    fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        Acc::encode_packed_ref(self, limit)
    }
    fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        Acc::encode_packed_owned(self, limit)
    }
    fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
        Acc::decode_packed_partial(objects, unit)
    }
    const JOINS_HOURS: bool = true;
    fn needs_previous_hour(&mut self) -> bool {
        if self.sources == 0 || self.foreign {
            return false;
        }
        self.with_join(|join, routes| join.finish(routes).is_some() && !join.early.is_empty())
            .unwrap_or(false)
    }
    fn join_previous_hour(&mut self, hour_end: &[u8]) {
        self.with_join(|join, routes| join.join_previous(hour_end, routes));
    }
    fn hour_end(&self, end_s: i64) -> Option<Vec<u8>> {
        let join = self.shield_join.as_ref()?;
        let routes = &self.groups[group_index("shield_routes")?];
        let shielded = join.lost || routes.get(PENDING_ROUTES).is_some_and(|r| r.total > 0.0);
        shielded.then(|| join.last_edges(end_s * 1000))?
    }
    fn finish(self, start: i64, unit: Unit) -> Result<Vec<u8>, String> {
        self.write(start, Some(unit), unit.label())
    }
    fn layout() -> String {
        let mut layout = format!("request:v{PARTIAL_VERSION}");
        layout.push_str("|catalog_plan:");
        layout.push_str(current_request_catalog_plan_id());
        for group in &GROUPS {
            layout.push_str(&format!("|{}:{}", group.name, u8::from(group.timed)));
            for (c, _) in group.cols {
                layout.push(',');
                layout.push_str(summary::COLS[*c as usize].0);
            }
        }
        layout
    }
}

/// A CMCD partial is [`PARTIAL_MAGIC`] then the bundle Parquet of its state, which folds back
/// to the same state. Every merged field is associative and commutative (with `dim_totals`
/// tracked as present-in-all plus sum across non-empty nodes, and `totals` as OR of `truncated`
/// plus max of `reqs`).
impl Fold for cmcd_summary::BundleAcc {
    fn fresh(_: Unit) -> Self {
        Self::default()
    }
    fn supports_tree_fold() -> bool {
        true
    }
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        self.fold(bytes)
    }
    fn fold_source_ranged(
        &mut self,
        size: u64,
        fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
        can_fetch: &dyn Fn(u32) -> bool,
        max_fresh_calls: u32,
    ) -> Result<super::range_read::Ranged<()>, String> {
        use super::range_read::{build_rg_plan, fold_planned_row_groups, read_footer, Ranged};
        let (metadata, data_end) =
            match read_footer(size, "cmcd_summary_unreadable", fetch, can_fetch)? {
                Ranged::Ok(pair) => pair,
                Ranged::Deferred => return Ok(Ranged::Deferred),
                Ranged::Vanished { mutated } => return Ok(Ranged::Vanished { mutated }),
            };
        let mut plans = Vec::with_capacity(metadata.metadata().num_row_groups());
        for rg_idx in 0..metadata.metadata().num_row_groups() {
            let rg_meta = metadata.metadata().row_group(rg_idx);
            if let Some(plan) = build_rg_plan(
                rg_idx,
                rg_meta,
                None,
                data_end,
                crate::ingest::storage::CDN_READ_LIMIT as u64,
                "cmcd_summary_unreadable",
                "summary_row_group_too_large",
            )? {
                plans.push(plan);
            }
        }
        let mut parsed = false;
        let mut seen_dims = BTreeMap::new();
        match fold_planned_row_groups(
            size,
            plans,
            fetch,
            can_fetch,
            max_fresh_calls,
            |reader, plan| {
                if !parsed {
                    self.parse_source_meta(
                        metadata.metadata().file_metadata().key_value_metadata(),
                    )?;
                    parsed = true;
                }
                self.fold_row_group_reader(reader, &metadata, plan.rg_idx, &mut seen_dims)
            },
        )? {
            Ranged::Ok(()) => {
                if !parsed {
                    self.parse_source_meta(
                        metadata.metadata().file_metadata().key_value_metadata(),
                    )?;
                }
                self.finish_source(seen_dims);
                Ok(Ranged::Ok(()))
            }
            Ranged::Deferred => Ok(Ranged::Deferred),
            Ranged::Vanished { mutated } => Ok(Ranged::Vanished { mutated }),
        }
    }
    fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
        let mut raw = unpack_partial(&objects)?;
        raw.drain(..PARTIAL_MAGIC.len());
        self.fold(raw)
    }
    fn prune_state(&mut self) {
        self.prune()
    }
    fn encode(&self) -> Result<Vec<u8>, String> {
        let mut raw = PARTIAL_MAGIC.to_vec();
        raw.extend(self.write()?);
        Ok(raw)
    }
    fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
        let body = raw
            .strip_prefix(PARTIAL_MAGIC.as_slice())
            .ok_or("partial_unreadable")?;
        let mut acc = Self::default();
        acc.fold(body.to_vec())?;
        Ok(acc)
    }
    fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
        self.write()
    }
    /// The partial is bundle Parquet that folds by column name.
    fn layout() -> String {
        "cmcd:v1".into()
    }
}

/// A RUM partial is [`PARTIAL_MAGIC`] then the bundle Parquet of its state, which folds back
/// to the same state.
impl Fold for rum_summary::BundleAcc {
    fn fresh(_: Unit) -> Self {
        Self::default()
    }
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        self.fold(bytes)
    }
    fn fold_source_ranged(
        &mut self,
        size: u64,
        fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
        can_fetch: &dyn Fn(u32) -> bool,
        max_fresh_calls: u32,
    ) -> Result<super::range_read::Ranged<()>, String> {
        use super::range_read::{build_rg_plan, fold_planned_row_groups, read_footer, Ranged};
        let (metadata, data_end) =
            match read_footer(size, "rum_summary_unreadable", fetch, can_fetch)? {
                Ranged::Ok(pair) => pair,
                Ranged::Deferred => return Ok(Ranged::Deferred),
                Ranged::Vanished { mutated } => return Ok(Ranged::Vanished { mutated }),
            };
        let mut plans = Vec::with_capacity(metadata.metadata().num_row_groups());
        for rg_idx in 0..metadata.metadata().num_row_groups() {
            let rg_meta = metadata.metadata().row_group(rg_idx);
            if let Some(plan) = build_rg_plan(
                rg_idx,
                rg_meta,
                None,
                data_end,
                crate::ingest::storage::CDN_READ_LIMIT as u64,
                "rum_summary_unreadable",
                "summary_row_group_too_large",
            )? {
                plans.push(plan);
            }
        }
        let mut meta_flags = None;
        match fold_planned_row_groups(
            size,
            plans,
            fetch,
            can_fetch,
            max_fresh_calls,
            |reader, plan| {
                let (is_v1, weighted_kv) = match meta_flags {
                    Some(flags) => flags,
                    None => {
                        let flags = self.parse_source_meta(
                            metadata.metadata().file_metadata().key_value_metadata(),
                        )?;
                        meta_flags = Some(flags);
                        flags
                    }
                };
                self.fold_row_group_reader(reader, &metadata, plan.rg_idx, is_v1, weighted_kv)
            },
        )? {
            Ranged::Ok(()) => {
                if meta_flags.is_none() {
                    self.parse_source_meta(
                        metadata.metadata().file_metadata().key_value_metadata(),
                    )?;
                }
                Ok(Ranged::Ok(()))
            }
            Ranged::Deferred => Ok(Ranged::Deferred),
            Ranged::Vanished { mutated } => Ok(Ranged::Vanished { mutated }),
        }
    }
    fn prune_state(&mut self) {
        self.prune()
    }
    fn encode(&self) -> Result<Vec<u8>, String> {
        let mut raw = PARTIAL_MAGIC.to_vec();
        raw.extend(self.write()?);
        Ok(raw)
    }
    fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
        let body = raw
            .strip_prefix(PARTIAL_MAGIC.as_slice())
            .ok_or("partial_unreadable")?;
        let mut acc = Self::default();
        acc.fold(body.to_vec())?;
        Ok(acc)
    }
    fn finish(mut self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
        self.prune();
        self.write()
    }
    /// The partial is bundle Parquet that folds by column name.
    fn layout() -> String {
        "rum:v2".into()
    }
}

#[cfg(test)]
mod layout_tests {
    use super::*;

    const BASE_COLUMNS: &[&str] = &["bundle", "bucket", "field", "value", "truncated"];

    struct Spec<'a> {
        name: &'a str,
        groups: &'a [&'a str],
        columns: &'a [&'a str],
        only: &'a [(&'a str, &'a [&'a str])],
    }

    fn make_hist(seed: i64) -> Hist {
        let mut h = Hist::default();
        for k in 0..8 {
            h.add(1_000 + seed * 17 + k * 250);
        }
        h
    }

    fn make_hll(seed: i64, n: usize) -> Hll {
        let mut h = Hll::default();
        for k in 0..n {
            h.add_hash(summary::hll_hash(&format!("ip-{seed}-{k}")));
        }
        h
    }

    fn make_cells(cols: &[(C, Op)], seed: i64) -> Vec<Cell> {
        cols.iter()
            .enumerate()
            .map(|(idx, (c, op))| match (summary::COLS[*c as usize].1, *op) {
                (Ty::Bin, MergeHll) => Cell::Sketch(Box::new(make_hll(seed + idx as i64, 16))),
                (Ty::Bin, Merge) => Cell::H(Box::new(make_hist(seed + idx as i64))),
                (Ty::Bin, _) => Cell::Null,
                (Ty::I64 | Ty::Ts, _) => Cell::I(100 + seed + idx as i64),
                (Ty::F64, _) => Cell::F(1.5 + seed as f64 * 0.25),
                (Ty::Utf8, _) => Cell::S(format!("v-{seed}-{idx}")),
                (Ty::Bool, _) => Cell::Null,
            })
            .collect()
    }

    fn fill_group(
        acc: &mut Acc,
        group_name: &str,
        field: &str,
        count: usize,
        buckets: usize,
        base_bucket: i64,
    ) {
        let idx = group_index(group_name).expect("group exists");
        let group = &GROUPS[idx];
        let gacc = acc.group_acc(idx, field);
        gacc.sources = 1;
        gacc.total = count as f64;
        for i in 0..count {
            if group.timed {
                let mut rows = BTreeMap::new();
                for b in 0..buckets {
                    rows.insert(
                        base_bucket + b as i64 * 300_000,
                        make_cells(group.cols, (idx * 1000 + i + b) as i64),
                    );
                }
                gacc.values
                    .timed_mut()
                    .insert(format!("{field}-{i:04}"), rows);
            } else {
                gacc.values.untimed_mut().insert(
                    format!("{field}-{i:04}"),
                    make_cells(group.cols, (idx * 1000 + i) as i64),
                );
            }
        }
    }

    fn synthetic_full_acc() -> Acc {
        let start = 1_800_000_000_i64;
        let base_ms = start * 1000;
        let mut acc = Acc::new(Unit::Hour);
        acc.sources = 1;
        acc.overview.insert(
            start / 3600 * 3_600_000,
            (make_cells(OV_COLS, 1), make_hll(1, 32), false),
        );
        for m in 0..12_i64 {
            acc.minutes
                .insert(base_ms + m * 60_000, make_cells(TS_COLS, m));
        }
        let mut url_vals = FastMap::default();
        for i in 0..200_i64 {
            url_vals.insert(
                format!("/path/{i:04}"),
                FieldVal {
                    count: (500 - i) as f64,
                    ip_rows: 0.0,
                    sketch: None,
                    capped: false,
                },
            );
        }
        acc.fields.insert(
            "url".into(),
            FieldAcc {
                total: 50_000.0,
                truncated: false,
                values: url_vals,
                sources: 1,
                ..Default::default()
            },
        );
        let mut status_vals = FastMap::default();
        for s in [200, 301, 404, 500, 503] {
            status_vals.insert(
                s.to_string(),
                FieldVal {
                    count: 100.0,
                    ip_rows: 0.0,
                    sketch: None,
                    capped: false,
                },
            );
        }
        acc.fields.insert(
            "status".into(),
            FieldAcc {
                total: 500.0,
                truncated: false,
                values: status_vals,
                sources: 1,
                ..Default::default()
            },
        );
        let mut cipher_vals = FastMap::default();
        for i in 0..50_i64 {
            cipher_vals.insert(
                format!("cipher-{i:02}"),
                FieldVal {
                    count: (200 - i) as f64,
                    ip_rows: (200 - i) as f64,
                    sketch: Some(Box::new(make_hll(500 + i, 12))),
                    capped: false,
                },
            );
        }
        acc.fields.insert(
            "tls_ciphers_sha".into(),
            FieldAcc {
                total: 5_000.0,
                truncated: false,
                values: cipher_vals,
                sources: 1,
                ..Default::default()
            },
        );
        acc.field_ip_sources.insert("tls_ciphers_sha".into(), 1);
        for i in 0..100_i64 {
            acc.sessions.insert(
                (format!("198.51.100.{}", i % 250), Some(format!("ja4-{i}"))),
                make_cells(SESSION_COLS, i),
            );
        }

        fill_group(&mut acc, "dims", "country", 20, 1, base_ms);
        fill_group(&mut acc, "dims", "asn", 200, 1, base_ms);
        fill_group(&mut acc, "dims", "city", 100, 1, base_ms);
        fill_group(&mut acc, "dims", "pop", 30, 1, base_ms);
        fill_group(&mut acc, "dims", "proto", 3, 1, base_ms);
        fill_group(&mut acc, "series5", "overall", 1, 12, base_ms);
        fill_group(&mut acc, "series5", "asn", 60, 2, base_ms);
        fill_group(&mut acc, "series5", "origin", 1, 12, base_ms);
        fill_group(&mut acc, "series1", "origin", 1, 60, base_ms);
        fill_group(&mut acc, "bins", "req_header_size", 10, 12, base_ms);
        fill_group(&mut acc, "bins", "verified_bot", 3, 12, base_ms);
        fill_group(&mut acc, "bins", "conn_reuse", 5, 12, base_ms);
        fill_group(&mut acc, "assets", "asset", 8, 1, base_ms);
        fill_group(&mut acc, "assets", "asset_status", 100, 1, base_ms);
        fill_group(&mut acc, "transport", "overall", 1, 1, base_ms);
        fill_group(&mut acc, "transport", "proto", 3, 1, base_ms);
        fill_group(&mut acc, "transport", "connection", 2, 1, base_ms);
        fill_group(&mut acc, "origin", "overall", 1, 1, base_ms);
        fill_group(&mut acc, "origin", "edge", 20, 1, base_ms);
        fill_group(&mut acc, "origin", "pop", 20, 1, base_ms);
        fill_group(&mut acc, "urls", "url", 500, 1, base_ms);
        fill_group(&mut acc, "urls", "asn", 100, 1, base_ms);
        fill_group(&mut acc, "urls", "ttl_bucket", 10, 1, base_ms);
        fill_group(&mut acc, "quality", "overall", 1, 1, base_ms);
        fill_group(&mut acc, "quality", "asn", 200, 1, base_ms);
        fill_group(&mut acc, "quality", "region", 50, 1, base_ms);
        fill_group(&mut acc, "header_ip", "ip", 100, 1, base_ms);
        fill_group(&mut acc, "crawler_ua", "ua", 100, 1, base_ms);
        fill_group(&mut acc, "bot_ua", "ua", 100, 1, base_ms);
        fill_group(&mut acc, "tls_fp", "fp", 200, 1, base_ms);
        fill_group(&mut acc, "tls_fp", "fp_country", 200, 1, base_ms);
        fill_group(&mut acc, "value", "cache", 5, 12, base_ms);
        fill_group(&mut acc, "value", "waf_sig", 20, 3, base_ms);
        fill_group(&mut acc, "proxy", "sample", 200, 1, base_ms);
        fill_group(&mut acc, "ins_url", "url", 300, 1, base_ms);
        fill_group(&mut acc, "ins_url", "pcr", 100, 1, base_ms);
        fill_group(&mut acc, "ins_ip", "ip", 300, 1, base_ms);
        fill_group(&mut acc, "ins_ip", "ip_win", 200, 1, base_ms);
        fill_group(&mut acc, "asset_urls", "large", 200, 1, base_ms);
        fill_group(&mut acc, "asset_urls", "low_ttl", 100, 1, base_ms);
        fill_group(&mut acc, "ins_lat", "city", 100, 1, base_ms);
        fill_group(&mut acc, "ins_lat", "pop", 30, 1, base_ms);
        fill_group(&mut acc, "ins_lat", "server_region", 10, 1, base_ms);
        fill_group(&mut acc, "ins_lat", "metro_dr", 20, 1, base_ms);
        fill_group(&mut acc, "ins_lat", "asn_metro", 50, 1, base_ms);
        fill_group(&mut acc, "ins_asn", "asn", 200, 1, base_ms);
        fill_group(&mut acc, "ins_asn", "health", 100, 1, base_ms);
        fill_group(&mut acc, "ins_asn", "c_type_mix", 20, 1, base_ms);
        fill_group(&mut acc, "shield_routes", "route", 100, 1, base_ms);
        fill_group(&mut acc, "filtered_rollups", "status", 100, 1, base_ms);
        fill_group(&mut acc, "filtered_value", "status:cache", 10, 2, base_ms);
        fill_group(&mut acc, "filtered_net", "status:country", 20, 1, base_ms);
        fill_group(&mut acc, "filtered_net", "status:pop", 20, 1, base_ms);
        fill_group(
            &mut acc,
            "filtered_net",
            "status:t_connection",
            4,
            1,
            base_ms,
        );
        fill_group(
            &mut acc,
            "filtered_net_series",
            "status:overall",
            2,
            2,
            base_ms,
        );
        fill_group(
            &mut acc,
            "filtered_net_series",
            "status:city",
            10,
            2,
            base_ms,
        );
        fill_group(&mut acc, "filtered_origin", "status:overall", 4, 1, base_ms);
        fill_group(&mut acc, "filtered_origin", "status:edge", 6, 1, base_ms);
        fill_group(&mut acc, "filtered_origin", "status:pop", 20, 1, base_ms);
        fill_group(&mut acc, "filtered_origin", "status:oip", 10, 1, base_ms);
        fill_group(&mut acc, "filtered_origin", "status:url", 50, 1, base_ms);
        fill_group(&mut acc, "filtered_origin", "status:ost", 10, 1, base_ms);
        fill_group(
            &mut acc,
            "filtered_origin_series",
            "status:overall",
            2,
            2,
            base_ms,
        );
        fill_group(&mut acc, "filtered_perf", "status:url", 50, 1, base_ms);
        fill_group(&mut acc, "filtered_perf", "status:asn", 20, 1, base_ms);
        fill_group(
            &mut acc,
            "filtered_perf",
            "status:ttl_bucket",
            8,
            1,
            base_ms,
        );
        fill_group(&mut acc, "filtered_perf", "status:waterfall", 4, 1, base_ms);
        fill_group(
            &mut acc,
            "filtered_perf_series",
            "status:waterfall",
            2,
            2,
            base_ms,
        );
        fill_group(
            &mut acc,
            "filtered_sec",
            "status:overview_bw",
            4,
            1,
            base_ms,
        );
        fill_group(
            &mut acc,
            "filtered_sec",
            "status:req_header_size",
            24,
            1,
            base_ms,
        );
        fill_group(
            &mut acc,
            "filtered_sec",
            "status:conn_reuse",
            20,
            1,
            base_ms,
        );
        fill_group(&mut acc, "filtered_sec", "status:header_ip", 80, 1, base_ms);
        fill_group(&mut acc, "filtered_sec", "status:bot_ua", 100, 1, base_ms);
        fill_group(
            &mut acc,
            "filtered_sec",
            "status:tls_ciphers_sha_ip",
            40,
            1,
            base_ms,
        );
        fill_group(
            &mut acc,
            "filtered_sec",
            "status:tls_cipher_ip",
            16,
            1,
            base_ms,
        );
        fill_group(
            &mut acc,
            "filtered_sec",
            "status:ref_stem_ip",
            40,
            1,
            base_ms,
        );

        let src_idx = group_index("ins_source").unwrap();
        let src_fields = &mut acc.groups[src_idx];
        src_fields.insert(
            summary::SOURCE_CAPTURE_PROOF.into(),
            GroupAcc {
                sources: 1,
                ..Default::default()
            },
        );
        src_fields.insert(
            "!sampling:unsampled_v2".into(),
            GroupAcc {
                sources: 1,
                ..Default::default()
            },
        );
        for f in [
            "url",
            "status",
            "cache",
            "proto",
            "country",
            "asn",
            "city",
            "pop",
            "ottfb",
            "elapsed",
            "tcp_rtt",
            "ploss",
            "retrans",
            "cwnd",
            "rttvar",
            "delivery_rate",
            "transport",
            "oip",
            "ost",
            "ua",
        ] {
            src_fields.insert(
                f.into(),
                GroupAcc {
                    sources: 1,
                    ..Default::default()
                },
            );
        }
        for i in 0..300_i64 {
            acc.sample
                .push((i, base_ms + i * 1000, make_cells(SAMPLE_COLS, i)));
        }
        acc
    }

    fn footer_len(bytes: &[u8]) -> u32 {
        let len = bytes.len();
        u32::from_le_bytes(bytes[len - 8..len - 4].try_into().unwrap())
    }

    fn spec_stats(
        meta: &parquet::file::metadata::ParquetMetaData,
        rgs: &[Vec<String>],
        spec: &Spec<'_>,
    ) -> (Vec<usize>, i64, BTreeSet<String>) {
        let wanted: BTreeSet<&str> = spec
            .groups
            .iter()
            .copied()
            .filter(|g| *g != "dim_totals")
            .collect();
        let mut keep: Vec<usize> = rgs
            .iter()
            .enumerate()
            .filter(|(_, names)| names.iter().any(|n| wanted.contains(n.as_str())))
            .map(|(idx, _)| idx)
            .collect();
        if keep.is_empty() && !rgs.is_empty() {
            keep.push(0);
        }
        let mut kept_bytes = 0_i64;
        let mut dragged = BTreeSet::new();
        for &rg_idx in &keep {
            let rg_names = &rgs[rg_idx];
            for name in rg_names {
                if !wanted.contains(name.as_str()) {
                    dragged.insert(name.clone());
                }
            }
            let rg_cols: BTreeSet<&str> = BASE_COLUMNS
                .iter()
                .chain(spec.columns.iter())
                .copied()
                .filter(|col| match spec.only.iter().find(|(k, _)| k == col) {
                    Some((_, allowed)) => rg_names.iter().any(|n| allowed.contains(&n.as_str())),
                    None => true,
                })
                .collect();
            for col in meta.row_group(rg_idx).columns() {
                if rg_cols.contains(col.column_descr().name()) {
                    kept_bytes += col.compressed_size();
                }
            }
        }
        (keep, kept_bytes, dragged)
    }

    #[test]
    fn consumer_grouped_layout_isolates_specs_and_bounds_footer() {
        let acc = synthetic_full_acc();
        let bytes = acc.write(1_800_000_000, Some(Unit::Hour), "hour").unwrap();
        let footer = footer_len(&bytes);
        let pq = bytes::Bytes::from(bytes.clone());
        let meta = ArrowReaderMetadata::load(&pq, Default::default()).unwrap();
        let rgs = parse_layout_rgs(&meta).expect("flp_summary_layout");
        assert_eq!(rgs.len(), meta.metadata().num_row_groups());
        assert_eq!(rgs.len(), 22);
        assert!(
            footer < 256 * 1024,
            "footer {footer} exceeds 256 KiB FOOTER_PROBE_BYTES"
        );

        let mut seen_groups = BTreeSet::new();
        for names in &rgs {
            assert!(!names.is_empty());
            for name in names {
                assert!(
                    seen_groups.insert(name.as_str()),
                    "group {name} appears in multiple row groups"
                );
            }
        }
        let urls_rg = rgs
            .iter()
            .find(|names| names.iter().any(|n| n == "urls"))
            .expect("urls rg");
        assert_eq!(urls_rg, &vec!["urls".to_owned()]);
        let proxy_rg = rgs
            .iter()
            .find(|names| names.iter().any(|n| n == "proxy"))
            .expect("proxy rg");
        assert!(!proxy_rg.iter().any(|n| n == "sample"));
        let filtered_net_rg = rgs
            .iter()
            .find(|names| names.iter().any(|n| n == "filtered_net"))
            .expect("filtered_net rg");
        assert_eq!(
            filtered_net_rg,
            &vec!["filtered_net".to_owned(), "filtered_net_series".to_owned()]
        );
        let filtered_origin_rg = rgs
            .iter()
            .find(|names| names.iter().any(|n| n == "filtered_origin"))
            .expect("filtered_origin rg");
        assert_eq!(
            filtered_origin_rg,
            &vec![
                "filtered_origin".to_owned(),
                "filtered_origin_series".to_owned(),
            ]
        );
        let filtered_perf_rg = rgs
            .iter()
            .find(|names| names.iter().any(|n| n == "filtered_perf"))
            .expect("filtered_perf rg");
        assert_eq!(
            filtered_perf_rg,
            &vec![
                "filtered_perf".to_owned(),
                "filtered_perf_series".to_owned(),
            ]
        );
        let filtered_sec_rg = rgs
            .iter()
            .find(|names| names.iter().any(|n| n == "filtered_sec"))
            .expect("filtered_sec rg");
        assert_eq!(filtered_sec_rg, &vec!["filtered_sec".to_owned()]);
        assert_eq!(rgs.last(), Some(&vec!["series1".to_owned()]));

        let specs = [
            Spec {
                name: "/network",
                groups: &[
                    "dims",
                    "series5",
                    "quality",
                    "transport",
                    "sample",
                    "shield_routes",
                    "dim_totals",
                    "ins_source",
                ],
                columns: &[
                    "label",
                    "requests",
                    "count",
                    "status_5xx",
                    "cache_hits",
                    "miss_requests",
                    "cache_state_v2_requests",
                    "resp_bytes_sum",
                    "rtt_sum",
                    "rtt_count",
                    "ploss_sum",
                    "ploss_count",
                    "cwnd_sum",
                    "cwnd_count",
                    "rttvar_sum",
                    "rttvar_count",
                    "retrans_count",
                    "lat_sum",
                    "lon_sum",
                    "geo_count",
                    "delivery_rate_sum",
                    "delivery_rate_count",
                    "throughput_sum",
                    "throughput_count",
                    "ttfb_sum",
                    "sample_key",
                    "rtt_hist",
                    "ttfb_hist",
                    "overhead_hist",
                ],
                only: &[
                    ("label", &["dims", "series5", "quality"]),
                    (
                        "requests",
                        &["dims", "series5", "quality", "transport", "shield_routes"],
                    ),
                    ("count", &["transport"]),
                    ("status_5xx", &["dims", "series5", "transport"]),
                    ("cache_hits", &["dims"]),
                    ("miss_requests", &["dims"]),
                    ("cache_state_v2_requests", &["dims"]),
                    ("resp_bytes_sum", &["dims", "transport"]),
                    ("ploss_sum", &["dims", "series5", "quality", "transport"]),
                    ("ploss_count", &["dims", "series5", "quality", "transport"]),
                    ("cwnd_sum", &["dims", "transport"]),
                    ("cwnd_count", &["dims", "transport"]),
                    ("rttvar_sum", &["dims", "quality", "transport"]),
                    ("rttvar_count", &["dims", "quality", "transport"]),
                    ("retrans_count", &["dims", "transport"]),
                    ("lat_sum", &["series5"]),
                    ("lon_sum", &["series5"]),
                    ("geo_count", &["series5"]),
                    ("delivery_rate_sum", &["transport"]),
                    ("delivery_rate_count", &["transport"]),
                    ("throughput_sum", &["quality"]),
                    ("throughput_count", &["quality"]),
                    ("ttfb_sum", &["sample"]),
                    ("sample_key", &["sample"]),
                    ("rtt_hist", &["dims", "series5", "quality", "transport"]),
                    ("ttfb_hist", &["dims"]),
                    ("overhead_hist", &["shield_routes"]),
                ],
            },
            Spec {
                name: "/dashboard",
                groups: &[
                    "overview",
                    "time_series",
                    "field_totals",
                    "all_fields",
                    "dim_totals",
                    "ins_source",
                ],
                columns: &[
                    "count",
                    "requests",
                    "cache_state_v2_requests",
                    "status_4xx",
                    "status_5xx",
                    "hits",
                    "miss_requests",
                    "cache_total",
                    "resp_bytes_sum",
                    "ip_sketch",
                ],
                only: &[
                    ("ip_sketch", &["overview"]),
                    ("count", &["all_fields", "field_totals"]),
                    ("requests", &["overview", "time_series"]),
                    ("cache_state_v2_requests", &["overview", "time_series"]),
                    ("status_4xx", &["time_series"]),
                    ("status_5xx", &["time_series"]),
                    ("hits", &["time_series"]),
                    ("miss_requests", &["time_series"]),
                    ("cache_total", &["time_series"]),
                    ("resp_bytes_sum", &["time_series"]),
                ],
            },
            Spec {
                name: "/performance",
                groups: &[
                    "overview",
                    "urls",
                    "all_fields",
                    "field_totals",
                    "dim_totals",
                ],
                columns: &[
                    "count",
                    "requests",
                    "elapsed_sum",
                    "elapsed_count",
                    "elapsed_hist",
                    "waterfall_count",
                    "edge_processing_sum",
                    "origin_wait_sum",
                    "origin_download_sum",
                    "client_download_sum",
                    "waterfall_first_byte_count",
                    "waterfall_last_byte_count",
                    "cache_state_v2_requests",
                ],
                only: &[
                    ("count", &["all_fields"]),
                    ("requests", &["overview", "urls"]),
                    ("elapsed_sum", &["urls"]),
                    ("elapsed_count", &["urls"]),
                    ("elapsed_hist", &["urls"]),
                    ("waterfall_count", &["overview"]),
                    ("waterfall_first_byte_count", &["overview"]),
                    ("waterfall_last_byte_count", &["overview"]),
                    ("cache_state_v2_requests", &["overview", "urls"]),
                    ("edge_processing_sum", &["overview"]),
                    ("origin_wait_sum", &["overview"]),
                    ("origin_download_sum", &["overview"]),
                    ("client_download_sum", &["overview"]),
                ],
            },
            Spec {
                name: "/origin",
                groups: &[
                    "dims",
                    "all_fields",
                    "field_totals",
                    "origin",
                    "urls",
                    "dim_totals",
                    "ins_source",
                    "series5",
                ],
                columns: &[
                    "count",
                    "requests",
                    "ost_5xx_count",
                    "ost_total_count",
                    "lat_us_count",
                    "miss_requests",
                    "pass_requests",
                    "cache_state_v2_requests",
                    "ttfb_hist",
                    "ottfb_hist",
                    "ottlb_hist",
                    "overhead_hist",
                    "obytes_hist",
                ],
                only: &[
                    ("count", &["all_fields"]),
                    ("requests", &["dims", "origin", "urls", "series5"]),
                    ("ost_5xx_count", &["dims", "origin"]),
                    ("ost_total_count", &["dims", "origin"]),
                    ("lat_us_count", &["dims"]),
                    ("miss_requests", &["origin", "series5"]),
                    ("pass_requests", &["origin"]),
                    ("cache_state_v2_requests", &["origin", "urls", "series5"]),
                    ("ttfb_hist", &["dims", "origin", "urls", "series5"]),
                    ("ottfb_hist", &["dims"]),
                    ("ottlb_hist", &["origin"]),
                    ("overhead_hist", &["origin"]),
                    ("obytes_hist", &["origin"]),
                ],
            },
            Spec {
                name: "/insights",
                groups: &[
                    "dims",
                    "series5",
                    "all_fields",
                    "all_fields_ip",
                    "field_totals",
                    "field_ip_totals",
                    "dim_totals",
                    "ins_source",
                    "urls",
                    "ins_url",
                    "ins_ip",
                    "ins_lat",
                    "ins_asn",
                    "shield_routes",
                    "crawler_ua",
                ],
                columns: &[
                    "count",
                    "requests",
                    "errors",
                    "resp_bytes_sum",
                    "status_5xx",
                    "hit_requests",
                    "miss_requests",
                    "pass_requests",
                    "cache_state_v2_requests",
                    "ost_5xx_count",
                    "ost_total_count",
                    "ploss_sum",
                    "ploss_count",
                    "rttvar_sum",
                    "rttvar_count",
                    "retrans_sum",
                    "retrans_count",
                    "elapsed_sum",
                    "elapsed_count",
                    "elapsed_hist",
                    "overhead_hist",
                    "ip_sketch",
                    "auth_attempts",
                    "ip_total_reqs",
                    "auth_path_sketch",
                    "not_found_path_sketch",
                ],
                only: &[
                    (
                        "count",
                        &["all_fields", "field_totals", "ins_url", "ins_ip", "ins_asn"],
                    ),
                    (
                        "requests",
                        &[
                            "dims",
                            "series5",
                            "ins_url",
                            "ins_ip",
                            "ins_asn",
                            "shield_routes",
                            "crawler_ua",
                        ],
                    ),
                    ("errors", &["dims", "ins_ip", "ins_url"]),
                    ("resp_bytes_sum", &["dims", "crawler_ua"]),
                    ("status_5xx", &["ins_url"]),
                    ("hit_requests", &["ins_url"]),
                    ("miss_requests", &["ins_url"]),
                    ("pass_requests", &["ins_url"]),
                    ("cache_state_v2_requests", &["ins_url"]),
                    ("ost_5xx_count", &["dims"]),
                    ("ost_total_count", &["dims"]),
                    ("ploss_sum", &["ins_asn"]),
                    ("ploss_count", &["ins_asn"]),
                    ("rttvar_sum", &["ins_asn"]),
                    ("rttvar_count", &["ins_asn"]),
                    ("retrans_sum", &["ins_asn"]),
                    ("retrans_count", &["ins_asn"]),
                    ("elapsed_sum", &["ins_ip"]),
                    ("elapsed_count", &["urls", "ins_lat"]),
                    ("elapsed_hist", &["urls", "ins_lat", "ins_ip"]),
                    ("overhead_hist", &["shield_routes"]),
                    ("ip_sketch", &["all_fields_ip"]),
                    ("auth_attempts", &["ins_ip"]),
                    ("ip_total_reqs", &["ins_ip"]),
                    ("auth_path_sketch", &["ins_ip"]),
                    ("not_found_path_sketch", &["ins_ip"]),
                ],
            },
            Spec {
                name: "/assets",
                groups: &[
                    "overview",
                    "assets",
                    "all_fields",
                    "field_totals",
                    "dim_totals",
                    "ins_source",
                ],
                columns: &[
                    "requests",
                    "resp_bytes_sum",
                    "ttfb_sum",
                    "origin_wait_sum",
                    "origin_requests",
                ],
                only: &[],
            },
            Spec {
                name: "/fastly-value-tab",
                groups: &[
                    "overview",
                    "series5",
                    "all_fields",
                    "field_totals",
                    "dim_totals",
                    "value",
                    "ins_source",
                ],
                columns: &[
                    "count",
                    "requests",
                    "resp_bytes_sum",
                    "total_bandwidth_bytes",
                    "threats_blocked",
                    "cache_state_v2_requests",
                    "hit_elapsed_sum",
                    "hit_elapsed_count",
                    "miss_elapsed_sum",
                    "miss_elapsed_count",
                    "elapsed_sum",
                    "elapsed_count",
                    "io_in_sum",
                    "io_out_sum",
                    "ratio_sum",
                    "ratio_count",
                ],
                only: &[],
            },
            Spec {
                name: "/security",
                groups: &[
                    "overview",
                    "time_series",
                    "bins",
                    "dim_totals",
                    "field_totals",
                    "all_fields",
                ],
                columns: &["count", "requests"],
                only: &[
                    ("count", &["all_fields", "field_totals"]),
                    ("requests", &["overview", "time_series", "bins"]),
                ],
            },
            Spec {
                name: "/security-proxies",
                groups: &["proxy", "dim_totals", "field_totals"],
                columns: &[
                    "ip", "asn", "rtt_min", "tcp_rtt", "lat_sum", "lon_sum", "pop", "requests",
                ],
                only: &[],
            },
            Spec {
                name: "shielding-preflight",
                groups: &["series5", "dims", "dim_totals", "shield_routes"],
                columns: &[
                    "requests",
                    "rtt_count",
                    "ploss_count",
                    "cwnd_count",
                    "rttvar_count",
                    "retrans_count",
                    "overhead_hist",
                ],
                only: &[
                    ("overhead_hist", &["shield_routes"]),
                    ("rtt_count", &["dims"]),
                    ("ploss_count", &["dims"]),
                    ("cwnd_count", &["dims"]),
                    ("rttvar_count", &["dims"]),
                    ("retrans_count", &["dims"]),
                ],
            },
            Spec {
                name: "filtered-rollups",
                groups: &["filtered_rollups", "dim_totals"],
                columns: &[
                    "requests",
                    "hit_requests",
                    "miss_requests",
                    "pass_requests",
                    "error_requests",
                    "cache_state_v2_requests",
                    "resp_bytes_sum",
                ],
                only: &[],
            },
            Spec {
                name: "filtered-value",
                groups: &["filtered_value", "dim_totals"],
                columns: &[
                    "requests",
                    "cache_state_v2_requests",
                    "resp_bytes_sum",
                    "count",
                    "elapsed_sum",
                    "elapsed_count",
                ],
                only: &[],
            },
            Spec {
                name: "filtered-net",
                groups: &["filtered_net", "filtered_net_series", "dim_totals"],
                columns: &[
                    "requests",
                    "cache_state_v2_requests",
                    "count",
                    "status_5xx",
                    "cache_hits",
                    "miss_requests",
                    "resp_bytes_sum",
                    "rtt_sum",
                    "rtt_count",
                    "ploss_sum",
                    "ploss_count",
                    "cwnd_sum",
                    "cwnd_count",
                    "rttvar_sum",
                    "rttvar_count",
                    "retrans_count",
                    "delivery_rate_sum",
                    "delivery_rate_count",
                    "throughput_sum",
                    "throughput_count",
                    "lat_sum",
                    "lon_sum",
                    "geo_count",
                    "label",
                    "rtt_hist",
                    "ttfb_hist",
                ],
                only: &[],
            },
            Spec {
                name: "filtered-origin",
                groups: &["filtered_origin", "filtered_origin_series", "dim_totals"],
                columns: &[
                    "requests",
                    "cache_state_v2_requests",
                    "miss_requests",
                    "pass_requests",
                    "ost_5xx_count",
                    "ost_total_count",
                    "count",
                    "ttfb_hist",
                    "ottlb_hist",
                    "overhead_hist",
                    "obytes_hist",
                ],
                only: &[],
            },
            Spec {
                name: "filtered-perf",
                groups: &["filtered_perf", "filtered_perf_series", "dim_totals"],
                columns: &[
                    "requests",
                    "cache_state_v2_requests",
                    "elapsed_sum",
                    "elapsed_count",
                    "elapsed_hist",
                    "waterfall_count",
                    "waterfall_first_byte_count",
                    "waterfall_last_byte_count",
                    "edge_processing_sum",
                    "origin_wait_sum",
                    "origin_download_sum",
                    "client_download_sum",
                ],
                only: &[],
            },
            Spec {
                name: "filtered-sec",
                groups: &["filtered_sec", "dim_totals"],
                columns: &[
                    "requests",
                    "count",
                    "resp_bytes_sum",
                    "total_bandwidth_bytes",
                    "value_max",
                    "ip_sketch",
                ],
                only: &[],
            },
        ];

        for spec in &specs {
            let (_keep, _kept_bytes, dragged) = spec_stats(meta.metadata(), &rgs, spec);
            match spec.name {
                "/network"
                | "/origin"
                | "/insights"
                | "shielding-preflight"
                | "filtered-rollups"
                | "filtered-value"
                | "filtered-net"
                | "filtered-origin"
                | "filtered-perf"
                | "filtered-sec" => {
                    for forbidden in [
                        "origin",
                        "bins",
                        "assets",
                        "transport",
                        "quality",
                        "sample",
                        "header_ip",
                        "bot_ua",
                        "tls_fp",
                        "proxy",
                        "value",
                        "crawler_ua",
                        "ins_url",
                        "ins_ip",
                        "ins_lat",
                        "ins_asn",
                        "shield_routes",
                        "filtered_rollups",
                        "filtered_value",
                        "filtered_net",
                        "filtered_net_series",
                        "filtered_origin",
                        "filtered_origin_series",
                        "filtered_perf",
                        "filtered_perf_series",
                        "filtered_sec",
                        "asset_urls",
                    ] {
                        if !spec.groups.contains(&forbidden) {
                            assert!(
                                !dragged.contains(forbidden),
                                "{} dragged unwanted group {forbidden}: {dragged:?}",
                                spec.name
                            );
                        }
                    }
                }
                "/dashboard" => {
                    assert_eq!(
                        dragged,
                        BTreeSet::from(["all_fields_ip".to_owned(), "field_ip_totals".to_owned()])
                    );
                }
                "/assets" => {
                    assert_eq!(
                        dragged,
                        BTreeSet::from([
                            "all_fields_ip".to_owned(),
                            "bins".to_owned(),
                            "field_ip_totals".to_owned(),
                            "time_series".to_owned(),
                        ])
                    );
                }
                "/fastly-value-tab" => {
                    assert_eq!(
                        dragged,
                        BTreeSet::from([
                            "all_fields_ip".to_owned(),
                            "field_ip_totals".to_owned(),
                            "time_series".to_owned(),
                        ])
                    );
                }
                "/security" => {
                    assert_eq!(
                        dragged,
                        BTreeSet::from([
                            "all_fields_ip".to_owned(),
                            "assets".to_owned(),
                            "field_ip_totals".to_owned(),
                        ])
                    );
                }
                "/security-proxies" => {
                    assert_eq!(
                        dragged,
                        BTreeSet::from([
                            "all_fields".to_owned(),
                            "all_fields_ip".to_owned(),
                            "bot_ua".to_owned(),
                            "field_ip_totals".to_owned(),
                            "header_ip".to_owned(),
                            "tls_fp".to_owned(),
                        ])
                    );
                }
                "/performance" => {
                    assert_eq!(
                        dragged,
                        BTreeSet::from([
                            "all_fields_ip".to_owned(),
                            "field_ip_totals".to_owned(),
                            "time_series".to_owned(),
                        ])
                    );
                }
                _ => {}
            }
        }
        let rg_index_of = |group: &str| {
            rgs.iter()
                .position(|names| names.iter().any(|n| n == group))
                .unwrap_or_else(|| panic!("missing group {group}"))
        };
        let contiguous_runs = |spec_name: &str| {
            let spec = specs
                .iter()
                .find(|s| s.name == spec_name)
                .unwrap_or_else(|| panic!("missing spec {spec_name}"));
            let mut idxs: Vec<usize> = spec
                .groups
                .iter()
                .filter(|&&g| g != "dim_totals")
                .map(|&g| rg_index_of(g))
                .collect();
            idxs.sort_unstable();
            idxs.dedup();
            idxs.windows(2).filter(|w| w[1] > w[0] + 1).count() + 1
        };
        assert_eq!(rg_index_of("origin"), rg_index_of("urls") + 1);
        assert_eq!(rg_index_of("series5"), rg_index_of("origin") + 1);
        assert_eq!(rg_index_of("dims"), rg_index_of("series5") + 1);
        assert_eq!(rg_index_of("shield_routes"), rg_index_of("dims") + 1);
        assert_eq!(rg_index_of("transport"), rg_index_of("shield_routes") + 1);
        assert_eq!(rg_index_of("series1"), rg_index_of("asset_urls") + 1);
        assert_eq!(rg_index_of("ins_source"), rg_index_of("all_fields") + 1);
        assert_eq!(rg_index_of("urls"), rg_index_of("ins_source") + 1);
        assert_eq!(contiguous_runs("/origin"), 1);
        assert_eq!(contiguous_runs("/network"), 2);
        assert_eq!(contiguous_runs("/performance"), 2);
        assert_eq!(contiguous_runs("/insights"), 3);
        assert_eq!(contiguous_runs("/dashboard"), 1);
        assert_eq!(contiguous_runs("/assets"), 1);
        assert_eq!(contiguous_runs("/fastly-value-tab"), 3);
        assert_eq!(contiguous_runs("/security"), 1);
        assert_eq!(contiguous_runs("shielding-preflight"), 1);
        assert_eq!(contiguous_runs("filtered-origin"), 1);
        assert_eq!(contiguous_runs("filtered-perf"), 1);
        assert_eq!(contiguous_runs("filtered-sec"), 1);
    }

    #[test]
    fn retain_header_ip_per_status_returns_false_under_cap_and_preserves_ties() {
        let mut map = FastMap::default();
        let row = |max_h: i64| {
            let mut cells = vec![Cell::Null; FILTERED_SEC_COLS.len()];
            cells[FILTERED_SEC_VALUE_MAX_IDX] = Cell::I(max_h);
            cells
        };
        map.insert(r#"["200","198.51.100.1"]"#.to_owned(), row(100));
        map.insert(r#"["200","198.51.100.2"]"#.to_owned(), row(100));
        assert!(!GroupAcc::retain_header_ip_per_status(&mut map, 2));
        assert_eq!(map.len(), 2);

        map.insert(r#"["200","198.51.100.3"]"#.to_owned(), row(200));
        map.insert(r#"["404","203.0.113.1"]"#.to_owned(), row(50));
        assert!(GroupAcc::retain_header_ip_per_status(&mut map, 2));
        assert_eq!(map.len(), 3);
        assert!(map.contains_key(r#"["200","198.51.100.3"]"#));
        assert!(map.contains_key(r#"["200","198.51.100.1"]"#));
        assert!(map.contains_key(r#"["404","203.0.113.1"]"#));
    }

    #[test]
    fn group_sections_cover_all_groups_once() {
        let mut seen = BTreeSet::new();
        for section in GROUP_SECTIONS {
            assert!(!section.is_empty(), "empty section in GROUP_SECTIONS");
            for name in *section {
                assert!(
                    seen.insert(*name),
                    "duplicate group {name} in GROUP_SECTIONS"
                );
            }
        }
        let mut expected: BTreeSet<&str> = GROUPS.iter().map(|g| g.name).collect();
        expected.insert("sample");
        assert_eq!(seen, expected);
    }

    fn read_ins_source_meta(bytes: &[u8]) -> Option<Vec<String>> {
        let pq = bytes::Bytes::from(bytes.to_vec());
        let meta = ArrowReaderMetadata::load(&pq, Default::default()).unwrap();
        let raw = meta
            .metadata()
            .file_metadata()
            .key_value_metadata()?
            .iter()
            .find(|kv| kv.key == "flp_ins_source")?
            .value
            .as_deref()?;
        let val: serde_json::Value = serde_json::from_str(raw).unwrap();
        assert_eq!(val["v"].as_u64(), Some(1));
        Some(
            val["f"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect(),
        )
    }

    fn read_ins_source_rows(bytes: &[u8]) -> Vec<String> {
        let pq = bytes::Bytes::from(bytes.to_vec());
        let meta = ArrowReaderMetadata::load(&pq, Default::default()).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(pq, meta)
            .build()
            .unwrap();
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let cols = Cols::new(&batch);
            for i in 0..batch.num_rows() {
                if cols.s(C::Bundle, i) == Some("dim_totals")
                    && cols.s(C::Value, i) == Some("ins_source")
                {
                    out.push(cols.s(C::FieldName, i).unwrap().to_owned());
                }
            }
        }
        out
    }

    fn raw_ins_source_kv_len(bytes: &[u8]) -> Option<usize> {
        let pq = bytes::Bytes::from(bytes.to_vec());
        let meta = ArrowReaderMetadata::load(&pq, Default::default()).unwrap();
        meta.metadata()
            .file_metadata()
            .key_value_metadata()?
            .iter()
            .find(|kv| kv.key == "flp_ins_source")
            .and_then(|kv| kv.value.as_ref().map(String::len))
    }

    #[test]
    fn ins_source_footer_metadata_matches_row_group_across_modes_and_merges() {
        let start = 1_800_000_000_i64;
        let src_idx = group_index("ins_source").unwrap();

        // 1. Full synthetic bundle with both SOURCE_CAPTURE_PROOF and !sampling:unsampled_v2.
        let full_bytes = synthetic_full_acc()
            .write(start, Some(Unit::Hour), "hour")
            .unwrap();
        let full_rows = read_ins_source_rows(&full_bytes);
        let full_meta = read_ins_source_meta(&full_bytes).expect("flp_ins_source present");
        assert_eq!(full_meta, full_rows);
        assert!(full_meta.contains(&summary::SOURCE_CAPTURE_PROOF.to_owned()));
        assert!(full_meta.contains(&"!sampling:unsampled_v2".to_owned()));
        assert!(full_meta.contains(&"url".to_owned()));
        let full_len = raw_ins_source_kv_len(&full_bytes).unwrap();
        assert!(full_len <= 16 * 1024);

        // 2. !sampling:unsampled_v2 only (without SOURCE_CAPTURE_PROOF) preserves field claims.
        let mut unsampled_only = Acc::new(Unit::Hour);
        unsampled_only.sources = 1;
        for f in ["!sampling:unsampled_v2", "!status:positive_v1", "method"] {
            unsampled_only.groups[src_idx].insert(
                f.into(),
                GroupAcc {
                    sources: 1,
                    ..Default::default()
                },
            );
        }
        let unsampled_bytes = unsampled_only
            .write(start, Some(Unit::Hour), "hour")
            .unwrap();
        assert_eq!(
            read_ins_source_meta(&unsampled_bytes),
            Some(vec![
                "!sampling:unsampled_v2".to_owned(),
                "!status:positive_v1".to_owned(),
                "method".to_owned(),
            ])
        );
        assert_eq!(
            read_ins_source_meta(&unsampled_bytes).unwrap(),
            read_ins_source_rows(&unsampled_bytes)
        );

        // 3. SOURCE_CAPTURE_PROOF only (without !sampling:unsampled_v2) preserves field claims.
        let mut capture_only = Acc::new(Unit::Hour);
        capture_only.sources = 1;
        for f in [summary::SOURCE_CAPTURE_PROOF, "status", "url"] {
            capture_only.groups[src_idx].insert(
                f.into(),
                GroupAcc {
                    sources: 1,
                    ..Default::default()
                },
            );
        }
        let capture_bytes = capture_only.write(start, Some(Unit::Hour), "hour").unwrap();
        assert_eq!(
            read_ins_source_meta(&capture_bytes),
            Some(vec![
                summary::SOURCE_CAPTURE_PROOF.to_owned(),
                "status".to_owned(),
                "url".to_owned(),
            ])
        );
        assert_eq!(
            read_ins_source_meta(&capture_bytes).unwrap(),
            read_ins_source_rows(&capture_bytes)
        );

        // 4. Neither proof strips non-`!` field claims from both footer and row group.
        let mut uncertified = Acc::new(Unit::Hour);
        uncertified.sources = 1;
        for f in ["!prid:none_v1", "method", "status"] {
            uncertified.groups[src_idx].insert(
                f.into(),
                GroupAcc {
                    sources: 1,
                    ..Default::default()
                },
            );
        }
        let uncertified_bytes = uncertified.write(start, Some(Unit::Hour), "hour").unwrap();
        assert_eq!(
            read_ins_source_meta(&uncertified_bytes),
            Some(vec!["!prid:none_v1".to_owned()])
        );
        assert_eq!(
            read_ins_source_meta(&uncertified_bytes).unwrap(),
            read_ins_source_rows(&uncertified_bytes)
        );

        // 5. Merge + day_bundle + tree-fold preserve exact intersection.
        let mut left = Acc::new(Unit::Hour);
        left.fold(full_bytes.clone(), 1).unwrap();
        let mut right = Acc::new(Unit::Hour);
        right.fold(capture_bytes.clone(), 1).unwrap();
        let left_packed = left.encode_packed_ref(128).unwrap();
        let right_packed = right.encode_packed_ref(128).unwrap();

        let linear_hour = merge(&[&full_bytes, &capture_bytes], start, Unit::Hour).unwrap();
        let mut tree = Acc::fresh(Unit::Hour);
        tree.absorb_packed(left_packed).unwrap();
        tree.absorb_packed(right_packed).unwrap();
        let tree_hour = tree.finish(start, Unit::Hour).unwrap();
        let day = merge(
            &[&linear_hour, &tree_hour],
            start - start % crate::ingest::bundle::keys::DAY_S,
            Unit::Day,
        )
        .unwrap();
        let expected_intersection = vec![
            summary::SOURCE_CAPTURE_PROOF.to_owned(),
            "status".to_owned(),
            "url".to_owned(),
        ];
        for bytes in [&linear_hour, &tree_hour, &day] {
            assert_eq!(
                read_ins_source_meta(bytes).as_deref(),
                Some(expected_intersection.as_slice())
            );
            assert_eq!(read_ins_source_rows(bytes), expected_intersection);
        }

        // 6. Oversized ins_source omits footer metadata cleanly while keeping row group.
        let mut oversized = Acc::new(Unit::Hour);
        oversized.sources = 1;
        oversized.groups[src_idx].insert(
            summary::SOURCE_CAPTURE_PROOF.into(),
            GroupAcc {
                sources: 1,
                ..Default::default()
            },
        );
        for i in 0..700 {
            oversized.groups[src_idx].insert(
                format!("very_long_synthetic_source_field_name_{i:04}"),
                GroupAcc {
                    sources: 1,
                    ..Default::default()
                },
            );
        }
        let oversized_bytes = oversized.write(start, Some(Unit::Hour), "hour").unwrap();
        assert_eq!(raw_ins_source_kv_len(&oversized_bytes), None);
        assert!(read_ins_source_rows(&oversized_bytes).len() == 701);

        // 7. Truncated or non-zero total omits footer metadata cleanly while keeping row group.
        let mut truncated_acc = Acc::new(Unit::Hour);
        truncated_acc.sources = 1;
        truncated_acc.groups[src_idx].insert(
            "!prid:none_v1".into(),
            GroupAcc {
                sources: 1,
                truncated: true,
                ..Default::default()
            },
        );
        let truncated_bytes = truncated_acc
            .write(start, Some(Unit::Hour), "hour")
            .unwrap();
        assert_eq!(raw_ins_source_kv_len(&truncated_bytes), None);
        assert_eq!(
            read_ins_source_rows(&truncated_bytes),
            vec!["!prid:none_v1".to_owned()]
        );

        let mut nonzero_acc = Acc::new(Unit::Hour);
        nonzero_acc.sources = 1;
        nonzero_acc.groups[src_idx].insert(
            "!prid:none_v1".into(),
            GroupAcc {
                sources: 1,
                total: 5.0,
                ..Default::default()
            },
        );
        let nonzero_bytes = nonzero_acc.write(start, Some(Unit::Hour), "hour").unwrap();
        assert_eq!(raw_ins_source_kv_len(&nonzero_bytes), None);
        assert_eq!(
            read_ins_source_rows(&nonzero_bytes),
            vec!["!prid:none_v1".to_owned()]
        );
    }

    #[test]
    fn extract_summary_index_matches_parquet_footer_and_enforces_size_cap() {
        let start = 1_800_000_000i64;
        let mut acc = Acc::new(Unit::Hour);
        acc.sources = 1;
        let src_idx = group_index("ins_source").unwrap();
        acc.groups[src_idx].insert(
            "!sampling:unsampled_v2".into(),
            GroupAcc {
                sources: 1,
                total: 0.0,
                ..Default::default()
            },
        );
        let url_idx = group_index("urls").unwrap();
        acc.groups[url_idx].insert(
            "/index.html".into(),
            GroupAcc {
                sources: 1,
                total: 3.0,
                ..Default::default()
            },
        );
        let bytes = acc.write(start, Some(Unit::Hour), "hour").unwrap();
        let idx = extract_summary_index(&bytes).expect("summary_index emitted");
        let pq = bytes::Bytes::from(bytes.clone());
        let meta = ArrowReaderMetadata::load(&pq, Default::default()).unwrap();
        let expected_footer_len =
            u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as u64;
        let data_end = bytes.len() as u64 - expected_footer_len - 8;
        assert_eq!(idx.footer_len, expected_footer_len);
        assert_eq!(idx.rg, parse_layout_rgs(&meta).unwrap());
        assert_eq!(idx.rg_bytes.len(), meta.metadata().num_row_groups());
        for (i, &(lo, hi)) in idx.rg_bytes.iter().enumerate() {
            let rg_meta = meta.metadata().row_group(i);
            let mut want_lo = u64::MAX;
            let mut want_hi = 0u64;
            for c in 0..rg_meta.num_columns() {
                let (s, l) = rg_meta.column(c).byte_range();
                if l > 0 {
                    want_lo = want_lo.min(s);
                    want_hi = want_hi.max(s + l);
                }
            }
            assert_eq!((lo, hi), (want_lo, want_hi));
            assert!(lo >= 4 && lo < hi && hi <= data_end);
        }
        assert_eq!(idx.ins_source, Some(vec!["!sampling:unsampled_v2".into()]));
        assert!(idx.is_valid_for(bytes.len() as u64));
        assert!(serde_json::to_vec(&idx).unwrap().len() <= 4096);

        let cmcd_bytes = cmcd_summary::BundleAcc::default().write().unwrap();
        assert_eq!(extract_summary_index(&cmcd_bytes), None);

        // Large flp_ins_source drops ins_source from summary_index while keeping footer_len/rg/rg_bytes.
        let mut big_acc = Acc::new(Unit::Hour);
        big_acc.sources = 1;
        big_acc.groups[src_idx].insert(
            summary::SOURCE_CAPTURE_PROOF.into(),
            GroupAcc {
                sources: 1,
                total: 0.0,
                ..Default::default()
            },
        );
        for i in 0..160 {
            big_acc.groups[src_idx].insert(
                format!("very_long_dimension_field_name_for_cap_{i:03}"),
                GroupAcc {
                    sources: 1,
                    total: 0.0,
                    ..Default::default()
                },
            );
        }
        let big_bytes = big_acc.write(start, Some(Unit::Hour), "hour").unwrap();
        assert!(raw_ins_source_kv_len(&big_bytes).is_some_and(|n| n > 4096));
        let big_idx = extract_summary_index(&big_bytes).expect("summary_index without ins_source");
        assert_eq!(big_idx.ins_source, None);
        assert!(big_idx.is_valid_for(big_bytes.len() as u64));
        assert!(serde_json::to_vec(&big_idx).unwrap().len() <= 4096);

        assert_eq!(extract_summary_index(b"PAR1bad"), None);
    }

    #[test]
    fn extract_summary_index_emits_large_column_spans_matching_parquet_footer() {
        let start = 1_800_000_000i64;
        let mut acc = Acc::new(Unit::Hour);
        acc.sources = 1;
        let bucket = start * 1000;
        let make_hist = |seed: usize| {
            let mut h = Hist::default();
            for b in 0..200 {
                h.add((((seed + b * 37) % 1000) as i64) * 100);
            }
            h
        };
        for group_name in ["series5", "dims", "origin", "urls", "transport"] {
            let g_idx = group_index(group_name).unwrap();
            let field = if group_name == "dims" {
                "city"
            } else if group_name == "series5" {
                "overall"
            } else if group_name == "urls" {
                "url"
            } else {
                "origin"
            };
            let g_acc = acc.group_acc(g_idx, field);
            g_acc.sources = 1;
            for i in 0..120 {
                let key = format!("{group_name}-value-{i:04}");
                let mut cells = vec![Cell::Null; GROUPS[g_idx].cols.len()];
                for (c_idx, &(col, op)) in GROUPS[g_idx].cols.iter().enumerate() {
                    cells[c_idx] = match op {
                        Op::Merge => Cell::H(Box::new(make_hist(i * 17 + c_idx))),
                        Op::Sum => Cell::F((i + 1) as f64),
                        Op::Min => Cell::S(key.clone()),
                        _ => Cell::Null,
                    };
                    if matches!(col, C::Requests) {
                        cells[c_idx] = Cell::F((i + 1) as f64);
                    }
                }
                if GROUPS[g_idx].timed {
                    if let GroupRows::Timed(ref mut map) = g_acc.values {
                        map.entry(key)
                            .or_default()
                            .insert(bucket + (i as i64) * 300_000, cells);
                    }
                } else if let GroupRows::Untimed(ref mut map) = g_acc.values {
                    map.insert(key, cells);
                }
            }
        }
        let bytes = acc.write(start, Some(Unit::Hour), "hour").unwrap();
        let idx = extract_summary_index(&bytes).expect("summary_index emitted");
        let json_len = serde_json::to_vec(&idx).unwrap().len();
        assert!(json_len <= 4096, "summary_index json {json_len} > 4096");
        let cols = idx
            .cols
            .as_ref()
            .expect("cols emitted for large histograms");
        let rg_cols = idx.rg_cols.as_ref().expect("rg_cols emitted");
        assert_eq!(rg_cols.len(), idx.rg.len());
        let pq = bytes::Bytes::from(bytes.clone());
        let meta = ArrowReaderMetadata::load(&pq, Default::default()).unwrap();
        let mut total_entries = 0usize;
        for (rg_idx, entries) in rg_cols.iter().enumerate() {
            let rg_meta = meta.metadata().row_group(rg_idx);
            for &(col_id, s, e) in entries {
                total_entries += 1;
                let col_name = &cols[col_id];
                let pos = (0..rg_meta.num_columns())
                    .find(|&c| {
                        let p = rg_meta.column(c).column_descr().path().parts();
                        p.len() == 1 && p[0] == col_name.as_str()
                    })
                    .unwrap_or_else(|| panic!("missing col {col_name} in rg {rg_idx}"));
                let (want_s, want_len) = rg_meta.column(pos).byte_range();
                assert_eq!((s, e), (want_s, want_s + want_len));
            }
        }
        assert!(total_entries > 0);
        assert!(cols.iter().any(|c| c == "ttfb_hist"));
        assert!(cols.iter().any(|c| c == "ottlb_hist"));
        assert!(idx.is_valid_for(bytes.len() as u64));
        eprintln!(
            "summary_index bundle={}B footer={}B json={}B cols={} entries={}",
            bytes.len(),
            idx.footer_len,
            json_len,
            cols.len(),
            total_entries
        );
    }
}

#[cfg(test)]
mod cmcd_tree_fold_tests {
    use super::super::partial_io::is_partial_unreadable;
    use super::*;
    use crate::ingest::convert;
    use arrow_array::ArrayRef;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;

    #[derive(Debug, PartialEq)]
    enum CellVal {
        Null,
        Str(String),
        Bool(bool),
        I64(i64),
        F64(f64),
        Bin(Vec<u8>),
    }

    type RowKey = (String, Option<i64>, Option<String>);
    type DecodedRows = BTreeMap<RowKey, BTreeMap<String, CellVal>>;

    struct CmcdRow<'a> {
        ts_ms: i64,
        sid: Option<&'a str>,
        cid: &'a str,
        br: i64,
        tb: i64,
        bl: i64,
        bs: bool,
        mtp: i64,
        ot: &'a str,
        sf: &'a str,
        st: &'a str,
        su: bool,
        ttfb_ms: f64,
        geo_country: &'a str,
        client_asn: i64,
        as_name: Option<&'a str>,
    }

    fn cmcd_window(window_start_s: i64, rows: &[CmcdRow<'_>]) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                false,
            ),
            Field::new("cmcd_sid", DataType::Utf8, true),
            Field::new("cmcd_cid", DataType::Utf8, true),
            Field::new("cmcd_br", DataType::Int64, true),
            Field::new("cmcd_tb", DataType::Int64, true),
            Field::new("cmcd_bl", DataType::Int64, true),
            Field::new("cmcd_bs", DataType::Boolean, true),
            Field::new("cmcd_mtp", DataType::Int64, true),
            Field::new("cmcd_ot", DataType::Utf8, true),
            Field::new("cmcd_sf", DataType::Utf8, true),
            Field::new("cmcd_st", DataType::Utf8, true),
            Field::new("cmcd_su", DataType::Boolean, true),
            Field::new("ttfb_ms", DataType::Float64, true),
            Field::new("geo_country", DataType::Utf8, true),
            Field::new("client_asn", DataType::Int64, true),
            Field::new("as_name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    TimestampMillisecondArray::from(
                        rows.iter().map(|r| r.ts_ms).collect::<Vec<_>>(),
                    )
                    .with_timezone("UTC"),
                ) as ArrayRef,
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.sid).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| Some(r.cid)).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| Some(r.br)).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| Some(r.tb)).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| Some(r.bl)).collect::<Vec<_>>(),
                )),
                Arc::new(BooleanArray::from(
                    rows.iter().map(|r| Some(r.bs)).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| Some(r.mtp)).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| Some(r.ot)).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| Some(r.sf)).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| Some(r.st)).collect::<Vec<_>>(),
                )),
                Arc::new(BooleanArray::from(
                    rows.iter().map(|r| Some(r.su)).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| Some(r.ttfb_ms)).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| Some(r.geo_country)).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| Some(r.client_asn)).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.as_name).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        cmcd_summary::write_cmcd_summary(&[&batch], window_start_s).unwrap()
    }

    fn totals_parquet(name: &str, truncated: bool, reqs: i64) -> Vec<u8> {
        let schema = cmcd_summary::schema();
        let cols: Vec<ArrayRef> = schema
            .fields()
            .iter()
            .map(|f| match f.name().as_str() {
                "kind" => Arc::new(StringArray::from(vec!["totals"])) as ArrayRef,
                "key" => Arc::new(StringArray::from(vec![Some(name)])) as ArrayRef,
                "truncated" => Arc::new(BooleanArray::from(vec![Some(truncated)])) as ArrayRef,
                "reqs" => Arc::new(Float64Array::from(vec![Some(reqs as f64)])) as ArrayRef,
                _ => arrow_array::new_null_array(f.data_type(), 1),
            })
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
        convert::encode_record_batch(
            schema,
            &batch,
            vec![KeyValue::new(
                "flp_cmcd_summary".to_string(),
                cmcd_summary::CMCD_SUMMARY_VERSION.to_string(),
            )],
        )
        .unwrap()
    }

    fn decode_rows(parquet: &[u8]) -> DecodedRows {
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(parquet))
                .unwrap()
                .build()
                .unwrap();
        let mut out = DecodedRows::new();
        for batch in reader {
            let batch = batch.unwrap();
            let schema = batch.schema();
            let kind_col = batch
                .column_by_name("kind")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let bucket_col = batch
                .column_by_name("bucket")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let key_col = batch
                .column_by_name("key")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let rk = (
                    kind_col.value(row).to_owned(),
                    bucket_col.is_valid(row).then(|| bucket_col.value(row)),
                    key_col.is_valid(row).then(|| key_col.value(row).to_owned()),
                );
                let mut fields = BTreeMap::new();
                for (idx, field) in schema.fields().iter().enumerate() {
                    let col = batch.column(idx);
                    let val = if !col.is_valid(row) {
                        CellVal::Null
                    } else {
                        match field.data_type() {
                            DataType::Utf8 => CellVal::Str(
                                col.as_any()
                                    .downcast_ref::<StringArray>()
                                    .unwrap()
                                    .value(row)
                                    .to_owned(),
                            ),
                            DataType::Boolean => CellVal::Bool(
                                col.as_any()
                                    .downcast_ref::<BooleanArray>()
                                    .unwrap()
                                    .value(row),
                            ),
                            DataType::Int64 => CellVal::I64(
                                col.as_any()
                                    .downcast_ref::<Int64Array>()
                                    .unwrap()
                                    .value(row),
                            ),
                            DataType::Float64 => CellVal::F64(
                                col.as_any()
                                    .downcast_ref::<Float64Array>()
                                    .unwrap()
                                    .value(row),
                            ),
                            DataType::Binary => CellVal::Bin(
                                col.as_any()
                                    .downcast_ref::<BinaryArray>()
                                    .unwrap()
                                    .value(row)
                                    .to_vec(),
                            ),
                            other => panic!("unexpected cmcd_summary column type: {other:?}"),
                        }
                    };
                    fields.insert(field.name().clone(), val);
                }
                assert!(out.insert(rk, fields).is_none(), "duplicate cmcd row key");
            }
        }
        out
    }

    fn assert_rows_eq(expected: &DecodedRows, actual: &DecodedRows) {
        let exp_keys: Vec<_> = expected.keys().collect();
        let act_keys: Vec<_> = actual.keys().collect();
        assert_eq!(exp_keys, act_keys);
        for (rk, exp_fields) in expected {
            let act_fields = &actual[rk];
            assert_eq!(exp_fields.len(), act_fields.len());
            for (name, exp_val) in exp_fields {
                let act_val = &act_fields[name];
                match (exp_val, act_val) {
                    (CellVal::F64(a), CellVal::F64(b)) => {
                        let tol = 1e-12 * a.abs().max(b.abs()).max(1.0);
                        assert!(
                            (a - b).abs() <= tol,
                            "row {rk:?} col {name}: {a} != {b} (tol {tol})"
                        );
                    }
                    _ => assert_eq!(exp_val, act_val, "row {rk:?} col {name}"),
                }
            }
        }
    }

    fn fold_linear(sources: &[Vec<u8>]) -> DecodedRows {
        let mut acc = cmcd_summary::BundleAcc::fresh(Unit::Hour);
        for s in sources {
            acc.fold_source(s.clone()).unwrap();
            acc.prune_state();
        }
        decode_rows(&acc.finish(1_800_000_000, Unit::Hour).unwrap())
    }

    fn fold_pair_packed(sources: &[Vec<u8>], after: bool, limit: usize) -> Vec<Vec<u8>> {
        let mut acc = if after {
            cmcd_summary::BundleAcc::fresh_after(Unit::Hour)
        } else {
            cmcd_summary::BundleAcc::fresh(Unit::Hour)
        };
        for s in sources {
            acc.fold_source(s.clone()).unwrap();
            acc.prune_state();
        }
        acc.encode_packed_owned(limit).unwrap()
    }

    fn sample_windows(include_last_sid: bool) -> Vec<Vec<u8>> {
        let base = 1_800_000_000i64;
        let ms = base * 1000;
        vec![
            cmcd_window(
                base,
                &[
                    CmcdRow {
                        ts_ms: ms + 1_000,
                        sid: Some("s1"),
                        cid: "movie-a",
                        br: 1000,
                        tb: 3000,
                        bl: 4500,
                        bs: false,
                        mtp: 2500,
                        ot: "v",
                        sf: "h",
                        st: "v",
                        su: true,
                        ttfb_ms: 42.5,
                        geo_country: "US",
                        client_asn: 13335,
                        as_name: None,
                    },
                    CmcdRow {
                        ts_ms: ms + 2_000,
                        sid: Some("s2"),
                        cid: "movie-a",
                        br: 2000,
                        tb: 7000,
                        bl: 1200,
                        bs: true,
                        mtp: 900,
                        ot: "v",
                        sf: "h",
                        st: "l",
                        su: false,
                        ttfb_ms: 0.0,
                        geo_country: "US",
                        client_asn: 13335,
                        as_name: Some(""),
                    },
                ],
            ),
            cmcd_window(
                base + 60,
                &[CmcdRow {
                    ts_ms: ms + 61_000,
                    sid: Some("s1"),
                    cid: "movie-b",
                    br: 1500,
                    tb: 3000,
                    bl: 6000,
                    bs: true,
                    mtp: 3100,
                    ot: "v",
                    sf: "d",
                    st: "v",
                    su: false,
                    ttfb_ms: 0.0,
                    geo_country: "DE",
                    client_asn: 13335,
                    as_name: Some("ZedNet"),
                }],
            ),
            cmcd_window(
                base,
                &[CmcdRow {
                    ts_ms: ms + 3_000,
                    sid: Some("s3"),
                    cid: "movie-a",
                    br: 1000,
                    tb: 3000,
                    bl: 800,
                    bs: false,
                    mtp: 4000,
                    ot: "a",
                    sf: "h",
                    st: "v",
                    su: true,
                    ttfb_ms: 19.25,
                    geo_country: "US",
                    client_asn: 13335,
                    as_name: Some("AlphaNet"),
                }],
            ),
            cmcd_window(
                base,
                &[CmcdRow {
                    ts_ms: ms + 4_000,
                    sid: include_last_sid.then_some("s2"),
                    cid: "movie-b",
                    br: 2500,
                    tb: 5000,
                    bl: 2200,
                    bs: true,
                    mtp: 1800,
                    ot: "v",
                    sf: "d",
                    st: "l",
                    su: true,
                    ttfb_ms: 12.75,
                    geo_country: "DE",
                    client_asn: 64512,
                    as_name: Some("PeerNet"),
                }],
            ),
        ]
    }

    #[test]
    fn cmcd_bundle_acc_supports_tree_fold() {
        assert!(cmcd_summary::BundleAcc::supports_tree_fold());
    }

    #[test]
    fn cmcd_tree_fold_matches_linear_and_commutes() {
        let windows = sample_windows(true);
        let linear = fold_linear(&windows);
        assert!(linear.contains_key(&("dim_totals".into(), None, Some("cmcd_sid".into()))));
        assert_eq!(
            linear[&("asn".into(), None, Some("13335".into()))]["label"],
            CellVal::Str("AlphaNet".into())
        );

        let left = fold_pair_packed(&windows[..2], false, 128);
        let right = fold_pair_packed(&windows[2..], true, 128);
        assert!(left.len() > 1 && right.len() > 1);

        let mut forward = cmcd_summary::BundleAcc::fresh(Unit::Hour);
        forward.absorb_packed(left.clone()).unwrap();
        forward.prune_state();
        forward.absorb_packed(right.clone()).unwrap();
        forward.prune_state();
        let forward_rows = decode_rows(&forward.finish(1_800_000_000, Unit::Hour).unwrap());
        assert_rows_eq(&linear, &forward_rows);

        let mut reversed = cmcd_summary::BundleAcc::fresh_after(Unit::Hour);
        reversed.absorb_packed(right).unwrap();
        reversed.prune_state();
        reversed.absorb_packed(left).unwrap();
        reversed.prune_state();
        let reversed_rows = decode_rows(&reversed.finish(1_800_000_000, Unit::Hour).unwrap());
        assert_rows_eq(&linear, &reversed_rows);
    }

    #[test]
    fn cmcd_tree_fold_preserves_totals_and_dim_totals() {
        let windows = sample_windows(false);
        let linear = fold_linear(&windows);
        assert!(!linear.contains_key(&("dim_totals".into(), None, Some("cmcd_sid".into()))));
        assert!(linear.contains_key(&("dim_totals".into(), None, Some("bitrate_ladder".into()))));
        assert!(linear.contains_key(&("dim_totals".into(), None, Some("stream_type_dist".into()))));

        let left = fold_pair_packed(&windows[..2], false, 128);
        let right = fold_pair_packed(&windows[2..], true, 128);

        let mut forward = cmcd_summary::BundleAcc::fresh(Unit::Hour);
        forward.absorb_packed(left.clone()).unwrap();
        forward.absorb_packed(right.clone()).unwrap();
        assert_rows_eq(
            &linear,
            &decode_rows(&forward.finish(1_800_000_000, Unit::Hour).unwrap()),
        );

        let mut reversed = cmcd_summary::BundleAcc::fresh(Unit::Hour);
        reversed.absorb_packed(right).unwrap();
        reversed.absorb_packed(left).unwrap();
        assert_rows_eq(
            &linear,
            &decode_rows(&reversed.finish(1_800_000_000, Unit::Hour).unwrap()),
        );

        let total_sources = vec![
            totals_parquet("content", false, 50),
            totals_parquet("content", true, 120),
            totals_parquet("session", false, 80),
        ];
        let totals_linear = fold_linear(&total_sources);
        let t_left = fold_pair_packed(&total_sources[..1], false, 128);
        let t_right = fold_pair_packed(&total_sources[1..], true, 128);
        let mut t_merged = cmcd_summary::BundleAcc::fresh(Unit::Hour);
        t_merged.absorb_packed(t_right).unwrap();
        t_merged.absorb_packed(t_left).unwrap();
        let totals_tree = decode_rows(&t_merged.finish(1_800_000_000, Unit::Hour).unwrap());
        assert_rows_eq(&totals_linear, &totals_tree);
        let content_totals = &totals_tree[&("totals".into(), None, Some("content".into()))];
        assert_eq!(content_totals["truncated"], CellVal::Bool(true));
        assert_eq!(content_totals["reqs"], CellVal::F64(120.0));
    }

    #[test]
    fn cmcd_absorb_packed_rejects_bad_magic_and_truncated_parts() {
        let mut acc = cmcd_summary::BundleAcc::fresh(Unit::Hour);
        let bad_magic = pack_partial_owned(b"BADMGpayload".to_vec(), 128).unwrap();
        let err = acc.absorb_packed(bad_magic).unwrap_err();
        assert_eq!(err, "partial_unreadable:magic");
        assert!(is_partial_unreadable(&err));

        let windows = sample_windows(true);
        let packed = fold_pair_packed(&windows[..2], false, 128);
        assert!(packed.len() > 1);
        let err = acc
            .absorb_packed(packed[..packed.len() - 1].to_vec())
            .unwrap_err();
        assert_eq!(err, "partial_unreadable:part_count");
        assert!(is_partial_unreadable(&err));
    }
}
