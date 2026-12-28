//! Per-window summary Parquet (111 columns), written by the ingest worker next to each window file.
//!
//! One long-format file per window, rows tagged by `bundle`: `time_series`, `overview`,
//! `all_fields` (+ `field_totals`), `all_fields_ip` (only for [`IP_SKETCH_FIELDS`]), `sessions`,
//! `dims`, `series5`, `series1`, `bins`, `assets`, `asset_urls`, `transport`, `origin`, `urls`,
//! `quality`, /security and /fastly-value (`header_ip`, `bot_ua`, `tls_fp`, `value`, `proxy`),
//! /insights and /shielding (`ins_url`, `ins_ip`, `ins_lat`, `ins_asn`, `shield_routes`),
//! `filtered_rollups` (`FilterSlices`), `filtered_value`, `filtered_net`, `filtered_net_series`,
//! `filtered_origin`, `filtered_origin_series`, `filtered_perf`, `filtered_perf_series`,
//! `filtered_sec`, and `sample`. Post-v3 groups write `dim_totals` presence
//! marks, and every metric is an additive sum/count, min/max, histogram, or HLL/ULL sketch.

mod accumulators;
mod schema;
#[cfg(test)]
mod tests;
mod writer;

pub use super::hll::{hash as hll_hash, Hll, P as HLL_P, VERSION as HLL_VERSION};
pub use accumulators::SpaceSaving;
pub(super) use schema::{
    declared_rollup, effective_virtual_csv_columns, value_keep, Out, Ty, ASSET_RULE_VERSION, C,
    COLS, MAX_SUMMARY_RG_ROWS, METRO_CITY, SHIELD_JOIN, SHIELD_JOIN_LIMIT, SHIELD_LEG_BYTES,
    SOURCE_CAPTURE_PROOF, V,
};
pub use schema::{
    fields, filtered_net_cap, filtered_net_series_cap, filtered_origin_cap,
    filtered_origin_series_cap, filtered_perf_cap, filtered_perf_series_cap, filtered_rollup_cap,
    filtered_sec_cap, filtered_value_cap, ip_sketch_fields, schema, summary_key, summary_prefix,
    ASSET_STATUS_DAY_K, ASSET_STATUS_K, ASSET_URL_K, DIMS, DIM_K, FILTERED_NET_FIELDS,
    FILTERED_NET_GROUP_FIELDS, FILTERED_NET_SERIES_FIELDS, FILTERED_NET_STATUS_K,
    FILTERED_ORIGIN_FIELDS, FILTERED_ORIGIN_SERIES_FIELDS, FILTERED_PERF_FIELDS,
    FILTERED_PERF_SERIES_FIELDS, FILTERED_ROLLUP_FIELDS, FILTERED_SEC_FIELDS,
    FILTERED_SEC_HEADER_IP_PER_STATUS, FILTERED_VALUE_FIELDS, FILTERED_VALUE_METRICS, HEADER_IP_K,
    INS_ASN_K, INS_IP_K, INS_URL_K, IP_SAMPLE_CAP, IP_TOP_K, MINUTE_MS, PIVOT_FIELDS, PIVOT_K,
    REF_STEM, SAMPLE_K, SERIES_ASN_K, SERIES_CITY_K, SERIES_STEP_MS, SESSION_K, SHIELD_ROUTE_K,
    SLOW_URL_RESERVE, SUMMARY_VERSION, TLS_FP_K, TOP_K, URL_K, VALUE_FIELDS, VALUE_TOP_K,
};
pub use writer::{ref_stem, write_summary};
