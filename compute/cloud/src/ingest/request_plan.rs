use super::{
    bundle::{self, DAY_TOP_K, HOUR_TOP_K},
    convert, summary,
};

pub(super) fn request_catalog_plan_id(
    schema: &str,
    fields: &[&str],
    ip_fields: &[&str],
    catalog: &serde_json::Value,
) -> String {
    let source_marker_fields: Vec<_> = catalog["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|field| {
            serde_json::json!({
                "id": field["id"].as_str(),
                "wire_slot": field["wire_slot"].as_u64(),
            })
        })
        .collect();
    let plan = serde_json::json!({
        "version": 4,
        "request_schema": schema,
        "summary_version": summary::SUMMARY_VERSION,
        "shield_route_join": {
            "index": summary::SHIELD_JOIN,
            "proof": bundle::SHIELD_ROUTE_PROOF,
            "max_bytes": summary::SHIELD_JOIN_LIMIT,
            "segments": bundle::EDGE_SEGMENTS,
            "segment_cap": bundle::EDGE_SEGMENT_CAP,
            "max_edges": bundle::MAX_EDGE_PREFIXES,
            "top_k": summary::SHIELD_ROUTE_K,
        },
        "asset_rules": summary::ASSET_RULE_VERSION,
        "positive_metro_series": {
            "field": summary::METRO_CITY,
            "top_k": summary::SERIES_CITY_K,
            "day_top_k": bundle::SERIES_CITY_TOP_K,
        },
        "categorical_counts": {
            "coverage": "all_source_totals_v1",
            "fields": fields,
            "recipes": catalog["categorical_rollups"],
            "window_top_k": summary::TOP_K,
            "hour_top_k": HOUR_TOP_K,
            "day_top_k": DAY_TOP_K,
        },
        "ip_sketches": {
            "fields": ip_fields,
            "top_k": summary::IP_TOP_K,
            "sample_cap": summary::IP_SAMPLE_CAP,
            "precision": summary::HLL_P,
        },
        "virtual_csv_columns": summary::effective_virtual_csv_columns(catalog),
        "enum_decode_maps": convert::effective_enum_decode_maps(catalog),
        "source_marker_fields": source_marker_fields,
    });
    compute_common::crypto::sha256_hex(plan.to_string().as_bytes())
}

/// Catalog provenance and replay identity, not a certificate of historical derivation.
pub(super) fn current_request_catalog_plan_id() -> &'static str {
    static PLAN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PLAN.get_or_init(|| {
        request_catalog_plan_id(
            convert::schema_hash(),
            summary::fields(),
            summary::ip_sketch_fields(),
            crate::catalog::data(),
        )
    })
}
