use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::OnceLock;

pub const LOG_LINE_MAX_BYTES: i64 = 16_384;
pub const LOG_FORMAT_MAX_BYTES: usize = 12_288;
pub fn source_marker_complete_probability_v2_bit() -> usize {
    static BIT: OnceLock<usize> = OnceLock::new();
    *BIT.get_or_init(|| {
        let metadata: Value =
            serde_json::from_str(include_str!("logging/source_marker_metadata.json"))
                .expect("checked-in source marker metadata must be valid JSON");
        metadata["complete_probability_v2_bit"]
            .as_u64()
            .and_then(|bit| usize::try_from(bit).ok())
            .filter(|&bit| bit == 255)
            .expect("source marker metadata bit must fit the reserved 32-byte bitmap")
    })
}

pub fn is_cloud_system_column(name: &str) -> bool {
    name == "fastly_req_id"
        || ["cmcd_", "edge_", "rum_", "lt_"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

pub fn is_valid_fos_region(region: &str) -> bool {
    if let Some(map) = data()["fos_regions"].as_object() {
        return map.contains_key(region);
    }
    crate::admin::REGIONS.contains(&region)
}

pub fn fos_regions() -> Vec<String> {
    if let Some(map) = data()["fos_regions"].as_object() {
        let regions: BTreeSet<String> = map.keys().cloned().collect();
        if !regions.is_empty() {
            return regions.into_iter().collect();
        }
    }
    crate::admin::REGIONS
        .iter()
        .map(|&r| r.to_owned())
        .collect()
}

pub fn loggable_group_ids() -> Vec<&'static str> {
    let groups: Vec<&'static str> = data()["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|g| g["id"].as_str())
        .filter(|id| !matches!(*id, "METRICS" | "VIRTUAL" | "INTERNAL"))
        .collect();
    if groups.is_empty() {
        vec![
            "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M",
        ]
    } else {
        groups
    }
}

pub fn data() -> &'static Value {
    static DATA: OnceLock<Value> = OnceLock::new();
    DATA.get_or_init(|| {
        serde_json::from_str(include_str!("logging/catalog.json"))
            .expect("checked-in v3 catalog must be valid JSON")
    })
}

pub fn source_marker_wire_slots_available(fields: &[Value]) -> bool {
    fields.iter().all(|field| {
        field["wire_slot"]
            .as_u64()
            .is_none_or(|slot| slot < source_marker_complete_probability_v2_bit() as u64)
    })
}

pub(crate) fn source_marker_bytes(marker: &str) -> Option<Vec<u8>> {
    let (encoded, custom) = marker.split_once(':')?;
    if encoded.len() > 64 || custom.len() > 64 * 50 {
        return None;
    }
    if !custom.is_empty()
        && custom.split(',').any(|entry| {
            let name = entry.strip_prefix('!').unwrap_or(entry);
            name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
    {
        return None;
    }
    hex::decode(encoded).ok()
}

pub fn source_marker_has_field(marker: &str, id: &str) -> bool {
    let Some(bits) = source_marker_bytes(marker) else {
        return false;
    };
    data()["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|field| field["id"] == id)
        .and_then(|field| field["wire_slot"].as_u64())
        .and_then(|slot| {
            let slot = usize::try_from(slot).ok()?;
            bits.get(slot / 8).map(|byte| byte & (1 << (slot % 8)) != 0)
        })
        .unwrap_or(false)
}

pub fn source_marker_complete_probability_v2(marker: &str) -> Option<bool> {
    let bits = source_marker_bytes(marker)?;
    if bits.len() != 32 {
        return None;
    }
    let reserved = source_marker_complete_probability_v2_bit();
    if bits[reserved / 8] & (1 << (reserved % 8)) == 0 {
        return None;
    }
    let mut allowed = [0u8; 32];
    allowed[reserved / 8] |= 1 << (reserved % 8);
    let mut sample_slot = None;
    for field in data()["fields"].as_array()? {
        let Some(slot) = field["wire_slot"].as_u64() else {
            continue;
        };
        let slot = usize::try_from(slot).ok()?;
        if slot >= reserved {
            return None;
        }
        allowed[slot / 8] |= 1 << (slot % 8);
        if field["id"] == "sample_prob" {
            sample_slot = Some(slot);
        }
    }
    if bits
        .iter()
        .zip(allowed)
        .any(|(actual, valid)| actual & !valid != 0)
    {
        return None;
    }
    let slot = sample_slot?;
    Some(bits[slot / 8] & (1 << (slot % 8)) != 0)
}

/// The VCL that logs a catalog field, or `None` for columns no log line carries (derived
/// metrics, virtual and internal columns such as `requests` or `_source_file`). The log formats
/// and the positional-array decoder both follow it, so array slots stay aligned.
pub fn logged_vcl(field: &Value) -> Option<&str> {
    field["vcl"].as_str()
}

/// The custom fields a compact log line carries after the catalog fields, normalized: committed
/// or enabled, not named like a catalog field, in name order, one per name. The log format and
/// the positional-array decoder both follow it, so array slots stay aligned.
pub fn logged_custom_fields(config: &Value) -> Vec<Value> {
    let catalog = data()["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let name = |field: &Value| field["name"].as_str().unwrap_or("").to_owned();
    let mut custom: Vec<Value> = config["custom_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["committed"] == true || f["enabled"] != false)
        .filter(|f| !catalog.iter().any(|c| c["id"].as_str() == Some(&name(f))))
        .map(normalize_custom_field)
        .collect();
    custom.sort_by_key(name);
    custom.dedup_by(|a, b| name(a) == name(b));
    custom
}

pub fn get_catalog_for_api(field_limits: Option<&Value>) -> Value {
    let mut fields = data()["api_fields"].clone();
    if let Some(fields) = fields.as_array_mut() {
        for field in fields {
            if field["has_limit"] == true {
                if let Some(limit) = field_limits.and_then(|v| v.get(field["id"].as_str()?)) {
                    field["limit"] = limit.clone();
                }
            }
        }
    }
    fields
}

pub fn get_groups_for_api() -> Value {
    data()["groups"].clone()
}

pub fn get_insights_for_api() -> Value {
    data()["insights"].clone()
}

pub fn get_presets_for_api() -> Value {
    data()["presets"].clone()
}

pub fn resolve_enabled_fields(config: &Value) -> BTreeSet<String> {
    let presets = data()["presets"].as_object();
    let has_groups = config.get("groups").is_some_and(|v| !v.is_null());
    let has_preset = config.get("preset").and_then(Value::as_str).is_some();
    let preset_def = if !has_groups && has_preset {
        let name = config["preset"].as_str().unwrap_or("standard");
        presets
            .and_then(|p| p.get(name))
            .or_else(|| presets.and_then(|p| p.get("standard")))
    } else {
        None
    };

    let mut groups: BTreeSet<String> = if has_groups {
        config["groups"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    } else if let Some(preset) = preset_def {
        preset["groups"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    } else if config.is_null() {
        data()["presets"]["standard"]["groups"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    } else {
        BTreeSet::new()
    };

    let deps: Vec<(String, String)> = data()["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|g| {
            let id = g["id"].as_str()?.to_owned();
            let req = g["requires"].as_str()?.to_owned();
            Some((id, req))
        })
        .collect();
    let mut changed = true;
    while changed {
        changed = false;
        for (group, required) in &deps {
            if groups.contains(group) && !groups.contains(required) {
                groups.insert(required.clone());
                changed = true;
            }
        }
    }
    let mut enabled = BTreeSet::new();
    for field in data()["fields"].as_array().into_iter().flatten() {
        let Some(id) = field["id"].as_str() else {
            continue;
        };
        if field["group"].is_null()
            || (field["group"].as_str().is_some_and(|g| groups.contains(g))
                && field["default_off"] != true)
        {
            enabled.insert(id.to_owned());
        }
    }
    let known_fields: BTreeSet<&str> = data()["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|field| field["id"].as_str())
        .collect();
    if let Some(preset) = preset_def {
        for (id, on) in preset["field_overrides"].as_object().into_iter().flatten() {
            if !known_fields.contains(id.as_str()) {
                continue;
            }
            if on == true {
                enabled.insert(id.clone());
            } else {
                enabled.remove(id);
            }
        }
    }
    for (id, on) in config["field_overrides"].as_object().into_iter().flatten() {
        if !known_fields.contains(id.as_str()) {
            continue;
        }
        if on == true {
            enabled.insert(id.clone());
        } else {
            enabled.remove(id);
        }
    }
    enabled
}

/// fla v3 bootstrap `active_log_field_ids`: the resolved catalog fields in id order, then the
/// enabled custom fields. The dashboard shows these cards by default; virtual fields such as
/// Score Reasons are never logged, so never listed.
pub fn active_log_field_ids(config: &Value) -> Vec<String> {
    let mut ids: Vec<String> = resolve_enabled_fields(config).into_iter().collect();
    ids.extend(
        config["custom_fields"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|field| field["enabled"] != false)
            .filter_map(|field| field["name"].as_str().map(str::to_owned)),
    );
    ids
}

pub fn get_required_edge_headers(config: &Value) -> BTreeSet<String> {
    let enabled = resolve_enabled_fields(config);
    let mut required = BTreeSet::new();
    for field in data()["fields"].as_array().into_iter().flatten() {
        if !field["id"].as_str().is_some_and(|id| enabled.contains(id)) {
            continue;
        }
        for tail in field["vcl"]
            .as_str()
            .unwrap_or("")
            .split("req.http.x-fos-edge-data:")
            .skip(1)
        {
            let key: String = tail
                .chars()
                .take_while(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_')
                .collect();
            if !key.is_empty() {
                required.insert(key);
            }
        }
        if let Some(key) = field["edge_capture_key"].as_str() {
            if !key.is_empty() {
                required.insert(key.to_owned());
            }
        }
    }
    required
}

pub(crate) fn integer(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| {
        value
            .as_str()
            .and_then(|s| s.trim().parse().ok())
            .or_else(|| value.as_bool().map(i64::from))
    })
}

pub fn normalize_custom_field(field: &Value) -> Value {
    let mut result = field.clone();
    let has_v3_shorthand = field.get("vcl").is_some() || field.get("parquet_type").is_some();
    let sql_type_fallback = field
        .get("duckdb_type")
        .is_none_or(Value::is_null)
        .then(|| field["sql_type"].as_str())
        .flatten();
    if !has_v3_shorthand && sql_type_fallback.is_none() {
        return result;
    }
    let Some(object) = result.as_object_mut() else {
        return result;
    };
    if !has_v3_shorthand {
        if let Some(sql_ty) = sql_type_fallback {
            object.insert("duckdb_type".into(), json!(sql_ty));
        }
        return result;
    }
    if let Some(vcl) = field.get("vcl") {
        object.insert("vcl_log_expression".into(), vcl.clone());
    }
    if let Some(kind) = field["parquet_type"].as_str() {
        let (duck, value) = match kind {
            "Utf8" | "VARCHAR" => ("VARCHAR", "string"),
            "Int64" | "BIGINT" => ("BIGINT", "numeric"),
            "INTEGER" => ("INTEGER", "numeric"),
            "Float64" | "DOUBLE" => ("DOUBLE", "numeric"),
            "Boolean" | "BOOLEAN" => ("BOOLEAN", "boolean"),
            _ => (kind, ""),
        };
        object.insert("duckdb_type".into(), json!(duck));
        object.entry("value_type").or_insert(json!(value));
    } else if let Some(sql_ty) = sql_type_fallback {
        object.insert("duckdb_type".into(), json!(sql_ty));
    }
    object
        .entry("label")
        .or_insert_with(|| field["name"].clone());
    object.entry("bytes_estimate").or_insert(json!(40));
    result
}

pub fn validate_custom_field(field: &Value, existing_names: &[String]) -> Vec<String> {
    let field = normalize_custom_field(field);
    let mut errors = Vec::new();
    for key in [
        "name",
        "label",
        "vcl_log_expression",
        "duckdb_type",
        "value_type",
        "bytes_estimate",
    ] {
        if field.get(key).is_none_or(Value::is_null) {
            errors.push(format!("Missing required field: '{key}'"));
        }
    }
    if !errors.is_empty() {
        return errors;
    }
    let name = field["name"].as_str().unwrap_or("");
    errors.extend(validate_custom_field_name(name, existing_names));
    if field
        .get("show_in_dashboard")
        .is_some_and(|v| !v.is_boolean())
    {
        errors.push("show_in_dashboard must be a boolean".into());
    }
    validate_custom_field_details(&field, name, &mut errors);
    errors
}

pub(crate) fn validate_custom_field_name(name: &str, existing_names: &[String]) -> Vec<String> {
    let mut errors = Vec::new();
    if crate::logging::cmcd::reserved_name(name) {
        errors.push("CMCD field names are reserved for system-managed capture".into());
    }
    if name.starts_with("rum_")
        || crate::logging::rum::RUM_FIELD_NAMES.contains(&name)
        || name.starts_with("edge_")
        || crate::admin::scoring::scoring_field_names().contains(&name)
    {
        errors.push(format!(
            "Custom field '{name}' conflicts with a system-managed field"
        ));
    }
    if name.is_empty()
        || name.len() > 48
        || !name.as_bytes()[0].is_ascii_lowercase()
        || !name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
    {
        errors.push("Field name must be lowercase alphanumeric + underscore, start with a letter, 1–48 chars".into());
    }
    if data()["reserved"]
        .as_array()
        .is_some_and(|v| v.iter().any(|v| v == name))
    {
        errors.push(format!(
            "'{name}' is a SQL reserved word and cannot be used as a field name"
        ));
    }
    if data()["fields"]
        .as_array()
        .is_some_and(|v| v.iter().any(|v| v["id"] == name))
        || name == "cookie_session"
    {
        errors.push(format!("'{name}' is already a built-in field name"));
    }
    if existing_names.iter().any(|n| n == name) {
        errors.push(format!(
            "A custom field named '{name}' already exists on this service"
        ));
    }
    errors
}

fn validate_custom_field_details(field: &Value, name: &str, errors: &mut Vec<String>) {
    let label_length = field["label"].as_str().unwrap_or("").chars().count();
    if !(1..=80).contains(&label_length) {
        errors.push("'label' must be 1–80 characters".into());
    }
    if field["description"].as_str().unwrap_or("").chars().count() > 500 {
        errors.push("'description' must not exceed 500 characters".into());
    }
    let expression = field["vcl_log_expression"].as_str().unwrap_or("");
    if expression.trim().is_empty() {
        errors.push("'vcl_log_expression' must not be empty".into());
    } else if expression.chars().count() > 512 {
        errors.push(format!(
            "'vcl_log_expression' must be ≤ 512 characters (got {})",
            expression.chars().count()
        ));
    } else {
        errors.extend(crate::logging::validate_vcl_log_expression(expression));
    }
    let kind = field["duckdb_type"].as_str().unwrap_or("");
    let compatible: &[&str] = match kind {
        "VARCHAR" => &["ip", "string", "url"],
        "INTEGER" | "BIGINT" | "DOUBLE" => &["numeric"],
        "BOOLEAN" => &["boolean"],
        _ => &[],
    };
    if compatible.is_empty() {
        errors
            .push("'duckdb_type' must be one of: BIGINT, BOOLEAN, DOUBLE, INTEGER, VARCHAR".into());
    }
    let value_type = field["value_type"].as_str().unwrap_or("");
    if !["string", "numeric", "boolean", "ip", "url"].contains(&value_type) {
        errors.push("'value_type' must be one of: boolean, ip, numeric, string, url".into());
    } else if !compatible.is_empty() && !compatible.contains(&value_type) {
        errors.push(format!("'value_type' '{value_type}' is not compatible with 'duckdb_type' '{kind}'. Compatible value_types: {}", compatible.join(", ")));
    }
    let estimate = integer(&field["bytes_estimate"]);
    match estimate {
        Some(1..=1024) => {}
        Some(_) => errors.push("'bytes_estimate' must be between 1 and 1024".into()),
        None => errors.push("'bytes_estimate' must be an integer".into()),
    }
    let stage = field["collection_stage"].as_str().unwrap_or("edge");
    if stage != "edge" && stage != "origin" {
        errors.push(format!(
            "'collection_stage' must be 'edge' or 'origin' (got '{stage}')"
        ));
    }
    if let Some(estimate) = estimate {
        let minimum = name.chars().count() as i64 + 5;
        if estimate >= 1 && estimate < minimum {
            errors.push(format!("WARN: 'bytes_estimate' ({estimate}) is less than the field name overhead ({minimum} bytes for \"{name}\":). The estimate is likely too low."));
        }
    }
}

pub fn estimate_log_line_bytes(config: &Value) -> i64 {
    let enabled = resolve_enabled_fields(config);
    let fields = data()["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["id"].as_str().is_some_and(|id| enabled.contains(id)))
        .map(|f| f["typical_bytes"].as_i64().unwrap_or(0))
        .sum::<i64>();
    let custom: Vec<&Value> = config["custom_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["enabled"] != false)
        .collect();
    2 + (enabled.len() + custom.len()) as i64 * 5
        + fields
        + custom
            .iter()
            .map(|f| integer(&normalize_custom_field(f)["bytes_estimate"]).unwrap_or(0))
            .sum::<i64>()
}

/// fla v3 `custom_dashboard_cards`: enabled custom fields marked `show_in_dashboard`, in name
/// order, with the value type the dashboard restores from summaries. CMCD, RUM, edge, load-test
/// (`lt_`) and request-id fields are system-managed and never get a card, and neither does a
/// field of an unsupported type, which has no column.
pub fn dashboard_cards(log_fields: &Value) -> Value {
    let fields: Vec<&Value> = log_fields["custom_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .collect();
    let cards: Vec<Value> = crate::ingest::convert::custom_columns(log_fields)
        .into_iter()
        .filter(|column| {
            let name = column.name.as_str();
            !column.slot_only && !is_cloud_system_column(name)
        })
        .filter_map(|column| {
            let field = fields.iter().find(|f| f["name"] == column.name.as_str())?;
            if field["enabled"] == false
                || field["show_in_dashboard"] != true
                || field["system_managed"] == true
            {
                return None;
            }
            let kind = match column.kind {
                crate::ingest::convert::Kind::Int64 | crate::ingest::convert::Kind::Float64 => {
                    "number"
                }
                crate::ingest::convert::Kind::Bool => "boolean",
                _ => "string",
            };
            let label = field["label"]
                .as_str()
                .filter(|label| !label.trim().is_empty())
                .unwrap_or(&column.name);
            Some(json!({"id": column.name, "label": label, "type": kind}))
        })
        .collect();
    Value::Array(cards)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_log_field_ids_list_resolved_groups_and_enabled_custom_fields() {
        let ids = active_log_field_ids(&json!({
            "groups": ["A", "G"],
            "field_overrides": {"ja3": true, "host": false},
            "custom_fields": [
                {"name": "tenant", "enabled": true},
                {"name": "plan"},
                {"name": "off", "enabled": false},
            ],
        }));
        let has = |id: &str| ids.iter().any(|logged| logged == id);
        for id in ["status", "url", "asn", "ploss", "ja3", "tenant", "plan"] {
            assert!(has(id), "{id} missing from {ids:?}");
        }
        for id in [
            "host",
            "pop",
            "ja4",
            "edge_score_reason_ind",
            "_bot_name",
            "off",
        ] {
            assert!(!has(id), "{id} unexpectedly in {ids:?}");
        }
        assert_eq!(&ids[ids.len() - 2..], ["tenant", "plan"]);
    }

    #[test]
    fn dashboard_cards_list_enabled_marked_custom_fields_only() {
        let fields = json!({"custom_fields": [
            {"name": "tenant", "vcl": "x", "parquet_type": "VARCHAR", "enabled": true,
             "show_in_dashboard": true, "label": "Tenant"},
            {"name": "score", "vcl": "x", "parquet_type": "BIGINT", "show_in_dashboard": true},
            {"name": "ratio", "vcl": "x", "parquet_type": "DOUBLE", "show_in_dashboard": true},
            {"name": "flag", "vcl": "x", "parquet_type": "BOOLEAN", "show_in_dashboard": true},
            {"name": "hidden", "vcl": "x", "parquet_type": "VARCHAR", "enabled": true},
            {"name": "off", "vcl": "x", "parquet_type": "VARCHAR", "enabled": false,
             "committed": true, "show_in_dashboard": true},
            {"name": "cmcd_br", "vcl": "x", "parquet_type": "BIGINT", "show_in_dashboard": true},
            {"name": "rum_lcp", "vcl": "x", "parquet_type": "DOUBLE", "show_in_dashboard": true},
            {"name": "edge_x", "vcl": "x", "parquet_type": "VARCHAR", "show_in_dashboard": true},
            {"name": "fastly_req_id", "vcl": "x", "parquet_type": "VARCHAR",
             "show_in_dashboard": true},
            {"name": "lt_run_id", "vcl": "x", "parquet_type": "VARCHAR",
             "show_in_dashboard": true},
            {"name": "odd", "vcl": "x", "parquet_type": "UUID", "show_in_dashboard": true},
            {"name": "managed", "vcl": "x", "parquet_type": "VARCHAR", "system_managed": true,
             "show_in_dashboard": true},
            {"name": "host", "vcl": "x", "parquet_type": "VARCHAR", "show_in_dashboard": true},
        ]});
        assert_eq!(
            dashboard_cards(&fields),
            json!([
                {"id": "flag", "label": "flag", "type": "boolean"},
                {"id": "ratio", "label": "ratio", "type": "number"},
                {"id": "score", "label": "score", "type": "number"},
                {"id": "tenant", "label": "Tenant", "type": "string"},
            ])
        );
        assert_eq!(dashboard_cards(&json!({})), json!([]));
        let field = json!({"name": "tenant", "vcl": "x", "parquet_type": "VARCHAR"});
        assert!(validate_custom_field(&field, &[]).is_empty());
        let mut flagged = field.clone();
        flagged["show_in_dashboard"] = json!("yes");
        assert_eq!(
            validate_custom_field(&flagged, &[]),
            ["show_in_dashboard must be a boolean"]
        );
    }
}
