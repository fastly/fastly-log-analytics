use super::vcl::validate_vcl_literal;
use crate::admin::{
    encode, fos, own_services, put_secret, reconcile, rfc3339_from_secs, save_service, serialize,
    service_snapshot_value, valid_service_id, validate_token, Context, Error, Record, Runtime,
    ScoringConfig, Service,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(serde::Deserialize)]
struct ScoringDefaults {
    default_asset_ext_regex: String,
    enforce_status_code: EnforceStatusCodeDefaults,
}

#[derive(serde::Deserialize)]
struct EnforceStatusCodeDefaults {
    default: u16,
    min: u16,
    max: u16,
}

fn scoring_defaults() -> &'static ScoringDefaults {
    static DEFAULTS: std::sync::OnceLock<ScoringDefaults> = std::sync::OnceLock::new();
    DEFAULTS.get_or_init(|| {
        serde_json::from_str(include_str!(
            "../../../../../catalog_data/scoring_defaults.json"
        ))
        .expect("checked-in scoring defaults must be valid JSON")
    })
}

pub fn default_asset_ext_regex() -> &'static str {
    &scoring_defaults().default_asset_ext_regex
}

pub fn default_enforce_status_code() -> u16 {
    scoring_defaults().enforce_status_code.default
}

pub fn enforce_status_code_range() -> std::ops::RangeInclusive<u16> {
    let code = &scoring_defaults().enforce_status_code;
    code.min..=code.max
}

pub(super) const KEYS_RESOURCE_LINK_NAME: &str = "scoring_keys";
pub(super) const CONFIG_RESOURCE_LINK_NAME: &str = "scoring_config";
pub(super) const MATRIX_RESOURCE_LINK_NAME: &str = "scoring_matrix";
pub(super) const MATRIX_KEY_NAME: &str = "matrix";
pub(super) const SCORING_ENABLED_AT_KEY: &str = "scoring_enabled_at";
pub(super) const L2_ENABLED_AT_KEY: &str = "l2_enabled_at";
pub(super) const L2_ENFORCE_ENABLED_KEY: &str = "l2_enforce_enabled";
pub(super) const ENFORCE_THRESHOLD_KEY: &str = "enforce_threshold";
pub(super) const DEBUG_LOG_KEY: &str = "debug_logging_enabled";
pub(super) const CURRENT_KEY_HEX: &str = "current_key_hex";
pub(super) const PREVIOUS_KEY_HEX: &str = "previous_key_hex";
pub(super) const REQUEST_SECRET_KEY: &str = "request_secret";
const MAX_AUDIT_ENTRIES: usize = 200;
const MAX_VOCAB_SIZE: usize = 100_000;

pub const SCORING_FIELD_NAMES: &[&str] = &[
    "edge_score",
    "edge_score_l1",
    "edge_score_l2",
    "edge_cookie_compliance",
    "edge_score_reason",
    "edge_sid",
    "edge_score_rtt_us",
    "edge_score_exec_us",
    "edge_matrix_version",
];

pub fn scoring_field_names() -> &'static [&'static str] {
    static NAMES: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
    NAMES
        .get_or_init(|| {
            let items: Vec<&'static str> = crate::catalog::data()["scoring_fields"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v["name"].as_str())
                .collect();
            if items.is_empty() {
                SCORING_FIELD_NAMES.to_vec()
            } else {
                items
            }
        })
        .as_slice()
}

pub fn valid_matrix_version(v: &str) -> bool {
    !v.is_empty()
        && v.len() <= 64
        && !matches!(v, "index" | "." | "..")
        && !v.contains("..")
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

pub(crate) fn valid_store_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

pub(crate) fn own_stores(runtime: &impl Runtime) -> Vec<String> {
    let mut stores = Vec::new();
    for key in ["secret_store_id", "config_store_id", "kv_store_id"] {
        if let Ok(Some(val)) = runtime.config(key) {
            if !val.is_empty() && !stores.contains(&val) {
                stores.push(val);
            }
        }
    }
    stores
}

pub fn scoring_custom_fields() -> Vec<Value> {
    if let Some(arr) = crate::catalog::data()["scoring_fields"].as_array() {
        if !arr.is_empty() {
            return arr.clone();
        }
    }
    default_scoring_custom_fields()
}

fn default_scoring_custom_fields() -> Vec<Value> {
    vec![
        json!({
            "name": "edge_score",
            "label": "Edge Score",
            "description": "Combined session-anomaly score (0-100, quantized to nearest 5) from the edge scorer.",
            "vcl_log_expression": "req.http.x-edge-score:score",
            "collection_stage": "deliver",
            "sql_type": "INTEGER",
            "duckdb_type": "INTEGER",
            "value_type": "numeric",
            "bytes_estimate": 4,
            "enabled": true,
        }),
        json!({
            "name": "edge_score_l1",
            "label": "Edge Score (Layer 1)",
            "description": "Layer-1 (universal behavioral) score contribution.",
            "vcl_log_expression": "req.http.x-edge-score:l1",
            "collection_stage": "deliver",
            "sql_type": "INTEGER",
            "duckdb_type": "INTEGER",
            "value_type": "numeric",
            "bytes_estimate": 4,
            "enabled": true,
        }),
        json!({
            "name": "edge_score_l2",
            "label": "Edge Score (Layer 2)",
            "description": "Layer-2 (route transition) score contribution.",
            "vcl_log_expression": "req.http.x-edge-score:l2",
            "collection_stage": "deliver",
            "sql_type": "INTEGER",
            "duckdb_type": "INTEGER",
            "value_type": "numeric",
            "bytes_estimate": 4,
            "enabled": true,
        }),
        json!({
            "name": "edge_cookie_compliance",
            "label": "Cookie Compliance",
            "description": "ok | missing | tampered | unknown.",
            "vcl_log_expression": "req.http.x-edge-score:compliance",
            "collection_stage": "deliver",
            "sql_type": "VARCHAR",
            "duckdb_type": "VARCHAR",
            "value_type": "string",
            "bytes_estimate": 10,
            "byte_limit": 64,
            "enabled": true,
        }),
        json!({
            "name": "edge_score_reason",
            "label": "Score Reason",
            "description": "Comma-separated list of fired scoring rules.",
            "vcl_log_expression": "req.http.x-edge-score:reason",
            "collection_stage": "deliver",
            "sql_type": "VARCHAR",
            "duckdb_type": "VARCHAR",
            "value_type": "string",
            "bytes_estimate": 60,
            "byte_limit": 384,
            "enabled": true,
        }),
        json!({
            "name": "edge_sid",
            "label": "Session ID",
            "description": "12-hex-char rotating session id from the edge scorer cookie.",
            "vcl_log_expression": "req.http.x-edge-score:sid",
            "collection_stage": "deliver",
            "sql_type": "VARCHAR",
            "duckdb_type": "VARCHAR",
            "value_type": "string",
            "bytes_estimate": 12,
            "byte_limit": 256,
            "enabled": true,
        }),
        json!({
            "name": "edge_score_rtt_us",
            "label": "Scorer Round-Trip (us)",
            "description": "Edge-observed round-trip latency for the scoring sub-fetch, in microseconds.",
            "vcl_log_expression": "req.http.x-edge-score:rtt",
            "collection_stage": "deliver",
            "sql_type": "INTEGER",
            "duckdb_type": "INTEGER",
            "value_type": "numeric",
            "bytes_estimate": 6,
            "enabled": true,
        }),
        json!({
            "name": "edge_score_exec_us",
            "label": "Scorer Exec (us)",
            "description": "Scorer-reported Wasm execution time in microseconds.",
            "vcl_log_expression": "req.http.x-edge-score:exec",
            "collection_stage": "deliver",
            "sql_type": "INTEGER",
            "duckdb_type": "INTEGER",
            "value_type": "numeric",
            "bytes_estimate": 5,
            "enabled": true,
        }),
        json!({
            "name": "edge_matrix_version",
            "label": "Matrix Version",
            "description": "Transition-matrix version (YYYY-MM-DD-suffix) that scored this request.",
            "vcl_log_expression": "req.http.x-edge-score:matrix",
            "collection_stage": "deliver",
            "sql_type": "VARCHAR",
            "duckdb_type": "VARCHAR",
            "value_type": "string",
            "bytes_estimate": 18,
            "byte_limit": 128,
            "enabled": true,
        }),
    ]
}

pub fn managed_field(field: &Value) -> bool {
    const ALLOWED_KEYS: &[&str] = &[
        "name",
        "label",
        "description",
        "vcl_log_expression",
        "collection_stage",
        "sql_type",
        "duckdb_type",
        "value_type",
        "bytes_estimate",
        "byte_limit",
        "enabled",
        "committed",
    ];
    let Some(obj) = field.as_object() else {
        return false;
    };
    if obj.keys().any(|k| !ALLOWED_KEYS.contains(&k.as_str())) {
        return false;
    }
    if let Some(v) = obj.get("label") {
        let Some(s) = v.as_str() else {
            return false;
        };
        if s.trim().is_empty() || s.chars().count() > 80 || s.chars().any(char::is_control) {
            return false;
        }
    }
    if let Some(v) = obj.get("description") {
        let Some(s) = v.as_str() else {
            return false;
        };
        if s.chars().count() > 500 || s.chars().any(char::is_control) {
            return false;
        }
    }
    if obj.get("enabled").is_some_and(|v| !v.is_boolean())
        || obj.get("committed").is_some_and(|v| !v.is_boolean())
    {
        return false;
    }
    if let Some(v) = obj.get("byte_limit") {
        if !v.is_null()
            && (v.is_boolean()
                || v.is_string()
                || !crate::catalog::integer(v)
                    .is_some_and(|n| (1..=crate::catalog::LOG_LINE_MAX_BYTES).contains(&n)))
        {
            return false;
        }
    }
    (obj.contains_key("sql_type") || obj.contains_key("duckdb_type"))
        && scoring_custom_fields().iter().any(|canonical| {
            canonical["name"] == field["name"]
                && canonical["vcl_log_expression"] == field["vcl_log_expression"]
                && canonical["collection_stage"] == field["collection_stage"]
                && obj
                    .get("sql_type")
                    .is_none_or(|v| v == &canonical["sql_type"])
                && obj.get("duckdb_type").is_none_or(|v| {
                    canonical
                        .get("duckdb_type")
                        .or_else(|| canonical.get("sql_type"))
                        .is_some_and(|expected| v == expected)
                })
                && canonical["value_type"] == field["value_type"]
                && canonical["bytes_estimate"] == field["bytes_estimate"]
        })
}

pub fn merge_scoring_custom_fields(log_fields: &mut Value) {
    let Some(custom) = log_fields["custom_fields"].as_array_mut() else {
        return;
    };
    for field in scoring_custom_fields() {
        if let Some(submitted) = custom.iter_mut().find(|v| v["name"] == field["name"]) {
            // Keep the original definition and commit flag for validate_fields to check.
            if submitted["enabled"] == false {
                submitted["enabled"] = json!(true);
            }
        } else {
            custom.push(field);
        }
    }
}

pub fn remove_scoring_custom_fields(log_fields: &mut Value) {
    if let Some(arr) = log_fields
        .get_mut("custom_fields")
        .and_then(|v| v.as_array_mut())
    {
        arr.retain(|cf| {
            cf["name"]
                .as_str()
                .is_none_or(|name| !scoring_field_names().contains(&name))
        });
    }
}

/// Encode a matrix JSON object into the FSM1 binary KV payload expected by `compute/scorer`.
pub fn serialize_kv(matrix: &Value) -> Result<Vec<u8>, Error> {
    let version = matrix["version"].as_str().unwrap_or("");
    let vocab_size = matrix["vocab_size"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| Error::new(400, "invalid_matrix_vocab_size"))?;
    if vocab_size as usize > MAX_VOCAB_SIZE {
        return Err(Error::new(400, "matrix_vocab_too_large"));
    }
    let counts = matrix["counts"]
        .as_object()
        .ok_or_else(|| Error::new(400, "invalid_matrix_counts"))?;
    let row_totals = matrix["row_totals"]
        .as_object()
        .ok_or_else(|| Error::new(400, "invalid_matrix_row_totals"))?;

    let mut routes_set: BTreeSet<&str> = BTreeSet::new();
    for (src, row) in counts {
        routes_set.insert(src.as_str());
        let row_obj = row
            .as_object()
            .ok_or_else(|| Error::new(400, "invalid_matrix_row"))?;
        for dst in row_obj.keys() {
            routes_set.insert(dst.as_str());
        }
    }
    for src in row_totals.keys() {
        routes_set.insert(src.as_str());
    }
    let sorted_routes: Vec<&str> = routes_set.into_iter().collect();
    let n_routes =
        u32::try_from(sorted_routes.len()).map_err(|_| Error::new(400, "matrix_too_large"))?;
    let mut rid: BTreeMap<&str, u32> = BTreeMap::new();
    for (idx, route) in sorted_routes.iter().enumerate() {
        rid.insert(*route, idx as u32);
    }

    let ver_bytes = version.as_bytes();
    let ver_len =
        u16::try_from(ver_bytes.len()).map_err(|_| Error::new(400, "invalid_matrix_version"))?;

    let mut out = Vec::new();
    out.extend_from_slice(b"FSM1");
    out.push(1u8);
    out.extend_from_slice(&vocab_size.to_le_bytes());
    out.extend_from_slice(&n_routes.to_le_bytes());
    out.extend_from_slice(&ver_len.to_le_bytes());
    out.extend_from_slice(ver_bytes);

    let mut blob = Vec::new();
    let mut offsets: Vec<u32> = Vec::with_capacity(sorted_routes.len() + 1);
    offsets.push(0);
    for r in &sorted_routes {
        blob.extend_from_slice(r.as_bytes());
        let off =
            u32::try_from(blob.len()).map_err(|_| Error::new(400, "matrix_blob_too_large"))?;
        offsets.push(off);
    }
    for off in offsets {
        out.extend_from_slice(&off.to_le_bytes());
    }
    out.extend_from_slice(&blob);

    for r in &sorted_routes {
        let total = row_totals.get(*r).and_then(|v| v.as_u64()).unwrap_or(0);
        compute_common::varint::put(&mut out, total);
    }

    let mut row_off: Vec<u64> = Vec::with_capacity(sorted_routes.len() + 1);
    row_off.push(0);
    let mut pair_bytes = Vec::new();
    for r in &sorted_routes {
        let mut cols: Vec<(u32, u64)> = Vec::new();
        if let Some(row) = counts.get(*r).and_then(|v| v.as_object()) {
            for (dst, cnt_val) in row {
                let col_id = *rid
                    .get(dst.as_str())
                    .ok_or_else(|| Error::new(400, "invalid_matrix_col"))?;
                let cnt = cnt_val
                    .as_u64()
                    .ok_or_else(|| Error::new(400, "invalid_matrix_count"))?;
                cols.push((col_id, cnt));
            }
        }
        cols.sort_by_key(|(col_id, _)| *col_id);
        for (col_id, cnt) in &cols {
            compute_common::varint::put(&mut pair_bytes, u64::from(*col_id));
            compute_common::varint::put(&mut pair_bytes, *cnt);
        }
        let prev = *row_off.last().unwrap_or(&0);
        row_off.push(prev + cols.len() as u64);
    }
    for off in row_off {
        compute_common::varint::put(&mut out, off);
    }
    out.extend_from_slice(&pair_bytes);
    Ok(out)
}

pub(super) fn hex_random_32(runtime: &impl Runtime) -> Result<String, Error> {
    let bytes = runtime
        .random()
        .map_err(|_| Error::new(503, "random_unavailable"))?;
    Ok(hex::encode(bytes))
}

pub(super) fn scoring_service_name(sid: &str) -> String {
    format!("Session Scoring Service for {sid}")
}

pub fn opaque_scoring_domain(runtime: &impl Runtime) -> Result<String, Error> {
    let bytes = runtime
        .random()
        .map_err(|_| Error::new(503, "random_unavailable"))?;
    Ok(format!("fla-{}.edgecompute.app", hex::encode(&bytes[..12])))
}

pub(super) fn keys_store_name(scorer_sid: &str) -> String {
    format!("scoring_keys_{scorer_sid}")
}

pub(super) fn config_store_name(scorer_sid: &str) -> String {
    format!("scoring_config_{scorer_sid}")
}

pub(super) fn matrix_store_name(scorer_sid: &str) -> String {
    format!("scoring_matrix_{scorer_sid}")
}

pub fn request_secret_ref(sid: &str) -> String {
    format!("scoring_request_secret.{sid}")
}

pub(in crate::admin) fn load_or_recover_request_secret(
    context: &Context<'_, impl Runtime>,
    service: &Service,
    token: &str,
) -> Result<Option<String>, Error> {
    let secret_ref = request_secret_ref(&service.service_id);
    match context.secret(&secret_ref) {
        Ok(secret) => return Ok(Some(secret)),
        Err(err) if err.code != "credentials_pending" => return Err(err),
        Err(_) => {}
    }
    let sc = service
        .scoring
        .as_ref()
        .filter(|sc| !sc.scoring_keys_store_id.is_empty())
        .ok_or_else(|| Error::new(409, "credentials_pending"))?;
    if context.remaining_calls() < 10 {
        return Err(Error::new(503, "backend_budget"));
    }
    verify_scoring_resources(context, &service.service_id, sc, token)?;
    let recovered = config_store_get_item(
        context,
        &sc.scoring_keys_store_id,
        REQUEST_SECRET_KEY,
        token,
    )?;
    if recovered.trim().is_empty() {
        return Err(Error::new(409, "credentials_pending"));
    }
    validate_vcl_literal(&recovered, false)?;
    put_secret(context, token, &secret_ref, &recovered)?;
    Ok(None)
}

pub(super) fn resolve_brokered_token(
    context: &Context<'_, impl Runtime>,
    service: &Service,
    optional_token: Option<&str>,
) -> Result<String, Error> {
    if let Some(tok) = optional_token.map(str::trim).filter(|t| !t.is_empty()) {
        let customer = validate_token(context, tok, Some(&service.service_id))?;
        let target = context.api(
            "GET",
            &format!("/service/{}", service.service_id),
            tok,
            None,
        )?;
        if target["customer_id"] != customer {
            return Err(Error::new(403, "wrong_account"));
        }
        put_secret(context, tok, &service.fastly_token_ref, tok)?;
        return Ok(tok.to_owned());
    }
    match context.secret(&service.fastly_token_ref) {
        Ok(tok) if !tok.is_empty() => Ok(tok),
        Err(e) if e.status >= 500 => Err(e),
        _ => Err(Error::new(403, "fastly_token_scope_insufficient")),
    }
}

pub fn service_has_scoring_pragmas(
    context: &Context<'_, impl Runtime>,
    sid: &str,
    token: &str,
) -> Option<bool> {
    let ver = reconcile::active_version(context, sid, token).ok()?;
    service_has_scoring_pragmas_at_version(context, sid, ver, token)
}

pub(super) fn service_has_scoring_pragmas_at_version(
    context: &Context<'_, impl Runtime>,
    sid: &str,
    ver: u64,
    token: &str,
) -> Option<bool> {
    let (status, body) = context
        .api_status(
            "GET",
            &format!("/service/{sid}/version/{ver}/generated_vcl"),
            token,
            None,
        )
        .ok()?;
    if !(200..300).contains(&status) {
        return None;
    }
    let content = body["content"].as_str()?;
    let has_drain = content.contains("fix_unsent_body_drain true")
        || content.contains("fix_unsent_body_drain  true");
    let has_no_body = content.contains("no_body_if_bereq_is_get_or_head true")
        || content.contains("no_body_if_bereq_is_get_or_head  true");
    Some(has_drain && has_no_body)
}

pub(super) fn append_scoring_audit(
    context: &Context<'_, impl Runtime>,
    sid: &str,
    actor: &str,
    action: &str,
    details: Value,
) {
    let key = format!("scoring:audit:{sid}");
    let now = context.runtime.now();
    let entry = json!({
        "at": rfc3339_from_secs(now),
        "ts": now,
        "actor": actor,
        "action": action,
        "details": details,
    });
    context.runtime.admin_event(json!({
        "event": "scoring.audit",
        "service_id": sid,
        "action": action,
        "actor": actor,
    }));
    if let Ok(existing) = context.get(&key) {
        let mut entries: Vec<Value> = existing
            .as_ref()
            .and_then(|r| r.value["entries"].as_array())
            .cloned()
            .unwrap_or_default();
        entries.insert(0, entry);
        entries.truncate(MAX_AUDIT_ENTRIES);
        let _ = context.cas(
            &key,
            existing.as_ref().map(|r| r.generation.as_str()),
            &json!({"entries": entries}),
        );
    }
}

pub(super) fn store_id_of(val: &Value) -> Option<String> {
    val["id"]
        .as_str()
        .or_else(|| val["data"]["id"].as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn check_scoring_store_id(runtime: &impl Runtime, store_id: &str) -> Result<(), Error> {
    if !valid_store_id(store_id) || own_stores(runtime).iter().any(|id| id == store_id) {
        return Err(Error::new(400, "invalid_scoring_store_id"));
    }
    Ok(())
}

pub(super) fn verify_single_store_ownership(
    context: &Context<'_, impl Runtime>,
    kind: &str,
    store_id: &str,
    expected_name: &str,
    token: &str,
    allow_missing: bool,
) -> Result<bool, Error> {
    check_scoring_store_id(context.runtime, store_id)?;
    let encoded = encode(store_id);
    let (status, resp) = context.api_status(
        "GET",
        &format!("/resources/stores/{kind}/{encoded}"),
        token,
        None,
    )?;
    if status == 401 || status == 403 {
        return Err(Error::new(403, "fastly_token_scope_insufficient"));
    }
    if status == 404 {
        if allow_missing {
            return Ok(false);
        }
        return Err(Error::new(400, "invalid_scoring_store_id"));
    }
    if !(200..300).contains(&status) {
        return Err(Error::new(502, "store_lookup_failed"));
    }
    let actual_name = resp["name"]
        .as_str()
        .or_else(|| resp["data"]["name"].as_str());
    if actual_name != Some(expected_name) {
        return Err(Error::new(400, "invalid_scoring_store_id"));
    }
    Ok(true)
}

pub(in crate::admin) fn verify_scoring_resources(
    context: &Context<'_, impl Runtime>,
    service_id: &str,
    sc: &ScoringConfig,
    token: &str,
) -> Result<(), Error> {
    if !valid_service_id(&sc.scoring_service_id)
        || sc.scoring_service_id == service_id
        || own_services(context.runtime)?
            .iter()
            .any(|id| id == &sc.scoring_service_id)
    {
        return Err(Error::new(400, "invalid_scoring_service_id"));
    }
    let encoded_sid = encode(&sc.scoring_service_id);
    let (svc_status, svc_body) =
        context.api_status("GET", &format!("/service/{encoded_sid}"), token, None)?;
    if svc_status == 401 || svc_status == 403 {
        return Err(Error::new(403, "fastly_token_scope_insufficient"));
    }
    if svc_status == 404 {
        return Err(Error::new(400, "invalid_scoring_service_id"));
    }
    if !(200..300).contains(&svc_status) {
        return Err(Error::new(502, "scorer_service_lookup_failed"));
    }
    let expected_svc_name = scoring_service_name(service_id);
    if svc_body["type"].as_str() != Some("wasm")
        || svc_body["name"].as_str() != Some(expected_svc_name.as_str())
    {
        return Err(Error::new(400, "invalid_scoring_service_id"));
    }
    let need_keys = sc.enabled || !sc.scoring_keys_store_id.is_empty();
    let need_cfg = sc.enabled || !sc.scoring_config_store_id.is_empty();
    let need_matrix = sc.enabled || !sc.scoring_matrix_store_id.is_empty();
    let keys_expected = keys_store_name(&sc.scoring_service_id);
    let cfg_expected = config_store_name(&sc.scoring_service_id);
    if need_keys && need_cfg {
        check_scoring_store_id(context.runtime, &sc.scoring_keys_store_id)?;
        check_scoring_store_id(context.runtime, &sc.scoring_config_store_id)?;
        let (cfg_status, cfg_resp) =
            context.api_status("GET", "/resources/stores/config", token, None)?;
        if cfg_status == 401 || cfg_status == 403 {
            return Err(Error::new(403, "fastly_token_scope_insufficient"));
        }
        if !(200..300).contains(&cfg_status) {
            return Err(Error::new(502, "store_lookup_failed"));
        }
        let items: &[Value] = if let Some(arr) = cfg_resp.as_array() {
            arr.as_slice()
        } else if let Some(arr) = cfg_resp["data"].as_array() {
            arr.as_slice()
        } else {
            &[]
        };
        for (store_id, expected_name) in [
            (sc.scoring_keys_store_id.as_str(), keys_expected.as_str()),
            (sc.scoring_config_store_id.as_str(), cfg_expected.as_str()),
        ] {
            if let Some(found) = items
                .iter()
                .find(|it| store_id_of(it).as_deref() == Some(store_id))
            {
                let actual_name = found["name"]
                    .as_str()
                    .or_else(|| found["data"]["name"].as_str());
                if actual_name != Some(expected_name) {
                    return Err(Error::new(400, "invalid_scoring_store_id"));
                }
            } else {
                verify_single_store_ownership(
                    context,
                    "config",
                    store_id,
                    expected_name,
                    token,
                    false,
                )?;
            }
        }
    } else {
        if need_keys {
            verify_single_store_ownership(
                context,
                "config",
                &sc.scoring_keys_store_id,
                &keys_expected,
                token,
                false,
            )?;
        }
        if need_cfg {
            verify_single_store_ownership(
                context,
                "config",
                &sc.scoring_config_store_id,
                &cfg_expected,
                token,
                false,
            )?;
        }
    }
    if need_matrix {
        verify_single_store_ownership(
            context,
            "kv",
            &sc.scoring_matrix_store_id,
            &matrix_store_name(&sc.scoring_service_id),
            token,
            false,
        )?;
    }
    Ok(())
}

pub(super) fn write_matrix_to_kv(
    context: &Context<'_, impl Runtime>,
    matrix_store_id: &str,
    matrix: &Value,
    token: &str,
) -> Result<(), Error> {
    if matrix_store_id.is_empty() {
        return Err(Error::new(400, "scoring_matrix_store_missing"));
    }
    check_scoring_store_id(context.runtime, matrix_store_id)?;
    let encoded_store = encode(matrix_store_id);
    let payload = serialize_kv(matrix)?;
    context.api_raw(
        "PUT",
        &format!("/resources/stores/kv/{encoded_store}/keys/{MATRIX_KEY_NAME}"),
        token,
        "application/octet-stream",
        &payload,
    )?;
    Ok(())
}

pub(super) fn config_store_get_item(
    context: &Context<'_, impl Runtime>,
    store_id: &str,
    key: &str,
    token: &str,
) -> Result<String, Error> {
    if store_id.is_empty() {
        return Ok(String::new());
    }
    check_scoring_store_id(context.runtime, store_id)?;
    let encoded_store = encode(store_id);
    let encoded_key = encode(key);
    let (status, body) = context.api_status(
        "GET",
        &format!("/resources/stores/config/{encoded_store}/item/{encoded_key}"),
        token,
        None,
    )?;
    if status == 404 {
        return Ok(String::new());
    }
    if status == 401 || status == 403 {
        return Err(Error::new(403, "fastly_token_scope_insufficient"));
    }
    if !(200..300).contains(&status) {
        return Err(Error::new(502, "config_store_read_failed"));
    }
    Ok(body["item_value"].as_str().unwrap_or("").to_owned())
}

pub(super) fn config_store_upsert_item(
    context: &Context<'_, impl Runtime>,
    store_id: &str,
    key: &str,
    value: &str,
    token: &str,
) -> Result<(), Error> {
    check_scoring_store_id(context.runtime, store_id)?;
    let encoded_store = encode(store_id);
    let encoded_key = encode(key);
    let (status, _) = context.api_status(
        "PUT",
        &format!("/resources/stores/config/{encoded_store}/item/{encoded_key}"),
        token,
        Some(json!({"item_value": value})),
    )?;
    if status == 404 {
        context.api(
            "POST",
            &format!("/resources/stores/config/{encoded_store}/item"),
            token,
            Some(json!({"item_key": key, "item_value": value})),
        )?;
        return Ok(());
    }
    if status == 401 || status == 403 {
        return Err(Error::new(403, "fastly_token_scope_insufficient"));
    }
    if !(200..300).contains(&status) {
        return Err(Error::new(502, "config_store_write_failed"));
    }
    Ok(())
}

pub(super) fn fos_json_get_with_creds(
    context: &Context<'_, impl Runtime>,
    service: &Service,
    creds: &(String, String),
    key: &str,
) -> Result<Option<Value>, Error> {
    let Some(bytes) = fos::get_object(context, service, creds, key)? else {
        return Ok(None);
    };
    let parsed: Value =
        serde_json::from_slice(&bytes).map_err(|_| Error::new(502, "fos_json_invalid"))?;
    Ok(Some(parsed))
}

pub(super) fn fos_json_get(
    context: &Context<'_, impl Runtime>,
    service: &Service,
    key: &str,
) -> Result<Option<Value>, Error> {
    let creds = fos::credentials(context, service)?;
    fos_json_get_with_creds(context, service, &creds, key)
}

pub(super) fn fos_json_put_with_creds(
    context: &Context<'_, impl Runtime>,
    service: &Service,
    creds: &(String, String),
    key: &str,
    value: &Value,
) -> Result<(), Error> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::new(500, "state_encoding_failed"))?;
    fos::put_object(context, service, creds, key, bytes)
}

pub(super) fn fos_json_put(
    context: &Context<'_, impl Runtime>,
    service: &Service,
    key: &str,
    value: &Value,
) -> Result<(), Error> {
    let creds = fos::credentials(context, service)?;
    fos_json_put_with_creds(context, service, &creds, key, value)
}

fn scoring_labels_key(service_id: &str) -> String {
    format!("scoring:labels:{service_id}")
}

pub(super) fn load_scoring_labels(
    context: &Context<'_, impl Runtime>,
    service_id: &str,
    service: &Service,
    fos_key: &str,
) -> Result<(Option<String>, Vec<Value>), Error> {
    let normalize = |mut labels: Vec<Value>| {
        for item in &mut labels {
            if item.get("sid").is_none() {
                item["sid"] = item["edge_sid"].clone();
            }
        }
        labels
    };
    if let Some(record) = context
        .runtime
        .admin_get(&scoring_labels_key(service_id))
        .map_err(|_| Error::new(503, "state_read_failed"))?
    {
        return Ok((
            Some(record.generation),
            normalize(
                record.value["labels"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default(),
            ),
        ));
    }
    let labels = fos_json_get(context, service, fos_key)?
        .and_then(|value| value["labels"].as_array().cloned())
        .unwrap_or_default();
    Ok((None, normalize(labels)))
}

pub(super) fn save_scoring_labels(
    context: &Context<'_, impl Runtime>,
    service_id: &str,
    generation: Option<&str>,
    labels: &[Value],
) -> Result<(), Error> {
    let value = json!({"labels": labels});
    let written = context
        .runtime
        .admin_cas(&scoring_labels_key(service_id), generation, &value)
        .map_err(|_| Error::new(503, "state_write_failed"))?;
    if !written {
        return Err(Error::new(409, "label_update_conflict"));
    }
    Ok(())
}

pub(super) fn scoring_fos_prefix(service: &Service) -> String {
    format!("{}processed/scoring/", crate::ingest::scope(service))
}

pub(super) fn update_scoring_snapshot(service: &mut Service) -> Result<(), Error> {
    // A scoring-only update doesn't activate staged logging edits.
    if let Some(snapshot) = service.deployed_snapshot.as_mut() {
        snapshot["scoring"] = serialize(&service.scoring)?;
        snapshot["updated_at"] = service.updated_at.into();
        snapshot["last_activated_version"] = service.last_activated_version.into();
    } else {
        service.deployed_snapshot = Some(service_snapshot_value(service)?);
    }
    Ok(())
}

pub(super) fn save_scoring_service(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &mut Service,
    actor: &str,
    event: &str,
) -> Result<String, Error> {
    update_scoring_snapshot(service)?;
    save_service(context, record, service, actor, event)?;
    let updated = context
        .get(&format!("svc:{}", service.service_id))?
        .ok_or_else(|| Error::new(503, "state_unavailable"))?;
    Ok(updated.generation)
}
