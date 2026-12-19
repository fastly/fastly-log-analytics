use super::config::{
    append_scoring_audit, config_store_get_item, config_store_upsert_item, default_asset_ext_regex,
    enforce_status_code_range, fos_json_get, fos_json_get_with_creds, fos_json_put,
    fos_json_put_with_creds, hex_random_32, load_scoring_labels, merge_scoring_custom_fields,
    opaque_scoring_domain, resolve_brokered_token, save_scoring_labels, save_scoring_service,
    scoring_fos_prefix, service_has_scoring_pragmas, service_has_scoring_pragmas_at_version,
    update_scoring_snapshot, valid_matrix_version, verify_scoring_resources, write_matrix_to_kv,
    CURRENT_KEY_HEX, ENFORCE_THRESHOLD_KEY, L2_ENABLED_AT_KEY, L2_ENFORCE_ENABLED_KEY,
    PREVIOUS_KEY_HEX, SCORING_ENABLED_AT_KEY,
};
use super::vcl::{
    enforce_snippet, recv_snippet, resolve_enforce_status_code, resolve_exclude_url_regex,
    scorer_vcl_fingerprint, validate_exclude_url_regex, SCORING_ENFORCE_NAME, SCORING_RECV_NAME,
    SCORING_SNIPPET_PRIORITY,
};
use crate::admin::{
    audit_outbox_len, body, check_generation, check_unlocked, decode_ref, encode, fos,
    load_service, new_job, reconcile, reject_blocking_job, release_lease, required,
    rfc3339_from_secs, save_service_no_dr, save_service_recovery_capped, serialize, start_job,
    validate_fields, Capture, Context, Error, Lease, Request, Runtime, ScoringConfig, Service,
    AUDIT_OUTBOX_LIMIT,
};
use serde_json::{json, Value};

const L2_RAMP_DAYS: f64 = 3.0;
const L2_READINESS_DAYS: f64 = 7.0;
const MAX_MATRIX_HISTORY: usize = 50;

fn status_payload(
    context: &Context<'_, impl Runtime>,
    service: &Service,
    generation: &str,
) -> Value {
    let sid = &service.service_id;
    let current_vcl_sha = match &service.scoring {
        Some(sc) => {
            scorer_vcl_fingerprint(sid, Some(&sc.exclude_url_regex), sc.enforce_status_code)
        }
        None => scorer_vcl_fingerprint(sid, None, None),
    };
    let embedded_pkg_sha = context
        .runtime
        .scorer_package()
        .map(|b| compute_common::crypto::sha256_hex(&b));

    let (enabled, scoring_obj, drift, drift_detail, preflight_ready) = match &service.scoring {
        Some(sc) => {
            let wasm_drift = embedded_pkg_sha.as_ref().is_some_and(|sha| {
                !sc.deployed_package_sha.is_empty() && sha != &sc.deployed_package_sha
            });
            let vcl_drift =
                !sc.deployed_vcl_sha.is_empty() && sc.deployed_vcl_sha != current_vcl_sha;
            let detail = match (wasm_drift, vcl_drift) {
                (true, true) => Some("wasm+vcl"),
                (true, false) => Some("wasm"),
                (false, true) => Some("vcl"),
                (false, false) => None,
            };
            let sc_val = serde_json::to_value(sc).unwrap_or(Value::Null);
            (
                sc.enabled,
                Some(sc_val),
                wasm_drift || vcl_drift,
                detail,
                None,
            )
        }
        None => {
            let ready = if matches!(service.capture, Capture::Attached | Capture::Terraform) {
                None
            } else {
                context
                    .secret(&service.fastly_token_ref)
                    .ok()
                    .and_then(|tok| service_has_scoring_pragmas(context, sid, &tok))
            };
            (false, None, false, None, ready)
        }
    };

    let attached = matches!(service.capture, Capture::Attached | Capture::Terraform);
    let mut payload = json!({
        "service_id": sid,
        "generation": generation,
        "enabled": enabled,
        "supported": true,
        "drift_known": true,
        "scorer_drift": drift,
        "drift_detail": drift_detail,
        "preflight_pragmas_ready": preflight_ready,
        "scoring": scoring_obj,
        "capabilities": {
            "historical_analytics": true,
            "management": !attached,
            "labels": true,
            "evaluation": true,
            "thresholds": !attached,
            "matrix_versions": !attached,
            "audit": !attached,
        },
    });
    if attached {
        payload["capture"] = json!("attached");
        payload["scoring_fields_enabled"] = json!(service
            .active_log_field_ids()
            .iter()
            .any(|id| id == "edge_score"));
    }
    payload
}

fn require_scoring_enabled(service: &Service) -> Result<&ScoringConfig, Error> {
    service
        .scoring
        .as_ref()
        .filter(|sc| sc.enabled)
        .ok_or_else(|| Error::new(400, "scoring_not_enabled"))
}

fn require_scoring_mutable(
    context: &Context<'_, impl Runtime>,
    sid: &str,
    service: &Service,
) -> Result<(), Error> {
    if service.status == "torn_down" {
        return Err(Error::new(409, "service_torn_down"));
    }
    reject_blocking_job(context, service)?;
    check_unlocked(context, sid)?;
    if service.data_reset.is_some() {
        return Err(Error::new(409, "data_reset_in_progress"));
    }
    Ok(())
}

fn require_confirm(query: &str) -> Result<(), Error> {
    let confirmed = url::form_urlencoded::parse(query.as_bytes())
        .any(|(k, v)| k == "confirm" && matches!(v.as_ref(), "true" | "1" | "yes"));
    if !confirmed {
        return Err(Error::new(400, "confirm_required"));
    }
    Ok(())
}

fn build_l2_enforce_block(
    scoring_enabled_at_raw: &str,
    l2_enforce_raw: &str,
    l2_enabled_at_raw: &str,
    now_epoch: u64,
) -> Value {
    let enabled = l2_enforce_raw.trim() == "1";
    let scoring_enabled_at: Option<u64> = scoring_enabled_at_raw.trim().parse().ok();
    let l2_enabled_at: Option<u64> = l2_enabled_at_raw.trim().parse().ok();
    let deployment_age_days =
        scoring_enabled_at.map(|ts| (now_epoch.saturating_sub(ts) as f64) / 86_400.0);
    let ready = deployment_age_days.is_some_and(|d| d >= L2_READINESS_DAYS);
    let days_since_optin = l2_enabled_at.map(|ts| (now_epoch.saturating_sub(ts) as f64) / 86_400.0);
    let ramp_progress = days_since_optin
        .map(|d| (d / L2_RAMP_DAYS).clamp(0.0, 1.0))
        .unwrap_or(0.0);
    let fully_ramped = days_since_optin.is_some_and(|d| d >= L2_RAMP_DAYS);
    let warmup_days_remaining = days_since_optin.map(|d| (L2_RAMP_DAYS - d).max(0.0));
    json!({
        "available": true,
        "enabled": enabled,
        "l2_enabled_at": l2_enabled_at,
        "days_since_optin": days_since_optin,
        "ramp_progress": ramp_progress,
        "fully_ramped": fully_ramped,
        "warmup_days_remaining": warmup_days_remaining,
        "scoring_enabled_at": scoring_enabled_at,
        "deployment_age_days": deployment_age_days,
        "ready": ready,
        "ramp_days": L2_RAMP_DAYS,
        "readiness_days": L2_READINESS_DAYS,
    })
}

pub fn route(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    sid: &str,
    rest: &[&str],
    query: &str,
    request: &Request,
) -> Result<Value, Error> {
    let method = request.method.as_str();
    match (method, rest) {
        ("GET", ["status"]) => {
            let (record, service) = load_service(context, sid)?;
            Ok(status_payload(context, &service, &record.generation))
        }
        ("GET", ["config"]) => {
            let (record, service) = load_service(context, sid)?;
            let status = status_payload(context, &service, &record.generation);
            let sc = service.scoring.as_ref();
            Ok(json!({
                "status": status,
                "capabilities": status["capabilities"],
                "threshold": {
                    "threshold": sc.and_then(|s| s.threshold),
                },
                "enforce_threshold": {
                    "enforce_threshold": sc.and_then(|s| s.enforce_threshold),
                },
                "l2_enforce": {
                    "enabled": sc.and_then(|s| s.l2_enforce_enabled).unwrap_or(false),
                    "l2_enabled_at": sc.and_then(|s| s.l2_enabled_at),
                },
                "exclude_regex": {
                    "exclude_url_regex": sc.map(|s| s.exclude_url_regex.as_str()).unwrap_or(""),
                    "effective_regex": resolve_exclude_url_regex(sc.map(|s| s.exclude_url_regex.as_str())),
                },
                "enforce_status_code": {
                    "status_code": resolve_enforce_status_code(sc.and_then(|s| s.enforce_status_code)),
                },
            }))
        }
        ("POST", ["enable"]) => {
            let input: Value = if request.body.is_empty() {
                json!({})
            } else {
                body(request)?
            };
            let (record, mut service) = load_service(context, sid)?;
            if matches!(service.capture, Capture::Attached | Capture::Terraform) {
                return Err(Error::new(409, "scoring_not_supported_in_attach_mode"));
            }
            if service.status == "torn_down" {
                return Err(Error::new(409, "service_torn_down"));
            }
            require_scoring_mutable(context, sid, &service)?;
            let mut fields = service.log_fields.clone();
            merge_scoring_custom_fields(&mut fields);
            validate_fields(
                &fields,
                Some(&service.log_fields),
                &service.retired_custom_fields,
                true,
            )?;
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            let token = resolve_brokered_token(context, &service, input["token"].as_str())?;
            let active =
                reconcile::verify_managed_customer_vcl_ownership(context, &service, &token)?;
            if service_has_scoring_pragmas_at_version(context, sid, active, &token) == Some(false) {
                return Err(Error::new(409, "missing_scoring_pragmas"));
            }
            let has_persisted_domain = service
                .scoring
                .as_ref()
                .is_some_and(|sc| !sc.scoring_domain.trim().is_empty());
            if !has_persisted_domain {
                let mut sc = service.scoring.clone().unwrap_or_default();
                sc.scoring_domain = opaque_scoring_domain(context.runtime)?;
                service.scoring = Some(sc);
            }
            let mut job = new_job(context, actor, &service, "scoring_enable", false, true)?;
            job.step = "scorer_service".into();
            start_job(context, &record, &mut service, job)
        }
        ("POST", ["disable"]) => {
            let input: Value = if request.body.is_empty() {
                json!({})
            } else {
                body(request)?
            };
            let (record, mut service) = load_service(context, sid)?;
            if matches!(service.capture, Capture::Attached | Capture::Terraform) {
                return Err(Error::new(409, "scoring_not_supported_in_attach_mode"));
            }
            require_scoring_mutable(context, sid, &service)?;
            require_scoring_enabled(&service)?;
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            let _ = resolve_brokered_token(context, &service, input["token"].as_str())?;
            let mut job = new_job(context, actor, &service, "scoring_disable", false, true)?;
            job.step = "scoring_strip_logging_vcl".into();
            job.delete_matrices = input["delete_matrices"].as_bool().unwrap_or(false);
            start_job(context, &record, &mut service, job)
        }
        ("POST", ["teardown"]) => {
            let input: Value = body(request)?;
            if input["confirm_service_id"] != sid {
                return Err(Error::new(400, "typed_service_id_required"));
            }
            let (record, mut service) = load_service(context, sid)?;
            if matches!(service.capture, Capture::Attached | Capture::Terraform) {
                return Err(Error::new(409, "scoring_not_supported_in_attach_mode"));
            }
            check_generation(&record, &input)?;
            if service.scoring.is_none() {
                return Err(Error::new(400, "scoring_not_provisioned"));
            }
            require_scoring_mutable(context, sid, &service)?;
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            let _ = resolve_brokered_token(context, &service, input["token"].as_str())?;
            let mut job = new_job(context, actor, &service, "scoring_teardown", false, true)?;
            job.step = "scoring_strip_logging_vcl".into();
            job.delete_matrices = true;
            start_job(context, &record, &mut service, job)
        }
        ("GET", ["threshold"]) => {
            let (_, service) = load_service(context, sid)?;
            let threshold = service.scoring.as_ref().and_then(|s| s.threshold);
            Ok(json!({"threshold": threshold}))
        }
        ("PUT", ["threshold"]) => {
            let input: Value = body(request)?;
            let threshold = input["threshold"]
                .as_u64()
                .filter(|&v| v <= 100)
                .map(|v| v as u8)
                .ok_or_else(|| Error::new(400, "invalid_threshold"))?;
            let (record, mut service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let mut sc = require_scoring_enabled(&service)?.clone();
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            sc.threshold = Some(threshold);
            service.scoring = Some(sc);
            service.updated_at = context.runtime.now();
            let generation =
                save_scoring_service(context, &record, &mut service, actor, "scoring.threshold")?;
            append_scoring_audit(
                context,
                sid,
                actor,
                "threshold_updated",
                json!({"threshold": threshold}),
            );
            Ok(json!({"ok": true, "threshold": threshold, "generation": generation}))
        }
        ("GET", ["enforce-threshold"]) => {
            let (_, service) = load_service(context, sid)?;
            let sc = require_scoring_enabled(&service)?;
            let token = resolve_brokered_token(context, &service, None)?;
            verify_scoring_resources(context, &service.service_id, sc, &token)?;
            let raw = config_store_get_item(
                context,
                &sc.scoring_config_store_id,
                ENFORCE_THRESHOLD_KEY,
                &token,
            )?;
            let threshold: Option<u8> = raw.trim().parse().ok();
            Ok(json!({"enforce_threshold": threshold}))
        }
        ("PUT", ["enforce-threshold"]) => {
            require_confirm(query)?;
            let input: Value = body(request)?;
            let (threshold_opt, val) = match &input["enforce_threshold"] {
                Value::Null => (None, String::new()),
                v => {
                    let n = v
                        .as_u64()
                        .filter(|&n| n <= 100)
                        .ok_or_else(|| Error::new(400, "invalid_threshold"))?;
                    (Some(n as u8), n.to_string())
                }
            };
            let (record, mut service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let mut sc = require_scoring_enabled(&service)?.clone();
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            let token = resolve_brokered_token(context, &service, None)?;
            reconcile::verify_managed_customer_vcl_ownership(context, &service, &token)?;
            verify_scoring_resources(context, &service.service_id, &sc, &token)?;
            config_store_upsert_item(
                context,
                &sc.scoring_config_store_id,
                ENFORCE_THRESHOLD_KEY,
                &val,
                &token,
            )?;
            sc.enforce_threshold = threshold_opt;
            service.scoring = Some(sc);
            service.updated_at = context.runtime.now();
            let generation = save_scoring_service(
                context,
                &record,
                &mut service,
                actor,
                "scoring.enforce_threshold",
            )?;
            append_scoring_audit(
                context,
                sid,
                actor,
                "enforce_threshold_updated",
                json!({"enforce_threshold": input["enforce_threshold"]}),
            );
            Ok(json!({
                "ok": true,
                "enforce_threshold": input["enforce_threshold"],
                "generation": generation,
            }))
        }
        ("GET", ["l2-enforce"]) => {
            let (_, service) = load_service(context, sid)?;
            let sc = require_scoring_enabled(&service)?;
            let token = resolve_brokered_token(context, &service, None)?;
            verify_scoring_resources(context, &service.service_id, sc, &token)?;
            let enabled_at = config_store_get_item(
                context,
                &sc.scoring_config_store_id,
                SCORING_ENABLED_AT_KEY,
                &token,
            )?;
            let l2_enabled = config_store_get_item(
                context,
                &sc.scoring_config_store_id,
                L2_ENFORCE_ENABLED_KEY,
                &token,
            )?;
            let l2_at = config_store_get_item(
                context,
                &sc.scoring_config_store_id,
                L2_ENABLED_AT_KEY,
                &token,
            )?;
            Ok(build_l2_enforce_block(
                &enabled_at,
                &l2_enabled,
                &l2_at,
                context.runtime.now(),
            ))
        }
        ("PUT", ["l2-enforce"]) => {
            require_confirm(query)?;
            let input: Value = body(request)?;
            let enabled = input["enabled"]
                .as_bool()
                .ok_or_else(|| Error::new(400, "invalid_input"))?;
            let (record, mut service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let mut sc = require_scoring_enabled(&service)?.clone();
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            let token = resolve_brokered_token(context, &service, None)?;
            reconcile::verify_managed_customer_vcl_ownership(context, &service, &token)?;
            verify_scoring_resources(context, &service.service_id, &sc, &token)?;
            let now = context.runtime.now();
            let now_s = now.to_string();
            config_store_upsert_item(
                context,
                &sc.scoring_config_store_id,
                L2_ENFORCE_ENABLED_KEY,
                if enabled { "1" } else { "0" },
                &token,
            )?;
            let mut l2_at = config_store_get_item(
                context,
                &sc.scoring_config_store_id,
                L2_ENABLED_AT_KEY,
                &token,
            )?;
            if enabled && l2_at.is_empty() {
                config_store_upsert_item(
                    context,
                    &sc.scoring_config_store_id,
                    L2_ENABLED_AT_KEY,
                    &now_s,
                    &token,
                )?;
                l2_at = now_s;
            }
            sc.l2_enforce_enabled = Some(enabled);
            sc.l2_enabled_at = l2_at.trim().parse().ok().or(sc.l2_enabled_at);
            service.scoring = Some(sc.clone());
            service.updated_at = now;
            let _generation =
                save_scoring_service(context, &record, &mut service, actor, "scoring.l2_enforce")?;
            append_scoring_audit(
                context,
                sid,
                actor,
                if enabled {
                    "l2_enforce_enabled"
                } else {
                    "l2_enforce_disabled"
                },
                json!({"enabled": enabled}),
            );
            let enabled_at = config_store_get_item(
                context,
                &sc.scoring_config_store_id,
                SCORING_ENABLED_AT_KEY,
                &token,
            )?;
            Ok(build_l2_enforce_block(
                &enabled_at,
                if enabled { "1" } else { "0" },
                &l2_at,
                now,
            ))
        }
        ("GET", ["exclude-regex"]) => {
            let (_, service) = load_service(context, sid)?;
            let sc = service.scoring.as_ref();
            let raw = sc.map(|s| s.exclude_url_regex.as_str()).unwrap_or("");
            Ok(json!({
                "exclude_url_regex": raw,
                "effective_regex": resolve_exclude_url_regex(Some(raw)),
                "is_default": raw.trim().is_empty() || raw.trim() == default_asset_ext_regex(),
            }))
        }
        ("POST", ["exclude-regex", "validate"]) => {
            let input: Value = body(request)?;
            let raw = input["exclude_url_regex"].as_str().unwrap_or("");
            match validate_exclude_url_regex(raw) {
                Ok(cleaned) => Ok(json!({
                    "valid": true,
                    "cleaned": cleaned,
                    "effective_regex": resolve_exclude_url_regex(Some(&cleaned)),
                })),
                Err(err) => Ok(json!({
                    "valid": false,
                    "error": err,
                })),
            }
        }
        ("PUT", ["exclude-regex"]) => {
            require_confirm(query)?;
            let input: Value = body(request)?;
            let raw = input["exclude_url_regex"].as_str().unwrap_or("");
            let cleaned = validate_exclude_url_regex(raw)
                .map_err(|_| Error::new(400, "invalid_exclude_regex"))?;
            let snippet_body = recv_snippet(Some(&cleaned))?;
            let generation = apply_scoring_snippet_change(
                context,
                actor,
                sid,
                SCORING_RECV_NAME,
                &snippet_body,
                "scoring.exclude_regex",
                |sc| sc.exclude_url_regex = cleaned.clone(),
            )?;
            append_scoring_audit(
                context,
                sid,
                actor,
                "exclude_regex_updated",
                json!({"exclude_url_regex": cleaned}),
            );
            Ok(json!({
                "ok": true,
                "exclude_url_regex": cleaned,
                "effective_regex": resolve_exclude_url_regex(Some(&cleaned)),
                "generation": generation,
            }))
        }
        ("GET", ["enforce-status-code"]) => {
            let (_, service) = load_service(context, sid)?;
            let code = resolve_enforce_status_code(
                service.scoring.as_ref().and_then(|s| s.enforce_status_code),
            );
            Ok(json!({"status_code": code}))
        }
        ("PUT", ["enforce-status-code"]) => {
            require_confirm(query)?;
            let input: Value = body(request)?;
            let code = input["status_code"]
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .filter(|c| enforce_status_code_range().contains(c))
                .ok_or_else(|| Error::new(400, "invalid_status_code"))?;
            let snippet_body = enforce_snippet(Some(code));
            let generation = apply_scoring_snippet_change(
                context,
                actor,
                sid,
                SCORING_ENFORCE_NAME,
                &snippet_body,
                "scoring.enforce_status_code",
                |sc| sc.enforce_status_code = Some(code),
            )?;
            append_scoring_audit(
                context,
                sid,
                actor,
                "enforce_status_code_updated",
                json!({"status_code": code}),
            );
            Ok(json!({"ok": true, "status_code": code, "generation": generation}))
        }
        ("POST", ["rotate-key"]) => {
            require_confirm(query)?;
            let (_, service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let sc = require_scoring_enabled(&service)?;
            let token = resolve_brokered_token(context, &service, None)?;
            reconcile::verify_managed_customer_vcl_ownership(context, &service, &token)?;
            verify_scoring_resources(context, &service.service_id, sc, &token)?;
            let current =
                config_store_get_item(context, &sc.scoring_keys_store_id, CURRENT_KEY_HEX, &token)?;
            let next_key = hex_random_32(context.runtime)?;
            if !current.is_empty() {
                config_store_upsert_item(
                    context,
                    &sc.scoring_keys_store_id,
                    PREVIOUS_KEY_HEX,
                    &current,
                    &token,
                )?;
            }
            config_store_upsert_item(
                context,
                &sc.scoring_keys_store_id,
                CURRENT_KEY_HEX,
                &next_key,
                &token,
            )?;
            append_scoring_audit(context, sid, actor, "key_rotated", json!({}));
            Ok(json!({"ok": true, "message": "AES-256 cookie key rotated."}))
        }
        ("POST", ["retrain"]) => {
            if request.body.len() > 4 * 1024 * 1024 {
                return Err(Error::new(413, "body_too_large"));
            }
            let input: Value = serde_json::from_slice(&request.body)
                .map_err(|_| Error::new(400, "invalid_input"))?;
            let matrix = &input["matrix"];
            if !matrix.is_object() {
                return Err(Error::new(400, "invalid_matrix"));
            }
            let version = matrix["version"]
                .as_str()
                .filter(|v| valid_matrix_version(v))
                .ok_or_else(|| Error::new(400, "invalid_matrix_version"))?
                .to_owned();
            let (record, mut service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let mut sc = require_scoring_enabled(&service)?.clone();
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            let token = resolve_brokered_token(context, &service, None)?;
            context.confirm_with_token(&token);
            reconcile::verify_managed_customer_vcl_ownership(context, &service, &token)?;
            verify_scoring_resources(context, &service.service_id, &sc, &token)?;

            // Validate binary FSM1 encoding before writing anything.
            write_matrix_to_kv(context, &sc.scoring_matrix_store_id, matrix, &token)?;

            let creds = fos::credentials(context, &service)?;
            let prefix = scoring_fos_prefix(&service);
            let ver_key = format!("{prefix}matrices/{version}.json");
            let latest_key = format!("{prefix}matrix_latest.json");
            let index_key = format!("{prefix}matrices/index.json");

            fos_json_put_with_creds(context, &service, &creds, &ver_key, matrix)?;
            fos_json_put_with_creds(context, &service, &creds, &latest_key, matrix)?;

            let mut versions: Vec<Value> =
                fos_json_get_with_creds(context, &service, &creds, &index_key)?
                    .and_then(|v| v["versions"].as_array().cloned())
                    .unwrap_or_default();
            let now_iso = rfc3339_from_secs(context.runtime.now());
            versions.retain(|v| v["version"].as_str() != Some(&version));
            versions.insert(
                0,
                json!({
                    "version": version,
                    "created_at": now_iso,
                    "vocab_size": matrix["vocab_size"],
                    "session_count": matrix["session_count"],
                    "transition_count": matrix["transition_count"],
                    "stats": input["stats"],
                    "auc_against_labels": input["auc_against_labels"],
                }),
            );
            if versions.len() > MAX_MATRIX_HISTORY {
                for old in versions.drain(MAX_MATRIX_HISTORY..) {
                    if context.remaining_calls() <= 7 {
                        break;
                    }
                    if let Some(old_ver) =
                        old["version"].as_str().filter(|v| valid_matrix_version(v))
                    {
                        let _ = fos::delete_object(
                            context,
                            &service,
                            &creds,
                            &format!("{prefix}matrices/{old_ver}.json"),
                        );
                    }
                }
            }
            fos_json_put_with_creds(
                context,
                &service,
                &creds,
                &index_key,
                &json!({"versions": versions}),
            )?;

            sc.matrix_version = Some(version.clone());
            sc.last_retrain_at = Some(now_iso.clone());
            service.scoring = Some(sc);
            service.updated_at = context.runtime.now();
            let generation =
                save_scoring_service(context, &record, &mut service, actor, "scoring.retrain")?;
            append_scoring_audit(
                context,
                sid,
                actor,
                "matrix_retrained",
                json!({"version": version, "vocab_size": matrix["vocab_size"]}),
            );
            Ok(json!({
                "ok": true,
                "version": version,
                "retrained_at": now_iso,
                "generation": generation,
                "kv_pushed": true,
            }))
        }
        ("GET", ["matrix", "versions"]) => {
            let (_, service) = load_service(context, sid)?;
            let prefix = scoring_fos_prefix(&service);
            let index_key = format!("{prefix}matrices/index.json");
            let versions = fos_json_get(context, &service, &index_key)?
                .and_then(|v| v["versions"].as_array().cloned())
                .unwrap_or_default();
            let active_version = service
                .scoring
                .as_ref()
                .and_then(|s| s.matrix_version.clone());
            Ok(json!({"versions": versions, "active_version": active_version}))
        }
        ("GET", ["matrix", "active"]) => {
            let (_, service) = load_service(context, sid)?;
            let prefix = scoring_fos_prefix(&service);
            let latest_key = format!("{prefix}matrix_latest.json");
            let matrix = fos_json_get(context, &service, &latest_key)?;
            Ok(json!({"matrix": matrix}))
        }
        ("POST", ["matrix", "versions", "restore"]) => {
            require_confirm(query)?;
            let input: Value = body(request)?;
            let version = input["version"]
                .as_str()
                .filter(|v| valid_matrix_version(v))
                .ok_or_else(|| Error::new(400, "invalid_matrix_version"))?
                .to_owned();
            let (record, mut service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let mut sc = require_scoring_enabled(&service)?.clone();
            if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
                return Err(Error::new(409, "audit_archive_required"));
            }
            let token = resolve_brokered_token(context, &service, None)?;
            context.confirm_with_token(&token);
            reconcile::verify_managed_customer_vcl_ownership(context, &service, &token)?;
            verify_scoring_resources(context, &service.service_id, &sc, &token)?;
            let creds = fos::credentials(context, &service)?;
            let prefix = scoring_fos_prefix(&service);
            let ver_key = format!("{prefix}matrices/{version}.json");
            let matrix = fos_json_get_with_creds(context, &service, &creds, &ver_key)?
                .ok_or_else(|| Error::new(404, "matrix_version_not_found"))?;
            write_matrix_to_kv(context, &sc.scoring_matrix_store_id, &matrix, &token)?;
            fos_json_put_with_creds(
                context,
                &service,
                &creds,
                &format!("{prefix}matrix_latest.json"),
                &matrix,
            )?;
            sc.matrix_version = Some(version.clone());
            service.scoring = Some(sc);
            service.updated_at = context.runtime.now();
            let generation = save_scoring_service(
                context,
                &record,
                &mut service,
                actor,
                "scoring.matrix_restored",
            )?;
            append_scoring_audit(
                context,
                sid,
                actor,
                "matrix_restored",
                json!({"version": version}),
            );
            Ok(json!({"ok": true, "version": version, "generation": generation}))
        }
        ("GET", ["labels"]) => {
            let (_, service) = load_service(context, sid)?;
            let labels_key = format!("{}labels.json", scoring_fos_prefix(&service));
            let (_, labels) = load_scoring_labels(context, sid, &service, &labels_key)?;
            let mut n_good = 0u64;
            let mut n_bad = 0u64;
            for item in &labels {
                match item["label"].as_str() {
                    Some("good") => n_good += 1,
                    Some("bad") => n_bad += 1,
                    _ => {}
                }
            }
            Ok(json!({
                "labels": labels,
                "counts": {"good": n_good, "bad": n_bad, "total": labels.len()},
            }))
        }
        ("POST", ["labels"]) => {
            let input: Value = body(request)?;
            let edge_sid = input["edge_sid"]
                .as_str()
                .or_else(|| input["sid"].as_str())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| Error::new(400, "invalid_input"))?
                .to_owned();
            let label = required(&input, "label")?.to_owned();
            if !matches!(label.as_str(), "good" | "bad" | "neutral") {
                return Err(Error::new(400, "invalid_label"));
            }
            let (_, service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let labels_key = format!("{}labels.json", scoring_fos_prefix(&service));
            let (generation, mut labels) =
                load_scoring_labels(context, sid, &service, &labels_key)?;
            let id = hex_random_32(context.runtime)?;
            let now_iso = rfc3339_from_secs(context.runtime.now());
            let item = json!({
                "id": &id[..16],
                "sid": edge_sid,
                "edge_sid": edge_sid,
                "label": label,
                "notes": input["notes"].as_str().unwrap_or(""),
                "created_by": actor,
                "created_at": now_iso,
            });
            labels.retain(|l| l["edge_sid"] != item["edge_sid"]);
            labels.insert(0, item.clone());
            save_scoring_labels(context, sid, generation.as_deref(), &labels)?;
            fos_json_put(context, &service, &labels_key, &json!({"labels": labels}))?;
            append_scoring_audit(
                context,
                sid,
                actor,
                "label_created",
                json!({"edge_sid": item["edge_sid"], "label": item["label"]}),
            );
            Ok(json!({"ok": true, "label": item}))
        }
        ("PATCH", ["labels", label_id]) => {
            let input: Value = body(request)?;
            let (_, service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let labels_key = format!("{}labels.json", scoring_fos_prefix(&service));
            let (generation, mut labels) =
                load_scoring_labels(context, sid, &service, &labels_key)?;
            let Some(found) = labels.iter_mut().find(|l| l["id"] == *label_id) else {
                return Err(Error::new(404, "label_not_found"));
            };
            if let Some(label) = input["label"].as_str() {
                if !matches!(label, "good" | "bad" | "neutral") {
                    return Err(Error::new(400, "invalid_label"));
                }
                found["label"] = label.into();
            }
            if let Some(notes) = input["notes"].as_str() {
                found["notes"] = notes.into();
            }
            let updated = found.clone();
            save_scoring_labels(context, sid, generation.as_deref(), &labels)?;
            fos_json_put(context, &service, &labels_key, &json!({"labels": labels}))?;
            Ok(json!({"ok": true, "label": updated}))
        }
        ("DELETE", ["labels", label_id]) => {
            let (_, service) = load_service(context, sid)?;
            require_scoring_mutable(context, sid, &service)?;
            let labels_key = format!("{}labels.json", scoring_fos_prefix(&service));
            let (generation, mut labels) =
                load_scoring_labels(context, sid, &service, &labels_key)?;
            let before = labels.len();
            labels.retain(|l| l["id"] != *label_id);
            if labels.len() == before {
                return Err(Error::new(404, "label_not_found"));
            }
            save_scoring_labels(context, sid, generation.as_deref(), &labels)?;
            fos_json_put(context, &service, &labels_key, &json!({"labels": labels}))?;
            Ok(json!({"ok": true}))
        }
        ("GET", ["audit"]) => {
            let _ = load_service(context, sid)?;
            let key = format!("scoring:audit:{sid}");
            let entries = context
                .get(&key)?
                .and_then(|r| r.value["entries"].as_array().cloned())
                .unwrap_or_default();
            Ok(json!({"entries": entries}))
        }
        _ => Err(Error::new(404, "not_found")),
    }
}

fn apply_scoring_snippet_change(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    sid: &str,
    snippet_name: &str,
    snippet_body: &str,
    event: &str,
    mutate_sc: impl FnOnce(&mut ScoringConfig),
) -> Result<String, Error> {
    let (record, mut service) = load_service(context, sid)?;
    require_scoring_mutable(context, sid, &service)?;
    let mut sc = require_scoring_enabled(&service)?.clone();
    if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
        return Err(Error::new(409, "audit_archive_required"));
    }
    let token = resolve_brokered_token(context, &service, None)?;
    context.confirm_with_token(&token);
    let previous_active_version =
        reconcile::verify_managed_customer_vcl_ownership(context, &service, &token)?;

    let lease_key = format!("reconcile_lock:{sid}");
    let lease_record = context.get(&lease_key)?;
    let old_lease: Lease = lease_record
        .as_ref()
        .map(|r| decode_ref(&r.value))
        .transpose()?
        .unwrap_or_default();
    let now = context.runtime.now();
    if old_lease.expires_at > now {
        return Err(Error::new(409, "service_locked"));
    }
    let lease = Lease {
        job_id: format!("scoring_config:{now}"),
        fence: old_lease.fence + 1,
        expires_at: now + 60,
    };
    context.cas(
        &lease_key,
        lease_record.as_ref().map(|r| r.generation.as_str()),
        &serialize(&lease)?,
    )?;

    let result = (|| -> Result<String, Error> {
        let previous_service = service.clone();
        mutate_sc(&mut sc);
        sc.deployed_vcl_sha =
            scorer_vcl_fingerprint(sid, Some(&sc.exclude_url_regex), sc.enforce_status_code);
        service.scoring = Some(sc);
        service.updated_at = context.runtime.now();
        save_service_no_dr(context, &record, &service, actor, event)?;
        let mid_record = context
            .get(&format!("svc:{sid}"))?
            .ok_or_else(|| Error::new(503, "state_unavailable"))?;

        let activated_draft = match update_single_snippet_at_version_and_activate(
            context,
            sid,
            previous_active_version,
            &token,
            snippet_name,
            "recv",
            SCORING_SNIPPET_PRIORITY,
            snippet_body,
        ) {
            Ok(draft) => draft,
            Err(err) => {
                if let Ok(active) = reconcile::active_version(context, sid, &token) {
                    if active != previous_active_version {
                        let _ = context.api(
                            "PUT",
                            &format!("/service/{sid}/version/{previous_active_version}/activate"),
                            &token,
                            None,
                        );
                    }
                }
                let _ = save_service_recovery_capped(
                    context,
                    &mid_record,
                    &previous_service,
                    actor,
                    "scoring.snippet_rolled_back",
                );
                return Err(err);
            }
        };

        service.last_activated_version = Some(activated_draft);
        update_scoring_snapshot(&mut service)?;
        if let Err(err) = save_service_recovery_capped(context, &mid_record, &service, actor, event)
        {
            let _ = context.api(
                "PUT",
                &format!("/service/{sid}/version/{previous_active_version}/activate"),
                &token,
                None,
            );
            let _ = save_service_recovery_capped(
                context,
                &mid_record,
                &previous_service,
                actor,
                "scoring.snippet_rolled_back",
            );
            return Err(err);
        }
        let updated = context
            .get(&format!("svc:{sid}"))?
            .ok_or_else(|| Error::new(503, "state_unavailable"))?;
        Ok(updated.generation)
    })();

    release_lease(context, &lease_key, &lease);
    result
}

#[allow(clippy::too_many_arguments)]
fn update_single_snippet_at_version_and_activate(
    context: &Context<'_, impl Runtime>,
    sid: &str,
    active: u64,
    token: &str,
    snippet_name: &str,
    snippet_type: &str,
    priority: i64,
    content: &str,
) -> Result<u64, Error> {
    let cloned = context.api(
        "PUT",
        &format!("/service/{sid}/version/{active}/clone"),
        token,
        None,
    )?;
    let draft = cloned["number"]
        .as_u64()
        .ok_or_else(|| Error::new(502, "logging_clone_failed"))?;
    let body = json!({
        "name": snippet_name,
        "type": snippet_type,
        "priority": priority,
        "content": content,
        "dynamic": 0,
    });
    let encoded = encode(snippet_name);
    let (status, _) = context.api_status(
        "PUT",
        &format!("/service/{sid}/version/{draft}/snippet/{encoded}"),
        token,
        Some(body.clone()),
    )?;
    if status == 404 {
        context.api(
            "POST",
            &format!("/service/{sid}/version/{draft}/snippet"),
            token,
            Some(body),
        )?;
    } else if !(200..300).contains(&status) {
        return Err(Error::new(502, "snippet_update_failed"));
    }
    let validate = context.api(
        "GET",
        &format!("/service/{sid}/version/{draft}/validate"),
        token,
        None,
    )?;
    if validate["status"] != "ok" {
        return Err(Error::new(400, "draft_validation_failed"));
    }
    context.api(
        "PUT",
        &format!("/service/{sid}/version/{draft}/activate"),
        token,
        None,
    )?;
    Ok(draft)
}
