use super::config::{
    append_scoring_audit, config_store_get_item, config_store_name, default_asset_ext_regex,
    fos_json_get, fos_json_get_with_creds, fos_json_put_with_creds, hex_random_32, keys_store_name,
    matrix_store_name, merge_scoring_custom_fields, opaque_scoring_domain,
    remove_scoring_custom_fields, request_secret_ref, scoring_field_names, scoring_fos_prefix,
    scoring_service_name, store_id_of, valid_matrix_version, verify_scoring_resources,
    verify_single_store_ownership, write_matrix_to_kv, CONFIG_RESOURCE_LINK_NAME, CURRENT_KEY_HEX,
    DEBUG_LOG_KEY, KEYS_RESOURCE_LINK_NAME, MATRIX_KEY_NAME, MATRIX_RESOURCE_LINK_NAME,
    REQUEST_SECRET_KEY, SCORING_ENABLED_AT_KEY,
};
use super::vcl::{
    scorer_vcl_fingerprint, scoring_snippet_names, valid_scoring_domain, SCORING_BACKEND_API_NAME,
};
use crate::admin::{
    advance, config, encode, fence, fos, list, load_service_from, own_services,
    preserve_legacy_custom_slots, put_secret, reconcile, required, rfc3339_from_secs,
    save_job_service, save_job_service_recovery, valid_service_id, Capture, Context, Error, Job,
    Record, Runtime, Service,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;

const MAX_SCORING_DOMAIN_COLLISION_ATTEMPTS: usize = 5;

fn check_entitlement(
    context: &Context<'_, impl Runtime>,
    token: &str,
    product: &str,
    err_code: &'static str,
) -> Result<(), Error> {
    let (status, body) = context.api_status(
        "GET",
        &format!("/enabled-products/v1/{product}"),
        token,
        None,
    )?;
    if status == 401 || status == 403 {
        return Err(Error::new(403, "fastly_token_scope_insufficient"));
    }
    if status == 404 || (status == 200 && body["enabled"].as_bool() == Some(false)) {
        return Err(Error::new(403, err_code));
    }
    if !(200..300).contains(&status) {
        return Err(Error::new(502, "entitlement_check_failed"));
    }
    Ok(())
}

fn find_store_by_name(
    context: &Context<'_, impl Runtime>,
    endpoint: &str,
    name: &str,
    token: &str,
) -> Result<Option<Value>, Error> {
    let (status, resp) = context.api_status("GET", endpoint, token, None)?;
    if status == 401 || status == 403 {
        return Err(Error::new(403, "fastly_token_scope_insufficient"));
    }
    if !(200..300).contains(&status) {
        return Err(Error::new(502, "store_lookup_failed"));
    }
    let items = if let Some(arr) = resp.as_array() {
        arr.clone()
    } else if let Some(arr) = resp["data"].as_array() {
        arr.clone()
    } else {
        vec![]
    };
    Ok(items.into_iter().find(|item| item["name"] == name))
}

fn checkpoint_scoring_job_service(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &mut Service,
    job: &mut Job,
    event: &str,
    next: &str,
) -> Result<(), Error> {
    preserve_legacy_custom_slots(service, &record.value["log_fields"]);
    save_job_service(context, record, service, job, event, next)?;
    let updated = context
        .get(&format!("svc:{}", service.service_id))?
        .ok_or_else(|| Error::new(503, "state_unavailable"))?;
    job.expected_generation = updated.generation;
    Ok(())
}

fn checkpoint_scoring_rollback_service(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &mut Service,
    job: &mut Job,
    event: &str,
    next: &str,
) -> Result<(), Error> {
    preserve_legacy_custom_slots(service, &record.value["log_fields"]);
    save_job_service_recovery(context, record, service, job, event, next)?;
    let updated = context
        .get(&format!("svc:{}", service.service_id))?
        .ok_or_else(|| Error::new(503, "state_unavailable"))?;
    job.expected_generation = updated.generation;
    Ok(())
}

fn budget_yield(progressed: bool) -> Result<(), Error> {
    if progressed {
        Ok(())
    } else {
        Err(Error::new(503, "backend_budget"))
    }
}

fn ensure_scorer_service_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<(), Error> {
    let mut progressed = false;
    if !job.scorer_ownership_verified {
        reconcile::verify_managed_customer_vcl_ownership(context, service, token)?;
        job.scorer_ownership_verified = true;
        progressed = true;
        if context.remaining_calls() < 16 {
            return Ok(());
        }
    }
    check_entitlement(context, token, "kv_store", "kv_store_not_enabled")?;
    let mut current_record = record.clone();
    let name = scoring_service_name(&service.service_id);
    let mut domain = service
        .scoring
        .as_ref()
        .map(|s| s.scoring_domain.trim())
        .filter(|d| !d.is_empty())
        .map(str::to_owned);
    if domain.is_none() {
        let minted = opaque_scoring_domain(context.runtime)?;
        let mut sc = service.scoring.clone().unwrap_or_default();
        sc.scoring_domain = minted.clone();
        service.scoring = Some(sc);
        checkpoint_scoring_job_service(
            context,
            &current_record,
            service,
            job,
            "scoring.domain_assigned",
            "scorer_service",
        )?;
        current_record = context
            .get(&format!("svc:{}", service.service_id))?
            .ok_or_else(|| Error::new(503, "state_unavailable"))?;
        domain = Some(minted);
    }
    let mut domain = domain.unwrap_or_default();
    let existing_scorer_sid = service
        .scoring
        .as_ref()
        .map(|s| s.scoring_service_id.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let services = context.api("GET", "/service", token, None)?;
    let existing = existing_scorer_sid
        .as_deref()
        .and_then(|sid| {
            list(&services)
                .ok()?
                .iter()
                .find(|s| s["id"].as_str() == Some(sid))
                .cloned()
        })
        .or_else(|| {
            list(&services)
                .ok()?
                .iter()
                .find(|s| s["name"] == name)
                .cloned()
        });
    let (scorer_sid, v1_unlocked) = if let Some(svc) = existing {
        let sid = required(&svc, "id")?.to_owned();
        let encoded_sid = encode(&sid);
        let versions = context.api(
            "GET",
            &format!("/service/{encoded_sid}/version"),
            token,
            None,
        )?;
        let unlocked = list(&versions)?
            .iter()
            .find(|v| v["number"].as_u64() == Some(1))
            .is_some_and(|v| {
                v["active"].as_bool() != Some(true) && v["locked"].as_bool() != Some(true)
            });
        (sid, unlocked)
    } else {
        if context.remaining_calls() < 8 {
            return budget_yield(progressed);
        }
        let (status, created) = context.api_status(
            "POST",
            "/service",
            token,
            Some(json!({"name": name, "type": "wasm"})),
        )?;
        if status == 401 || status == 403 {
            return Err(Error::new(403, "fastly_token_scope_insufficient"));
        }
        if (400..500).contains(&status) {
            return Err(Error::new(403, "compute_not_enabled"));
        }
        if !(200..300).contains(&status) {
            return Err(Error::new(502, "scorer_service_create_failed"));
        }
        progressed = true;
        let sid = required(&created, "id")?.to_owned();
        (sid, true)
    };

    if v1_unlocked {
        let encoded_sid = encode(&scorer_sid);
        let domains = context.api(
            "GET",
            &format!("/service/{encoded_sid}/version/1/domain"),
            token,
            None,
        )?;
        let existing_domain = list(&domains)?
            .iter()
            .filter_map(|d| d["name"].as_str())
            .find(|d| valid_scoring_domain(d))
            .map(str::to_owned);
        if let Some(existing_domain) = existing_domain {
            domain = existing_domain;
        } else {
            let mut attached = false;
            for attempt in 0..MAX_SCORING_DOMAIN_COLLISION_ATTEMPTS {
                if context.remaining_calls() < 8 {
                    return budget_yield(progressed);
                }
                let (status, _) = context.api_status(
                    "POST",
                    &format!("/service/{encoded_sid}/version/1/domain"),
                    token,
                    Some(json!({"name": domain})),
                )?;
                if (200..300).contains(&status) {
                    progressed = true;
                    attached = true;
                    break;
                }
                if status == 409 {
                    if attempt + 1 == MAX_SCORING_DOMAIN_COLLISION_ATTEMPTS {
                        return Err(Error::new(409, "scoring_domain_collision"));
                    }
                    domain = opaque_scoring_domain(context.runtime)?;
                    let mut sc = service.scoring.clone().unwrap_or_default();
                    sc.scoring_domain = domain.clone();
                    service.scoring = Some(sc);
                    checkpoint_scoring_job_service(
                        context,
                        &current_record,
                        service,
                        job,
                        "scoring.domain_rotated",
                        "scorer_service",
                    )?;
                    current_record = context
                        .get(&format!("svc:{}", service.service_id))?
                        .ok_or_else(|| Error::new(503, "state_unavailable"))?;
                    progressed = true;
                    continue;
                }
                return Err(Error::new(
                    if status == 401 || status == 403 {
                        403
                    } else {
                        502
                    },
                    "fastly_api_rejected",
                ));
            }
            if !attached {
                return Err(Error::new(409, "scoring_domain_collision"));
            }
        }
        let backends = context.api(
            "GET",
            &format!("/service/{encoded_sid}/version/1/backend"),
            token,
            None,
        )?;
        let has_backend = list(&backends)?
            .iter()
            .any(|b| b["name"].as_str() == Some("placeholder_origin"));
        if !has_backend {
            if context.remaining_calls() < 8 {
                return budget_yield(progressed);
            }
            let (status, _) = context.api_status(
                "POST",
                &format!("/service/{encoded_sid}/version/1/backend"),
                token,
                Some(json!({
                    "name": "placeholder_origin",
                    "address": "127.0.0.1",
                    "port": 80,
                    "override_host": "example.com"
                })),
            )?;
            if !(200..300).contains(&status) && status != 409 {
                return Err(Error::new(
                    if status == 401 || status == 403 {
                        403
                    } else {
                        502
                    },
                    "fastly_api_rejected",
                ));
            }
            progressed = true;
        }
    }

    if context.remaining_calls() < 6 {
        return budget_yield(progressed);
    }
    let mut sc = service.scoring.clone().unwrap_or_default();
    sc.scoring_service_id = scorer_sid;
    sc.scoring_service_name = name;
    sc.scoring_domain = domain;
    if sc.exclude_url_regex.is_empty() {
        sc.exclude_url_regex = default_asset_ext_regex().to_owned();
    }
    service.scoring = Some(sc);
    checkpoint_scoring_job_service(
        context,
        &current_record,
        service,
        job,
        "scoring.scorer_service",
        "scorer_stores",
    )?;
    advance(job, "scorer_stores");
    Ok(())
}

fn store_items(resp: &Value) -> &[Value] {
    if let Some(arr) = resp.as_array() {
        arr.as_slice()
    } else if let Some(arr) = resp["data"].as_array() {
        arr.as_slice()
    } else {
        &[]
    }
}

fn ensure_scorer_stores_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<(), Error> {
    let mut progressed = false;
    let mut sc = service
        .scoring
        .clone()
        .ok_or_else(|| Error::new(409, "scoring_config_missing"))?;
    let scorer_sid = sc.scoring_service_id.clone();

    // List /resources/stores/config once for both scoring_keys and scoring_config.
    let (cfg_list_status, cfg_list_resp) =
        context.api_status("GET", "/resources/stores/config", token, None)?;
    if cfg_list_status == 401 || cfg_list_status == 403 {
        return Err(Error::new(403, "fastly_token_scope_insufficient"));
    }
    if !(200..300).contains(&cfg_list_status) {
        return Err(Error::new(502, "store_lookup_failed"));
    }
    let cfg_items = store_items(&cfg_list_resp);

    let keys_name = keys_store_name(&scorer_sid);
    let keys_store_id = if let Some(found) = cfg_items.iter().find(|it| it["name"] == keys_name) {
        store_id_of(found).ok_or_else(|| Error::new(502, "config_store_id_missing"))?
    } else {
        if context.remaining_calls() < 9 {
            return budget_yield(progressed);
        }
        let (status, created) = context.api_status(
            "POST",
            "/resources/stores/config",
            token,
            Some(json!({"name": keys_name})),
        )?;
        if (400..500).contains(&status) {
            return Err(Error::new(403, "config_store_not_enabled"));
        }
        if !(200..300).contains(&status) {
            return Err(Error::new(502, "config_store_create_failed"));
        }
        progressed = true;
        store_id_of(&created).ok_or_else(|| Error::new(502, "config_store_id_missing"))?
    };
    sc.scoring_keys_store_id = keys_store_id;

    let cfg_name = config_store_name(&scorer_sid);
    let cfg_store_id = if let Some(found) = cfg_items.iter().find(|it| it["name"] == cfg_name) {
        store_id_of(found).ok_or_else(|| Error::new(502, "config_store_id_missing"))?
    } else {
        if context.remaining_calls() < 9 {
            if service.scoring.as_ref() != Some(&sc) && context.remaining_calls() >= 6 {
                service.scoring = Some(sc);
                checkpoint_scoring_job_service(
                    context,
                    record,
                    service,
                    job,
                    "scoring.scorer_stores",
                    "scorer_stores",
                )?;
                return Ok(());
            }
            return budget_yield(progressed);
        }
        let (status, created) = context.api_status(
            "POST",
            "/resources/stores/config",
            token,
            Some(json!({"name": cfg_name})),
        )?;
        if (400..500).contains(&status) {
            return Err(Error::new(403, "config_store_not_enabled"));
        }
        if !(200..300).contains(&status) {
            return Err(Error::new(502, "config_store_create_failed"));
        }
        progressed = true;
        store_id_of(&created).ok_or_else(|| Error::new(502, "config_store_id_missing"))?
    };
    sc.scoring_config_store_id = cfg_store_id;

    let matrix_name = matrix_store_name(&scorer_sid);
    let matrix_store_id = if let Some(found) =
        find_store_by_name(context, "/resources/stores/kv", &matrix_name, token)?
    {
        store_id_of(&found).ok_or_else(|| Error::new(502, "kv_store_id_missing"))?
    } else {
        if context.remaining_calls() < 9 {
            if service.scoring.as_ref() != Some(&sc) && context.remaining_calls() >= 6 {
                service.scoring = Some(sc);
                checkpoint_scoring_job_service(
                    context,
                    record,
                    service,
                    job,
                    "scoring.scorer_stores",
                    "scorer_stores",
                )?;
                return Ok(());
            }
            return budget_yield(progressed);
        }
        let (status, created) = context.api_status(
            "POST",
            "/resources/stores/kv",
            token,
            Some(json!({"name": matrix_name})),
        )?;
        if (400..500).contains(&status) {
            return Err(Error::new(403, "kv_store_not_enabled"));
        }
        if !(200..300).contains(&status) {
            return Err(Error::new(502, "kv_store_create_failed"));
        }
        progressed = true;
        store_id_of(&created).ok_or_else(|| Error::new(502, "kv_store_id_missing"))?
    };

    sc.scoring_matrix_store_id = matrix_store_id;
    if context.remaining_calls() < 6 {
        return budget_yield(progressed);
    }
    service.scoring = Some(sc);
    checkpoint_scoring_job_service(
        context,
        record,
        service,
        job,
        "scoring.scorer_stores",
        "scorer_store_keys",
    )?;
    job.scorer_ownership_verified = true;
    advance(job, "scorer_store_keys");
    Ok(())
}

fn ensure_scorer_store_keys_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    service: &Service,
    token: &str,
) -> Result<(), Error> {
    let mut progressed = false;
    let sc = service
        .scoring
        .as_ref()
        .ok_or_else(|| Error::new(409, "scoring_config_missing"))?;
    if !job.scorer_ownership_verified {
        verify_scoring_resources(context, &service.service_id, sc, token)?;
        job.scorer_ownership_verified = true;
        progressed = true;
        if context.remaining_calls() < 14 {
            return Ok(());
        }
    }
    let keys_store_id = &sc.scoring_keys_store_id;
    let encoded_keys_store = encode(keys_store_id);

    // Write-only AES key: never stored in Cloud Secret Store or KV.
    let existing_aes = config_store_get_item(context, keys_store_id, CURRENT_KEY_HEX, token)?;
    if existing_aes.is_empty() {
        if context.remaining_calls() < 8 {
            return budget_yield(progressed);
        }
        let aes_key_hex = hex_random_32(context.runtime)?;
        context.api(
            "POST",
            &format!("/resources/stores/config/{encoded_keys_store}/item"),
            token,
            Some(json!({"item_key": CURRENT_KEY_HEX, "item_value": aes_key_hex})),
        )?;
        progressed = true;
    }

    // Shared VCL <-> scorer secret: stored in Cloud Secret Store AND scorer ConfigStore.
    let req_secret_ref = request_secret_ref(&service.service_id);
    let existing_req_secret =
        config_store_get_item(context, keys_store_id, REQUEST_SECRET_KEY, token)?;
    let req_secret = if !existing_req_secret.is_empty() {
        existing_req_secret
    } else {
        if context.remaining_calls() < 8 {
            return budget_yield(progressed);
        }
        let secret = hex_random_32(context.runtime)?;
        context.api(
            "POST",
            &format!("/resources/stores/config/{encoded_keys_store}/item"),
            token,
            Some(json!({"item_key": REQUEST_SECRET_KEY, "item_value": secret})),
        )?;
        progressed = true;
        secret
    };
    if context.remaining_calls() < 8 {
        return budget_yield(progressed);
    }
    put_secret(context, token, &req_secret_ref, &req_secret)?;

    advance(job, "scorer_store_config");
    Ok(())
}

fn ensure_scorer_store_config_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    service: &Service,
    token: &str,
) -> Result<(), Error> {
    let mut progressed = false;
    let sc = service
        .scoring
        .as_ref()
        .ok_or_else(|| Error::new(409, "scoring_config_missing"))?;
    if !job.scorer_ownership_verified {
        verify_scoring_resources(context, &service.service_id, sc, token)?;
        job.scorer_ownership_verified = true;
        progressed = true;
        if context.remaining_calls() < 14 {
            return Ok(());
        }
    }
    let scorer_sid = encode(&sc.scoring_service_id);
    let keys_store_id = &sc.scoring_keys_store_id;
    let cfg_store_id = &sc.scoring_config_store_id;
    let encoded_cfg_store = encode(cfg_store_id);
    let matrix_store_id = &sc.scoring_matrix_store_id;

    // Config store defaults (write-once scoring_enabled_at).
    if config_store_get_item(context, cfg_store_id, DEBUG_LOG_KEY, token)?.is_empty() {
        if context.remaining_calls() < 8 {
            return budget_yield(progressed);
        }
        context.api(
            "POST",
            &format!("/resources/stores/config/{encoded_cfg_store}/item"),
            token,
            Some(json!({"item_key": DEBUG_LOG_KEY, "item_value": "0"})),
        )?;
        progressed = true;
    }
    if config_store_get_item(context, cfg_store_id, SCORING_ENABLED_AT_KEY, token)?.is_empty() {
        if context.remaining_calls() < 8 {
            return budget_yield(progressed);
        }
        let now_s = context.runtime.now().to_string();
        context.api(
            "POST",
            &format!("/resources/stores/config/{encoded_cfg_store}/item"),
            token,
            Some(json!({"item_key": SCORING_ENABLED_AT_KEY, "item_value": now_s})),
        )?;
        progressed = true;
    }

    if context.remaining_calls() < 6 {
        return budget_yield(progressed);
    }
    let versions = context.api(
        "GET",
        &format!("/service/{scorer_sid}/version"),
        token,
        None,
    )?;
    let v1_unlocked = list(&versions)?
        .iter()
        .find(|v| v["number"].as_u64() == Some(1))
        .is_some_and(|v| {
            v["active"].as_bool() != Some(true) && v["locked"].as_bool() != Some(true)
        });
    if v1_unlocked
        && !sync_scorer_resource_links(
            context,
            &scorer_sid,
            1,
            [
                (KEYS_RESOURCE_LINK_NAME, keys_store_id.as_str()),
                (CONFIG_RESOURCE_LINK_NAME, cfg_store_id.as_str()),
                (MATRIX_RESOURCE_LINK_NAME, matrix_store_id.as_str()),
            ],
            token,
            &mut progressed,
        )?
    {
        return budget_yield(progressed);
    }

    job.scorer_ownership_verified = false;
    advance(job, "scorer_deploy");
    Ok(())
}

fn sync_scorer_resource_links(
    context: &Context<'_, impl Runtime>,
    scorer_sid: &str,
    version: u64,
    links: [(&str, &str); 3],
    token: &str,
    progressed: &mut bool,
) -> Result<bool, Error> {
    if context.remaining_calls() < 6 {
        return if *progressed {
            Ok(false)
        } else {
            Err(Error::new(503, "backend_budget"))
        };
    }
    let existing_res = context.api(
        "GET",
        &format!("/service/{scorer_sid}/version/{version}/resource"),
        token,
        None,
    )?;
    let existing_links = list(&existing_res)?;
    for (link_name, res_id) in links {
        if res_id.is_empty() {
            continue;
        }
        if let Some(existing) = existing_links
            .iter()
            .find(|r| r["name"].as_str() == Some(link_name))
        {
            if existing["resource_id"].as_str() == Some(res_id) {
                continue;
            }
            if context.remaining_calls() < 8 {
                return if *progressed {
                    Ok(false)
                } else {
                    Err(Error::new(503, "backend_budget"))
                };
            }
            let link_id = existing["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::new(502, "scorer_resource_link_failed"))?;
            let (del_status, _) = context.api_status(
                "DELETE",
                &format!(
                    "/service/{scorer_sid}/version/{version}/resource/{}",
                    encode(link_id)
                ),
                token,
                None,
            )?;
            if !(200..300).contains(&del_status) && del_status != 404 {
                return Err(Error::new(502, "scorer_resource_link_failed"));
            }
            *progressed = true;
        }
        if context.remaining_calls() < 8 {
            return if *progressed {
                Ok(false)
            } else {
                Err(Error::new(503, "backend_budget"))
            };
        }
        let (status, post_body) = context.api_status(
            "POST",
            &format!("/service/{scorer_sid}/version/{version}/resource"),
            token,
            Some(json!({"name": link_name, "resource_id": res_id})),
        )?;
        if (200..300).contains(&status) {
            *progressed = true;
            continue;
        }
        if status == 409 {
            let matches_body = post_body["resource_id"].as_str() == Some(res_id);
            let matches_live = if matches_body {
                true
            } else {
                let refreshed = context.api(
                    "GET",
                    &format!("/service/{scorer_sid}/version/{version}/resource"),
                    token,
                    None,
                )?;
                list(&refreshed)?.iter().any(|r| {
                    r["name"].as_str() == Some(link_name)
                        && r["resource_id"].as_str() == Some(res_id)
                })
            };
            if matches_live {
                continue;
            }
        }
        return Err(Error::new(502, "scorer_resource_link_failed"));
    }
    Ok(true)
}

fn deploy_scorer_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<(), Error> {
    if matches!(service.capture, Capture::Attached | Capture::Terraform) {
        return Err(Error::new(409, "managed_resources_not_owned"));
    }
    let mut progressed = false;
    let mut sc = service
        .scoring
        .clone()
        .ok_or_else(|| Error::new(409, "scoring_config_missing"))?;
    if !job.scorer_ownership_verified {
        reconcile::verify_managed_customer_vcl_ownership(context, service, token)?;
        verify_scoring_resources(context, &service.service_id, &sc, token)?;
        job.scorer_ownership_verified = true;
        progressed = true;
        if context.remaining_calls() < 16 {
            return Ok(());
        }
    }
    let pkg_bytes = context
        .runtime
        .scorer_package()
        .ok_or_else(|| Error::new(500, "scorer_package_missing"))?;
    let pkg_sha = compute_common::crypto::sha256_hex(&pkg_bytes);
    let scorer_sid = encode(&sc.scoring_service_id);

    let versions = context.api(
        "GET",
        &format!("/service/{scorer_sid}/version"),
        token,
        None,
    )?;
    let version_list = list(&versions)?;
    let active_ver = version_list
        .iter()
        .find(|v| v["active"].as_bool() == Some(true))
        .and_then(|v| v["number"].as_u64());
    let mut skip_upload = false;
    let mut files_hash = String::new();
    if let Some(ver) = active_ver {
        if sc.deployed_package_sha == pkg_sha && !sc.deployed_package_files_hash.is_empty() {
            let (status, pkg_meta) = context.api_status(
                "GET",
                &format!("/service/{scorer_sid}/version/{ver}/package"),
                token,
                None,
            )?;
            if (200..300).contains(&status) {
                let live_hash = pkg_meta["metadata"]["files_hash"]
                    .as_str()
                    .or_else(|| pkg_meta["metadata"]["hashsum"].as_str())
                    .unwrap_or("");
                if !live_hash.is_empty() && live_hash == sc.deployed_package_files_hash {
                    skip_upload = true;
                    files_hash = live_hash.to_owned();
                }
            }
        }
    }

    if !skip_upload {
        let base_ver = version_list
            .iter()
            .filter_map(|v| v["number"].as_u64())
            .max()
            .unwrap_or(1);
        let base_is_locked = version_list
            .iter()
            .find(|v| v["number"].as_u64() == Some(base_ver))
            .is_some_and(|v| {
                v["locked"].as_bool() == Some(true) || v["active"].as_bool() == Some(true)
            });
        let deploy_ver = if base_is_locked {
            if context.remaining_calls() < 8 {
                return budget_yield(progressed);
            }
            let cloned = context.api(
                "PUT",
                &format!("/service/{scorer_sid}/version/{base_ver}/clone"),
                token,
                None,
            )?;
            progressed = true;
            cloned["number"]
                .as_u64()
                .ok_or_else(|| Error::new(502, "scorer_clone_failed"))?
        } else {
            base_ver
        };

        if !sync_scorer_resource_links(
            context,
            &scorer_sid,
            deploy_ver,
            [
                (KEYS_RESOURCE_LINK_NAME, sc.scoring_keys_store_id.as_str()),
                (
                    CONFIG_RESOURCE_LINK_NAME,
                    sc.scoring_config_store_id.as_str(),
                ),
                (
                    MATRIX_RESOURCE_LINK_NAME,
                    sc.scoring_matrix_store_id.as_str(),
                ),
            ],
            token,
            &mut progressed,
        )? {
            return budget_yield(progressed);
        }

        if context.remaining_calls() < 11 {
            return budget_yield(progressed);
        }
        let boundary = "----fla-scorer-package-boundary";
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\n\
                 Content-Disposition: form-data; name=\"package\"; filename=\"session-scorer.tar.gz\"\r\n\
                 Content-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(&pkg_bytes);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        context.api_raw(
            "PUT",
            &format!("/service/{scorer_sid}/version/{deploy_ver}/package"),
            token,
            &format!("multipart/form-data; boundary={boundary}"),
            &body,
        )?;
        context.api(
            "PUT",
            &format!("/service/{scorer_sid}/version/{deploy_ver}/activate"),
            token,
            None,
        )?;
        progressed = true;
        let (status, pkg_meta) = context.api_status(
            "GET",
            &format!("/service/{scorer_sid}/version/{deploy_ver}/package"),
            token,
            None,
        )?;
        if (200..300).contains(&status) {
            files_hash = pkg_meta["metadata"]["files_hash"]
                .as_str()
                .or_else(|| pkg_meta["metadata"]["hashsum"].as_str())
                .unwrap_or("")
                .to_owned();
        }
        if !files_hash.is_empty() {
            sc.deployed_package_sha = pkg_sha;
            sc.deployed_package_files_hash = files_hash;
            service.scoring = Some(sc);
            checkpoint_scoring_job_service(
                context,
                record,
                service,
                job,
                "scoring.scorer_package_activated",
                "scorer_deploy",
            )?;
            return Ok(());
        }
    }

    if context.remaining_calls() < 9 {
        return budget_yield(progressed);
    }
    // Seed initial matrix in KV if FOS has matrix_latest.json (or embedded empty default).
    let latest_key = format!("{}matrix_latest.json", scoring_fos_prefix(service));
    let matrix = fos_json_get(context, service, &latest_key)?.unwrap_or_else(|| {
        json!({
            "version": "default-empty",
            "vocab_size": 0,
            "session_count": 0,
            "transition_count": 0,
            "counts": {},
            "row_totals": {},
        })
    });
    if !sc.scoring_matrix_store_id.is_empty() {
        write_matrix_to_kv(context, &sc.scoring_matrix_store_id, &matrix, token)?;
    }

    sc.deployed_package_sha = pkg_sha;
    sc.deployed_package_files_hash = files_hash;
    service.scoring = Some(sc);
    checkpoint_scoring_job_service(
        context,
        record,
        service,
        job,
        "scoring.scorer_deploy",
        "logging_reconcile",
    )?;
    advance(job, "logging_reconcile");
    Ok(())
}

fn logging_reconcile_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<(), Error> {
    reconcile::verify_managed_customer_vcl_ownership(context, service, token)?;
    let mut sc = service
        .scoring
        .clone()
        .ok_or_else(|| Error::new(409, "scoring_config_missing"))?;
    sc.enabled = true;
    sc.enabled_at = rfc3339_from_secs(context.runtime.now());
    if sc.exclude_url_regex.is_empty() {
        sc.exclude_url_regex = default_asset_ext_regex().to_owned();
    }
    sc.deployed_vcl_sha = scorer_vcl_fingerprint(
        &service.service_id,
        Some(&sc.exclude_url_regex),
        sc.enforce_status_code,
    );
    service.scoring = Some(sc);
    merge_scoring_custom_fields(&mut service.log_fields);
    service.config_version += 1;
    service.updated_at = context.runtime.now();
    checkpoint_scoring_job_service(
        context,
        record,
        service,
        job,
        "scoring.logging_reconcile",
        "discover",
    )?;
    advance(job, "discover");
    Ok(())
}

fn strip_logging_vcl_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<(), Error> {
    if job.kind == "teardown" && !job.options.remove_snippets {
        if !job.options.remove_logging {
            service.scoring = None;
            remove_scoring_custom_fields(&mut service.log_fields);
            service.config_version += 1;
            service.updated_at = context.runtime.now();
            checkpoint_scoring_job_service(
                context,
                record,
                service,
                job,
                "scoring.local_teardown",
                "remove_front",
            )?;
            advance(job, "remove_front");
            return Ok(());
        }
        reconcile::verify_managed_customer_vcl_ownership(context, service, token)?;
        service.scoring = None;
        remove_scoring_custom_fields(&mut service.log_fields);
        service.config_version += 1;
        service.updated_at = context.runtime.now();
        checkpoint_scoring_job_service(
            context,
            record,
            service,
            job,
            "scoring.keep_snippets_teardown",
            "discover",
        )?;
        advance(job, "discover");
        return Ok(());
    }
    // Verify customer VCL ownership & absence of primary/attach coexistence BEFORE cloning customer VCL
    // or deleting any Compute scorer WASM service or stores.
    let active = reconcile::verify_managed_customer_vcl_ownership(context, service, token)?;
    let versions = context.api(
        "GET",
        &format!("/service/{}/version", service.service_id),
        token,
        None,
    )?;
    let versions = list(&versions)?;
    let tag = format!("fla-job:{}", job.id);
    if versions
        .iter()
        .any(|v| v["comment"] == tag && v["active"] == true && v["number"].as_u64() == Some(active))
    {
        job.source_version = Some(active);
        job.draft_version = Some(active);
        job.clone_intent = None;
        advance(job, "scoring_strip_activate");
        return Ok(());
    }
    if let Some(draft) = versions
        .iter()
        .filter(|v| v["comment"] == tag && v["active"] != true && v["locked"] != true)
        .filter_map(|v| v["number"].as_u64())
        .filter(|&n| n > active)
        .max()
    {
        job.source_version = Some(active);
        job.draft_version = Some(draft);
        job.clone_intent = None;
        advance(job, "scoring_strip_apply");
        return Ok(());
    }
    if let Some(intent) = job.clone_intent {
        if versions
            .iter()
            .any(|v| v["number"].as_u64().is_some_and(|n| n > intent))
        {
            return Err(Error::new(409, "uncheckpointed_clone_requires_review"));
        }
        if Some(active) != job.source_version {
            return Err(Error::new(409, "active_version_changed"));
        }
        if context.remaining_calls() < 8 {
            return Err(Error::new(503, "backend_budget"));
        }
        let cloned = context.api(
            "PUT",
            &format!("/service/{}/version/{active}/clone", service.service_id),
            token,
            None,
        )?;
        let draft = cloned["number"]
            .as_u64()
            .ok_or_else(|| Error::new(502, "logging_clone_failed"))?;
        context.api(
            "PUT",
            &format!("/service/{}/version/{draft}", service.service_id),
            token,
            Some(json!({"comment": tag})),
        )?;
        job.draft_version = Some(draft);
        job.clone_intent = None;
        advance(job, "scoring_strip_apply");
    } else {
        job.source_version = Some(active);
        job.clone_intent = Some(
            versions
                .iter()
                .filter_map(|v| v["number"].as_u64())
                .max()
                .unwrap_or(active),
        );
    }
    Ok(())
}

fn strip_logging_apply_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    service: &Service,
    token: &str,
) -> Result<(), Error> {
    let mut progressed = false;
    let draft = job
        .draft_version
        .ok_or_else(|| Error::new(409, "draft_missing"))?;
    let snippets = context.api(
        "GET",
        &format!("/service/{}/version/{draft}/snippet", service.service_id),
        token,
        None,
    )?;
    let present: BTreeSet<String> = list(&snippets)?
        .iter()
        .filter_map(|v| v["name"].as_str().map(str::to_owned))
        .collect();
    for name in scoring_snippet_names() {
        if !present.contains(name) {
            continue;
        }
        if context.remaining_calls() < 8 {
            return budget_yield(progressed);
        }
        let encoded = encode(name);
        let (status, _) = context.api_status(
            "DELETE",
            &format!(
                "/service/{}/version/{draft}/snippet/{encoded}",
                service.service_id
            ),
            token,
            None,
        )?;
        if !(200..300).contains(&status) && status != 404 {
            return Err(Error::new(502, "scoring_snippet_delete_failed"));
        }
        progressed = true;
    }

    if context.remaining_calls() < 8 {
        return budget_yield(progressed);
    }
    let (status, _) = context.api_status(
        "DELETE",
        &format!(
            "/service/{}/version/{draft}/backend/{}",
            service.service_id, SCORING_BACKEND_API_NAME
        ),
        token,
        None,
    )?;
    if !(200..300).contains(&status) && status != 404 {
        return Err(Error::new(502, "scoring_backend_delete_failed"));
    }

    advance(job, "scoring_strip_activate");
    Ok(())
}

fn strip_logging_activate_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<(), Error> {
    let draft = job
        .draft_version
        .ok_or_else(|| Error::new(409, "draft_missing"))?;
    let active = reconcile::active_version(context, &service.service_id, token)?;
    if active != draft {
        if Some(active) != job.source_version {
            return Err(Error::new(409, "active_version_changed"));
        }
        let validate = context.api(
            "GET",
            &format!("/service/{}/version/{draft}/validate", service.service_id),
            token,
            None,
        )?;
        if validate["status"] != "ok" {
            return Err(Error::new(400, "draft_validation_failed"));
        }
        reconcile::activation_generation(context, job)?;
        fence(context, job)?;
        context.api(
            "PUT",
            &format!("/service/{}/version/{draft}/activate", service.service_id),
            token,
            None,
        )?;
    }
    job.source_version = Some(draft);
    if let Some(sc) = service.scoring.as_mut() {
        sc.enabled = false;
    }
    remove_scoring_custom_fields(&mut service.log_fields);
    service.config_version += 1;
    service.updated_at = context.runtime.now();
    checkpoint_scoring_job_service(
        context,
        record,
        service,
        job,
        "scoring.strip_logging_vcl",
        "scoring_delete_resources",
    )?;
    advance(job, "scoring_delete_resources");
    Ok(())
}

fn delete_scorer_resources_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    service: &Service,
    token: &str,
) -> Result<(), Error> {
    job.scorer_ownership_verified = false;
    if let Some(sc) = &service.scoring {
        if !sc.scoring_service_id.is_empty() {
            if !valid_service_id(&sc.scoring_service_id)
                || sc.scoring_service_id == service.service_id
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
            if svc_status != 404 {
                if !(200..300).contains(&svc_status) {
                    return Err(Error::new(502, "scorer_service_lookup_failed"));
                }
                let expected_name = scoring_service_name(&service.service_id);
                if svc_body["type"].as_str() != Some("wasm")
                    || svc_body["name"].as_str() != Some(expected_name.as_str())
                {
                    return Err(Error::new(400, "invalid_scoring_service_id"));
                }
                job.scorer_ownership_verified = true;
                let (status, versions) = context.api_status(
                    "GET",
                    &format!("/service/{encoded_sid}/version"),
                    token,
                    None,
                )?;
                if (200..300).contains(&status) {
                    for v in list(&versions).unwrap_or(&vec![]) {
                        if v["active"].as_bool() == Some(true) {
                            if let Some(num) = v["number"].as_u64() {
                                let _ = context.api_status(
                                    "PUT",
                                    &format!("/service/{encoded_sid}/version/{num}/deactivate"),
                                    token,
                                    None,
                                );
                            }
                        }
                    }
                }
                let (del_status, _) = context.api_status(
                    "DELETE",
                    &format!("/service/{encoded_sid}"),
                    token,
                    None,
                )?;
                if !(200..300).contains(&del_status) && del_status != 404 {
                    job.warnings.push(format!(
                        "Could not delete scoring service {}",
                        sc.scoring_service_id
                    ));
                }
            }
        }
    }
    advance(job, "scoring_delete_stores");
    Ok(())
}

fn delete_scorer_stores_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    service: &Service,
    token: &str,
) -> Result<(), Error> {
    if let Some(sc) = &service.scoring {
        for (label, store_id, expected_name) in [
            (
                "scoring_keys",
                sc.scoring_keys_store_id.as_str(),
                keys_store_name(&sc.scoring_service_id),
            ),
            (
                "scoring_config",
                sc.scoring_config_store_id.as_str(),
                config_store_name(&sc.scoring_service_id),
            ),
        ] {
            if store_id.is_empty() {
                continue;
            }
            if sc.scoring_service_id.is_empty() {
                return Err(Error::new(400, "invalid_scoring_store_id"));
            }
            let exists = verify_single_store_ownership(
                context,
                "config",
                store_id,
                &expected_name,
                token,
                true,
            )?;
            if !exists {
                continue;
            }
            if !job.scorer_ownership_verified {
                job.warnings.push(format!(
                    "Skipped deleting unverified {label} store {store_id}"
                ));
                continue;
            }
            let encoded_store = encode(store_id);
            let (status, _) = context.api_status(
                "DELETE",
                &format!("/resources/stores/config/{encoded_store}"),
                token,
                None,
            )?;
            if !(200..300).contains(&status) && status != 404 {
                job.warnings
                    .push(format!("Could not delete {label} store {store_id}"));
            }
        }
    }
    advance(job, "scoring_delete_matrix");
    Ok(())
}

fn delete_scorer_matrix_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    service: &Service,
    token: &str,
) -> Result<(), Error> {
    if let Some(sc) = &service.scoring {
        if !sc.scoring_matrix_store_id.is_empty() {
            if sc.scoring_service_id.is_empty() {
                return Err(Error::new(400, "invalid_scoring_store_id"));
            }
            let expected_name = matrix_store_name(&sc.scoring_service_id);
            let exists = verify_single_store_ownership(
                context,
                "kv",
                &sc.scoring_matrix_store_id,
                &expected_name,
                token,
                true,
            )?;
            if exists {
                if !job.scorer_ownership_verified {
                    job.warnings.push(format!(
                        "Skipped deleting unverified scoring_matrix store {}",
                        sc.scoring_matrix_store_id
                    ));
                } else {
                    let encoded_store = encode(&sc.scoring_matrix_store_id);
                    let _ = context.api_status(
                        "DELETE",
                        &format!("/resources/stores/kv/{encoded_store}/keys/{MATRIX_KEY_NAME}"),
                        token,
                        None,
                    );
                    let (status, _) = context.api_status(
                        "DELETE",
                        &format!("/resources/stores/kv/{encoded_store}"),
                        token,
                        None,
                    )?;
                    if !(200..300).contains(&status) && status != 404 {
                        job.warnings.push(format!(
                            "Could not delete scoring_matrix store {}",
                            sc.scoring_matrix_store_id
                        ));
                    }
                }
            }
        }
    }
    advance(job, "scoring_cleanup_state");
    Ok(())
}

fn cleanup_scoring_state_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<(), Error> {
    let mut progressed = false;
    // Delete scoring_request_secret.<sid> from Secret Store (best-effort).
    if let Ok(store) = config(context.runtime, "secret_store_id") {
        let req_secret_ref = request_secret_ref(&service.service_id);
        let encoded_ref = encode(&req_secret_ref);
        if let Ok((200..300, _)) = context.api_status(
            "GET",
            &format!("/resources/stores/secret/{store}/secrets/{encoded_ref}"),
            token,
            None,
        ) {
            if context.remaining_calls() < 8 {
                return budget_yield(progressed);
            }
            let _ = context.api_status(
                "DELETE",
                &format!("/resources/stores/secret/{store}/secrets/{encoded_ref}"),
                token,
                None,
            );
            context.invalidate_secret(&req_secret_ref);
            progressed = true;
        }
    }

    if job.kind == "scoring_teardown"
        || job.kind == "scoring_disable" && job.delete_matrices
        || job.kind == "teardown"
    {
        if context.remaining_calls() < 11 {
            return budget_yield(progressed);
        }
        if let Ok(creds) = fos::credentials(context, service) {
            let prefix = scoring_fos_prefix(service);
            let latest = format!("{prefix}matrix_latest.json");
            let index_key = format!("{prefix}matrices/index.json");
            let mut need_index_delete = false;
            let mut s3_write_failed = false;
            match fos_json_get_with_creds(context, service, &creds, &index_key) {
                Ok(Some(idx)) => {
                    let mut remaining = Vec::new();
                    let mut total_versions = 0usize;
                    if let Some(versions) = idx["versions"].as_array() {
                        total_versions = versions.len();
                        for entry in versions {
                            if context.remaining_calls() <= 7 {
                                remaining.push(entry.clone());
                                continue;
                            }
                            if let Some(ver) = entry["version"]
                                .as_str()
                                .filter(|v| valid_matrix_version(v))
                            {
                                if fos::delete_object(
                                    context,
                                    service,
                                    &creds,
                                    &format!("{prefix}matrices/{ver}.json"),
                                )
                                .is_ok()
                                {
                                    progressed = true;
                                }
                            }
                        }
                    }
                    if !remaining.is_empty() {
                        if remaining.len() < total_versions
                            && fos_json_put_with_creds(
                                context,
                                service,
                                &creds,
                                &index_key,
                                &json!({"versions": remaining}),
                            )
                            .is_ok()
                        {
                            return Ok(());
                        }
                        if remaining.len() == total_versions && !progressed {
                            return Err(Error::new(503, "backend_budget"));
                        }
                        s3_write_failed = true;
                        need_index_delete = true;
                    } else {
                        let index_deleted =
                            fos::delete_object(context, service, &creds, &index_key).is_ok();
                        if index_deleted {
                            progressed = true;
                        }
                        if index_deleted && context.remaining_calls() < 8 {
                            return Ok(());
                        }
                        if !index_deleted {
                            s3_write_failed = true;
                        }
                    }
                }
                Ok(None) => {}
                Err(_) => {
                    need_index_delete = true;
                }
            }
            if !s3_write_failed && context.remaining_calls() < if need_index_delete { 9 } else { 8 }
            {
                return budget_yield(progressed);
            }
            if need_index_delete
                && context.remaining_calls() >= 7
                && fos::delete_object(context, service, &creds, &index_key).is_ok()
            {
                progressed = true;
            }
            if context.remaining_calls() >= 7
                && fos::delete_object(context, service, &creds, &latest).is_ok()
            {
                progressed = true;
            }
            if (job.kind == "scoring_teardown" || job.kind == "teardown")
                && context.remaining_calls() >= 7
                && fos::delete_object(context, service, &creds, &format!("{prefix}labels.json"))
                    .is_ok()
            {
                progressed = true;
            }
        }
    }

    if context.remaining_calls() < 6 {
        return budget_yield(progressed);
    }
    service.scoring = None;
    remove_scoring_custom_fields(&mut service.log_fields);
    service.config_version += 1;
    service.updated_at = context.runtime.now();
    let next_step = if job.kind == "teardown" {
        "discover"
    } else {
        "finalize"
    };
    checkpoint_scoring_job_service(
        context,
        record,
        service,
        job,
        "scoring.cleanup_state",
        next_step,
    )?;
    advance(job, next_step);
    Ok(())
}

pub fn run_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
    token: &str,
) -> Result<bool, Error> {
    match job.step.as_str() {
        "scorer_service" => {
            ensure_scorer_service_step(context, job, record, service, token)?;
            Ok(true)
        }
        "scorer_stores" => {
            ensure_scorer_stores_step(context, job, record, service, token)?;
            Ok(true)
        }
        "scorer_store_keys" => {
            ensure_scorer_store_keys_step(context, job, service, token)?;
            Ok(true)
        }
        "scorer_store_config" => {
            ensure_scorer_store_config_step(context, job, service, token)?;
            Ok(true)
        }
        "scorer_deploy" => {
            deploy_scorer_step(context, job, record, service, token)?;
            Ok(true)
        }
        "logging_reconcile" => {
            logging_reconcile_step(context, job, record, service, token)?;
            Ok(true)
        }
        "scoring_strip_logging_vcl" => {
            strip_logging_vcl_step(context, job, record, service, token)?;
            Ok(true)
        }
        "scoring_strip_apply" => {
            strip_logging_apply_step(context, job, service, token)?;
            Ok(true)
        }
        "scoring_strip_activate" => {
            strip_logging_activate_step(context, job, record, service, token)?;
            Ok(true)
        }
        "scoring_delete_resources" => {
            delete_scorer_resources_step(context, job, service, token)?;
            Ok(true)
        }
        "scoring_delete_stores" => {
            delete_scorer_stores_step(context, job, service, token)?;
            Ok(true)
        }
        "scoring_delete_matrix" => {
            delete_scorer_matrix_step(context, job, service, token)?;
            Ok(true)
        }
        "scoring_cleanup_state" => {
            cleanup_scoring_state_step(context, job, record, service, token)?;
            Ok(true)
        }
        "scoring_rollback" => {
            rollback_failed_enable_step(context, job, record, service)?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

pub fn needs_failed_enable_rollback(job: &Job, failed_step: &str) -> bool {
    job.kind == "scoring_enable"
        && failed_step != "scoring_rollback"
        && !job.completed_steps.iter().any(|s| s == "activate")
        && (job.completed_steps.iter().any(|s| s == "logging_reconcile")
            || matches!(
                failed_step,
                "discover" | "clone" | "apply" | "validate" | "activate"
            ))
}

pub fn needs_failed_strip_rewind(job: &Job, failed_step: &str, failure_code: &str) -> bool {
    let draft_already_activated = failed_step == "scoring_strip_activate"
        && failure_code != "active_version_changed"
        && job.draft_version.is_some()
        && job.source_version == job.draft_version;
    matches!(
        job.kind.as_str(),
        "scoring_disable" | "scoring_teardown" | "teardown"
    ) && matches!(
        failed_step,
        "scoring_strip_logging_vcl" | "scoring_strip_apply" | "scoring_strip_activate"
    ) && !draft_already_activated
        && !job
            .completed_steps
            .iter()
            .any(|s| s == "scoring_strip_activate")
}

pub fn rewind_failed_strip_vcl(job: &mut Job) {
    job.step = "scoring_strip_logging_vcl".into();
    job.completed_steps.retain(|s| {
        !matches!(
            s.as_str(),
            "scoring_strip_logging_vcl" | "scoring_strip_apply" | "scoring_strip_activate"
        )
    });
    job.source_version = None;
    job.draft_version = None;
    job.clone_intent = None;
}

fn has_scoring_custom_fields(log_fields: &Value) -> bool {
    let field_names = scoring_field_names();
    log_fields["custom_fields"].as_array().is_some_and(|arr| {
        arr.iter().any(|cf| {
            cf.get("name")
                .and_then(Value::as_str)
                .is_some_and(|n| field_names.contains(&n))
        })
    })
}

fn rollback_failed_enable_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    record: &Record,
    service: &mut Service,
) -> Result<(), Error> {
    if service.scoring.as_ref().is_some_and(|sc| sc.enabled)
        || has_scoring_custom_fields(&service.log_fields)
    {
        if context.remaining_calls() < 6 {
            return Err(Error::new(503, "backend_budget"));
        }
        if let Some(sc) = service.scoring.as_mut() {
            sc.enabled = false;
        }
        remove_scoring_custom_fields(&mut service.log_fields);
        checkpoint_scoring_rollback_service(
            context,
            record,
            service,
            job,
            "scoring.enable_rolled_back",
            "logging_reconcile",
        )?;
    }
    rewind_scoring_enable_to_logging_reconcile(job);
    let code = job
        .pending_failure
        .take()
        .unwrap_or_else(|| "scoring_rollback_failed".into());
    job.status = "failed".into();
    job.error = Some(code);
    job.retry = None;
    Ok(())
}

pub fn rollback_failed_enable(
    context: &Context<'_, impl Runtime>,
    service: &mut Service,
    record: &Record,
    job: &mut Job,
) -> bool {
    let fresh_rec;
    let rec: &Record = if record.generation != job.expected_generation {
        if context.remaining_calls() < 7 {
            return false;
        }
        if let Ok((loaded_rec, loaded_svc)) = load_service_from(context, &job.service_id, true) {
            *service = loaded_svc;
            fresh_rec = loaded_rec;
            &fresh_rec
        } else {
            return false;
        }
    } else {
        if context.remaining_calls() < 6 {
            return false;
        }
        record
    };
    if service.pending_job_id.as_deref() != Some(job.id.as_str()) {
        return false;
    }
    let passed_logging_reconcile = job.kind == "scoring_enable"
        && (job.completed_steps.iter().any(|s| s == "logging_reconcile")
            || matches!(
                job.step.as_str(),
                "discover"
                    | "clone"
                    | "apply"
                    | "validate"
                    | "activate"
                    | "sync_rum"
                    | "finalize"
                    | "scoring_rollback"
            ));
    let next_step = if passed_logging_reconcile {
        "logging_reconcile".to_owned()
    } else {
        job.step.clone()
    };
    let needs_state_revert = service.scoring.as_ref().is_some_and(|sc| sc.enabled)
        || has_scoring_custom_fields(&service.log_fields);
    if needs_state_revert {
        if let Some(sc) = service.scoring.as_mut() {
            sc.enabled = false;
        }
        remove_scoring_custom_fields(&mut service.log_fields);
        if checkpoint_scoring_rollback_service(
            context,
            rec,
            service,
            job,
            "scoring.enable_rolled_back",
            &next_step,
        )
        .is_err()
        {
            return false;
        }
        if passed_logging_reconcile {
            rewind_scoring_enable_to_logging_reconcile(job);
        }
        true
    } else {
        if passed_logging_reconcile {
            rewind_scoring_enable_to_logging_reconcile(job);
        }
        true
    }
}

fn rewind_scoring_enable_to_logging_reconcile(job: &mut Job) {
    job.step = "logging_reconcile".into();
    job.completed_steps.retain(|s| {
        !matches!(
            s.as_str(),
            "logging_reconcile"
                | "discover"
                | "clone"
                | "apply"
                | "validate"
                | "activate"
                | "sync_rum"
                | "finalize"
        )
    });
    job.source_version = None;
    job.draft_version = None;
    job.clone_intent = None;
    job.changes.clear();
    job.change_cursor = 0;
}

pub fn on_job_finalized(context: &Context<'_, impl Runtime>, job: &Job, service: &Service) {
    let action = match job.kind.as_str() {
        "scoring_enable" => "scoring_enabled",
        "scoring_disable" => "scoring_disabled",
        "scoring_teardown" => "scoring_torn_down",
        _ => return,
    };
    let details = service
        .scoring
        .as_ref()
        .map(|sc| json!({"scoring_service_id": sc.scoring_service_id, "matrix_version": sc.matrix_version}))
        .unwrap_or_else(|| json!({"warnings": job.warnings}));
    append_scoring_audit(context, &service.service_id, &job.actor, action, details);
}
