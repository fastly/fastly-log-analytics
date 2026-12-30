pub mod bot_sources;
pub mod dr;
pub mod fixture;
mod fos;
mod history;
pub mod logs;
mod model;
mod reconcile;
pub mod reset;
pub mod schedule;
pub mod scoring;
pub mod stage;
mod terraform;
pub mod transport;

use crate::{
    http::{Request, Response},
    shell::{Runtime, VcpuSpan},
    telemetry::{
        self,
        flush::{self as log_flush, FlushStatus, FlushTarget},
        write_log, LogBuffer, WritableLogKind,
    },
};
use base64::Engine;
pub use fos::{canonical_path as fos_path, signed_headers as fos_headers};
use model::*;
pub use model::{
    valid_bucket, valid_prefix, valid_service_id, Capture, CronRun, DataReset, Job, RawRecord,
    Record, ResetPhase, RetiredCustomField, Service, REGIONS,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use transport::{encode, list, Context};
pub use transport::{
    kv_write_delay_ms, ApiRawRequest, ApiRequest, ApiResponse, BackendBudget, FosRequest,
    FosResponse,
};

#[derive(Debug)]
pub struct Error {
    pub status: u16,
    pub code: &'static str,
    pub retry: Option<RetryState>,
}
impl Error {
    pub fn new(status: u16, code: &'static str) -> Self {
        Self {
            status,
            code,
            retry: None,
        }
    }
}

pub fn handle(runtime: &impl Runtime, actor: &str, request: &Request) -> Response {
    handle_audited(runtime, actor, request).0
}

pub(crate) fn services_for_bootstrap(runtime: &impl Runtime) -> Response {
    let context = Context::new(runtime);
    let (status, body) = match services(&context, false) {
        Ok(body) => (200, body),
        Err(error) => (
            error.status,
            json!({"detail":error.code,"error":error.code}),
        ),
    };
    Response::json(status, &body)
}

/// The response plus the `(action, target)` the shell records in the admin audit log.
pub fn handle_audited(
    runtime: &impl Runtime,
    actor: &str,
    request: &Request,
) -> (Response, Option<(&'static str, String)>) {
    let context = Context::new(runtime);
    let result = route(&context, actor, request);
    let (status, body) = match result {
        Ok(body) => (200, body),
        Err(error) => (
            error.status,
            json!({"detail":error.code,"error":error.code}),
        ),
    };
    let audit = (status == 200).then(|| admin_audit(request)).flatten();
    let response = Response::json(status, &body);
    (response, audit)
}

fn admin_audit(request: &Request) -> Option<(&'static str, String)> {
    let path = request.path.split('?').next().unwrap_or_default();
    let parts: Vec<_> = path.split('/').filter(|part| !part.is_empty()).collect();
    match (request.method.as_str(), parts.as_slice()) {
        ("POST", ["api", "admin", "services", sid, "delete-data"]) => {
            Some(("delete_data_started", (*sid).to_owned()))
        }
        ("POST", ["api", "admin", "services", sid, "delete-data", "cancel"]) => {
            Some(("delete_data_cancelled", (*sid).to_owned()))
        }
        (
            "POST",
            ["api", "services", sid, "scoring", "enable"]
            | ["api", "admin", "services", sid, "scoring", "enable"],
        ) => Some(("scoring_enable_started", (*sid).to_owned())),
        (
            "POST",
            ["api", "services", sid, "scoring", "disable"]
            | ["api", "admin", "services", sid, "scoring", "disable"],
        ) => Some(("scoring_disable_started", (*sid).to_owned())),
        (
            "POST",
            ["api", "services", sid, "scoring", "teardown"]
            | ["api", "admin", "services", sid, "scoring", "teardown"],
        ) => Some(("scoring_teardown_started", (*sid).to_owned())),
        (
            "POST",
            ["api", "services", sid, "scoring", "retrain"]
            | ["api", "admin", "services", sid, "scoring", "retrain"],
        ) => Some(("scoring_retrained", (*sid).to_owned())),
        (
            "POST",
            ["api", "services", sid, "scoring", "rotate-key"]
            | ["api", "admin", "services", sid, "scoring", "rotate-key"],
        ) => Some(("scoring_key_rotated", (*sid).to_owned())),
        ("POST", ["api", "admin", "provision", "recover"]) => {
            Some(("provision_recovered", "install".to_owned()))
        }
        _ => None,
    }
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, Error> {
    serde_json::from_value(value).map_err(|_| Error::new(400, "invalid_input"))
}
fn decode_ref<T: DeserializeOwned>(value: &Value) -> Result<T, Error> {
    T::deserialize(value).map_err(|_| Error::new(400, "invalid_input"))
}
fn body<T: DeserializeOwned>(request: &Request) -> Result<T, Error> {
    if request.body.len() > 65_536 {
        return Err(Error::new(413, "body_too_large"));
    }
    request.json().map_err(|_| Error::new(400, "invalid_input"))
}
fn serialize(value: &impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(value).map_err(|_| Error::new(500, "state_encoding_failed"))
}
/// A service record as stored: its `log_fields` are resolved here, on save, and nowhere on read.
fn serialize_service(service: &Service) -> Result<Value, Error> {
    let mut value = serialize(service)?;
    value["active_log_field_ids"] =
        json!(crate::catalog::active_log_field_ids(&service.log_fields));
    Ok(value)
}
fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::new(400, "invalid_input"))
}
fn config(runtime: &impl Runtime, key: &str) -> Result<String, Error> {
    runtime
        .config(key)
        .map_err(|_| Error::new(503, "config_unavailable"))?
        .filter(|value| valid_service_id(value) || key == "install_name")
        .ok_or_else(|| Error::new(503, "install_configuration_missing"))
}
fn owner(runtime: &impl Runtime) -> Result<String, Error> {
    config(runtime, "fla_service_id")
}
fn resource_owner(service: &Service) -> String {
    format!("fla-owner:{}:{}", service.owner, service.service_id)
}

fn load_service(
    context: &Context<'_, impl Runtime>,
    sid: &str,
) -> Result<(Record, Service), Error> {
    load_service_from(context, sid, false)
}

fn normalize_service_runtime_fields(service: &mut Service) {
    if service.compression_codec.is_empty() {
        service.compression_codec = "zstd".into();
    }
    if matches!(service.wire_format.as_str(), "" | "json") {
        service.wire_format = "array".into();
    }
    let min = crate::logging::MIN_LOG_PERIOD as u32;
    service.log_period = service.log_period.max(min);
    service.rum.log_period = service.rum.log_period.max(min);
}

fn load_service_from(
    context: &Context<'_, impl Runtime>,
    sid: &str,
    confirmed: bool,
) -> Result<(Record, Service), Error> {
    if !valid_service_id(sid) {
        return Err(Error::new(400, "invalid_service_id"));
    }
    let key = format!("svc:{sid}");
    let record = if confirmed {
        context.get_confirmed(&key)?
    } else {
        context.get(&key)?
    }
    .ok_or_else(|| Error::new(404, "service_not_found"))?;
    let mut service: Service = decode_ref(&record.value)?;
    normalize_service_runtime_fields(&mut service);
    if service.owner != owner(context.runtime)? {
        return Err(Error::new(403, "service_not_owned"));
    }
    Ok((record, service))
}
fn install(context: &Context<'_, impl Runtime>) -> Result<(Option<Record>, Install), Error> {
    let record = context.get("admin:install")?;
    let value = record
        .as_ref()
        .map(|r| decode_ref(&r.value))
        .transpose()?
        .unwrap_or_default();
    Ok((record, value))
}

fn route(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    request: &Request,
) -> Result<Value, Error> {
    let (path, query) = request.path.split_once('?').unwrap_or((&request.path, ""));
    let path = path.trim_end_matches('/');
    let parts: Vec<_> = path.split('/').filter(|part| !part.is_empty()).collect();
    match (request.method.as_str(), parts.as_slice()) {
        ("GET", ["api", "services"] | ["api", "admin", "services"]) => services(context, true),
        ("GET", ["api", "admin", "services", sid]) => {
            let (record, service) = load_service(context, sid)?;
            let job = service
                .pending_job_id
                .as_ref()
                .map(|id| load_job(context, id).map(|(_, j)| public_job(&j)))
                .transpose()?;
            let mut value = service_value(&service, &record.generation);
            value["log_format_history"] = history::formats(&record.value);
            Ok(json!({"service":value,"generation":record.generation,"job":job}))
        }
        ("PATCH", ["api", "admin", "services", sid]) => {
            patch_service(context, actor, sid, body(request)?)
        }
        ("POST", ["api", "admin", "services", sid, "reconcile"]) => {
            reconcile_service(context, actor, sid, body(request)?)
        }
        ("GET", ["api", "provision", "ngwaf-workspaces"]) => {
            let token = request
                .header("authorization")
                .and_then(|h| {
                    h.strip_prefix("Bearer ")
                        .or_else(|| h.strip_prefix("bearer "))
                })
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    let sid = crate::http::query_value(query, "service_id");
                    let svc = match sid.as_deref() {
                        Some(sid) => load_service(context, sid).ok().map(|(_, s)| s),
                        None => active_service(context.runtime).ok().flatten(),
                    }?;
                    context
                        .runtime
                        .secret(&svc.fastly_token_ref)
                        .ok()
                        .flatten()
                        .filter(|t| !t.is_empty())
                })
                .ok_or_else(|| Error::new(400, "fastly_token_required"))?;
            let (status, body) = context.api_status("GET", "/ngwaf/v1/workspaces", &token, None)?;
            if status == 401 || status == 403 {
                return Err(Error::new(400, "ngwaf_token_invalid"));
            }
            if !(200..300).contains(&status) {
                return Err(Error::new(400, "ngwaf_api_error"));
            }
            let workspaces: Vec<Value> = body["data"]
                .as_array()
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|w| {
                            let id = w["id"].as_str().filter(|s| !s.is_empty())?;
                            let name = w["name"].as_str().unwrap_or(id);
                            Some(json!({
                                "id": id,
                                "name": name,
                                "description": w["description"].as_str().unwrap_or(""),
                            }))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let mut result = json!({"workspaces": workspaces});
            if workspaces.is_empty() {
                if let Ok((200..=299, info)) =
                    context.api_status("GET", "/tokens/self", &token, None)
                {
                    if info["user_id"].as_str().is_none_or(|id| id.is_empty()) {
                        result["error_hint"] = json!(
                            "You are using an Automation Token (Service Account). Fastly Automation Tokens do not have access to Next-Gen WAF (NGWAF) data. Use a Personal API Token with Security permissions."
                        );
                    }
                }
            }
            Ok(result)
        }
        ("PATCH", ["api", "provision", "services", sid, "ngwaf-workspace"]) => {
            let input: Value = body(request)?;
            let workspace_id = input["ngwaf_workspace_id"]
                .as_str()
                .map(str::trim)
                .filter(|w| !w.is_empty())
                .map(str::to_owned);
            let (record, mut service) = load_service(context, sid)?;
            service.ngwaf_workspace_id = workspace_id.clone();
            service.updated_at = context.runtime.now();
            service.config_version += 1;
            save_service_recovery_capped(
                context,
                &record,
                &service,
                actor,
                "ngwaf_workspace.updated",
            )?;
            Ok(json!({"ok": true, "ngwaf_workspace_id": workspace_id}))
        }
        ("POST", ["api", "admin", "provision", "services"] | ["api", "provision", "services"]) => {
            let input: Value = body(request)?;
            let token = required(&input, "token")?;
            let customer = validate_token(context, token, None)?;
            let values = context.api("GET", "/service", token, None)?;
            let own = own_services(context.runtime)?;
            let services:Vec<_>=list(&values)?.iter()
                .filter(|s| s["type"]=="vcl" && s["customer_id"]==customer && s["id"].as_str().is_some_and(|id|!own.iter().any(|v|v==id)))
                .map(|s|json!({"id":s["id"],"name":s["name"],"type":"vcl","customer_id":s["customer_id"]})).collect();
            Ok(json!({"services":services,"customer_id":customer}))
        }
        ("POST", ["api", "admin", "provision", "validate"] | ["api", "provision", "validate"]) => {
            let input: Value = body(request)?;
            let sid = required(&input, "service_id")?;
            let token = required(&input, "token")?;
            let capture: Capture = match &input["capture"] {
                Value::Null => Capture::Managed,
                value => Deserialize::deserialize(value)
                    .map_err(|_| Error::new(400, "invalid_capture"))?,
            };
            let (service, snippets, conditions, token_info, endpoint_cmcd, endpoint_scoring) =
                preflight(
                    context,
                    token,
                    sid,
                    input["logging_endpoint_name"].as_str(),
                    capture,
                )?;
            if let Some(bucket) = input["fos_bucket"].as_str() {
                if !valid_bucket(bucket) {
                    return Err(Error::new(400, "invalid_bucket"));
                }
            }
            if let Some(region) = input["fos_region"].as_str() {
                if !crate::catalog::is_valid_fos_region(region) {
                    return Err(Error::new(400, "invalid_region"));
                }
            }
            if let Some(prefix) = input["fos_prefix"].as_str() {
                if !valid_prefix(prefix) {
                    return Err(Error::new(400, "invalid_prefix"));
                }
            }
            let default_bucket = context
                .get(&format!("svc:{sid}"))?
                .and_then(|record| record.value["fos_bucket"].as_str().map(str::to_owned))
                .filter(|bucket| valid_bucket(bucket))
                .map_or_else(|| opaque_bucket_name(context.runtime), Ok)?;
            let mut result = json!({
                "valid": true,
                "service": {"id": sid, "name": service["name"]},
                "service_name": service["name"],
                "customer_id": service["customer_id"],
                "token_info": token_info,
                "defaults": {
                    "endpoint_name": "Fastly Object Storage Logs",
                    "fos_region": "us-east-1",
                    "fos_bucket_name": default_bucket,
                    "fos_prefix": "",
                    "sample_rate": 100,
                    "edge_only": false,
                    "log_period": "1 minute",
                },
            });
            if capture == Capture::Attached {
                let fields = if input["log_fields"].is_object() {
                    input["log_fields"].clone()
                } else {
                    default_fields()
                };
                let bodies: Vec<&str> = snippets
                    .iter()
                    .filter_map(|v| v["content"].as_str().or_else(|| v["body"].as_str()))
                    .collect();
                let missing =
                    crate::logging::uncaptured_fields(&json!({"log_fields":fields}), &bodies)
                        .map_err(|_| Error::new(400, "invalid_log_fields"))?;
                let rum_present = conditions.iter().any(|v| v["name"] == "rum_log_condition")
                    || snippets
                        .iter()
                        .any(|v| v["name"].as_str().is_some_and(|n| n.contains("RUM")));
                let cmcd_present = bodies
                    .iter()
                    .any(|b| b.to_ascii_lowercase().contains("req.http.x-cmcd:"))
                    || snippets.iter().any(|v| v["name"] == "CMCD Extraction")
                    || endpoint_cmcd;
                let scoring_present = bodies.iter().any(|b| {
                    b.lines().any(|line| {
                        let lower = line.trim_start().to_ascii_lowercase();
                        !lower.starts_with("unset ")
                            && (lower.contains("set req.http.x-edge-score:")
                                || lower.contains("req.http.x-edge-score:score"))
                    })
                }) || snippets.iter().any(|v| {
                    v["name"]
                        .as_str()
                        .is_some_and(scoring::is_scoring_snippet_name)
                }) || endpoint_scoring;
                result["capture"] = json!({
                    "mode": "attached",
                    "missing_fields": missing,
                    "rum_present": rum_present,
                    "cmcd_present": cmcd_present,
                    "scoring_present": scoring_present,
                });
            }
            Ok(result)
        }
        ("POST", ["api", "admin", "provision", "execute"] | ["api", "provision", "execute"]) => {
            provision(context, actor, body(request)?)
        }
        ("POST", ["api", "admin", "provision", "teardown"] | ["api", "provision", "teardown"]) => {
            teardown(context, actor, body(request)?)
        }
        ("POST", ["api", "admin", "provision", "recover"]) => {
            dr::recover(context, actor, body(request)?)
        }
        ("POST", ["api", "admin", "services", sid, "delete-data"]) => {
            reset::start(context, actor, sid, body(request)?)
        }
        ("GET", ["api", "admin", "services", sid, "delete-data"]) => reset::status(context, sid),
        ("POST", ["api", "admin", "services", sid, "delete-data", "cancel"]) => {
            reset::cancel(context, actor, sid)
        }
        ("GET", ["api", "admin", "jobs", id]) => {
            Ok(json!({"job":public_job(&load_job(context,id)?.1)}))
        }
        ("POST", ["api", "admin", "jobs", id, "step"]) => {
            let _: serde_json::Map<String, Value> = body(request)?;
            step(context, id, false)
        }
        ("POST", ["api", "admin", "jobs", id, "retry"]) => {
            let _: serde_json::Map<String, Value> = body(request)?;
            retry_job(context, id)
        }
        ("GET", ["api", "log-fields", "catalog"]) => Ok(json!({
            "fields":crate::catalog::get_catalog_for_api(None),"groups":crate::catalog::get_groups_for_api(),
            "insights":crate::catalog::get_insights_for_api(),
            "default_config":default_fields(),"presets":crate::catalog::get_presets_for_api(),
        })),
        (
            "GET",
            ["api", "admin", "log-fields", "config"] | ["api", "admin", "log-fields", "limits"],
        ) => {
            let sid = query_sid(query)?;
            let (record, service) = load_service(context, &sid)?;
            Ok(
                json!({"service_id":sid,"generation":record.generation,"log_fields":service.log_fields,"field_limits":service.field_limits,"history":history::formats(&record.value)}),
            )
        }
        (
            "PATCH",
            ["api", "admin", "log-fields", "config"] | ["api", "admin", "log-fields", "limits"],
        ) => {
            let mut input: Value = body(request)?;
            let sid = required(&input, "service_id")?.to_owned();
            input
                .as_object_mut()
                .ok_or_else(|| Error::new(400, "invalid_input"))?
                .remove("service_id");
            let result = patch_service(context, actor, &sid, input)?;
            Ok(
                json!({"service_id":sid,"generation":result["generation"],"log_fields":result["service"]["log_fields"],"field_limits":result["service"]["field_limits"]}),
            )
        }
        ("POST", ["api", "admin", "log-fields", "preview"]) => {
            let input: Value = body(request)?;
            let cmcd = input
                .get("cmcd")
                .cloned()
                .map(decode)
                .transpose()?
                .unwrap_or_default();
            let mut fields = input["log_fields"].clone();
            crate::logging::cmcd::reconcile_fields(&mut fields, &cmcd, None, true)
                .map_err(|_| Error::new(400, "system_field_locked"))?;
            validate_fields(
                &fields,
                None,
                &[],
                input["scoring"]["enabled"].as_bool().unwrap_or(false)
                    || input["capture"].as_str() == Some("attached"),
            )?;
            let format = crate::logging::generate_log_format(&fields)
                .map_err(|_| Error::new(400, "invalid_log_format"))?;
            Ok(json!({"format_length":format.len(),"format":format,"max_length":12288}))
        }
        ("POST", ["api", "admin", "log-fields", "custom", "validate"]) => {
            let input: Value = body(request)?;
            let names: Vec<String> = input["existing_names"]
                .as_array()
                .map(|v| {
                    v.iter()
                        .filter_map(|s| s.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let errors = crate::catalog::validate_custom_field(&input["field"], &names);
            Ok(json!({"valid":errors.is_empty(),"errors":errors}))
        }
        ("GET", ["api", "rum", "versions"]) => Ok(json!({
            "versions": crate::logging::rum::SUPPORTED_FARO_VERSIONS,
            "default": crate::logging::rum::DEFAULT_FARO_VERSION,
        })),
        ("POST", ["api", "provision", "terraform", "preview"]) => {
            let input: Value = body(request)?;
            terraform::preview_from_input(context, &input)
        }
        ("GET", ["api", "services", sid, "terraform", "preview"]) => {
            if !valid_service_id(sid) {
                return Err(Error::new(400, "invalid_service_id"));
            }
            let (_, service) = load_service(context, sid)?;
            terraform::preview_for_service(&service)
        }
        (
            _,
            ["api", "services", sid, "scoring", rest @ ..]
            | ["api", "admin", "services", sid, "scoring", rest @ ..],
        ) => scoring::route(context, actor, sid, rest, query, request),
        _ => Err(Error::new(404, "not_found")),
    }
}

fn query_sid(query: &str) -> Result<String, Error> {
    crate::http::query_value(query, "service_id")
        .filter(|v| valid_service_id(v))
        .ok_or_else(|| Error::new(400, "invalid_service_id"))
}
fn attached_live_faro_version(
    context: &Context<'_, impl Runtime>,
    service: &Service,
) -> Option<String> {
    if service.capture != Capture::Attached || !service.rum.enabled {
        return None;
    }
    let token = context.secret(&service.fastly_token_ref).ok()?;
    let active = reconcile::active_version(context, &service.service_id, &token).ok()?;
    let snippets = context
        .api(
            "GET",
            &format!("/service/{}/version/{active}/snippet", service.service_id),
            &token,
            None,
        )
        .ok()?;
    let items = list(&snippets).ok()?;
    crate::logging::rum::faro_version_from_snippets(items)
}

fn services(context: &Context<'_, impl Runtime>, include_live_faro: bool) -> Result<Value, Error> {
    let (_, install) = install(context)?;
    let mut result = Vec::new();
    if let Some(sid) = install.service_id {
        match load_service(context, &sid) {
            Ok((record, service)) => {
                let mut value = service_value(&service, &record.generation);
                value["active_log_field_ids"] = json!(service.active_log_field_ids());
                if include_live_faro {
                    if let Some(live_version) = attached_live_faro_version(context, &service) {
                        value["faro_version"] = json!(live_version);
                        if let Some(rum_obj) = value.get_mut("rum").and_then(Value::as_object_mut) {
                            rum_obj.insert("faro_version".into(), json!(live_version));
                        }
                    }
                }
                result.push(value);
            }
            Err(error) if error.status == 404 => (),
            Err(error) => return Err(error),
        }
    }
    Ok(json!({"services":result}))
}
pub fn retry_job(context: &Context<'_, impl Runtime>, id: &str) -> Result<Value, Error> {
    step(context, id, true)
}

fn own_services(runtime: &impl Runtime) -> Result<Vec<String>, Error> {
    ["fla_service_id", "worker_service_id", "front_service_id"]
        .iter()
        .map(|key| config(runtime, key))
        .collect()
}

pub fn opaque_bucket_name(runtime: &impl Runtime) -> Result<String, Error> {
    let bytes = runtime
        .random()
        .map_err(|_| Error::new(503, "random_unavailable"))?;
    Ok(format!("fla-{}", hex::encode(&bytes[..12])))
}

pub fn is_opaque_bucket_name(name: &str) -> bool {
    name.strip_prefix("fla-").is_some_and(|rest| {
        rest.len() == 24 && rest.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

fn validate_token(
    context: &Context<'_, impl Runtime>,
    token: &str,
    sid: Option<&str>,
) -> Result<String, Error> {
    validate_token_with_info(context, token, sid).map(|(customer, _)| customer)
}

fn validate_token_with_info(
    context: &Context<'_, impl Runtime>,
    token: &str,
    sid: Option<&str>,
) -> Result<(String, Value), Error> {
    if token.is_empty() || token.len() > 1024 || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(Error::new(400, "invalid_token"));
    }
    let info = context.api("GET", "/tokens/self", token, None)?;
    let scope = info["scope"].as_str().unwrap_or("");
    let global = scope
        .split(|c: char| c.is_ascii_whitespace() || c == ',')
        .any(|v| v == "global")
        || info["scope"]
            .as_array()
            .is_some_and(|v| v.iter().any(|s| s == "global"));
    if !global {
        return Err(Error::new(403, "global_scope_required"));
    }
    let customer = required(&info, "customer_id")
        .map_err(|_| Error::new(403, "token_customer_missing"))?
        .to_owned();
    if info["user_id"].as_str().is_some_and(|id| !id.is_empty()) {
        let user = context.api("GET", "/current_user", token, None)?;
        let role = user["role"].as_str().unwrap_or("");
        if role != "superuser" && !(role == "engineer" && user["limit_services"] == false) {
            return Err(Error::new(403, "admin_token_required"));
        }
    } else {
        let role = if let Some(role) = info["role"].as_str() {
            role.to_owned()
        } else {
            let id = info["id"]
                .as_str()
                .filter(|id| valid_service_id(id))
                .ok_or_else(|| Error::new(403, "token_permissions_unverified"))?;
            let details = context.api("GET", &format!("/automation-tokens/{id}"), token, None)?;
            details["role"].as_str().unwrap_or("").to_owned()
        };
        if !matches!(role.as_str(), "engineer" | "superuser") {
            return Err(Error::new(403, "admin_token_required"));
        }
    }
    let own = own_services(context.runtime)?;
    if let Some(allowed) = info["services"].as_array().filter(|v| !v.is_empty()) {
        for id in own.iter().chain(
            sid.into_iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .iter(),
        ) {
            if !allowed
                .iter()
                .any(|v| v.as_str() == Some(id.as_str()) || v["id"].as_str() == Some(id.as_str()))
            {
                return Err(Error::new(403, "service_permission_required"));
            }
        }
    }
    let app = context.api("GET", &format!("/service/{}", own[0]), token, None)?;
    if app["customer_id"] != customer {
        return Err(Error::new(403, "wrong_account"));
    }
    let token_type = if info["user_id"].as_str().is_some_and(|id| !id.is_empty()) {
        "user"
    } else {
        "automation"
    };
    let token_info = json!({
        "id": info["id"],
        "name": info["name"],
        "user_id": info["user_id"],
        "type": token_type,
    });
    Ok((customer, token_info))
}

type PreflightResult = (Value, Vec<Value>, Vec<Value>, Value, bool, bool);

fn preflight(
    context: &Context<'_, impl Runtime>,
    token: &str,
    sid: &str,
    endpoint: Option<&str>,
    capture: Capture,
) -> Result<PreflightResult, Error> {
    if !valid_service_id(sid) {
        return Err(Error::new(400, "invalid_service_id"));
    }
    if own_services(context.runtime)?.iter().any(|v| v == sid) {
        return Err(Error::new(400, "install_service_forbidden"));
    }
    let (customer, token_info) = validate_token_with_info(context, token, Some(sid))?;
    let service = context.api("GET", &format!("/service/{sid}"), token, None)?;
    if service["customer_id"] != customer {
        return Err(Error::new(403, "wrong_account"));
    }
    if service["type"] != "vcl" {
        return Err(Error::new(400, "vcl_service_required"));
    }
    let (os_status, os_body) =
        context.api_status("GET", "/enabled-products/v1/object_storage", token, None)?;
    if os_status >= 500 {
        return Err(Error::new(502, "fastly_api_rejected"));
    }
    if !(200..300).contains(&os_status) || os_body["enabled"].as_bool() == Some(false) {
        return Err(Error::new(400, "object_storage_required"));
    }
    let (_, reservation) = install(context)?;
    if reservation.service_id.as_deref().is_some_and(|v| v != sid) {
        return Err(Error::new(409, "install_already_reserved"));
    }
    let local = context.get(&format!("svc:{sid}"))?;
    let owned = local
        .as_ref()
        .is_some_and(|r| r.value["owner"].as_str() == owner(context.runtime).ok().as_deref());
    let version = reconcile::active_version(context, sid, token)?;
    let own_marker = format!("fla-owner-{}", owner(context.runtime)?);
    let owned_endpoints = local
        .as_ref()
        .and_then(|r| r.value["owned_endpoint_names"].as_array());
    let attached = matches!(capture, Capture::Attached | Capture::Terraform);
    let mut snippets = Vec::new();
    let mut conditions = Vec::new();
    let mut endpoint_cmcd = false;
    let mut endpoint_scoring = false;
    for resource in ["snippet", "logging/fos", "condition"] {
        let current = context.api(
            "GET",
            &format!("/service/{sid}/version/{version}/{resource}"),
            token,
            None,
        )?;
        if resource == "logging/fos" {
            for value in list(&current)? {
                let name = value["name"].as_str().unwrap_or("");
                let is_own_ep =
                    owned_endpoints.is_some_and(|names| names.iter().any(|v| v == name));
                if let Some(format) = value["format"].as_str() {
                    let lower = format.to_ascii_lowercase();
                    if lower.contains("\"cmcd_") {
                        endpoint_cmcd = true;
                    }
                    if !is_own_ep
                        && (lower.contains("\"edge_score")
                            || lower.contains("req.http.x-edge-score:"))
                    {
                        endpoint_scoring = true;
                    }
                }
            }
        }
        for value in list(&current)? {
            let name = value["name"].as_str().unwrap_or("");
            if !attached && endpoint.is_some() && resource == "snippet" && name == "CMCD Extraction"
            {
                return Err(Error::new(409, "resource_name_collision"));
            }
            if name.starts_with("fla-owner-") && name != own_marker
                || !attached && !owned && reconcile::managed_name(name)
            {
                return Err(Error::new(409, "service_managed_by_other_install"));
            }
            if endpoint == Some(name)
                && !owned_endpoints.is_some_and(|names| names.iter().any(|v| v == name))
            {
                return Err(Error::new(409, "resource_name_collision"));
            }
        }
        if resource == "snippet" {
            snippets = list(&current)?.clone();
        } else if resource == "condition" {
            conditions = list(&current)?.clone();
        }
    }
    if attached && !reconcile::capture_present(&snippets) {
        return Err(Error::new(409, "capture_vcl_missing"));
    }
    if attached {
        reconcile::attach_condition_statement(&conditions, "")?;
    }
    Ok((
        service,
        snippets,
        conditions,
        token_info,
        endpoint_cmcd,
        endpoint_scoring,
    ))
}

fn check_generation(record: &Record, input: &Value) -> Result<(), Error> {
    if input["generation"].as_str() != Some(&record.generation) {
        Err(Error::new(409, "generation_conflict"))
    } else {
        Ok(())
    }
}
fn validate_fields(
    fields: &Value,
    previous: Option<&Value>,
    retired: &[RetiredCustomField],
    allow_scoring_fields: bool,
) -> Result<(), Error> {
    if !fields.is_object() || fields["groups"].as_array().is_none_or(|v| v.len() > 32) {
        return Err(Error::new(400, "invalid_log_fields"));
    }
    let custom = fields["custom_fields"]
        .as_array()
        .ok_or_else(|| Error::new(400, "invalid_custom_fields"))?;
    let valid_groups = crate::catalog::loggable_group_ids();
    if fields["groups"].as_array().is_some_and(|values| {
        values
            .iter()
            .any(|id| id.as_str().is_none_or(|s| !valid_groups.contains(&s)))
    }) {
        return Err(Error::new(400, "unknown_field_group"));
    }
    if fields["field_overrides"]
        .as_object()
        .is_none_or(|m| m.values().any(|v| !v.is_boolean()))
    {
        return Err(Error::new(400, "invalid_field_overrides"));
    }
    if custom.len() + retired.len() > 64 {
        return Err(Error::new(400, "too_many_custom_fields"));
    }
    let mut names = Vec::new();
    for field in retired {
        if !crate::catalog::validate_custom_field_name(&field.name, &names).is_empty()
            || crate::ingest::convert::custom_kind(&field.duckdb_type).is_none()
        {
            return Err(Error::new(400, "invalid_retired_custom_field"));
        }
        names.push(field.name.clone());
    }
    let previously_committed_scoring = |v: &Value| {
        scoring::managed_field(v)
            && previous.is_some_and(|prev| {
                prev["custom_fields"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|old| old["name"] == v["name"] && old["committed"] == true)
            })
    };
    let is_managed = |v: &Value| {
        crate::logging::cmcd::managed_field(v)
            || ((allow_scoring_fields || previously_committed_scoring(v))
                && scoring::managed_field(v))
    };
    for field in custom {
        let fname = field["name"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| Error::new(400, "invalid_custom_field"))?
            .to_owned();
        if retired.iter().any(|f| f.name == fname) {
            return Err(Error::new(409, "committed_field_locked"));
        }
        if names.iter().any(|n| n == &fname) {
            return Err(Error::new(400, "invalid_custom_field"));
        }
        if !is_managed(field) && !crate::catalog::validate_custom_field(field, &names).is_empty() {
            return Err(Error::new(400, "invalid_custom_field"));
        }
        names.push(fname);
    }
    if let Some(previous) = previous {
        for old in previous["custom_fields"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|v| v["committed"] == true && !crate::logging::cmcd::managed_field(v))
        {
            if old["enabled"] == false
                && retired.iter().any(|f| {
                    old["name"] == f.name
                        && crate::catalog::normalize_custom_field(old)["duckdb_type"]
                            == f.duckdb_type
                })
            {
                continue;
            }
            let next = custom
                .iter()
                .find(|f| f["name"] == old["name"])
                .ok_or_else(|| Error::new(409, "committed_field_locked"))?;
            let old_normalized = crate::catalog::normalize_custom_field(old);
            let next_normalized = crate::catalog::normalize_custom_field(next);
            let old_type = old_normalized
                .get("duckdb_type")
                .filter(|v| !v.is_null())
                .or_else(|| old_normalized.get("sql_type"));
            let next_type = next_normalized
                .get("duckdb_type")
                .filter(|v| !v.is_null())
                .or_else(|| next_normalized.get("sql_type"));
            if old_type != next_type || next["committed"] != true {
                return Err(Error::new(409, "committed_field_locked"));
            }
        }
        for field in custom
            .iter()
            .filter(|v| v["committed"] == true && !crate::logging::cmcd::managed_field(v))
        {
            if !previous["custom_fields"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|v| v["name"] == field["name"] && v["committed"] == true)
            {
                return Err(Error::new(400, "committed_flag_reserved"));
            }
        }
    } else if custom
        .iter()
        .any(|v| v["committed"] == true && !crate::logging::cmcd::managed_field(v))
    {
        return Err(Error::new(400, "committed_flag_reserved"));
    }
    crate::logging::generate_log_format(fields)
        .map_err(|_| Error::new(400, "invalid_log_format"))?;
    Ok(())
}
fn reconcile_feature_fields(service: &mut Service) {
    if service.capture == Capture::Attached {
        return;
    }
    if service.rum.enabled {
        let enabled = crate::catalog::resolve_enabled_fields(&service.log_fields);
        if !enabled.contains("rid") {
            let obj = service
                .log_fields
                .as_object_mut()
                .expect("log_fields object");
            let overrides = obj.entry("field_overrides").or_insert_with(|| json!({}));
            if let Some(map) = overrides.as_object_mut() {
                map.insert("rid".to_owned(), Value::Bool(true));
                let owned = service
                    .feature_enabled_fields
                    .entry("rum".to_owned())
                    .or_default();
                if !owned.iter().any(|f| f == "rid") {
                    owned.push("rid".to_owned());
                }
            }
        }
    } else if let Some(owned) = service.feature_enabled_fields.remove("rum") {
        if let Some(map) = service
            .log_fields
            .as_object_mut()
            .and_then(|o| o.get_mut("field_overrides"))
            .and_then(Value::as_object_mut)
        {
            for field in owned {
                if map.get(&field) == Some(&Value::Bool(true)) {
                    map.remove(&field);
                }
            }
        }
    }
}

fn reconcile_system_fields(service: &mut Service, previous: Option<&Service>) -> Result<(), Error> {
    if !service.log_fields.is_object() {
        service.log_fields = json!({});
    }
    crate::logging::expand_log_preset(&mut service.log_fields);
    crate::logging::cmcd::reconcile_fields(
        &mut service.log_fields,
        &service.cmcd,
        previous.map(|s| &s.log_fields),
        false,
    )
    .map_err(|_| Error::new(400, "system_field_locked"))?;
    if service.capture == Capture::Managed && service.scoring.as_ref().is_some_and(|s| s.enabled) {
        scoring::merge_scoring_custom_fields(&mut service.log_fields);
    }
    reconcile_feature_fields(service);
    Ok(())
}
fn validate_service(
    service: &Service,
    previous: Option<&Service>,
    window_s: i64,
) -> Result<(), Error> {
    let invalid_slots = match &service.legacy_custom_slots {
        Some(slots) => slots.len() > 64 || slots.windows(2).any(|names| names[0] >= names[1]),
        None => !service.retired_custom_fields.is_empty(),
    };
    if invalid_slots {
        return Err(Error::new(400, "invalid_legacy_custom_slots"));
    }
    let trimmed_shield = service.cdn_shield.trim();
    if !valid_bucket(&service.fos_bucket)
        || !valid_prefix(&service.fos_prefix)
        || !crate::catalog::is_valid_fos_region(service.fos_region.as_str())
        || (!trimmed_shield.is_empty()
            && !trimmed_shield.eq_ignore_ascii_case("none")
            && crate::logging::rum::validate_shield_pop(trimmed_shield).is_err())
    {
        return Err(Error::new(400, "invalid_storage_configuration"));
    }
    if !(1..=3600).contains(&service.log_period)
        || !(1..=100).contains(&service.sample_rate)
        || service.logging_endpoint_name.is_empty()
        || service.logging_endpoint_name.len() > 80
        || service
            .logging_endpoint_name
            .chars()
            .any(|c| c.is_control())
        || crate::logging::validate_vcl_condition(&service.custom_condition).is_err()
        || !matches!(service.compression_codec.as_str(), "" | "zstd")
        || !matches!(service.wire_format.as_str(), "" | "array")
    {
        return Err(Error::new(400, "invalid_logging_settings"));
    }
    if i64::from(service.log_period) < crate::logging::MIN_LOG_PERIOD {
        return Err(Error::new(400, "log_period_below_minimum"));
    }
    if crate::ingest::object_windows(window_s, service.log_period)
        > crate::ingest::MAX_WINDOWS_PER_OBJECT as u64
    {
        return Err(Error::new(400, "log_period_exceeds_window_capacity"));
    }
    if service.capture == Capture::Attached {
        if service.scoring.is_some() {
            return Err(Error::new(400, "invalid_scoring_settings"));
        }
        // Older installs find their endpoints by name or substring and would adopt or delete ours.
        let check_reserved = |raw: &str| {
            let name = raw.to_ascii_lowercase();
            reconcile::managed_name(raw)
                || [
                    "fastly log analytics",
                    "fastly log analysis",
                    "fastly object storage logs",
                    "fastly rum",
                ]
                .iter()
                .any(|reserved| name.contains(reserved))
        };
        if check_reserved(&service.logging_endpoint_name)
            || (service.rum.enabled && check_reserved(&service.rum.endpoint_name))
        {
            return Err(Error::new(400, "attach_endpoint_name_reserved"));
        }
        if service.rum.enabled && service.rum.endpoint_name != ATTACH_RUM_ENDPOINT {
            return Err(Error::new(400, "invalid_rum_settings"));
        }
    }
    if !service.rum.enabled
        && (crate::logging::rum::validate_custom_condition(&service.rum.custom_condition).is_err()
            || (!service.rum.faro_version.is_empty()
                && crate::logging::rum::validate_faro_version(&service.rum.faro_version).is_err()))
    {
        return Err(Error::new(400, "invalid_rum_settings"));
    }
    if service.rum.enabled {
        crate::logging::rum::validate_config(&service.rum)
            .map_err(|_| Error::new(400, "invalid_rum_settings"))?;
        if i64::from(service.rum.log_period) < crate::logging::MIN_LOG_PERIOD {
            return Err(Error::new(400, "rum_log_period_below_minimum"));
        }
        if crate::ingest::object_windows(window_s, service.rum.log_period)
            > crate::ingest::MAX_WINDOWS_PER_OBJECT as u64
        {
            return Err(Error::new(400, "rum_log_period_exceeds_window_capacity"));
        }
        if service.rum.endpoint_name.is_empty()
            || service.rum.endpoint_name.len() > 80
            || service.rum.endpoint_name.chars().any(|c| c.is_control())
            || (service.logging_enabled
                && service.rum.endpoint_name == service.logging_endpoint_name)
        {
            return Err(Error::new(400, "invalid_rum_settings"));
        }
    }
    if service.log_retention_days > 3_650 || service.rum_retention_days > 3_650 {
        return Err(Error::new(400, "invalid_retention_days"));
    }
    if !service.compaction.valid() {
        return Err(Error::new(400, "invalid_compaction"));
    }
    if !service.field_limits.is_object()
        || service.field_limits.as_object().is_some_and(|m| {
            m.len() > 256 || m.values().any(|v| v.as_u64().is_none_or(|n| n > 16384))
        })
    {
        return Err(Error::new(400, "invalid_field_limits"));
    }
    validate_fields(
        &service.log_fields,
        previous.map(|s| &s.log_fields),
        &service.retired_custom_fields,
        service.scoring.as_ref().is_some_and(|s| s.enabled) || service.capture == Capture::Attached,
    )
}

fn preserve_legacy_custom_slots(service: &mut Service, previous: &Value) {
    if service.legacy_custom_slots.is_some()
        || previous["custom_fields"] == service.log_fields["custom_fields"]
    {
        return;
    }
    // A new name can sort ahead of an old slot long before any field is retired.
    let names = |fields| {
        crate::catalog::logged_custom_fields(fields)
            .iter()
            .filter_map(|field| field["name"].as_str().map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let old = names(previous);
    if old != names(&service.log_fields) {
        service.legacy_custom_slots = Some(old);
    }
}

fn retire_custom_fields(
    service: &mut Service,
    previous: &Service,
    requested: &Value,
) -> Result<(), Error> {
    let names = requested
        .as_array()
        .filter(|names| !names.is_empty() && names.len() <= 64)
        .ok_or_else(|| Error::new(400, "invalid_retirement"))?;
    let old_fields = crate::catalog::logged_custom_fields(&previous.log_fields);
    for name in names {
        let name = name
            .as_str()
            .ok_or_else(|| Error::new(400, "invalid_retirement"))?;
        let field = old_fields
            .iter()
            .find(|field| field["name"] == name)
            .filter(|field| {
                field["enabled"] == false
                    && field["committed"] == true
                    && field["system_managed"] != true
                    && crate::catalog::validate_custom_field_name(name, &[]).is_empty()
            })
            .ok_or_else(|| Error::new(409, "committed_field_locked"))?;
        let duckdb_type = field["duckdb_type"]
            .as_str()
            .ok_or_else(|| Error::new(409, "committed_field_locked"))?;
        service.retired_custom_fields.push(RetiredCustomField {
            name: name.to_owned(),
            duckdb_type: duckdb_type.to_owned(),
        });
    }
    Ok(())
}

fn preserve_committed_locks(baseline: &mut Service, candidate: &Service) -> Result<(), Error> {
    baseline
        .legacy_custom_slots
        .clone_from(&candidate.legacy_custom_slots);
    let mut committed = candidate.log_fields["custom_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|field| field["committed"] == true)
        .peekable();
    if candidate.retired_custom_fields.is_empty() && committed.peek().is_none() {
        return Ok(());
    }
    // The deployed snapshot may predate ingest's commit CAS. Rolling back VCL must not
    // restore an editable field, or forget a committed column absent from that snapshot.
    let fields = baseline
        .log_fields
        .get_mut("custom_fields")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| Error::new(409, "invalid_deployed_snapshot"))?;
    for current in committed {
        if let Some(field) = fields.iter_mut().find(|f| f["name"] == current["name"]) {
            if crate::catalog::normalize_custom_field(field)["duckdb_type"]
                != crate::catalog::normalize_custom_field(current)["duckdb_type"]
            {
                return Err(Error::new(409, "committed_field_locked"));
            }
            field["committed"] = json!(true);
        } else if !crate::logging::cmcd::managed_field(current) {
            let mut disabled = current.clone();
            disabled["enabled"] = json!(false);
            fields.push(disabled);
        }
    }
    baseline.retired_custom_fields.clear();
    for retired in &candidate.retired_custom_fields {
        if let Some(field) = fields
            .iter_mut()
            .find(|field| field["name"] == retired.name)
        {
            if crate::catalog::normalize_custom_field(field)["duckdb_type"] != retired.duckdb_type {
                return Err(Error::new(409, "committed_field_locked"));
            }
            field["committed"] = json!(true);
        } else {
            baseline.retired_custom_fields.push(retired.clone());
        }
    }
    if fields.len() + baseline.retired_custom_fields.len() > 64 {
        return Err(Error::new(409, "committed_field_locked"));
    }
    Ok(())
}

fn apply_service_patch(
    previous: &Service,
    input: &Value,
    window_s: i64,
) -> Result<(Service, bool), Error> {
    let input_obj = input
        .as_object()
        .ok_or_else(|| Error::new(400, "invalid_input"))?;
    let mut value = serialize(previous)?;
    let allowed = [
        "logging_enabled",
        "logging_endpoint_name",
        "log_period",
        "sample_rate",
        "ipw_sampling",
        "edge_only",
        "custom_condition",
        "fos_prefix",
        "cdn_shield",
        "log_fields",
        "retire_custom_fields",
        "field_limits",
        "cmcd",
        "rum",
        "rum_enabled",
        "rum_log_period",
        "rum_custom_condition",
        "faro_version",
        "rum_endpoint_name",
        "capture_vitals",
        "capture_performance",
        "capture_errors",
        "capture_events",
        "delete_after",
        "log_retention_days",
        "rum_retention_days",
        "compaction",
        "compression_codec",
        "wire_format",
        "generation",
    ];
    let mut has_patch = false;
    let mut rum_obj = value["rum"].as_object().cloned().unwrap_or_default();
    for (key, next) in input_obj {
        if !allowed.contains(&key.as_str()) {
            return Err(Error::new(400, "unknown_setting"));
        }
        if key != "generation" {
            has_patch = true;
        }
        match key.as_str() {
            "generation" | "retire_custom_fields" => (),
            "rum" => {
                let m = next
                    .as_object()
                    .ok_or_else(|| Error::new(400, "invalid_input"))?;
                for (k, val) in m {
                    rum_obj.insert(k.clone(), val.clone());
                }
            }
            "rum_enabled" => {
                rum_obj.insert("enabled".into(), next.clone());
            }
            "rum_log_period" => {
                rum_obj.insert("log_period".into(), next.clone());
            }
            "rum_custom_condition" => {
                rum_obj.insert("custom_condition".into(), next.clone());
            }
            "faro_version" => {
                rum_obj.insert("faro_version".into(), next.clone());
            }
            "rum_endpoint_name" => {
                rum_obj.insert("endpoint_name".into(), next.clone());
            }
            "capture_vitals" => {
                rum_obj.insert("capture_vitals".into(), next.clone());
            }
            "capture_performance" => {
                rum_obj.insert("capture_performance".into(), next.clone());
            }
            "capture_errors" => {
                rum_obj.insert("capture_errors".into(), next.clone());
            }
            "capture_events" => {
                rum_obj.insert("capture_events".into(), next.clone());
            }
            _ => {
                value[key] = next.clone();
            }
        }
    }
    if !has_patch {
        return Ok((previous.clone(), false));
    }
    let explicit_rum_ep = input
        .get("rum_endpoint_name")
        .or_else(|| input.get("rum").and_then(|r| r.get("endpoint_name")));
    value["rum"] = Value::Object(rum_obj);
    let mut service: Service = decode(value)?;
    if service.capture == Capture::Attached {
        if let Some(v) = explicit_rum_ep {
            if v.as_str() != Some(ATTACH_RUM_ENDPOINT) && !service.rum.enabled {
                return Err(Error::new(400, "invalid_rum_settings"));
            }
        } else {
            service.rum.endpoint_name = ATTACH_RUM_ENDPOINT.into();
        }
    }
    if service.compression_codec.is_empty() {
        service.compression_codec = "zstd".into();
    }
    if service.wire_format.is_empty() {
        service.wire_format = "array".into();
    }
    service.cdn_shield = service.cdn_shield.trim().to_owned();
    service.rum.enabled_at = previous.rum.enabled_at.clone();
    service.rum.deployed_vcl_sha = previous.rum.deployed_vcl_sha.clone();
    if service.log_fields.get("field_limits").is_some() && input.get("log_fields").is_some() {
        service.field_limits = service.log_fields["field_limits"].clone();
    } else {
        service.log_fields["field_limits"] = service.field_limits.clone();
    }
    reconcile_system_fields(&mut service, Some(previous))?;
    if let Some(requested) = input.get("retire_custom_fields") {
        retire_custom_fields(&mut service, previous, requested)?;
    }
    preserve_legacy_custom_slots(&mut service, &previous.log_fields);
    validate_service(&service, Some(previous), window_s)?;
    Ok((service, true))
}

fn patch_service(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    sid: &str,
    input: Value,
) -> Result<Value, Error> {
    let (record, previous) = load_service(context, sid)?;
    check_generation(&record, &input)?;
    if previous.status == "torn_down" {
        return Err(Error::new(409, "service_torn_down"));
    }
    reject_blocking_job(context, &previous)?;
    check_unlocked(context, sid)?;
    if previous.data_reset.is_some() {
        return Err(Error::new(409, "data_reset_in_progress"));
    }
    let window_s = crate::ingest::window_seconds(context.runtime);
    let (mut service, changed) = apply_service_patch(&previous, &input, window_s)?;
    if !previous.rum.enabled && service.rum.enabled && service.rum.enabled_at.is_none() {
        service.rum.enabled_at = Some(rfc3339_from_secs(context.runtime.now()));
    } else if !service.rum.enabled {
        service.rum.enabled_at = None;
        service.rum.deployed_vcl_sha = None;
    }
    if !changed {
        validate_service(&service, Some(&previous), window_s)?;
    }
    service.config_version += 1;
    service.updated_at = context.runtime.now();
    save_service(context, &record, &service, actor, "config.updated")?;
    let (record, service) = load_service(context, sid)?;
    Ok(json!({"service":service_value(&service,&record.generation),"generation":record.generation}))
}

fn reconcile_service(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    sid: &str,
    input: Value,
) -> Result<Value, Error> {
    let (record, mut service) = load_service(context, sid)?;
    check_generation(&record, &input)?;
    if service.status == "torn_down" {
        return Err(Error::new(409, "service_torn_down"));
    }
    if service.data_reset.is_some() {
        return Err(Error::new(409, "data_reset_in_progress"));
    }
    let dry_run = match input.get("dry_run") {
        None | Some(Value::Null) => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| Error::new(400, "invalid_input"))?,
    };
    let activate = match input.get("activate") {
        None | Some(Value::Null) => true,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| Error::new(400, "invalid_input"))?,
    };
    let mut patch_input = input.clone();
    if let Some(obj) = patch_input.as_object_mut() {
        obj.remove("dry_run");
        obj.remove("activate");
    }
    let previous = service.clone();
    let window_s = crate::ingest::window_seconds(context.runtime);
    let (mut candidate, changed) = apply_service_patch(&previous, &patch_input, window_s)?;
    if !previous.rum.enabled && candidate.rum.enabled && candidate.rum.enabled_at.is_none() {
        candidate.rum.enabled_at = Some(rfc3339_from_secs(context.runtime.now()));
    } else if !candidate.rum.enabled {
        candidate.rum.enabled_at = None;
        candidate.rum.deployed_vcl_sha = None;
    }
    if !changed {
        if crate::logging::validate_vcl_condition(&candidate.custom_condition).is_err() {
            return Err(Error::new(400, "invalid_logging_settings"));
        }
        if crate::logging::rum::validate_custom_condition(&candidate.rum.custom_condition).is_err()
        {
            return Err(Error::new(400, "invalid_rum_settings"));
        }
    }
    if let Some(ref sc) = candidate.scoring {
        if sc.enabled && !scoring::valid_scoring_domain(&sc.scoring_domain) {
            return Err(Error::new(400, "invalid_scoring_domain"));
        }
    }
    if changed {
        candidate.config_version += 1;
        candidate.updated_at = context.runtime.now();
    }
    let mut job = new_job(
        context,
        actor,
        if dry_run { &previous } else { &candidate },
        "reconcile",
        dry_run,
        activate,
    )?;
    if dry_run {
        if changed {
            job.desired_service = Some(service_snapshot_value(&candidate)?);
        }
        start_job(context, &record, &mut service, job)
    } else {
        let mut baseline = previous
            .deployed_snapshot
            .clone()
            .map(decode)
            .transpose()?
            .unwrap_or_else(|| {
                let mut s = previous.clone();
                s.pending_job_id = None;
                s
            });
        preserve_committed_locks(&mut baseline, &candidate)?;
        job.retention_changes = history::retention_changes(&record.value, &candidate);
        job.service_snapshot = Some(baseline);
        service = candidate;
        start_job(context, &record, &mut service, job)
    }
}

fn new_job(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    service: &Service,
    kind: &str,
    dry_run: bool,
    activate: bool,
) -> Result<Job, Error> {
    let id = crate::auth::encode(
        &context
            .runtime
            .random()
            .map_err(|_| Error::new(503, "random_unavailable"))?,
    );
    let now = context.runtime.now();
    Ok(Job {
        id,
        service_id: service.service_id.clone(),
        kind: kind.into(),
        status: "pending".into(),
        // Every reconcile (deploys run one too) first brings the front clock in line.
        step: match kind {
            "provision" => "bucket",
            "reconcile" => "front_clock",
            _ => "discover",
        }
        .into(),
        completed_steps: vec![],
        error: None,
        draft_version: None,
        activated_at: None,
        retention_changes: None,
        changes: vec![],
        created_at: now,
        updated_at: now,
        actor: actor.into(),
        expected_generation: String::new(),
        source_version: None,
        change_cursor: 0,
        lease_until: 0,
        fence: 0,
        dry_run,
        activate,
        options: Teardown::default(),
        front_source_version: None,
        front_draft_version: None,
        front_cursor: 0,
        clone_intent: None,
        front_clone_intent: None,
        front_changes: vec![],
        service_snapshot: None,
        previous_endpoint_names: service.owned_endpoint_names.clone(),
        retry: None,
        retry_attempts: Default::default(),
        uncertain_operations: Default::default(),
        warnings: vec![],
        delete_matrices: false,
        scorer_ownership_verified: false,
        pending_failure: None,
        desired_service: None,
    })
}
// A failed reconcile or scoring job is superseded by the next mutation/job: it can fail for good,
// and keeping it pending would wedge the service. Failed provision/teardown jobs still block.
fn reject_blocking_job(
    context: &Context<'_, impl Runtime>,
    service: &Service,
) -> Result<(), Error> {
    if let Some(id) = &service.pending_job_id {
        let (_, job) = load_job(context, id)?;
        let superseded = job.status == "failed"
            && matches!(
                job.kind.as_str(),
                "reconcile" | "scoring_enable" | "scoring_disable" | "scoring_teardown"
            );
        if job.status != "complete" && !superseded {
            return Err(Error::new(409, "job_in_progress"));
        }
    }
    Ok(())
}
const AUDIT_OUTBOX_LIMIT: usize = 4096;
const JOB_CHECKPOINT_OUTBOX_LIMIT: usize = 4112;
const JOB_RECOVERY_OUTBOX_LIMIT: usize = 4120;

fn audit_outbox_len(record: &Record) -> usize {
    record.value["_audit_outbox"].as_array().map_or(0, Vec::len)
}

fn start_job(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &mut Service,
    mut job: Job,
) -> Result<Value, Error> {
    context.confirm_with_secret(&service.fastly_token_ref);
    reject_blocking_job(context, service)?;
    check_unlocked(context, &service.service_id)?;
    if service.data_reset.is_some() {
        return Err(Error::new(409, "data_reset_in_progress"));
    }
    if audit_outbox_len(record) >= AUDIT_OUTBOX_LIMIT {
        return Err(Error::new(409, "audit_archive_required"));
    }
    service.pending_job_id = Some(job.id.clone());
    job.expected_generation = record.generation.clone();
    context.cas(&format!("job:{}", job.id), None, &serialize(&job)?)?;
    save_job_service_with_limit(
        context,
        record,
        service,
        &job,
        "job.started",
        &job.step,
        AUDIT_OUTBOX_LIMIT,
    )?;
    let current = context
        .get(&format!("svc:{}", service.service_id))?
        .ok_or_else(|| Error::new(503, "state_unavailable"))?;
    job.expected_generation = current.generation.clone();
    Ok(
        json!({"job":public_job(&job),"service":service_value(service,&current.generation),"generation":current.generation}),
    )
}
fn save_service(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &Service,
    actor: &str,
    event: &str,
) -> Result<(), Error> {
    save_service_with_limit(
        context,
        record,
        service,
        actor,
        event,
        AUDIT_OUTBOX_LIMIT,
        false,
        !event.starts_with("data_reset."),
    )
}
fn save_service_no_dr(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &Service,
    actor: &str,
    event: &str,
) -> Result<(), Error> {
    save_service_with_limit(
        context,
        record,
        service,
        actor,
        event,
        AUDIT_OUTBOX_LIMIT,
        false,
        false,
    )
}
fn save_service_recovery_capped(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &Service,
    actor: &str,
    event: &str,
) -> Result<(), Error> {
    save_service_with_limit(
        context,
        record,
        service,
        actor,
        event,
        JOB_RECOVERY_OUTBOX_LIMIT,
        true,
        !event.starts_with("data_reset."),
    )
}
fn append_audit(
    record: &Record,
    value: &mut Value,
    max_outbox: usize,
    cap_instead_of_fail: bool,
) -> Result<(), Error> {
    history::append(&record.value, value);
    let mut audit = record.value["_audit_outbox"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if audit.len() < max_outbox {
        audit.push(value["_audit"].clone());
    } else if !cap_instead_of_fail {
        return Err(Error::new(409, "audit_archive_required"));
    }
    value["_audit_outbox"] = audit.into();
    value["_audit_outbox_base"] = record.value["_audit_outbox_base"].clone();
    Ok(())
}
#[allow(clippy::too_many_arguments)]
fn save_service_with_limit(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &Service,
    actor: &str,
    event: &str,
    max_outbox: usize,
    cap_instead_of_fail: bool,
    sync_dr: bool,
) -> Result<(), Error> {
    context.confirm_with_secret(&service.fastly_token_ref);
    let mut value = serialize_service(service)?;
    value["_audit"] = json!({"actor":actor,"at":context.runtime.now(),"event":event,"config_version":service.config_version});
    if event == "config.updated" {
        history::retention_event(
            &mut value,
            history::retention_changes(&record.value, service),
        );
    }
    append_audit(record, &mut value, max_outbox, cap_instead_of_fail)?;
    context.cas(
        &format!("svc:{}", service.service_id),
        Some(&record.generation),
        &value,
    )?;
    if sync_dr {
        dr::sync_best_effort(context.runtime, service);
        purge_front_config_and_bootstrap(context.runtime, service);
    }
    Ok(())
}
fn save_job_service(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &Service,
    job: &Job,
    event: &str,
    next: &str,
) -> Result<(), Error> {
    save_job_service_with_limit(
        context,
        record,
        service,
        job,
        event,
        next,
        JOB_CHECKPOINT_OUTBOX_LIMIT,
    )
}
fn save_job_service_recovery(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &Service,
    job: &Job,
    event: &str,
    next: &str,
) -> Result<(), Error> {
    save_job_service_with_limit(
        context,
        record,
        service,
        job,
        event,
        next,
        JOB_RECOVERY_OUTBOX_LIMIT,
    )
}
fn save_job_service_with_limit(
    context: &Context<'_, impl Runtime>,
    record: &Record,
    service: &Service,
    job: &Job,
    event: &str,
    next: &str,
    max_outbox: usize,
) -> Result<(), Error> {
    context.confirm_with_secret(&service.fastly_token_ref);
    let mut value = serialize_service(service)?;
    value["_audit"] = json!({"actor":job.actor,"at":context.runtime.now(),"event":event,"job_id":job.id,"config_version":service.config_version});
    if event == "job.completed" && record.value["pending_job_id"] == job.id {
        history::completed(&record.value, &mut value, job);
    }
    append_audit(record, &mut value, max_outbox, false)?;
    value["_job_checkpoint"] =
        json!({"job_id":job.id,"from_generation":record.generation,"next":next});
    context.cas(
        &format!("svc:{}", service.service_id),
        Some(&record.generation),
        &value,
    )
}

fn provision(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    input: Provision,
) -> Result<Value, Error> {
    let capture = input.effective_capture();
    let mut rum = input.effective_rum();
    if !input.logging_enabled && !rum.enabled {
        return Err(Error::new(400, "invalid_logging_settings"));
    }
    let logging_endpoint_name = input.endpoint_name();
    let (target, _, _, _, _, _) = preflight(
        context,
        &input.token,
        &input.service_id,
        Some(&logging_endpoint_name),
        capture,
    )?;
    context.confirm_with_token(&input.token);
    let now = context.runtime.now();
    if rum.enabled && rum.enabled_at.is_none() {
        rum.enabled_at = Some(rfc3339_from_secs(now));
    }
    let mut owned_endpoint_names = Vec::new();
    if input.logging_enabled {
        owned_endpoint_names.push(logging_endpoint_name.clone());
    }
    if rum.enabled && !owned_endpoint_names.contains(&rum.endpoint_name) {
        owned_endpoint_names.push(rum.endpoint_name.clone());
    }
    let previous: Option<Service> = context
        .get(&format!("svc:{}", input.service_id))?
        .map(|record| decode(record.value))
        .transpose()?;
    let explicit_bucket = input.fos_bucket.trim();
    let fos_bucket = if !explicit_bucket.is_empty() {
        let matches_previous = previous
            .as_ref()
            .is_some_and(|svc| svc.fos_bucket.trim() == explicit_bucket);
        if !matches_previous && !is_opaque_bucket_name(explicit_bucket) {
            return Err(Error::new(400, "invalid_bucket"));
        }
        explicit_bucket.to_owned()
    } else if let Some(existing_bucket) = previous
        .as_ref()
        .map(|svc| svc.fos_bucket.trim())
        .filter(|b| !b.is_empty())
    {
        existing_bucket.to_owned()
    } else {
        opaque_bucket_name(context.runtime)?
    };
    let bucket_generated = true;
    let mut service = Service {
        service_id: input.service_id.clone(),
        name: target["name"]
            .as_str()
            .unwrap_or(&input.service_id)
            .to_owned(),
        status: "provisioning".into(),
        created_at: now,
        updated_at: now,
        config_version: 1,
        logging_enabled: input.logging_enabled,
        logging_endpoint_name,
        log_period: input.log_period,
        sample_rate: input.sample_rate,
        ipw_sampling: input.ipw_sampling,
        edge_only: input.edge_only,
        custom_condition: input.custom_condition,
        fos_bucket,
        fos_prefix: input.fos_prefix,
        fos_region: input.fos_region.clone(),
        fos_endpoint: format!("{}.object.fastlystorage.app", input.fos_region),
        field_limits: input
            .log_fields
            .get("field_limits")
            .cloned()
            .unwrap_or(json!({})),
        log_fields: input.log_fields,
        retired_custom_fields: Vec::new(),
        legacy_custom_slots: None,
        cmcd: input.cmcd,
        rum,
        fastly_token_ref: format!("fastly_token.{}", input.service_id),
        fos_access_key_ref: format!("fos_ak.{}", input.service_id),
        fos_secret_key_ref: format!("fos_sk.{}", input.service_id),
        owner: owner(context.runtime)?,
        bucket_adopted: false,
        bucket_checked: false,
        bucket_generated,
        last_activated_version: None,
        last_reconcile: None,
        pending_job_id: None,
        owned_endpoint_names,
        delete_after: input.delete_after,
        log_retention_days: input.log_retention_days,
        rum_retention_days: input.rum_retention_days,
        compaction: input.compaction.clone(),
        data_reset: None,
        compression_codec: if input.compression_codec.is_empty() {
            "zstd".into()
        } else {
            input.compression_codec
        },
        wire_format: if input.wire_format.is_empty() {
            "array".into()
        } else {
            input.wire_format
        },
        capture,
        scoring: None,
        cdn_shield: input.cdn_shield.trim().to_owned(),
        stored_log_field_ids: None,
        deployed_snapshot: None,
        previous_deployed_snapshot: None,
        previous_activated_version: None,
        feature_enabled_fields: std::collections::BTreeMap::new(),
        ngwaf_workspace_id: None,
    };
    reconcile_system_fields(&mut service, previous.as_ref())?;
    validate_service(
        &service,
        None,
        crate::ingest::window_seconds(context.runtime),
    )?;
    let (reservation, mut install) = install(context)?;
    if install
        .service_id
        .as_deref()
        .is_some_and(|sid| sid != input.service_id)
    {
        return Err(Error::new(409, "install_already_reserved"));
    }
    if let Some(id) = &install.job_id {
        if let Some(record) = context.get(&format!("job:{id}"))? {
            let job: Job = decode(record.value)?;
            if job.kind == "provision" && job.status != "complete" {
                let record = context.get(&format!("svc:{}", input.service_id))?;
                let service = if let Some(record) = &record {
                    decode_ref(&record.value)?
                } else {
                    let service = job
                        .service_snapshot
                        .clone()
                        .ok_or_else(|| Error::new(409, "provision_recovery_required"))?;
                    put_secret(
                        context,
                        &input.token,
                        &service.fastly_token_ref,
                        &input.token,
                    )?;
                    let mut snap_val = serialize_service(&service)?;
                    if context.remaining_calls() >= 4 {
                        if let Ok(Some(cur_rec)) =
                            context.get(&format!("logs:cursor:{}", input.service_id))
                        {
                            if let Some(archived) = cur_rec
                                .value
                                .get("svc_outbox_archived")
                                .and_then(Value::as_u64)
                                .filter(|&a| a > 0)
                            {
                                snap_val["_audit_outbox_base"] = json!(archived);
                            }
                        }
                    }
                    context.cas(&format!("svc:{}", input.service_id), None, &snap_val)?;
                    service
                };
                let record = if let Some(record) = record {
                    record
                } else {
                    context
                        .get(&format!("svc:{}", input.service_id))?
                        .ok_or_else(|| Error::new(503, "state_unavailable"))?
                };
                return Ok(
                    json!({"job":public_job(&job),"service":service_value(&service,&record.generation),"generation":record.generation}),
                );
            }
        }
    }
    if let Some(record) = context.get(&format!("svc:{}", input.service_id))? {
        let existing: Service = decode_ref(&record.value)?;
        if existing.data_reset.is_some() {
            return Err(Error::new(409, "data_reset_in_progress"));
        }
        if existing.status != "torn_down" {
            return Err(Error::new(409, "service_already_configured"));
        }
        if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
            return Err(Error::new(409, "audit_archive_required"));
        }
        for name in existing.owned_endpoint_names {
            if !service.owned_endpoint_names.contains(&name) {
                service.owned_endpoint_names.push(name);
            }
        }
    }
    let mut job = new_job(context, actor, &service, "provision", false, true)?;
    if install.service_id.as_deref() == Some(&input.service_id) {
        if let Some(id) = &install.job_id {
            job.id = id.clone();
        }
    }
    install.service_id = Some(input.service_id.clone());
    install.job_id = Some(job.id.clone());
    install.fence += 1;
    context.cas(
        "admin:install",
        reservation.as_ref().map(|r| r.generation.as_str()),
        &serialize(&install)?,
    )?;
    put_secret(
        context,
        &input.token,
        &service.fastly_token_ref,
        &input.token,
    )?;
    service.pending_job_id = Some(job.id.clone());
    job.service_snapshot = Some(service.clone());
    context.cas(&format!("job:{}", job.id), None, &serialize(&job)?)?;
    let previous = context.get(&format!("svc:{}", input.service_id))?;
    let mut svc_val = serialize_service(&service)?;
    let prov_audit = json!({
        "actor": actor,
        "at": context.runtime.now(),
        "event": "job.started",
        "job_id": job.id,
        "config_version": service.config_version,
    });
    svc_val["_audit"] = prov_audit.clone();
    if let Some(ref prev_rec) = previous {
        history::preserve(&prev_rec.value, &mut svc_val);
        if audit_outbox_len(prev_rec) >= AUDIT_OUTBOX_LIMIT {
            return Err(Error::new(409, "audit_archive_required"));
        }
        let mut outbox = prev_rec.value["_audit_outbox"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let base = prev_rec.value["_audit_outbox_base"].as_u64().unwrap_or(0);
        outbox.push(prov_audit);
        svc_val["_audit_outbox"] = Value::Array(outbox);
        if base > 0 || prev_rec.value.get("_audit_outbox_base").is_some() {
            svc_val["_audit_outbox_base"] = json!(base);
        }
    } else {
        svc_val["_audit_outbox"] = json!([prov_audit]);
        if context.remaining_calls() >= 4 {
            if let Ok(Some(cur_rec)) = context.get(&format!("logs:cursor:{}", input.service_id)) {
                if let Some(archived) = cur_rec
                    .value
                    .get("svc_outbox_archived")
                    .and_then(Value::as_u64)
                    .filter(|&a| a > 0)
                {
                    svc_val["_audit_outbox_base"] = json!(archived);
                }
            }
        }
    }
    context.cas(
        &format!("svc:{}", input.service_id),
        previous.as_ref().map(|r| r.generation.as_str()),
        &svc_val,
    )?;
    let record = context
        .get(&format!("svc:{}", input.service_id))?
        .ok_or_else(|| Error::new(503, "state_unavailable"))?;
    job.expected_generation = record.generation.clone();
    Ok(
        json!({"job":public_job(&job),"service":service_value(&service,&record.generation),"generation":record.generation}),
    )
}

fn teardown(
    context: &Context<'_, impl Runtime>,
    actor: &str,
    mut input: Value,
) -> Result<Value, Error> {
    let sid = required(&input, "service_id")?.to_owned();
    if input["confirm_service_id"] != sid {
        return Err(Error::new(400, "typed_service_id_required"));
    }
    let (record, mut service) = load_service(context, &sid)?;
    let token = match input["token"]
        .as_str()
        .map(str::trim)
        .filter(|t| !t.is_empty())
    {
        Some(t) => t.to_owned(),
        None => context
            .secret(&service.fastly_token_ref)
            .map_err(|_| Error::new(400, "invalid_input"))?,
    };
    check_generation(&record, &input)?;
    if service.status == "torn_down" {
        return Err(Error::new(409, "service_torn_down"));
    }
    if service.data_reset.is_some() {
        return Err(Error::new(409, "data_reset_in_progress"));
    }
    if audit_outbox_len(&record) >= AUDIT_OUTBOX_LIMIT {
        return Err(Error::new(409, "audit_archive_required"));
    }
    let object = input
        .as_object_mut()
        .ok_or_else(|| Error::new(400, "invalid_input"))?;
    for key in ["service_id", "confirm_service_id", "token", "generation"] {
        object.remove(key);
    }
    let options: Teardown = decode(input)?;
    if !options.remove_logging && !options.remove_snippets {
        if !valid_service_id(&sid) {
            return Err(Error::new(400, "invalid_service_id"));
        }
        if own_services(context.runtime)?.iter().any(|v| v == &sid) {
            return Err(Error::new(400, "install_service_forbidden"));
        }
        let (customer, _) = validate_token_with_info(context, &token, Some(&sid))?;
        let remote_svc = context.api("GET", &format!("/service/{sid}"), &token, None)?;
        if remote_svc["customer_id"] != customer {
            return Err(Error::new(403, "wrong_account"));
        }
        if remote_svc["type"] != "vcl" {
            return Err(Error::new(400, "vcl_service_required"));
        }
        let (os_status, os_body) =
            context.api_status("GET", "/enabled-products/v1/object_storage", &token, None)?;
        if os_status >= 500 {
            return Err(Error::new(502, "fastly_api_rejected"));
        }
        if !(200..300).contains(&os_status) || os_body["enabled"].as_bool() == Some(false) {
            return Err(Error::new(400, "object_storage_required"));
        }
        let (_, reservation) = install(context)?;
        if reservation.service_id.as_deref().is_some_and(|v| v != sid) {
            return Err(Error::new(409, "install_already_reserved"));
        }
    } else {
        preflight(context, &token, &sid, None, service.capture)?;
    }
    context.confirm_with_token(&token);
    if (!options.remove_logging || !options.remove_snippets)
        && (options.delete_fos_keys || options.delete_data || options.delete_fos_bucket)
    {
        return Err(Error::new(400, "remove_config_before_credentials"));
    }
    if service.bucket_adopted
        && (options.delete_fos_bucket || options.delete_data && service.fos_prefix.is_empty())
    {
        return Err(Error::new(409, "adopted_bucket_protected"));
    }
    if let Some(previous) = &service.pending_job_id {
        let (_, old) = load_job(context, previous)?;
        if old.status == "running" && old.lease_until > context.runtime.now() {
            return Err(Error::new(409, "job_in_progress"));
        }
        service.pending_job_id = None;
    }
    let mut job = new_job(context, actor, &service, "teardown", false, true)?;
    if service.scoring.is_some() {
        job.step = "scoring_strip_logging_vcl".into();
    }
    job.options = options;
    put_secret(context, &token, &service.fastly_token_ref, &token)?;
    start_job(context, &record, &mut service, job)
}

fn put_secret(
    context: &Context<'_, impl Runtime>,
    token: &str,
    name: &str,
    value: &str,
) -> Result<(), Error> {
    let store = config(context.runtime, "secret_store_id")?;
    let path = format!("/resources/stores/secret/{store}/secrets");
    let body = json!({"name":name,"secret":base64::engine::general_purpose::STANDARD.encode(value.as_bytes())});
    if context.api_uncertain("PUT", &path, Some(&body)) {
        context.invalidate_secret(name);
        if context.secret(name)? != value {
            return Err(Error::new(409, "mutation_outcome_unknown"));
        }
        context.confirm_api_effect("PUT", &path, Some(&body));
        context.cache_secret(name, value);
        return Ok(());
    }
    context.api("PUT", &path, token, Some(body))?;
    context.cache_secret(name, value);
    Ok(())
}
fn load_job(context: &Context<'_, impl Runtime>, id: &str) -> Result<(Record, Job), Error> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || matches!(v, b'-' | b'_'))
    {
        return Err(Error::new(400, "invalid_job_id"));
    }
    let record = context
        .get(&format!("job:{id}"))?
        .ok_or_else(|| Error::new(404, "job_not_found"))?;
    let job: Job = decode_ref(&record.value)?;
    Ok((record, job))
}
fn check_unlocked(context: &Context<'_, impl Runtime>, sid: &str) -> Result<(), Error> {
    if context
        .get(&format!("reconcile_lock:{sid}"))?
        .is_some_and(|r| r.value["expires_at"].as_u64().unwrap_or(0) > context.runtime.now())
    {
        return Err(Error::new(409, "service_locked"));
    }
    Ok(())
}

fn step(context: &Context<'_, impl Runtime>, id: &str, retry: bool) -> Result<Value, Error> {
    let (record, mut job) = load_job(context, id)?;
    if job.status == "complete" || job.status == "failed" && !retry {
        return Ok(json!({"job":public_job(&job)}));
    }
    if retry && job.status == "failed" {
        job.retry = None;
        job.retry_attempts.clear();
        job.pending_failure = None;
    }
    let now = context.runtime.now();
    if job.retry.as_ref().is_some_and(|retry| retry.at > now) {
        return Ok(json!({"job":public_job(&job)}));
    }
    if job.lease_until > now {
        return Err(Error::new(409, "job_leased"));
    }
    if context.runtime.admin_remaining_calls() < 14 {
        return Err(Error::new(503, "backend_budget"));
    }
    // Provision fixes this reference; settings cannot change it.
    let token_ref = format!("fastly_token.{}", job.service_id);
    context.confirm_with_secret(
        if matches!(job.step.as_str(), "finalize" | "scoring_rollback") {
            "fastly_token"
        } else {
            &token_ref
        },
    );
    let lease_key = format!("reconcile_lock:{}", job.service_id);
    let mut lease_record = context.get(&lease_key)?;
    let acquire_lease = |lease_rec: &Option<Record>| -> Result<Lease, Error> {
        let old: Lease = lease_rec
            .as_ref()
            .map(|r| decode_ref(&r.value))
            .transpose()?
            .unwrap_or_default();
        if old.expires_at > now {
            return Err(Error::new(409, "service_locked"));
        }
        Ok(Lease {
            job_id: job.id.clone(),
            fence: old.fence + 1,
            expires_at: now + 60,
        })
    };
    let mut lease = acquire_lease(&lease_record)?;
    if let Err(err) = context.cas(
        &lease_key,
        lease_record.as_ref().map(|r| r.generation.as_str()),
        &serialize(&lease)?,
    ) {
        if err.code == "generation_conflict" {
            lease_record = context.get_confirmed(&lease_key)?;
            lease = acquire_lease(&lease_record)?;
            if let Err(err2) = context.cas(
                &lease_key,
                lease_record.as_ref().map(|r| r.generation.as_str()),
                &serialize(&lease)?,
            ) {
                let stale_expired_lease = err2.code == "generation_conflict"
                    && lease_record.as_ref().is_some_and(|rec| {
                        rec.value["expires_at"]
                            .as_u64()
                            .unwrap_or(0)
                            .saturating_add(60)
                            <= now
                    });
                if stale_expired_lease {
                    context.delete_confirmed(&lease_key)?;
                    context.cas(&lease_key, None, &serialize(&lease)?)?;
                } else {
                    return Err(err2);
                }
            }
        } else {
            return Err(err);
        }
    }
    job.fence = lease.fence;
    job.lease_until = lease.expires_at;
    job.status = "running".into();
    job.error = None;
    let claim_job = |rec: &Record, j: &Job| {
        context
            .cas(&format!("job:{id}"), Some(&rec.generation), &serialize(j)?)
            .and_then(|()| {
                context
                    .get(&format!("job:{id}"))?
                    .ok_or_else(|| Error::new(503, "state_unavailable"))
            })
    };
    let claim = match claim_job(&record, &job) {
        Ok(claimed) => Ok(claimed),
        Err(err) if err.code == "generation_conflict" => context
            .get_confirmed(&format!("job:{id}"))
            .and_then(|opt| opt.ok_or_else(|| Error::new(404, "job_not_found")))
            .and_then(|fresh_rec| {
                let mut fresh_job: Job = decode_ref(&fresh_rec.value)?;
                if fresh_job.status == "complete" || (fresh_job.status == "failed" && !retry) {
                    return Err(Error::new(409, "job_not_steppable"));
                }
                if fresh_job.lease_until > now {
                    return Err(Error::new(409, "job_leased"));
                }
                if retry && fresh_job.status == "failed" {
                    fresh_job.retry = None;
                    fresh_job.retry_attempts.clear();
                    fresh_job.pending_failure = None;
                }
                fresh_job.fence = lease.fence;
                fresh_job.lease_until = lease.expires_at;
                fresh_job.status = "running".into();
                fresh_job.error = None;
                job = fresh_job;
                claim_job(&fresh_rec, &job)
            }),
        Err(err) => Err(err),
    };
    let claimed = match claim {
        Ok(claimed) => claimed,
        Err(failure) => {
            // A stale job read must not strand the service lease for its full term.
            release_lease(context, &lease_key, &lease);
            return Err(failure);
        }
    };
    let previous_step = job.step.clone();
    let claimed_uncertain = job.uncertain_operations.clone();
    context.set_retry(job.retry.clone());
    context.set_retry_attempts(job.retry_attempts.clone());
    context.set_uncertain_operations(job.uncertain_operations.clone());
    context.journal_job(format!("job:{id}"), claimed.clone());
    let loaded_service = load_service(context, &job.service_id).and_then(|current| {
        // A cached read can predate the job's own service write; confirm before failing.
        if bind_service(&mut job.clone(), &current.0, &current.1).is_ok() {
            Ok(current)
        } else {
            load_service_from(context, &job.service_id, true)
        }
    });
    let mut cached_service: Option<(Record, Service)> = None;
    let result = match loaded_service {
        Ok(current) => {
            cached_service = Some(current.clone());
            run_step(context, &mut job, current)
        }
        Err(err) => Err(err),
    };
    if result.is_ok() {
        context.settle_waits();
    }
    if let Err(mut failure) = result {
        if failure.retry.is_none() {
            failure.retry = match failure.code {
                "credentials_pending" => Some(context.secret_propagation_retry()),
                "state_unavailable" | "state_propagating" => {
                    Some(context.state_read_retry(failure.code))
                }
                "backend_budget" => Some(context.backend_budget_retry()),
                _ => None,
            };
        }
        job.retry = failure.retry;
        if job.retry.as_ref().is_some_and(|retry| retry.at > 0) {
            job.status = "pending".into();
            job.error = None;
        } else if failure.code == "service_changed_rerun"
            || cached_service
                .as_ref()
                .is_some_and(|(_, svc)| svc.pending_job_id.as_deref() != Some(job.id.as_str()))
        {
            job.pending_failure = None;
            job.status = "failed".into();
            job.error = Some(failure.code.into());
        } else if matches!(
            previous_step.as_str(),
            "scoring_rollback" | "reconcile_rollback"
        ) {
            let orig_error = job
                .pending_failure
                .take()
                .unwrap_or_else(|| failure.code.into());
            job.status = "failed".into();
            job.error = Some(orig_error);
        } else if scoring::needs_failed_enable_rollback(&job, &previous_step) {
            let rolled_back = if let Some((svc_rec, mut svc)) = cached_service {
                scoring::rollback_failed_enable(context, &mut svc, &svc_rec, &mut job)
            } else if context.remaining_calls() >= 7 {
                if let Ok((svc_rec, mut svc)) = load_service_from(context, &job.service_id, true) {
                    scoring::rollback_failed_enable(context, &mut svc, &svc_rec, &mut job)
                } else {
                    false
                }
            } else {
                false
            };
            if rolled_back {
                let orig_error = job
                    .pending_failure
                    .take()
                    .unwrap_or_else(|| failure.code.into());
                job.status = "failed".into();
                job.error = Some(orig_error);
            } else {
                job.pending_failure
                    .get_or_insert_with(|| failure.code.into());
                job.step = "scoring_rollback".into();
                job.status = "pending".into();
                job.error = None;
            }
        } else if job.kind == "reconcile"
            && !job.dry_run
            && job.service_snapshot.is_some()
            && context.uncertain_operations().is_empty()
        {
            let rolled_back = if context.remaining_calls() < 7 {
                false
            } else if let Some((svc_rec, mut svc)) = cached_service {
                rollback_failed_reconcile(context, &mut svc, &svc_rec, &mut job).is_ok()
            } else if let Ok((svc_rec, mut svc)) = load_service_from(context, &job.service_id, true)
            {
                rollback_failed_reconcile(context, &mut svc, &svc_rec, &mut job).is_ok()
            } else {
                false
            };
            if rolled_back {
                let orig_error = job
                    .pending_failure
                    .take()
                    .unwrap_or_else(|| failure.code.into());
                job.status = "failed".into();
                job.error = Some(orig_error);
            } else {
                job.pending_failure
                    .get_or_insert_with(|| failure.code.into());
                job.step = "reconcile_rollback".into();
                job.status = "pending".into();
                job.error = None;
            }
        } else {
            if scoring::needs_failed_strip_rewind(&job, &previous_step, failure.code) {
                scoring::rewind_failed_strip_vcl(&mut job);
            }
            let orig_error = job
                .pending_failure
                .take()
                .unwrap_or_else(|| failure.code.into());
            job.status = "failed".into();
            job.error = Some(orig_error);
        }
    } else if job.status != "complete" && job.status != "failed" {
        job.status = "pending".into();
        job.retry = if job.step == previous_step {
            context.retry()
        } else {
            None
        };
    } else {
        job.retry = None;
    }
    job.retry_attempts = if job.step == previous_step {
        context.retry_attempts()
    } else {
        Default::default()
    };
    job.uncertain_operations = context.uncertain_operations();
    job.updated_at = context.runtime.now();
    job.lease_until = 0;
    let checkpoint_gen = context.checkpoint_generation(&format!("job:{id}"), &claimed.generation);
    if let Err(failure) = context.cas(
        &format!("job:{id}"),
        Some(&checkpoint_gen),
        &serialize(&job)?,
    ) {
        if job.uncertain_operations == claimed_uncertain {
            release_lease(context, &lease_key, &lease);
        }
        return Err(failure);
    }
    let current = context
        .get(&lease_key)?
        .ok_or_else(|| Error::new(503, "lease_unavailable"))?;
    if current.value["fence"].as_u64() != Some(job.fence) {
        return Err(Error::new(409, "lease_fenced"));
    }
    context.cas(
        &lease_key,
        Some(&current.generation),
        &serialize(&Lease {
            expires_at: 0,
            ..lease
        })?,
    )?;
    context.event(json!({"event":"admin.job.step","level":if job.error.is_some() {"error"} else {"info"},"job_id":id,"kind":job.kind,"step":job.step,"status":job.status,"at":job.updated_at}));
    Ok(json!({"job":public_job(&job)}))
}

fn release_lease(context: &Context<'_, impl Runtime>, key: &str, lease: &Lease) {
    let Ok(Some(current)) = context.get(key) else {
        return;
    };
    if current.value["fence"].as_u64() != Some(lease.fence) {
        return;
    }
    if let Ok(value) = serialize(&Lease {
        expires_at: 0,
        ..lease.clone()
    }) {
        let _ = context.cas(key, Some(&current.generation), &value);
    }
}

fn fence(context: &Context<'_, impl Runtime>, job: &Job) -> Result<(), Error> {
    context.check()?;
    if context.runtime.now() + 10 >= job.lease_until {
        return Err(Error::new(409, "lease_expired"));
    }
    let lease = context
        .get(&format!("reconcile_lock:{}", job.service_id))?
        .ok_or_else(|| Error::new(409, "lease_fenced"))?;
    if lease.value["fence"].as_u64() != Some(job.fence) || lease.value["job_id"] != job.id {
        return Err(Error::new(409, "lease_fenced"));
    }
    Ok(())
}
fn advance(job: &mut Job, next: &str) {
    if !job.completed_steps.contains(&job.step) {
        job.completed_steps.push(job.step.clone());
    }
    job.step = next.into();
}

fn bind_service(job: &mut Job, record: &Record, service: &Service) -> Result<(), Error> {
    if record.generation != job.expected_generation {
        let checkpoint = &record.value["_job_checkpoint"];
        if checkpoint["job_id"] == job.id
            && checkpoint["from_generation"] == job.expected_generation
        {
            job.expected_generation = record.generation.clone();
            let next = checkpoint["next"]
                .as_str()
                .ok_or_else(|| Error::new(409, "invalid_job_checkpoint"))?;
            if job.pending_failure.is_some() {
                job.step = if job.kind == "reconcile" {
                    "reconcile_rollback".into()
                } else {
                    "scoring_rollback".into()
                };
            } else {
                job.step = next.into();
            }
        } else if job.expected_generation.is_empty()
            && job.kind == "provision"
            && job
                .service_snapshot
                .as_ref()
                .is_some_and(|snapshot| serialize(snapshot).ok() == serialize(&service).ok())
        {
            job.expected_generation = record.generation.clone();
        } else {
            return Err(Error::new(409, "service_changed_rerun"));
        }
    }
    if service.pending_job_id.as_deref() != Some(&job.id)
        && !(job.step == "finalize"
            && record.value["_job_checkpoint"]["job_id"] == job.id
            && service.pending_job_id.is_none())
    {
        return Err(Error::new(409, "service_changed_rerun"));
    }
    Ok(())
}

fn rollback_failed_reconcile(
    context: &Context<'_, impl Runtime>,
    service: &mut Service,
    record: &Record,
    job: &mut Job,
) -> Result<(), Error> {
    if context.remaining_calls() < 7 {
        return Err(Error::new(503, "backend_budget"));
    }
    let fresh_rec;
    let rec: &Record = if record.generation != job.expected_generation {
        let (loaded_rec, loaded_svc) = load_service_from(context, &job.service_id, true)?;
        *service = loaded_svc;
        fresh_rec = loaded_rec;
        &fresh_rec
    } else {
        record
    };
    if service.pending_job_id.as_deref() != Some(job.id.as_str()) {
        return Err(Error::new(409, "service_changed_rerun"));
    }
    if let (Some(source), Some(draft)) = (job.source_version, job.draft_version) {
        let token = context.secret(&service.fastly_token_ref)?;
        context.confirm_with_token(&token);
        let active = reconcile::active_version(context, &service.service_id, &token)?;
        if active == draft {
            context.api(
                "PUT",
                &format!("/service/{}/version/{source}/activate", service.service_id),
                &token,
                None,
            )?;
        }
    }
    if let (Some(front_source), Some(front_draft)) =
        (job.front_source_version, job.front_draft_version)
    {
        if let Ok(front_sid) = config(context.runtime, "front_service_id") {
            let install_token = context.secret("fastly_token")?;
            let active = reconcile::active_version(context, &front_sid, &install_token)?;
            if active == front_draft {
                context.api(
                    "PUT",
                    &format!("/service/{front_sid}/version/{front_source}/activate"),
                    &install_token,
                    None,
                )?;
            }
        }
    }
    if let Some(mut restored) = job.service_snapshot.clone() {
        restored.pending_job_id = None;
        restored.updated_at = context.runtime.now();
        restored.config_version = service.config_version.max(restored.config_version) + 1;
        restored.deployed_snapshot = service.deployed_snapshot.clone();
        restored.previous_deployed_snapshot = service.previous_deployed_snapshot.clone();
        restored.previous_activated_version = service.previous_activated_version;
        save_service_recovery_capped(
            context,
            rec,
            &restored,
            &job.actor,
            "job.reconcile_rolled_back",
        )?;
        let _ = purge_status_cache(context.runtime, &service.service_id);
    }
    Ok(())
}

fn run_step(
    context: &Context<'_, impl Runtime>,
    job: &mut Job,
    (record, mut service): (Record, Service),
) -> Result<(), Error> {
    bind_service(job, &record, &service)?;
    let token = if matches!(job.step.as_str(), "finalize" | "scoring_rollback") {
        String::new()
    } else {
        context.secret(&service.fastly_token_ref)?
    };
    fence(context, job)?;
    if scoring::run_step(context, job, &record, &mut service, &token)? {
        return Ok(());
    }
    let dry_run_target = if job.dry_run {
        job.desired_service
            .as_ref()
            .map(|val| decode::<Service>(val.clone()))
            .transpose()?
    } else {
        None
    };
    let reconcile_service = dry_run_target.as_ref().unwrap_or(&service);
    match job.step.as_str() {
        "bucket" | "bucket_probe" | "bucket_create" => {
            fos::bucket(context, job, &mut service, &record, &token)
        }
        "key" => fos::permanent_key(context, job, &service, &token),
        "cleanup_temp" => {
            if fos::cleanup_temp(context, &service, &token)? {
                advance(job, "cleanup_temp_secrets");
            }
            Ok(())
        }
        "cleanup_temp_secrets" => {
            fos::cleanup_temp_secrets(context, &service, &token)?;
            advance(job, "front");
            Ok(())
        }
        "front" => reconcile::front(context, job, &service, &token, false, false),
        // The front service belongs to the install, whose token may differ from the logged service's.
        "front_clock" => {
            let install = context.secret("fastly_token")?;
            reconcile::front(context, job, reconcile_service, &install, false, true)
        }
        "discover" | "clone" | "apply" | "validate" | "activate" | "sync_rum" => {
            reconcile::run(context, job, reconcile_service, &token)
        }
        "reconcile_rollback" => {
            rollback_failed_reconcile(context, &mut service, &record, job)?;
            let code = job
                .pending_failure
                .take()
                .unwrap_or_else(|| "reconcile_rollback_failed".into());
            job.status = "failed".into();
            job.error = Some(code);
            job.retry = None;
            Ok(())
        }
        "remove_front" => reconcile::front(context, job, &service, &token, true, false),
        "delete_objects" | "delete_page" | "delete_bucket" => {
            fos::delete(context, job, &service, &token)
        }
        "revoke"
        | "revoke_temp"
        | "revoke_secret_ak"
        | "revoke_secret_sk"
        | "revoke_secret_tmp_ak"
        | "revoke_secret_tmp_sk"
        | "revoke_secret_token" => fos::revoke(context, job, &service, &token),
        "finalize" => {
            if job.kind == "teardown" {
                fos::cleanup_token(context, &service)?;
            }
            service.status = if job.kind == "teardown" {
                "torn_down"
            } else {
                "active"
            }
            .into();
            service.pending_job_id = None;
            service.updated_at = context.runtime.now();
            service.owned_endpoint_names = if !job.activate || job.dry_run {
                job.previous_endpoint_names.clone()
            } else if job.kind == "teardown" {
                if job.options.remove_logging {
                    vec![]
                } else {
                    service.owned_endpoint_names.clone()
                }
            } else {
                let mut names = Vec::new();
                if service.logging_enabled {
                    names.push(service.logging_endpoint_name.clone());
                }
                if service.rum.enabled {
                    let rum_ep = if service.capture == Capture::Attached {
                        ATTACH_RUM_ENDPOINT
                    } else {
                        service.rum.endpoint_name.as_str()
                    };
                    if !rum_ep.is_empty() && !names.iter().any(|n| n == rum_ep) {
                        names.push(rum_ep.to_owned());
                    }
                }
                names
            };
            service.last_reconcile = Some(
                json!({"at":context.runtime.now(),"outcome":"complete","dry_run":job.dry_run,"activated":job.activate,"changes":public_job(job)["changes"]}),
            );
            if job.activate && !job.dry_run {
                service.last_activated_version =
                    job.draft_version.or(service.last_activated_version);
                if job.kind != "teardown" {
                    if service.rum.enabled {
                        if service.rum.enabled_at.is_none() {
                            service.rum.enabled_at = Some(rfc3339_from_secs(context.runtime.now()));
                        }
                        if service.capture == Capture::Managed {
                            let shield = effective_cdn_shield(&service);
                            let scoring_enabled =
                                service.scoring.as_ref().is_some_and(|s| s.enabled);
                            service.rum.deployed_vcl_sha =
                                Some(crate::logging::rum::vcl_fingerprint(
                                    &service.service_id,
                                    &service.rum,
                                    &shield,
                                    scoring_enabled,
                                ));
                        }
                    } else {
                        service.rum.enabled_at = None;
                        service.rum.deployed_vcl_sha = None;
                    }
                }
                if matches!(job.kind.as_str(), "provision" | "reconcile") {
                    service.previous_deployed_snapshot = service.deployed_snapshot.take();
                    service.previous_activated_version = job
                        .source_version
                        .filter(|v| Some(*v) != service.last_activated_version);
                    service.deployed_snapshot = Some(service_snapshot_value(&service)?);
                } else if matches!(
                    job.kind.as_str(),
                    "scoring_enable" | "scoring_disable" | "scoring_teardown"
                ) {
                    service.previous_deployed_snapshot = None;
                    service.previous_activated_version = None;
                    service.deployed_snapshot = Some(service_snapshot_value(&service)?);
                }
            }
            save_job_service(context, &record, &service, job, "job.completed", "finalize")?;
            if job.kind != "teardown" && !job.dry_run {
                dr::sync_best_effort(context.runtime, &service);
            }
            scoring::on_job_finalized(context, job, &service);
            if job.kind == "teardown" {
                let (record, mut install) = install(context)?;
                if install.service_id.as_deref() == Some(&service.service_id) {
                    install.service_id = None;
                    install.job_id = None;
                    context.cas(
                        "admin:install",
                        record.as_ref().map(|r| r.generation.as_str()),
                        &serialize(&install)?,
                    )?;
                }
            }
            if !job.dry_run {
                purge_front_config_and_bootstrap(context.runtime, &service);
            }
            job.status = "complete".into();
            advance(job, "complete");
            Ok(())
        }
        _ => Err(Error::new(409, "invalid_job_step")),
    }
}

/// Floor and initial bootstrap interval (1 s) for `/_tick` and `/_flush`; `reconcile` scales `fla_clock` to `1..=120` s (`clock_interval_ms`) and sets `fla_flush` to 240 s (`FLUSH_CLOCK_INTERVAL_MS`).
pub const CLOCK_INTERVAL_S: u64 = 1;
/// The `bucket` label on cron_runs rows: two-minute buckets, as before the 1 s dispatcher.
pub const ROW_BUCKET_S: u64 = 120;
pub(super) const MAX_HISTORY_ENTRIES: usize = 50;

pub fn rfc3339_from_secs(seconds: u64) -> String {
    compute_common::runtime::rfc3339_from_secs(seconds)
}

pub fn tick_timestamps(last_tick: Option<u64>) -> (Option<String>, Option<String>) {
    (
        last_tick.map(rfc3339_from_secs),
        last_tick.map(|ts| rfc3339_from_secs(ts.saturating_add(CLOCK_INTERVAL_S))),
    )
}

pub fn tick_timestamps_for(
    runtime: &impl Runtime,
    last_tick: Option<u64>,
) -> (Option<String>, Option<String>) {
    (
        last_tick.map(rfc3339_from_secs),
        schedule::next_tick_at(runtime, last_tick).map(rfc3339_from_secs),
    )
}

/// How many seconds the shield VCL may cache a `/_tick` or `/_flush` response before Compute
/// next wants a wake.
pub fn clock_ttl_s(runtime: &impl Runtime, path: &str) -> u64 {
    match path {
        "/_tick" => schedule::next_ttl_s(
            runtime,
            schedule::SCHED_KEY,
            schedule::tick_wanted,
            schedule::tick_wake_at,
        ),
        "/_flush" => schedule::next_ttl_s_capped(
            runtime,
            schedule::FLUSH_SCHED_KEY,
            schedule::flush_wanted,
            schedule::flush_wake_at,
            3_600,
        ),
        _ => CLOCK_INTERVAL_S,
    }
}

fn tick_response(
    configured: bool,
    service_id: Option<String>,
    last_tick: Option<u64>,
    run: Option<CronRun>,
    runs: Vec<CronRun>,
) -> Value {
    let (last_tick_at, next_tick_at) = tick_timestamps(last_tick);
    json!({
        "ok": true,
        "configured": configured,
        "service_id": service_id,
        "last_tick_at": last_tick_at,
        "next_tick_at": next_tick_at,
        "clock_interval_s": CLOCK_INTERVAL_S,
        "run": run,
        "runs": runs,
    })
}

fn load_installed_service(
    runtime: &impl Runtime,
) -> Result<(Option<Record>, Option<Service>, u32), String> {
    load_installed_service_with(runtime, Runtime::admin_get)
}

fn load_installed_service_with<R: Runtime>(
    runtime: &R,
    get_service: impl FnOnce(&R, &str) -> Result<Option<Record>, String>,
) -> Result<(Option<Record>, Option<Service>, u32), String> {
    let mut requests = 1u32;
    let install_val: Install = runtime
        .admin_get("admin:install")?
        .and_then(|r| serde_json::from_value(r.value).ok())
        .unwrap_or_default();
    let Some(sid) = install_val.service_id else {
        return Ok((None, None, requests));
    };
    requests += 1;
    let Some(svc_rec) = get_service(runtime, &format!("svc:{sid}"))? else {
        return Ok((None, None, requests));
    };
    let active_service = Service::deserialize(&svc_rec.value)
        .ok()
        .filter(|svc| svc.status != "torn_down" && svc.status != "provisioning")
        .map(|mut svc| {
            normalize_service_runtime_fields(&mut svc);
            svc
        });
    Ok((Some(svc_rec), active_service, requests))
}

pub fn fos_credentials(runtime: &impl Runtime, svc: &Service) -> Option<(String, String)> {
    let raw_sk = runtime.secret(&svc.fos_secret_key_ref).ok()??;
    if raw_sk.is_empty() {
        return None;
    }
    if let Ok(env) = serde_json::from_str::<Value>(&raw_sk) {
        let ak = env["access_key"].as_str().filter(|s| !s.is_empty())?;
        let sk = env["secret_key"].as_str().filter(|s| !s.is_empty())?;
        return Some((ak.to_owned(), sk.to_owned()));
    }
    let ak = runtime.secret(&svc.fos_access_key_ref).ok()??;
    if ak.is_empty() {
        None
    } else {
        Some((ak, raw_sk))
    }
}

pub fn active_service(runtime: &impl Runtime) -> Result<Option<Service>, String> {
    load_installed_service(runtime).map(|(_, service, _)| service)
}

const BACKFILL_HOLD_S: u64 = 300;
const HISTORY_HOLD_S: u64 = 300;
const RECONCILE_HOLD_S: u64 = 300;

fn apply_observed_backfill(
    state: &mut CronState,
    observed: Option<bool>,
    now: u64,
    conflict: bool,
) {
    match observed {
        Some(true) => state.backfill_active = Some(true),
        Some(false) if !conflict && now >= state.backfill_hold_until => {
            state.backfill_active = Some(false);
            state.backfill_hold_until = 0;
        }
        _ => {}
    }
}

fn apply_observed_delete_history(
    state: &mut CronState,
    observed: Option<bool>,
    now: u64,
    conflict: bool,
) {
    match observed {
        Some(true) => state.delete_history_active = Some(true),
        Some(false) if !conflict && now >= state.delete_history_hold_until => {
            state.delete_history_active = Some(false);
            state.delete_history_hold_until = 0;
        }
        _ => {}
    }
}

fn apply_observed_reconcile_next_at(
    state: &mut CronState,
    observed: Option<u64>,
    now: u64,
    conflict: bool,
) {
    match observed {
        Some(0) => state.reconcile_next_at = 0,
        Some(next_at) if !conflict && now >= state.reconcile_hold_until => {
            state.reconcile_next_at = next_at;
            state.reconcile_hold_until = 0;
        }
        _ => {}
    }
}

fn save_cron_state(
    runtime: &impl Runtime,
    cron_record: Option<&Record>,
    mut state: CronState,
    apply: impl Fn(&mut CronState, bool),
) -> Result<CronState, String> {
    let result = (|| -> Result<CronState, String> {
        apply(&mut state, false);
        let state_value = serde_json::to_value(&state).map_err(|_| String::from("cron_encode"))?;
        let saved = runtime.admin_cas(
            "cron:state",
            cron_record.map(|r| r.generation.as_str()),
            &state_value,
        )?;
        if !saved {
            let latest = match runtime
                .secret("fastly_token")
                .ok()
                .flatten()
                .filter(|t| !t.is_empty())
            {
                Some(token) => runtime.admin_get_fresh("cron:state", &token)?,
                None => runtime.admin_get("cron:state")?,
            };
            if let Some(latest) = latest {
                let mut merged: CronState =
                    serde_json::from_value(latest.value).unwrap_or_default();
                apply(&mut merged, true);
                let merged_val =
                    serde_json::to_value(&merged).map_err(|_| String::from("cron_encode"))?;
                let saved = runtime.admin_cas("cron:state", Some(&latest.generation), &merged_val);
                if saved != Ok(true) {
                    let error = saved.err().unwrap_or_else(|| "cron_state_conflict".into());
                    return Err(error);
                }
                state = merged;
            }
        }
        Ok(state)
    })();
    if let Err(ref error) = result {
        runtime.admin_event(json!({"event": "cron.state_save_failed", "error": error}));
    }
    result
}

/// Stages the clock tick runs in its own execution, in budget-priority order. Maintenance
/// (`logs::MAINT_STAGES`) runs on the worker and the log flush on `/_flush`.
pub const TICK_STAGES: [&str; 3] = ["request_ingest", "rum_ingest", "raw_delete"];

/// A stage runs only when its full KV + FOS call requirement fits the remaining budget.
pub fn admit_stage(remaining: u32, needed: u32) -> bool {
    remaining >= needed
}

/// Calls the tick's outbox append leaves for `save_cron_state`: its CAS, and a re-read and CAS
/// after a conflict.
const CRON_STATE_CALLS: u32 = 3;
/// Calls a tick keeps after raw delete: the cron_runs outbox append (a GET and CAS joining its
/// bucket's key, and the overflow write it falls back to) and `CRON_STATE_CALLS`. Without the
/// GET and CAS every dispatch in a catch-up would add its own overflow key. The status purge
/// and a manual tick's manifest use what is left and are skipped when nothing is.
const TICK_TAIL: u32 = 3 + CRON_STATE_CALLS;
/// Calls ingest leaves for raw delete: the queue list, plan and watermark reads, one queue
/// record and its DeleteObjects (`raw_delete` needs 5 above its reserve to start).
const RAW_DELETE_CALLS: u32 = 5;
/// Ingest's reserve on top of the coordinator's own `TICK_RESERVE`, so raw delete still finds
/// `RAW_DELETE_CALLS` above `TICK_TAIL`.
const INGEST_RESERVE: u32 = RAW_DELETE_CALLS + TICK_TAIL - crate::ingest::TICK_RESERVE;

pub(crate) fn preserve_inline_deleteqs(
    runtime: &impl Runtime,
    queues: &[(String, Value)],
) -> Result<(), String> {
    if runtime.admin_remaining_calls() < CRON_STATE_CALLS + queues.len() as u32 {
        return Err("deleteq_handoff_budget_exhausted".into());
    }
    for (key, value) in queues {
        runtime.admin_cas(key, None, value)?;
    }
    Ok(())
}

/// A tick that hears nothing back from its stage worker this many times in a row moves
/// `maint_next` on itself, so a stage whose worker always times out cannot block the others.
const MAINT_MISS_LIMIT: u32 = 2;
/// Calls the `/_flush` execution keeps for its cron_runs outbox write and the status purge.
/// Three lets the row join its bucket's key (GET and CAS) instead of adding an overflow key
/// per probe, which otherwise doubles the outbox inflow the flush has to drain.
const FLUSH_TAIL_CALLS: u32 = 3;

/// Runs the operational-log flush stage and returns its row, next due timestamp, and whether it deferred.
fn run_flush_stage(
    runtime: &impl Runtime,
    svc: &Service,
    ak: &str,
    sk: &str,
    settings: &telemetry::OperationalLogSettings,
    started: std::time::Instant,
    flush_reserve: u32,
) -> (StageRow, Option<u64>, bool) {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("cron:log_flush");
    }
    let mut flush = StageRow::new("log_flush", runtime.now());
    let ops_prefix = format!("{}processed/ops/", crate::ingest::scope(svc));
    let target = FlushTarget {
        region: &svc.fos_region,
        bucket: &svc.fos_bucket,
        access_key: ak,
        secret_key: sk,
        ops_prefix: &ops_prefix,
    };
    let span = VcpuSpan::start(runtime);
    let stage_started = std::time::Instant::now();
    let before = runtime.admin_remaining_calls();
    let ops_before = runtime.cache_ops();
    let mut next_due_at = None;
    let mut deferred = false;
    match log_flush::log_flush_reserving(
        runtime,
        &svc.service_id,
        Some(&target),
        settings,
        false,
        started,
        flush_reserve,
    ) {
        Ok(report) => {
            flush.rows = report.rows;
            flush.files = report.files;
            flush.bytes = report.bytes_written;
            if let Some(reason) = report.busy_reason {
                flush.details.get_or_insert_with(|| json!({}))["busy_reason"] = reason.into();
            }
            next_due_at = report.next_due_at;
            deferred = matches!(report.status, FlushStatus::Deferred);
            (flush.outcome, flush.more_pending) = match report.status {
                FlushStatus::Committed if report.behind => ("partial", true),
                FlushStatus::Committed => ("done", false),
                FlushStatus::Busy => ("busy", false),
                FlushStatus::Deferred => ("partial", false),
                FlushStatus::Stopped | FlushStatus::GcPending => ("partial", true),
                FlushStatus::NotDue | FlushStatus::Unprovisioned => ("idle", false),
            };
        }
        Err(reason) => {
            flush.outcome = "error";
            flush.error = Some(reason);
        }
    }
    flush.calls = before.saturating_sub(runtime.admin_remaining_calls());
    flush.cache_ops = runtime.cache_ops().saturating_sub(ops_before);
    flush.duration_ms = stage_started.elapsed().as_millis() as u64;
    flush.apply_span(runtime, &span);
    (flush, next_due_at, deferred)
}

fn flush_wake_at(
    now: u64,
    outcome: &str,
    more_pending: bool,
    deferred: bool,
    next_due_at: Option<u64>,
    flush_min_interval_s: u32,
) -> u64 {
    let max_wait = u64::from(flush_min_interval_s).max(schedule::FLUSH_WAKE_S);
    match outcome {
        _ if more_pending => now,
        "busy" => now.saturating_add(schedule::BUSY_RETRY_S),
        "error" => now.saturating_add(schedule::RETRY_S),
        _ if deferred => next_due_at
            .unwrap_or_else(|| now.saturating_add(schedule::RETRY_S))
            .clamp(
                now.saturating_add(schedule::RETRY_S),
                now.saturating_add(max_wait),
            ),
        _ => next_due_at.unwrap_or_else(|| now.saturating_add(max_wait)),
    }
}

/// Failure modes for an operational-log flush (`/_flush` on the main Compute service, never the worker).
#[derive(Debug, PartialEq, Eq)]
pub enum FlushError {
    WorkerForbidden,
    Other(String),
}

impl From<&str> for FlushError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

impl From<String> for FlushError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl std::fmt::Display for FlushError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WorkerForbidden => formatter.write_str("worker_tick_forbidden"),
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for FlushError {}

#[derive(Debug, PartialEq, Eq)]
pub enum TickError {
    WorkerForbidden,
    Busy,
    ServiceNotConfigured,
    Other(String),
}

impl From<&str> for TickError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

impl From<String> for TickError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl std::fmt::Display for TickError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WorkerForbidden => formatter.write_str("worker_tick_forbidden"),
            Self::Busy => formatter.write_str("cron_busy"),
            Self::ServiceNotConfigured => formatter.write_str("service_not_configured"),
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for TickError {}

/// Runs the operational-log flush clock turn: runs off the shield's Core Cache wake so a turn tries to
/// flush only when its wake time has passed (every `FLUSH_WAKE_S`, or the next probe after a
/// flush that left work); the KV flush lease stays the authority on who flushes. Errors are
/// recorded in cron_runs, not returned, so the probe stays healthy and is not retried early.
#[must_use]
pub enum PreparedClock {
    OffShield,
    Idle,
    Busy,
    Tick {
        execution_started: std::time::Instant,
        now: u64,
        run_id: String,
        idle: (u64, u64),
        cached_sched: Option<Box<schedule::Sched>>,
    },
    Flush {
        started: std::time::Instant,
        now: u64,
        run_id: String,
        idle: (u64, u64),
    },
}

enum FlushClaim {
    Run((u64, u64)),
    Idle,
    Busy,
}

fn prepare_flush_claim(runtime: &impl Runtime, run_id: &str) -> FlushClaim {
    match schedule::claim(
        runtime,
        schedule::FLUSH_SCHED_KEY,
        run_id,
        false,
        schedule::flush_wanted,
    ) {
        Ok(schedule::Claim::Run {
            idle_ticks,
            idle_vcpu_ms,
        }) => FlushClaim::Run((idle_ticks, idle_vcpu_ms)),
        Ok(schedule::Claim::Idle) => FlushClaim::Idle,
        Ok(schedule::Claim::Busy) => FlushClaim::Busy,
        Err(error) => {
            runtime.admin_event(json!({"event": "cron.schedule_unavailable", "error": error}));
            FlushClaim::Run((0, 0))
        }
    }
}

fn finish_flush_run(
    runtime: &impl Runtime,
    started: std::time::Instant,
    now: u64,
    run_id: &str,
    idle: (u64, u64),
) -> Value {
    let (result, carried, wake_at) = flush_once(runtime, started, now, run_id, idle);
    let back = if carried { (0, 0) } else { idle };
    if let Err(error) = schedule::release(
        runtime,
        schedule::FLUSH_SCHED_KEY,
        run_id,
        &|record| record.wake_at = wake_at,
        back,
    ) {
        runtime.admin_event(json!({"event": "cron.schedule_unavailable", "error": error}));
    }
    result
}

pub fn prepare_clock_turn(runtime: &impl Runtime, path: &str) -> Result<PreparedClock, TickError> {
    if clock_forbidden(runtime) {
        return Err(TickError::WorkerForbidden);
    }
    if !runtime.on_log_shield() {
        return Ok(PreparedClock::OffShield);
    }
    let now = runtime.now();
    let suffix = hex::encode(&runtime.random().unwrap_or([0; 32])[..8]);
    match path {
        "/_flush" => {
            let started = std::time::Instant::now();
            let run_id = format!("flush-{now}-{suffix}");
            Ok(match prepare_flush_claim(runtime, &run_id) {
                FlushClaim::Run(idle) => PreparedClock::Flush {
                    started,
                    now,
                    run_id,
                    idle,
                },
                FlushClaim::Idle => PreparedClock::Idle,
                FlushClaim::Busy => PreparedClock::Busy,
            })
        }
        "/_tick" => {
            let execution_started = std::time::Instant::now();
            let run_id = format!("cron-{now}-{suffix}");
            match schedule::claim_with_record(
                runtime,
                schedule::SCHED_KEY,
                &run_id,
                false,
                schedule::tick_wanted,
            ) {
                Ok((
                    schedule::Claim::Run {
                        idle_ticks,
                        idle_vcpu_ms,
                    },
                    record,
                )) => Ok(PreparedClock::Tick {
                    execution_started,
                    now,
                    run_id,
                    idle: (idle_ticks, idle_vcpu_ms),
                    cached_sched: Some(Box::new(record)),
                }),
                Ok((schedule::Claim::Idle, _)) => Ok(PreparedClock::Idle),
                Ok((schedule::Claim::Busy, _)) => Ok(PreparedClock::Busy),
                Err(error) => {
                    runtime
                        .admin_event(json!({"event": "cron.schedule_unavailable", "error": error}));
                    Ok(PreparedClock::Tick {
                        execution_started,
                        now,
                        run_id,
                        idle: (0, 0),
                        cached_sched: None,
                    })
                }
            }
        }
        _ => Err(TickError::Other("unsupported_clock_path".into())),
    }
}

pub fn finish_clock_turn(
    runtime: &impl Runtime,
    prepared: PreparedClock,
) -> Result<(bool, Value), String> {
    match prepared {
        PreparedClock::OffShield => Ok((false, json!({"ok": true, "outcome": "off_shield"}))),
        PreparedClock::Idle => Ok((false, json!({"ok": true, "outcome": "idle"}))),
        PreparedClock::Busy => Ok((false, json!({"ok": true, "outcome": "busy"}))),
        PreparedClock::Flush {
            started,
            now,
            run_id,
            idle,
        } => Ok((true, finish_flush_run(runtime, started, now, &run_id, idle))),
        PreparedClock::Tick {
            execution_started,
            now,
            run_id,
            idle,
            cached_sched,
        } => finish_tick_run(
            runtime,
            "clock",
            "clock",
            execution_started,
            now,
            run_id,
            true,
            idle,
            cached_sched.as_deref(),
        )
        .map(|value| (true, value))
        .map_err(|err| err.to_string()),
    }
}

pub fn record_flush(runtime: &impl Runtime) -> Result<Value, FlushError> {
    let started = std::time::Instant::now();
    if clock_forbidden(runtime) {
        return Err(FlushError::WorkerForbidden);
    }
    if !runtime.on_log_shield() {
        return Ok(json!({"ok": true, "outcome": "off_shield"}));
    }
    let now = runtime.now();
    let suffix = hex::encode(&runtime.random().unwrap_or([0; 32])[..8]);
    let run_id = format!("flush-{now}-{suffix}");
    let idle = match prepare_flush_claim(runtime, &run_id) {
        FlushClaim::Run(idle) => idle,
        FlushClaim::Idle => return Ok(json!({"ok": true, "outcome": "idle"})),
        FlushClaim::Busy => return Ok(json!({"ok": true, "outcome": "busy"})),
    };
    Ok(finish_flush_run(runtime, started, now, &run_id, idle))
}

fn flush_once(
    runtime: &impl Runtime,
    started: std::time::Instant,
    now: u64,
    run_id: &str,
    idle: (u64, u64),
) -> (Value, bool, u64) {
    let bucket = now / ROW_BUCKET_S;
    let Ok((_, Some(svc), _)) = load_installed_service(runtime) else {
        return (
            json!({"ok": true, "configured": false}),
            false,
            now + schedule::FLUSH_WAKE_S,
        );
    };
    let Some((ak, sk)) = fos_credentials(runtime, &svc) else {
        return (
            json!({"ok": true, "configured": true, "outcome": "unprovisioned"}),
            false,
            now + schedule::FLUSH_WAKE_S,
        );
    };
    let settings = telemetry::api::operational_settings(runtime);
    let pre_flush_kv = runtime.kv_ops();
    let pre_flush_kv_a = runtime.kv_class_a_ops();
    let pre_flush_kv_b = runtime.kv_class_b_ops();
    let (row, next_due_at, deferred) = run_flush_stage(
        runtime,
        &svc,
        &ak,
        &sk,
        &settings,
        started,
        FLUSH_TAIL_CALLS,
    );
    let wake_at = flush_wake_at(
        now,
        row.outcome,
        row.more_pending,
        deferred,
        next_due_at,
        settings.flush_min_interval_s,
    );
    let buffer = LogBuffer::new(&svc.service_id, run_id);
    let carried = row.outcome != "idle";
    if carried {
        let mut value = row.json(run_id, "", "clock", "clock", bucket);
        value["idle_ticks"] = idle.0.into();
        value["idle_vcpu_ms"] = idle.1.into();
        value["worker_executions"] = runtime.worker_requests().into();
        value["kv_ops"] = (u64::from(row.kv_ops) + u64::from(pre_flush_kv)).into();
        value["kv_class_a"] = (u64::from(row.kv_class_a) + u64::from(pre_flush_kv_a)).into();
        value["kv_class_b"] = (u64::from(row.kv_class_b) + u64::from(pre_flush_kv_b)).into();
        value["cache_replaces"] = (u64::from(row.cache_replaces) + idle.0 + 2).into();
        value["purges"] = (u64::from(row.purges) + 1).into();
        write_log(runtime, &buffer, WritableLogKind::CronRuns, value);
    }
    telemetry::api::drain_runtime_rows(runtime, &buffer);
    if let Some(error) = telemetry::flush_request_buffer(runtime, &buffer).outbox_error {
        runtime.admin_event(json!({"event": "log.outbox_error", "error": error}));
    }
    if carried {
        let _ = purge_status_cache(runtime, &svc.service_id);
    }
    (
        json!({
            "ok": true, "configured": true, "outcome": row.outcome,
            "more_pending": row.more_pending, "rows": row.rows,
        }),
        carried,
        wake_at,
    )
}

struct StageRow {
    kind: &'static str,
    outcome: &'static str,
    started_at: u64,
    duration_ms: u64,
    vcpu_ms: u64,
    calls: u32,
    cache_ops: u32,
    cache_replaces: u32,
    kv_ops: u32,
    kv_class_a: u32,
    kv_class_b: u32,
    purges: u32,
    more_pending: bool,
    backlog: bool,
    listed: u64,
    converted: u64,
    lines_read: u64,
    rows: u64,
    bad_lines: u64,
    bytes: u64,
    files: u64,
    deleted: u64,
    details: Option<Value>,
    error: Option<String>,
    execution_metrics: Option<telemetry::execution::ExecutionMetrics>,
}

impl StageRow {
    fn new(kind: &'static str, started_at: u64) -> Self {
        Self {
            kind,
            outcome: "idle",
            started_at,
            duration_ms: 0,
            vcpu_ms: 0,
            calls: 0,
            cache_ops: 0,
            cache_replaces: 0,
            kv_ops: 0,
            kv_class_a: 0,
            kv_class_b: 0,
            purges: 0,
            more_pending: false,
            backlog: false,
            listed: 0,
            converted: 0,
            lines_read: 0,
            rows: 0,
            bad_lines: 0,
            bytes: 0,
            files: 0,
            deleted: 0,
            details: None,
            error: None,
            execution_metrics: None,
        }
    }

    fn apply_span(&mut self, runtime: &impl Runtime, span: &VcpuSpan) {
        self.vcpu_ms = span.elapsed(runtime);
        self.execution_metrics = Some(telemetry::execution::ExecutionMetrics {
            calls: Some(self.calls),
            vcpu_ms: Some(self.vcpu_ms),
            summary_vcpu_ms: None,
            duration_ms: Some(self.duration_ms),
            heap_mib: runtime.heap_mib(),
            linear_memory_high_water_bytes: runtime.linear_memory_high_water_bytes(),
        });
        self.kv_ops += span.kv_ops(runtime);
        self.kv_class_a += span.kv_class_a_ops(runtime);
        self.kv_class_b += span.kv_class_b_ops(runtime);
        self.cache_ops = self.cache_ops.max(span.cache_lookups(runtime));
        self.cache_replaces += span.cache_replaces(runtime);
        self.purges += span.purges(runtime);
    }

    fn ingest_metrics(&mut self, report: &crate::ingest::Report) {
        let details = self.details.get_or_insert_with(|| json!({}));
        details["shards_dispatched"] = report.shards_dispatched.into();
        details["shards_done"] = report.shards_done.into();
        details["unanswered_shards"] = report.unanswered_shards.into();
        if let Some(reason) = report.busy_reason {
            details["busy_reason"] = reason.as_str().into();
        }
        details["worker_vcpu_ms"] = report.worker_vcpu_ms.into();
        details["summary_vcpu_ms"] = report.summary_vcpu_ms.into();
    }

    fn json(&self, run_id: &str, tick_id: &str, trigger: &str, actor: &str, bucket: u64) -> Value {
        let mut row = json!({
            "cron_kind": self.kind, "run_id": format!("{run_id}-{}", self.kind),
            "tick_event_id": (!tick_id.is_empty()).then_some(tick_id), "trigger": trigger, "actor": actor, "bucket": bucket,
            "outcome": self.outcome, "started_at": self.started_at * 1000,
            "duration_ms": self.duration_ms, "vcpu_ms": self.vcpu_ms,
            "listed_files": self.listed, "converted_files": self.converted,
            "deleted_files": self.deleted, "lines_read": self.lines_read, "rows_written": self.rows,
            "bad_lines": self.bad_lines, "bytes_read": Value::Null, "bytes_written": self.bytes,
            "parquet_files_written": self.files, "backend_requests_used": self.calls,
            "cache_lookups": self.cache_ops,
            "cache_replaces": self.cache_replaces,
            "kv_ops": self.kv_ops,
            "kv_class_a": self.kv_class_a,
            "kv_class_b": self.kv_class_b,
            "purges": self.purges,
            "more_pending": self.more_pending, "backlog": self.backlog, "error": self.error,
            "severity": if self.error.is_some() { "error" } else { "info" },
        });
        if self.outcome == "error" {
            for field in [
                "listed_files",
                "converted_files",
                "deleted_files",
                "lines_read",
                "rows_written",
                "bad_lines",
                "bytes_written",
                "parquet_files_written",
            ] {
                if row[field] == 0 {
                    row[field] = Value::Null;
                }
            }
        }
        let mut details = self.details.clone().unwrap_or_else(|| json!({}));
        details["root_run_id"] = run_id.into();
        if let Some(metrics) = &self.execution_metrics {
            details["stage_execution_metrics"] = json!(metrics);
            details["stage_execution_metrics"]["scope"] = "stage".into();
            details["heap_measurement"] = telemetry::execution::HEAP_MEASUREMENT.into();
            details["linear_memory_measurement"] =
                telemetry::execution::LINEAR_MEMORY_MEASUREMENT.into();
        }
        if details != json!({}) {
            row["details_json"] = details.to_string().into();
        }
        row
    }
}

/// Short fallback so a skipped or failed purge can only leave status stale briefly.
pub const STATUS_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

/// Fallback TTL for per-role `/api/bootstrap` entries; KV writes purge them via `fla-kv-*`.
/// Matches `KV_READ_CACHE_TTL_S` and front `Surrogate-Control: max-age=300`.
pub const BOOTSTRAP_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(300);

pub fn status_surrogate(service_id: &str) -> String {
    format!("fla-status-{service_id}")
}

pub fn status_cache_key(name: &str, service_id: &str) -> String {
    format!("fla-status-{service_id}-{name}")
}

pub fn bootstrap_surrogate(service_id: &str) -> String {
    format!("fla-bootstrap-{service_id}")
}

pub fn bootstrap_cache_key(service_id: &str, role: &str) -> String {
    format!("fla-bootstrap-v1:{service_id}:{role}")
}

pub fn installed_service_id(runtime: &impl Runtime) -> Option<String> {
    let install: Install = runtime
        .admin_get("admin:install")
        .ok()
        .flatten()
        .and_then(|r| serde_json::from_value(r.value).ok())?;
    install.service_id
}

/// Purges cached status for a service. The purge is a backend call, so it is admitted
/// against the execution budget; when none is left the entries expire by TTL instead.
pub fn purge_status_cache(runtime: &impl Runtime, service_id: &str) -> Result<(), String> {
    if runtime.admin_remaining_calls() < 1 {
        return Err("backend_budget_exhausted".into());
    }
    runtime.admin_charge_call()?;
    runtime
        .core_cache_purge(&status_surrogate(service_id))
        .map_err(|error| format!("{error:?}"))
}

/// Best-effort surrogate-key purge against the front CDN service so raised VCL
/// `Surrogate-Control` TTLs stay fresh across admin mutations. Never fails the caller.
pub(crate) fn purge_front_surrogates_best_effort(
    runtime: &impl Runtime,
    service_token_ref: Option<&str>,
    surrogates: &[&str],
) {
    if surrogates.is_empty() || runtime.admin_remaining_calls() < 4 {
        return;
    }
    let Some(front) = runtime
        .config("front_service_id")
        .ok()
        .flatten()
        .filter(|id| !id.is_empty())
    else {
        return;
    };
    let token_ref = match service_token_ref.filter(|r| !r.is_empty()) {
        Some(r) => r.to_owned(),
        None => match active_service(runtime).ok().flatten() {
            Some(svc) if !svc.fastly_token_ref.is_empty() => svc.fastly_token_ref,
            _ => return,
        },
    };
    let Some(token) = runtime
        .secret(&token_ref)
        .ok()
        .flatten()
        .filter(|t| !t.is_empty())
    else {
        return;
    };
    for surrogate in surrogates {
        if surrogate.is_empty() || runtime.admin_remaining_calls() < 4 {
            break;
        }
        let path = format!(
            "/service/{}/purge/{}",
            transport::encode(&front),
            transport::encode(surrogate)
        );
        let _ = runtime.admin_api(ApiRequest {
            method: "POST",
            path: &path,
            query: "",
            token: &token,
            body: None,
            timeout: transport::FASTLY_API_TIMEOUT,
        });
    }
}

pub(crate) fn purge_front_config_and_bootstrap(runtime: &impl Runtime, service: &Service) {
    let config_tag = format!("fla-config-{}", service.service_id);
    let boot_tag = bootstrap_surrogate(&service.service_id);
    purge_front_surrogates_best_effort(
        runtime,
        Some(&service.fastly_token_ref),
        &[config_tag.as_str(), boot_tag.as_str()],
    );
}

/// Whether this execution may not run the clock or flush: probes reach only fla, never the
/// worker service.
pub fn clock_forbidden(runtime: &impl Runtime) -> bool {
    let Some(compute_id) = runtime.compute_service_id().filter(|v| !v.is_empty()) else {
        return false;
    };
    let worker = runtime.config("worker_service_id").ok().flatten();
    let fla = runtime.config("fla_service_id").ok().flatten();
    worker.is_some_and(|id| !id.is_empty() && compute_id == id)
        || fla.is_some_and(|id| !id.is_empty() && compute_id != id)
}

/// The 1 s dispatcher. Off the IAD log shield a clock tick does nothing. On it, the tick claims
/// the Core Cache schedule ([`schedule::claim`]): an idle or busy tick ends there with one
/// cache op, no backend call and no KV write. The lease holder runs whichever of ingest, raw
/// delete and one maintenance stage are due, writes their cron_runs rows (carrying the idle
/// ticks counted since the last run) and one `cron:state`, then releases the lease. A manual
/// run forces every job; off the shield it runs ingest and raw delete only, which stay fenced
/// by their own KV state.
pub fn record_tick(runtime: &impl Runtime, trigger: &str, actor: &str) -> Result<Value, TickError> {
    let execution_started = std::time::Instant::now();
    if clock_forbidden(runtime) {
        return Err(TickError::WorkerForbidden);
    }
    let manual = trigger == "manual";
    let shield = runtime.on_log_shield();
    if !shield && !manual {
        return Ok(json!({"ok": true, "outcome": "off_shield"}));
    }
    let now = runtime.now();
    // Also the schedule's owner token, so it must differ between ticks in the same second.
    let suffix = hex::encode(&runtime.random().unwrap_or([0; 32])[..8]);
    let run_id = format!("cron-{now}-{suffix}");
    let mut idle = (0, 0);
    let mut cached_sched: Option<schedule::Sched> = None;
    if shield {
        match schedule::claim_with_record(
            runtime,
            schedule::SCHED_KEY,
            &run_id,
            manual,
            schedule::tick_wanted,
        ) {
            Ok((
                schedule::Claim::Run {
                    idle_ticks,
                    idle_vcpu_ms,
                },
                record,
            )) => {
                idle = (idle_ticks, idle_vcpu_ms);
                cached_sched = Some(record);
            }
            Ok((schedule::Claim::Idle, _)) => return Ok(json!({"ok": true, "outcome": "idle"})),
            Ok((schedule::Claim::Busy, _)) if manual => return Err(TickError::Busy),
            Ok((schedule::Claim::Busy, _)) => return Ok(json!({"ok": true, "outcome": "busy"})),
            // Without the record every tick reads KV, but the jobs stay fenced, so run.
            Err(error) => {
                runtime.admin_event(json!({"event": "cron.schedule_unavailable", "error": error}))
            }
        }
    }
    finish_tick_run(
        runtime,
        trigger,
        actor,
        execution_started,
        now,
        run_id,
        shield,
        idle,
        cached_sched.as_ref(),
    )
}

#[allow(clippy::too_many_arguments)]
fn finish_tick_run(
    runtime: &impl Runtime,
    trigger: &str,
    actor: &str,
    execution_started: std::time::Instant,
    now: u64,
    run_id: String,
    shield: bool,
    idle: (u64, u64),
    cached_sched: Option<&schedule::Sched>,
) -> Result<Value, TickError> {
    let carried = std::cell::Cell::new(false);
    let phase = |stage: &str| {
        if telemetry::effective_dev_telemetry(runtime) {
            runtime.admin_event(json!({
                "event": "cron.finalize",
                "root_run_id": run_id,
                "stage": stage,
                "duration_ms": execution_started.elapsed().as_millis(),
            }));
        }
    };
    phase("dispatch_start");
    let result = dispatch(
        runtime,
        trigger,
        actor,
        &run_id,
        shield,
        idle,
        &carried,
        cached_sched,
        execution_started,
    );
    phase("dispatch_end");
    if shield {
        let mirror = result.as_ref().ok().and_then(|done| done.mirror.clone());
        let cron_generation = result
            .as_ref()
            .ok()
            .map(|done| done.cron_generation.clone());
        let deferred_idle = result.as_ref().ok().map(|done| done.deferred_idle.clone());
        // A failed dispatch leaves the mirror saying its jobs are due, so back off instead of
        // retrying every tick.
        let retry_after = if result.is_err() {
            now + schedule::RETRY_S
        } else {
            0
        };
        let back = if carried.get() { (0, 0) } else { idle };
        let update = |record: &mut schedule::Sched| {
            if let Some(mirror) = &mirror {
                record.mirror = mirror.clone();
            }
            if let Some(generation) = &cron_generation {
                record.cron_generation = generation.clone();
            }
            if let Some(deferred) = &deferred_idle {
                record.deferred_idle = deferred.clone();
            }
            record.retry_after = retry_after;
        };
        phase("schedule_release_start");
        if let Err(error) = schedule::release(runtime, schedule::SCHED_KEY, &run_id, &update, back)
        {
            runtime.admin_event(json!({"event": "cron.schedule_unavailable", "error": error}));
        }
        phase("schedule_release_end");
    }
    let mut done = match result {
        Ok(done) => done,
        Err(error) => {
            let mut metrics = json!(telemetry::execution::ExecutionMetrics::snapshot(
                runtime,
                execution_started
            ));
            metrics["scope"] = "tick_end".into();
            runtime.admin_event(json!({
                "event": "cron.execution", "run_id": run_id, "root_run_id": run_id,
                "status": "error", "error": error.to_string(), "execution_metrics": metrics,
            }));
            return Err(error);
        }
    };
    if done.ran {
        if let Some(sid) = done.value["service_id"].as_str() {
            phase("status_purge_start");
            let _ = purge_status_cache(runtime, sid);
            phase("status_purge_end");
        }
    }
    let mut metrics = json!(telemetry::execution::ExecutionMetrics::snapshot(
        runtime,
        execution_started,
    ));
    metrics["scope"] = "tick_end".into();
    metrics["heap_measurement"] = telemetry::execution::HEAP_MEASUREMENT.into();
    metrics["linear_memory_measurement"] = telemetry::execution::LINEAR_MEMORY_MEASUREMENT.into();
    let mut event = done.worker_telemetry.clone().unwrap_or_else(|| json!({}));
    event["event"] = "cron.execution".into();
    event["run_id"] = run_id.clone().into();
    event["root_run_id"] = run_id.into();
    event["execution_metrics"] = metrics.clone();
    runtime.admin_event(event);
    done.value["execution_metrics"] = metrics;
    done.value["worker_telemetry"] = done.worker_telemetry.into();
    Ok(done.value)
}

struct Dispatched {
    value: Value,
    mirror: Option<schedule::Mirror>,
    cron_generation: Option<String>,
    deferred_idle: Vec<schedule::DeferredIdleRun>,
    ran: bool,
    worker_telemetry: Option<Value>,
}

fn job_state(
    now: u64,
    outcome: &str,
    more_pending: bool,
    duration_ms: u64,
    previous: &schedule::JobState,
) -> schedule::JobState {
    schedule::JobState {
        service_id: previous.service_id.clone(),
        compact_idle: None,
        last_run: Some(now),
        last_success_period: previous.last_success_period,
        last_success_period_s: previous.last_success_period_s,
        retry_after: match outcome {
            "busy" => now + schedule::BUSY_RETRY_S,
            "error" => now + schedule::RETRY_S,
            _ => 0,
        },
        more_pending,
        last_status: outcome.into(),
        last_duration_ms: duration_ms,
        idle_streak: previous.idle_streak,
        last_productive: previous.last_productive,
        next_check_at: None,
        last_version: previous.last_version.clone(),
    }
}

#[allow(clippy::too_many_arguments)]
fn update_ingest_schedule(
    jobs: &mut schedule::Jobs,
    previous: &schedule::JobState,
    now: u64,
    period: u64,
    log_period_s: u64,
    outcome: &str,
    more_pending: bool,
    duration_ms: u64,
) {
    jobs.ingest = job_state(now, outcome, more_pending, duration_ms, &jobs.ingest);
    if outcome == "idle" && !more_pending {
        jobs.ingest.idle_streak = previous.idle_streak.saturating_add(1);
        let period_len = schedule::period_s(log_period_s);
        let trailing_end = jobs
            .ingest
            .last_productive
            .map(|prod_at| prod_at.saturating_add(period_len));
        let would_advance_period = jobs
            .ingest
            .last_success_period
            .is_some_and(|prev| period > prev)
            && jobs.ingest.last_success_period_s == Some(period_len);
        if would_advance_period && trailing_end.is_some_and(|end| now < end) {
            jobs.ingest.retry_after = now.saturating_add(schedule::ingest_tail_poll_s(period_len));
        } else {
            jobs.ingest.record_success(period, log_period_s);
        }
        return;
    }
    if !matches!(outcome, "busy" | "error") && !more_pending {
        jobs.ingest.record_success(period, log_period_s);
    }
    if matches!(outcome, "done" | "partial") || more_pending {
        jobs.ingest.idle_streak = 0;
        if matches!(outcome, "done" | "partial") {
            jobs.ingest.last_productive = Some(now);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch(
    runtime: &impl Runtime,
    trigger: &str,
    actor: &str,
    run_id: &str,
    shield: bool,
    idle: (u64, u64),
    carried: &std::cell::Cell<bool>,
    cached_sched: Option<&schedule::Sched>,
    execution_started: std::time::Instant,
) -> Result<Dispatched, TickError> {
    let started = std::time::Instant::now();
    let manual = trigger == "manual";
    let now = runtime.now();
    let bucket = now / ROW_BUCKET_S;
    let started_at = rfc3339_from_secs(now);
    let unconfigured = |last_tick| {
        if manual {
            return Err(TickError::ServiceNotConfigured);
        }
        Ok(Dispatched {
            value: tick_response(false, None, last_tick, None, Vec::new()),
            mirror: Some(schedule::Mirror::default()),
            ran: false,
            cron_generation: None,
            deferred_idle: Vec::new(),
            worker_telemetry: None,
        })
    };

    let mut cron_record = match runtime.admin_get("cron:state") {
        Ok(record) => record,
        Err(err) if err == "control_plane_unavailable" => return unconfigured(None),
        Err(err) => return Err(TickError::Other(err)),
    };
    let stale_local = cron_record
        .as_ref()
        .and_then(|r| Deserialize::deserialize(&r.value).ok())
        .is_some_and(|s: CronState| now.saturating_sub(s.last_tick.unwrap_or(0)) > 600);
    if stale_local {
        if let Some(token) = runtime
            .secret("fastly_token")
            .ok()
            .flatten()
            .filter(|t| !t.is_empty())
        {
            if let Ok(Some(fresh)) = runtime.admin_get_fresh("cron:state", &token) {
                cron_record = Some(fresh);
            }
        }
    }
    let record_gen = cron_record.as_ref().map(|r| r.generation.clone());
    let mut cron_state: CronState = cron_record
        .as_ref()
        .and_then(|r| Deserialize::deserialize(&r.value).ok())
        .unwrap_or_default();
    let mut deferred_idle = cached_sched
        .map(|s| s.deferred_idle.clone())
        .unwrap_or_default();
    let external_gen_unchanged =
        cached_sched.is_some_and(|sched| sched.cron_generation == record_gen);
    if let Some(sched) =
        cached_sched.filter(|_| external_gen_unchanged && !deferred_idle.is_empty())
    {
        cron_state.jobs.merge(&sched.mirror.jobs);
        if let Some(last) = deferred_idle.last() {
            cron_state.last_tick = cron_state
                .last_tick
                .max(sched.mirror.jobs.ingest.last_run)
                .max(sched.mirror.jobs.rum.last_run);
            cron_state.last_bucket = cron_state.last_bucket.max(Some(last.run.bucket));
        }
    }
    // A POP can cache the pre-reconcile schema longer than the raw log settle period.
    let (_, active_service, _) = load_installed_service_with(runtime, Runtime::admin_get_direct)?;
    let Some(svc) = active_service else {
        return unconfigured(cron_state.last_tick);
    };
    let service_id = Some(svc.service_id.clone());
    let rum_period = svc.rum.enabled.then_some(svc.rum.log_period);
    let mirror = schedule::Mirror::from_state(&cron_state, Some(svc.log_period))
        .with_rum(rum_period)
        .with_compaction(svc.compaction.target_bytes().is_some());
    let mut due = schedule::due(&mirror, now);
    let service_version = runtime.compute_service_version();
    if !manual && !reset::fencing(&svc) {
        if let Some(ver) = service_version.as_deref() {
            if cron_state.jobs.raw_delete.last_version.as_deref() != Some(ver)
                && now >= cron_state.jobs.raw_delete.retry_after
                && (!matches!(
                    cron_state.jobs.raw_delete.last_status.as_str(),
                    "missed" | "error" | "busy"
                ) || cron_state
                    .jobs
                    .raw_delete
                    .last_run
                    .is_none_or(|last| now >= last.saturating_add(schedule::RETRY_S)))
            {
                due.raw_delete = true;
            }
            if mirror.compaction
                && shield
                && cron_state.jobs.compact.last_version.as_deref() != Some(ver)
                && now >= cron_state.jobs.compact.retry_after
                && (!matches!(
                    cron_state.jobs.compact.last_status.as_str(),
                    "missed" | "error" | "busy"
                ) || cron_state
                    .jobs
                    .compact
                    .last_run
                    .is_none_or(|last| now >= last.saturating_add(schedule::COMPACT_INTERVAL_S)))
            {
                due.compact = true;
            }
        }
    }
    let ready = schedule::ready_period(now, mirror.log_period_s);
    if manual {
        due = schedule::Due {
            ingest: Some(ready),
            raw_delete: true,
            maint: shield,
            rum: rum_period.map(|_| schedule::ready_rum_period(now, mirror.rum_log_period_s)),
            compact: shield && mirror.compaction,
        };
    }
    if reset::fencing(&svc) {
        due.ingest = None;
        due.rum = None;
        due.raw_delete = false;
        due.compact = false;
    }
    if reset::rum_held(&svc) {
        due.rum = None;
    }
    if svc.data_reset.is_some() && shield {
        due.maint = true;
    }
    if !due.any() {
        return Ok(Dispatched {
            value: tick_response(true, service_id, cron_state.last_tick, None, Vec::new()),
            mirror: Some(mirror),
            ran: false,
            cron_generation: if external_gen_unchanged || deferred_idle.is_empty() {
                record_gen
            } else {
                cached_sched.and_then(|s| s.cron_generation.clone())
            },
            deferred_idle,
            worker_telemetry: None,
        });
    }

    let mut raw_delete_ran = false;
    let mut backend_requests_used = 2u32;
    let mut fos_manifest_key = None;
    let mut error = None;
    let outcome;
    let mut listed_raw_files = 0u64;
    let mut straggler_raw_files = 0u64;
    let mut converted_raw_files = 0u64;
    let mut deleted_raw_files = 0u64;
    let mut rows_written = 0u64;
    let mut bytes_written = 0u64;
    let buffer = LogBuffer::new(&svc.service_id, run_id);
    let settings = telemetry::api::operational_settings(runtime);
    let mut jobs = cron_state.jobs.clone();
    let mut stages: Vec<StageRow> = Vec::new();
    // `None`: no stage was dispatched; `Some(None)`: the worker did not answer.
    let mut maint_reply: Option<Option<usize>> = None;
    let mut maint_bundle_pending: Option<bool> = None;
    let mut observed_delete_history_active: Option<bool> = None;
    let mut observed_reconcile_next_at: Option<u64> = None;
    let mut maint_idle = false;
    let mut delete_pending = false;
    let maint_start = cron_state.maint_next % logs::MAINT_STAGES.len();
    let mut stage_rows = Vec::new();
    let mut maint_stage_health = Vec::new();
    let bundle_catchup = cron_state.jobs.maint.more_pending
        && cron_state.jobs.maint.retry_after > 0
        && cron_state
            .jobs
            .maint
            .last_run
            .is_some_and(|last| now < last + schedule::MAINT_BACKLOG_INTERVAL_S);
    let rum_due_now = due.rum.is_some_and(|_| svc.rum.enabled);
    let defer_bundle = cron_state.jobs.ingest.more_pending
        && svc.data_reset.is_none()
        && cron_state.jobs.maint.last_run.is_some_and(|last| {
            now < last
                .saturating_add(schedule::MAINT_INTERVAL_S)
                .saturating_add(schedule::MAINT_BACKLOG_INTERVAL_S)
        });
    let stage_body = (due.maint
        && !(bundle_catchup && (due.ingest.is_some() || rum_due_now) && svc.data_reset.is_none()))
    .then(|| {
        serde_json::to_value(stage::StageRequest {
            service_id: svc.service_id.clone(),
            run_id: run_id.to_owned(),
            tick_id: String::new(),
            trigger: trigger.into(),
            actor: actor.into(),
            bucket,
            start: maint_start,
            compact_only: false,
            allow_history: cron_state.delete_history_active != Some(false)
                || now < cron_state.delete_history_hold_until,
            allow_reconcile: now >= cron_state.reconcile_next_at
                || now < cron_state.reconcile_hold_until,
            defer_bundle,
        })
        .ok()
    })
    .flatten();
    let compact_body = due
        .compact
        .then(|| {
            serde_json::to_value(stage::StageRequest {
                service_id: svc.service_id.clone(),
                run_id: run_id.to_owned(),
                tick_id: String::new(),
                trigger: trigger.into(),
                actor: actor.into(),
                bucket,
                start: 0,
                compact_only: true,
                allow_history: false,
                allow_reconcile: false,
                defer_bundle: false,
            })
            .ok()
        })
        .flatten();
    let maint_sent = stage_body.is_some();
    let compact_sent = compact_body.is_some();
    // The maintenance stage and the compaction job ride along the fan-out as extras, in this
    // order, and `extra_results` answers in the same order.
    let extras: Vec<(String, Value)> = stage_body
        .into_iter()
        .chain(compact_body)
        .map(|body| (stage::PATH.to_owned(), body))
        .collect();
    let compact_at = usize::from(maint_sent);
    let answered = |replies: &[Result<Value, String>]| {
        let reply = replies
            .first()
            .filter(|_| maint_sent)
            .and_then(|r| r.as_ref().ok())?;
        Some((
            stage::reply_next(reply)?,
            stage::reply_rows(reply),
            stage::reply_stage_rows(reply),
            stage::reply_delete_pending(reply),
            stage::reply_bundle_pending(reply),
            stage::reply_delete_history_active(reply),
            stage::reply_reconcile_next_at(reply),
            stage::reply_maint_idle(reply),
        ))
    };
    // `None`: not dispatched; `Some(None)`: unanswered; `Some(Some(pending))`: ran.
    let mut compact_reply: Option<Option<bool>> = None;
    let mut compact_idle = None;
    let mut compact_next_check: Option<u64> = None;
    let mut compact_rows = Vec::new();
    let mut compact_stage_health = Vec::new();
    let mut compact_answered = |replies: &[Result<Value, String>]| {
        if !compact_sent {
            return;
        }
        compact_reply = Some(None);
        if let Some(Ok(reply)) = replies.get(compact_at) {
            if reply["status"] == "ok" {
                compact_reply = Some(Some(stage::reply_compact_pending(reply)));
                compact_idle = schedule::CompactIdle::deserialize(&reply["compact_idle"]).ok();
                compact_next_check = stage::reply_compact_next_check(reply);
                compact_rows = stage::reply_rows(reply);
                compact_stage_health = stage::reply_stage_rows(reply);
            }
        }
    };
    let has_creds = fos_credentials(runtime, &svc);
    let pre_stages_kv = runtime.kv_ops();
    let pre_stages_kv_a = runtime.kv_class_a_ops();
    let pre_stages_kv_b = runtime.kv_class_b_ops();
    let mut ingest_error = None;
    // The RUM stream runs when its own log period is due. It shares the ingest budget: it runs
    // after requests, or first on the tick after it was starved or left work pending, so
    // neither stream can hold the budget for long.
    let rum_due = due.rum.filter(|_| svc.rum.enabled);
    let rum_enabled = rum_due.is_some();
    let rum_first = rum_enabled && cron_state.rum_first;
    let mut next_rum_first = None;
    let mut observed_backfill_active = None;
    let mut extras = extras;
    let relayed_workers = std::cell::Cell::new(0u32);
    let worker_metrics = std::cell::RefCell::new(Vec::new());
    let maintenance_children = std::cell::Cell::new(0u32);
    let observe_extra =
        |name: &'static str, reply: Option<&Result<Value, String>>| {
            let reply = reply.and_then(|r| r.as_ref().ok());
            worker_metrics.borrow_mut().push(
                telemetry::execution::WorkerExecutionMetrics::from_reply(name, None, reply),
            );
            if let Some(reply) = reply {
                maintenance_children.set(
                    maintenance_children.get()
                        + reply["worker_requests"].as_u64().unwrap_or(0).min(32) as u32,
                );
                if let Some(children) = reply["worker_executions_metrics"].as_array() {
                    for child in children.iter().take(32) {
                        let kind = match child["kind"].as_str() {
                            Some("summary_bundle") => "summary_bundle",
                            Some("rum_compact") => "rum_compact",
                            Some("request_compact") => "request_compact",
                            Some("billing_rollup") => "billing_rollup",
                            Some("fos_billing_rollup") => "fos_billing_rollup",
                            _ => "unobserved_worker",
                        };
                        worker_metrics.borrow_mut().push(
                            telemetry::execution::WorkerExecutionMetrics::from_reply(
                                kind,
                                None,
                                (child["answered"] == true).then_some(child),
                            ),
                        );
                    }
                }
            }
        };
    let observe_extras = |replies: &[Result<Value, String>]| {
        if maint_sent {
            observe_extra("maintenance", replies.first());
        }
        if compact_sent {
            observe_extra("compaction", replies.get(compact_at));
        }
    };
    if let Some((ak, sk)) = &has_creds {
        let mut inline_queues: Vec<(String, Value)> = Vec::new();
        let held_cleanup_pending = std::cell::Cell::new(false);
        let rum_step = |extra: Vec<(String, Value)>| {
            let extras_sent = !extra.is_empty();
            let options = crate::ingest::coordinator::Options {
                reserve: INGEST_RESERVE,
                extra,
                defer_deleteq: true,
                ..crate::ingest::coordinator::Options::rum(runtime)
            };
            let span = VcpuSpan::start(runtime);
            let stage_started = std::time::Instant::now();
            let before = runtime.admin_remaining_calls();
            let mut stage = StageRow::new(TICK_STAGES[1], runtime.now());
            let (mut report, result) = crate::ingest::coordinator::coordinate_reporting(
                runtime, &svc, ak, sk, started, &buffer, &options,
            );
            relayed_workers.set(relayed_workers.get() + report.relayed_worker_requests);
            worker_metrics
                .borrow_mut()
                .append(&mut report.worker_executions_metrics);
            if extras_sent {
                observe_extras(&report.extra_results);
            }
            let pq = report.pending_deleteq.take();
            if result.is_ok() && report.failed > 0 {
                held_cleanup_pending.set(true);
            }
            let reply = extras_sent.then(|| report.extra_results.clone());
            stage.kv_ops += report.kv_ops;
            stage.cache_ops += report.cache_lookups;
            stage.cache_replaces += report.cache_replaces;
            stage.purges += report.purges;
            stage.more_pending = report.more_pending;
            stage.backlog = report.backlog;
            stage.listed = report.listed;
            stage.converted = report.converted;
            stage.lines_read = report.lines_read;
            stage.rows = report.rows;
            stage.bad_lines = report.bad_lines;
            stage.bytes = report.bytes;
            stage.files = report.files.len() as u64;
            let processed = if result.is_ok() {
                report.converted + report.failed
            } else {
                0
            };
            match result {
                Ok(()) => {
                    if report.stragglers > 0 {
                        let details = stage.details.get_or_insert_with(|| json!({}));
                        details["stragglers"] = report.stragglers.into();
                    }
                    if report.busy {
                        stage.outcome = "busy";
                    } else if stage.listed > 0 || processed > 0 {
                        stage.outcome = if report.more_pending {
                            "partial"
                        } else {
                            "done"
                        };
                    }
                }
                Err(reason) => {
                    stage.outcome = "error";
                    stage.error = Some(reason);
                }
            }
            stage.calls = before.saturating_sub(runtime.admin_remaining_calls());
            stage.duration_ms = stage_started.elapsed().as_millis() as u64;
            stage.ingest_metrics(&report);
            stage.apply_span(runtime, &span);
            (stage, reply, pq, processed, report.stragglers)
        };
        let second_fits = || {
            runtime.admin_elapsed(started) < crate::ingest::coordinator::DISPATCH_BY
                && runtime.admin_remaining_calls()
                    >= INGEST_RESERVE
                        + crate::ingest::TICK_RESERVE
                        + crate::ingest::coordinator::MIN_PLAN_CALLS
        };
        let mut rum_stage = None;
        let ingest_at = stages.len();
        if rum_first {
            let extra = std::mem::take(&mut extras);
            if maint_sent && !extra.is_empty() {
                maint_reply = Some(None);
            }
            let (stage, reply, pq, processed, stragglers) = rum_step(extra);
            if let Some(pq) = pq {
                inline_queues.push(pq);
            }
            if stage.outcome == "error" {
                if ingest_error.is_none() {
                    ingest_error = stage.error.clone();
                }
            } else {
                listed_raw_files += stage.listed;
                straggler_raw_files += stragglers;
                converted_raw_files += processed;
                rows_written += stage.rows;
                bytes_written += stage.bytes;
            }
            rum_stage = Some((stage, reply));
            next_rum_first = Some(false);
        }
        if let Some(period) = due.ingest.filter(|_| !rum_first || second_fits()) {
            let options = crate::ingest::coordinator::Options {
                reserve: INGEST_RESERVE,
                extra: extras.clone(),
                allow_backfill: cron_state.backfill_active != Some(false)
                    || now < cron_state.backfill_hold_until,
                sweep: true,
                defer_deleteq: true,
                ..crate::ingest::coordinator::Options::request(runtime)
            };
            if maint_sent && !options.extra.is_empty() {
                maint_reply = Some(None);
            }
            let span = VcpuSpan::start(runtime);
            let stage_started = std::time::Instant::now();
            let before = runtime.admin_remaining_calls();
            let mut stage = StageRow::new(TICK_STAGES[0], runtime.now());
            let (mut report, result) = crate::ingest::coordinator::coordinate_reporting(
                runtime, &svc, ak, sk, started, &buffer, &options,
            );
            observed_backfill_active = report.backfill_active;
            relayed_workers.set(relayed_workers.get() + report.relayed_worker_requests);
            worker_metrics
                .borrow_mut()
                .append(&mut report.worker_executions_metrics);
            if !options.extra.is_empty() {
                observe_extras(&report.extra_results);
                compact_answered(&report.extra_results);
            }
            if let Some(pq) = report.pending_deleteq.take() {
                inline_queues.push(pq);
            }
            // The stage worker may have run even when the ingest step failed.
            if let Some((
                next,
                rows,
                health_rows,
                pending,
                bundle_pending,
                history_active,
                reconcile_next_at,
                idle_flag,
            )) = answered(&report.extra_results)
            {
                maint_reply = Some(Some(next));
                maint_bundle_pending = bundle_pending;
                observed_delete_history_active = history_active;
                observed_reconcile_next_at = reconcile_next_at;
                maint_idle = idle_flag;
                stage_rows = rows;
                maint_stage_health = health_rows;
                delete_pending = pending;
            }
            stage.kv_ops += report.kv_ops;
            stage.cache_ops += report.cache_lookups;
            stage.cache_replaces += report.cache_replaces;
            stage.purges += report.purges;
            stage.backlog = report.backlog;
            stage.listed = report.listed;
            stage.converted = report.converted;
            stage.lines_read = report.lines_read;
            stage.rows = report.rows;
            stage.bad_lines = report.bad_lines;
            stage.bytes = report.bytes;
            stage.files = report.files.len() as u64;
            match result {
                Ok(()) => {
                    let req_processed = report.converted + report.failed;
                    listed_raw_files += report.listed;
                    straggler_raw_files += report.stragglers;
                    converted_raw_files += req_processed;
                    held_cleanup_pending.set(held_cleanup_pending.get() || report.failed > 0);
                    rows_written += report.rows;
                    bytes_written += report.bytes;
                    stage.more_pending = report.more_pending;
                    let mut details = serde_json::Map::new();
                    if report.stragglers > 0 {
                        details.insert("stragglers".into(), report.stragglers.into());
                    }
                    if report.shards_done > 0 {
                        details.insert("worker_vcpu_ms".into(), report.worker_vcpu_ms.into());
                        details.insert("summary_vcpu_ms".into(), report.summary_vcpu_ms.into());
                    }
                    if !details.is_empty() {
                        stage.details = Some(Value::Object(details));
                    }
                    if report.busy {
                        stage.outcome = "busy";
                    } else if report.listed > 0 || req_processed > 0 {
                        stage.outcome = if report.more_pending {
                            "partial"
                        } else {
                            "done"
                        };
                    }
                }
                Err(reason) => {
                    stage.outcome = "error";
                    stage.error = Some(reason.clone());
                    ingest_error = Some(reason);
                }
            }
            stage.calls = before.saturating_sub(runtime.admin_remaining_calls());
            stage.duration_ms = stage_started.elapsed().as_millis() as u64;
            stage.ingest_metrics(&report);
            stage.apply_span(runtime, &span);
            backend_requests_used += stage.calls;
            update_ingest_schedule(
                &mut jobs,
                &cron_state.jobs.ingest,
                now,
                period,
                mirror.log_period_s,
                stage.outcome,
                stage.more_pending,
                stage.duration_ms,
            );
            if !matches!(stage.outcome, "busy" | "error") {
                jobs.ingest.last_version = service_version.clone();
            }
            // A scheduled ingest is logged even when it found nothing: its row carries the
            // idle ticks and keeps the once-per-period cadence visible.
            stages.push(stage);
        } else if !extras.is_empty() {
            if maint_sent {
                maint_reply = Some(None);
            }
            let replies = runtime.worker_dispatch(&extras, crate::ingest::coordinator::DRAIN_AT);
            observe_extras(&replies);
            compact_answered(&replies);
            backend_requests_used += extras.len() as u32;
            if let Some((
                next,
                rows,
                health_rows,
                pending,
                bundle_pending,
                history_active,
                reconcile_next_at,
                idle_flag,
            )) = answered(&replies)
            {
                maint_reply = Some(Some(next));
                maint_bundle_pending = bundle_pending;
                observed_delete_history_active = history_active;
                observed_reconcile_next_at = reconcile_next_at;
                maint_idle = idle_flag;
                stage_rows = rows;
                maint_stage_health = health_rows;
                delete_pending = pending;
            }
        }

        if rum_enabled && !rum_first {
            if second_fits() {
                let (stage, _, pq, processed, stragglers) = rum_step(Vec::new());
                if let Some(pq) = pq {
                    inline_queues.push(pq);
                }
                if stage.outcome == "error" {
                    if ingest_error.is_none() {
                        ingest_error = stage.error.clone();
                    }
                } else {
                    listed_raw_files += stage.listed;
                    straggler_raw_files += stragglers;
                    converted_raw_files += processed;
                    rows_written += stage.rows;
                    bytes_written += stage.bytes;
                }
                next_rum_first = Some(stage.more_pending);
                rum_stage = Some((stage, None));
            } else {
                next_rum_first = Some(true);
            }
        }
        if let Some((stage, reply)) = rum_stage {
            if let Some(replies) = reply {
                compact_answered(&replies);
                if let Some((
                    next,
                    rows,
                    health_rows,
                    pending,
                    bundle_pending,
                    history_active,
                    reconcile_next_at,
                    idle_flag,
                )) = answered(&replies)
                {
                    maint_reply = Some(Some(next));
                    maint_bundle_pending = bundle_pending;
                    observed_delete_history_active = history_active;
                    observed_reconcile_next_at = reconcile_next_at;
                    maint_idle = idle_flag;
                    stage_rows = rows;
                    maint_stage_health = health_rows;
                    delete_pending = pending;
                }
            }
            backend_requests_used += stage.calls;
            jobs.rum = job_state(
                now,
                stage.outcome,
                stage.more_pending,
                stage.duration_ms,
                &jobs.rum,
            );
            jobs.rum.service_id = Some(svc.service_id.clone());
            if let Some(period) = rum_due
                .filter(|_| !matches!(stage.outcome, "busy" | "error") && !stage.more_pending)
            {
                jobs.rum.record_success(period, mirror.rum_log_period_s);
            }
            if !matches!(stage.outcome, "busy" | "error") {
                jobs.rum.last_version = service_version.clone();
            }
            // In run order: a RUM step that went first precedes the request row.
            stages.insert(if rum_first { ingest_at } else { stages.len() }, stage);
        }
        let check_kv_delete = jobs.raw_delete.more_pending
            || due.raw_delete
            || jobs
                .raw_delete
                .last_run
                .is_none_or(|last| now >= last.saturating_add(3_600))
            || held_cleanup_pending.get()
            || (converted_raw_files > 0 && inline_queues.is_empty());
        if !inline_queues.is_empty() || check_kv_delete {
            raw_delete_ran = true;
            if let Some(usage) = runtime.usage_agg() {
                usage.set_caller("cron:raw_delete");
            }
            let store = crate::ingest::storage::Store {
                runtime,
                service: &svc,
                access_key: ak.clone(),
                secret_key: sk.clone(),
                started,
                vcpu_start: 0,
            };
            let mut stage = StageRow::new(TICK_STAGES[2], runtime.now());
            let span = VcpuSpan::start(runtime);
            let stage_started = std::time::Instant::now();
            let before = runtime.admin_remaining_calls();
            match crate::ingest::retention::raw_delete_with_inline(
                &store,
                &buffer,
                TICK_TAIL,
                &settings,
                &inline_queues,
                check_kv_delete,
            ) {
                Ok(report) => {
                    deleted_raw_files = report.deleted;
                    stage.deleted = report.deleted;
                    stage.bytes = report.bytes;
                    stage.more_pending = report.more_pending;
                    if report.deleted + report.failed > 0 || report.more_pending {
                        stage.outcome = if report.more_pending {
                            "partial"
                        } else {
                            "done"
                        };
                    }
                    if report.failed > 0 {
                        stage.error = Some(format!("raw_delete_failed_{}", report.failed));
                    }
                }
                Err(reason) => {
                    stage.outcome = "error";
                    stage.more_pending = true;
                    stage.error = Some(match preserve_inline_deleteqs(runtime, &inline_queues) {
                        Ok(()) => reason,
                        Err(error) => format!("{reason};{error}"),
                    });
                }
            }
            stage.calls = before.saturating_sub(runtime.admin_remaining_calls());
            stage.duration_ms = stage_started.elapsed().as_millis() as u64;
            stage.apply_span(runtime, &span);
            backend_requests_used += stage.calls;
            jobs.raw_delete = job_state(
                now,
                stage.outcome,
                stage.more_pending,
                stage.duration_ms,
                &jobs.raw_delete,
            );
            jobs.raw_delete.service_id = Some(svc.service_id.clone());
            if stage.outcome != "error" {
                jobs.raw_delete.last_version = service_version.clone();
            }
            if stage.outcome != "idle" {
                stages.push(stage);
            }
        }
    } else {
        // Nothing can run without FOS credentials; back off instead of re-checking every second.
        jobs.ingest = job_state(now, "error", false, 0, &jobs.ingest);
        jobs.ingest.last_status = "unprovisioned".into();
        jobs.maint = job_state(now, "error", false, 0, &jobs.maint);
        jobs.maint.last_status = "unprovisioned".into();
    }
    if maint_reply.is_some() {
        let answered = matches!(maint_reply, Some(Some(_)));
        // A Delete Data step that stopped only for its budget brings the next stage forward at
        // once; a summary_bundle with work left brings it forward to the catch-up cadence.
        let delete_now = answered && delete_pending;
        // Only a bundle catch-up leaves a retry time; a Delete Data re-tick leaves none.
        let bundle_behind = jobs.maint.more_pending && jobs.maint.retry_after > 0;
        let catching_up =
            answered && schedule::maint_catching_up(bundle_behind, maint_bundle_pending);
        jobs.maint = job_state(
            now,
            if answered { "done" } else { "missed" },
            delete_now || catching_up,
            0,
            &jobs.maint,
        );
        if catching_up && !delete_now {
            jobs.maint.retry_after = now + schedule::MAINT_CATCHUP_S;
        }
        jobs.maint.next_check_at = (!delete_now
            && !catching_up
            && maint_idle
            && converted_raw_files == 0
            && svc.data_reset.is_none())
        .then_some(now.saturating_add(300));
    }
    if let Some(reply) = compact_reply {
        // Preserve a known compaction backlog when the stage worker does not answer before
        // `DRAIN_AT`, so a busy/slow compaction turn keeps its catch-up cadence instead of
        // falling back to `COMPACT_INTERVAL_S`.
        let pending = reply.unwrap_or(jobs.compact.more_pending);
        jobs.compact = job_state(
            now,
            if reply.is_some() { "done" } else { "missed" },
            pending,
            0,
            &jobs.compact,
        );
        jobs.compact.service_id = Some(svc.service_id.clone());
        if reply.is_some() {
            jobs.compact.last_version = service_version.clone();
        }
        jobs.compact.compact_idle = compact_idle;
        if pending {
            jobs.compact.retry_after = now + schedule::COMPACT_CATCHUP_S;
        }
        jobs.compact.next_check_at =
            if !pending && converted_raw_files == 0 && svc.data_reset.is_none() {
                compact_next_check
            } else {
                None
            };
    }
    if converted_raw_files > 0 || svc.data_reset.is_some() {
        jobs.maint.next_check_at = None;
        jobs.compact.next_check_at = None;
    }
    if let Some(reason) = ingest_error.clone() {
        error = Some(reason);
    }
    if manual {
        if let Some((ak, sk)) = has_creds {
            let key = format!(
                "{}meta/cron-runs/dt={}/{}.json",
                crate::ingest::scope(&svc),
                &started_at[..10],
                run_id
            );
            let finished_now = runtime.now();
            let manifest = json!({
                "id": run_id,
                "started_at": started_at,
                "finished_at": rfc3339_from_secs(finished_now),
                "duration_ms": finished_now.saturating_sub(now).saturating_mul(1000),
                "outcome": "done",
                "trigger": trigger,
                "actor": actor,
                "bucket": bucket,
                "service_id": svc.service_id,
                "fos_bucket": svc.fos_bucket,
                "listed_raw_files": listed_raw_files,
                "converted_raw_files": converted_raw_files,
                "deleted_raw_files": deleted_raw_files,
                "rows_written": rows_written,
                "bytes_written": bytes_written,
                "error": ingest_error,
            });
            backend_requests_used += 1;
            match runtime.admin_fos(FosRequest {
                body: manifest.to_string().into_bytes(),
                timeout: transport::request_timeout(
                    transport::FOS_TIMEOUT,
                    runtime.admin_elapsed(started),
                ),
                ..FosRequest::new("PUT", &svc.fos_region, &svc.fos_bucket, &key, &ak, &sk)
            }) {
                Ok(resp) if (200..300).contains(&resp.status) => {
                    fos_manifest_key = Some(key);
                    outcome = if ingest_error.is_some() {
                        "error"
                    } else {
                        "done"
                    }
                    .to_owned();
                }
                Ok(resp) => {
                    outcome = "error".to_owned();
                    error = Some(format!("fos_manifest_status_{}", resp.status));
                }
                Err(err) => {
                    outcome = "error".to_owned();
                    error = Some(err);
                }
            }
        } else {
            outcome = "done".to_owned();
        }
    } else if ingest_error.is_some() {
        outcome = "error".to_owned();
    } else if converted_raw_files > 0 {
        outcome = "done".to_owned();
    } else {
        outcome = "idle".to_owned();
    }

    let has_rum = stages.iter().any(|s| s.kind == TICK_STAGES[1]);
    let rum_idle_ok = !has_rum
        || (cron_state.jobs.rum.service_id.as_deref() == Some(svc.service_id.as_str())
            && cron_state.jobs.rum.last_success_period_s
                == Some(schedule::period_s(mirror.rum_log_period_s))
            && cron_state.jobs.rum.last_version.as_deref() == service_version.as_deref());
    let steady_state_idle = cached_sched.is_some()
        && !manual
        && cron_record.is_some()
        && (external_gen_unchanged || deferred_idle.is_empty())
        && cron_state.jobs.ingest.idle_streak >= 1
        && cron_state.jobs.ingest.last_success_period_s
            == Some(schedule::period_s(u64::from(svc.log_period)))
        && cron_state.jobs.ingest.last_version.as_deref() == service_version.as_deref()
        && rum_idle_ok
        && next_rum_first.is_none_or(|next| next == cron_state.rum_first)
        && outcome == "idle"
        && maint_reply.is_none()
        && compact_reply.is_none()
        && stage_rows.is_empty()
        && compact_rows.is_empty()
        && !stages.is_empty()
        && stages.iter().all(|s| {
            matches!(s.kind, "request_ingest" | "rum_ingest")
                && s.outcome == "idle"
                && !s.more_pending
        })
        && !raw_delete_ran;
    let defer_kv_writes =
        steady_state_idle && (deferred_idle.len() + 1) < schedule::IDLE_WRITE_BATCH as usize;

    let dispatched = runtime.worker_requests() + relayed_workers.get() + maintenance_children.get();
    let mut samples = worker_metrics.borrow_mut();
    let capacity = telemetry::execution::MAX_WORKER_METRICS;
    let truncated = samples.len() > capacity || dispatched as usize > capacity;
    samples.truncate(capacity);
    while samples.len() < (dispatched as usize).min(capacity) {
        samples.push(telemetry::execution::WorkerExecutionMetrics::from_reply(
            "unobserved_worker",
            None,
            None,
        ));
    }
    let worker_telemetry = json!({
        "root_run_id": run_id,
        "workers_dispatched": dispatched,
        "workers_answered": samples.iter().filter(|sample| sample.answered).count(),
        "worker_executions_metrics": *samples,
        "worker_metrics_truncated": truncated,
        "ingest_rows_written": stages.iter()
            .filter(|stage| matches!(stage.kind, "request_ingest" | "rum_ingest"))
            .map(|stage| stage.rows).sum::<u64>(),
        "ingest_bytes_written": stages.iter()
            .filter(|stage| matches!(stage.kind, "request_ingest" | "rum_ingest"))
            .map(|stage| stage.bytes).sum::<u64>(),
        "heap_measurement": telemetry::execution::HEAP_MEASUREMENT,
        "linear_memory_measurement": telemetry::execution::LINEAR_MEMORY_MEASUREMENT,
    });
    let mut rows: Vec<(WritableLogKind, Value)> = stages
        .iter()
        .map(|stage| {
            (
                WritableLogKind::CronRuns,
                stage.json(run_id, "", trigger, actor, bucket),
            )
        })
        .collect();
    rows.extend(stage_rows);
    rows.extend(compact_rows);
    let mut has_cron_row = false;
    if let Some((_, row)) = rows
        .iter_mut()
        .find(|(kind, _)| *kind == WritableLogKind::CronRuns)
    {
        row["idle_ticks"] = idle.0.into();
        row["idle_vcpu_ms"] = idle.1.into();
        row["worker_executions"] = (runtime.worker_requests() + relayed_workers.get()).into();
        let mut details: Value = row["details_json"]
            .as_str()
            .and_then(|text| serde_json::from_str(text).ok())
            .unwrap_or_else(|| json!({}));
        if let (Some(details), Some(worker_details)) =
            (details.as_object_mut(), worker_telemetry.as_object())
        {
            details.extend(worker_details.clone());
        }
        details["execution_metrics"] = json!(telemetry::execution::ExecutionMetrics::snapshot(
            runtime,
            execution_started,
        ));
        details["execution_metrics"]["scope"] = "tick_before_telemetry_flush".into();
        row["details_json"] = details.to_string().into();
        let base_kv = row["kv_ops"].as_u64().unwrap_or(0);
        let tail_kv = if defer_kv_writes {
            0
        } else {
            u64::from(CRON_STATE_CALLS)
        };
        row["kv_ops"] = (base_kv + u64::from(pre_stages_kv) + tail_kv).into();
        let base_kv_a = row["kv_class_a"].as_u64().unwrap_or(0);
        let base_kv_b = row["kv_class_b"].as_u64().unwrap_or(0);
        row["kv_class_a"] = (base_kv_a + u64::from(pre_stages_kv_a)).into();
        row["kv_class_b"] = (base_kv_b + u64::from(pre_stages_kv_b)).into();
        let base_replaces = row["cache_replaces"].as_u64().unwrap_or(0);
        row["cache_replaces"] = (base_replaces + idle.0 + if shield { 2 } else { 0 }).into();
        let base_purges = row["purges"].as_u64().unwrap_or(0);
        row["purges"] = (base_purges + u64::from(converted_raw_files > 0)).into();
        has_cron_row = true;
    }
    if !defer_kv_writes {
        for deferred in &deferred_idle {
            write_log(
                runtime,
                &buffer,
                WritableLogKind::CronRuns,
                deferred.row.clone(),
            );
            for extra in &deferred.extra_rows {
                write_log(runtime, &buffer, WritableLogKind::CronRuns, extra.clone());
            }
        }
        for (kind, row) in &rows {
            write_log(runtime, &buffer, *kind, row.clone());
        }
        telemetry::api::drain_runtime_rows(runtime, &buffer);
        if let Some(error) =
            telemetry::flush_request_buffer_reserving(runtime, &buffer, CRON_STATE_CALLS)
                .outbox_error
        {
            runtime.admin_event(json!({"event": "log.outbox_error", "error": error}));
        } else if has_cron_row {
            carried.set(true);
        }
        backend_requests_used += 1;
    }
    let finished_now = runtime.now();
    let duration_ms = finished_now.saturating_sub(now).saturating_mul(1000);
    let finished_at = rfc3339_from_secs(finished_now);

    let run = CronRun {
        id: run_id.to_owned(),
        started_at: started_at.clone(),
        finished_at,
        duration_ms,
        outcome,
        trigger: trigger.into(),
        actor: actor.into(),
        bucket,
        service_id: service_id.clone(),
        listed_raw_files,
        straggler_raw_files,
        converted_raw_files,
        deleted_raw_files,
        rows_written,
        bytes_written,
        backend_requests_used,
        fos_manifest_key,
        error,
    };

    if defer_kv_writes {
        let mut cron_rows = rows
            .into_iter()
            .filter_map(|(kind, row)| (kind == WritableLogKind::CronRuns).then_some(row));
        if let Some(row) = cron_rows.next() {
            deferred_idle.push(schedule::DeferredIdleRun {
                run: run.clone(),
                row,
                extra_rows: cron_rows.collect(),
            });
            if has_cron_row {
                carried.set(true);
            }
        }
        cron_state
            .runs
            .retain(|r| r.service_id.as_deref() == Some(svc.service_id.as_str()));
        cron_state.last_tick = Some(now);
        cron_state.last_bucket = Some(bucket);
        for deferred in &deferred_idle {
            cron_state.runs.insert(0, deferred.run.clone());
        }
        cron_state.runs.truncate(MAX_HISTORY_ENTRIES);
        cron_state.jobs.merge(&jobs);
        runtime.admin_event(json!({
            "event": "cron.tick",
            "id": run.id,
            "trigger": run.trigger,
            "actor": run.actor,
            "outcome": run.outcome,
            "bucket": run.bucket,
            "service_id": run.service_id,
            "fos_manifest_key": run.fos_manifest_key,
        }));
        return Ok(Dispatched {
            mirror: Some(
                schedule::Mirror::from_state(&cron_state, Some(svc.log_period))
                    .with_rum(rum_period)
                    .with_compaction(svc.compaction.target_bytes().is_some()),
            ),
            value: tick_response(
                true,
                service_id,
                cron_state.last_tick,
                Some(run),
                cron_state.runs,
            ),
            ran: false,
            cron_generation: record_gen,
            deferred_idle,
            worker_telemetry: Some(worker_telemetry),
        });
    }

    let flushed_idle = std::mem::take(&mut deferred_idle);
    let mut stage_health_rows = maint_stage_health;
    stage_health_rows.extend(compact_stage_health);
    let cron_state = save_cron_state(
        runtime,
        cron_record.as_ref(),
        cron_state,
        |state, conflict| {
            state
                .runs
                .retain(|r| r.service_id.as_deref() == Some(svc.service_id.as_str()));
            state.last_tick = Some(now);
            state.last_bucket = Some(bucket);
            if let Some(rum_first) = next_rum_first {
                state.rum_first = rum_first;
            }
            apply_observed_backfill(state, observed_backfill_active, now, conflict);
            apply_observed_delete_history(state, observed_delete_history_active, now, conflict);
            apply_observed_reconcile_next_at(state, observed_reconcile_next_at, now, conflict);
            if converted_raw_files > 0 {
                state.last_ingest_at = Some(now);
                state.last_ingest_service_id = Some(svc.service_id.clone());
            }
            for deferred in &flushed_idle {
                state.runs.insert(0, deferred.run.clone());
            }
            state.runs.insert(0, run.clone());
            state.runs.truncate(MAX_HISTORY_ENTRIES);
            state.jobs.merge(&jobs);
            record_stage_health(state, &stage_health_rows, now);
            if converted_raw_files > 0 || svc.data_reset.is_some() {
                state.jobs.maint.next_check_at = None;
                state.jobs.compact.next_check_at = None;
            }
            // Relative to the start this tick dispatched: a concurrent writer that already moved
            // `maint_next` wins, so a stale reply never moves it backwards.
            match maint_reply.filter(|_| state.maint_next % logs::MAINT_STAGES.len() == maint_start)
            {
                Some(Some(next)) => {
                    state.maint_next = next;
                    state.maint_misses = 0;
                }
                Some(None) => {
                    state.maint_misses += 1;
                    if state.maint_misses >= MAINT_MISS_LIMIT {
                        state.maint_next = (maint_start + 1) % logs::MAINT_STAGES.len();
                        state.maint_misses = 0;
                    }
                }
                None => {}
            }
        },
    )?;

    runtime.admin_event(json!({
        "event": "cron.tick",
        "id": run.id,
        "trigger": run.trigger,
        "actor": run.actor,
        "outcome": run.outcome,
        "bucket": run.bucket,
        "service_id": run.service_id,
        "fos_manifest_key": run.fos_manifest_key,
    }));

    Ok(Dispatched {
        mirror: Some(
            schedule::Mirror::from_state(&cron_state, Some(svc.log_period))
                .with_rum(rum_period)
                .with_compaction(svc.compaction.target_bytes().is_some()),
        ),
        value: tick_response(
            true,
            service_id,
            cron_state.last_tick,
            Some(run),
            cron_state.runs,
        ),
        ran: true,
        cron_generation: None,
        deferred_idle: Vec::new(),
        worker_telemetry: Some(worker_telemetry),
    })
}

const TRACKED_HEALTH_STAGES: &[&str] = &[
    "summary_bundle",
    "request_compact",
    "rum_compact",
    "retention_sweep",
    "catalog_gc",
    "log_compact",
    "delete_history",
    "storage_reconcile",
    "delete_data",
    "ngwaf_bots",
];
const CRITICAL_HEALTH_STAGES: &[&str] = &["summary_bundle", "request_compact", "rum_compact"];

/// Reduces a stage error string to an allowlisted safe code without object keys, URLs, or secrets.
pub fn safe_stage_error_code(raw: &str) -> String {
    let is_token = |s: &str, max: usize| {
        !s.is_empty()
            && s.len() <= max
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    };
    let mut parts = raw.trim().split(':');
    let Some(first) = parts.next() else {
        return "stage_error".into();
    };
    if matches!(first, "partial_unreadable" | "partial_unreadable_loop") {
        if let Some(reason) = parts.next().filter(|s| is_token(s, 40)) {
            return format!("{first}:{reason}");
        }
        return first.into();
    }
    if is_token(first, 64) {
        first.into()
    } else {
        "stage_error".into()
    }
}

fn record_stage_health(state: &mut CronState, rows: &[(WritableLogKind, Value)], now: u64) {
    for (kind, row) in rows {
        if *kind != WritableLogKind::CronRuns {
            continue;
        }
        let Some(stage) = row["cron_kind"].as_str() else {
            continue;
        };
        if !TRACKED_HEALTH_STAGES.contains(&stage) {
            continue;
        }
        let outcome = row["outcome"].as_str().unwrap_or("unknown");
        if outcome == "idle" {
            continue;
        }
        let raw_started = row["started_at"].as_u64().unwrap_or(0);
        let last_run = if raw_started > 1_000_000_000_000 {
            raw_started / 1000
        } else if raw_started > 0 {
            raw_started
        } else {
            now
        };
        if state
            .stage_health
            .get(stage)
            .is_some_and(|existing| existing.last_run > last_run)
        {
            continue;
        }
        let err = row["error"].as_str().filter(|s| !s.trim().is_empty());
        let (last_error_code, last_error_at) = match (err, outcome) {
            (Some(raw), _) => (Some(safe_stage_error_code(raw)), Some(last_run)),
            (None, "error") => (Some("stage_error".into()), Some(last_run)),
            _ => (None, None),
        };
        state.stage_health.insert(
            stage.to_owned(),
            StageHealth {
                outcome: outcome.to_owned(),
                last_run,
                last_error_code,
                last_error_at,
            },
        );
    }
}

pub struct CronAuditSnapshot {
    pub service_id: Option<String>,
    pub last_tick: Option<u64>,
    pub runs: Vec<CronRun>,
    pub service_audit: Vec<Value>,
    pub last_ingest_at: Option<String>,
    pub last_rum_sync_at: Option<String>,
    pub schedules: Vec<Value>,
    /// The front clock: its probe interval (what reconcile sets from these log periods) and the
    /// log periods behind it; null without an installed service.
    pub clock: Value,
    pub bundle_health: Option<crate::ingest::bundle::BundleHealth>,
    pub cron_state_error: Option<String>,
}

impl CronAuditSnapshot {
    /// The probe interval in whole seconds, or the 1 s floor without an installed service.
    pub fn clock_interval_s(&self) -> u64 {
        self.clock["probe_interval_s"]
            .as_f64()
            .map_or(CLOCK_INTERVAL_S, |s| s.ceil() as u64)
    }
}

pub struct HeaderBadgeSnapshot {
    pub last_tick: Option<u64>,
    pub last_ingest_at: Option<String>,
    pub latest_run_finished_at: Option<String>,
    pub last_rum_sync_at: Option<String>,
    pub bundle_health_status: Option<String>,
    pub cron_state_error: Option<String>,
}

fn load_cron_state(runtime: &impl Runtime) -> (CronState, Option<String>) {
    match runtime.admin_get("cron:state") {
        Ok(None) => (CronState::default(), None),
        Ok(Some(record)) => match serde_json::from_value(record.value) {
            Ok(state) => (state, None),
            Err(_) => {
                let err = "cron_state_invalid".to_owned();
                runtime.admin_event(json!({"event": "cron.state_read_failed", "error": err}));
                (CronState::default(), Some(err))
            }
        },
        Err(err) => {
            runtime.admin_event(json!({"event": "cron.state_read_failed", "error": err}));
            (CronState::default(), Some(err))
        }
    }
}

fn rum_last_run(rum: &schedule::JobState, active_service_id: Option<&str>) -> Option<u64> {
    rum.service_id
        .as_deref()
        .is_none_or(|sid| Some(sid) == active_service_id)
        .then_some(rum.last_run)
        .flatten()
}

fn compute_bundle_health(
    runtime: &impl Runtime,
    cron_state: &CronState,
) -> crate::ingest::bundle::BundleHealth {
    let state_val = runtime
        .admin_get(crate::ingest::bundle::STATE_KEY)
        .ok()
        .flatten()
        .map(|r| r.value);
    let mut health = crate::ingest::bundle::state_health(
        state_val.as_ref(),
        runtime.now() as i64,
        crate::ingest::bundle::BUNDLE_HEALTH_GRACE_S,
    );
    if let Some(sb) = cron_state.stage_health.get("summary_bundle") {
        health.last_run_at = Some(sb.last_run);
        health.last_outcome = Some(sb.outcome.clone());
        health.last_error_code = sb.last_error_code.clone();
        health.last_error_at = sb.last_error_at;
    }
    health.failing_stages = CRITICAL_HEALTH_STAGES
        .iter()
        .filter(|stage| {
            cron_state
                .stage_health
                .get(**stage)
                .is_some_and(|h| h.last_error_code.is_some())
        })
        .map(|s| (*s).to_owned())
        .collect();
    health.status = if health.stuck_partials > 0 || !health.failing_stages.is_empty() {
        "error"
    } else if health.behind_hours > 0 {
        "delayed"
    } else {
        "ok"
    }
    .to_owned();
    health
}

pub fn header_badge_snapshot(
    runtime: &impl Runtime,
    active_service: Option<&Service>,
) -> HeaderBadgeSnapshot {
    let (cron_state, cron_state_error) = load_cron_state(runtime);
    let cached_sched = runtime
        .on_log_shield()
        .then(|| schedule::peek(runtime, schedule::SCHED_KEY))
        .flatten();
    let active_service_id = active_service.map(|svc| svc.service_id.as_str());
    let rum_enabled = active_service.is_some_and(|svc| svc.rum.enabled);
    let last_ingest_at = active_service_id.and_then(|sid| ingest_time(&cron_state, sid));
    let latest_run_finished_at = active_service_id.and_then(|sid| {
        cron_state
            .runs
            .iter()
            .find(|r| r.service_id.as_deref() == Some(sid))
            .map(|r| r.finished_at.clone())
    });
    let last_rum_sync_at = rum_enabled
        .then(|| {
            rum_last_run(&cron_state.jobs.rum, active_service_id)
                .into_iter()
                .chain(
                    cached_sched
                        .as_ref()
                        .and_then(|sched| rum_last_run(&sched.mirror.jobs.rum, active_service_id)),
                )
                .max()
                .map(rfc3339_from_secs)
        })
        .flatten();
    let bundle_health_status =
        active_service_id.map(|_| compute_bundle_health(runtime, &cron_state).status);
    HeaderBadgeSnapshot {
        last_tick: cached_sched
            .as_ref()
            .map(|sched| sched.last_seen)
            .or(cron_state.last_tick),
        last_ingest_at,
        latest_run_finished_at,
        last_rum_sync_at,
        bundle_health_status,
        cron_state_error,
    }
}

pub fn cron_audit_snapshot(runtime: &impl Runtime) -> CronAuditSnapshot {
    let (cron_state, cron_state_error) = load_cron_state(runtime);

    let (svc_rec, active_service) = load_installed_service(runtime)
        .map(|(rec, svc, _)| (rec, svc))
        .unwrap_or((None, None));
    let mut schedules = schedule::task_schedules(runtime, &cron_state, active_service.as_ref());
    let clock = active_service.as_ref().map_or(Value::Null, |svc| {
        json!({
            "probe_interval_s": reconcile::clock_interval_ms(svc) as f64 / 1000.0,
            "log_period_s": svc.log_period,
            "rum_log_period_s": svc.rum.enabled.then_some(svc.rum.log_period),
        })
    });
    let cached_sched = runtime
        .on_log_shield()
        .then(|| schedule::peek(runtime, schedule::SCHED_KEY))
        .flatten();
    let rum_enabled = active_service.as_ref().is_some_and(|svc| svc.rum.enabled);
    let active_service_id = active_service.map(|svc| svc.service_id);
    let last_ingest_at = active_service_id
        .as_deref()
        .and_then(|sid| ingest_time(&cron_state, sid));
    let last_rum_sync_at = rum_enabled
        .then(|| {
            rum_last_run(&cron_state.jobs.rum, active_service_id.as_deref())
                .into_iter()
                .chain(cached_sched.as_ref().and_then(|sched| {
                    rum_last_run(&sched.mirror.jobs.rum, active_service_id.as_deref())
                }))
                .max()
                .map(rfc3339_from_secs)
        })
        .flatten();
    let service_audit = project_service_audit(svc_rec);
    let bundle_health = active_service_id.as_ref().map(|_| {
        let health = compute_bundle_health(runtime, &cron_state);
        for row in &mut schedules {
            if row["task"].as_str() == Some("summary_bundle") {
                row["behind_hours"] = json!(health.behind_hours);
                row["stuck_partials"] = json!(health.stuck_partials);
                if let Some(nh) = health.next_hour {
                    row["next_hour"] = json!(nh);
                }
            }
        }
        health
    });
    let active_runs = if let Some(ref sid) = active_service_id {
        cron_state
            .runs
            .into_iter()
            .filter(|r| r.service_id.as_deref() == Some(sid.as_str()))
            .collect()
    } else {
        Vec::new()
    };
    CronAuditSnapshot {
        service_id: active_service_id,
        last_tick: cached_sched
            .as_ref()
            .map(|sched| sched.last_seen)
            .or(cron_state.last_tick),
        runs: active_runs,
        service_audit,
        last_ingest_at,
        last_rum_sync_at,
        schedules,
        clock,
        bundle_health,
        cron_state_error,
    }
}

pub fn service_audit(runtime: &impl Runtime) -> Vec<Value> {
    let record = load_installed_service(runtime)
        .ok()
        .and_then(|(record, _, _)| record);
    project_service_audit(record)
}

fn project_service_audit(svc_rec: Option<Record>) -> Vec<Value> {
    let mut service_audit = Vec::new();

    if let Some(svc_rec) = svc_rec {
        let sid = svc_rec.value["service_id"].as_str().unwrap_or_default();
        if let Some(history) = svc_rec.value["_service_history"].as_array() {
            for item in history {
                let at = item["at"].as_u64().unwrap_or(0);
                let actor = item["actor"].as_str().unwrap_or("system");
                let event = item["event"].as_str().unwrap_or("service.event");
                service_audit.push(json!({
                    "id": format!("svc-{sid}-{}-{event}", item["seq"]),
                    "time": rfc3339_from_secs(at),
                    "timestamp": at,
                    "category": "control_plane",
                    "actor": actor,
                    "action": event,
                    "target": sid,
                    "details": item["details"].to_string(),
                }));
            }
        }
    }

    service_audit
}

pub fn last_ingest_at(runtime: &impl Runtime, service_id: Option<&str>) -> Option<String> {
    let (state, err) = load_cron_state(runtime);
    if err.is_some() {
        return None;
    }
    ingest_time(&state, service_id?)
}

/// The durable marker only exists for ingests after it was introduced, and only for one service,
/// so fall back to the newest retained run of this service that converted files.
fn ingest_time(state: &CronState, service_id: &str) -> Option<String> {
    if state.last_ingest_service_id.as_deref() == Some(service_id) {
        if let Some(at) = state.last_ingest_at {
            return Some(rfc3339_from_secs(at));
        }
    }
    state
        .runs
        .iter()
        .filter(|run| run.service_id.as_deref() == Some(service_id) && run.converted_raw_files > 0)
        .map(|run| run.started_at.clone())
        .max()
}

/// Internal job checkpoints and unrelated admin operations stay in the audit log.
pub fn service_history(service_audit: Vec<Value>) -> Vec<Value> {
    let mut combined = service_audit;
    combined.sort_by(|a, b| {
        let ta = a["timestamp"].as_u64().unwrap_or(0);
        let tb = b["timestamp"].as_u64().unwrap_or(0);
        tb.cmp(&ta)
    });
    combined.truncate(MAX_HISTORY_ENTRIES);
    combined
}

#[cfg(test)]
mod last_ingest_tests {
    use super::*;

    fn run(service: &str, started_at: &str, converted: u64) -> CronRun {
        CronRun {
            id: started_at.into(),
            started_at: started_at.into(),
            finished_at: started_at.into(),
            duration_ms: 0,
            outcome: "done".into(),
            trigger: "clock".into(),
            actor: "clock".into(),
            bucket: 0,
            service_id: Some(service.into()),
            listed_raw_files: converted,
            straggler_raw_files: 0,
            converted_raw_files: converted,
            deleted_raw_files: 0,
            rows_written: 0,
            bytes_written: 0,
            backend_requests_used: 0,
            fos_manifest_key: None,
            error: None,
        }
    }

    #[test]
    fn falls_back_to_newest_converting_run_of_the_service() {
        let state = CronState {
            runs: vec![
                run("A", "2026-10-30T21:06:00Z", 0),
                run("B", "2026-10-30T20:50:00Z", 3),
                run("A", "2026-10-30T20:45:59Z", 4),
                run("A", "2026-10-30T20:42:00Z", 1),
            ],
            ..Default::default()
        };
        assert_eq!(
            ingest_time(&state, "A").as_deref(),
            Some("2026-10-30T20:45:59Z")
        );
        assert_eq!(ingest_time(&state, "C"), None);
    }

    #[test]
    fn durable_marker_wins_only_for_its_own_service() {
        let state = CronState {
            last_ingest_at: Some(1_793_394_000),
            last_ingest_service_id: Some("A".into()),
            runs: vec![run("B", "2026-10-30T20:50:00Z", 3)],
            ..Default::default()
        };
        assert_eq!(
            ingest_time(&state, "A").as_deref(),
            Some(rfc3339_from_secs(1_793_394_000).as_str())
        );
        assert_eq!(
            ingest_time(&state, "B").as_deref(),
            Some("2026-10-30T20:50:00Z")
        );
    }

    #[test]
    fn tick_and_flush_errors_preserve_wire_strings() {
        assert_eq!(
            TickError::WorkerForbidden.to_string(),
            "worker_tick_forbidden"
        );
        assert_eq!(TickError::Busy.to_string(), "cron_busy");
        assert_eq!(
            TickError::ServiceNotConfigured.to_string(),
            "service_not_configured"
        );
        assert_eq!(TickError::from("kv_down").to_string(), "kv_down");
        assert_eq!(
            FlushError::WorkerForbidden.to_string(),
            "worker_tick_forbidden"
        );
        assert_eq!(FlushError::from("flush_failed").to_string(), "flush_failed");
    }
}

#[cfg(test)]
mod query_tests {
    use super::*;

    #[test]
    fn query_sid_takes_the_first_service_id_and_validates_it() {
        let sid = |query: &str| query_sid(query).ok();
        assert_eq!(sid("service_id=abc&service_id=def").as_deref(), Some("abc"));
        assert_eq!(sid("x=1&service_id=a%62c").as_deref(), Some("abc"));
        assert_eq!(sid("service_id=a-b&service_id=abc"), None);
        assert_eq!(sid("service_id="), None);
        assert_eq!(sid(""), None);
    }
}

#[cfg(test)]
mod stage_row_tests {
    use super::*;

    #[test]
    fn ingest_metrics_emits_unanswered_shards_and_busy_reason() {
        let mut stage = StageRow::new("request_ingest", 1_700_000_000);
        let mut report = crate::ingest::Report {
            shards_dispatched: 4,
            shards_done: 2,
            unanswered_shards: 2,
            ..Default::default()
        };
        stage.ingest_metrics(&report);
        let details = stage.details.as_ref().unwrap();
        assert_eq!(details["shards_dispatched"], 4);
        assert_eq!(details["shards_done"], 2);
        assert_eq!(details["unanswered_shards"], 2);
        assert!(details.get("busy_reason").is_none());

        report.mark_busy(crate::ingest::BusyReason::PlanLease);
        stage.ingest_metrics(&report);
        assert_eq!(stage.details.as_ref().unwrap()["busy_reason"], "plan_lease");
    }

    #[derive(Default)]
    struct KvSplitRt {
        kv_a: std::cell::Cell<u32>,
        kv_b: std::cell::Cell<u32>,
    }
    impl crate::setup::SetupStores for KvSplitRt {
        fn config_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn secret_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(true)
        }
    }
    impl Runtime for KvSplitRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_000
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            unreachable!()
        }
        fn versions(&self) -> Result<Value, String> {
            unreachable!()
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn kv_ops(&self) -> u32 {
            self.kv_a.get() + self.kv_b.get()
        }
        fn kv_class_a_ops(&self) -> u32 {
            self.kv_a.get()
        }
        fn kv_class_b_ops(&self) -> u32 {
            self.kv_b.get()
        }
    }

    #[test]
    fn stage_row_tracks_kv_class_a_and_b_deltas_separately() {
        let rt = KvSplitRt::default();
        rt.kv_a.set(1);
        rt.kv_b.set(2);
        let span = VcpuSpan::start(&rt);
        rt.kv_a.set(4);
        rt.kv_b.set(7);
        let mut stage = StageRow::new("request_ingest", 1_700_000_000);
        stage.apply_span(&rt, &span);
        let row = stage.json("run1", "", "clock", "clock", 1);
        assert_eq!(row["kv_ops"], 8);
        assert_eq!(row["kv_class_a"], 3);
        assert_eq!(row["kv_class_b"], 5);
    }

    struct FlushStageRt {
        cursor: Result<Option<Record>, String>,
        remaining_calls: u32,
    }
    impl crate::setup::SetupStores for FlushStageRt {
        fn config_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn secret_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(true)
        }
    }
    impl Runtime for FlushStageRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_000
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            unreachable!()
        }
        fn versions(&self) -> Result<Value, String> {
            unreachable!()
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            assert_eq!(key, "logs:cursor:svc");
            self.cursor.clone()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining_calls
        }
    }

    #[test]
    fn run_flush_stage_records_busy_reason_for_busy_and_deferred() {
        let svc: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 4, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "b", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap();
        let settings = telemetry::OperationalLogSettings::default();

        let busy_rt = FlushStageRt {
            cursor: Ok(Some(Record {
                generation: "1".into(),
                value: json!({
                    "active_txn": {"txn_id": "other"},
                    "lease_expires_at": 1_700_000_060,
                }),
            })),
            remaining_calls: 10,
        };
        let (busy, _, busy_deferred) = run_flush_stage(
            &busy_rt,
            &svc,
            "ak",
            "sk",
            &settings,
            std::time::Instant::now(),
            0,
        );
        assert_eq!(busy.outcome, "busy");
        assert!(!busy_deferred);
        assert_eq!(busy.details.as_ref().unwrap()["busy_reason"], "lease_held");

        let stale_rt = FlushStageRt {
            cursor: Err("admin_state_confirmation_stale".into()),
            remaining_calls: 10,
        };
        let (stale, _, stale_deferred) = run_flush_stage(
            &stale_rt,
            &svc,
            "ak",
            "sk",
            &settings,
            std::time::Instant::now(),
            0,
        );
        assert_eq!(stale.outcome, "partial");
        assert!(stale_deferred);
        assert_eq!(
            stale.details.as_ref().unwrap()["busy_reason"],
            "stale_confirmation"
        );

        let low_budget_rt = FlushStageRt {
            cursor: Ok(None),
            remaining_calls: 3,
        };
        let (low, _, low_deferred) = run_flush_stage(
            &low_budget_rt,
            &svc,
            "ak",
            "sk",
            &settings,
            std::time::Instant::now(),
            0,
        );
        assert_eq!(low.outcome, "partial");
        assert!(low_deferred);
        assert!(low.details.is_none());
    }
}

#[cfg(test)]
mod audit_outbox_tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct KvRt {
        kv: RefCell<BTreeMap<String, (String, Value)>>,
        next: Cell<u64>,
    }

    impl crate::setup::SetupStores for KvRt {
        fn config_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn secret_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(true)
        }
    }

    impl Runtime for KvRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0x11; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_000
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            Ok(self.kv.borrow().get(key).map(|(generation, value)| Record {
                value: value.clone(),
                generation: generation.clone(),
            }))
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            let mut kv = self.kv.borrow_mut();
            if kv.get(key).map(|(g, _)| g.as_str()) != generation {
                return Ok(false);
            }
            self.next.set(self.next.get() + 1);
            kv.insert(key.to_owned(), (self.next.get().to_string(), value.clone()));
            Ok(true)
        }
        fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
            Err("unused".into())
        }
        fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
            Err("unused".into())
        }
        fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
            Err("unused".into())
        }
    }

    fn service() -> Service {
        serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 4, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "b", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap()
    }

    #[test]
    fn settings_reassert_feature_fields_after_log_field_replacement() {
        let mut previous = service();
        previous.capture = Capture::Managed;
        previous.rum.enabled = true;
        previous.scoring = Some(ScoringConfig {
            enabled: true,
            ..Default::default()
        });
        previous.log_fields =
            json!({"groups":[], "custom_fields":[], "field_overrides":{"rid":true}});
        previous.log_fields["custom_fields"] = json!(scoring::scoring_custom_fields());
        previous.log_fields["custom_fields"][0]["committed"] = json!(true);
        let mut candidate = previous.clone();
        let mut committed = previous.log_fields["custom_fields"][0].clone();
        committed["enabled"] = json!(false);
        candidate.log_fields =
            json!({"groups":["A"], "custom_fields":[committed], "field_overrides":{}});
        reconcile_system_fields(&mut candidate, Some(&previous)).unwrap();
        assert!(candidate
            .active_log_field_ids()
            .iter()
            .any(|id| id == "rid"));
        assert_eq!(
            candidate.log_fields["custom_fields"],
            previous.log_fields["custom_fields"]
        );
    }

    fn job() -> Job {
        serde_json::from_value(json!({
            "id": "job1", "service_id": "svc", "kind": "update", "status": "running",
            "step": "s", "completed_steps": [], "changes": [], "created_at": 0, "updated_at": 0,
            "actor": "alice", "expected_generation": "g", "change_cursor": 0, "lease_until": 0,
            "fence": 0, "dry_run": false, "activate": false, "options": {}, "front_cursor": 0,
            "front_changes": []
        }))
        .unwrap()
    }

    fn seeded(rt: &KvRt, outbox: usize, base: Option<u64>) -> Record {
        let mut value =
            json!({"_audit_outbox": (0..outbox).map(|i| json!({"n": i})).collect::<Vec<_>>()});
        if let Some(base) = base {
            value["_audit_outbox_base"] = json!(base);
        }
        rt.kv
            .borrow_mut()
            .insert("svc:svc".into(), ("g0".into(), value));
        rt.admin_get("svc:svc").unwrap().unwrap()
    }

    fn stored(rt: &KvRt) -> Value {
        let mut value = rt.admin_get("svc:svc").unwrap().unwrap().value;
        value.as_object_mut().unwrap().remove("_kv_write_id");
        value
    }

    fn outbox(value: &Value) -> Vec<Value> {
        value["_audit_outbox"].as_array().unwrap().clone()
    }

    #[test]
    fn service_save_appends_or_caps_the_audit_outbox() {
        let rt = KvRt::default();
        let context = Context::new(&rt);
        let record = seeded(&rt, 2, Some(7));
        save_service_with_limit(
            &context,
            &record,
            &service(),
            "bob",
            "svc.update",
            3,
            false,
            false,
        )
        .unwrap();
        let value = stored(&rt);
        let entry = json!({"actor": "bob", "at": 1_700_000_000u64, "event": "svc.update", "config_version": 4});
        assert_eq!(value["_audit"], entry);
        assert_eq!(outbox(&value), [json!({"n": 0}), json!({"n": 1}), entry]);
        assert_eq!(value["_audit_outbox_base"], json!(7));

        let record = seeded(&rt, 3, None);
        let err =
            save_service_with_limit(&context, &record, &service(), "bob", "e", 3, false, false)
                .err()
                .map(|e| (e.status, e.code));
        assert_eq!(err, Some((409, "audit_archive_required")));

        let record = seeded(&rt, 3, None);
        save_service_with_limit(&context, &record, &service(), "bob", "e", 3, true, false).unwrap();
        let value = stored(&rt);
        assert_eq!(outbox(&value).len(), 3);
        assert_eq!(value["_audit_outbox_base"], Value::Null);
        assert!(value
            .as_object()
            .unwrap()
            .contains_key("_audit_outbox_base"));
    }

    #[test]
    fn job_save_appends_or_refuses_at_the_audit_outbox_limit() {
        let rt = KvRt::default();
        let context = Context::new(&rt);
        let record = seeded(&rt, 1, Some(3));
        save_job_service_with_limit(&context, &record, &service(), &job(), "job.step", "next", 2)
            .unwrap();
        let value = stored(&rt);
        let entry = json!({"actor": "alice", "at": 1_700_000_000u64, "event": "job.step", "job_id": "job1", "config_version": 4});
        assert_eq!(value["_audit"], entry);
        assert_eq!(outbox(&value), [json!({"n": 0}), entry]);
        assert_eq!(value["_audit_outbox_base"], json!(3));
        assert_eq!(
            value["_job_checkpoint"],
            json!({"job_id": "job1", "from_generation": "g0", "next": "next"})
        );

        let record = seeded(&rt, 2, None);
        let err = save_job_service_with_limit(&context, &record, &service(), &job(), "e", "n", 2)
            .err()
            .map(|e| (e.status, e.code));
        assert_eq!(err, Some((409, "audit_archive_required")));
        assert_eq!(outbox(&stored(&rt)).len(), 2);
    }

    #[test]
    fn backfill_gate_respects_hold_and_cas_conflict() {
        let now = 1_700_000_000;
        let mut state = CronState {
            backfill_active: Some(true),
            backfill_hold_until: now + BACKFILL_HOLD_S,
            ..Default::default()
        };
        apply_observed_backfill(&mut state, None, now, false);
        assert_eq!(state.backfill_active, Some(true));
        apply_observed_backfill(&mut state, Some(false), now, false);
        assert_eq!(state.backfill_active, Some(true));
        assert_eq!(state.backfill_hold_until, now + BACKFILL_HOLD_S);
        apply_observed_backfill(&mut state, Some(false), now + BACKFILL_HOLD_S, true);
        assert_eq!(state.backfill_active, Some(true));
        apply_observed_backfill(&mut state, Some(false), now + BACKFILL_HOLD_S, false);
        assert_eq!(state.backfill_active, Some(false));
        assert_eq!(state.backfill_hold_until, 0);
        apply_observed_backfill(&mut state, Some(true), now, true);
        assert_eq!(state.backfill_active, Some(true));

        let rt = KvRt::default();
        rt.kv.borrow_mut().insert(
            "cron:state".into(),
            (
                "2".into(),
                serde_json::to_value(CronState {
                    backfill_active: Some(true),
                    backfill_hold_until: now + BACKFILL_HOLD_S,
                    ..Default::default()
                })
                .unwrap(),
            ),
        );
        let stale_record = Record {
            generation: "1".into(),
            value: json!({}),
        };
        let saved = save_cron_state(
            &rt,
            Some(&stale_record),
            CronState::default(),
            |s, conflict| {
                apply_observed_backfill(s, Some(false), now + BACKFILL_HOLD_S, conflict);
            },
        )
        .unwrap();
        assert_eq!(saved.backfill_active, Some(true));
        assert_eq!(saved.backfill_hold_until, now + BACKFILL_HOLD_S);

        let mut hstate = CronState {
            delete_history_active: Some(true),
            delete_history_hold_until: now + HISTORY_HOLD_S,
            ..Default::default()
        };
        apply_observed_delete_history(&mut hstate, None, now, false);
        assert_eq!(hstate.delete_history_active, Some(true));
        apply_observed_delete_history(&mut hstate, Some(false), now, false);
        assert_eq!(hstate.delete_history_active, Some(true));
        apply_observed_delete_history(&mut hstate, Some(false), now + HISTORY_HOLD_S, true);
        assert_eq!(hstate.delete_history_active, Some(true));
        apply_observed_delete_history(&mut hstate, Some(false), now + HISTORY_HOLD_S, false);
        assert_eq!(hstate.delete_history_active, Some(false));
        assert_eq!(hstate.delete_history_hold_until, 0);
        apply_observed_delete_history(&mut hstate, Some(true), now, true);
        assert_eq!(hstate.delete_history_active, Some(true));

        let mut rstate = CronState {
            reconcile_next_at: 0,
            reconcile_hold_until: now + RECONCILE_HOLD_S,
            ..Default::default()
        };
        apply_observed_reconcile_next_at(&mut rstate, None, now, false);
        assert_eq!(rstate.reconcile_next_at, 0);
        apply_observed_reconcile_next_at(&mut rstate, Some(now + 21_600), now, false);
        assert_eq!(rstate.reconcile_next_at, 0);
        apply_observed_reconcile_next_at(
            &mut rstate,
            Some(now + 21_600),
            now + RECONCILE_HOLD_S,
            true,
        );
        assert_eq!(rstate.reconcile_next_at, 0);
        apply_observed_reconcile_next_at(
            &mut rstate,
            Some(now + 21_600),
            now + RECONCILE_HOLD_S,
            false,
        );
        assert_eq!(rstate.reconcile_next_at, now + 21_600);
        assert_eq!(rstate.reconcile_hold_until, 0);
        apply_observed_reconcile_next_at(&mut rstate, Some(0), now, true);
        assert_eq!(rstate.reconcile_next_at, 0);
    }

    #[test]
    fn stage_health_sanitizes_errors_and_clears_on_recovery() {
        assert_eq!(
            safe_stage_error_code(
                "partial_unreadable_loop:shield_edges_max:partial=sub-L4-s0-c204-n320729-h6bc6707d75e2f627.parquet"
            ),
            "partial_unreadable_loop:shield_edges_max"
        );
        assert_eq!(
            safe_stage_error_code("partial_unreadable:overview:https://secret.example/foo"),
            "partial_unreadable:overview"
        );
        assert_eq!(
            safe_stage_error_code("partial_unreadable:BAD/KEY=123:obj"),
            "partial_unreadable"
        );
        assert_eq!(
            safe_stage_error_code("backend_deadline"),
            "backend_deadline"
        );
        assert_eq!(
            safe_stage_error_code("GET https://bucket.example/token=secret"),
            "stage_error"
        );

        let mut state = CronState::default();
        record_stage_health(
            &mut state,
            &[(
                WritableLogKind::CronRuns,
                json!({
                    "cron_kind": "summary_bundle",
                    "outcome": "partial",
                    "started_at": 1_766_533_200_000u64,
                    "error": "partial_unreadable_loop:shield_edges_max:partial=sub-L4.parquet"
                }),
            )],
            1_766_533_200,
        );
        let entry = &state.stage_health["summary_bundle"];
        assert_eq!(
            entry.last_error_code.as_deref(),
            Some("partial_unreadable_loop:shield_edges_max")
        );
        assert_eq!(entry.last_run, 1_766_533_200);

        // Older row must not overwrite newer failure.
        record_stage_health(
            &mut state,
            &[(
                WritableLogKind::CronRuns,
                json!({
                    "cron_kind": "summary_bundle",
                    "outcome": "done",
                    "started_at": 1_766_533_100_000u64,
                }),
            )],
            1_766_533_100,
        );
        assert_eq!(
            state.stage_health["summary_bundle"]
                .last_error_code
                .as_deref(),
            Some("partial_unreadable_loop:shield_edges_max")
        );

        // Newer clean run clears the error code.
        record_stage_health(
            &mut state,
            &[(
                WritableLogKind::CronRuns,
                json!({
                    "cron_kind": "summary_bundle",
                    "outcome": "done",
                    "started_at": 1_766_533_260_000u64,
                }),
            )],
            1_766_533_260,
        );
        assert_eq!(state.stage_health["summary_bundle"].last_error_code, None);
        assert_eq!(state.stage_health["summary_bundle"].outcome, "done");

        let mut row = StageRow::new("summary_bundle", 1_766_533_320);
        row.outcome = "partial";
        row.error = Some(
            "partial_unreadable_loop:shield_edges_max:partial=sub-L4-s0-c1-n1-h0000000000000000.parquet"
                .into(),
        );
        let reply = json!({ "stage_rows": stage::stage_row_summaries(&[row]) });
        let parsed = stage::reply_stage_rows(&reply);
        assert_eq!(parsed.len(), 1);
        record_stage_health(&mut state, &parsed, 1_766_533_320);
        assert_eq!(
            state.stage_health["summary_bundle"]
                .last_error_code
                .as_deref(),
            Some("partial_unreadable_loop:shield_edges_max")
        );
    }

    #[test]
    fn save_cron_state_uses_admin_get_fresh_on_cas_conflict() {
        struct StaleLocalRt {
            fresh_calls: Cell<u32>,
            committed_gen: RefCell<Option<String>>,
        }
        impl crate::setup::SetupStores for StaleLocalRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for StaleLocalRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, key: &str) -> Result<Option<String>, String> {
                Ok((key == "fastly_token").then(|| "tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                1_766_533_320
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, _key: &str) -> Result<Option<Record>, String> {
                Ok(Some(Record {
                    generation: "1".into(),
                    value: serde_json::to_value(CronState::default()).unwrap(),
                }))
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                assert_eq!(key, "cron:state");
                assert_eq!(token, "tok");
                self.fresh_calls.set(self.fresh_calls.get() + 1);
                Ok(Some(Record {
                    generation: "2".into(),
                    value: serde_json::to_value(CronState {
                        maint_next: 5,
                        ..Default::default()
                    })
                    .unwrap(),
                }))
            }
            fn admin_cas(
                &self,
                _key: &str,
                generation: Option<&str>,
                _value: &Value,
            ) -> Result<bool, String> {
                if generation == Some("2") {
                    *self.committed_gen.borrow_mut() = Some("2".into());
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                Err("unused".into())
            }
            fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_event(&self, _: Value) {}
            fn admin_elapsed(&self, _: std::time::Instant) -> std::time::Duration {
                std::time::Duration::ZERO
            }
            fn admin_remaining_calls(&self) -> u32 {
                10
            }
        }
        let rt = StaleLocalRt {
            fresh_calls: Cell::new(0),
            committed_gen: RefCell::new(None),
        };
        let stale = Record {
            generation: "1".into(),
            value: serde_json::to_value(CronState::default()).unwrap(),
        };
        let saved = save_cron_state(&rt, Some(&stale), CronState::default(), |s, _| {
            s.last_tick = Some(1_766_533_320);
        })
        .unwrap();
        assert_eq!(rt.fresh_calls.get(), 1);
        assert_eq!(rt.committed_gen.borrow().as_deref(), Some("2"));
        assert_eq!(saved.maint_next, 5);
        assert_eq!(saved.last_tick, Some(1_766_533_320));
    }

    #[test]
    fn dispatch_caches_backfill_active_without_extra_kv_write_and_skips_when_false() {
        use std::cell::{Cell, RefCell};

        struct TickRt {
            kv: RefCell<BTreeMap<String, (String, Value)>>,
            bf_reads: Cell<u32>,
            cron_writes: Cell<u32>,
            next_gen: Cell<u64>,
        }
        impl crate::setup::SetupStores for TickRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for TickRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0x22; 32])
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key == crate::ingest::BACKFILL_KEY {
                    self.bf_reads.set(self.bf_reads.get() + 1);
                }
                Ok(self.kv.borrow().get(key).map(|(generation, value)| Record {
                    generation: generation.clone(),
                    value: value.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.as_str()) != generation {
                    return Ok(false);
                }
                if key == "cron:state" {
                    self.cron_writes.set(self.cron_writes.get() + 1);
                }
                self.next_gen.set(self.next_gen.get() + 1);
                kv.insert(key.into(), (self.next_gen.get().to_string(), value.clone()));
                Ok(true)
            }
            fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                Ok(FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let setup = |cron: CronState| {
            let rt = TickRt {
                kv: RefCell::new(BTreeMap::new()),
                bf_reads: Cell::new(0),
                cron_writes: Cell::new(0),
                next_gen: Cell::new(1),
            };
            rt.kv.borrow_mut().insert(
                "admin:install".into(),
                ("1".into(), json!({"service_id": "svc", "fence": 0})),
            );
            rt.kv.borrow_mut().insert(
                "svc:svc".into(),
                ("1".into(), serde_json::to_value(service()).unwrap()),
            );
            rt.kv.borrow_mut().insert(
                "cron:state".into(),
                ("1".into(), serde_json::to_value(cron).unwrap()),
            );
            rt
        };
        let idle_cron = |backfill_active: Option<bool>, backfill_hold_until: u64| {
            let mut cron = CronState {
                backfill_active,
                backfill_hold_until,
                ..Default::default()
            };
            cron.jobs.ingest.idle_streak = 1;
            cron.jobs.ingest.last_success_period_s = Some(120);
            cron.jobs.raw_delete.last_run = Some(1_700_000_000);
            cron.jobs.maint.last_run = Some(1_700_000_000);
            cron
        };
        let run_dispatch = |rt: &TickRt, cached: Option<&schedule::Sched>| {
            let carried = std::cell::Cell::new(false);
            dispatch(
                rt,
                "clock",
                "clock",
                "cron-1",
                true,
                (0, 0),
                &carried,
                cached,
                std::time::Instant::now(),
            )
            .unwrap()
        };

        // Deferred idle tick with unknown `backfill_active: None` reads once and does not force a KV A write.
        let rt = setup(idle_cron(None, 0));
        let sched = schedule::Sched {
            cron_generation: Some("1".into()),
            ..Default::default()
        };
        run_dispatch(&rt, Some(&sched));
        assert_eq!(rt.bf_reads.get(), 1);
        assert_eq!(rt.cron_writes.get(), 0);

        // Non-deferred tick with unknown `backfill_active: None` persists `Some(false)`.
        let rt = setup(idle_cron(None, 0));
        run_dispatch(&rt, None);
        assert_eq!(rt.bf_reads.get(), 1);
        assert_eq!(rt.cron_writes.get(), 1);
        assert_eq!(rt.kv.borrow()["cron:state"].1["backfill_active"], false);

        // Subsequent idle tick with `Some(false)` skips `ingest:backfill`.
        let rt = setup(idle_cron(Some(false), 0));
        run_dispatch(&rt, Some(&sched));
        assert_eq!(rt.bf_reads.get(), 0);

        // Activated `Some(true)` reads `ingest:backfill` and clears to `Some(false)` when hold expired.
        let rt = setup(idle_cron(Some(true), 0));
        run_dispatch(&rt, None);
        assert_eq!(rt.bf_reads.get(), 1);
        assert_eq!(rt.kv.borrow()["cron:state"].1["backfill_active"], false);

        // Defensive guard: open hold window still reads `ingest:backfill` even if hint is `Some(false)`.
        let rt = setup(idle_cron(Some(false), 1_700_000_010));
        run_dispatch(&rt, Some(&sched));
        assert_eq!(rt.bf_reads.get(), 1);
    }

    #[test]
    fn dispatch_defers_rum_aligned_idle_tick_and_buffers_all_cron_rows() {
        struct RumTickRt {
            kv: RefCell<BTreeMap<String, (String, Value)>>,
            cron_writes: Cell<u32>,
            next_gen: Cell<u64>,
            log_puts: RefCell<Vec<String>>,
        }
        impl crate::setup::SetupStores for RumTickRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for RumTickRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0x33; 32])
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).map(|(generation, value)| Record {
                    generation: generation.clone(),
                    value: value.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.as_str()) != generation {
                    return Ok(false);
                }
                if key == "cron:state" {
                    self.cron_writes.set(self.cron_writes.get() + 1);
                }
                self.next_gen.set(self.next_gen.get() + 1);
                kv.insert(key.into(), (self.next_gen.get().to_string(), value.clone()));
                Ok(true)
            }
            fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                if req.method == "PUT" {
                    self.log_puts.borrow_mut().push(req.key.to_owned());
                }
                Ok(FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let setup = |rum_period_s: Option<u64>, rum_first: bool, rum_service: Option<&str>| {
            let mut svc = service();
            svc.rum.enabled = true;
            svc.rum.log_period = 120;
            let mut cron = CronState {
                backfill_active: Some(false),
                rum_first,
                ..Default::default()
            };
            cron.jobs.ingest.idle_streak = 1;
            cron.jobs.ingest.last_success_period_s = Some(120);
            cron.jobs.rum.service_id = rum_service.map(str::to_owned);
            cron.jobs.rum.last_success_period_s = rum_period_s;
            cron.jobs.raw_delete.last_run = Some(1_700_000_000);
            cron.jobs.maint.last_run = Some(1_700_000_000);
            let rt = RumTickRt {
                kv: RefCell::new(BTreeMap::new()),
                cron_writes: Cell::new(0),
                next_gen: Cell::new(1),
                log_puts: RefCell::new(Vec::new()),
            };
            rt.kv.borrow_mut().insert(
                "admin:install".into(),
                ("1".into(), json!({"service_id": "svc", "fence": 0})),
            );
            rt.kv.borrow_mut().insert(
                "svc:svc".into(),
                ("1".into(), serde_json::to_value(svc).unwrap()),
            );
            rt.kv.borrow_mut().insert(
                "cron:state".into(),
                ("1".into(), serde_json::to_value(cron).unwrap()),
            );
            rt
        };
        let run_dispatch = |rt: &RumTickRt, cached: &schedule::Sched| {
            let carried = std::cell::Cell::new(false);
            dispatch(
                rt,
                "clock",
                "clock",
                "cron-rum",
                true,
                (0, 0),
                &carried,
                Some(cached),
                std::time::Instant::now(),
            )
            .unwrap()
        };

        // Matching RUM cadence + service_id + stable rum_first defers KV writes and buffers both rows.
        let rt = setup(Some(120), false, Some("svc"));
        let sched = schedule::Sched {
            cron_generation: Some("1".into()),
            ..Default::default()
        };
        let done = run_dispatch(&rt, &sched);
        assert_eq!(rt.cron_writes.get(), 0);
        assert_eq!(done.deferred_idle.len(), 1);
        assert_eq!(done.deferred_idle[0].row["cron_kind"], TICK_STAGES[0]);
        assert_eq!(done.deferred_idle[0].extra_rows.len(), 1);
        assert_eq!(
            done.deferred_idle[0].extra_rows[0]["cron_kind"],
            TICK_STAGES[1]
        );

        // Flushing the buffered RUM-aligned idle run writes both CronRuns rows to the outbox
        // while keeping only one CronRun entry in cron:state history.
        let mut flush_sched = sched.clone();
        flush_sched.deferred_idle = done.deferred_idle.clone();
        flush_sched
            .deferred_idle
            .extend(std::iter::repeat_n(done.deferred_idle[0].clone(), 4));
        let flushed = run_dispatch(&rt, &flush_sched);
        assert_eq!(rt.cron_writes.get(), 1);
        assert!(flushed.deferred_idle.is_empty());
        let outbox_ndjson: String = rt
            .kv
            .borrow()
            .iter()
            .filter(|(k, _)| k.starts_with("logq_svc_"))
            .filter_map(|(_, (_, v))| v["ndjson"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let cron_lines: Vec<Value> = outbox_ndjson
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|row| row["kind"] == "cron_runs")
            .collect();
        assert_eq!(
            cron_lines
                .iter()
                .filter(|r| r["cron_kind"] == TICK_STAGES[0])
                .count(),
            6
        );
        assert_eq!(
            cron_lines
                .iter()
                .filter(|r| r["cron_kind"] == TICK_STAGES[1])
                .count(),
            6
        );
        assert_eq!(
            rt.kv.borrow()["cron:state"].1["runs"]
                .as_array()
                .unwrap()
                .len(),
            6
        );

        // Mismatched rum.last_success_period_s flushes immediately instead of deferring.
        let rt = setup(Some(60), false, Some("svc"));
        let done = run_dispatch(&rt, &sched);
        assert_eq!(rt.cron_writes.get(), 1);
        assert!(done.deferred_idle.is_empty());

        // Clearing rum_first: true -> false persists immediately so rum_first does not stick.
        let rt = setup(Some(120), true, Some("svc"));
        let done = run_dispatch(&rt, &sched);
        assert_eq!(rt.cron_writes.get(), 1);
        assert!(done.deferred_idle.is_empty());
        assert_eq!(rt.kv.borrow()["cron:state"].1["rum_first"], false);
    }

    #[test]
    fn idle_batching_flushes_first_tick_after_service_version_change() {
        struct VersionedTickRt {
            kv: RefCell<BTreeMap<String, (String, Value)>>,
            cron_writes: Cell<u32>,
            next_gen: Cell<u32>,
            now_s: Cell<u64>,
            version: &'static str,
        }
        impl crate::setup::SetupStores for VersionedTickRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for VersionedTickRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                Ok(Some(match key {
                    "install_name" => "i".into(),
                    "public_base_url" => "https://example.test".into(),
                    _ => "x".into(),
                }))
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("s".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                self.now_s.get()
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Err("unused".into())
            }
            fn versions(&self) -> Result<Value, String> {
                Err("unused".into())
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                Some(self.version.to_owned())
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).map(|(generation, value)| Record {
                    generation: generation.clone(),
                    value: value.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.as_str()) != generation {
                    return Ok(false);
                }
                if key == "cron:state" {
                    self.cron_writes.set(self.cron_writes.get() + 1);
                }
                self.next_gen.set(self.next_gen.get() + 1);
                kv.insert(key.into(), (self.next_gen.get().to_string(), value.clone()));
                Ok(true)
            }
            fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                Ok(FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }
        let setup = |ingest_ver: &str, rum_ver: &str, rum_enabled: bool| {
            let mut svc = service();
            svc.rum.enabled = rum_enabled;
            svc.rum.log_period = 120;
            let mut cron = CronState {
                backfill_active: Some(false),
                ..Default::default()
            };
            cron.jobs.ingest.idle_streak = 1;
            cron.jobs.ingest.last_success_period_s = Some(120);
            cron.jobs.ingest.last_version = Some(ingest_ver.to_owned());
            cron.jobs.rum.service_id = Some("svc".to_owned());
            cron.jobs.rum.last_success_period_s = Some(120);
            cron.jobs.rum.last_version = Some(rum_ver.to_owned());
            cron.jobs.raw_delete.last_run = Some(1_700_000_000);
            cron.jobs.raw_delete.last_version = Some("2".to_owned());
            cron.jobs.maint.last_run = Some(1_700_000_000);
            cron.jobs.maint.next_check_at = Some(1_700_000_300);
            let rt = VersionedTickRt {
                kv: RefCell::new(BTreeMap::new()),
                cron_writes: Cell::new(0),
                next_gen: Cell::new(1),
                now_s: Cell::new(1_700_000_000),
                version: "2",
            };
            rt.kv.borrow_mut().insert(
                "admin:install".into(),
                ("1".into(), json!({"service_id": "svc", "fence": 0})),
            );
            rt.kv.borrow_mut().insert(
                "svc:svc".into(),
                ("1".into(), serde_json::to_value(svc).unwrap()),
            );
            rt.kv.borrow_mut().insert(
                "cron:state".into(),
                ("1".into(), serde_json::to_value(cron).unwrap()),
            );
            rt
        };
        let run_dispatch = |rt: &VersionedTickRt, cron_gen: &str| {
            let carried = std::cell::Cell::new(false);
            let sched = schedule::Sched {
                cron_generation: Some(cron_gen.to_owned()),
                ..Default::default()
            };
            dispatch(
                rt,
                "clock",
                "clock",
                "cron-ver",
                true,
                (0, 0),
                &carried,
                Some(&sched),
                std::time::Instant::now(),
            )
            .unwrap()
        };

        // First idle tick after deploy flushes request_ingest and records the new version.
        let rt = setup("1", "2", false);
        let first = run_dispatch(&rt, "1");
        assert_eq!(rt.cron_writes.get(), 1);
        assert!(first.deferred_idle.is_empty());
        assert_eq!(
            rt.kv.borrow()["cron:state"].1["jobs"]["ingest"]["last_version"],
            "2"
        );
        // Next idle tick on the same version resumes deferring KV writes.
        rt.now_s.set(1_700_000_120);
        let second = run_dispatch(&rt, "2");
        assert_eq!(rt.cron_writes.get(), 1);
        assert_eq!(second.deferred_idle.len(), 1);

        // With RUM enabled, stale rum.last_version also flushes immediately and updates.
        let rt = setup("2", "1", true);
        let first_rum = run_dispatch(&rt, "1");
        assert_eq!(rt.cron_writes.get(), 1);
        assert!(first_rum.deferred_idle.is_empty());
        assert_eq!(
            rt.kv.borrow()["cron:state"].1["jobs"]["rum"]["last_version"],
            "2"
        );
        rt.now_s.set(1_700_000_120);
        let second_rum = run_dispatch(&rt, "2");
        assert_eq!(rt.cron_writes.get(), 1);
        assert_eq!(second_rum.deferred_idle.len(), 1);
    }

    #[test]
    fn purge_front_config_and_bootstrap_is_best_effort() {
        struct PurgeRt {
            purged: RefCell<Vec<String>>,
            fail: bool,
        }
        impl crate::setup::SetupStores for PurgeRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for PurgeRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "front_service_id").then(|| "frontSvc123".into()))
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "t").then(|| "tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                0
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_api(&self, req: ApiRequest<'_>) -> Result<ApiResponse, String> {
                self.purged.borrow_mut().push(req.path.to_owned());
                if self.fail {
                    return Err("front_down".into());
                }
                Ok(ApiResponse {
                    status: 200,
                    body: json!({}),
                    retry_after: None,
                })
            }
        }

        let rt = PurgeRt {
            purged: RefCell::new(Vec::new()),
            fail: true,
        };
        purge_front_config_and_bootstrap(&rt, &service());
        assert_eq!(
            rt.purged.borrow().as_slice(),
            [
                "/service/frontSvc123/purge/fla-config-svc",
                "/service/frontSvc123/purge/fla-bootstrap-svc",
            ]
        );
    }

    #[test]
    fn purge_front_surrogates_preserves_confirmation_read_budget() {
        use std::cell::Cell;

        struct BudgetRt {
            remaining: Cell<u32>,
            purged: RefCell<Vec<String>>,
        }
        impl crate::setup::SetupStores for BudgetRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for BudgetRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "front_service_id").then(|| "frontSvc123".into()))
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "t").then(|| "tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                0
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_api(&self, req: ApiRequest<'_>) -> Result<ApiResponse, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                self.purged.borrow_mut().push(req.path.to_owned());
                Ok(ApiResponse {
                    status: 200,
                    body: json!({}),
                    retry_after: None,
                })
            }
        }

        let low = BudgetRt {
            remaining: Cell::new(3),
            purged: RefCell::new(Vec::new()),
        };
        purge_front_config_and_bootstrap(&low, &service());
        assert!(low.purged.borrow().is_empty());

        let exact = BudgetRt {
            remaining: Cell::new(4),
            purged: RefCell::new(Vec::new()),
        };
        purge_front_config_and_bootstrap(&exact, &service());
        assert_eq!(
            exact.purged.borrow().as_slice(),
            ["/service/frontSvc123/purge/fla-config-svc"]
        );
        assert_eq!(exact.remaining.get(), 3);
    }

    #[test]
    fn update_ingest_schedule_holds_period_advance_during_active_tail() {
        let mut jobs = schedule::Jobs::default();
        let prev = schedule::JobState::default();
        let t0 = 1_700_000_100u64;
        let p0 = schedule::ready_period(t0, 60);
        update_ingest_schedule(&mut jobs, &prev, t0, p0, 60, "done", false, 100);
        assert_eq!(jobs.ingest.last_productive, Some(t0));
        assert_eq!(jobs.ingest.last_success_period, Some(p0));
        assert_eq!(jobs.ingest.idle_streak, 0);

        // First idle poll crossing into the next period while still inside the active tail
        // (`prod_at + period`) holds the watermark and schedules a tail poll.
        let t1 = t0 + 45;
        let p1 = schedule::ready_period(t1, 60);
        assert!(p1 > p0);
        let prev = jobs.ingest.clone();
        update_ingest_schedule(&mut jobs, &prev, t1, p1, 60, "idle", false, 20);
        assert_eq!(jobs.ingest.last_success_period, Some(p0));
        assert_eq!(jobs.ingest.idle_streak, 1);
        assert_eq!(
            jobs.ingest.retry_after,
            t1 + schedule::ingest_tail_poll_s(60)
        );
        let mirror = schedule::Mirror {
            configured: true,
            log_period_s: 60,
            jobs: jobs.clone(),
            ..Default::default()
        };
        assert_eq!(
            schedule::next_ingest_at(&mirror),
            t1 + schedule::ingest_tail_poll_s(60)
        );
        assert!(schedule::due(&mirror, jobs.ingest.retry_after - 1)
            .ingest
            .is_none());
        assert!(schedule::due(&mirror, jobs.ingest.retry_after)
            .ingest
            .is_some());

        // At `prod_at + period`, the scheduled idle poll advances the watermark and clears retry_after.
        let t2 = t0 + 60;
        let p2 = schedule::ready_period(t2, 60);
        let prev = jobs.ingest.clone();
        update_ingest_schedule(&mut jobs, &prev, t2, p2, 60, "idle", false, 20);
        assert_eq!(jobs.ingest.last_success_period, Some(p2));
        assert_eq!(jobs.ingest.retry_after, 0);
    }

    #[test]
    fn flush_once_backs_off_on_deferred_instead_of_immediate_retry() {
        struct FlushDeferredRt;
        impl crate::setup::SetupStores for FlushDeferredRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for FlushDeferredRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok(matches!(name, "ak" | "sk").then(|| "val".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_remaining_calls(&self) -> u32 {
                3
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                let value = match key {
                    "admin:install" => json!({"service_id": "svc", "fence": 0}),
                    "svc:svc" => json!({
                        "service_id": "svc", "name": "n", "status": "active",
                        "created_at": 0, "updated_at": 0, "config_version": 1,
                        "logging_enabled": true, "logging_endpoint_name": "e",
                        "log_period": 120, "sample_rate": 1, "edge_only": false,
                        "custom_condition": "", "fos_bucket": "fos-abcdefghijklmnopqrst12-logs",
                        "fos_prefix": "", "fos_region": "us-east-1", "fos_endpoint": "x",
                        "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
                        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
                        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
                        "last_activated_version": null, "last_reconcile": null,
                        "pending_job_id": null
                    }),
                    _ => return Ok(None),
                };
                Ok(Some(Record {
                    generation: "1".into(),
                    value,
                }))
            }
        }

        let now = 1_700_000_000u64;
        let (result, carried, wake_at) = flush_once(
            &FlushDeferredRt,
            std::time::Instant::now(),
            now,
            "flush-1",
            (0, 0),
        );
        assert!(carried);
        assert_eq!(result["outcome"], "partial");
        assert_eq!(result["more_pending"], false);
        assert_eq!(wake_at, now + schedule::RETRY_S);
    }

    #[test]
    fn flush_wake_at_bounds_deferred_and_preserves_other_outcomes() {
        let now = 1_700_000_000u64;
        assert_eq!(
            flush_wake_at(now, "partial", false, true, None, 300),
            now + schedule::RETRY_S
        );
        assert_eq!(
            flush_wake_at(now, "partial", false, true, Some(now), 300),
            now + schedule::RETRY_S
        );
        assert_eq!(
            flush_wake_at(now, "partial", false, true, Some(now + 120), 300),
            now + 120
        );
        assert_eq!(
            flush_wake_at(now, "partial", false, true, Some(now + 10_000), 300),
            now + 300
        );
        assert_eq!(
            flush_wake_at(now, "partial", true, false, Some(now + 120), 300),
            now
        );
        assert_eq!(
            flush_wake_at(now, "busy", false, false, Some(now + 120), 300),
            now + schedule::BUSY_RETRY_S
        );
        assert_eq!(
            flush_wake_at(now, "error", false, false, Some(now + 120), 300),
            now + schedule::RETRY_S
        );
        assert_eq!(
            flush_wake_at(now, "idle", false, false, Some(now + 180), 300),
            now + 180
        );
    }

    #[test]
    fn save_cron_state_logs_failure_before_returning_error() {
        use std::cell::RefCell;

        struct FailRt {
            cas_result: Result<bool, String>,
            fresh_result: Result<Option<Record>, String>,
            events: RefCell<Vec<Value>>,
        }
        impl crate::setup::SetupStores for FailRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for FailRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, key: &str) -> Result<Option<String>, String> {
                Ok((key == "fastly_token").then(|| "tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                1_766_533_320
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, _: &str) -> Result<Option<Record>, String> {
                Ok(None)
            }
            fn admin_get_fresh(&self, _: &str, _: &str) -> Result<Option<Record>, String> {
                self.fresh_result.clone()
            }
            fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
                self.cas_result.clone()
            }
            fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                Err("unused".into())
            }
            fn admin_event(&self, event: Value) {
                self.events.borrow_mut().push(event);
            }
        }

        let stale = Record {
            generation: "1".into(),
            value: serde_json::to_value(CronState::default()).unwrap(),
        };

        let rt_cas_err = FailRt {
            cas_result: Err("admin_state_cas_confirm_failed".into()),
            fresh_result: Ok(None),
            events: RefCell::new(Vec::new()),
        };
        assert_eq!(
            save_cron_state(&rt_cas_err, Some(&stale), CronState::default(), |_, _| {})
                .unwrap_err(),
            "admin_state_cas_confirm_failed"
        );
        assert!(rt_cas_err.events.borrow().iter().any(|e| {
            e["event"] == "cron.state_save_failed" && e["error"] == "admin_state_cas_confirm_failed"
        }));

        let rt_fresh_err = FailRt {
            cas_result: Ok(false),
            fresh_result: Err("admin_state_confirmation_stale".into()),
            events: RefCell::new(Vec::new()),
        };
        assert_eq!(
            save_cron_state(&rt_fresh_err, Some(&stale), CronState::default(), |_, _| {})
                .unwrap_err(),
            "admin_state_confirmation_stale"
        );
        assert!(rt_fresh_err.events.borrow().iter().any(|e| {
            e["event"] == "cron.state_save_failed" && e["error"] == "admin_state_confirmation_stale"
        }));
    }

    #[test]
    fn cron_snapshots_and_tick_error_surface_cron_state_errors() {
        use std::cell::RefCell;

        struct ErrorCronRt {
            cron_get: Result<Option<Record>, String>,
            events: RefCell<Vec<Value>>,
        }
        impl crate::setup::SetupStores for ErrorCronRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for ErrorCronRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                1_766_533_320
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                match key {
                    "cron:state" => self.cron_get.clone(),
                    "admin:install" => Ok(Some(Record {
                        generation: "1".into(),
                        value: json!({"service_id": "svc", "fence": 0}),
                    })),
                    "svc:svc" => Ok(Some(Record {
                        generation: "1".into(),
                        value: serde_json::to_value(service()).unwrap(),
                    })),
                    _ => Ok(None),
                }
            }
            fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
                Ok(false)
            }
            fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                Err("unused".into())
            }
            fn admin_event(&self, event: Value) {
                self.events.borrow_mut().push(event);
            }
        }

        let empty_rt = ErrorCronRt {
            cron_get: Ok(None),
            events: RefCell::new(Vec::new()),
        };
        let empty_audit = cron_audit_snapshot(&empty_rt);
        assert_eq!(empty_audit.cron_state_error, None);
        assert!(empty_audit.runs.is_empty());
        let empty_badge = header_badge_snapshot(&empty_rt, Some(&service()));
        assert_eq!(empty_badge.cron_state_error, None);
        assert!(empty_rt.events.borrow().is_empty());

        let err_rt = ErrorCronRt {
            cron_get: Err("admin_state_confirmation_stale".into()),
            events: RefCell::new(Vec::new()),
        };
        let err_audit = cron_audit_snapshot(&err_rt);
        assert_eq!(
            err_audit.cron_state_error.as_deref(),
            Some("admin_state_confirmation_stale")
        );
        assert!(err_audit.runs.is_empty());
        let err_badge = header_badge_snapshot(&err_rt, Some(&service()));
        assert_eq!(
            err_badge.cron_state_error.as_deref(),
            Some("admin_state_confirmation_stale")
        );
        assert_eq!(last_ingest_at(&err_rt, Some("svc")), None);
        assert!(err_rt.events.borrow().iter().any(|e| {
            e["event"] == "cron.state_read_failed" && e["error"] == "admin_state_confirmation_stale"
        }));

        let tick_err = finish_tick_run(
            &err_rt,
            "clock",
            "clock",
            std::time::Instant::now(),
            1_766_533_320,
            "cron-err-1".into(),
            false,
            (5, 25),
            None,
        )
        .unwrap_err();
        assert_eq!(
            tick_err,
            TickError::Other("admin_state_confirmation_stale".into())
        );
        assert!(err_rt.events.borrow().iter().any(|e| {
            e["event"] == "cron.execution"
                && e["status"] == "error"
                && e["error"] == "admin_state_confirmation_stale"
        }));
    }

    #[test]
    fn dispatch_only_marks_carried_when_outbox_flush_succeeds() {
        use std::cell::{Cell, RefCell};

        struct OutboxRt {
            fail_outbox: bool,
            fail_cron_save: bool,
            kv: RefCell<BTreeMap<String, (String, Value)>>,
            next_gen: Cell<u64>,
        }
        impl crate::setup::SetupStores for OutboxRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for OutboxRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0x33; 32])
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).map(|(generation, value)| Record {
                    generation: generation.clone(),
                    value: value.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                if self.fail_outbox && key.starts_with("logq_") {
                    return Err("admin_state_write_failed".into());
                }
                if self.fail_cron_save && key == "cron:state" {
                    return Err("admin_state_confirmation_stale".into());
                }
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.as_str()) != generation {
                    return Ok(false);
                }
                self.next_gen.set(self.next_gen.get() + 1);
                kv.insert(key.into(), (self.next_gen.get().to_string(), value.clone()));
                Ok(true)
            }
            fn admin_cas_raw(
                &self,
                key: &str,
                generation: Option<&str>,
                body: &str,
            ) -> Result<bool, String> {
                if self.fail_outbox && key.starts_with("logq_") {
                    return Err("admin_state_write_failed".into());
                }
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.as_str()) != generation {
                    return Ok(false);
                }
                self.next_gen.set(self.next_gen.get() + 1);
                kv.insert(
                    key.into(),
                    (self.next_gen.get().to_string(), Value::String(body.into())),
                );
                Ok(true)
            }
            fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(&self, _: ApiRawRequest<'_>) -> Result<ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                Ok(FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let make_rt = |fail_outbox: bool, fail_cron_save: bool| {
            let mut cron = CronState {
                backfill_active: Some(false),
                ..Default::default()
            };
            cron.jobs.raw_delete.last_run = Some(1_700_000_000);
            cron.jobs.maint.last_run = Some(1_700_000_000);
            let mut kv = BTreeMap::new();
            kv.insert(
                "admin:install".into(),
                ("1".into(), json!({"service_id": "svc", "fence": 0})),
            );
            kv.insert(
                "svc:svc".into(),
                ("1".into(), serde_json::to_value(service()).unwrap()),
            );
            kv.insert(
                "cron:state".into(),
                ("1".into(), serde_json::to_value(cron).unwrap()),
            );
            OutboxRt {
                fail_outbox,
                fail_cron_save,
                kv: RefCell::new(kv),
                next_gen: Cell::new(1),
            }
        };

        // Outbox flush failed: CronRuns row was not persisted, so carried stays false.
        let failed_outbox = make_rt(true, true);
        let carried_outbox_err = std::cell::Cell::new(false);
        assert!(dispatch(
            &failed_outbox,
            "clock",
            "clock",
            "cron-o-1",
            false,
            (5, 25),
            &carried_outbox_err,
            None,
            std::time::Instant::now(),
        )
        .is_err());
        assert!(!carried_outbox_err.get());

        // Outbox flush succeeded before cron:state save failed: CronRuns row already carries idle,
        // so carried is true to avoid double-counting on schedule::release.
        let ok_outbox = make_rt(false, true);
        let carried_save_err = std::cell::Cell::new(false);
        assert!(dispatch(
            &ok_outbox,
            "clock",
            "clock",
            "cron-o-2",
            false,
            (5, 25),
            &carried_save_err,
            None,
            std::time::Instant::now(),
        )
        .is_err());
        assert!(carried_save_err.get());
    }
}
