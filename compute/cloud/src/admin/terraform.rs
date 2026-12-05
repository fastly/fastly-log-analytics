use super::*;
use std::collections::BTreeSet;

fn tf_escape(raw: &str) -> String {
    raw.replace("${", "$${").replace("%{", "%%{")
}

fn hcl_escape(raw: &str) -> String {
    let clean = raw.replace(['\0', '\r', '\n'], "");
    let escaped = clean.replace('\\', "\\\\").replace('"', "\\\"");
    tf_escape(&escaped)
}

fn dump_pretty(value: &Value) -> Result<String, Error> {
    serde_json::to_string_pretty(value)
        .map(|s| format!("{s}\n"))
        .map_err(|_| Error::new(500, "terraform_serialize_failed"))
}

fn parse_u64_opt(val: Option<&Value>) -> Option<u64> {
    match val {
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else if let Ok(v) = trimmed.parse::<u64>() {
                Some(v)
            } else {
                let mut parts = trimmed.split_whitespace();
                let qty = parts.next()?.parse::<u64>().ok()?;
                let unit = parts.next()?.to_ascii_lowercase();
                let mult = if unit.starts_with("hour") {
                    3600
                } else if unit.starts_with("minute") {
                    60
                } else {
                    1
                };
                Some(qty.saturating_mul(mult))
            }
        }
        _ => None,
    }
}

pub(super) fn preview_from_input(
    context: &Context<'_, impl Runtime>,
    input: &Value,
) -> Result<Value, Error> {
    let sid = input["logging_service_id"]
        .as_str()
        .or_else(|| input["service_id"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("YOUR_SERVICE_ID");
    if sid != "YOUR_SERVICE_ID" && !valid_service_id(sid) {
        return Err(Error::new(400, "invalid_service_id"));
    }

    let saved = if sid != "YOUR_SERVICE_ID" {
        context
            .get(&format!("svc:{sid}"))?
            .and_then(|rec| decode::<Service>(rec.value).ok())
    } else {
        None
    };

    let region = input["fos_region"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| saved.as_ref().map(|s| s.fos_region.as_str()))
        .unwrap_or("us-east-1");
    if !crate::catalog::is_valid_fos_region(region) {
        return Err(Error::new(400, "invalid_region"));
    }

    let bucket = input["fos_bucket_name"]
        .as_str()
        .or_else(|| input["fos_bucket"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| saved.as_ref().map(|s| s.fos_bucket.clone()))
        .unwrap_or(opaque_bucket_name(context.runtime)?);
    if !valid_bucket(&bucket) {
        return Err(Error::new(400, "invalid_bucket"));
    }

    let fos_prefix = input["fos_prefix"]
        .as_str()
        .or_else(|| saved.as_ref().map(|s| s.fos_prefix.as_str()))
        .unwrap_or("")
        .trim()
        .trim_matches('/');
    if !fos_prefix.is_empty() && !valid_prefix(fos_prefix) {
        return Err(Error::new(400, "invalid_prefix"));
    }

    let service_name = input["service_name"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| saved.as_ref().map(|s| s.name.as_str()))
        .unwrap_or("Logging Service");

    let endpoint_name = input["logging_endpoint_name"]
        .as_str()
        .or_else(|| input["endpoint_name"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| saved.as_ref().map(|s| s.logging_endpoint_name.as_str()))
        .unwrap_or("Fastly Object Storage Logs");

    let logging_enabled = input["logging_enabled"]
        .as_bool()
        .or_else(|| saved.as_ref().map(|s| s.logging_enabled))
        .unwrap_or(true);
    let log_period = parse_u64_opt(input.get("log_period"))
        .or_else(|| saved.as_ref().map(|s| u64::from(s.log_period)))
        .unwrap_or(60);
    let sample_rate = parse_u64_opt(input.get("sample_rate"))
        .or_else(|| saved.as_ref().map(|s| u64::from(s.sample_rate)))
        .unwrap_or(100);
    let edge_only = input["edge_only"]
        .as_bool()
        .or_else(|| saved.as_ref().map(|s| s.edge_only))
        .unwrap_or(true);
    let custom_condition = input["custom_condition"]
        .as_str()
        .or_else(|| saved.as_ref().map(|s| s.custom_condition.as_str()))
        .unwrap_or("")
        .trim()
        .to_owned();

    let log_fields = match input.get("log_fields") {
        Some(Value::Object(_)) => input["log_fields"].clone(),
        Some(Value::String(raw)) if !raw.trim().is_empty() => {
            serde_json::from_str::<Value>(raw).map_err(|_| Error::new(400, "invalid_log_fields"))?
        }
        _ => saved
            .as_ref()
            .map(|s| s.log_fields.clone())
            .unwrap_or_else(default_fields),
    };

    let cmcd_enabled = input["cmcd_enabled"]
        .as_bool()
        .or_else(|| input.get("cmcd").and_then(|c| c["enabled"].as_bool()))
        .or_else(|| saved.as_ref().map(|s| s.cmcd.enabled))
        .unwrap_or(false);
    let saved_cmcd_mode = saved
        .as_ref()
        .and_then(|s| serde_json::to_value(s.cmcd.mode).ok())
        .and_then(|v| v.as_str().map(str::to_owned));
    let cmcd_mode = input["cmcd_mode"]
        .as_str()
        .or_else(|| input.get("cmcd").and_then(|c| c["mode"].as_str()))
        .or(saved_cmcd_mode.as_deref())
        .unwrap_or("query_string");
    let cmcd_version = parse_u64_opt(input.get("cmcd_version"))
        .or_else(|| parse_u64_opt(input.get("cmcd").and_then(|c| c.get("version"))))
        .or_else(|| saved.as_ref().map(|s| u64::from(s.cmcd.version)))
        .unwrap_or(1);

    let mut rum = saved.as_ref().map(|s| s.rum.clone()).unwrap_or_default();
    if let Some(obj) = input.get("rum").and_then(Value::as_object) {
        if let Some(enabled) = obj.get("enabled").and_then(Value::as_bool) {
            rum.enabled = enabled;
        }
        if let Some(period) = parse_u64_opt(obj.get("log_period")) {
            rum.log_period = period as u32;
        }
        if let Some(cond) = obj.get("custom_condition").and_then(Value::as_str) {
            rum.custom_condition = cond.trim().to_owned();
        }
        if let Some(fv) = obj.get("faro_version").and_then(Value::as_str) {
            rum.faro_version = fv.to_owned();
        }
    }
    if let Some(enabled) = input["rum_enabled"].as_bool() {
        rum.enabled = enabled;
    }
    if let Some(period) = parse_u64_opt(input.get("rum_log_period")) {
        rum.log_period = period as u32;
    }
    if let Some(cond) = input["rum_custom_condition"].as_str() {
        rum.custom_condition = cond.trim().to_owned();
    }
    if let Some(fv) = input["faro_version"].as_str().filter(|s| !s.is_empty()) {
        rum.faro_version = fv.to_owned();
    }
    let shield = input["cdn_shield"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            saved
                .as_ref()
                .map(|s| s.cdn_shield.trim())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| crate::logging::rum::shield_for_region(region));

    let state = json!({
        "service_id": sid,
        "logging_enabled": logging_enabled,
        "logging_endpoint_name": endpoint_name,
        "log_period": log_period,
        "sample_rate": sample_rate,
        "edge_only": edge_only,
        "custom_condition": custom_condition,
        "fos_region": region,
        "fos_prefix": fos_prefix,
        "cdn_shield": shield,
        "log_fields": log_fields,
        "compression_codec": saved.as_ref().map(|s| s.compression_codec.as_str()).unwrap_or("zstd"),
        "wire_format": saved.as_ref().map(|s| s.wire_format.as_str()).unwrap_or("array"),
        "cmcd": {
            "enabled": cmcd_enabled,
            "mode": cmcd_mode,
            "version": cmcd_version,
        },
        "rum": serde_json::to_value(&rum).unwrap_or_else(|_| json!({})),
        "scoring": saved.as_ref().and_then(|s| s.scoring.as_ref()).map(|sc| json!({"enabled": sc.enabled})).unwrap_or(Value::Null),
    });
    render_service_only(
        sid,
        service_name,
        &bucket,
        region,
        fos_prefix,
        shield,
        rum.enabled,
        &state,
    )
}

pub(super) fn preview_for_service(service: &Service) -> Result<Value, Error> {
    let shield = effective_cdn_shield(service);
    let state = json!({
        "service_id": service.service_id,
        "logging_enabled": service.logging_enabled,
        "logging_endpoint_name": service.logging_endpoint_name,
        "log_period": service.log_period,
        "sample_rate": service.sample_rate,
        "edge_only": service.edge_only,
        "custom_condition": service.custom_condition,
        "fos_region": service.fos_region,
        "fos_prefix": service.fos_prefix,
        "cdn_shield": shield,
        "log_fields": service.log_fields,
        "compression_codec": service.compression_codec,
        "wire_format": service.wire_format,
        "cmcd": service.cmcd,
        "rum": service.rum,
        "scoring": service.scoring,
    });
    render_service_only(
        &service.service_id,
        &service.name,
        &service.fos_bucket,
        &service.fos_region,
        &service.fos_prefix,
        &shield,
        service.rum.enabled,
        &state,
    )
}

#[allow(clippy::too_many_arguments)]
fn render_service_only(
    service_id: &str,
    service_name: &str,
    bucket: &str,
    region: &str,
    fos_prefix: &str,
    shield: &str,
    rum_enabled: bool,
    state: &Value,
) -> Result<Value, Error> {
    let mut files = serde_json::Map::new();
    let versions_tf = dump_pretty(&json!({
        "terraform": {
            "required_providers": {
                "fastly": {
                    "source": "fastly/fastly",
                    "version": "~> 10.3",
                }
            },
            "required_version": ">= 1.6",
        }
    }))?;
    files.insert("versions.tf.json".into(), Value::String(versions_tf));

    let snippets_val =
        crate::logging::desired_snippets(state).map_err(|_| Error::new(400, "invalid_config"))?;
    let snippets = snippets_val
        .as_array()
        .ok_or_else(|| Error::new(400, "invalid_config"))?;
    let mut snippet_blocks = Vec::new();
    let mut seen_files = BTreeSet::new();
    for snippet in snippets {
        let name = snippet["name"].as_str().unwrap_or("");
        let subroutine = snippet["subroutine"].as_str().unwrap_or("vcl_recv");
        let type_ = subroutine.trim_start_matches("vcl_");
        let priority = snippet["priority"].as_i64().unwrap_or(10);
        let body = snippet["body"].as_str().unwrap_or("");
        let filename = format!("capture_snippets/{type_}.vcl");
        if seen_files.insert(filename.clone()) {
            files.insert(filename.clone(), Value::String(body.to_owned()));
        }
        snippet_blocks.push(json!({
            "name": tf_escape(name),
            "type": type_,
            "priority": priority,
            "content": format!("${{file(\"${{path.module}}/{filename}\")}}"),
        }));
    }

    let conditions_val = crate::logging::desired_conditions(state)
        .map_err(|_| Error::new(400, "invalid_logging_condition"))?;
    let condition_blocks: Vec<Value> = conditions_val
        .as_array()
        .into_iter()
        .flatten()
        .map(|cond| {
            json!({
                "name": tf_escape(cond["name"].as_str().unwrap_or("")),
                "type": cond["type"].as_str().unwrap_or("RESPONSE"),
                "priority": cond["priority"].as_i64().unwrap_or(10),
                "statement": tf_escape(cond["statement"].as_str().unwrap_or("")),
            })
        })
        .collect();

    let endpoints_val = crate::logging::desired_logging_endpoints(state)
        .map_err(|_| Error::new(400, "invalid_config"))?;
    let mut logging_fos_blocks = Vec::new();
    for ep in endpoints_val.as_array().into_iter().flatten() {
        let resp_cond = ep["response_condition"].as_str().unwrap_or("");
        let format_filename = if resp_cond == "rum_log_condition" {
            "rum_format.vcl"
        } else {
            "log_format.vcl"
        };
        files.insert(
            format_filename.into(),
            Value::String(ep["format"].as_str().unwrap_or("").to_owned()),
        );
        let raw_path = ep["path"].as_str().unwrap_or("");
        let full_path = if fos_prefix.is_empty() {
            raw_path.to_owned()
        } else {
            format!("{}/{}", fos_prefix.trim_end_matches('/'), raw_path)
        };
        logging_fos_blocks.push(json!({
            "name": tf_escape(ep["name"].as_str().unwrap_or("Fastly Log Analytics")),
            "bucket_name": tf_escape(bucket),
            "region": tf_escape(region),
            "path": tf_escape(&full_path),
            "period": ep["period"].as_u64().unwrap_or(60),
            "compression_codec": ep["compression_codec"].as_str().unwrap_or("zstd"),
            "message_type": "blank",
            "response_condition": tf_escape(resp_cond),
            "format_version": 2,
            "format": format!("${{file(\"${{path.module}}/{format_filename}\")}}"),
        }));
    }

    let mut logging_service = json!({
        "name": tf_escape(service_name),
        "domain": [{ "name": "example.com" }],
        "snippet": snippet_blocks,
    });
    if !logging_fos_blocks.is_empty() {
        logging_service["logging_fos"] = json!(logging_fos_blocks);
    }
    if !condition_blocks.is_empty() {
        logging_service["condition"] = json!(condition_blocks);
    }
    if rum_enabled {
        let fos_host = format!("{region}.object.fastlystorage.app");
        let mut backend = json!({
            "name": "fos_origin",
            "address": tf_escape(&fos_host),
            "override_host": tf_escape(&fos_host),
            "ssl_cert_hostname": tf_escape(&fos_host),
            "ssl_sni_hostname": tf_escape(&fos_host),
            "port": 443,
            "use_ssl": true,
            "ssl_check_cert": true,
            "prefer_ipv6": false,
            "request_condition": "fastly_log_analytics_false",
        });
        if !shield.is_empty() {
            backend["shield"] = json!(tf_escape(shield));
        }
        logging_service["backend"] = json!([backend]);
        logging_service["dictionary"] = json!([
            {
                "name": "fos_credentials",
                "write_only": true,
            }
        ]);
    }

    let logging_service_tf = dump_pretty(&json!({
        "resource": {
            "fastly_service_vcl": {
                "logging_service": logging_service,
            }
        }
    }))?;
    files.insert(
        "logging_service.tf.json".into(),
        Value::String(logging_service_tf),
    );

    let safe_sid = hcl_escape(service_id);
    let safe_bucket = hcl_escape(bucket);
    let safe_region = hcl_escape(region);
    let instructions = format!(
        "# Fastly Log Analytics — Terraform Configuration (Service Only)\n\n\
Fastly Log Analytics provisions and manages your opaque Fastly Object Storage bucket (`{safe_bucket}` in `{safe_region}`), scoped FOS access keys, and RUM assets. Because this Fastly VCL service (`{safe_sid}`) is managed by Terraform, Fastly Log Analytics will **not** modify your VCL service via API.\n\n\
Add the resources in `logging_service.tf.json` (`logging_fos`, `condition`, `snippet`, and `backend`/`dictionary` when present) to your existing `fastly_service_vcl` resource for `{safe_sid}` and apply with Terraform.\n\n\
## Files\n\
- `versions.tf.json`: Minimum Terraform and `fastly` provider (`>= 10.3`) constraints.\n\
- `logging_service.tf.json`: `logging_fos` endpoint(s) targeting provisioned bucket `{safe_bucket}`, sampling `condition` blocks, and `capture_snippets/*.vcl` snippet blocks.\n\
- `log_format.vcl` / `rum_format.vcl`: Log format strings referenced by `logging_service.tf.json`.\n\
- `capture_snippets/`: VCL snippets to attach to your `fastly_service_vcl` resource.\n\n\
## Instructions\n\
1. Copy the `logging_fos`, `condition`, `snippet` (plus `backend` and `dictionary` if RUM is enabled) blocks from `logging_service.tf.json` into your existing `fastly_service_vcl` resource for service ID `{safe_sid}`.\n\
2. Keep the referenced `.vcl` files alongside your Terraform module (or inline their contents).\n\
3. Run `terraform plan` and `terraform apply` (requires a Fastly API token with Engineer or Superuser scope to apply `logging_fos`).\n"
    );
    files.insert("instructions".into(), Value::String(instructions));
    Ok(Value::Object(files))
}
