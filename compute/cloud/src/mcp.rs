use crate::auth::Role;
use crate::http::{Request, Response};
use crate::shell::Runtime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::net::{Ipv4Addr, Ipv6Addr};

const MAX_PAGE_BYTES: usize = 81_920;

#[derive(Debug, Serialize, Deserialize)]
pub struct McpJsonRpcRequest {
    pub jsonrpc: String,
    pub method: String,
    pub params: Option<serde_json::Value>,
    pub id: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct McpJsonRpcResponse {
    pub jsonrpc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<serde_json::Value>,
}

fn is_pct_colon(bytes: &[u8], i: usize) -> bool {
    i + 2 < bytes.len()
        && bytes[i] == b'%'
        && bytes[i + 1] == b'3'
        && bytes[i + 2].eq_ignore_ascii_case(&b'a')
}

fn is_preceded_by_word_char(bytes: &[u8], start: usize) -> bool {
    if start == 0 {
        return false;
    }
    if start >= 3 && is_pct_colon(bytes, start - 3) {
        return false;
    }
    bytes[start - 1].is_ascii_alphanumeric()
}

fn match_ipv6_at(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if is_preceded_by_word_char(bytes, start) {
        return None;
    }
    let starts_hex = bytes.get(start).is_some_and(u8::is_ascii_hexdigit);
    let first_colon_len = if bytes.get(start) == Some(&b':') {
        1
    } else if is_pct_colon(bytes, start) {
        3
    } else {
        0
    };
    let starts_double_colon = first_colon_len > 0
        && (bytes.get(start + first_colon_len) == Some(&b':')
            || is_pct_colon(bytes, start + first_colon_len));
    if !starts_hex && !starts_double_colon {
        return None;
    }

    let mut norm = String::new();
    let mut map: Vec<(usize, usize)> = Vec::new();
    let mut pos = start;
    while pos < bytes.len() {
        if bytes[pos].is_ascii_hexdigit() || bytes[pos] == b'.' || bytes[pos] == b':' {
            norm.push(bytes[pos] as char);
            pos += 1;
            map.push((pos, norm.len()));
        } else if is_pct_colon(bytes, pos) {
            norm.push(':');
            pos += 3;
            map.push((pos, norm.len()));
        } else {
            break;
        }
    }

    if !norm.contains(':') {
        return None;
    }

    let check_candidate = |cand_end: usize, cand_norm: &str| -> Option<usize> {
        if bytes.get(cand_end).is_some_and(u8::is_ascii_alphanumeric) {
            return None;
        }
        if cand_norm.contains(':') && cand_norm.parse::<Ipv6Addr>().is_ok() {
            Some(cand_end)
        } else {
            None
        }
    };

    if let Some(end) = check_candidate(pos, &norm) {
        return Some(end);
    }

    if norm.ends_with('.') && map.len() >= 2 {
        let (prev_end, prev_norm_len) = map[map.len() - 2];
        if let Some(end) = check_candidate(prev_end, &norm[..prev_norm_len]) {
            return Some(end);
        }
    }

    if norm.ends_with(':') && !norm.ends_with("::") && map.len() >= 2 {
        let (prev_end, prev_norm_len) = map[map.len() - 2];
        if let Some(end) = check_candidate(prev_end, &norm[..prev_norm_len]) {
            return Some(end);
        }
    }

    if let Some(colon_norm_idx) = norm.rfind(':') {
        let tail = &norm[colon_norm_idx + 1..];
        if !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit()) {
            if let Some(&(cand_end, cand_norm_len)) =
                map.iter().find(|&&(_, nlen)| nlen == colon_norm_idx)
            {
                if let Some(end) = check_candidate(cand_end, &norm[..cand_norm_len]) {
                    return Some(end);
                }
            }
        }
    }

    None
}

fn scan_ipv4_at(text: &str, start: usize) -> Result<usize, usize> {
    let bytes = text.as_bytes();
    let mut end = start;
    while end < bytes.len() && (bytes[end].is_ascii_digit() || bytes[end] == b'.') {
        end += 1;
    }
    if is_preceded_by_word_char(bytes, start) {
        return Err(end);
    }
    let mut cand_end = end;
    while cand_end > start && bytes[cand_end - 1] == b'.' {
        cand_end -= 1;
    }
    if cand_end > start
        && !bytes.get(cand_end).is_some_and(u8::is_ascii_alphanumeric)
        && text[start..cand_end].parse::<Ipv4Addr>().is_ok()
    {
        Ok(cand_end)
    } else {
        Err(end)
    }
}

pub fn scrub_ip_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = match_ipv6_at(text, i) {
            out.push_str("[REDACTED_IP]");
            i = end;
            continue;
        }
        if bytes[i].is_ascii_digit() {
            match scan_ipv4_at(text, i) {
                Ok(end) => {
                    out.push_str("[REDACTED_IP]");
                    i = end;
                }
                Err(skip_end) => {
                    out.push_str(&text[i..skip_end]);
                    i = skip_end;
                }
            }
            continue;
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_pii_json_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    crate::views::is_pii_key_name(&lower) || matches!(lower.as_str(), "origin_ip" | "xff")
}

pub fn scrub_json_value(val: &mut Value) {
    match val {
        Value::String(s) => {
            *s = scrub_ip_text(s);
        }
        Value::Array(arr) => {
            for item in arr {
                scrub_json_value(item);
            }
        }
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_pii_json_key(k) {
                    *v = Value::String("[REDACTED_PII]".to_string());
                } else {
                    scrub_json_value(v);
                }
            }
        }
        _ => {}
    }
}

const SECRET_MARKERS: &[&str] = &[
    "fastly-key",
    "bearer ",
    "basic ",
    "authorization:",
    "x-admin-gateway-token",
    "x-fla-front-key",
    "sk_live_",
    "sk_test_",
    "fos_secret",
    "secret_access_key",
    "x-amz-signature",
    "x-amz-credential",
];

fn normalize_for_secret_scan(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut prev_space = false;
    for ch in text.chars() {
        if ch.is_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            for lc in ch.to_lowercase() {
                out.push(lc);
            }
            prev_space = false;
        }
    }
    out
}

fn contains_secret_marker(text: &str) -> bool {
    let normalized = normalize_for_secret_scan(text);
    SECRET_MARKERS
        .iter()
        .any(|needle| normalized.contains(needle))
}

fn value_contains_secret_marker(val: &Value) -> bool {
    match val {
        Value::String(s) => contains_secret_marker(s),
        Value::Array(arr) => arr.iter().any(value_contains_secret_marker),
        Value::Object(map) => map.iter().any(|(k, v)| {
            compute_common::secrets::is_secret_key(k)
                || contains_secret_marker(k)
                || value_contains_secret_marker(v)
        }),
        _ => false,
    }
}

fn sanitized_service_summary(service: &crate::admin::Service) -> Value {
    json!({
        "service_id": service.service_id,
        "name": service.name,
        "status": service.status,
        "logging_enabled": service.logging_enabled,
        "log_period": service.log_period,
        "sample_rate": service.sample_rate,
        "edge_only": service.edge_only,
        "fos_bucket": service.fos_bucket,
        "fos_prefix": service.fos_prefix,
        "fos_region": service.fos_region,
        "capture": service.capture,
        "log_retention_days": service.log_retention_days,
        "rum_retention_days": service.rum_retention_days,
        "rum_enabled": service.rum.enabled,
        "rum_log_period": service.rum.log_period,
        "cmcd_enabled": service.cmcd.enabled,
        "scoring_enabled": service.scoring.as_ref().is_some_and(|s| s.enabled),
        "active_log_field_ids": service.active_log_field_ids(),
        "last_activated_version": service.last_activated_version,
        "last_reconcile": service.last_reconcile,
        "compaction": service.compaction,
        "compression_codec": service.compression_codec,
        "wire_format": service.wire_format,
    })
}

fn build_tool_result(
    mut items_text: String,
    coverage: &str,
    limitation: &str,
    next_cursor: Option<String>,
    role: Role,
) -> Value {
    if role == Role::AnalystNoPii {
        items_text = scrub_ip_text(&items_text);
    }
    if contains_secret_marker(&items_text) {
        return json!({
            "content": [{"type": "text", "text": "[REDACTED_SECRET]"}],
            "metadata": {"coverage": "partial", "limitation": "redacted"}
        });
    }
    let mut res = json!({
        "content": [{"type": "text", "text": items_text}],
        "metadata": {
            "coverage": coverage,
            "limitation": limitation
        }
    });
    if let Some(nc) = next_cursor {
        res.as_object_mut()
            .unwrap()
            .insert("next_cursor".to_string(), json!(nc));
    }
    res
}

fn is_word_char(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

pub fn redact_error_text(text: &str) -> String {
    if contains_secret_marker(text) {
        return "[REDACTED_SECRET]".to_string();
    }
    let bytes = text.as_bytes();
    let needle = b"secret";
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        if i + needle.len() <= bytes.len()
            && bytes[i..i + needle.len()].eq_ignore_ascii_case(needle)
        {
            let left_ok = text[..i]
                .chars()
                .next_back()
                .is_none_or(|c| !is_word_char(c));
            let right_ok = text[i + needle.len()..]
                .chars()
                .next()
                .is_none_or(|c| !is_word_char(c));
            if left_ok && right_ok {
                out.push_str("[REDACTED_SECRET]");
                i += needle.len();
                continue;
            }
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn parse_cursor_offset(cursor: &str) -> Result<usize, ()> {
    if cursor.is_empty() {
        return Ok(0);
    }
    let decoded = base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, cursor)
        .map_err(|_| ())?;
    let val = serde_json::from_slice::<Value>(&decoded).map_err(|_| ())?;
    let raw_offset = val.get("offset").and_then(|v| v.as_u64()).ok_or(())?;
    usize::try_from(raw_offset).map_err(|_| ())
}

fn make_error(code: i64, message: &str) -> Value {
    json!({ "code": code, "message": redact_error_text(message) })
}

fn watermark_summary(runtime: &impl Runtime) -> Value {
    let Some(record) = runtime
        .admin_get(crate::ingest::WATERMARK_KEY)
        .ok()
        .flatten()
    else {
        return Value::Null;
    };
    match crate::ingest::catalog::head(&record.value) {
        Ok(head) => {
            let total_rows: u64 = head.statistics.values().map(|s| s.rows).sum();
            let earliest = head.statistics.values().filter_map(|s| s.earliest).min();
            let latest = head.statistics.values().filter_map(|s| s.latest).max();
            json!({
                "version": head.version,
                "generation": head.generation,
                "days": head.days.len(),
                "hour_bundles": head.hour_bundles.len(),
                "open_bundles": head.open_bundles.len(),
                "day_bundles": head.day_bundles.len(),
                "compaction_due": head.compaction_due,
                "total_rows": total_rows,
                "earliest": earliest,
                "latest": latest,
            })
        }
        Err(err) => json!({
            "error": redact_error_text(&err),
        }),
    }
}

fn summarize_runs(runs: &[crate::admin::CronRun]) -> Value {
    let mut done_runs = 0u64;
    let mut error_runs = 0u64;
    let mut idle_runs = 0u64;
    let mut listed_raw_files = 0u64;
    let mut converted_raw_files = 0u64;
    let mut deleted_raw_files = 0u64;
    let mut rows_written = 0u64;
    let mut bytes_written = 0u64;
    for run in runs {
        match run.outcome.as_str() {
            "done" => done_runs += 1,
            "error" => error_runs += 1,
            "idle" => idle_runs += 1,
            _ => {}
        }
        listed_raw_files = listed_raw_files.saturating_add(run.listed_raw_files);
        converted_raw_files = converted_raw_files.saturating_add(run.converted_raw_files);
        deleted_raw_files = deleted_raw_files.saturating_add(run.deleted_raw_files);
        rows_written = rows_written.saturating_add(run.rows_written);
        bytes_written = bytes_written.saturating_add(run.bytes_written);
    }
    json!({
        "total_runs": runs.len(),
        "done_runs": done_runs,
        "error_runs": error_runs,
        "idle_runs": idle_runs,
        "listed_raw_files": listed_raw_files,
        "converted_raw_files": converted_raw_files,
        "deleted_raw_files": deleted_raw_files,
        "rows_written": rows_written,
        "bytes_written": bytes_written,
    })
}

pub fn handle(
    runtime: &impl Runtime,
    role: Role,
    service_id: Option<&str>,
    request: &Request,
) -> Response {
    if request.method != "POST" {
        return Response::json(405, &json!({ "detail": "method_not_allowed" }));
    }
    let req: McpJsonRpcRequest = match request.json() {
        Ok(parsed) => parsed,
        Err(_) => {
            return Response::json(
                400,
                &serde_json::to_value(McpJsonRpcResponse {
                    jsonrpc: "2.0".to_string(),
                    result: None,
                    error: Some(make_error(-32700, "Invalid JSON-RPC request")),
                    id: None,
                })
                .unwrap(),
            );
        }
    };
    let resp = handle_request(runtime, role, service_id, req);
    Response::json(200, &serde_json::to_value(&resp).unwrap())
}

pub fn handle_request(
    runtime: &impl Runtime,
    role: Role,
    active_service_id: Option<&str>,
    req: McpJsonRpcRequest,
) -> McpJsonRpcResponse {
    if req.method == "initialize" {
        return McpJsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: Some(json!({
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "fla-cloud-mcp", "version": "1.0" }
            })),
            error: None,
            id: req.id,
        };
    }
    if req.method == "ping" {
        return McpJsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: Some(json!({})),
            error: None,
            id: req.id,
        };
    }
    if req.method == "tools/list" {
        return McpJsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: Some(json!({
                "tools": [
                    {
                        "name": "fla_health_summary",
                        "description": "Cloud service configuration and system checks summary",
                        "inputSchema": { "type": "object", "properties": { "service_id": {"type":"string"}, "detail": {"type":"string"}, "cursor": {"type":"string"} } },
                        "readOnlyHint": true,
                        "destructiveHint": false
                    },
                    {
                        "name": "fla_insights_list",
                        "description": "Live detector availability, ingest watermark rollup stats, and saved views",
                        "inputSchema": { "type": "object", "properties": { "service_id": {"type":"string"}, "detail": {"type":"string"}, "cursor": {"type":"string"} } },
                        "readOnlyHint": true,
                        "destructiveHint": false
                    },
                    {
                        "name": "fla_log_accounting",
                        "description": "Cloud cron and ingested files accounting summary",
                        "inputSchema": { "type": "object", "properties": { "service_id": {"type":"string"}, "detail": {"type":"string"}, "cursor": {"type":"string"} } },
                        "readOnlyHint": true,
                        "destructiveHint": false
                    },
                    {
                        "name": "fla_storage_billing",
                        "description": "Cloud FOS storage billing and retention summary",
                        "inputSchema": { "type": "object", "properties": { "service_id": {"type":"string"}, "detail": {"type":"string"}, "cursor": {"type":"string"} } },
                        "readOnlyHint": true,
                        "destructiveHint": false
                    }
                ]
            })),
            error: None,
            id: req.id,
        };
    }

    if req.method != "tools/call" {
        return McpJsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: None,
            error: Some(make_error(-32601, "Method not found")),
            id: req.id,
        };
    }

    let params_obj = req.params.as_ref();
    let args_obj = params_obj
        .and_then(|p| p.get("arguments"))
        .filter(|v| v.is_object());
    let name = params_obj
        .and_then(|p| p.get("name").and_then(|n| n.as_str()))
        .unwrap_or_default();
    let valid_tools = [
        "fla_health_summary",
        "fla_insights_list",
        "fla_log_accounting",
        "fla_storage_billing",
    ];
    if !valid_tools.contains(&name) {
        return McpJsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: None,
            error: Some(make_error(-32601, "Method not found")),
            id: req.id,
        };
    }

    if matches!(
        name,
        "fla_health_summary" | "fla_log_accounting" | "fla_storage_billing"
    ) && role != Role::Admin
    {
        return McpJsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: None,
            error: Some(make_error(-32603, "Admin access required")),
            id: req.id,
        };
    }

    let arg_str = |key: &str| -> Option<&str> {
        params_obj
            .and_then(|p| p.get(key).and_then(|v| v.as_str()))
            .or_else(|| args_obj.and_then(|a| a.get(key).and_then(|v| v.as_str())))
    };
    let requested_sid = arg_str("service_id");
    if let Some(req_sid) = requested_sid.filter(|s| !s.is_empty()) {
        if !crate::admin::valid_service_id(req_sid)
            || active_service_id.is_some_and(|active_sid| req_sid != active_sid)
        {
            return McpJsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                result: None,
                error: Some(make_error(-32603, "Service not authorized")),
                id: req.id,
            };
        }
    }

    let mut items = vec![];
    let coverage = "complete";
    let limitation = "none";

    match name {
        "fla_health_summary" => {
            let active = crate::admin::active_service(runtime).ok().flatten();
            let checks = runtime.checks(false).unwrap_or_else(|_| json!({}));
            items.push(json!({
                "service": active.as_ref().map(sanitized_service_summary),
                "checks": checks,
            }));
        }
        "fla_log_accounting" => {
            let active = crate::admin::active_service(runtime).ok().flatten();
            let snapshot = crate::admin::cron_audit_snapshot(runtime);
            let runs_summary = summarize_runs(&snapshot.runs);
            let recent_runs: Vec<Value> = snapshot
                .runs
                .iter()
                .take(20)
                .map(|run| {
                    let mut r = run.clone();
                    r.error = r.error.as_deref().map(redact_error_text);
                    serde_json::to_value(r).unwrap_or(Value::Null)
                })
                .collect();
            let service_history = crate::admin::service_history(snapshot.service_audit);
            let ingest_watermark = watermark_summary(runtime);
            let rum_extents = if active.is_some() {
                crate::ingest::rum_extents(runtime).ok().flatten()
            } else {
                None
            };
            items.push(json!({
                "service": active.as_ref().map(sanitized_service_summary),
                "clock": snapshot.clock,
                "last_tick": snapshot.last_tick,
                "last_ingest_at": snapshot.last_ingest_at,
                "last_rum_sync_at": snapshot.last_rum_sync_at,
                "cron_state_error": snapshot.cron_state_error.as_deref().map(redact_error_text),
                "schedules": snapshot.schedules,
                "runs_summary": runs_summary,
                "recent_runs": recent_runs,
                "service_history": service_history,
                "ingest_watermark": ingest_watermark,
                "rum_extents": rum_extents,
            }));
        }
        "fla_storage_billing" => {
            let active = crate::admin::active_service(runtime).ok().flatten();
            let snapshot = crate::admin::cron_audit_snapshot(runtime);
            let to = runtime.now().max(1);
            let from = to.saturating_sub(86_400);
            let mut billing = crate::telemetry::usage::compute_billing(runtime, from, to);
            if let Some(reason) = billing
                .get("reason")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
            {
                billing["reason"] = json!(redact_error_text(&reason));
            }
            let retention = active.as_ref().map(|svc| {
                json!({
                    "delete_after": svc.delete_after,
                    "log_retention_days": svc.log_retention_days,
                    "rum_retention_days": svc.rum_retention_days,
                    "last_sweep": runtime
                        .admin_get(crate::ingest::retention::STATE_KEY)
                        .ok()
                        .flatten()
                        .and_then(|r| crate::ingest::retention::last_sweep_of(&r.value)),
                    "storage_reconcile": runtime
                        .admin_get("storage:reconcile")
                        .ok()
                        .flatten()
                        .map(|r| r.value),
                })
            });
            items.push(json!({
                "service": active.as_ref().map(sanitized_service_summary),
                "retention": retention,
                "ingest_watermark": watermark_summary(runtime),
                "recent_runs_summary": summarize_runs(&snapshot.runs),
                "compute_billing": billing,
            }));
        }
        "fla_insights_list" => {
            let Some(active_sid) = active_service_id.filter(|s| crate::admin::valid_service_id(s))
            else {
                return McpJsonRpcResponse {
                    jsonrpc: "2.0".to_string(),
                    result: None,
                    error: Some(make_error(-32603, "No active service")),
                    id: req.id,
                };
            };
            let Some(active) = crate::admin::active_service(runtime)
                .ok()
                .flatten()
                .filter(|s| s.service_id == active_sid)
            else {
                return McpJsonRpcResponse {
                    jsonrpc: "2.0".to_string(),
                    result: None,
                    error: Some(make_error(-32603, "No active service")),
                    id: req.id,
                };
            };
            let active_fields: std::collections::BTreeSet<String> =
                active.active_log_field_ids().into_iter().collect();
            let detectors: Vec<Value> = crate::catalog::get_insights_for_api()
                .as_array()
                .into_iter()
                .flatten()
                .map(|insight| {
                    let missing_fields: Vec<String> = insight["required_fields"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|f| f.as_str())
                        .filter(|f| !active_fields.contains(*f))
                        .map(str::to_owned)
                        .collect();
                    json!({
                        "id": insight["id"],
                        "category": insight["category"],
                        "title": insight["title"],
                        "description": insight["description"],
                        "available": missing_fields.is_empty(),
                        "missing_fields": missing_fields,
                        "required_groups": insight["required_groups"],
                    })
                })
                .collect();
            let views = match crate::views::list_for_role(
                runtime,
                active_sid,
                role,
                crate::views::MAX_VIEWS,
            ) {
                Ok(views) => views,
                Err(_) => {
                    return McpJsonRpcResponse {
                        jsonrpc: "2.0".to_string(),
                        result: None,
                        error: Some(make_error(-32603, "Failed to load saved views")),
                        id: req.id,
                    };
                }
            };
            items.push(json!({
                "kind": "insights_summary",
                "service_id": active_sid,
                "ingest_watermark": watermark_summary(runtime),
                "detectors": detectors,
                "saved_views_count": views.len(),
            }));
            for view in views {
                if let Ok(val) = serde_json::to_value(view) {
                    items.push(val);
                }
            }
        }
        _ => {}
    }

    let cursor_str = arg_str("cursor").unwrap_or("");
    let Ok(offset) = parse_cursor_offset(cursor_str) else {
        return McpJsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: None,
            error: Some(make_error(-32602, "Invalid cursor")),
            id: req.id,
        };
    };

    let budget = MAX_PAGE_BYTES.saturating_sub(512);
    let mut encoded_items = vec![];
    let mut current_bytes = 2usize;
    let mut next_cursor = None;

    for (i, item) in items.iter().skip(offset).enumerate() {
        let mut item_val = item.clone();
        if role == Role::AnalystNoPii {
            scrub_json_value(&mut item_val);
        }
        let bytes = item_val.to_string().len() + 1;
        if current_bytes + bytes > budget && !encoded_items.is_empty() {
            let cursor_json = json!({"offset": offset + i}).to_string();
            next_cursor = Some(base64::Engine::encode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD,
                cursor_json,
            ));
            break;
        }
        encoded_items.push(item_val);
        current_bytes += bytes;
    }

    let has_secret = encoded_items.iter().any(|item| {
        value_contains_secret_marker(item) || contains_secret_marker(&item.to_string())
    });
    let result = if has_secret {
        json!({
            "content": [{"type": "text", "text": "[REDACTED_SECRET]"}],
            "metadata": {"coverage": "partial", "limitation": "redacted"}
        })
    } else {
        let items_text = serde_json::to_string(&encoded_items).unwrap_or_default();
        build_tool_result(items_text, coverage, limitation, next_cursor, role)
    };

    McpJsonRpcResponse {
        jsonrpc: "2.0".to_string(),
        result: Some(result),
        error: None,
        id: req.id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::{Record, Service};
    use crate::setup::SetupStores;
    use std::collections::BTreeMap;

    struct MockRuntime {
        records: BTreeMap<String, Record>,
        checks: Value,
    }

    impl MockRuntime {
        fn with_active_service(checks: Value) -> Self {
            let service: Service = serde_json::from_value(json!({
                "service_id": "svc1",
                "name": "test-svc",
                "status": "active",
                "created_at": 1,
                "updated_at": 2,
                "config_version": 1,
                "logging_enabled": true,
                "logging_endpoint_name": "logs",
                "log_period": 60,
                "sample_rate": 100,
                "edge_only": false,
                "custom_condition": "",
                "fos_bucket": "bucket-1",
                "fos_prefix": "prefix/",
                "fos_region": "us-east-1",
                "fos_endpoint": "us-east-1.object.fastlystorage.app",
                "log_fields": {},
                "field_limits": {},
                "fastly_token_ref": "fastly_token.svc1",
                "fos_access_key_ref": "fos_ak.svc1",
                "fos_secret_key_ref": "fos_sk.svc1",
                "owner": "owner-1",
                "bucket_adopted": true,
                "bucket_checked": true,
                "last_activated_version": 3,
                "last_reconcile": null,
                "pending_job_id": null
            }))
            .unwrap();
            let mut records = BTreeMap::new();
            records.insert(
                "admin:install".into(),
                Record {
                    generation: "1".into(),
                    value: json!({ "service_id": "svc1", "job_id": null, "fence": 1 }),
                },
            );
            records.insert(
                "svc:svc1".into(),
                Record {
                    generation: "1".into(),
                    value: serde_json::to_value(&service).unwrap(),
                },
            );
            Self { records, checks }
        }
    }

    impl SetupStores for MockRuntime {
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

    impl Runtime for MockRuntime {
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
            100
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(self.checks.clone())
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
            Ok(self.records.get(key).cloned())
        }
    }

    fn call_tool_with(
        runtime: &impl Runtime,
        role: Role,
        active_sid: Option<&str>,
        params: Value,
    ) -> McpJsonRpcResponse {
        let req = McpJsonRpcRequest {
            jsonrpc: "2.0".into(),
            method: "tools/call".into(),
            params: Some(params),
            id: Some(json!(1)),
        };
        handle_request(runtime, role, active_sid, req)
    }

    fn call_tool(runtime: &impl Runtime, tool_name: &str) -> Value {
        call_tool_with(
            runtime,
            Role::Admin,
            Some("svc1"),
            json!({ "name": tool_name }),
        )
        .result
        .expect("tool result")
    }

    #[test]
    fn test_ip_and_secret_redaction() {
        assert_eq!(
            scrub_ip_text("IP 1.2.3.4 and 10.20.30.40"),
            "IP [REDACTED_IP] and [REDACTED_IP]"
        );
        assert_eq!(
            scrub_ip_text("IPv6 2001:db8::1 end"),
            "IPv6 [REDACTED_IP] end"
        );
        assert_eq!(scrub_ip_text("1.2.3.4:8080"), "[REDACTED_IP]:8080");
        assert_eq!(scrub_ip_text(":1.2.3.4"), ":[REDACTED_IP]");
        assert_eq!(scrub_ip_text("1.2.3.4."), "[REDACTED_IP].");
        assert_eq!(scrub_ip_text("host:1.2.3.4"), "host:[REDACTED_IP]");
        assert_eq!(scrub_ip_text("2001%3Adb8%3A%3A1"), "[REDACTED_IP]");
        assert_eq!(scrub_ip_text("2001%3adb8%3a%3a1"), "[REDACTED_IP]");
        assert_eq!(
            scrub_ip_text("https://[2001%3Adb8%3A%3A1]:8443/?ip=1.2.3.4:80"),
            "https://[[REDACTED_IP]]:8443/?ip=[REDACTED_IP]:80"
        );
        assert_eq!(
            scrub_ip_text("v1.2.3.4 and 1.2.3.4.5"),
            "v1.2.3.4 and 1.2.3.4.5"
        );
        assert_eq!(
            redact_error_text("my secret data"),
            "my [REDACTED_SECRET] data"
        );
        assert_eq!(redact_error_text("secretary"), "secretary");
        assert_eq!(redact_error_text("SECRET!"), "[REDACTED_SECRET]!");
        assert_eq!(
            redact_error_text("header Bearer\nMY_TOKEN"),
            "[REDACTED_SECRET]"
        );
    }

    #[test]
    fn test_scrub_json_value_recursive_pii_and_ips() {
        let mut val = json!({
            "ip": "1.2.3.4",
            "Client_IP": "10.0.0.1",
            "c_ip": 12345,
            "oip": "2001:db8::1",
            "origin_ip": ["1.1.1.1"],
            "XFF": "1.2.3.4, 5.6.7.8",
            "edge_sid": "edge-tok",
            "cookie_session": "sess-1",
            "client_id": "cid-1",
            "cid": "cid-2",
            "session_id": "sid-1",
            "sid": "sid-2",
            "nested": {
                "url": "http://1.2.3.4:8080/test?a=2001%3Adb8%3A%3A1",
                "client_ip": "secret-ip"
            },
            "arr": [
                "from :1.2.3.4.",
                { "session_id": "abc" }
            ]
        });
        scrub_json_value(&mut val);
        for key in [
            "ip",
            "Client_IP",
            "c_ip",
            "oip",
            "origin_ip",
            "XFF",
            "edge_sid",
            "cookie_session",
            "client_id",
            "cid",
            "session_id",
            "sid",
        ] {
            assert_eq!(val[key], "[REDACTED_PII]", "key {key} not redacted");
        }
        assert_eq!(
            val["nested"]["url"],
            "http://[REDACTED_IP]:8080/test?a=[REDACTED_IP]"
        );
        assert_eq!(val["nested"]["client_ip"], "[REDACTED_PII]");
        assert_eq!(val["arr"][0], "from :[REDACTED_IP].");
        assert_eq!(val["arr"][1]["session_id"], "[REDACTED_PII]");
    }

    #[test]
    fn test_admin_infra_tools_require_admin_role() {
        let runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        for tool in [
            "fla_health_summary",
            "fla_log_accounting",
            "fla_storage_billing",
        ] {
            for role in [Role::Analyst, Role::AnalystNoPii] {
                let resp = call_tool_with(&runtime, role, Some("svc1"), json!({ "name": tool }));
                assert!(resp.result.is_none(), "{tool} allowed {role:?}");
                let err = resp.error.expect("error");
                assert_eq!(err["code"], -32603);
                assert_eq!(err["message"], "Admin access required");
            }
        }
    }

    #[test]
    fn test_insights_list_tenancy_and_pii_filtering() {
        let mut runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        runtime.records.insert(
            "views:svc1".into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "views": [
                        {
                            "id": "v-clean",
                            "service_id": "svc1",
                            "name": "Errors from 1.2.3.4:8080",
                            "filters_json": r#"{"status":"500"}"#
                        },
                        {
                            "id": "v-pii-filter",
                            "service_id": "svc1",
                            "name": "By Client IP",
                            "filters_json": r#"{"client_ip":"1.2.3.4"}"#
                        },
                        {
                            "id": "v-pii-page",
                            "service_id": "svc1",
                            "name": "Page PII",
                            "filters_json": "{}",
                            "page": "/logs?client_ip=1.2.3.4"
                        }
                    ],
                    "updated_at": 100
                }),
            },
        );
        runtime.records.insert(
            "views:other".into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "views": [
                        {
                            "id": "v-other",
                            "service_id": "other",
                            "name": "Other Tenant",
                            "filters_json": "{}"
                        }
                    ]
                }),
            },
        );

        let no_active = call_tool_with(
            &runtime,
            Role::Admin,
            None,
            json!({ "name": "fla_insights_list", "arguments": { "service_id": "other" } }),
        );
        assert_eq!(no_active.error.as_ref().unwrap()["code"], -32603);
        assert_eq!(
            no_active.error.as_ref().unwrap()["message"],
            "No active service"
        );

        let cross_tenant = call_tool_with(
            &runtime,
            Role::Admin,
            Some("svc1"),
            json!({ "name": "fla_insights_list", "arguments": { "service_id": "other" } }),
        );
        assert_eq!(cross_tenant.error.as_ref().unwrap()["code"], -32603);
        assert_eq!(
            cross_tenant.error.as_ref().unwrap()["message"],
            "Service not authorized"
        );

        let invalid_sid = call_tool_with(
            &runtime,
            Role::Admin,
            Some("svc1"),
            json!({ "name": "fla_insights_list", "arguments": { "service_id": "../other" } }),
        );
        assert_eq!(invalid_sid.error.as_ref().unwrap()["code"], -32603);
        assert_eq!(
            invalid_sid.error.as_ref().unwrap()["message"],
            "Service not authorized"
        );

        let admin_res = call_tool_with(
            &runtime,
            Role::Admin,
            Some("svc1"),
            json!({ "name": "fla_insights_list" }),
        )
        .result
        .unwrap();
        let admin_items: Vec<Value> =
            serde_json::from_str(admin_res["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(admin_items.len(), 4);
        assert_eq!(admin_items[0]["kind"], "insights_summary");
        let detectors = admin_items[0]["detectors"].as_array().unwrap();
        assert!(!detectors.is_empty());
        assert!(detectors.iter().all(|d| d["available"].is_boolean()
            && d["missing_fields"].is_array()
            && d["required_groups"].is_array()));

        let no_pii_res = call_tool_with(
            &runtime,
            Role::AnalystNoPii,
            Some("svc1"),
            json!({ "name": "fla_insights_list" }),
        )
        .result
        .unwrap();
        let no_pii_items: Vec<Value> =
            serde_json::from_str(no_pii_res["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(no_pii_items.len(), 2);
        assert_eq!(no_pii_items[1]["id"], "v-clean");
        assert_eq!(no_pii_items[1]["name"], "Errors from [REDACTED_IP]:8080");
    }

    #[test]
    fn test_service_summary_tools_do_not_false_positive_redact() {
        let runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        for tool in [
            "fla_health_summary",
            "fla_log_accounting",
            "fla_storage_billing",
        ] {
            let result = call_tool(&runtime, tool);
            let text = result["content"][0]["text"].as_str().unwrap();
            assert_ne!(text, "[REDACTED_SECRET]", "{tool} falsely redacted");
            assert_ne!(
                result["metadata"]["limitation"], "redacted",
                "{tool} limitation was redacted"
            );
            let parsed: Value = serde_json::from_str(text).expect("valid JSON content");
            assert_eq!(parsed[0]["service"]["service_id"], "svc1");
            assert!(!text.contains("fos_secret_key_ref"));
            assert!(!text.contains("fos_access_key_ref"));
            assert!(!text.contains("fastly_token_ref"));
        }
    }

    #[test]
    fn test_sentinel_secret_in_checks_is_redacted() {
        let sentinel = ["SENTINEL", "SECRET", "12345"].join("_");
        for checks in [
            json!({ "header": format!("Fastly-Key: {sentinel}") }), // gitleaks:allow
            json!({ "secret_access_key": sentinel }),               // gitleaks:allow
            json!({ "header": format!("Basic\t{sentinel}") }),      // gitleaks:allow
            json!({ "header": format!("Authorization:\nBearer {sentinel}") }), // gitleaks:allow
            json!({ "x-admin-gateway-token": sentinel }),           // gitleaks:allow
            json!({ "x-fla-front-key": sentinel }),                 // gitleaks:allow
        ] {
            let runtime = MockRuntime::with_active_service(checks);
            let result = call_tool(&runtime, "fla_health_summary");
            let serialized = result.to_string();
            assert_eq!(result["content"][0]["text"], "[REDACTED_SECRET]");
            assert_eq!(result["metadata"]["limitation"], "redacted");
            assert!(result.get("next_cursor").is_none());
            assert!(!serialized.contains(&sentinel));
        }
    }

    #[test]
    fn test_every_shared_secret_key_in_checks_is_redacted() {
        for key in [
            "Authorization",
            "cookie",
            "Set-Cookie",
            "X-Amz-Signature",
            "api_key",
            "x-api-key",
            "access_key",
            "private_key",
            "fastly-key",
            "api_token",
            "client_secret",
            "password",
            "passwd",
            "passcode",
            "credentials",
            "cdn_key",
            "front_key",
            "session_key",
        ] {
            let runtime = MockRuntime::with_active_service(json!({ key: "SENTINEL_VALUE" }));
            let result = call_tool(&runtime, "fla_health_summary");
            assert_eq!(result["content"][0]["text"], "[REDACTED_SECRET]", "{key}");
            assert!(!result.to_string().contains("SENTINEL_VALUE"), "{key}");
        }
    }

    #[test]
    fn test_clean_items_with_sk_underscore_and_pagination_are_not_redacted() {
        let mut runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        let large_pad = "a".repeat(20_000);
        let views: Vec<Value> = (0..6)
            .map(|i| {
                json!({
                    "id": format!("view-{i}"),
                    "service_id": "svc1",
                    "name": format!("tsk_{i}"),
                    "filters_json": large_pad
                })
            })
            .collect();
        runtime.records.insert(
            "views:svc1".into(),
            Record {
                generation: "1".into(),
                value: json!({ "views": views }),
            },
        );
        let result = call_tool(&runtime, "fla_insights_list");
        let next_cursor = result
            .get("next_cursor")
            .and_then(|v| v.as_str())
            .expect("next_cursor")
            .to_string();
        assert_ne!(result["content"][0]["text"], "[REDACTED_SECRET]");
        assert_ne!(result["metadata"]["limitation"], "redacted");

        let page2 = call_tool_with(
            &runtime,
            Role::Admin,
            Some("svc1"),
            json!({ "name": "fla_insights_list", "arguments": { "cursor": next_cursor } }),
        )
        .result
        .unwrap();
        let page2_items: Vec<Value> =
            serde_json::from_str(page2["content"][0]["text"].as_str().unwrap()).unwrap();
        assert!(!page2_items.is_empty());
        assert_ne!(page2_items[0]["id"], "view-0");

        let cursor_with_sk = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            b"\xb2\x4f\xe0",
        );
        assert!(cursor_with_sk.contains("sk_"));
        let built = build_tool_result(
            r#"[{"id":"view-1"}]"#.to_string(),
            "complete",
            "none",
            Some(cursor_with_sk.clone()),
            Role::Admin,
        );
        assert_eq!(built["content"][0]["text"], r#"[{"id":"view-1"}]"#);
        assert_eq!(built["next_cursor"], cursor_with_sk);
        assert_ne!(built["metadata"]["limitation"], "redacted");
    }

    #[test]
    fn test_invalid_cursors_return_invalid_params() {
        let runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        let bad_json = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            b"not-json",
        );
        let missing_offset = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            br#"{"page":1}"#,
        );
        let negative_offset = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            br#"{"offset":-1}"#,
        );
        for bad in [
            "!!!not-base64!!!",
            &bad_json,
            &missing_offset,
            &negative_offset,
        ] {
            let resp = call_tool_with(
                &runtime,
                Role::Analyst,
                Some("svc1"),
                json!({ "name": "fla_insights_list", "arguments": { "cursor": bad } }),
            );
            assert_eq!(resp.error.as_ref().unwrap()["code"], -32602);
            assert_eq!(resp.error.as_ref().unwrap()["message"], "Invalid cursor");
        }
        assert!(parse_cursor_offset("").is_ok());
    }

    #[test]
    fn test_tools_list_and_removed_browser_duckdb_tools() {
        let runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        let list_resp = handle_request(
            &runtime,
            Role::Admin,
            Some("svc1"),
            McpJsonRpcRequest {
                jsonrpc: "2.0".into(),
                method: "tools/list".into(),
                params: None,
                id: Some(json!(1)),
            },
        );
        let tools = list_resp.result.unwrap()["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert_eq!(
            tools,
            vec![
                "fla_health_summary",
                "fla_insights_list",
                "fla_log_accounting",
                "fla_storage_billing",
            ]
        );

        for removed in [
            "fla_query_sql",
            "fla_bubbleup_diff",
            "fla_rum_request_pivot",
        ] {
            let resp = call_tool_with(
                &runtime,
                Role::Admin,
                Some("svc1"),
                json!({ "name": removed, "arguments": { "query": "SELECT 1" } }),
            );
            assert!(resp.result.is_none());
            let err = resp.error.unwrap();
            assert_eq!(err["code"], -32601);
            assert_eq!(err["message"], "Method not found");
        }
    }

    #[test]
    fn test_insights_list_live_detector_availability_and_watermark_stats() {
        let mut runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        let mut svc_rec = runtime.records.get("svc:svc1").unwrap().clone();
        svc_rec.value["log_fields"] = json!({ "groups": ["A", "C", "D", "I"] });
        runtime.records.insert("svc:svc1".into(), svc_rec);
        runtime.records.insert(
            "ingest:watermark".into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "catalog": {
                        "version": 2,
                        "generation": 4,
                        "recent": [{ "cursor": "c4", "generation": 4, "committed_at": null }],
                        "days": { "1700006400": "day.json" },
                        "statistics": {
                            "1700006400": { "earliest": 1700006400, "latest": 1700009999, "rows": 420 }
                        },
                        "hour_bundles": { "1700006400": { "key": "h1", "generation": 1 } },
                        "open_bundles": { "1700010000": { "key": "o1", "generation": 1 } },
                        "day_bundles": {}
                    }
                }),
            },
        );

        let result = call_tool(&runtime, "fla_insights_list");
        assert_eq!(result["metadata"]["coverage"], "complete");
        assert_eq!(result["metadata"]["limitation"], "none");
        let parsed: Vec<Value> =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        let summary = &parsed[0];
        assert_eq!(summary["ingest_watermark"]["total_rows"], 420);
        assert_eq!(summary["ingest_watermark"]["hour_bundles"], 1);
        assert_eq!(summary["ingest_watermark"]["open_bundles"], 1);
        let detectors = summary["detectors"].as_array().unwrap();
        let error_spikes = detectors
            .iter()
            .find(|d| d["id"] == "error_spikes")
            .unwrap();
        assert_eq!(error_spikes["available"], true);
        assert_eq!(error_spikes["missing_fields"], json!([]));
        let waf_spikes = detectors
            .iter()
            .find(|d| d["id"] == "waf_signal_spikes")
            .unwrap();
        assert_eq!(waf_spikes["available"], false);
        assert!(!waf_spikes["missing_fields"].as_array().unwrap().is_empty());
    }

    #[test]
    fn test_log_accounting_and_storage_billing_wire_real_data_and_redact_secrets() {
        let mut runtime = MockRuntime::with_active_service(json!({ "ok": true }));
        runtime.records.insert(
            "cron:state".into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "last_tick": 1700000500,
                    "last_ingest_at": 1700000400,
                    "last_ingest_service_id": "svc1",
                    "runs": [
                        {
                            "id": "r2",
                            "started_at": "2023-11-14T22:15:00Z",
                            "finished_at": "2023-11-14T22:15:05Z",
                            "duration_ms": 5000,
                            "outcome": "error",
                            "trigger": "clock",
                            "actor": "clock",
                            "bucket": 1700000400,
                            "service_id": "svc1",
                            "listed_raw_files": 5,
                            "converted_raw_files": 3,
                            "deleted_raw_files": 3,
                            "rows_written": 150,
                            "bytes_written": 4096,
                            "backend_requests_used": 6,
                            "fos_manifest_key": null,
                            "error": "my secret detail"
                        },
                        {
                            "id": "r1",
                            "started_at": "2023-11-14T22:14:00Z",
                            "finished_at": "2023-11-14T22:14:02Z",
                            "duration_ms": 2000,
                            "outcome": "done",
                            "trigger": "clock",
                            "actor": "clock",
                            "bucket": 1700000340,
                            "service_id": "svc1",
                            "listed_raw_files": 2,
                            "converted_raw_files": 2,
                            "deleted_raw_files": 2,
                            "rows_written": 50,
                            "bytes_written": 1024,
                            "backend_requests_used": 4,
                            "fos_manifest_key": null,
                            "error": null
                        }
                    ]
                }),
            },
        );
        runtime.records.insert(
            "ingest:watermark".into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "catalog": {
                        "version": 2,
                        "generation": 2,
                        "recent": [{ "cursor": "c2", "generation": 2, "committed_at": null }],
                        "days": { "1700006400": "day.json" },
                        "hour_bundles": { "1700006400": { "key": "h1", "generation": 1 } },
                        "open_bundles": {},
                        "day_bundles": { "1700006400": { "key": "d1", "generation": 1 } }
                    }
                }),
            },
        );
        runtime.records.insert(
            "ingest:rum:watermark".into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "rum_stats": { "latest_log": 1700000450, "rows": 77, "at": 1700000460 }
                }),
            },
        );

        let acct = call_tool(&runtime, "fla_log_accounting");
        assert_eq!(acct["metadata"]["coverage"], "complete");
        assert_eq!(acct["metadata"]["limitation"], "none");
        let acct_items: Vec<Value> =
            serde_json::from_str(acct["content"][0]["text"].as_str().unwrap()).unwrap();
        let a = &acct_items[0];
        assert_eq!(a["runs_summary"]["total_runs"], 2);
        assert_eq!(a["runs_summary"]["done_runs"], 1);
        assert_eq!(a["runs_summary"]["error_runs"], 1);
        assert_eq!(a["runs_summary"]["rows_written"], 200);
        assert_eq!(a["recent_runs"][0]["error"], "my [REDACTED_SECRET] detail");
        assert_eq!(a["clock"]["log_period_s"], 60);
        assert_eq!(a["ingest_watermark"]["hour_bundles"], 1);
        assert_eq!(a["rum_extents"]["total_rows"], 77);
        assert!(a["schedules"].is_array());
        assert!(a["service_history"].is_array());

        let billing = call_tool(&runtime, "fla_storage_billing");
        assert_eq!(billing["metadata"]["coverage"], "complete");
        assert_eq!(billing["metadata"]["limitation"], "none");
        let billing_items: Vec<Value> =
            serde_json::from_str(billing["content"][0]["text"].as_str().unwrap()).unwrap();
        let b = &billing_items[0];
        assert_eq!(b["retention"]["log_retention_days"], 30);
        assert_eq!(b["ingest_watermark"]["hour_bundles"], 1);
        assert_eq!(b["ingest_watermark"]["day_bundles"], 1);
        assert_eq!(b["recent_runs_summary"]["bytes_written"], 5120);
        assert_eq!(b["compute_billing"]["status"], "unavailable");

        // Secret marker inside error triggers full redaction via contains_secret_marker.
        runtime.records.insert(
            "cron:state".into(),
            Record {
                generation: "2".into(),
                value: json!({
                    "runs": [{
                        "id": "r-secret",
                        "started_at": "2023-11-14T22:15:00Z",
                        "finished_at": "2023-11-14T22:15:05Z",
                        "duration_ms": 1,
                        "outcome": "error",
                        "trigger": "clock",
                        "actor": "Bearer leaked-token-123",
                        "bucket": 1,
                        "service_id": "svc1",
                        "listed_raw_files": 0,
                        "converted_raw_files": 0,
                        "deleted_raw_files": 0,
                        "rows_written": 0,
                        "bytes_written": 0,
                        "backend_requests_used": 0,
                        "fos_manifest_key": null,
                        "error": "Bearer leaked-token-123"
                    }]
                }),
            },
        );
        let acct_redacted = call_tool(&runtime, "fla_log_accounting");
        assert_eq!(acct_redacted["content"][0]["text"], "[REDACTED_SECRET]");
        assert_eq!(acct_redacted["metadata"]["limitation"], "redacted");
    }

    #[test]
    fn test_log_accounting_skips_rum_extents_when_no_active_service() {
        struct TrackingRuntime {
            inner: MockRuntime,
            get_keys: std::cell::RefCell<Vec<String>>,
        }
        impl SetupStores for TrackingRuntime {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for TrackingRuntime {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, deep: bool) -> Result<Value, String> {
                self.inner.checks(deep)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.get_keys.borrow_mut().push(key.into());
                self.inner.admin_get(key)
            }
        }

        let mut records = BTreeMap::new();
        records.insert(
            "ingest:rum:watermark".into(),
            Record {
                generation: "1".into(),
                value: json!({
                    "rum_stats": { "latest_log": 1700000450, "rows": 77, "at": 1700000460 }
                }),
            },
        );
        let runtime = TrackingRuntime {
            inner: MockRuntime {
                records,
                checks: json!({}),
            },
            get_keys: std::cell::RefCell::new(Vec::new()),
        };

        let result = call_tool_with(
            &runtime,
            Role::Admin,
            None,
            json!({ "name": "fla_log_accounting" }),
        )
        .result
        .expect("tool result");
        let items: Vec<Value> =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        assert!(items[0]["service"].is_null());
        assert!(items[0]["rum_extents"].is_null());
        assert!(!runtime
            .get_keys
            .borrow()
            .iter()
            .any(|k| k == "ingest:rum:watermark"));
    }
}
