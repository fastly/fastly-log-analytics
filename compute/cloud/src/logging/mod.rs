use crate::catalog;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::sync::OnceLock;

pub mod cmcd;
pub mod rum;

/// Log period (seconds) when the service state names none.
pub const DEFAULT_LOG_PERIOD: i64 = 60;
/// Cloud floor for request and RUM log periods. FOS partitions raw logs by minute and RUM settles
/// per minute folder, so periods below 60 s multiply small objects and compaction work without gain.
pub const MIN_LOG_PERIOD: i64 = 60;

const FORBIDDEN_VCL_KEYWORDS: &[&str] = &[
    "synthetic",
    "call",
    "return",
    "error",
    "restart",
    "set",
    "unset",
    "add",
    "esi",
    "include",
    "import",
    "declare",
];

const FORBIDDEN_VCL_CALLS: &[&str] = &[
    "table.contains",
    "header.get",
    "header.filter_except",
    "header.filter",
    "header.set",
    "header.unset",
];

const FORBIDDEN_VCL_IDENTIFIERS: &[&str] = &[
    "fos_credentials",
    "session_scoring_secrets",
    "cdn_auth",
    "fla_fos_credentials",
    "fla_static_fos",
    "fla_front_auth",
    "fla_fos_buckets",
    "auth_fail_rc",
    "auth_fail_pb",
];

const FORBIDDEN_LOG_HEADERS: &[&str] = &[
    "x-edge-scorer-auth",
    "authorization",
    "proxy-authorization",
    "fastly-key",
    "x-fastly-key",
    "x-fla-front-key",
    "x-fla-worker-key",
    "x-fla-clock-secret",
    "cookie",
];

fn ends_with_vcl_rtime(bytes: &[u8], end: usize) -> bool {
    let prefix = &bytes[..end];
    let unit_len = if prefix.len() >= 2 && prefix[prefix.len() - 2..].eq_ignore_ascii_case(b"ms") {
        2
    } else if !prefix.is_empty()
        && matches!(
            prefix[prefix.len() - 1].to_ascii_lowercase(),
            b's' | b'm' | b'h' | b'd' | b'y' | b'w'
        )
    {
        1
    } else {
        return false;
    };
    let mut i = prefix.len() - unit_len;
    let mut tail_digits = 0usize;
    while i > 0 && prefix[i - 1].is_ascii_digit() {
        i -= 1;
        tail_digits += 1;
    }
    if i > 0 && prefix[i - 1] == b'.' {
        i -= 1;
        let mut head_digits = 0usize;
        while i > 0 && prefix[i - 1].is_ascii_digit() {
            i -= 1;
            head_digits += 1;
        }
        if head_digits == 0 {
            return false;
        }
    } else if tail_digits == 0 {
        return false;
    }
    if i == 0 {
        return true;
    }
    let prev = prefix[i - 1];
    if prev.is_ascii_alphanumeric() || matches!(prev, b'_' | b'.') {
        return false;
    }
    if prev == b'-' && i >= 2 && (prefix[i - 2].is_ascii_alphanumeric() || prefix[i - 2] == b'_') {
        return false;
    }
    true
}

pub(crate) fn is_vcl_token_start(bytes: &[u8], start: usize) -> bool {
    if start == 0 {
        return true;
    }
    let prev = bytes[start - 1];
    if prev.is_ascii_alphanumeric() || prev == b'_' {
        return ends_with_vcl_rtime(bytes, start);
    }
    if prev == b'-' {
        return !(start >= 2
            && (bytes[start - 2].is_ascii_alphanumeric() || bytes[start - 2] == b'_'));
    }
    true
}

/// Scans a VCL boolean/log expression for balanced `"` and `(` / `)` without C-style `\"`
/// escaping (Fastly VCL `"..."` strings do NOT escape `"` with `\`, and `\"` closes the string)
/// or `%XX` / `%uXXXX` / `%u{...}` hex escapes inside double-quoted literals (which Fastly VCL
/// decodes at compile time). Replaces quoted string interiors with spaces in the returned unquoted
/// projection so keyword, function, dictionary, and header checks can inspect unquoted VCL tokens.
pub(super) fn scan_vcl_delimiters(input: &str) -> Result<String, &'static str> {
    let bytes = input.as_bytes();
    let mut depth: i32 = 0;
    let mut in_quotes = false;
    let mut prev_backslash_in_quotes = false;
    let mut unquoted = String::with_capacity(input.len());
    for (idx, ch) in input.char_indices() {
        if in_quotes {
            if prev_backslash_in_quotes && ch == '"' {
                return Err("backslash-escaped quotes are not valid in Fastly VCL strings");
            }
            if ch == '%'
                && idx + 2 < bytes.len()
                && ((bytes[idx + 1].is_ascii_hexdigit() && bytes[idx + 2].is_ascii_hexdigit())
                    || (matches!(bytes[idx + 1], b'u' | b'U')
                        && (bytes[idx + 2] == b'{' || bytes[idx + 2].is_ascii_hexdigit())))
            {
                return Err("percent-encoded hex escapes are not allowed in VCL string literals");
            }
            prev_backslash_in_quotes = ch == '\\';
            if ch == '"' {
                in_quotes = false;
                prev_backslash_in_quotes = false;
                unquoted.push('"');
            } else {
                unquoted.push(' ');
            }
            continue;
        }
        if ch == '\\' {
            return Err("backslashes are not valid outside VCL string literals");
        }
        if input[idx..].starts_with("*/") {
            return Err("orphan block-comment closer");
        }
        if ch == '"' {
            in_quotes = true;
            prev_backslash_in_quotes = false;
            unquoted.push('"');
            continue;
        }
        if ch == '(' {
            depth += 1;
        } else if ch == ')' {
            depth -= 1;
            if depth < 0 {
                return Err("unbalanced parentheses");
            }
        }
        unquoted.push(ch);
    }
    if in_quotes || depth != 0 {
        return Err("unbalanced quotes or parentheses");
    }
    Ok(unquoted)
}

fn contains_vcl_keyword(unquoted_lower: &str, keyword: &str) -> bool {
    let bytes = unquoted_lower.as_bytes();
    for (start, matched) in unquoted_lower.match_indices(keyword) {
        let end = start + matched.len();
        let before_ok = is_vcl_token_start(bytes, start)
            && (start == 0 || !matches!(bytes[start - 1], b'.' | b':'));
        let after_ok = end >= bytes.len()
            || !(bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'-'));
        if before_ok && after_ok {
            return true;
        }
    }
    false
}

fn contains_forbidden_identifier(unquoted_lower: &str) -> Option<&'static str> {
    let bytes = unquoted_lower.as_bytes();
    for &ident in FORBIDDEN_VCL_IDENTIFIERS {
        for (start, matched) in unquoted_lower.match_indices(ident) {
            let end = start + matched.len();
            let before_ok = is_vcl_token_start(bytes, start)
                && (start == 0 || !matches!(bytes[start - 1], b'.' | b':'));
            let after_ok = end >= bytes.len()
                || !(bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'-'));
            if before_ok && after_ok {
                return Some(ident);
            }
        }
    }
    None
}

fn is_vcl_fn_call_start(bytes: &[u8], start: usize) -> bool {
    is_vcl_token_start(bytes, start)
        && !(start >= 2
            && bytes[start - 1] == b'.'
            && (bytes[start - 2].is_ascii_alphanumeric()
                || matches!(bytes[start - 2], b'_' | b'-')))
}

fn contains_forbidden_vcl_call(unquoted_lower: &str) -> Option<&'static str> {
    let normalized = normalize_vcl_dots(unquoted_lower);
    let bytes = normalized.as_bytes();
    for (start, matched) in normalized.match_indices("table.lookup") {
        if !is_vcl_fn_call_start(bytes, start) {
            continue;
        }
        let mut end = start + matched.len();
        while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
            end += 1;
        }
        if end >= bytes.len() || bytes[end] != b'-' {
            return Some("table.lookup");
        }
    }
    for &call in FORBIDDEN_VCL_CALLS {
        for (start, matched) in normalized.match_indices(call) {
            let end = start + matched.len();
            let after_ok = end >= bytes.len()
                || !(bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'-'));
            if is_vcl_fn_call_start(bytes, start) && after_ok {
                return Some(call);
            }
        }
    }
    for (start, matched) in normalized.match_indices("setcookie.") {
        let end = start + matched.len();
        if is_vcl_fn_call_start(bytes, start)
            && bytes
                .get(end)
                .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        {
            return Some("setcookie");
        }
    }
    None
}

pub(super) fn normalize_vcl_dots(unquoted_lower: &str) -> String {
    let mut out = String::with_capacity(unquoted_lower.len());
    let mut chars = unquoted_lower.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch.is_whitespace() {
            while chars.peek().is_some_and(|c| c.is_whitespace()) {
                chars.next();
            }
            if chars.peek() == Some(&'.') {
                chars.next();
                while chars.peek().is_some_and(|c| c.is_whitespace()) {
                    chars.next();
                }
                out.push('.');
            } else {
                out.push(' ');
            }
        } else if ch == '.' {
            while chars.peek().is_some_and(|c| c.is_whitespace()) {
                chars.next();
            }
            out.push('.');
        } else {
            out.push(ch);
        }
    }
    out
}

fn contains_forbidden_secret_header(unquoted_lower: &str, allow_req_set_cookie: bool) -> bool {
    let normalized = normalize_vcl_dots(unquoted_lower);
    let norm_bytes = normalized.as_bytes();
    for (pos, _) in normalized.match_indices(".http.") {
        let mut scope_start = pos;
        while scope_start > 0
            && (norm_bytes[scope_start - 1].is_ascii_alphanumeric()
                || matches!(norm_bytes[scope_start - 1], b'_' | b'-'))
        {
            scope_start -= 1;
        }
        let scope = &normalized[scope_start..pos];
        let hdr_start = pos + ".http.".len();
        let mut hdr_end = hdr_start;
        while hdr_end < norm_bytes.len()
            && (norm_bytes[hdr_end].is_ascii_alphanumeric()
                || matches!(norm_bytes[hdr_end], b'_' | b'-'))
        {
            hdr_end += 1;
        }
        let header = &normalized[hdr_start..hdr_end];
        if FORBIDDEN_LOG_HEADERS.contains(&header)
            || header == "x-fla"
            || (header.starts_with("x-fla-") && header != "x-fla-sample-prob")
        {
            return true;
        }
        if header == "set-cookie" && (!allow_req_set_cookie || !matches!(scope, "req" | "bereq")) {
            return true;
        }
    }
    let bytes = unquoted_lower.as_bytes();
    for header in FORBIDDEN_LOG_HEADERS {
        if *header == "cookie" {
            continue;
        }
        for (start, matched) in unquoted_lower.match_indices(header) {
            let end = start + matched.len();
            let before_ok = is_vcl_token_start(bytes, start);
            let after_ok = end >= bytes.len()
                || !(bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'-'));
            if before_ok && after_ok {
                return true;
            }
        }
    }
    false
}

pub fn validate_vcl_condition(condition: &str) -> Result<(), String> {
    if condition.contains(['\n', '\r'])
        || condition
            .chars()
            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
    {
        return Err("custom_condition contains forbidden characters or comments".into());
    }
    let trimmed = condition.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.len() > 2048 {
        return Err("custom_condition exceeds maximum length of 2048 characters".into());
    }
    if trimmed.contains([';', '{', '}'])
        || trimmed.contains("%{")
        || trimmed.contains("}V")
        || trimmed.contains("//")
        || trimmed.contains("/*")
        || trimmed.contains('#')
    {
        return Err("custom_condition contains forbidden characters or comments".into());
    }
    if trimmed.contains('\'') {
        return Err("VCL string literals use double quotes, not single quotes.".into());
    }
    let unquoted =
        scan_vcl_delimiters(trimmed).map_err(|reason| format!("custom_condition has {reason}"))?;
    let unquoted_lower = unquoted.to_ascii_lowercase();
    if let Some(call) = contains_forbidden_vcl_call(&unquoted_lower) {
        return Err(format!("custom_condition must not call {call}"));
    }
    if let Some(ident) = contains_forbidden_identifier(&unquoted_lower) {
        return Err(format!(
            "custom_condition must not reference dictionary '{ident}'"
        ));
    }
    for kw in FORBIDDEN_VCL_KEYWORDS {
        if contains_vcl_keyword(&unquoted_lower, kw) {
            return Err(format!(
                "custom_condition contains forbidden VCL keyword '{kw}'"
            ));
        }
    }
    if contains_forbidden_secret_header(&unquoted_lower, true) {
        return Err(
            "custom_condition must not reference internal, authentication, or cookie headers"
                .into(),
        );
    }
    Ok(())
}

pub fn validate_vcl_log_expression(expression: &str) -> Vec<String> {
    let mut errors = Vec::new();
    if expression.contains(['\n', '\r']) {
        errors.push("'vcl_log_expression' must not contain raw newlines".into());
        return errors;
    }
    if expression
        .chars()
        .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
    {
        errors.push(
            "'vcl_log_expression' must not contain control characters or line separators".into(),
        );
        return errors;
    }
    if expression.contains(';') {
        errors.push("'vcl_log_expression' must not contain semicolons (;)".into());
    }
    if expression.contains("//") || expression.contains("/*") || expression.contains('#') {
        errors.push("'vcl_log_expression' must not contain VCL comments (//, /*, or #)".into());
    }
    if expression.contains(['{', '}']) || expression.contains("%{") || expression.contains("}V") {
        errors.push(
            "'vcl_log_expression' must not contain braces or format specifiers ({, }, %{, }V)"
                .into(),
        );
    }
    if expression.contains('\'') {
        errors.push("'vcl_log_expression' must not contain single quotes (')".into());
    }
    match scan_vcl_delimiters(expression) {
        Ok(unquoted) => {
            let unquoted_lower = unquoted.to_ascii_lowercase();
            if let Some(call) = contains_forbidden_vcl_call(&unquoted_lower) {
                errors.push(format!("'vcl_log_expression' must not call {call}"));
            }
            if let Some(ident) = contains_forbidden_identifier(&unquoted_lower) {
                errors.push(format!(
                    "'vcl_log_expression' must not reference dictionary '{ident}'"
                ));
            }
            for kw in FORBIDDEN_VCL_KEYWORDS {
                if contains_vcl_keyword(&unquoted_lower, kw) {
                    errors.push(format!(
                        "'vcl_log_expression' contains forbidden VCL keyword '{kw}'"
                    ));
                }
            }
            if contains_forbidden_secret_header(&unquoted_lower, false) {
                errors.push(
                    "'vcl_log_expression' must not reference internal, authentication, or cookie headers"
                        .into(),
                );
            }
        }
        Err(reason) => {
            errors.push(format!("'vcl_log_expression' has {reason}"));
        }
    }
    errors
}

pub(crate) fn templates() -> &'static Value {
    static DATA: OnceLock<Value> = OnceLock::new();
    DATA.get_or_init(|| {
        serde_json::from_str(include_str!("../../vcl/capture/templates.json"))
            .expect("checked-in capture templates must be valid JSON")
    })
}

fn text<'a>(value: &'a Value, key: &str, default: &'a str) -> &'a str {
    value[key].as_str().unwrap_or(default)
}

fn custom_fields(config: &Value) -> Vec<Value> {
    let mut fields: Vec<Value> = config["custom_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["enabled"] != false)
        .map(catalog::normalize_custom_field)
        .collect();
    fields.sort_by(|a, b| text(a, "name", "").cmp(text(b, "name", "")));
    fields
}

fn number(value: &Value, default: i64) -> Result<i64, String> {
    if value.is_null() {
        return Ok(default);
    }
    catalog::integer(value).ok_or_else(|| format!("Expected integer, got {value}"))
}

fn optional_limit(value: &Value) -> Result<Option<i64>, String> {
    if value.is_null() || value == false || value.as_i64() == Some(0) || value.as_str() == Some("")
    {
        return Ok(None);
    }
    number(value, 0).map(Some)
}

fn bounded_edge_header_vcl(field: &Value, header: &str, limit: i64) -> String {
    let id = text(field, "id", "");
    let key = text(field, "edge_capture_key", id);
    format!("\"{id}\":\"%{{json.escape(substr(if(req.http.x-fos-edge-data:{key} != \"\", req.http.x-fos-edge-data:{key}, req.http.{header}), 0, {}))}}V\"", limit / 6)
}

fn scalar_macro(field: &Value, mut expr: String, limit: i64) -> String {
    if limit == 0 {
        return "null".to_owned();
    }
    let guard = if field["collection_stage"] == "deliver" {
        expr = format!("substr(\"\" + {expr}, 0)");
        "fastly.ff.visits_this_service == 0 && "
    } else {
        ""
    };
    // Managed CMCD booleans are stored as Int64, but still captured as flags.
    if field["value_type"] == "boolean" || cmcd::boolean_capture(text(field, "name", "")) {
        return format!(
            r#"%{{if({guard}{expr} ~ "(?i)^(1|true)$", "1", if({guard}{expr} ~ "(?i)^(0|false)$", "0", "null"))}}V"#
        );
    }
    // Keep zero fractions outside the capture so JSON never rounds a BIGINT through a float.
    let integral = matches!(field["duckdb_type"].as_str(), Some("BIGINT" | "INTEGER"));
    if integral && limit == 20 {
        return format!(
            r#"%{{if({guard}{expr} ~ "^(-?(0|[1-9][0-9]\{{0,18\}}))([.]0+)?$", re.group.1, "null")}}V"#
        );
    }
    let pattern = if integral {
        "^(-?(0|[1-9][0-9]*))([.]0+)?$"
    } else {
        "^(-?(0|[1-9][0-9]*)([.][0-9]+)?)$"
    };
    format!(
        r#"%{{if({guard}{expr} ~ "{pattern}" && std.strlen(re.group.1) <= {limit}, re.group.1, "null")}}V"#
    )
}

pub fn generate_log_format(config: &Value) -> Result<String, String> {
    let fields = catalog::data()["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    generate_log_format_for_fields(config, fields)
}

/// `req.url` with the configured PII query params scrubbed or redacted. Multiple filter names must
/// be joined with `querystring.filtersep()`: a literal `"&"` makes one name that matches nothing.
fn scrubbed_url_expr(config: &Value) -> Result<String, String> {
    let mut url_expr = "req.url".to_string();
    let Some(pii_rules) = config["pii_query_params"].as_object() else {
        return Ok(url_expr);
    };
    let mut scrub_params = Vec::new();
    let mut hmac_params = Vec::new();
    for (k, v) in pii_rules {
        if k.is_empty()
            || !k
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        {
            return Err(format!("unsafe pii_query_params key: {k}"));
        }
        if v == "scrub" {
            scrub_params.push(k.as_str());
        } else if v == "hmac" {
            hmac_params.push(k.as_str());
        }
    }
    if !scrub_params.is_empty() {
        let params_str = scrub_params
            .iter()
            .map(|p| format!("\"{p}\""))
            .collect::<Vec<_>>()
            .join(" + querystring.filtersep() + ");
        url_expr = format!("querystring.filter({url_expr}, {params_str})");
    }
    for p in hmac_params {
        let escaped_p = p.replace('.', "\\\\.");
        url_expr = format!("regsuball({url_expr}, \"({escaped_p}=)[^&]+\", \"\\\\1REDACTED\")");
    }
    Ok(url_expr)
}

const IPW_TIER1_VCL_CONDITION: &str = "(resp.status >= 400 || (req.http.X-SigSci-Tags && req.http.X-SigSci-Tags != \"\") || time.elapsed.msec >= 1000)";

fn ipw_sample_prob_vcl(sample_rate: i64) -> String {
    let prob = format!("{:.2}", sample_rate as f64 / 100.0);
    format!(
        "\"sample_prob\":%{{if(req.http.x-fla-sample-prob ~ \"^(0\\\\.[0-9]+|1(\\\\.0+)?)$\", req.http.x-fla-sample-prob, if({IPW_TIER1_VCL_CONDITION}, \"1.0\", \"{prob}\"))}}V"
    )
}

fn generate_log_format_for_fields(config: &Value, fields: &[Value]) -> Result<String, String> {
    if config["wire_format"].as_str() == Some("array") {
        return generate_compact_log_format_for_fields(config, false, fields);
    }
    let mut enabled = catalog::resolve_enabled_fields(config);
    let sample_rate = number(&config["sample_rate"], 100)?;
    let use_ipw = config["ipw_sampling"] == true && (1..100).contains(&sample_rate);
    if use_ipw {
        enabled.insert("sample_prob".to_owned());
    }
    let custom = custom_fields(config);
    let mut budget = catalog::LOG_LINE_MAX_BYTES - (2 + (enabled.len() + custom.len()) as i64 * 5);
    for field in fields {
        let id = text(field, "id", "");
        if enabled.contains(id) && field["default_limit"].is_null() {
            budget -= field["typical_bytes"].as_i64().unwrap_or(0);
        }
    }
    let mut parts = Vec::new();
    let mut ordered_logged: Vec<(usize, &Value)> = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| catalog::logged_vcl(field).is_some())
        .collect();
    ordered_logged
        .sort_by_key(|(idx, field)| (field["wire_slot"].as_u64().unwrap_or(u64::MAX), *idx));
    for (_, field) in ordered_logged {
        let id = text(field, "id", "");
        let Some(mut vcl) = catalog::logged_vcl(field).map(str::to_owned) else {
            continue;
        };
        if !enabled.contains(id) {
            continue;
        }
        if id == "sample_prob" && use_ipw {
            vcl = ipw_sample_prob_vcl(sample_rate);
        }
        let Some(default_lim) = field["default_limit"].as_i64() else {
            parts.push(vcl);
            continue;
        };
        let limit = number(&config["field_limits"][id], default_lim)?
            .min(budget)
            .max(0);
        if limit < 6 {
            continue;
        }
        budget -= limit;
        if id == "url" {
            let url_expr = scrubbed_url_expr(config)?;

            vcl = vcl.replace(
                "substr(req.url, 0, 2000)",
                &format!("substr({url_expr}, 0, {})", limit / 6),
            );
        } else if let Some(header) = field["edge_http_header"].as_str() {
            vcl = bounded_edge_header_vcl(field, header, limit);
        } else {
            vcl = vcl.replace(
                &format!(", 0, {default_lim})"),
                &format!(", 0, {})", limit / 6),
            );
        }
        parts.push(vcl);
    }
    for field in custom {
        let name = text(&field, "name", "");
        if name.is_empty()
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        {
            return Err("Invalid custom field name".into());
        }
        let estimate = number(&field["bytes_estimate"], 0)?;
        let default_limit = if estimate != 0 {
            estimate.saturating_mul(4).clamp(40, 2000)
        } else {
            2000
        };
        let mut limit = match optional_limit(&field["byte_limit"])? {
            Some(limit) => limit,
            None => optional_limit(&config["field_limits"][name])?.unwrap_or(default_limit),
        };
        let numeric = ["numeric", "boolean"].contains(&text(&field, "value_type", "string"));
        if numeric {
            limit = limit.min(20);
        }
        limit = limit.min(budget).max(0);
        budget -= limit;
        let stage = text(&field, "collection_stage", "edge");
        let raw = text(&field, "vcl_log_expression", "");
        if !raw.is_empty() {
            let errs = validate_vcl_log_expression(raw);
            if !errs.is_empty() {
                return Err(errs.join("; "));
            }
        }
        if limit == 0 || (!numeric && limit < 6) {
            continue;
        }
        let expression = if stage == "deliver" {
            raw.to_owned()
        } else {
            format!(
                "req.http.x-fos-{}-data:{name}",
                if stage == "origin" { "origin" } else { "edge" }
            )
        };
        let expression = if expression.is_empty() {
            format!("req.http.x-fos-edge-data:{name}")
        } else {
            expression
        };
        if numeric {
            let scalar = scalar_macro(&field, expression, limit);
            parts.push(format!("\"{name}\":{scalar}"));
        } else if stage == "deliver" {
            parts.push(format!("\"{name}\":\"%{{json.escape(if(fastly.ff.visits_this_service == 0, substr({expression}, 0, {}), \"\"))}}V\"", limit / 6));
        } else {
            parts.push(format!(
                "\"{name}\":\"%{{json.escape(substr({expression}, 0, {}))}}V\"",
                limit / 6
            ));
        }
    }
    let format = format!("{{{}}}", parts.join(","))
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if format.len() > catalog::LOG_FORMAT_MAX_BYTES {
        return Err(format!("Log format is {} bytes, which exceeds Fastly's maximum allowed limit of 12288 bytes. Disable some fields.", format.len()));
    }
    Ok(format)
}

/// Generates a compact positional JSON array `[v0, v1, ...]` format: one slot per logged catalog
/// field ([`catalog::logged_vcl`]), then the custom columns, in the order
/// [`crate::ingest::convert::RequestSchema`] decodes. Disabled catalog or committed custom
/// fields emit `null`, and `timestamp` (slot 0) emits `null` when `ts_ms` is enabled so
/// `convert_object_capped` populates `timestamp` directly from `ts_ms` without logging a redundant
/// 28-byte ISO string.
pub fn generate_compact_log_format(config: &Value) -> Result<String, String> {
    generate_compact_log_format_with_capture(config, false)
}

fn generate_compact_log_format_with_capture(
    config: &Value,
    known_unsampled_condition: bool,
) -> Result<String, String> {
    let fields = catalog::data()["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    generate_compact_log_format_for_fields(config, known_unsampled_condition, fields)
}

fn generate_compact_log_format_for_fields(
    config: &Value,
    known_unsampled_condition: bool,
    fields: &[Value],
) -> Result<String, String> {
    let mut enabled = catalog::resolve_enabled_fields(config);
    let sample_rate = number(&config["sample_rate"], 100)?;
    let use_ipw = config["ipw_sampling"] == true && (1..100).contains(&sample_rate);
    if use_ipw {
        enabled.insert("sample_prob".to_owned());
    }
    if !catalog::source_marker_wire_slots_available(fields) {
        return Err("catalog wire slot collides with reserved source metadata bits".into());
    }
    let custom = catalog::logged_custom_fields(config);
    let mut captured = enabled.clone();
    let mut custom_captured: Vec<String> = custom
        .iter()
        .filter_map(|f| {
            f["name"].as_str().map(|name| {
                if f["enabled"] == false {
                    format!("!{name}")
                } else {
                    name.to_owned()
                }
            })
        })
        .collect();
    let slots = fields
        .iter()
        .filter_map(|f| f["wire_slot"].as_u64())
        .max()
        .map_or(32, |slot| 32.max((slot as usize / 8) + 1));
    let marker_len = 2 * slots + custom_captured.join(",").len() + 1 + custom.len();
    let metadata_len = format!(
        "{{\"_fla_source_fields_v1\":\"{}\"}}",
        "0".repeat(marker_len)
    )
    .len();
    let mut budget = catalog::LOG_LINE_MAX_BYTES - (2 + (fields.len() + custom.len()) as i64 * 2);
    budget -= (metadata_len + 1) as i64;
    for field in fields {
        let id = text(field, "id", "");
        if enabled.contains(id) && field["default_limit"].is_null() {
            budget -= field["typical_bytes"].as_i64().unwrap_or(0);
        }
    }
    let has_ts_ms = enabled.contains("ts_ms");
    if has_ts_ms {
        captured.insert("timestamp".to_owned());
    }
    let mut ordered_logged: Vec<(usize, &Value)> = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| catalog::logged_vcl(field).is_some())
        .collect();
    ordered_logged
        .sort_by_key(|(idx, field)| (field["wire_slot"].as_u64().unwrap_or(u64::MAX), *idx));
    let mut parts = Vec::with_capacity(ordered_logged.len() + custom.len());
    for (_, field) in ordered_logged {
        let id = text(field, "id", "");
        let Some(mut vcl) = catalog::logged_vcl(field).map(str::to_owned) else {
            continue;
        };
        if !enabled.contains(id) || (id == "timestamp" && has_ts_ms) {
            parts.push("null".to_owned());
            continue;
        }
        if id == "sample_prob" && use_ipw {
            vcl = ipw_sample_prob_vcl(sample_rate)
                .strip_prefix("\"sample_prob\":")
                .unwrap()
                .to_owned();
        }
        if id == "url" {
            let default_lim = field["default_limit"].as_i64().unwrap_or(2000);
            let limit = number(&config["field_limits"][id], default_lim)?
                .min(budget)
                .max(0);
            budget -= limit;
            if limit / 6 == 0 {
                captured.remove(id);
            }
            let url_expr = scrubbed_url_expr(config)?;

            vcl = vcl.replace(
                "substr(req.url, 0, 2000)",
                &format!("substr({url_expr}, 0, {})", limit / 6),
            );
        } else if let (Some(header), Some(default_lim)) = (
            field["edge_http_header"].as_str(),
            field["default_limit"].as_i64(),
        ) {
            let limit = number(&config["field_limits"][id], default_lim)?
                .min(budget)
                .max(0);
            budget -= limit;
            if limit / 6 == 0 {
                captured.remove(id);
            }
            vcl = bounded_edge_header_vcl(field, header, limit);
        }
        let prefix = format!("\"{id}\":");
        let expr = vcl.strip_prefix(&prefix).unwrap_or(&vcl).to_owned();
        parts.push(expr);
    }
    for field in custom {
        let name = text(&field, "name", "");
        if name.is_empty()
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        {
            return Err("Invalid custom field name".into());
        }
        if field["enabled"] == false {
            parts.push("null".to_owned());
            continue;
        }
        let estimate = number(&field["bytes_estimate"], 0)?;
        let default_limit = if estimate != 0 {
            estimate.saturating_mul(4).clamp(40, 2000)
        } else {
            2000
        };
        let mut limit = match optional_limit(&field["byte_limit"])? {
            Some(limit) => limit,
            None => optional_limit(&config["field_limits"][name])?.unwrap_or(default_limit),
        };
        let numeric = ["numeric", "boolean"].contains(&text(&field, "value_type", "string"));
        if numeric {
            limit = limit.min(20);
        }
        limit = limit.min(budget).max(0);
        budget -= limit;
        if limit == 0 || (!numeric && limit / 6 == 0) {
            if let Some(field) = custom_captured
                .iter_mut()
                .find(|field| field.as_str() == name)
            {
                field.insert(0, '!');
            }
        }
        let stage = text(&field, "collection_stage", "edge");
        let raw = text(&field, "vcl_log_expression", "");
        if !raw.is_empty() {
            let errs = validate_vcl_log_expression(raw);
            if !errs.is_empty() {
                return Err(errs.join("; "));
            }
        }
        let expression = if stage == "deliver" {
            raw.to_owned()
        } else {
            format!(
                "req.http.x-fos-{}-data:{name}",
                if stage == "origin" { "origin" } else { "edge" }
            )
        };
        let expression = if expression.is_empty() {
            format!("req.http.x-fos-edge-data:{name}")
        } else {
            expression
        };
        if numeric {
            parts.push(scalar_macro(&field, expression, limit));
        } else if stage == "deliver" {
            parts.push(format!("\"%{{json.escape(if(fastly.ff.visits_this_service == 0, substr({expression}, 0, {}), \"\"))}}V\"", limit / 6));
        } else {
            parts.push(format!(
                "\"%{{json.escape(substr({expression}, 0, {}))}}V\"",
                limit / 6
            ));
        }
    }
    let mut bits = vec![0u8; slots];
    for field in fields {
        if let (Some(id), Some(slot)) = (field["id"].as_str(), field["wire_slot"].as_u64()) {
            if captured.contains(id) {
                bits[slot as usize / 8] |= 1 << (slot % 8);
            }
        }
    }
    let marker = format!("{}:{}", hex::encode(bits), custom_captured.join(","));
    let mut metadata = serde_json::json!({"_fla_source_fields_v1": marker}).to_string();
    if known_unsampled_condition {
        let bit = catalog::source_marker_complete_probability_v2_bit();
        let nibble = (bit / 8) * 2 + usize::from(bit % 8 < 4);
        let nibble_offset = "{\"_fla_source_fields_v1\":\"".len() + nibble;
        let valid_header = if captured.contains("sample_prob") {
            "^(0\\.0*[1-9][0-9]*|1(\\.0+)?)$"
        } else {
            "^1(\\.0+)?$"
        };
        metadata.replace_range(
            nibble_offset..nibble_offset + 1,
            &format!("%{{if(!req.http.x-fla-sample-prob || req.http.x-fla-sample-prob ~ \"{valid_header}\", \"8\", \"0\")}}V"),
        );
    }
    parts.push(metadata);
    let format = format!("[{}]", parts.join(","))
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if format.len() > catalog::LOG_FORMAT_MAX_BYTES {
        return Err(format!("Log format is {} bytes, which exceeds Fastly's maximum allowed limit of 12288 bytes. Disable some fields.", format.len()));
    }
    Ok(format)
}

pub fn format_hash(config: &Value) -> Result<String, String> {
    Ok(format!(
        "sha256:{}",
        compute_common::crypto::sha256_hex(generate_log_format(config)?.as_bytes())
    ))
}

pub(crate) fn expand_log_preset(fields: &mut Value) {
    if !fields.is_object() || !fields["groups"].is_null() {
        return;
    }
    let presets = &crate::catalog::data()["presets"];
    let preset = fields["preset"]
        .as_str()
        .and_then(|name| presets.get(name))
        .unwrap_or(&presets["standard"]);
    fields["groups"] = preset["groups"].clone();
    if let Some(defaults) = preset["field_overrides"].as_object() {
        if fields.get("field_overrides").is_none() {
            fields["field_overrides"] = json!({});
        }
        if let Some(overrides) = fields["field_overrides"].as_object_mut() {
            for (key, value) in defaults {
                overrides.entry(key).or_insert_with(|| value.clone());
            }
        }
    }
}

pub fn load_log_format(config: &Value) -> Result<String, String> {
    let mut config = if config.is_object() {
        config.clone()
    } else {
        json!({})
    };
    expand_log_preset(&mut config);
    generate_log_format(&config)
}

fn scrub_statements(config: &Value) -> Vec<String> {
    let mut lines: Vec<String> = templates()["scrub_headers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|h| format!("unset req.http.{h};"))
        .collect();
    for field in custom_fields(config) {
        let name = text(&field, "name", "");
        for prefix in ["x-fos-edge-data", "x-fos-origin-data", "x-edge-score"] {
            lines.push(format!("unset req.http.{prefix}:{name};"));
        }
    }
    lines
}

fn group_enabled(resolved: &std::collections::BTreeSet<String>, group: &str) -> bool {
    catalog::data()["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|f| {
            f["group"].as_str() == Some(group)
                && (group != "L" || f["origin_timing_hook"].as_bool() == Some(true))
                && f["id"].as_str().is_some_and(|id| resolved.contains(id))
        })
}

fn capture_statements(
    config: &Value,
    resolved: &std::collections::BTreeSet<String>,
) -> Result<Vec<String>, String> {
    let fields = catalog::data()["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    capture_statements_for_fields(config, resolved, fields, &templates()["edge_mapping"])
}

fn capture_statements_for_fields(
    config: &Value,
    resolved: &std::collections::BTreeSet<String>,
    fields: &[Value],
    edge_mapping: &Value,
) -> Result<Vec<String>, String> {
    let mut lines = vec![
        "if (req.http.Fastly-Client-IP) {".into(),
        "  set req.http.x-fos-edge-data:ip = req.http.Fastly-Client-IP;".into(),
        "} else {".into(),
        "  set req.http.x-fos-edge-data:ip = client.ip;".into(),
        "}".into(),
    ];
    for key in catalog::get_required_edge_headers(config) {
        if key == "ip" {
            continue;
        }
        if let Some(expression) = edge_mapping[&key].as_str() {
            let field = fields
                .iter()
                .find(|f| text(f, "edge_capture_key", text(f, "id", "")) == key);
            let expression = if field.and_then(|f| f["edge_http_header"].as_str()).is_some() {
                let default_lim = field
                    .and_then(|f| f["default_limit"].as_i64())
                    .unwrap_or(1000);
                let field_id = field.map(|f| text(f, "id", &key)).unwrap_or(&key);
                format!(
                    "substr({expression}, 0, {})",
                    number(&config["field_limits"][field_id], default_lim)?
                )
            } else {
                expression.to_owned()
            };
            lines.push(format!(
                "set req.http.x-fos-edge-data:{key} = {expression};"
            ));
        }
    }
    for field in custom_fields(config) {
        if text(&field, "collection_stage", "edge") == "edge" {
            let name = text(&field, "name", "");
            let expression = field["vcl_log_expression"]
                .as_str()
                .ok_or_else(|| format!("Missing VCL expression for custom field '{name}'"))?;
            let errs = validate_vcl_log_expression(expression);
            if !errs.is_empty() {
                return Err(errs.join("; "));
            }
            lines.push(format!(
                "set req.http.x-fos-edge-data:{name} = {expression};"
            ));
        }
    }
    // The request ID is also wanted on its own: RUM turns on `rid` without the rest of group L.
    if group_enabled(resolved, "L") || resolved.contains("rid") {
        lines.push("set req.http.x-req-id = randomstr(8);".into());
    }
    Ok(lines)
}

pub fn generate_capture_vcl(config: &Value) -> Result<Value, String> {
    generate_capture_vcl_with_cmcd(config, &cmcd::Config::default())
}

pub fn generate_capture_vcl_with_cmcd(
    config: &Value,
    cmcd: &cmcd::Config,
) -> Result<Value, String> {
    let empty = json!({});
    let config = if config.is_null() { &empty } else { config };
    let custom = custom_fields(config);
    let origin: Vec<&Value> = custom
        .iter()
        .filter(|f| text(f, "collection_stage", "edge") == "origin")
        .collect();
    let deliver: Vec<&Value> = custom
        .iter()
        .filter(|f| text(f, "collection_stage", "edge") == "deliver")
        .collect();
    let resolved = catalog::resolve_enabled_fields(config);
    let l = group_enabled(&resolved, "L");
    let m = group_enabled(&resolved, "M");
    let mut snippets = Map::new();
    let mut recv = vec![
        "# [security] strip client-supplied internal-routing headers".into(),
        "if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {".into(),
    ];
    recv.extend(
        scrub_statements(config)
            .iter()
            .map(|line| format!("  {line}")),
    );
    if cmcd.enabled {
        recv.push("  # Section 3: CMCD Extraction (vcl_recv) — must precede field capture".into());
        let extraction = cmcd::generate_cmcd_vcl(cmcd)?;
        recv.extend(
            extraction["CMCD Extraction"]
                .as_str()
                .unwrap_or("")
                .lines()
                .map(|line| {
                    if line.is_empty() {
                        String::new()
                    } else {
                        format!("  {line}")
                    }
                }),
        );
    }
    recv.extend(
        capture_statements(config, &resolved)?
            .iter()
            .map(|line| format!("  {line}")),
    );
    recv.push("}".into());
    snippets.insert("recv".into(), json!(recv.join("\n")));
    for routine in ["miss", "pass"] {
        snippets.insert(
            routine.into(),
            templates()[if l { "L" } else { "base" }][routine].clone(),
        );
    }
    if catalog::get_required_edge_headers(config).contains("ip") {
        snippets.insert(
            "recv_reset".into(),
            templates()["base"]["recv_reset"].clone(),
        );
    }
    let mut fetch_lines = Vec::new();
    if l {
        fetch_lines.push(text(&templates()["L"], "fetch", "").to_owned());
        snippets.insert("error".into(), templates()["L"]["error"].clone());
    }
    if !origin.is_empty() {
        fetch_lines.push("# --- Custom Origin Fields Start ---".into());
        fetch_lines.push("if (req.backend.is_origin) {".into());
        for field in &origin {
            let expression = text(field, "vcl_log_expression", "");
            let errs = validate_vcl_log_expression(expression);
            if !errs.is_empty() {
                return Err(errs.join("; "));
            }
            fetch_lines.push(format!(
                "  set beresp.http.x-fos-origin-data:{} = {};",
                text(field, "name", ""),
                expression
            ));
        }
        fetch_lines.push("}".into());
        fetch_lines.push("# --- Custom Origin Fields End ---".into());
    }
    if !fetch_lines.is_empty() {
        snippets.insert("fetch".into(), json!(fetch_lines.join("\n")));
    }
    let mut deliver_lines = Vec::new();
    if l {
        deliver_lines.push(text(&templates()["L"], "deliver", "").to_owned());
    }
    if m {
        deliver_lines.push(text(&templates()["M"], "deliver", "").to_owned());
    }
    if !origin.is_empty() {
        deliver_lines.push("# --- Custom Origin Fields Start ---".into());
        for field in origin {
            let name = text(field, "name", "");
            deliver_lines.push(format!(
                "if (resp.http.x-fos-origin-data:{name} != \"\") {{"
            ));
            if text(field, "origin_log_frequency", "all") == "miss_pass" {
                deliver_lines.push(format!(
                    "  if (fastly_info.state ~ \"{}\") {{",
                    crate::ingest::cache_state::VCL_ORIGIN_FETCHED_REGEX
                ));
                deliver_lines.push(format!("    set req.http.x-fos-origin-data:{name} = resp.http.x-fos-origin-data:{name};"));
                deliver_lines.push("  }".into());
            } else {
                deliver_lines.push(format!(
                    "  set req.http.x-fos-origin-data:{name} = resp.http.x-fos-origin-data:{name};"
                ));
            }
            deliver_lines.push("}".into());
            deliver_lines.push("if (req.http.x-is-cluster-fetch != \"1\") {".into());
            deliver_lines.push(format!("  unset resp.http.x-fos-origin-data:{name};"));
            deliver_lines.push("}".into());
        }
        deliver_lines.push("# --- Custom Origin Fields End ---".into());
    }
    if !deliver.is_empty() {
        deliver_lines.push("# --- Custom Deliver Fields Start ---".into());
        for field in deliver {
            let name = text(field, "name", "");
            let expression = text(field, "vcl_log_expression", "");
            let errs = validate_vcl_log_expression(expression);
            if !errs.is_empty() {
                return Err(errs.join("; "));
            }
            deliver_lines.push(format!("if ({expression} != \"\") {{"));
            deliver_lines.push(format!(
                "  set req.http.x-fos-edge-data:{name} = {expression};"
            ));
            deliver_lines.push("}".into());
        }
        deliver_lines.push("# --- Custom Deliver Fields End ---".into());
    }
    if !deliver_lines.is_empty() {
        snippets.insert("deliver".into(), json!(deliver_lines.join("\n")));
    }
    let log_lines: Vec<String> = templates()["log_packed_headers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let id = entry["id"].as_str()?;
            let subfield = entry["subfield"].as_str()?;
            let expr = entry["expr"].as_str()?;
            resolved
                .contains(id)
                .then(|| format!("set req.http.x-fla-log:{subfield} = {expr};"))
        })
        .collect();
    if !log_lines.is_empty() {
        snippets.insert("log".into(), json!(log_lines.join("\n")));
    }
    Ok(Value::Object(snippets))
}

pub fn rum_from_state(state: &Value) -> Result<rum::Config, String> {
    let default_period = number(&state["log_period"], DEFAULT_LOG_PERIOD)?;
    let rum_obj = state.get("rum").filter(|v| v.is_object());
    let mut cfg: rum::Config = match rum_obj {
        Some(value) => Deserialize::deserialize(value).map_err(|e| e.to_string())?,
        None => rum::Config::default(),
    };
    if rum_obj.and_then(|v| v.get("log_period")).is_none() {
        cfg.log_period = default_period as u32;
    }
    if let Some(enabled) = state.get("rum_enabled").and_then(Value::as_bool) {
        cfg.enabled = enabled;
    }
    if let Some(version) = state.get("faro_version").and_then(Value::as_str) {
        cfg.faro_version = version.to_owned();
    }
    if let Some(period_val) = state.get("rum_log_period") {
        if !period_val.is_null() {
            cfg.log_period = number(period_val, default_period)? as u32;
        }
    }
    if let Some(cond_val) = state.get("rum_custom_condition") {
        cfg.custom_condition = cond_val.as_str().map(str::trim).unwrap_or("").to_owned();
    }
    if let Some(name) = state
        .get("rum_endpoint_name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        cfg.endpoint_name = name.to_owned();
    }
    for (key, target) in [
        ("capture_vitals", &mut cfg.capture_vitals),
        ("capture_performance", &mut cfg.capture_performance),
        ("capture_errors", &mut cfg.capture_errors),
        ("capture_events", &mut cfg.capture_events),
    ] {
        if let Some(flag) = state.get(key).and_then(Value::as_bool) {
            *target = flag;
        }
    }
    Ok(cfg)
}

fn effective_log_fields(config: &Value, rum_enabled: bool) -> Value {
    let mut lf = if config.is_object() {
        config.clone()
    } else {
        json!({})
    };
    expand_log_preset(&mut lf);
    if rum_enabled {
        let existing = lf
            .as_object_mut()
            .expect("object")
            .entry("custom_fields")
            .or_insert_with(|| json!([]));
        if let Some(arr) = existing.as_array_mut() {
            let names: std::collections::BTreeSet<String> = arr
                .iter()
                .filter_map(|f| f["name"].as_str().map(str::to_owned))
                .collect();
            for rf in rum::rum_custom_fields().as_array().into_iter().flatten() {
                if let Some(name) = rf["name"].as_str() {
                    if !names.contains(name) {
                        arr.push(rf.clone());
                    }
                }
            }
        }
    }
    lf
}

pub fn desired_snippets(state: &Value) -> Result<Value, String> {
    reject_future_features(state)?;
    let enabled = state["logging_enabled"] != false;
    let rum = rum_from_state(state)?;
    let empty = json!({});
    let raw_config = state.get("log_fields").unwrap_or(&empty);
    let config = effective_log_fields(raw_config, rum.enabled);
    let enabled_fields = catalog::resolve_enabled_fields(&config);
    let traceparent_enabled =
        enabled && (enabled_fields.contains("trace_id") || enabled_fields.contains("span_id"));
    let cmcd: cmcd::Config = state
        .get("cmcd")
        .map(Deserialize::deserialize)
        .transpose()
        .map_err(|error| error.to_string())?
        .unwrap_or_default();
    let capture = if enabled {
        generate_capture_vcl(&config)?
    } else {
        json!({})
    };
    let shield_pop = match state
        .get("cdn_shield")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw_pop) => {
            if !raw_pop.eq_ignore_ascii_case("none") {
                rum::validate_shield_pop(raw_pop)?;
            }
            raw_pop
        }
        None => state
            .get("fos_region")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(rum::shield_for_region)
            .unwrap_or("iad-va-us"),
    };
    let mut snippets = Vec::new();
    for subroutine in [
        "vcl_recv",
        "vcl_miss",
        "vcl_pass",
        "vcl_fetch",
        "vcl_deliver",
        "vcl_error",
    ] {
        let body = if subroutine == "vcl_recv" {
            let mut restarts_lines = Vec::new();
            if traceparent_enabled {
                restarts_lines.push(r#"  # W3C traceparent (vcl_recv)
  if (req.http.traceparent !~ "^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$" || req.http.traceparent ~ "^00-0{32}-" || req.http.traceparent ~ "-0{16}-") {
    set req.http.traceparent = "00-" + randomstr(32, "0123456789abcdef") + "-" + randomstr(16, "0123456789abcdef") + "-01";
  }"#.to_owned());
            }
            if enabled {
                restarts_lines.push("  # Section 6: Log Field Capture (vcl_recv)".to_owned());
                restarts_lines.push(
                    "  # [security] strip client-supplied internal-routing headers".to_owned(),
                );
                restarts_lines.extend(
                    scrub_statements(&config)
                        .iter()
                        .map(|line| format!("  {line}")),
                );
            } else if rum.enabled {
                restarts_lines.push(
                    "  # [security] strip client-supplied internal-routing headers".to_owned(),
                );
                restarts_lines.extend(
                    scrub_statements(&config)
                        .iter()
                        .map(|line| format!("  {line}")),
                );
                restarts_lines.push("  unset req.http.x-skip-rum-logging;".to_owned());
                restarts_lines.push("  unset req.http.x-rum-req-id;".to_owned());
            }
            if rum.enabled {
                restarts_lines
                    .push("  # Mint a per-request ID for RUM beacons on fresh requests".to_owned());
                restarts_lines.push("  set req.http.x-rum-req-id = randomstr(12);".to_owned());
                restarts_lines.push("  # Section 5: RUM field extraction (vcl_recv)".to_owned());
                restarts_lines.push("  if (req.url.path == \"/rum-beacon\") {".to_owned());
                for line in rum::beacon_field_extraction_vcl().lines() {
                    restarts_lines.push(format!("    {line}"));
                }
                restarts_lines.push("  }".to_owned());
            }
            if enabled {
                restarts_lines.push(String::new());
                if cmcd.enabled {
                    restarts_lines.push(
                        "  # Section 3: CMCD Extraction (vcl_recv) — before field capture"
                            .to_owned(),
                    );
                    let extraction = cmcd::generate_cmcd_vcl(&cmcd)?;
                    restarts_lines.extend(
                        extraction["CMCD Extraction"]
                            .as_str()
                            .unwrap_or("")
                            .lines()
                            .filter(|line| !line.trim().is_empty())
                            .map(|line| format!("  {line}")),
                    );
                }
                restarts_lines.push(
                    "  # Capture edge data for logging before shielding or backend fetch"
                        .to_owned(),
                );
                restarts_lines.extend(
                    capture_statements(&config, &catalog::resolve_enabled_fields(&config))?
                        .iter()
                        .map(|line| format!("  {line}")),
                );
            }
            if rum.enabled {
                restarts_lines.push("  # Section 5: RUM (vcl_recv)".to_owned());
                restarts_lines.push("  if (req.url.path == \"/rum-beacon\") {".to_owned());
                for line in rum::beacon_response_vcl().lines() {
                    if line.trim().is_empty() {
                        restarts_lines.push(String::new());
                    } else {
                        restarts_lines.push(format!("    {line}"));
                    }
                }
                restarts_lines.push("  }".to_owned());
            }
            let mut parts = Vec::new();
            if !restarts_lines.is_empty() {
                parts.push(format!(
                    "if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {{\n{}\n}}",
                    restarts_lines.join("\n")
                ));
            }
            if rum.enabled {
                parts.push(rum::asset_fetch_vcl(shield_pop, Some(&rum.faro_version))?);
            }
            parts.join("\n\n")
        } else {
            let mut parts = Vec::new();
            if traceparent_enabled && (subroutine == "vcl_miss" || subroutine == "vcl_pass") {
                parts.push(
                    r#"# Propagate W3C traceparent
set bereq.http.traceparent = req.http.traceparent;"#
                        .to_owned(),
                );
            }
            if enabled {
                if let Some(section) = capture[subroutine.trim_start_matches("vcl_")].as_str() {
                    if !section.trim().is_empty() {
                        parts.push(format!(
                            "# Section 6: Log Field Capture ({subroutine})\n{section}"
                        ));
                    }
                }
            } else if rum.enabled && matches!(subroutine, "vcl_miss" | "vcl_pass") {
                if let Some(base_scrub) =
                    templates()["base"][subroutine.trim_start_matches("vcl_")].as_str()
                {
                    if !base_scrub.trim().is_empty() {
                        parts.push(base_scrub.trim_end().to_owned());
                    }
                }
            }
            if rum.enabled {
                let scoring_enabled = state
                    .get("scoring")
                    .and_then(|s| s.get("enabled"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                match subroutine {
                    "vcl_miss" => {
                        parts.push(format!(
                            "# Section 5: RUM (vcl_miss)\n{}",
                            rum::sigv4_sign_vcl(Some(&rum.faro_version))?
                        ));
                    }
                    "vcl_fetch" => {
                        parts.push(format!(
                            "# Section 5: RUM (vcl_fetch)\n{}",
                            rum::fetch_caching_vcl(Some(&rum.faro_version))?
                        ));
                    }
                    "vcl_error" => {
                        parts.push(format!(
                            "# Section 5: RUM (vcl_error)\n{}",
                            rum::error_beacon_vcl()
                        ));
                    }
                    "vcl_deliver" => {
                        let mut deliver_parts = Vec::new();
                        if scoring_enabled {
                            deliver_parts.push(rum::deliver_set_cookie_vcl().to_owned());
                        }
                        deliver_parts.push(rum::request_timing_vcl_with_origins(
                            &rum.timing_allow_origins,
                        )?);
                        parts.push(format!(
                            "# Section 5: RUM (vcl_deliver)\n{}",
                            deliver_parts.join("\n\n")
                        ));
                    }
                    _ => {}
                }
            }
            parts.join("\n\n")
        };
        snippets.push(json!({"name": format!("Fastly Log Analytics - {subroutine}"), "priority": 10, "body": body, "subroutine": subroutine}));
    }
    if enabled {
        if let Some(log_body) = capture["log"].as_str().filter(|s| !s.trim().is_empty()) {
            snippets.push(json!({
                "name": "Fastly Log Analytics - vcl_log",
                "priority": 10,
                "body": format!("# Section 6: Log Field Capture (vcl_log)\n{log_body}"),
                "subroutine": "vcl_log"
            }));
        }
    }
    Ok(json!(snippets))
}

pub fn logging_service_snippets(state: &Value) -> Result<Value, String> {
    reject_future_features(state)?;
    if state["logging_enabled"] == false {
        return Ok(json!([]));
    }
    let rum = rum_from_state(state)?;
    let config = effective_log_fields(&state["log_fields"], rum.enabled);
    let capture = generate_capture_vcl(&config)?;
    let mut snippets = Vec::new();
    for (routine, name, priority) in [
        ("recv", "Fastly Log Analysis Capture", 1),
        ("recv_reset", "Fastly Log Analysis Reset Client IP", -100),
        ("miss", "Fastly Log Analysis Miss", 10),
        ("pass", "Fastly Log Analysis Pass", 10),
        ("fetch", "Fastly Log Analysis Origin Fetch", 10),
        ("deliver", "Fastly Log Analysis Origin Deliver", 10),
        ("error", "Fastly Log Analysis Origin Error", 10),
        ("log", "Fastly Log Analysis Log", 10),
    ] {
        if let Some(body) = capture.get(routine) {
            snippets.push(json!({"name":name, "priority":priority, "body":body,
                "subroutine":format!("vcl_{}", if routine == "recv_reset" { "recv" } else { routine })}));
        }
    }
    Ok(json!(snippets))
}

fn reject_future_features(_state: &Value) -> Result<(), String> {
    Ok(())
}

pub fn desired_logging_endpoints(state: &Value) -> Result<Value, String> {
    reject_future_features(state)?;
    let logging_enabled = state["logging_enabled"] != false;
    let rum = rum_from_state(state)?;
    let codec = state["compression_codec"]
        .as_str()
        .or_else(|| state["log_fields"]["compression_codec"].as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("zstd");
    let array_wire = state["wire_format"].as_str() == Some("array")
        || state["log_fields"]["wire_format"].as_str() == Some("array");
    let mut endpoints = Vec::new();
    if logging_enabled {
        let period = number(&state["log_period"], DEFAULT_LOG_PERIOD)?;
        if !(1..=3600).contains(&period) {
            return Err("log_period must be in range [1, 3600]".into());
        }
        let period = period.max(MIN_LOG_PERIOD);
        let mut request_log_fields = effective_log_fields(&state["log_fields"], false);
        if array_wire {
            if let Some(obj) = request_log_fields.as_object_mut() {
                obj.insert("wire_format".into(), "array".into());
            }
        }
        if rum.enabled {
            if let Some(arr) = request_log_fields
                .as_object_mut()
                .and_then(|obj| obj.get_mut("custom_fields"))
                .and_then(Value::as_array_mut)
            {
                if array_wire {
                    for f in arr.iter_mut() {
                        if f["name"]
                            .as_str()
                            .is_some_and(|name| rum::RUM_FIELD_NAMES.contains(&name))
                        {
                            if let Some(obj) = f.as_object_mut() {
                                obj.insert("enabled".into(), Value::Bool(false));
                            }
                        }
                    }
                    arr.retain(|f| f["committed"] == true || f["enabled"] != false);
                } else {
                    arr.retain(|f| {
                        f["name"]
                            .as_str()
                            .is_none_or(|name| !rum::RUM_FIELD_NAMES.contains(&name))
                    });
                }
            }
        }
        let sample_rate = number(&state["sample_rate"], 100)?;
        let ipw_sampling =
            state["ipw_sampling"] == true || state["provisioning"]["ipw_sampling"] == true;
        if ipw_sampling && (1..100).contains(&sample_rate) {
            if let Some(obj) = request_log_fields.as_object_mut() {
                obj.insert("ipw_sampling".into(), Value::Bool(true));
                obj.insert("sample_rate".into(), json!(sample_rate));
            }
        }
        let known_unsampled_condition =
            sample_rate == 100 && text(state, "custom_condition", "").trim().is_empty();
        let request_format = if array_wire && known_unsampled_condition {
            generate_compact_log_format_with_capture(&request_log_fields, true)?
        } else {
            generate_log_format(&request_log_fields)?
        };
        let ep = json!({
            "name":text(state,"logging_endpoint_name","Fastly Log Analytics"), "type":"s3",
            "path":"raw/request/year=%Y/month=%m/day=%d/hour=%H/minute=%M/",
            "period":period, "response_condition":"log_analytics_condition",
            "format":request_format,
            "placement":null, "response_object_name":"",
            "compression_codec":codec
        });
        endpoints.push(ep);
    }
    if rum.enabled {
        if !(1..=3600).contains(&rum.log_period) {
            return Err("rum_log_period must be in range [1, 3600]".into());
        }
        let rum_format = if array_wire {
            rum::generate_compact_rum_log_format()?
        } else {
            rum::generate_rum_log_format()?
        };
        let ep = json!({
            "name": rum.endpoint_name,
            "type": "s3",
            "path": "raw/rum/year=%Y/month=%m/day=%d/hour=%H/minute=%M/",
            "period": rum.log_period.max(MIN_LOG_PERIOD as u32),
            "response_condition": "rum_log_condition",
            "format": rum_format,
            "placement": null,
            "response_object_name": "",
            "compression_codec": codec
        });
        endpoints.push(ep);
    }
    Ok(json!(endpoints))
}

/// Body for Fastly's native Object Storage endpoint (`logging/fos`): Fastly mints
/// and holds a bucket-scoped write key itself, so no domain or credentials are sent.
pub fn fos_logging_endpoint_body(endpoint: &Value, bucket: &str, region: &str) -> Value {
    let codec = endpoint["compression_codec"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("zstd");
    let mut body = json!({
        "name": endpoint["name"],
        "path": endpoint["path"],
        "period": endpoint["period"],
        "format": endpoint["format"],
        "placement": endpoint["placement"],
        "format_version": 2,
        "compression_codec": codec,
        "bucket_name": bucket,
        "region": region,
    });
    if endpoint["response_condition"]
        .as_str()
        .is_some_and(|s| !s.is_empty())
    {
        body["response_condition"] = endpoint["response_condition"].clone();
    }
    body
}

pub fn desired_conditions(state: &Value) -> Result<Value, String> {
    reject_future_features(state)?;
    let logging_enabled = state["logging_enabled"] != false;
    let rum = rum_from_state(state)?;
    let mut conditions = Vec::new();
    if logging_enabled {
        let sample_rate = number(&state["sample_rate"], 100)?;
        if !(1..=100).contains(&sample_rate) {
            return Err("sample_rate must be in range [1, 100]".into());
        }
        let mut parts = vec!["!segmented_caching.is_inner_req".to_owned()];
        if rum.enabled {
            parts.push("req.url.path != \"/rum-beacon\"".into());
        }
        if state["edge_only"] == true {
            parts.push("fastly.ff.visits_this_service == 0".into());
        }
        let ipw_sampling =
            state["ipw_sampling"] == true || state["provisioning"]["ipw_sampling"] == true;
        if sample_rate < 100 {
            if ipw_sampling {
                let bps = sample_rate * 100;
                let tier1_inner = &IPW_TIER1_VCL_CONDITION[1..IPW_TIER1_VCL_CONDITION.len() - 1];
                parts.push(format!(
                    "({tier1_inner} || randombool_seeded({bps}, 10000, std.strtol(substr(digest.hash_xxh64(client.ip), 0, 8), 16)))"
                ));
            } else {
                parts.push(format!("randombool({sample_rate}, 100)"));
            }
        }
        let condition = text(state, "custom_condition", "").trim();
        if !condition.is_empty() {
            validate_vcl_condition(condition)?;
            parts.push(format!("({condition})"));
        }
        conditions.push(
            json!({"name":"log_analytics_condition", "statement":parts.join(" && "), "type":"RESPONSE"}),
        );
    }
    if rum.enabled {
        let rum_statement = rum::build_rum_log_condition(&rum.custom_condition)?;
        conditions.push(json!({
            "name": "rum_log_condition",
            "statement": rum_statement,
            "type": "RESPONSE"
        }));
        conditions.push(json!({
            "name": "fastly_log_analytics_false",
            "statement": "false",
            "type": "REQUEST"
        }));
    }
    Ok(json!(conditions))
}

fn header_names(vcl: &str, prefix: &str) -> std::collections::BTreeSet<String> {
    let vcl = vcl.to_ascii_lowercase();
    vcl.match_indices(prefix)
        .map(|(at, _)| {
            vcl[at + prefix.len()..]
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':' | '.'))
                .collect::<String>()
        })
        .filter(|name| !name.is_empty())
        .collect()
}

/// The enabled log fields that read a request header Cloud's own capture VCL would set but
/// none of `existing_vcl` (another install's snippet bodies) sets, so attach mode logs them
/// blank or from a fallback.
pub fn uncaptured_fields(state: &Value, existing_vcl: &[&str]) -> Result<Vec<String>, String> {
    let ours: std::collections::BTreeSet<String> = desired_snippets(state)?
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|snippet| header_names(snippet["body"].as_str().unwrap_or(""), "set req.http."))
        .collect();
    let theirs: std::collections::BTreeSet<String> = existing_vcl
        .iter()
        .flat_map(|vcl| header_names(vcl, "set req.http."))
        .collect();
    let empty = json!({});
    let config = effective_log_fields(state.get("log_fields").unwrap_or(&empty), false);
    let enabled = catalog::resolve_enabled_fields(&config);
    let mut reads: Vec<(String, String)> = catalog::data()["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|field| enabled.contains(text(field, "id", "")))
        .filter_map(|field| {
            catalog::logged_vcl(field).map(|vcl| (text(field, "id", "").to_owned(), vcl.to_owned()))
        })
        .collect();
    for field in custom_fields(&config) {
        let name = text(&field, "name", "").to_owned();
        let expression = match text(&field, "collection_stage", "edge") {
            "deliver" => text(&field, "vcl_log_expression", "").to_owned(),
            "origin" => format!("req.http.x-fos-origin-data:{name}"),
            _ => format!("req.http.x-fos-edge-data:{name}"),
        };
        reads.push((name, expression));
    }
    Ok(reads
        .into_iter()
        .filter(|(_, vcl)| {
            header_names(vcl, "req.http.").iter().any(|header| {
                (ours.contains(header) || header.starts_with("x-edge-score:"))
                    && !theirs.contains(header)
            })
        })
        .map(|(name, _)| name)
        .collect())
}

#[cfg(test)]
mod edge_capture_tests {
    use super::*;

    fn borrowed_matches_owned<T: serde::de::DeserializeOwned + serde::Serialize>(value: &Value) {
        let owned = serde_json::from_value::<T>(value.clone())
            .map(|t| serde_json::to_value(t).unwrap())
            .map_err(|e| e.to_string());
        let borrowed = T::deserialize(value)
            .map(|t| serde_json::to_value(t).unwrap())
            .map_err(|e| e.to_string());
        assert_eq!(borrowed, owned, "{value}");
    }

    #[test]
    fn rum_and_cmcd_configs_decode_the_same_from_borrowed_state() {
        for value in [
            json!({}),
            json!({"enabled": true, "log_period": 30, "custom_condition": "req.url ~ \"x\""}),
            json!({"enabled": "yes"}),
            json!({"log_period": -1}),
            json!({"unknown_field": 1}),
            json!([true]),
        ] {
            borrowed_matches_owned::<rum::Config>(&value);
        }
        for value in [
            json!({}),
            json!({"enabled": true, "version": 2}),
            json!({"version": 3}),
            json!({"version": "2"}),
            json!({"enabled": null}),
            json!(7),
        ] {
            borrowed_matches_owned::<cmcd::Config>(&value);
        }
    }

    fn aliased_bounded_fields() -> Vec<Value> {
        let mut fields = catalog::data()["fields"].as_array().unwrap().clone();
        let field = fields
            .iter_mut()
            .find(|field| field["id"] == "server_region")
            .unwrap();
        field["edge_http_header"] = json!("X-Region");
        field["default_limit"] = json!(60);
        fields
    }

    #[test]
    fn settings_empty_groups_do_not_expand_in_either_wire_format() {
        for wire in ["object", "array"] {
            for rate in [100, 10] {
                let endpoint = |fields: Value| {
                    desired_logging_endpoints(&json!({
                        "log_fields":fields, "wire_format":wire, "sample_rate":rate
                    }))
                    .unwrap()[0]["format"]
                        .clone()
                };
                assert_eq!(
                    endpoint(json!({"groups":[]})),
                    endpoint(json!({"preset":"minimal"}))
                );
                assert_eq!(endpoint(json!({})), endpoint(json!({"preset":"standard"})));
                assert_ne!(endpoint(json!({"groups":[]})), endpoint(json!({})));
            }
        }
    }

    #[test]
    fn both_wire_formats_read_the_declared_capture_alias() {
        let fields = aliased_bounded_fields();
        for wire_format in ["object", "array"] {
            let config = json!({
                "groups": [],
                "field_overrides": {"server_region": true},
                "field_limits": {"server_region": 18},
                "wire_format": wire_format,
            });
            let format = generate_log_format_for_fields(&config, &fields).unwrap();
            assert!(format.contains("req.http.x-fos-edge-data:srv_region"));
            assert!(!format.contains("req.http.x-fos-edge-data:server_region"));
            assert!(format.contains("req.http.X-Region), 0, 3)"));
            assert!(format.len() <= catalog::LOG_FORMAT_MAX_BYTES);
        }
    }

    #[test]
    fn full_se_demo_with_all_optional_fields_fits_under_11800_bytes() {
        let mut custom = Vec::new();
        for f in serde_json::from_str::<Value>(include_str!("cmcd.json")).unwrap()["fields"]
            .as_array()
            .unwrap()
        {
            custom.push(f.clone());
        }
        for f in catalog::data()["scoring_fields"].as_array().unwrap() {
            custom.push(f.clone());
        }
        let config_fields = json!({
            "groups": ["A","B","C","D","E","F","G","H","I","J","K","L","M"],
            "field_overrides": {
                "tls_cipher": true,
                "content_type": true,
                "fastly_error": true,
                "resp_vary": true,
                "cc_flags": true,
                "ddos_detected": true,
                "req_is_range": true,
                "vcl_generation": true,
            },
            "custom_fields": custom,
        });
        for wire_format in ["object", "array"] {
            let mut cfg = config_fields.clone();
            cfg["wire_format"] = json!(wire_format);
            let fmt = generate_log_format(&cfg).unwrap();
            assert!(
                fmt.len() < 11_800,
                "{wire_format} format is {} B (expected < 11800 B)",
                fmt.len()
            );
        }
        let capture = generate_capture_vcl(&config_fields).unwrap();
        let log_body = capture["log"].as_str().unwrap();
        assert!(log_body.contains("set req.http.x-fla-log:wr = "));
        assert!(log_body.contains("set req.http.x-fla-log:wm = "));
        assert!(log_body.contains("set req.http.x-fla-log:rt = "));
        assert!(capture["recv"]
            .as_str()
            .unwrap()
            .contains("unset req.http.x-fla-log;"));
        assert!(catalog::get_required_edge_headers(&config_fields).contains("retrans"));
    }

    #[test]
    fn capture_limit_lookup_uses_the_declared_capture_alias() {
        let fields = aliased_bounded_fields();
        let config = json!({
            "groups": [],
            "field_overrides": {"server_region": true},
            "field_limits": {"server_region": 18},
        });
        let resolved = catalog::resolve_enabled_fields(&config);
        let mut edge_mapping = templates()["edge_mapping"].clone();
        edge_mapping["srv_region"] = json!("req.http.X-Region");
        let statements =
            capture_statements_for_fields(&config, &resolved, &fields, &edge_mapping).unwrap();
        assert!(statements.contains(
            &"set req.http.x-fos-edge-data:srv_region = substr(req.http.X-Region, 0, 18);"
                .to_owned()
        ));
    }

    #[test]
    fn url_scrub_joins_params_with_filtersep_in_both_wire_formats() {
        let config = json!({
            "field_overrides": {"url": true},
            "pii_query_params": {"email": "scrub", "token": "scrub", "sid": "hmac"},
        });
        for format in [
            generate_log_format(&config).unwrap(),
            generate_compact_log_format(&config).unwrap(),
        ] {
            assert!(
                format.contains(
                    r#"querystring.filter(req.url, "email" + querystring.filtersep() + "token")"#
                ),
                "{format}"
            );
            assert!(!format.contains(r#"+ "&" +"#), "{format}");
            assert!(format.contains(r#"regsuball("#), "{format}");
        }
    }
}
