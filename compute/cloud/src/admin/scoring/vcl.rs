use super::config::{
    default_asset_ext_regex, default_enforce_status_code, enforce_status_code_range,
};
use crate::admin::Error;
use serde_json::{json, Value};

pub const SCORING_BACKEND_API_NAME: &str = "session_scorer";
pub const SCORING_BACKEND_VCL_NAME: &str = "F_session_scorer";
pub const SCORING_RECV_NAME: &str = "Session Scoring - Recv";
pub const SCORING_PASS_NAME: &str = "Session Scoring - Pass";
pub const SCORING_FETCH_NAME: &str = "Session Scoring - Fetch";
pub const SCORING_DELIVER_NAME: &str = "Session Scoring - Deliver";
pub const SCORING_MISS_NAME: &str = "Session Scoring - Miss";
pub const SCORING_ENFORCE_NAME: &str = "Session Scoring - Enforce";
pub const SCORING_SNIPPET_PRIORITY: i64 = 100;
pub const REQUEST_SECRET_PLACEHOLDER: &str = "__FLA_SCORING_REQUEST_SECRET__";

pub fn scoring_snippet_names() -> [&'static str; 6] {
    [
        SCORING_RECV_NAME,
        SCORING_PASS_NAME,
        SCORING_FETCH_NAME,
        SCORING_DELIVER_NAME,
        SCORING_MISS_NAME,
        SCORING_ENFORCE_NAME,
    ]
}

pub fn is_scoring_snippet_name(name: &str) -> bool {
    scoring_snippet_names().contains(&name)
}

pub fn resolve_exclude_url_regex(override_val: Option<&str>) -> String {
    match override_val.map(str::trim).filter(|s| !s.is_empty()) {
        Some(v) => v.to_owned(),
        None => default_asset_ext_regex().to_owned(),
    }
}

fn contains_vcl_percent_null(s: &str) -> bool {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 < bytes.len() && bytes[i + 1] == b'0' && bytes[i + 2] == b'0' {
                return true;
            }
            if i + 5 < bytes.len()
                && matches!(bytes[i + 1], b'u' | b'U')
                && &bytes[i + 2..i + 6] == b"0000"
            {
                return true;
            }
            if i + 3 < bytes.len() && matches!(bytes[i + 1], b'u' | b'U') && bytes[i + 2] == b'{' {
                let mut j = i + 3;
                while j < bytes.len() && bytes[j] == b'0' {
                    j += 1;
                }
                if j > i + 3 && j < bytes.len() && bytes[j] == b'}' {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

pub fn validate_exclude_url_regex(raw: &str) -> Result<String, &'static str> {
    if raw.contains(['\n', '\r'])
        || raw
            .chars()
            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
    {
        return Err("exclude_regex_unsafe_chars");
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if trimmed.len() > 4096 {
        return Err("exclude_regex_too_long");
    }
    if trimmed.chars().any(|c| {
        c.is_control() || matches!(c, '"' | '\n' | '\r' | '{' | '}' | '\u{2028}' | '\u{2029}')
    }) || contains_vcl_percent_null(trimmed)
    {
        return Err("exclude_regex_unsafe_chars");
    }
    // Check balanced parentheses and brackets as a fast regex sanity guard.
    let mut paren_depth: i32 = 0;
    let mut bracket_depth: i32 = 0;
    let mut escaped = false;
    for ch in trimmed.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' => escaped = true,
            '[' => bracket_depth += 1,
            ']' if bracket_depth > 0 => bracket_depth -= 1,
            '(' if bracket_depth == 0 => paren_depth += 1,
            ')' if bracket_depth == 0 => {
                paren_depth -= 1;
                if paren_depth < 0 {
                    return Err("exclude_regex_unbalanced_parens");
                }
            }
            _ => {}
        }
    }
    if escaped || paren_depth != 0 || bracket_depth != 0 {
        return Err("exclude_regex_invalid_syntax");
    }
    Ok(trimmed.to_owned())
}

pub fn resolve_enforce_status_code(code: Option<u16>) -> u16 {
    match code {
        Some(c) if enforce_status_code_range().contains(&c) => c,
        _ => default_enforce_status_code(),
    }
}

fn enforce_reason_phrase(code: u16) -> &'static str {
    match code {
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Blocked",
    }
}

pub fn validate_vcl_literal(value: &str, allow_backslash: bool) -> Result<(), Error> {
    if value.chars().any(|c| {
        c.is_control()
            || matches!(c, '"' | '\n' | '\r' | '{' | '}' | '\u{2028}' | '\u{2029}')
            || (!allow_backslash && c == '\\')
    }) || contains_vcl_percent_null(value)
    {
        return Err(Error::new(400, "invalid_vcl_literal"));
    }
    Ok(())
}

pub fn recv_snippet(exclude_url_regex: Option<&str>) -> Result<String, Error> {
    let effective = resolve_exclude_url_regex(exclude_url_regex);
    validate_vcl_literal(&effective, true)?;
    Ok(format!(
        r#"# Session Scoring: client-edge header scrub (anti-spoofing).
if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {{
  unset req.http.X-Edge-Scoring-Pass;
  unset req.http.X-Edge-Score;
  unset req.http.X-Edge-Score-Reason;
  unset req.http.X-Edge-Score-Enforce;
  unset req.http.X-Edge-Sid;
  unset req.http.X-Edge-Score-Set-Cookie;
  unset req.http.X-Edge-Prev-Anchor;
  unset req.http.x-sigsci-skip-inspection-once;
}}

if (fastly.ff.visits_this_service == 0 && req.restarts == 0 && req.method != "OPTIONS" && req.method != "HEAD" && req.http.X-Edge-Scoring-Pass != "1" && !fastly.ddos_detected && std.tolower(req.url) !~ "{effective}") {{
  set req.backend = {SCORING_BACKEND_VCL_NAME};
  set req.http.x-sigsci-skip-inspection-once = "true";
  set req.http.X-Edge-Scoring-Pass = "1";
  set req.http.x-edge-score-t0 = time.elapsed.usec;
  return(pass);
}}

if (req.restarts == 1 && req.http.x-edge-score) {{
  set var.fastly_req_do_shield = true;
}}
if (req.restarts == 1) {{
  unset req.http.x-sigsci-skip-inspection-once;
}}"#
    ))
}

pub fn pass_snippet(logging_service_id: &str, request_secret: &str) -> Result<String, Error> {
    validate_vcl_literal(logging_service_id, false)?;
    validate_vcl_literal(request_secret, false)?;
    Ok(format!(
        r#"# Session Scoring: inject auth + service-id on the scorer sub-fetch.
if (req.backend == {SCORING_BACKEND_VCL_NAME}) {{
  set bereq.method = "GET";
  set bereq.http.X-Edge-Service-Id = "{logging_service_id}";
  set bereq.http.X-Edge-Scorer-Auth = "{request_secret}";
  unset bereq.http.X-Edge-Scoring-Pass;
  declare local var.scorer_state_cookie STRING;
  declare local var.scorer_ess_cookie STRING;
  set var.scorer_state_cookie = subfield(req.http.Cookie, "X-Session-State-v3", ";");
  set var.scorer_ess_cookie = subfield(req.http.Cookie, "_ess", ";");
  unset bereq.http.Cookie;
  if (var.scorer_state_cookie != "" && var.scorer_ess_cookie != "") {{
    set bereq.http.Cookie = "X-Session-State-v3=" + var.scorer_state_cookie + "; _ess=" + var.scorer_ess_cookie;
  }} else if (var.scorer_state_cookie != "") {{
    set bereq.http.Cookie = "X-Session-State-v3=" + var.scorer_state_cookie;
  }} else if (var.scorer_ess_cookie != "") {{
    set bereq.http.Cookie = "_ess=" + var.scorer_ess_cookie;
  }}
}}
unset bereq.http.x-edge-score;"#
    ))
}

pub fn fetch_snippet() -> String {
    format!(
        r#"# Session Scoring: skip cache handling for the scorer sub-fetch.
if (req.backend == {SCORING_BACKEND_VCL_NAME}) {{
  return(deliver);
}}"#
    )
}

pub fn deliver_snippet() -> &'static str {
    r#"# Session Scoring: pass-1 stash + naked restart; pass-2 emit cookie.
if (req.http.X-Edge-Scoring-Pass == "1") {
  unset req.http.X-Edge-Scoring-Pass;
  if (req.http.x-edge-score-t0 != "") {
    declare local var.rtt INTEGER;
    set var.rtt = std.atoi(time.elapsed.usec);
    set var.rtt -= std.atoi(req.http.x-edge-score-t0);
    set req.http.x-edge-score:rtt = "" + var.rtt;
  }
  if (resp.status == 200) {
    set req.http.x-edge-score:score = resp.http.x-edge-score;
    set req.http.x-edge-score:l1 = resp.http.x-edge-score-l1;
    set req.http.x-edge-score:l2 = resp.http.x-edge-score-l2;
    set req.http.x-edge-score:compliance = resp.http.X-Edge-Cookie-Compliance;
    set req.http.x-edge-score:reason = resp.http.x-edge-score-reason;
    set req.http.x-edge-score:sid = resp.http.x-edge-sid;
    set req.http.x-edge-score:enforce = resp.http.x-edge-score-enforce;
    set req.http.x-edge-score:exec = resp.http.x-edge-score-exec-us;
    set req.http.x-edge-score:matrix = resp.http.X-Edge-Matrix-Version;
  } else {
    set req.http.x-edge-score:score = "0";
    set req.http.x-edge-score:l1 = "0";
    set req.http.x-edge-score:l2 = "0";
    set req.http.x-edge-score:compliance = "unknown";
    set req.http.x-edge-score:reason = "compute-unavailable-" + resp.status;
  }
  set req.http.x-edge-score:set-cookie = resp.http.Set-Cookie;
  unset resp.http.x-edge-score;
  unset resp.http.x-edge-score-l1;
  unset resp.http.x-edge-score-l2;
  unset resp.http.x-edge-score-reason;
  unset resp.http.x-edge-sid;
  unset resp.http.X-Edge-Cookie-Compliance;
  unset resp.http.X-Edge-Matrix-Version;
  unset resp.http.x-edge-score-enforce;
  unset resp.http.x-edge-score-exec-us;
  restart;
}

if (fastly.ff.visits_this_service == 0 && req.http.x-edge-score:set-cookie != "") {
  add resp.http.Set-Cookie = req.http.x-edge-score:set-cookie;
}"#
}

pub fn miss_snippet() -> &'static str {
    r#"# Session Scoring: strip internal scoring headers before forwarding to origin.
if (req.backend.is_origin) {
  unset bereq.http.x-edge-score;
  unset bereq.http.X-Edge-Scoring-Pass;
}"#
}

pub fn enforce_snippet(status_code: Option<u16>) -> String {
    let code = resolve_enforce_status_code(status_code);
    let reason = enforce_reason_phrase(code);
    format!(
        r#"# Session Scoring: enforce committed threshold by erroring flagged requests.
if (fastly.ff.visits_this_service == 0 && req.restarts == 1 && req.http.x-edge-score:enforce == "1") {{
  error {code} "{reason}";
}}"#
    )
}

pub fn desired_scoring_snippets(
    logging_service_id: &str,
    request_secret: &str,
    exclude_url_regex: Option<&str>,
    enforce_status_code: Option<u16>,
) -> Result<Vec<Value>, Error> {
    Ok(vec![
        json!({"name": SCORING_RECV_NAME, "subroutine": "vcl_recv", "priority": SCORING_SNIPPET_PRIORITY, "body": recv_snippet(exclude_url_regex)?}),
        json!({"name": SCORING_PASS_NAME, "subroutine": "vcl_pass", "priority": SCORING_SNIPPET_PRIORITY, "body": pass_snippet(logging_service_id, request_secret)?}),
        json!({"name": SCORING_FETCH_NAME, "subroutine": "vcl_fetch", "priority": SCORING_SNIPPET_PRIORITY, "body": fetch_snippet()}),
        json!({"name": SCORING_DELIVER_NAME, "subroutine": "vcl_deliver", "priority": SCORING_SNIPPET_PRIORITY, "body": deliver_snippet()}),
        json!({"name": SCORING_MISS_NAME, "subroutine": "vcl_miss", "priority": SCORING_SNIPPET_PRIORITY, "body": miss_snippet()}),
        json!({"name": SCORING_ENFORCE_NAME, "subroutine": "vcl_recv", "priority": SCORING_SNIPPET_PRIORITY, "body": enforce_snippet(enforce_status_code)}),
    ])
}

pub fn valid_scoring_domain(domain: &str) -> bool {
    if domain.len() > 253 {
        return false;
    }
    let Some(label) = domain.strip_suffix(".edgecompute.app") else {
        return false;
    };
    let bytes = label.as_bytes();
    (2..=63).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && (bytes[bytes.len() - 1].is_ascii_lowercase() || bytes[bytes.len() - 1].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

pub fn checked_scoring_backend(scoring_domain: &str) -> Result<Value, Error> {
    if !valid_scoring_domain(scoring_domain) {
        return Err(Error::new(400, "invalid_scoring_domain"));
    }
    Ok(desired_scoring_backend(scoring_domain))
}

pub fn desired_scoring_backend(scoring_domain: &str) -> Value {
    json!({
        "name": SCORING_BACKEND_API_NAME,
        "address": scoring_domain,
        "port": 443,
        "use_ssl": true,
        "ssl_check_cert": true,
        "ssl_cert_hostname": scoring_domain,
        "ssl_sni_hostname": scoring_domain,
        "override_host": scoring_domain,
        "connect_timeout": 100,
        "first_byte_timeout": 100,
        "between_bytes_timeout": 200,
        "auto_loadbalance": false,
        "prefer_ipv6": false,
        "shield": "",
        "request_condition": "fastly_log_analytics_false",
    })
}

pub fn scorer_vcl_fingerprint(
    logging_service_id: &str,
    exclude_url_regex: Option<&str>,
    enforce_status_code: Option<u16>,
) -> String {
    let snippets = serde_json::json!({
        SCORING_RECV_NAME: recv_snippet(exclude_url_regex).unwrap_or_default(),
        SCORING_PASS_NAME: pass_snippet(logging_service_id, "drift-fingerprint").unwrap_or_default(),
        SCORING_FETCH_NAME: fetch_snippet(),
        SCORING_DELIVER_NAME: deliver_snippet(),
        SCORING_MISS_NAME: miss_snippet(),
        SCORING_ENFORCE_NAME: enforce_snippet(enforce_status_code),
    });
    compute_common::crypto::sha256_hex(snippets.to_string().as_bytes())
}
