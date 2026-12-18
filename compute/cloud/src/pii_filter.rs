//! Canonicalization and detection for PII-bearing saved-view filters and URLs.

use serde_json::Value;

pub(crate) const MAX_FILTERS_BYTES: usize = 32 * 1024;
pub(crate) const MAX_FIELD_CHARS: usize = 200;

pub const PII_FILTER_KEYS: &[&str] = &[
    "ip",
    "client_ip",
    "c_ip",
    "ip_address",
    "remote_addr",
    "oip",
    "x-forwarded-for",
    "x_forwarded_for",
    "true-client-ip",
    "true_client_ip",
    "fastly-client-ip",
    "fastly_client_ip",
    "cookie_session",
    "cid",
    "client_id",
    "edge_sid",
    "sid",
    "session_id",
];

const PII_NONWORD_KEYS: &[&str] = &[
    "ip",
    "clientip",
    "cip",
    "ipaddress",
    "remoteaddr",
    "oip",
    "xforwardedfor",
    "trueclientip",
    "fastlyclientip",
    "cookiesession",
    "cid",
    "clientid",
    "edgesid",
    "sid",
    "sessionid",
];

fn is_pii_ws_or_ctrl(ch: char) -> bool {
    let u = ch as u32;
    u <= 0x1f
        || u == 0x20
        || u == 0x7f
        || u == 0x0085
        || u == 0x00a0
        || u == 0x1680
        || u == 0x180e
        || (0x2000..=0x200d).contains(&u)
        || matches!(
            u,
            0x2028 | 0x2029 | 0x202f | 0x205f | 0x2060 | 0x3000 | 0xfeff
        )
        || ch.is_whitespace()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_pii_url_bytes_once(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

fn decode_pii_url_twice(s: &str) -> String {
    if !s.contains('%') {
        return s.to_owned();
    }
    let first = decode_pii_url_bytes_once(s.as_bytes());
    let decoded = if first.contains(&b'%') {
        decode_pii_url_bytes_once(&first)
    } else {
        first
    };
    String::from_utf8_lossy(&decoded).into_owned()
}

fn normalize_pii_unicode(s: &str) -> String {
    if s.is_ascii() {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\u{0130}' => out.push('I'),
            '\u{0307}' => {}
            '\u{212a}' => out.push('K'),
            _ => out.push(ch),
        }
    }
    out
}

fn normalize_ipv4_ipv6_casing(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut pre = String::with_capacity(s.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if i + 3 < bytes.len()
            && bytes[i] == b'I'
            && bytes[i + 1] == b'P'
            && matches!(bytes[i + 2], b'v' | b'V')
            && matches!(bytes[i + 3], b'4' | b'6')
        {
            pre.push_str("Ipv");
            pre.push(bytes[i + 3] as char);
            i += 4;
        } else {
            let ch = s[i..].chars().next().unwrap();
            pre.push(ch);
            i += ch.len_utf8();
        }
    }
    pre
}

fn camel_to_snake_lower(s: &str) -> String {
    let pre = normalize_ipv4_ipv6_casing(s);
    let chars: Vec<char> = pre.chars().collect();
    let mut out = String::with_capacity(pre.len() + 8);
    for idx in 0..chars.len() {
        let cur = chars[idx];
        if idx > 0 {
            let prev = chars[idx - 1];
            let next_is_lower = chars.get(idx + 1).is_some_and(char::is_ascii_lowercase);
            let split_1 =
                (prev.is_ascii_lowercase() || prev.is_ascii_digit()) && cur.is_ascii_uppercase();
            let split_2 = prev.is_ascii_uppercase() && cur.is_ascii_uppercase() && next_is_lower;
            if split_1 || split_2 {
                out.push('_');
            }
        }
        out.push(cur.to_ascii_lowercase());
    }
    out
}

/// O(N) iterative bracket stripping matching `console_access.py::_strip_pii_brackets`.
fn strip_pii_brackets(s: &str) -> String {
    if !s.contains('[') {
        return s.to_owned();
    }
    let mut stack: Vec<String> = vec![String::with_capacity(s.len())];
    for ch in s.chars() {
        match ch {
            '[' => stack.push(String::from("[")),
            ']' => {
                if stack.len() > 1 {
                    stack.pop();
                } else {
                    stack[0].push(']');
                }
            }
            _ => stack.last_mut().unwrap().push(ch),
        }
    }
    stack.concat()
}

fn normalize_pii_ipv(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if i + 4 < bytes.len()
            && (bytes[i].is_ascii_lowercase() || bytes[i] == b'_')
            && &bytes[i + 1..i + 4] == b"ipv"
            && matches!(bytes[i + 4], b'4' | b'6')
            && (i + 5 == bytes.len() || bytes[i + 5] == b'_')
        {
            out.push(bytes[i] as char);
            out.push_str("ip_");
            i += if i + 5 < bytes.len() && bytes[i + 5] == b'_' {
                6
            } else {
                5
            };
        } else {
            out.push(bytes[i] as char);
            i += 1;
        }
    }
    out.trim_matches('_').to_owned()
}

fn strip_pii_affix_prefixes(mut s: &str) -> &str {
    const PREFIXES: &[&str] = &[
        "x_filter_",
        "xfilter_",
        "filter_",
        "_cf_",
        "cf_",
        "request_http_",
        "response_http_",
        "req_http_",
        "resp_http_",
        "bereq_http_",
        "beresp_http_",
        "obj_http_",
        "http_",
        "request_",
        "response_",
        "req_",
        "resp_",
        "headers_",
        "header_",
        "original_",
        "orig_",
        "raw_",
    ];
    loop {
        let mut changed = false;
        for prefix in PREFIXES {
            if let Some(rest) = s.strip_prefix(prefix) {
                s = rest;
                changed = true;
                break;
            }
        }
        if !changed {
            return s.trim_matches('_');
        }
    }
}

fn strip_pii_suffixes(mut s: &str) -> &str {
    loop {
        let before = s;
        if let Some(rest) = s.strip_suffix("_hash") {
            s = rest;
        } else if let Some(rest) = s.strip_suffix("_addr") {
            s = rest;
        } else {
            let trimmed_digits = s.trim_end_matches(|c: char| c.is_ascii_digit());
            if trimmed_digits.len() < s.len() {
                if let Some(rest) = trimmed_digits.strip_suffix("_v") {
                    s = rest;
                } else {
                    s = trimmed_digits.strip_suffix('_').unwrap_or(trimmed_digits);
                }
            }
        }
        if s == before {
            return s.trim_matches('_');
        }
    }
}

fn catalog_nonword_pii_keys() -> &'static [String] {
    static NONWORD: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    NONWORD
        .get_or_init(|| {
            crate::catalog::data()["pii_filter_keys"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str())
                .map(|s| s.chars().filter(|&c| c != '_').collect::<String>())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .as_slice()
}

fn catalog_has_pii_key(key: &str) -> bool {
    crate::catalog::data()["pii_filter_keys"]
        .as_array()
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(key)))
}

pub(crate) fn is_pii_key_name(key: &str) -> bool {
    PII_FILTER_KEYS.contains(&key) || catalog_has_pii_key(key)
}

fn matches_pii_canon(cand: &str) -> bool {
    if cand.is_empty() {
        return false;
    }
    if PII_FILTER_KEYS.contains(&cand) || catalog_has_pii_key(cand) {
        return true;
    }
    let no_under: String = cand.chars().filter(|&c| c != '_').collect();
    !no_under.is_empty()
        && (PII_NONWORD_KEYS.contains(&no_under.as_str())
            || catalog_has_pii_key(&no_under)
            || catalog_nonword_pii_keys().iter().any(|k| k == &no_under))
}

fn segment_is_pii(seg: &str) -> bool {
    if seg.is_empty() {
        return false;
    }
    if PII_FILTER_KEYS.contains(&seg) || catalog_has_pii_key(seg) {
        return true;
    }
    let mut canon = String::with_capacity(seg.len());
    let mut prev_sep = false;
    let mut nw_under = String::with_capacity(seg.len());
    for ch in seg.chars() {
        let c = ch.to_ascii_lowercase();
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            canon.push(c);
            nw_under.push(c);
            prev_sep = false;
        } else {
            if c == '_' {
                nw_under.push('_');
            }
            if !prev_sep && !canon.is_empty() {
                canon.push('_');
                prev_sep = true;
            }
        }
    }
    let canon = canon.trim_matches('_');
    if canon.is_empty() && nw_under.is_empty() {
        return false;
    }
    let ipv_norm = if canon.is_empty() {
        String::new()
    } else {
        normalize_pii_ipv(canon)
    };
    let affix_stripped = strip_pii_affix_prefixes(&ipv_norm);
    let no_suffix = strip_pii_suffixes(&ipv_norm);
    let stripped = strip_pii_suffixes(affix_stripped);

    let nw_ipv = if nw_under.is_empty() {
        String::new()
    } else {
        normalize_pii_ipv(&nw_under)
    };
    let nw_affix = strip_pii_affix_prefixes(&nw_ipv);
    let nw_stripped = strip_pii_suffixes(nw_affix);

    let matched = [
        canon,
        ipv_norm.as_str(),
        affix_stripped,
        no_suffix,
        stripped,
        nw_ipv.as_str(),
        nw_affix,
        nw_stripped,
    ]
    .into_iter()
    .any(matches_pii_canon);
    matched
}

fn is_pii_split_outer(ch: char) -> bool {
    matches!(
        ch,
        '[' | ']' | '/' | ':' | ';' | '|' | ',' | '&' | '=' | '?' | '#' | '{' | '}'
    ) || is_pii_ws_or_ctrl(ch)
}

fn is_pii_split_all(ch: char) -> bool {
    ch == '.' || is_pii_split_outer(ch)
}

fn is_pii_key_exact(candidate: &str) -> bool {
    let raw_pre = normalize_pii_unicode(candidate)
        .trim_matches(is_pii_ws_or_ctrl)
        .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']'))
        .to_ascii_lowercase();
    if raw_pre.is_empty() {
        return false;
    }
    if segment_is_pii(&raw_pre) {
        return true;
    }
    let decoded = normalize_pii_unicode(&decode_pii_url_twice(candidate));
    let raw_lower = decoded
        .trim_matches(is_pii_ws_or_ctrl)
        .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']'))
        .to_ascii_lowercase();
    let camel = camel_to_snake_lower(&decoded)
        .trim_matches(is_pii_ws_or_ctrl)
        .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']'))
        .to_owned();
    let raw_unbrack = strip_pii_brackets(&raw_lower)
        .trim_matches(is_pii_ws_or_ctrl)
        .to_owned();
    let camel_unbrack = strip_pii_brackets(&camel)
        .trim_matches(is_pii_ws_or_ctrl)
        .to_owned();
    [raw_lower, camel, raw_unbrack, camel_unbrack]
        .iter()
        .any(|cand| segment_is_pii(cand))
}

const MAX_JSON_DEPTH: usize = 16;

fn is_sql_unicode_ws(ch: char) -> bool {
    ch.is_whitespace()
        || matches!(
            ch,
            '\u{180e}' | '\u{200b}'..='\u{200d}' | '\u{2060}' | '\u{feff}'
        )
}

fn trim_sql_ws(s: &str) -> &str {
    s.trim_matches(is_sql_unicode_ws)
}

fn is_extra_column_ident(raw: &str) -> bool {
    let trimmed = trim_sql_ws(raw)
        .trim_start_matches(['+', '-', '!', '$'])
        .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']' | '{' | '}'));
    if trimmed.eq_ignore_ascii_case("_extra") {
        return true;
    }
    trimmed
        .split(['.', ':', '[', ']', '{', '}', ','])
        .any(|seg| {
            let s = trim_sql_ws(seg)
                .trim_start_matches(['+', '-', '!', '$'])
                .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']' | '{' | '}'));
            s.eq_ignore_ascii_case("_extra")
        })
}

fn is_pii_identifier(raw: &str) -> bool {
    let raw_pre = normalize_pii_unicode(raw)
        .trim_matches(is_pii_ws_or_ctrl)
        .trim_start_matches(['+', '-', '!', '$'])
        .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']' | '{' | '}'))
        .to_ascii_lowercase();
    if raw_pre.is_empty() {
        return false;
    }
    if segment_is_pii(&raw_pre) {
        return true;
    }
    let decoded = normalize_pii_unicode(&decode_pii_url_twice(raw));
    let raw_lower = decoded
        .trim_matches(is_pii_ws_or_ctrl)
        .trim_start_matches(['+', '-', '!', '$'])
        .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']' | '{' | '}'))
        .to_ascii_lowercase();
    let camel = camel_to_snake_lower(&decoded)
        .trim_matches(is_pii_ws_or_ctrl)
        .trim_start_matches(['+', '-', '!', '$'])
        .trim_matches(|c| matches!(c, '"' | '\'' | '`' | '[' | ']' | '{' | '}'))
        .to_owned();
    let raw_unbrack = strip_pii_brackets(&raw_lower)
        .trim_matches(is_pii_ws_or_ctrl)
        .to_owned();
    let camel_unbrack = strip_pii_brackets(&camel)
        .trim_matches(is_pii_ws_or_ctrl)
        .to_owned();

    for base in [&raw_lower, &camel, &raw_unbrack, &camel_unbrack] {
        if base.is_empty() {
            continue;
        }
        if segment_is_pii(base) {
            return true;
        }
        for seg in base.split(is_pii_split_outer) {
            let s = seg
                .trim_start_matches(['+', '-', '!', '$'])
                .trim_matches(|c| matches!(c, '"' | '\'' | '`'));
            if !s.is_empty() && segment_is_pii(s) {
                return true;
            }
        }
        for seg in base.split(is_pii_split_all) {
            let s = seg
                .trim_start_matches(['+', '-', '!', '$'])
                .trim_matches(|c| matches!(c, '"' | '\'' | '`'));
            if !s.is_empty() && segment_is_pii(s) {
                return true;
            }
        }
    }
    false
}

fn decode_rfc8259_escapes(raw: &str) -> Option<String> {
    if raw.contains('\0') {
        return None;
    }
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        if bytes[idx] != b'\\' {
            let ch = raw.get(idx..)?.chars().next()?;
            out.push(ch);
            idx += ch.len_utf8();
            continue;
        }
        let esc = *bytes.get(idx + 1)?;
        match esc {
            b'"' => {
                out.push('"');
                idx += 2;
            }
            b'\\' => {
                out.push('\\');
                idx += 2;
            }
            b'/' => {
                out.push('/');
                idx += 2;
            }
            b'b' => {
                out.push('\x08');
                idx += 2;
            }
            b'f' => {
                out.push('\x0c');
                idx += 2;
            }
            b'n' => {
                out.push('\n');
                idx += 2;
            }
            b'r' => {
                out.push('\r');
                idx += 2;
            }
            b't' => {
                out.push('\t');
                idx += 2;
            }
            b'u' => {
                let hex_hi = std::str::from_utf8(bytes.get(idx + 2..idx + 6)?).ok()?;
                let hi = u16::from_str_radix(hex_hi, 16).ok()?;
                if hi == 0 {
                    return None;
                }
                if (0xD800..=0xDBFF).contains(&hi) {
                    if bytes.get(idx + 6) != Some(&b'\\') || bytes.get(idx + 7) != Some(&b'u') {
                        return None;
                    }
                    let hex_lo = std::str::from_utf8(bytes.get(idx + 8..idx + 12)?).ok()?;
                    let lo = u16::from_str_radix(hex_lo, 16).ok()?;
                    if !(0xDC00..=0xDFFF).contains(&lo) {
                        return None;
                    }
                    let cp = 0x10000 + ((u32::from(hi - 0xD800)) << 10) + u32::from(lo - 0xDC00);
                    out.push(char::from_u32(cp)?);
                    idx += 12;
                } else if (0xDC00..=0xDFFF).contains(&hi) {
                    return None;
                } else {
                    out.push(char::from_u32(u32::from(hi))?);
                    idx += 6;
                }
            }
            _ => return None,
        }
    }
    if out.contains('\0') {
        return None;
    }
    Some(out)
}

fn check_single_key_or_json_path(raw: &str) -> bool {
    if raw.contains('\0') {
        return true;
    }
    let trimmed = trim_sql_ws(raw);
    if trimmed.is_empty()
        || matches!(trimmed, "$" | "/" | "{}" | "[]")
        || trimmed.ends_with('.')
        || trimmed.contains("..")
        || !trimmed.bytes().any(|b| b.is_ascii_alphabetic())
    {
        return true;
    }
    if raw.contains('*') || raw.contains('?') || is_pii_identifier(trimmed) {
        return true;
    }
    if trimmed.starts_with('/') {
        return trimmed.split('/').any(|seg| {
            if seg.is_empty() {
                return false;
            }
            let decoded = seg.replace("~1", "/").replace("~0", "~");
            is_pii_identifier(&decoded)
                || (decoded.contains('/')
                    && decoded
                        .split('/')
                        .any(|sub| !sub.is_empty() && is_pii_identifier(sub)))
        });
    }
    false
}

fn is_pii_key_or_json_path(raw: &str) -> bool {
    if check_single_key_or_json_path(raw) {
        return true;
    }
    if raw.contains('\\') {
        let Some(decoded) = decode_rfc8259_escapes(raw) else {
            return true;
        };
        if check_single_key_or_json_path(&decoded) {
            return true;
        }
    }
    false
}

fn columns_arg_references_pii(lit: &str) -> bool {
    if lit.contains('\0') {
        return true;
    }
    let Some(inner) = trim_sql_ws(lit)
        .strip_prefix('^')
        .and_then(|s| s.strip_suffix('$'))
    else {
        return true;
    };
    let body = if let Some(unwrapped) = inner.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
        if unwrapped.contains(['(', ')']) {
            return true;
        }
        unwrapped
    } else {
        if inner.contains(['(', ')', '|']) {
            return true;
        }
        inner
    };
    if body.is_empty() {
        return true;
    }
    body.split('|').any(|alt| {
        alt.is_empty()
            || !alt
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            || is_pii_identifier(alt)
            || is_extra_column_ident(alt)
            || (alt.contains('-')
                && alt
                    .split('-')
                    .any(|seg| is_pii_key_exact(seg) || is_extra_column_ident(seg)))
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LastSig {
    Other,
    IdentOrClose,
    JsonArrow,
}

fn is_dolq_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn is_dolq_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

fn decode_hex_char(bytes: &[u8]) -> Option<char> {
    if !bytes.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    let hex_str = std::str::from_utf8(bytes).ok()?;
    let code = u32::from_str_radix(hex_str, 16).ok()?;
    if code == 0 {
        return None;
    }
    char::from_u32(code)
}

/// Decodes a single backslash escape starting at `bytes[i] == b'\\'` inside a SQL `E'...'`
/// string literal, returning the next byte index or `None` on malformed/unterminated escape.
fn decode_sql_e_escape(s: &str, i: usize, out: &mut Option<String>) -> Option<usize> {
    let bytes = s.as_bytes();
    let esc = *bytes.get(i + 1)?;
    match esc {
        b'b' => {
            if let Some(buf) = out.as_mut() {
                buf.push('\x08');
            }
            Some(i + 2)
        }
        b'f' => {
            if let Some(buf) = out.as_mut() {
                buf.push('\x0c');
            }
            Some(i + 2)
        }
        b'n' => {
            if let Some(buf) = out.as_mut() {
                buf.push('\n');
            }
            Some(i + 2)
        }
        b'r' => {
            if let Some(buf) = out.as_mut() {
                buf.push('\r');
            }
            Some(i + 2)
        }
        b't' => {
            if let Some(buf) = out.as_mut() {
                buf.push('\t');
            }
            Some(i + 2)
        }
        b'x' => {
            let mut count = 0usize;
            while count < 2 && bytes.get(i + 2 + count).is_some_and(u8::is_ascii_hexdigit) {
                count += 1;
            }
            if count == 0 {
                if let Some(buf) = out.as_mut() {
                    buf.push('x');
                }
                return Some(i + 2);
            }
            let hex_str = std::str::from_utf8(&bytes[i + 2..i + 2 + count]).ok()?;
            let val = u8::from_str_radix(hex_str, 16).ok()?;
            if val == 0 || val >= 0x80 {
                return None;
            }
            if let Some(buf) = out.as_mut() {
                buf.push(val as char);
            }
            Some(i + 2 + count)
        }
        b'u' => {
            let ch = decode_hex_char(bytes.get(i + 2..i + 6)?)?;
            if let Some(buf) = out.as_mut() {
                buf.push(ch);
            }
            Some(i + 6)
        }
        b'U' => {
            let ch = decode_hex_char(bytes.get(i + 2..i + 10)?)?;
            if let Some(buf) = out.as_mut() {
                buf.push(ch);
            }
            Some(i + 10)
        }
        b'0'..=b'7' => {
            let mut count = 1usize;
            while count < 3
                && bytes
                    .get(i + 1 + count)
                    .is_some_and(|b| matches!(*b, b'0'..=b'7'))
            {
                count += 1;
            }
            let oct_str = std::str::from_utf8(&bytes[i + 1..i + 1 + count]).ok()?;
            let val = u32::from_str_radix(oct_str, 8).ok()?;
            let byte = (val & 0xff) as u8;
            if byte == 0 || byte >= 0x80 {
                return None;
            }
            if let Some(buf) = out.as_mut() {
                buf.push(byte as char);
            }
            Some(i + 1 + count)
        }
        _ => {
            let next_ch = s.get(i + 1..)?.chars().next()?;
            if next_ch == '\0' {
                return None;
            }
            if let Some(buf) = out.as_mut() {
                buf.push(next_ch);
            }
            Some(i + 1 + next_ch.len_utf8())
        }
    }
}

/// Decodes a single `\` escape inside `U&"..."` or `U&'...'`, returning the next index or `None`.
fn decode_sql_unicode_escape(bytes: &[u8], i: usize, out: &mut String) -> Option<usize> {
    match bytes.get(i + 1)? {
        b'\\' => {
            out.push('\\');
            Some(i + 2)
        }
        b'+' => {
            let ch = decode_hex_char(bytes.get(i + 2..i + 8)?)?;
            out.push(ch);
            Some(i + 8)
        }
        _ => {
            let ch = decode_hex_char(bytes.get(i + 1..i + 5)?)?;
            out.push(ch);
            Some(i + 5)
        }
    }
}

/// Advances past ASCII/UTF-8 whitespace and SQL `--` / `/* ... */` comments, returning `None`
/// if an unclosed block comment is encountered.
fn skip_ws_and_comments(s: &str, mut i: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes[i] >= 0x80 {
            if let Some(ch) = s.get(i..).and_then(|tail| tail.chars().next()) {
                if is_sql_unicode_ws(ch) {
                    i += ch.len_utf8();
                    continue;
                }
            }
        }
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                i += 1;
            }
            continue;
        }
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1u32;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth > 0 {
                return None;
            }
            continue;
        }
        break;
    }
    Some(i)
}

/// Peeks past whitespace and SQL comments after a string literal to detect `:` in `{ 'k': v }`.
fn next_non_ws_or_comment_is_colon(s: &str, i: usize) -> bool {
    let bytes = s.as_bytes();
    skip_ws_and_comments(s, i)
        .is_some_and(|j| bytes.get(j) == Some(&b':') && bytes.get(j + 1) != Some(&b':'))
}

fn next_non_ws_or_comment_is_open_paren(s: &str, i: usize) -> bool {
    skip_ws_and_comments(s, i).is_some_and(|j| s.as_bytes().get(j) == Some(&b'('))
}

fn next_non_ws_or_comment_is_concat_pipe(s: &str, i: usize) -> bool {
    let bytes = s.as_bytes();
    skip_ws_and_comments(s, i)
        .is_some_and(|j| bytes.get(j) == Some(&b'|') && bytes.get(j + 1) == Some(&b'|'))
}

fn is_dynamic_key_fn(token: &str) -> bool {
    matches!(
        token.trim().to_ascii_lowercase().as_str(),
        "chr"
            | "char"
            | "concat"
            | "concat_ws"
            | "printf"
            | "format"
            | "string_agg"
            | "array_to_string"
            | "list_aggr"
    )
}

fn peek_simple_bracket_pii(rest: &str) -> bool {
    let Some(rel_end) = rest.find(']') else {
        return false;
    };
    if rel_end == 0 {
        return false;
    }
    let inner = &rest[..rel_end];
    inner
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-' | b' '))
        && is_pii_identifier(inner)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExtractArgMode {
    KeyOrPath,
    JsonContainsNeedle,
    JsonStructSchema,
}

#[derive(Clone, Copy)]
struct ExtractFrame {
    paren_depth: u32,
    bracket_depth: u32,
    brace_depth: u32,
    arg_idx: u32,
    mode: ExtractArgMode,
}

fn extract_fn_mode(token: &str) -> Option<ExtractArgMode> {
    match trim_sql_ws(token).to_ascii_lowercase().as_str() {
        "json_extract"
        | "json_extract_string"
        | "json_extract_path"
        | "json_extract_path_text"
        | "json_value"
        | "json_exists"
        | "struct_extract"
        | "map_extract"
        | "element_at"
        | "map_extract_value"
        | "variant_extract"
        | "union_extract"
        | "struct_has"
        | "map_contains"
        | "map_contains_entry" => Some(ExtractArgMode::KeyOrPath),
        "json_contains" => Some(ExtractArgMode::JsonContainsNeedle),
        "json_transform" | "json_transform_strict" | "from_json" | "from_json_strict" => {
            Some(ExtractArgMode::JsonStructSchema)
        }
        _ => None,
    }
}

fn is_safe_duckdb_scalar_schema_type(raw_ty: &str) -> bool {
    let trimmed = trim_sql_ws(raw_ty);
    if trimmed.is_empty() || trimmed.contains('[') || trimmed.contains(']') {
        return false;
    }
    let base = if let Some((b, rest)) = trimmed.split_once('(') {
        let Some(inner) = rest.strip_suffix(')') else {
            return false;
        };
        let inner_trimmed = trim_sql_ws(inner);
        if inner_trimmed.is_empty()
            || !inner_trimmed
                .bytes()
                .all(|ch| ch.is_ascii_digit() || matches!(ch, b',' | b' '))
        {
            return false;
        }
        trim_sql_ws(b)
    } else {
        trimmed
    };
    matches!(
        base.to_ascii_lowercase().as_str(),
        "varchar"
            | "text"
            | "string"
            | "char"
            | "bpchar"
            | "bigint"
            | "int8"
            | "long"
            | "ubigint"
            | "hugeint"
            | "uhugeint"
            | "integer"
            | "int"
            | "int4"
            | "signed"
            | "uinteger"
            | "smallint"
            | "int2"
            | "short"
            | "usmallint"
            | "tinyint"
            | "int1"
            | "utinyint"
            | "double"
            | "float8"
            | "float"
            | "float4"
            | "real"
            | "decimal"
            | "numeric"
            | "boolean"
            | "bool"
            | "logical"
            | "date"
            | "time"
            | "timetz"
            | "timestamp"
            | "datetime"
            | "timestamptz"
            | "timestamp_s"
            | "timestamp_ms"
            | "timestamp_ns"
            | "interval"
            | "uuid"
            | "blob"
            | "bytea"
    )
}

fn json_contains_object_is_safe(val: &Value, depth: usize) -> bool {
    if depth > MAX_JSON_DEPTH {
        return false;
    }
    let Value::Object(map) = val else {
        return false;
    };
    if map.is_empty() {
        return false;
    }
    map.iter().all(|(k, v)| {
        !k.contains('\0')
            && !is_pii_key_or_json_path(k)
            && !is_extra_column_ident(k)
            && match v {
                Value::String(s) => !s.contains('\0'),
                Value::Number(_) | Value::Bool(_) | Value::Null => true,
                Value::Object(_) => json_contains_object_is_safe(v, depth + 1),
                Value::Array(_) => false,
            }
    })
}

fn json_contains_needle_references_pii(lit: &str) -> bool {
    if lit.contains('\0') || json_has_duplicate_keys(lit) {
        return true;
    }
    let Ok(parsed) = serde_json::from_str::<Value>(lit) else {
        return true;
    };
    !json_contains_object_is_safe(&parsed, 0)
}

fn json_struct_schema_object_is_safe(val: &Value, depth: usize) -> bool {
    if depth > MAX_JSON_DEPTH {
        return false;
    }
    let Value::Object(map) = val else {
        return false;
    };
    if map.is_empty() {
        return false;
    }
    map.iter().all(|(k, v)| {
        !k.contains('\0')
            && !is_pii_key_or_json_path(k)
            && !is_extra_column_ident(k)
            && match v {
                Value::String(ty) => !ty.contains('\0') && is_safe_duckdb_scalar_schema_type(ty),
                Value::Object(_) => json_struct_schema_object_is_safe(v, depth + 1),
                _ => false,
            }
    })
}

fn json_struct_schema_references_pii(lit: &str) -> bool {
    if lit.contains('\0') || json_has_duplicate_keys(lit) {
        return true;
    }
    let Ok(parsed) = serde_json::from_str::<Value>(lit) else {
        return true;
    };
    !json_struct_schema_object_is_safe(&parsed, 0)
}

fn literal_references_pii_in_key_or_extract_ctx(
    lit: &str,
    in_subscript_or_arrow_or_brace_key: bool,
    extract_stack: &[ExtractFrame],
) -> bool {
    if in_subscript_or_arrow_or_brace_key && is_pii_key_or_json_path(lit) {
        return true;
    }
    for frame in extract_stack {
        if frame.arg_idx == 0 {
            if is_pii_key_or_json_path(lit) {
                return true;
            }
        } else {
            match frame.mode {
                ExtractArgMode::KeyOrPath => {
                    if is_pii_key_or_json_path(lit) {
                        return true;
                    }
                }
                ExtractArgMode::JsonContainsNeedle => {
                    if frame.arg_idx != 1 || json_contains_needle_references_pii(lit) {
                        return true;
                    }
                }
                ExtractArgMode::JsonStructSchema => {
                    if frame.arg_idx != 1 || json_struct_schema_references_pii(lit) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn is_blind_pii_fn(token: &str) -> bool {
    let lower = trim_sql_ws(token).to_ascii_lowercase();
    lower.starts_with("read_")
        || lower.starts_with("parquet_")
        || lower.starts_with("pragma_")
        || matches!(
            lower.as_str(),
            "struct_extract_at"
                | "struct_contains"
                | "json_merge_patch"
                | "map_concat"
                | "json_each"
                | "json_tree"
                | "json_keys"
                | "to_json"
                | "json_quote"
                | "array_to_json"
                | "row_to_json"
                | "struct_values"
                | "map_values"
                | "map_entries"
                | "query"
                | "query_table"
                | "duckdb_table_sample"
                | "summary"
                | "json_execute_serialized_sql"
                | "json_deserialize_sql"
                | "json_serialize_sql"
                | "json_serialize_plan"
                | "map_contains_value"
                | "map_keys"
                | "struct_indexof"
                | "struct_position"
                | "struct_keys"
                | "remap_struct"
                | "struct_insert"
                | "struct_update"
                | "struct_concat"
                | "json_pretty"
                | "json_group_array"
                | "json_group_object"
                | "json_group_structure"
                | "json_structure"
        )
}

fn is_blocked_sql_keyword(token: &str) -> bool {
    matches!(
        trim_sql_ws(token).to_ascii_lowercase().as_str(),
        "uescape" | "pivot" | "unpivot" | "pivot_wider" | "pivot_longer" | "summarize"
    )
}

fn is_safe_json_cast_fn(token: &str) -> bool {
    matches!(
        trim_sql_ws(token).to_ascii_lowercase().as_str(),
        "cast" | "try_cast" | "json" | "json_parse"
    )
}

fn is_non_call_sql_keyword(token: &str) -> bool {
    matches!(
        trim_sql_ws(token).to_ascii_lowercase().as_str(),
        "select"
            | "distinct"
            | "all"
            | "where"
            | "and"
            | "or"
            | "not"
            | "xor"
            | "is"
            | "on"
            | "using"
            | "when"
            | "then"
            | "else"
            | "having"
            | "qualify"
            | "group"
            | "order"
            | "by"
            | "partition"
            | "over"
            | "filter"
            | "between"
            | "like"
            | "ilike"
            | "similar"
            | "to"
            | "from"
            | "join"
            | "union"
            | "intersect"
            | "except"
            | "as"
            | "asc"
            | "desc"
            | "nulls"
            | "first"
            | "last"
            | "limit"
            | "offset"
    )
}

fn is_non_subscriptable_sql_keyword(token: &str) -> bool {
    matches!(
        trim_sql_ws(token).to_ascii_lowercase().as_str(),
        "select"
            | "where"
            | "and"
            | "or"
            | "not"
            | "in"
            | "on"
            | "using"
            | "case"
            | "when"
            | "then"
            | "else"
            | "having"
            | "qualify"
            | "by"
            | "like"
            | "ilike"
            | "similar"
            | "to"
            | "from"
            | "join"
            | "union"
            | "intersect"
            | "except"
            | "as"
            | "limit"
            | "offset"
            | "for"
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ParenKind {
    PlainGroup,
    SafeJsonCast,
    ExtractFn,
    OtherFn,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingCallKind {
    None,
    SafeJsonCast,
    ExtractFn,
    OtherFn,
}

fn starts_with_sql_string_key(s: &str, pos: usize) -> bool {
    let bytes = s.as_bytes();
    matches!(bytes.get(pos), Some(b'\'' | b'$'))
        || (matches!(bytes.get(pos), Some(b'E' | b'e')) && bytes.get(pos + 1) == Some(&b'\''))
}

fn read_json_type_ident(s: &str, k: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if matches!(bytes.get(k), Some(b'"' | b'`')) {
        let quote = bytes[k];
        let mut m = k + 1;
        let mut tbuf = String::new();
        let mut closed = false;
        while m < bytes.len() {
            if bytes[m] == quote {
                if bytes.get(m + 1) == Some(&quote) {
                    tbuf.push(quote as char);
                    m += 2;
                } else {
                    m += 1;
                    closed = true;
                    break;
                }
            } else {
                tbuf.push(bytes[m] as char);
                m += 1;
            }
        }
        if !closed || !trim_sql_ws(&tbuf).eq_ignore_ascii_case("json") {
            return None;
        }
        return Some(m);
    }
    let mut m = k;
    while m < bytes.len() && (bytes[m].is_ascii_alphanumeric() || bytes[m] == b'_') {
        m += 1;
    }
    (m > k && s[k..m].eq_ignore_ascii_case("json")).then_some(m)
}

struct ExtraExtractCtx<'a> {
    paren_stack: &'a [(ParenKind, bool)],
    extract_stack: &'a [ExtractFrame],
    bracket_depth: u32,
    brace_depth: u32,
    case_depth: u32,
}

fn extra_is_safely_extracted(s: &str, after_ident: usize, ctx: &ExtraExtractCtx<'_>) -> bool {
    let bytes = s.as_bytes();
    let mut pos = after_ident;
    let mut unconsumed = ctx.paren_stack.len();
    loop {
        let Some(j) = skip_ws_and_comments(s, pos) else {
            return false;
        };
        if bytes.get(j) == Some(&b':') && bytes.get(j + 1) == Some(&b':') {
            let Some(k) = skip_ws_and_comments(s, j + 2) else {
                return false;
            };
            let Some(after_type) = read_json_type_ident(s, k) else {
                return false;
            };
            pos = after_type;
            continue;
        }
        if bytes.get(j).is_some_and(|b| matches!(*b, b'A' | b'a'))
            && bytes.get(j + 1).is_some_and(|b| matches!(*b, b'S' | b's'))
            && !bytes
                .get(j + 2)
                .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
        {
            if unconsumed == 0 {
                return false;
            }
            let (frame_kind, trivial_prefix) = ctx.paren_stack[unconsumed - 1];
            if frame_kind != ParenKind::SafeJsonCast || !trivial_prefix {
                return false;
            }
            let Some(k) = skip_ws_and_comments(s, j + 2) else {
                return false;
            };
            let Some(after_type) = read_json_type_ident(s, k) else {
                return false;
            };
            let Some(close_idx) = skip_ws_and_comments(s, after_type) else {
                return false;
            };
            if bytes.get(close_idx) != Some(&b')') {
                return false;
            }
            unconsumed -= 1;
            pos = close_idx + 1;
            continue;
        }
        if bytes.get(j) == Some(&b')') {
            if unconsumed == 0 {
                return false;
            }
            let (frame_kind, trivial_prefix) = ctx.paren_stack[unconsumed - 1];
            if !trivial_prefix
                || !matches!(frame_kind, ParenKind::PlainGroup | ParenKind::SafeJsonCast)
            {
                return false;
            }
            unconsumed -= 1;
            pos = j + 1;
            continue;
        }
        if bytes.get(j) == Some(&b',') {
            if ctx.case_depth != 0 || unconsumed == 0 {
                return false;
            }
            let (frame_kind, trivial_prefix) = ctx.paren_stack[unconsumed - 1];
            if frame_kind != ParenKind::ExtractFn || !trivial_prefix {
                return false;
            }
            let eff_paren_depth = u32::try_from(unconsumed).unwrap_or(u32::MAX);
            return ctx.extract_stack.last().is_some_and(|f| {
                f.paren_depth == eff_paren_depth
                    && f.bracket_depth == ctx.bracket_depth
                    && f.brace_depth == ctx.brace_depth
                    && f.arg_idx == 0
            });
        }
        if matches!(bytes.get(j), Some(b'-' | b'#')) && bytes.get(j + 1) == Some(&b'>') {
            let after_arrow = if bytes.get(j + 2) == Some(&b'>') {
                j + 3
            } else {
                j + 2
            };
            return skip_ws_and_comments(s, after_arrow)
                .is_some_and(|m| starts_with_sql_string_key(s, m));
        }
        if bytes.get(j) == Some(&b'[') {
            return skip_ws_and_comments(s, j + 1)
                .is_some_and(|m| starts_with_sql_string_key(s, m));
        }
        return false;
    }
}

enum RelTok {
    Ident {
        lower: String,
        quoted: bool,
        followed_by_dot: bool,
        followed_by_open_paren: bool,
    },
    StrLit {
        lower: String,
    },
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Comma,
    Dot,
    Colon,
    DoubleColon,
    Semi,
    Star,
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScopeDelim {
    Root,
    Paren,
    Bracket,
    Brace,
}

fn scan_rel_digits(bytes: &[u8], start: usize) -> usize {
    let mut i = start;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
        if i + 1 < bytes.len() && bytes[i] == b'_' && bytes[i + 1].is_ascii_digit() {
            i += 1;
        }
    }
    i
}

fn find_matching_rel_rparen(tokens: &[RelTok], open_idx: usize) -> Option<usize> {
    let mut depth = 0u32;
    for (idx, tok) in tokens.iter().enumerate().skip(open_idx) {
        match tok {
            RelTok::LParen => depth = depth.saturating_add(1),
            RelTok::RParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }
    None
}

fn is_rel_distinct_from_op(tokens: &[RelTok], idx: usize) -> bool {
    let Some(RelTok::Ident {
        lower: p1,
        quoted: false,
        ..
    }) = idx.checked_sub(1).and_then(|p| tokens.get(p))
    else {
        return false;
    };
    if p1 != "distinct" {
        return false;
    }
    let Some(RelTok::Ident {
        lower: p2,
        quoted: false,
        ..
    }) = idx.checked_sub(2).and_then(|p| tokens.get(p))
    else {
        return false;
    };
    if p2 == "is" {
        return true;
    }
    if p2 == "not" {
        return matches!(
            idx.checked_sub(3).and_then(|p| tokens.get(p)),
            Some(RelTok::Ident {
                lower: p3,
                quoted: false,
                ..
            }) if p3 == "is"
        );
    }
    false
}

fn is_rel_within_group_clause(tokens: &[RelTok], idx: usize) -> bool {
    idx > 0
        && matches!(
            tokens.get(idx),
            Some(RelTok::Ident {
                lower,
                quoted: false,
                ..
            }) if lower == "group" && !is_non_keyword_rel_pos(tokens, idx)
        )
        && matches!(
            tokens.get(idx - 1),
            Some(RelTok::Ident {
                lower: prev_kw,
                quoted: false,
                ..
            }) if prev_kw == "within" && !is_non_keyword_rel_pos(tokens, idx - 1)
        )
        && matches!(tokens.get(idx + 1), Some(RelTok::LParen))
}

fn is_from_alias_stop_keyword(lower: &str) -> bool {
    matches!(
        lower,
        "where"
            | "group"
            | "having"
            | "window"
            | "qualify"
            | "order"
            | "limit"
            | "offset"
            | "fetch"
            | "union"
            | "intersect"
            | "except"
            | "on"
            | "using"
            | "join"
            | "inner"
            | "left"
            | "right"
            | "full"
            | "outer"
            | "cross"
            | "natural"
            | "semi"
            | "anti"
            | "positional"
            | "asof"
            | "tablesample"
            | "lateral"
            | "pivot"
            | "unpivot"
            | "pivot_wider"
            | "pivot_longer"
            | "select"
            | "into"
            | "returning"
            | "for"
    )
}

fn is_schema_or_catalog_ident(lower: &str) -> bool {
    matches!(
        lower,
        "main" | "memory" | "temp" | "system" | "duckdb" | "pg_catalog" | "information_schema"
    )
}

fn is_preceded_by_non_schema_dot(tokens: &[RelTok], idx: usize) -> bool {
    if idx == 0 || !matches!(tokens.get(idx - 1), Some(RelTok::Dot)) {
        return false;
    }
    if idx >= 2
        && matches!(
            tokens.get(idx - 2),
            Some(RelTok::Ident { lower: sch, .. }) if is_schema_or_catalog_ident(sch)
        )
    {
        return false;
    }
    if idx >= 3 && matches!(tokens.get(idx - 3), Some(RelTok::Dot)) {
        return false;
    }
    true
}

fn is_non_keyword_rel_pos(tokens: &[RelTok], idx: usize) -> bool {
    if idx == 0 {
        return false;
    }
    if matches!(tokens.get(idx - 1), Some(RelTok::Dot | RelTok::DoubleColon)) {
        return true;
    }
    let mut r = 0usize;
    let mut p = idx;
    while p > 0 {
        if let Some(RelTok::Ident {
            lower,
            quoted: false,
            ..
        }) = tokens.get(p - 1)
        {
            if lower == "as" {
                r += 1;
                p -= 1;
                continue;
            }
        }
        break;
    }
    if r == 0 {
        return false;
    }
    if p > 0 && matches!(tokens.get(p - 1), Some(RelTok::Dot | RelTok::DoubleColon)) {
        r -= 1;
    }
    r % 2 == 1
}

fn range_has_top_level_setop(tokens: &[RelTok], start: usize, end: usize) -> bool {
    let mut k = start;
    let mut bb_depth = 0u32;
    while k < end {
        match &tokens[k] {
            RelTok::LParen => {
                let Some(rp) = find_matching_rel_rparen(tokens, k) else {
                    return true;
                };
                k = rp + 1;
            }
            RelTok::LBracket | RelTok::LBrace => {
                bb_depth = bb_depth.saturating_add(1);
                k += 1;
            }
            RelTok::RBracket | RelTok::RBrace => {
                bb_depth = bb_depth.saturating_sub(1);
                k += 1;
            }
            RelTok::Ident {
                lower,
                quoted: false,
                ..
            } if bb_depth == 0
                && matches!(lower.as_str(), "union" | "intersect" | "except")
                && !is_non_keyword_rel_pos(tokens, k) =>
            {
                return true;
            }
            _ => {
                k += 1;
            }
        }
    }
    false
}

fn is_star_columns_unpack(tokens: &[RelTok], star_idx: usize) -> bool {
    !matches!(
        star_idx.checked_sub(1).and_then(|p| tokens.get(p)),
        Some(RelTok::Dot)
    ) && matches!(
        tokens.get(star_idx + 1),
        Some(RelTok::Ident {
            lower,
            quoted: false,
            ..
        }) if lower == "columns"
    ) && matches!(tokens.get(star_idx + 2), Some(RelTok::LParen))
}

fn is_star_preceded_by_colon(tokens: &[RelTok], star_idx: usize) -> bool {
    let mut k = star_idx;
    while k >= 2
        && matches!(tokens.get(k - 1), Some(RelTok::Dot))
        && matches!(
            tokens.get(k - 2),
            Some(RelTok::Ident { .. } | RelTok::StrLit { .. })
        )
    {
        k -= 2;
    }
    while k >= 1 && matches!(tokens.get(k - 1), Some(RelTok::LParen)) {
        k -= 1;
    }
    k >= 1 && matches!(tokens.get(k - 1), Some(RelTok::Colon))
}

fn star_has_unsafe_post_modifier_or_alias(
    tokens: &[RelTok],
    star_idx: usize,
    allow_sort_dir: bool,
) -> bool {
    let mut k = star_idx + 1;
    while let Some(RelTok::Ident {
        lower,
        quoted: false,
        ..
    }) = tokens.get(k)
    {
        if matches!(lower.as_str(), "exclude" | "replace" | "rename") {
            if matches!(tokens.get(k + 1), Some(RelTok::LParen)) {
                let Some(rp) = find_matching_rel_rparen(tokens, k + 1) else {
                    return true;
                };
                k = rp + 1;
                continue;
            }
            if lower == "exclude" {
                let is_single_exclude_col = match tokens.get(k + 1) {
                    Some(RelTok::StrLit { .. }) => true,
                    Some(RelTok::Ident {
                        lower: col_kw,
                        quoted,
                        ..
                    }) => *quoted || !is_from_alias_stop_keyword(col_kw),
                    _ => false,
                };
                if is_single_exclude_col {
                    k += 2;
                    continue;
                }
            }
            return true;
        }
        break;
    }
    match tokens.get(k) {
        None | Some(RelTok::Comma | RelTok::RParen | RelTok::Semi) => false,
        Some(RelTok::Ident {
            lower,
            quoted: false,
            ..
        }) => {
            if allow_sort_dir && matches!(lower.as_str(), "asc" | "desc" | "nulls") {
                return false;
            }
            !matches!(
                lower.as_str(),
                "from"
                    | "where"
                    | "group"
                    | "having"
                    | "window"
                    | "qualify"
                    | "order"
                    | "limit"
                    | "offset"
                    | "fetch"
                    | "union"
                    | "intersect"
                    | "except"
                    | "into"
            )
        }
        _ => true,
    }
}

#[derive(Clone, Copy)]
struct WildcardScope {
    delim: ScopeDelim,
    is_expr_paren: bool,
    is_distinct_on_paren: bool,
    saved_in_from: bool,
    in_setop_branch: bool,
    in_disallowed_wildcard_subquery: bool,
    branch_saw_select: bool,
    branch_saw_from: bool,
    in_select_list: bool,
    in_order_by: bool,
}

fn has_positional_wildcard_subquery_or_setop(
    tokens: &[RelTok],
    cte_body_lparens: &std::collections::BTreeSet<usize>,
) -> bool {
    let mut scopes = vec![WildcardScope {
        delim: ScopeDelim::Root,
        is_expr_paren: false,
        is_distinct_on_paren: false,
        saved_in_from: false,
        in_setop_branch: range_has_top_level_setop(tokens, 0, tokens.len()),
        in_disallowed_wildcard_subquery: false,
        branch_saw_select: false,
        branch_saw_from: false,
        in_select_list: false,
        in_order_by: false,
    }];
    let mut in_from = false;
    let mut expect_rel = false;
    let mut prev_rparen_was_distinct_on = false;

    let mut idx = 0usize;
    while idx < tokens.len() {
        let cur = *scopes.last().unwrap_or(&WildcardScope {
            delim: ScopeDelim::Root,
            is_expr_paren: false,
            is_distinct_on_paren: false,
            saved_in_from: false,
            in_setop_branch: false,
            in_disallowed_wildcard_subquery: false,
            branch_saw_select: false,
            branch_saw_from: false,
            in_select_list: false,
            in_order_by: false,
        });

        match &tokens[idx] {
            RelTok::LParen => {
                let mut look = idx + 1;
                while matches!(tokens.get(look), Some(RelTok::LParen)) {
                    look += 1;
                }
                let is_trim_from = look == idx + 1
                    && matches!(
                        tokens.get(look),
                        Some(RelTok::Ident {
                            lower: kw,
                            quoted: false,
                            ..
                        }) if kw == "from"
                    )
                    && idx > 0
                    && matches!(
                        tokens.get(idx - 1),
                        Some(RelTok::Ident {
                            lower: fn_kw,
                            quoted: false,
                            ..
                        }) if matches!(fn_kw.as_str(), "trim" | "btrim" | "ltrim" | "rtrim")
                    );
                let has_subquery_head = !is_trim_from
                    && matches!(
                        tokens.get(look),
                        Some(RelTok::Ident {
                            lower: kw,
                            quoted: false,
                            ..
                        }) if matches!(kw.as_str(), "select" | "with" | "values" | "from" | "table")
                    );

                if expect_rel && !has_subquery_head {
                    scopes.push(WildcardScope {
                        delim: ScopeDelim::Paren,
                        is_expr_paren: false,
                        is_distinct_on_paren: false,
                        saved_in_from: in_from,
                        in_setop_branch: cur.in_setop_branch,
                        in_disallowed_wildcard_subquery: cur.in_disallowed_wildcard_subquery,
                        branch_saw_select: true,
                        branch_saw_from: false,
                        in_select_list: false,
                        in_order_by: false,
                    });
                    in_from = true;
                    expect_rel = true;
                } else if has_subquery_head {
                    let rp = find_matching_rel_rparen(tokens, idx).unwrap_or(tokens.len());
                    let own_setop = range_has_top_level_setop(tokens, idx + 1, rp);
                    let is_exists = idx > 0
                        && matches!(
                            tokens.get(idx - 1),
                            Some(RelTok::Ident {
                                lower: kw,
                                quoted: false,
                                ..
                            }) if kw == "exists"
                        );
                    let is_outer_stmt_wrap = idx == 0 && rp + 1 == tokens.len();
                    let is_redundant_allowed_wrap = idx > 0
                        && matches!(tokens.get(idx - 1), Some(RelTok::LParen))
                        && !cur.is_expr_paren
                        && !cur.in_disallowed_wildcard_subquery;
                    let is_allowed_subquery = cte_body_lparens.contains(&idx)
                        || expect_rel
                        || is_exists
                        || is_outer_stmt_wrap
                        || is_redundant_allowed_wrap;
                    let parent_setop_propagates = !cur.is_expr_paren
                        && cur.in_setop_branch
                        && (idx == 0
                            || matches!(tokens.get(idx - 1), Some(RelTok::LParen))
                            || matches!(
                                tokens.get(idx - 1),
                                Some(RelTok::Ident {
                                    lower: kw,
                                    quoted: false,
                                    ..
                                }) if matches!(
                                    kw.as_str(),
                                    "union" | "all" | "distinct" | "intersect" | "except" | "name"
                                )
                            ));
                    scopes.push(WildcardScope {
                        delim: ScopeDelim::Paren,
                        is_expr_paren: false,
                        is_distinct_on_paren: false,
                        saved_in_from: in_from,
                        in_setop_branch: own_setop || parent_setop_propagates,
                        in_disallowed_wildcard_subquery: !is_allowed_subquery,
                        branch_saw_select: false,
                        branch_saw_from: false,
                        in_select_list: false,
                        in_order_by: false,
                    });
                    in_from = false;
                    expect_rel = false;
                } else {
                    let is_distinct_on = !cur.is_expr_paren
                        && cur.in_select_list
                        && idx >= 2
                        && matches!(
                            tokens.get(idx - 1),
                            Some(RelTok::Ident {
                                lower: k1,
                                quoted: false,
                                ..
                            }) if k1 == "on"
                        )
                        && matches!(
                            tokens.get(idx - 2),
                            Some(RelTok::Ident {
                                lower: k2,
                                quoted: false,
                                ..
                            }) if k2 == "distinct"
                        );
                    scopes.push(WildcardScope {
                        delim: ScopeDelim::Paren,
                        is_expr_paren: true,
                        is_distinct_on_paren: is_distinct_on,
                        saved_in_from: in_from,
                        in_setop_branch: false,
                        in_disallowed_wildcard_subquery: false,
                        branch_saw_select: false,
                        branch_saw_from: false,
                        in_select_list: false,
                        in_order_by: false,
                    });
                    expect_rel = false;
                }
                prev_rparen_was_distinct_on = false;
                idx += 1;
                continue;
            }
            RelTok::LBracket | RelTok::LBrace => {
                scopes.push(WildcardScope {
                    delim: if matches!(tokens[idx], RelTok::LBracket) {
                        ScopeDelim::Bracket
                    } else {
                        ScopeDelim::Brace
                    },
                    is_expr_paren: true,
                    is_distinct_on_paren: false,
                    saved_in_from: in_from,
                    in_setop_branch: false,
                    in_disallowed_wildcard_subquery: false,
                    branch_saw_select: false,
                    branch_saw_from: false,
                    in_select_list: false,
                    in_order_by: false,
                });
                expect_rel = false;
                prev_rparen_was_distinct_on = false;
                idx += 1;
                continue;
            }
            RelTok::RParen => {
                if scopes.len() <= 1 || scopes.last().is_some_and(|s| s.delim != ScopeDelim::Paren)
                {
                    return true;
                }
                if let Some(popped) = scopes.pop() {
                    if !popped.is_expr_paren
                        && popped.branch_saw_from
                        && !popped.branch_saw_select
                        && (popped.in_setop_branch || popped.in_disallowed_wildcard_subquery)
                    {
                        return true;
                    }
                    in_from = popped.saved_in_from;
                    expect_rel = false;
                    prev_rparen_was_distinct_on = popped.is_distinct_on_paren;
                }
                idx += 1;
                continue;
            }
            RelTok::RBracket | RelTok::RBrace => {
                let expected = if matches!(tokens[idx], RelTok::RBracket) {
                    ScopeDelim::Bracket
                } else {
                    ScopeDelim::Brace
                };
                if scopes.len() <= 1 || scopes.last().is_some_and(|s| s.delim != expected) {
                    return true;
                }
                if let Some(popped) = scopes.pop() {
                    in_from = popped.saved_in_from;
                    expect_rel = false;
                    prev_rparen_was_distinct_on = false;
                }
                idx += 1;
                continue;
            }
            RelTok::Semi => {
                if let Some(top) = scopes.last_mut() {
                    top.in_select_list = false;
                    top.in_order_by = false;
                    top.branch_saw_select = false;
                    top.branch_saw_from = false;
                }
                in_from = false;
                expect_rel = false;
                prev_rparen_was_distinct_on = false;
                idx += 1;
                continue;
            }
            RelTok::Star => {
                let is_star_cols = is_star_columns_unpack(tokens, idx);
                if !is_star_cols && is_star_preceded_by_colon(tokens, idx) {
                    return true;
                }
                let nearest_query_disallows_wildcard = scopes
                    .iter()
                    .rev()
                    .find(|sc| !sc.is_expr_paren)
                    .is_some_and(|sc| sc.in_setop_branch || sc.in_disallowed_wildcard_subquery);
                let is_qual_star = idx >= 2
                    && matches!(tokens.get(idx - 1), Some(RelTok::Dot))
                    && matches!(
                        tokens.get(idx - 2),
                        Some(
                            RelTok::Ident { .. }
                                | RelTok::StrLit { .. }
                                | RelTok::RParen
                                | RelTok::RBracket
                                | RelTok::RBrace
                        )
                    );
                if is_qual_star {
                    if nearest_query_disallows_wildcard
                        || (cur.is_expr_paren && !cur.is_distinct_on_paren)
                        || star_has_unsafe_post_modifier_or_alias(
                            tokens,
                            idx,
                            cur.is_distinct_on_paren || cur.in_order_by,
                        )
                    {
                        return true;
                    }
                } else if cur.is_distinct_on_paren {
                    let is_distinct_on_item_star = idx > 0
                        && match &tokens[idx - 1] {
                            RelTok::LParen | RelTok::Comma => true,
                            RelTok::Ident {
                                lower: kw,
                                quoted: false,
                                ..
                            } if !is_non_keyword_rel_pos(tokens, idx - 1) => {
                                matches!(kw.as_str(), "not" | "distinct" | "all")
                            }
                            _ => false,
                        };
                    if is_distinct_on_item_star
                        && !is_star_cols
                        && (nearest_query_disallows_wildcard
                            || star_has_unsafe_post_modifier_or_alias(tokens, idx, true))
                    {
                        return true;
                    }
                } else if cur.is_expr_paren {
                    let is_paren_or_arg_star = idx > 0
                        && match &tokens[idx - 1] {
                            RelTok::LParen | RelTok::LBracket | RelTok::LBrace | RelTok::Comma => {
                                true
                            }
                            RelTok::Ident {
                                lower: kw,
                                quoted: false,
                                ..
                            } if !is_non_keyword_rel_pos(tokens, idx - 1) => {
                                matches!(kw.as_str(), "not" | "distinct" | "all")
                            }
                            _ => false,
                        };
                    let is_count_star = idx >= 2
                        && matches!(tokens.get(idx - 1), Some(RelTok::LParen))
                        && matches!(
                            tokens.get(idx - 2),
                            Some(RelTok::Ident { lower: fn_kw, .. })
                                if fn_kw == "count" && !is_preceded_by_non_schema_dot(tokens, idx - 2)
                        )
                        && matches!(tokens.get(idx + 1), Some(RelTok::RParen));
                    if is_paren_or_arg_star && !is_count_star && !is_star_cols {
                        return true;
                    }
                } else if !in_from {
                    let prev_starts_bare_star = prev_rparen_was_distinct_on
                        || idx == 0
                        || match &tokens[idx - 1] {
                            RelTok::Comma => cur.in_select_list || cur.in_order_by,
                            RelTok::Ident {
                                lower: kw,
                                quoted: false,
                                ..
                            } if !is_non_keyword_rel_pos(tokens, idx - 1) => matches!(
                                kw.as_str(),
                                "select"
                                    | "distinct"
                                    | "all"
                                    | "not"
                                    | "by"
                                    | "where"
                                    | "having"
                                    | "qualify"
                                    | "returning"
                            ),
                            _ => false,
                        };
                    if prev_starts_bare_star
                        && !is_star_cols
                        && (cur.in_setop_branch
                            || cur.in_disallowed_wildcard_subquery
                            || star_has_unsafe_post_modifier_or_alias(tokens, idx, cur.in_order_by))
                    {
                        return true;
                    }
                }
                prev_rparen_was_distinct_on = false;
                idx += 1;
                continue;
            }
            _ => {}
        }

        prev_rparen_was_distinct_on = false;
        if cur.is_expr_paren {
            idx += 1;
            continue;
        }

        if let RelTok::Ident {
            lower,
            quoted: false,
            ..
        } = &tokens[idx]
        {
            if !is_non_keyword_rel_pos(tokens, idx) {
                if lower == "select" {
                    if let Some(top) = scopes.last_mut() {
                        top.branch_saw_select = true;
                        top.in_select_list = true;
                        top.in_order_by = false;
                    }
                    in_from = false;
                    expect_rel = false;
                    idx += 1;
                    continue;
                }
                if lower == "from" && !is_rel_distinct_from_op(tokens, idx) {
                    if let Some(top) = scopes.last_mut() {
                        top.in_select_list = false;
                        top.in_order_by = false;
                        top.branch_saw_from = true;
                    }
                    in_from = true;
                    expect_rel = true;
                    idx += 1;
                    continue;
                }
                if lower == "join" {
                    if let Some(top) = scopes.last_mut() {
                        top.in_select_list = false;
                        top.in_order_by = false;
                    }
                    in_from = true;
                    expect_rel = true;
                    idx += 1;
                    continue;
                }
                if lower == "table" {
                    if cur.in_setop_branch || cur.in_disallowed_wildcard_subquery {
                        return true;
                    }
                    if let Some(top) = scopes.last_mut() {
                        top.in_select_list = false;
                        top.in_order_by = false;
                    }
                    in_from = true;
                    expect_rel = true;
                    idx += 1;
                    continue;
                }
                if matches!(lower.as_str(), "union" | "intersect" | "except") {
                    if cur.branch_saw_from
                        && !cur.branch_saw_select
                        && (cur.in_setop_branch || cur.in_disallowed_wildcard_subquery)
                    {
                        return true;
                    }
                    if let Some(top) = scopes.last_mut() {
                        top.in_setop_branch = true;
                        top.in_select_list = false;
                        top.in_order_by = false;
                        top.branch_saw_select = false;
                        top.branch_saw_from = false;
                    }
                    in_from = false;
                    expect_rel = false;
                    idx += 1;
                    continue;
                }
                if matches!(
                    lower.as_str(),
                    "where"
                        | "group"
                        | "having"
                        | "window"
                        | "qualify"
                        | "order"
                        | "limit"
                        | "offset"
                        | "fetch"
                        | "into"
                ) && !is_rel_within_group_clause(tokens, idx)
                {
                    if let Some(top) = scopes.last_mut() {
                        top.in_select_list = false;
                        top.in_order_by = lower == "order";
                    }
                    in_from = false;
                    expect_rel = false;
                    idx += 1;
                    continue;
                }
                if in_from && matches!(lower.as_str(), "on" | "using") {
                    expect_rel = false;
                    idx += 1;
                    continue;
                }
            }
        }

        if in_from && matches!(tokens[idx], RelTok::Comma) {
            expect_rel = true;
            idx += 1;
            continue;
        }

        if expect_rel {
            if let RelTok::Ident {
                lower,
                quoted,
                followed_by_dot,
                followed_by_open_paren,
            } = &tokens[idx]
            {
                if !*quoted && matches!(lower.as_str(), "lateral" | "only") {
                    idx += 1;
                    continue;
                }
                if *followed_by_dot {
                    idx += 1;
                    continue;
                }
                if *followed_by_open_paren && matches!(tokens.get(idx + 1), Some(RelTok::LParen)) {
                    scopes.push(WildcardScope {
                        delim: ScopeDelim::Paren,
                        is_expr_paren: true,
                        is_distinct_on_paren: false,
                        saved_in_from: in_from,
                        in_setop_branch: false,
                        in_disallowed_wildcard_subquery: false,
                        branch_saw_select: false,
                        branch_saw_from: false,
                        in_select_list: false,
                        in_order_by: false,
                    });
                    expect_rel = false;
                    idx += 2;
                    continue;
                }
                expect_rel = false;
                idx += 1;
                continue;
            }
            if !matches!(tokens[idx], RelTok::Dot) {
                expect_rel = false;
            }
        }

        idx += 1;
    }

    scopes.first().is_some_and(|root| {
        root.branch_saw_from
            && !root.branch_saw_select
            && (root.in_setop_branch || root.in_disallowed_wildcard_subquery)
    })
}

fn has_pii_sconst_identifier(tokens: &[RelTok]) -> bool {
    for (idx, tok) in tokens.iter().enumerate() {
        match tok {
            RelTok::StrLit { lower } => {
                if idx > 0
                    && matches!(
                        tokens.get(idx - 1),
                        Some(RelTok::Ident {
                            lower: prev_kw,
                            quoted: false,
                            ..
                        }) if prev_kw == "as" && !is_non_keyword_rel_pos(tokens, idx - 1)
                    )
                    && (is_pii_identifier(lower) || is_extra_column_ident(lower))
                {
                    return true;
                }
            }
            RelTok::Ident {
                lower,
                quoted: false,
                ..
            } if !is_non_keyword_rel_pos(tokens, idx) => {
                let lp_opt = if lower == "rename" {
                    matches!(tokens.get(idx + 1), Some(RelTok::LParen)).then_some(idx + 1)
                } else if lower == "using" {
                    if matches!(tokens.get(idx + 1), Some(RelTok::LParen)) {
                        Some(idx + 1)
                    } else if matches!(
                        tokens.get(idx + 1),
                        Some(RelTok::Ident {
                            lower: k_kw,
                            quoted: false,
                            ..
                        }) if k_kw == "key"
                    ) && matches!(tokens.get(idx + 2), Some(RelTok::LParen))
                    {
                        Some(idx + 2)
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(lp_idx) = lp_opt {
                    let Some(rp_idx) = find_matching_rel_rparen(tokens, lp_idx) else {
                        return true;
                    };
                    for inner_tok in &tokens[lp_idx + 1..rp_idx] {
                        if let RelTok::StrLit { lower: inner_lit } = inner_tok {
                            if is_pii_identifier(inner_lit) || is_extra_column_ident(inner_lit) {
                                return true;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    false
}

fn references_whole_row_relation_struct(tokens: &[RelTok]) -> bool {
    if has_pii_sconst_identifier(tokens) {
        return true;
    }
    let mut declared_relations = std::collections::BTreeSet::new();
    let mut decl_indices = std::collections::BTreeSet::new();
    let mut cte_body_lparens = std::collections::BTreeSet::new();
    // (delim, was_from_rel_paren, saved_in_from, is_scalar_expr_paren)
    let mut paren_frames: Vec<(ScopeDelim, bool, bool, bool)> = Vec::new();
    let mut in_from = false;
    let mut expect_rel = false;
    let mut expect_opt_alias = false;

    let mut idx = 0usize;
    while idx < tokens.len() {
        let in_scalar_paren = paren_frames.last().is_some_and(|f| f.3);

        if let RelTok::Ident {
            lower,
            quoted: false,
            ..
        } = &tokens[idx]
        {
            let prev_allows_with = idx == 0
                || matches!(tokens.get(idx - 1), Some(RelTok::LParen))
                || matches!(
                    tokens.get(idx - 1),
                    Some(RelTok::Ident {
                        lower: kw,
                        quoted: false,
                        ..
                    }) if matches!(
                        kw.as_str(),
                        "union" | "all" | "distinct" | "intersect" | "except" | "name"
                    )
                );
            if lower == "with" && prev_allows_with && !is_non_keyword_rel_pos(tokens, idx) {
                let mut k = idx + 1;
                if matches!(
                    tokens.get(k),
                    Some(RelTok::Ident {
                        lower: kw,
                        quoted: false,
                        ..
                    }) if kw == "recursive"
                ) {
                    k += 1;
                }
                while let Some(
                    RelTok::Ident {
                        lower: cte_name, ..
                    }
                    | RelTok::StrLit { lower: cte_name },
                ) = tokens.get(k)
                {
                    let mut after_name = k + 1;
                    let has_col_alias_list = matches!(tokens.get(after_name), Some(RelTok::LParen));
                    if has_col_alias_list {
                        let Some(col_close) = find_matching_rel_rparen(tokens, after_name) else {
                            break;
                        };
                        after_name = col_close + 1;
                    }
                    if !matches!(
                        tokens.get(after_name),
                        Some(RelTok::Ident {
                            lower: kw,
                            quoted: false,
                            ..
                        }) if kw == "as" && !is_non_keyword_rel_pos(tokens, after_name)
                    ) {
                        break;
                    }
                    let mut body_open = after_name + 1;
                    if matches!(
                        tokens.get(body_open),
                        Some(RelTok::Ident {
                            lower: kw,
                            quoted: false,
                            ..
                        }) if kw == "not"
                    ) {
                        body_open += 1;
                    }
                    if matches!(
                        tokens.get(body_open),
                        Some(RelTok::Ident {
                            lower: kw,
                            quoted: false,
                            ..
                        }) if kw == "materialized"
                    ) {
                        body_open += 1;
                    }
                    if !matches!(tokens.get(body_open), Some(RelTok::LParen)) {
                        break;
                    }
                    let Some(body_close) = find_matching_rel_rparen(tokens, body_open) else {
                        break;
                    };
                    if has_col_alias_list {
                        return true;
                    }
                    cte_body_lparens.insert(body_open);
                    declared_relations.insert(cte_name.clone());
                    decl_indices.insert(k);
                    if matches!(tokens.get(body_close + 1), Some(RelTok::Comma)) {
                        k = body_close + 2;
                        continue;
                    }
                    break;
                }
            }
        }

        match &tokens[idx] {
            RelTok::LParen => {
                let mut look = idx + 1;
                while matches!(tokens.get(look), Some(RelTok::LParen)) {
                    look += 1;
                }
                let is_trim_from = look == idx + 1
                    && matches!(
                        tokens.get(look),
                        Some(RelTok::Ident {
                            lower: kw,
                            quoted: false,
                            ..
                        }) if kw == "from"
                    )
                    && idx > 0
                    && matches!(
                        tokens.get(idx - 1),
                        Some(RelTok::Ident {
                            lower: fn_kw,
                            quoted: false,
                            ..
                        }) if matches!(fn_kw.as_str(), "trim" | "btrim" | "ltrim" | "rtrim")
                    );
                let has_subquery_head = !is_trim_from
                    && matches!(
                        tokens.get(look),
                        Some(RelTok::Ident {
                            lower: kw,
                            quoted: false,
                            ..
                        }) if matches!(kw.as_str(), "select" | "with" | "values" | "from" | "table")
                    );
                if expect_rel && !(has_subquery_head && look == idx + 1) {
                    paren_frames.push((ScopeDelim::Paren, true, in_from, false));
                    in_from = true;
                    expect_rel = true;
                    expect_opt_alias = false;
                } else if has_subquery_head {
                    paren_frames.push((ScopeDelim::Paren, expect_rel, in_from, false));
                    in_from = false;
                    expect_rel = false;
                    expect_opt_alias = false;
                } else {
                    paren_frames.push((ScopeDelim::Paren, false, in_from, true));
                    expect_rel = false;
                    expect_opt_alias = false;
                }
                idx += 1;
                continue;
            }
            RelTok::LBracket | RelTok::LBrace => {
                let delim = if matches!(tokens[idx], RelTok::LBracket) {
                    ScopeDelim::Bracket
                } else {
                    ScopeDelim::Brace
                };
                paren_frames.push((delim, false, in_from, true));
                expect_rel = false;
                expect_opt_alias = false;
                idx += 1;
                continue;
            }
            RelTok::RParen => {
                let Some((delim, was_from_rel_paren, saved_in_from, _)) = paren_frames.pop() else {
                    return true;
                };
                if delim != ScopeDelim::Paren {
                    return true;
                }
                in_from = saved_in_from;
                expect_rel = false;
                expect_opt_alias = was_from_rel_paren;
                idx += 1;
                continue;
            }
            RelTok::RBracket | RelTok::RBrace => {
                let expected = if matches!(tokens[idx], RelTok::RBracket) {
                    ScopeDelim::Bracket
                } else {
                    ScopeDelim::Brace
                };
                let Some((delim, _, saved_in_from, _)) = paren_frames.pop() else {
                    return true;
                };
                if delim != expected {
                    return true;
                }
                in_from = saved_in_from;
                expect_rel = false;
                expect_opt_alias = false;
                idx += 1;
                continue;
            }
            RelTok::Semi => {
                in_from = false;
                expect_rel = false;
                expect_opt_alias = false;
                idx += 1;
                continue;
            }
            _ => {}
        }

        if in_scalar_paren {
            idx += 1;
            continue;
        }

        if let RelTok::Ident {
            lower,
            quoted: false,
            ..
        } = &tokens[idx]
        {
            if !is_non_keyword_rel_pos(tokens, idx) {
                if (lower == "from" && !is_rel_distinct_from_op(tokens, idx))
                    || lower == "join"
                    || lower == "table"
                {
                    in_from = true;
                    expect_rel = true;
                    expect_opt_alias = false;
                    idx += 1;
                    continue;
                }
                if in_from
                    && matches!(
                        lower.as_str(),
                        "select"
                            | "where"
                            | "group"
                            | "having"
                            | "window"
                            | "qualify"
                            | "order"
                            | "limit"
                            | "offset"
                            | "fetch"
                            | "union"
                            | "intersect"
                            | "except"
                    )
                    && !is_rel_within_group_clause(tokens, idx)
                {
                    in_from = false;
                    expect_rel = false;
                    expect_opt_alias = false;
                    idx += 1;
                    continue;
                }
                if in_from && matches!(lower.as_str(), "on" | "using") {
                    expect_rel = false;
                    expect_opt_alias = false;
                    idx += 1;
                    continue;
                }
            }
        }

        if in_from && matches!(tokens[idx], RelTok::Comma) {
            expect_rel = true;
            expect_opt_alias = false;
            idx += 1;
            continue;
        }

        if expect_rel {
            if let RelTok::Ident {
                lower,
                quoted,
                followed_by_dot,
                followed_by_open_paren,
            } = &tokens[idx]
            {
                if !*quoted && matches!(lower.as_str(), "lateral" | "only") {
                    idx += 1;
                    continue;
                }
                if *followed_by_dot {
                    decl_indices.insert(idx);
                    idx += 1;
                    continue;
                }
                if *followed_by_open_paren && matches!(tokens.get(idx + 1), Some(RelTok::LParen)) {
                    decl_indices.insert(idx);
                    paren_frames.push((ScopeDelim::Paren, true, in_from, true));
                    expect_rel = false;
                    expect_opt_alias = false;
                    idx += 2;
                    continue;
                }
                declared_relations.insert(lower.clone());
                decl_indices.insert(idx);
                expect_rel = false;
                expect_opt_alias = true;
                idx += 1;
                continue;
            }
            if let RelTok::StrLit { lower } = &tokens[idx] {
                declared_relations.insert(lower.clone());
                decl_indices.insert(idx);
                expect_rel = false;
                expect_opt_alias = true;
                idx += 1;
                continue;
            }
            if !matches!(tokens[idx], RelTok::Dot) {
                expect_rel = false;
            }
            idx += 1;
            continue;
        }

        if expect_opt_alias {
            if matches!(tokens[idx], RelTok::Star) {
                idx += 1;
                continue;
            }
            if let RelTok::Ident { lower, quoted, .. } = &tokens[idx] {
                if !*quoted && lower == "as" && !is_non_keyword_rel_pos(tokens, idx) {
                    if let Some(
                        RelTok::Ident {
                            lower: alias_lower, ..
                        }
                        | RelTok::StrLit { lower: alias_lower },
                    ) = tokens.get(idx + 1)
                    {
                        if matches!(tokens.get(idx + 2), Some(RelTok::LParen)) {
                            return true;
                        }
                        declared_relations.insert(alias_lower.clone());
                        decl_indices.insert(idx + 1);
                        expect_opt_alias = false;
                        idx += 2;
                        continue;
                    }
                } else if *quoted || !is_from_alias_stop_keyword(lower) {
                    if matches!(tokens.get(idx + 1), Some(RelTok::LParen)) {
                        return true;
                    }
                    declared_relations.insert(lower.clone());
                    decl_indices.insert(idx);
                    expect_opt_alias = false;
                    idx += 1;
                    continue;
                }
            } else if let RelTok::StrLit { lower: alias_lower } = &tokens[idx] {
                if matches!(tokens.get(idx + 1), Some(RelTok::LParen)) {
                    return true;
                }
                declared_relations.insert(alias_lower.clone());
                decl_indices.insert(idx);
                expect_opt_alias = false;
                idx += 1;
                continue;
            }
            expect_opt_alias = false;
        }

        idx += 1;
    }

    if !paren_frames.is_empty()
        || has_positional_wildcard_subquery_or_setop(tokens, &cte_body_lparens)
    {
        return true;
    }

    for (idx, tok) in tokens.iter().enumerate() {
        if let RelTok::Ident {
            lower,
            followed_by_dot,
            ..
        } = tok
        {
            let is_implicit_subquery_rel = lower == "unnamed_subquery"
                || lower == "unnamed_query"
                || lower
                    .strip_prefix("unnamed_subquery")
                    .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                || lower
                    .strip_prefix("unnamed_query")
                    .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()));
            if decl_indices.contains(&idx)
                || !(declared_relations.contains(lower) || is_implicit_subquery_rel)
            {
                continue;
            }
            if idx > 0
                && matches!(
                    tokens.get(idx - 1),
                    Some(RelTok::Ident {
                        lower: prev_kw,
                        quoted: false,
                        ..
                    }) if prev_kw == "as" && !is_non_keyword_rel_pos(tokens, idx - 1)
                )
            {
                continue;
            }
            if !*followed_by_dot {
                return true;
            }
            if matches!(tokens.get(idx + 1), Some(RelTok::Dot))
                && matches!(
                    tokens.get(idx + 2),
                    Some(RelTok::Ident {
                        followed_by_open_paren: true,
                        ..
                    })
                )
            {
                return true;
            }
        }
    }
    false
}

/// Single-pass `O(N)` DuckDB/PostgreSQL SQL & filter-expression lexical scanner.
/// Fails closed (`true`) on unterminated comments, quotes, escapes, `UESCAPE`, or brackets.
fn sql_or_filter_references_pii(text: &str) -> bool {
    if text.contains('\0') {
        return true;
    }
    let s = trim_sql_ws(text);
    if s.is_empty() {
        return false;
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut bracket_depth = 0u32;
    let mut brace_depth = 0u32;
    let mut paren_depth = 0u32;
    let mut case_depth = 0u32;
    let mut paren_stack: Vec<(ParenKind, bool)> = Vec::new();
    let mut pending_call = PendingCallKind::None;
    let mut pending_extract_dot_chain = false;
    let mut prev_was_dot = false;
    let mut rel_tokens: Vec<RelTok> = Vec::new();
    let mut subscript_depths: Vec<u32> = Vec::new();
    let mut brace_stack: Vec<(u32, u32, bool)> = Vec::new();
    let mut pending_extract_mode: Option<ExtractArgMode> = None;
    let mut extract_stack: Vec<ExtractFrame> = Vec::new();
    let mut pending_columns_fn = false;
    let mut columns_fn_depth: Option<u32> = None;
    let mut columns_arg_count = 0u32;
    let mut json_arrow_paren_depth: Option<u32> = None;
    let mut json_arrow_list_depth: Option<u32> = None;
    let mut last_sig = LastSig::Other;

    while i < bytes.len() {
        // 1. ASCII / UTF-8 whitespace (preserves `last_sig`, `pending_extract_fn`, `pending_columns_fn`)
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes[i] >= 0x80 {
            if let Some(ch) = s.get(i..).and_then(|tail| tail.chars().next()) {
                if is_sql_unicode_ws(ch) {
                    i += ch.len_utf8();
                    continue;
                }
            }
        }

        // 2. `--` line comments (terminated by `\n` or `\r` per PostgreSQL/DuckDB `libpg_query`)
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                i += 1;
            }
            continue;
        }

        // 3. `/* ... */` nested block comments (fail closed if unclosed at EOF)
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1u32;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth > 0 {
                return true;
            }
            continue;
        }

        let in_subscript = !subscript_depths.is_empty();
        let in_brace_key = brace_stack.last().is_some_and(|b| b.2);
        let in_arrow_rhs = last_sig == LastSig::JsonArrow
            || json_arrow_paren_depth.is_some()
            || json_arrow_list_depth.is_some();
        let in_extract_key_arg = extract_stack.iter().any(|f| f.arg_idx >= 1);
        let check_key_ctx = in_subscript || in_arrow_rhs || !extract_stack.is_empty();

        // 4. `'...'`, `E'...'` / `e'...'`, and `U&'...'` / `u&'...'` string literals,
        //    folding ISO/IEC 9075 / DuckDB `libpg_query` adjacent single-quoted continuations
        //    across whitespace and SQL comments (`'a'\n'b'`, `'a' -- c\n'b'`, etc.).
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum QuoteMode {
            Standard,
            Backslash,
            Unicode,
        }
        let initial_quote_mode = if matches!(bytes[i], b'U' | b'u')
            && bytes.get(i + 1) == Some(&b'&')
            && bytes.get(i + 2) == Some(&b'\'')
        {
            i += 3;
            Some(QuoteMode::Unicode)
        } else if matches!(bytes[i], b'E' | b'e') && bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
            Some(QuoteMode::Backslash)
        } else if bytes[i] == b'\'' {
            i += 1;
            Some(QuoteMode::Standard)
        } else {
            None
        };
        if let Some(base_mode) = initial_quote_mode {
            let mut captured = Some(String::new());
            let mut seg_mode = base_mode;
            loop {
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            if let Some(buf) = captured.as_mut() {
                                buf.push('\'');
                            }
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else if seg_mode == QuoteMode::Unicode && bytes[i] == b'\\' {
                        let mut tmp = String::new();
                        let out = captured.as_mut().unwrap_or(&mut tmp);
                        let Some(next_i) = decode_sql_unicode_escape(bytes, i, out) else {
                            return true;
                        };
                        i = next_i;
                    } else if seg_mode == QuoteMode::Backslash && bytes[i] == b'\\' {
                        let Some(next_i) = decode_sql_e_escape(s, i, &mut captured) else {
                            return true;
                        };
                        i = next_i;
                    } else if let Some(ch) = s.get(i..).and_then(|tail| tail.chars().next()) {
                        if let Some(buf) = captured.as_mut() {
                            buf.push(ch);
                        }
                        i += ch.len_utf8();
                    } else {
                        return true;
                    }
                }
                if !closed {
                    return true;
                }
                let Some(j) = skip_ws_and_comments(s, i) else {
                    return true;
                };
                if bytes.get(j) == Some(&b'\'') {
                    i = j + 1;
                    seg_mode = base_mode;
                } else if matches!(bytes.get(j), Some(b'E' | b'e'))
                    && bytes.get(j + 1) == Some(&b'\'')
                {
                    i = j + 2;
                    seg_mode = QuoteMode::Backslash;
                } else if matches!(bytes.get(j), Some(b'U' | b'u'))
                    && bytes.get(j + 1) == Some(&b'&')
                    && bytes.get(j + 2) == Some(&b'\'')
                {
                    i = j + 3;
                    seg_mode = QuoteMode::Unicode;
                } else {
                    break;
                }
            }
            if let Some(lit) = captured.as_deref() {
                if let Some(d) = columns_fn_depth {
                    if paren_depth != d || columns_arg_count > 0 || columns_arg_references_pii(lit)
                    {
                        return true;
                    }
                    columns_arg_count = 1;
                }
                let in_sub_arrow_brace = in_subscript
                    || in_arrow_rhs
                    || (brace_depth > 0 && next_non_ws_or_comment_is_colon(s, i));
                if literal_references_pii_in_key_or_extract_ctx(
                    lit,
                    in_sub_arrow_brace,
                    &extract_stack,
                ) {
                    return true;
                }
            }
            if (check_key_ctx || columns_fn_depth.is_some() || in_brace_key)
                && skip_ws_and_comments(s, i).is_some_and(|j| bytes.get(j) == Some(&b'['))
            {
                return true;
            }
            if last_sig == LastSig::JsonArrow
                && json_arrow_paren_depth.is_none()
                && json_arrow_list_depth.is_none()
                && next_non_ws_or_comment_is_concat_pipe(s, i)
            {
                return true;
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            rel_tokens.push(RelTok::StrLit {
                lower: trim_sql_ws(captured.as_deref().unwrap_or_default()).to_lowercase(),
            });
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            continue;
        }

        // 5. `$$...$$` and `$tag$...$tag$` DuckDB dollar-quoted string literals
        if bytes[i] == b'$' {
            let tag_end = if bytes.get(i + 1) == Some(&b'$') {
                Some(i + 1)
            } else if bytes.get(i + 1).is_some_and(|b| is_dolq_start(*b)) {
                let mut j = i + 2;
                while j < bytes.len() && is_dolq_cont(bytes[j]) {
                    j += 1;
                }
                (bytes.get(j) == Some(&b'$')).then_some(j)
            } else {
                None
            };
            if let Some(end_dollar) = tag_end {
                let delim = &bytes[i..=end_dollar];
                let body_start = end_dollar + 1;
                let Some(rel) = bytes
                    .get(body_start..)
                    .and_then(|hay| hay.windows(delim.len()).position(|w| w == delim))
                else {
                    return true;
                };
                let body = &s[body_start..body_start + rel];
                let after = body_start + rel + delim.len();
                if let Some(d) = columns_fn_depth {
                    if paren_depth != d || columns_arg_count > 0 || columns_arg_references_pii(body)
                    {
                        return true;
                    }
                    columns_arg_count = 1;
                }
                let in_sub_arrow_brace = in_subscript
                    || in_arrow_rhs
                    || (brace_depth > 0 && next_non_ws_or_comment_is_colon(s, after));
                if literal_references_pii_in_key_or_extract_ctx(
                    body,
                    in_sub_arrow_brace,
                    &extract_stack,
                ) {
                    return true;
                }
                if (check_key_ctx || columns_fn_depth.is_some() || in_brace_key)
                    && skip_ws_and_comments(s, after).is_some_and(|j| bytes.get(j) == Some(&b'['))
                {
                    return true;
                }
                if last_sig == LastSig::JsonArrow
                    && json_arrow_paren_depth.is_none()
                    && json_arrow_list_depth.is_none()
                    && next_non_ws_or_comment_is_concat_pipe(s, after)
                {
                    return true;
                }
                i = after;
                if let Some(top) = paren_stack.last_mut() {
                    top.1 = false;
                }
                rel_tokens.push(RelTok::StrLit {
                    lower: trim_sql_ws(body).to_lowercase(),
                });
                pending_call = PendingCallKind::None;
                pending_extract_mode = None;
                pending_extract_dot_chain = false;
                pending_columns_fn = false;
                prev_was_dot = false;
                last_sig = LastSig::Other;
                continue;
            }
            if columns_fn_depth.is_some() || in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            i += 1;
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            rel_tokens.push(RelTok::Other);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            continue;
        }

        // 6. `"..."`, `` `...` ``, and `U&"..."` / `u&"..."` quoted identifiers
        if (matches!(bytes[i], b'U' | b'u')
            && bytes.get(i + 1) == Some(&b'&')
            && bytes.get(i + 2) == Some(&b'"'))
            || matches!(bytes[i], b'"' | b'`')
        {
            if columns_fn_depth.is_some() || in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            let unicode_escapes = matches!(bytes[i], b'U' | b'u');
            let quote = if unicode_escapes { b'"' } else { bytes[i] };
            i += if unicode_escapes { 3 } else { 1 };
            let mut ident_buf = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        ident_buf.push(quote as char);
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else if unicode_escapes && bytes[i] == b'\\' {
                    let Some(next_i) = decode_sql_unicode_escape(bytes, i, &mut ident_buf) else {
                        return true;
                    };
                    i = next_i;
                } else if let Some(ch) = s.get(i..).and_then(|tail| tail.chars().next()) {
                    ident_buf.push(ch);
                    i += ch.len_utf8();
                } else {
                    return true;
                }
            }
            if !closed || is_pii_identifier(&ident_buf) || is_blocked_sql_keyword(&ident_buf) {
                return true;
            }
            let followed_by_dot =
                skip_ws_and_comments(s, i).is_some_and(|j| bytes.get(j) == Some(&b'.'));
            let followed_by_open_paren = next_non_ws_or_comment_is_open_paren(s, i);
            if is_blind_pii_fn(&ident_buf) && followed_by_open_paren {
                return true;
            }
            let ident_trimmed = trim_sql_ws(&ident_buf);
            let extra_ctx = ExtraExtractCtx {
                paren_stack: &paren_stack,
                extract_stack: &extract_stack,
                bracket_depth,
                brace_depth,
                case_depth,
            };
            if ident_trimmed.eq_ignore_ascii_case("_extra")
                && !extra_is_safely_extracted(s, i, &extra_ctx)
            {
                return true;
            }
            if (in_subscript || in_brace_key)
                && (is_dynamic_key_fn(&ident_buf) || followed_by_open_paren)
            {
                return true;
            }
            let was_dot = prev_was_dot;
            prev_was_dot = false;
            let preserves_trivial_prefix = ident_trimmed.eq_ignore_ascii_case("_extra")
                || followed_by_dot
                || (!was_dot && followed_by_open_paren && is_safe_json_cast_fn(ident_trimmed));
            if !preserves_trivial_prefix {
                if let Some(top) = paren_stack.last_mut() {
                    top.1 = false;
                }
            }
            pending_extract_mode = extract_fn_mode(&ident_buf);
            pending_extract_dot_chain = pending_extract_mode.is_some() && was_dot;
            pending_call = if pending_extract_mode.is_some() {
                PendingCallKind::ExtractFn
            } else if !was_dot && is_safe_json_cast_fn(ident_trimmed) {
                PendingCallKind::SafeJsonCast
            } else {
                PendingCallKind::OtherFn
            };
            pending_columns_fn = ident_trimmed.eq_ignore_ascii_case("columns");
            rel_tokens.push(RelTok::Ident {
                lower: ident_trimmed.to_lowercase(),
                quoted: true,
                followed_by_dot,
                followed_by_open_paren,
            });
            last_sig = LastSig::IdentOrClose;
            continue;
        }

        // 7. `[` ... `]` T-SQL single bracketed PII identifier OR DuckDB `LIST` / subscript
        if bytes[i] == b'[' {
            if columns_fn_depth.is_some() || in_subscript || in_extract_key_arg {
                return true;
            }
            if s.get(i + 1..).is_some_and(peek_simple_bracket_pii) {
                return true;
            }
            bracket_depth = bracket_depth.saturating_add(1);
            if (last_sig == LastSig::JsonArrow || json_arrow_paren_depth.is_some())
                && json_arrow_list_depth.is_none()
            {
                json_arrow_list_depth = Some(bracket_depth);
            } else if last_sig == LastSig::JsonArrow {
                return true;
            }
            if last_sig == LastSig::IdentOrClose {
                subscript_depths.push(bracket_depth);
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            rel_tokens.push(RelTok::LBracket);
            last_sig = LastSig::Other;
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            i += 1;
            continue;
        }
        if bytes[i] == b']' {
            if columns_fn_depth.is_some() || bracket_depth == 0 || last_sig == LastSig::JsonArrow {
                return true;
            }
            if json_arrow_list_depth == Some(bracket_depth) {
                json_arrow_list_depth = None;
                if json_arrow_paren_depth.is_none()
                    && next_non_ws_or_comment_is_concat_pipe(s, i + 1)
                {
                    return true;
                }
            }
            if subscript_depths.last() == Some(&bracket_depth) {
                subscript_depths.pop();
            }
            bracket_depth -= 1;
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            rel_tokens.push(RelTok::RBracket);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::IdentOrClose;
            i += 1;
            continue;
        }

        // 8. Unquoted identifiers (ASCII & non-ASCII UTF-8 per `libpg_query` `scan.l`) & hyphenated filter/header tokens
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' || bytes[i] >= 0x80 {
            if columns_fn_depth.is_some() || in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            let start = i;
            let mut end = start
                + s.get(start..)
                    .and_then(|tail| tail.chars().next())
                    .map_or(1, char::len_utf8);
            while end < bytes.len() {
                if bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'$') {
                    end += 1;
                } else if bytes[end] >= 0x80 {
                    let Some(ch) = s.get(end..).and_then(|tail| tail.chars().next()) else {
                        break;
                    };
                    if is_sql_unicode_ws(ch) {
                        break;
                    }
                    end += ch.len_utf8();
                } else {
                    break;
                }
            }
            let mut hyph_end = end;
            while bytes.get(hyph_end) == Some(&b'-') {
                let seg_start = hyph_end + 1;
                let Some(&next) = bytes.get(seg_start) else {
                    break;
                };
                if !(next.is_ascii_alphanumeric() || next == b'_') {
                    break;
                }
                if (matches!(next, b'E' | b'e') && bytes.get(seg_start + 1) == Some(&b'\''))
                    || (matches!(next, b'U' | b'u')
                        && bytes.get(seg_start + 1) == Some(&b'&')
                        && matches!(bytes.get(seg_start + 2), Some(b'"' | b'\'')))
                {
                    break;
                }
                hyph_end = seg_start + 1;
                while hyph_end < bytes.len()
                    && (bytes[hyph_end].is_ascii_alphanumeric() || bytes[hyph_end] == b'_')
                {
                    hyph_end += 1;
                }
            }
            if hyph_end > end {
                let hyph_span = &s[start..hyph_end];
                if is_pii_identifier(hyph_span)
                    || hyph_span
                        .split('-')
                        .any(|seg| is_pii_key_exact(seg) || is_extra_column_ident(seg))
                {
                    return true;
                }
            }
            let token = &s[start..end];
            if is_pii_identifier(token) || is_blocked_sql_keyword(token) {
                return true;
            }
            let followed_by_dot =
                skip_ws_and_comments(s, end).is_some_and(|j| bytes.get(j) == Some(&b'.'));
            let followed_by_open_paren = next_non_ws_or_comment_is_open_paren(s, end);
            if is_blind_pii_fn(token) && followed_by_open_paren {
                return true;
            }
            if token.eq_ignore_ascii_case("case") {
                case_depth = case_depth.saturating_add(1);
            } else if token.eq_ignore_ascii_case("end") {
                case_depth = case_depth.saturating_sub(1);
            }
            let extra_ctx = ExtraExtractCtx {
                paren_stack: &paren_stack,
                extract_stack: &extract_stack,
                bracket_depth,
                brace_depth,
                case_depth,
            };
            if token.eq_ignore_ascii_case("_extra")
                && !extra_is_safely_extracted(s, end, &extra_ctx)
            {
                return true;
            }
            if (in_subscript || in_brace_key)
                && (is_dynamic_key_fn(token) || followed_by_open_paren)
            {
                return true;
            }
            let was_dot = prev_was_dot;
            prev_was_dot = false;
            let preserves_trivial_prefix = token.eq_ignore_ascii_case("_extra")
                || followed_by_dot
                || (!was_dot && followed_by_open_paren && is_safe_json_cast_fn(token));
            if !preserves_trivial_prefix {
                if let Some(top) = paren_stack.last_mut() {
                    top.1 = false;
                }
            }
            pending_extract_mode = extract_fn_mode(token);
            pending_extract_dot_chain = pending_extract_mode.is_some() && was_dot;
            pending_call = if pending_extract_mode.is_some() {
                PendingCallKind::ExtractFn
            } else if !was_dot && is_safe_json_cast_fn(token) {
                PendingCallKind::SafeJsonCast
            } else if !was_dot && is_non_call_sql_keyword(token) {
                PendingCallKind::None
            } else {
                PendingCallKind::OtherFn
            };
            pending_columns_fn = token.eq_ignore_ascii_case("columns");
            rel_tokens.push(RelTok::Ident {
                lower: token.to_lowercase(),
                quoted: false,
                followed_by_dot,
                followed_by_open_paren,
            });
            last_sig = if !is_non_keyword_rel_pos(&rel_tokens, rel_tokens.len() - 1)
                && is_non_subscriptable_sql_keyword(token)
            {
                LastSig::Other
            } else {
                LastSig::IdentOrClose
            };
            i = end;
            continue;
        }

        // 9. Strict single-literal `COLUMNS(...)` gate for all non-comment/non-literal tokens
        if let Some(d) = columns_fn_depth {
            if bytes[i] == b')' && paren_depth == d && columns_arg_count == 1 {
                columns_fn_depth = None;
                columns_arg_count = 0;
                paren_depth = paren_depth.saturating_sub(1);
                let _ = paren_stack.pop();
                rel_tokens.push(RelTok::RParen);
                pending_call = PendingCallKind::None;
                pending_extract_mode = None;
                pending_extract_dot_chain = false;
                pending_columns_fn = false;
                prev_was_dot = false;
                last_sig = LastSig::IdentOrClose;
                i += 1;
                continue;
            }
            return true;
        }

        // 10. Parens, braces, JSON arrows (`->`, `->>`, `#>`, `#>>`) & other punctuation/digits
        if bytes[i] == b'(' {
            if matches!(
                pending_call,
                PendingCallKind::ExtractFn | PendingCallKind::OtherFn
            ) {
                if let Some(top) = paren_stack.last_mut() {
                    top.1 = false;
                }
            }
            let pkind = match pending_call {
                PendingCallKind::None => ParenKind::PlainGroup,
                PendingCallKind::SafeJsonCast => ParenKind::SafeJsonCast,
                PendingCallKind::ExtractFn => ParenKind::ExtractFn,
                PendingCallKind::OtherFn => ParenKind::OtherFn,
            };
            paren_stack.push((pkind, true));
            paren_depth = paren_depth.saturating_add(1);
            if let Some(mode) = pending_extract_mode {
                extract_stack.push(ExtractFrame {
                    paren_depth,
                    bracket_depth,
                    brace_depth,
                    arg_idx: u32::from(pending_extract_dot_chain),
                    mode,
                });
            }
            if pending_columns_fn && columns_fn_depth.is_none() {
                columns_fn_depth = Some(paren_depth);
                columns_arg_count = 0;
            }
            if last_sig == LastSig::JsonArrow && json_arrow_paren_depth.is_none() {
                json_arrow_paren_depth = Some(paren_depth);
            }
            rel_tokens.push(RelTok::LParen);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            i += 1;
            continue;
        }
        if bytes[i] == b')' {
            if last_sig == LastSig::JsonArrow {
                return true;
            }
            if extract_stack
                .last()
                .is_some_and(|f| f.paren_depth == paren_depth)
            {
                extract_stack.pop();
            }
            if json_arrow_paren_depth == Some(paren_depth) {
                json_arrow_paren_depth = None;
                if next_non_ws_or_comment_is_concat_pipe(s, i + 1) {
                    return true;
                }
            }
            paren_depth = paren_depth.saturating_sub(1);
            let _ = paren_stack.pop();
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            rel_tokens.push(RelTok::RParen);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::IdentOrClose;
            i += 1;
            continue;
        }
        if bytes[i] == b'.' {
            if in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            if last_sig != LastSig::IdentOrClose {
                if let Some(top) = paren_stack.last_mut() {
                    top.1 = false;
                }
            }
            rel_tokens.push(RelTok::Dot);
            prev_was_dot = true;
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            last_sig = LastSig::Other;
            i += 1;
            continue;
        }
        if bytes[i] == b'{' {
            if in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            brace_depth = brace_depth.saturating_add(1);
            brace_stack.push((paren_depth, bracket_depth, true));
            rel_tokens.push(RelTok::LBrace);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            i += 1;
            continue;
        }
        if bytes[i] == b'}' {
            if brace_depth == 0 || in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            brace_depth = brace_depth.saturating_sub(1);
            brace_stack.pop();
            rel_tokens.push(RelTok::RBrace);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::IdentOrClose;
            i += 1;
            continue;
        }
        if matches!(bytes[i], b'-' | b'#') && bytes.get(i + 1) == Some(&b'>') {
            if in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            i += if bytes.get(i + 2) == Some(&b'>') {
                3
            } else {
                2
            };
            rel_tokens.push(RelTok::Other);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::JsonArrow;
            continue;
        }
        if bytes[i] == b'#' {
            return true;
        }
        if bytes[i].is_ascii_digit() {
            if in_extract_key_arg {
                return true;
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            i = scan_rel_digits(bytes, i);
            if i < bytes.len() && bytes[i] == b'.' && bytes.get(i + 1) != Some(&b'.') {
                i += 1;
                if i < bytes.len() && bytes[i].is_ascii_digit() {
                    i = scan_rel_digits(bytes, i);
                }
            }
            if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
                if i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
                    i = scan_rel_digits(bytes, i + 1);
                } else if i + 2 < bytes.len()
                    && matches!(bytes[i + 1], b'+' | b'-')
                    && bytes[i + 2].is_ascii_digit()
                {
                    i = scan_rel_digits(bytes, i + 2);
                }
            }
            if last_sig == LastSig::JsonArrow
                && json_arrow_paren_depth.is_none()
                && json_arrow_list_depth.is_none()
                && next_non_ws_or_comment_is_concat_pipe(s, i)
            {
                return true;
            }
            rel_tokens.push(RelTok::Other);
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            continue;
        }
        if bytes[i] == b',' {
            if in_subscript
                || last_sig == LastSig::JsonArrow
                || (json_arrow_paren_depth.is_some() && json_arrow_list_depth.is_none())
            {
                return true;
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            if let Some(top) = extract_stack.last_mut() {
                if top.paren_depth == paren_depth
                    && top.bracket_depth == bracket_depth
                    && top.brace_depth == brace_depth
                {
                    top.arg_idx = top.arg_idx.saturating_add(1);
                    if top.arg_idx >= 2
                        && matches!(
                            top.mode,
                            ExtractArgMode::JsonContainsNeedle | ExtractArgMode::JsonStructSchema
                        )
                    {
                        return true;
                    }
                }
            }
            if let Some(top) = brace_stack.last_mut() {
                if top.0 == paren_depth && top.1 == bracket_depth {
                    top.2 = true;
                }
            }
            rel_tokens.push(RelTok::Comma);
            i += 1;
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            continue;
        }
        if bytes[i] == b':' {
            if in_subscript || in_arrow_rhs || in_extract_key_arg {
                return true;
            }
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            if bytes.get(i + 1) == Some(&b':') {
                if bytes.get(i + 2) == Some(&b':') {
                    while i < bytes.len() && bytes[i] == b':' {
                        i += 1;
                    }
                    rel_tokens.push(RelTok::Other);
                } else {
                    i += 2;
                    rel_tokens.push(RelTok::DoubleColon);
                }
            } else {
                if let Some(top) = brace_stack.last_mut() {
                    if top.0 == paren_depth && top.1 == bracket_depth {
                        top.2 = false;
                    }
                }
                i += 1;
                rel_tokens.push(RelTok::Colon);
            }
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            continue;
        }
        if bytes[i] == b'|'
            && bytes.get(i + 1) == Some(&b'|')
            && (in_subscript || in_brace_key || in_arrow_rhs || in_extract_key_arg)
        {
            return true;
        }
        if in_subscript || in_arrow_rhs || in_extract_key_arg {
            return true;
        }
        if bytes[i] == b';' {
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            rel_tokens.push(RelTok::Semi);
            i += 1;
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            continue;
        }
        if bytes[i] == b'*' {
            if let Some(top) = paren_stack.last_mut() {
                top.1 = false;
            }
            if bytes.get(i + 1) == Some(&b'*') {
                rel_tokens.push(RelTok::Other);
                i += 2;
            } else {
                rel_tokens.push(RelTok::Star);
                i += 1;
            }
            pending_call = PendingCallKind::None;
            pending_extract_mode = None;
            pending_extract_dot_chain = false;
            pending_columns_fn = false;
            prev_was_dot = false;
            last_sig = LastSig::Other;
            continue;
        }

        if let Some(top) = paren_stack.last_mut() {
            top.1 = false;
        }
        rel_tokens.push(RelTok::Other);
        i += s
            .get(i..)
            .and_then(|tail| tail.chars().next())
            .map_or(1, char::len_utf8);
        pending_call = PendingCallKind::None;
        pending_extract_mode = None;
        pending_extract_dot_chain = false;
        pending_columns_fn = false;
        prev_was_dot = false;
        last_sig = LastSig::Other;
    }

    bracket_depth > 0
        || brace_depth > 0
        || columns_fn_depth.is_some()
        || references_whole_row_relation_struct(&rel_tokens)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FilterSlot {
    /// Root / filter-container context: permits strict allowlisted literal suppression.
    General,
    /// Sticky context inside `_view_extras` or any query/SQL/expression/meta key:
    /// NEVER permits `NonPiiLiteralValue` suppression anywhere in its subtree.
    QueryOrExtras,
    /// Value of a column or ambiguous selector key: checked via `is_pii_identifier` + SQL scanner.
    FieldSelector,
    /// Verified scalar comparison literal (`value`/`values`/`include`/`exclude`, or safe pill `id`)
    /// paired with an unambiguous non-PII column selector.
    NonPiiLiteralValue,
}

const COLUMN_SELECTOR_KEYS: &[&str] = &["col", "column", "field", "field_name", "dimension"];

const AMBIGUOUS_SELECTOR_KEYS: &[&str] = &["name", "key", "attr", "attribute", "lhs", "left"];

const SCALAR_LITERAL_VALUE_KEYS: &[&str] = &["value", "values", "include", "exclude"];

const ALLOWED_PILL_OBJECT_KEYS: &[&str] = &[
    "id",
    "col",
    "column",
    "field",
    "field_name",
    "dimension",
    "mode",
    "op",
    "operator",
    "value",
    "values",
    "include",
    "exclude",
    "case_sensitive",
    "regex",
];

const ALLOWED_VALUE_FILTER_MAP_KEYS: &[&str] = &[
    "mode",
    "value",
    "values",
    "op",
    "operator",
    "include",
    "exclude",
    "case_sensitive",
    "regex",
];

const QUERY_OR_EXTRAS_SUBTREE_KEYS: &[&str] = &[
    "_view_extras",
    "extras",
    "sql",
    "raw_sql",
    "where",
    "query",
    "query_filters",
    "expr",
    "expression",
    "having",
    "select",
    "from",
    "search",
    "raw",
    "statement",
    "sort",
    "order",
    "order_by",
    "group",
    "group_by",
    "custom",
    "advanced",
    "meta",
    "metadata",
    "params",
    "args",
    "options",
    "body",
    "payload",
    "data",
    "ast",
    "criteria",
    "columns",
    "cols",
    "fields",
    "dimensions",
    "visible_columns",
    "selected_columns",
    "hidden_columns",
    "display_columns",
    "group_columns",
    "sort_by",
    "sort_columns",
    "order_columns",
    "projections",
];

const EXTRA_RESERVED_CONTAINER_KEYS: &[&str] = &[
    "filter",
    "filters",
    "filters_json",
    "clause",
    "clauses",
    "condition",
    "conditions",
    "and",
    "or",
    "not",
    "nor",
    "xor",
    "view",
    "views",
    "rule",
    "rules",
    "predicate",
    "predicates",
    "lhs",
    "left",
    "rhs",
    "right",
    "value",
    "values",
];

fn normalize_filter_key(raw: &str) -> String {
    trim_sql_ws(raw)
        .chars()
        .map(|c| {
            if c == '-' {
                '_'
            } else {
                c.to_ascii_lowercase()
            }
        })
        .collect()
}

fn key_in_set_or_dedup(norm: &str, set: &[&str]) -> bool {
    if set.contains(&norm) {
        return true;
    }
    if let Some((base, suffix)) = norm.rsplit_once('_') {
        if !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()) && set.contains(&base) {
            return true;
        }
    }
    false
}

fn is_query_or_extras_key(raw: &str) -> bool {
    let norm = normalize_filter_key(raw);
    key_in_set_or_dedup(&norm, QUERY_OR_EXTRAS_SUBTREE_KEYS)
}

fn is_reserved_filter_key(raw: &str) -> bool {
    let norm = normalize_filter_key(raw);
    key_in_set_or_dedup(&norm, QUERY_OR_EXTRAS_SUBTREE_KEYS)
        || key_in_set_or_dedup(&norm, EXTRA_RESERVED_CONTAINER_KEYS)
}

fn is_valid_column_selector_ident(raw: &str) -> bool {
    let st = raw.trim();
    if st.is_empty() || st.len() > MAX_FIELD_CHARS {
        return false;
    }
    let bytes = st.as_bytes();
    if !(bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_') {
        return false;
    }
    if st.ends_with(['.', ':', '-']) || st.contains("..") || st.contains("::") {
        return false;
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b':' | b'-'))
    {
        return false;
    }
    !is_pii_identifier(st) && !is_extra_column_ident(st) && !is_reserved_filter_key(st)
}

fn is_valid_column_map_key(raw_key: &str) -> bool {
    if raw_key.is_empty() || raw_key.len() > MAX_FIELD_CHARS {
        return false;
    }
    let bytes = raw_key.as_bytes();
    if !(bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_') {
        return false;
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return false;
    }
    !is_pii_identifier(raw_key)
        && !is_extra_column_ident(raw_key)
        && !is_reserved_filter_key(raw_key)
}

fn is_json_scalar(v: &Value) -> bool {
    matches!(
        v,
        Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null
    )
}

fn is_scalar_or_flat_scalar_array(v: &Value) -> bool {
    is_json_scalar(v) || matches!(v, Value::Array(items) if items.iter().all(is_json_scalar))
}

fn is_safe_pill_id(v: &Value) -> bool {
    v.as_str().is_some_and(|id_s| {
        id_s.len() <= 128
            && !id_s.bytes().any(|b| {
                b.is_ascii_whitespace()
                    || matches!(
                        b,
                        b'=' | b'\''
                            | b'"'
                            | b'`'
                            | b'('
                            | b')'
                            | b';'
                            | b'['
                            | b']'
                            | b'{'
                            | b'}'
                            | b':'
                            | b'/'
                    )
            })
            && !is_pii_identifier(id_s)
    })
}

fn is_value_filter_map(map: &serde_json::Map<String, Value>) -> bool {
    if map.is_empty() {
        return false;
    }
    let mut saw_literal_key = false;
    let mut saw_filter_structure_key = false;
    for (k, v) in map {
        let kl = k.trim().to_ascii_lowercase();
        if !ALLOWED_VALUE_FILTER_MAP_KEYS.contains(&kl.as_str()) {
            return false;
        }
        if matches!(
            kl.as_str(),
            "mode" | "op" | "operator" | "include" | "exclude"
        ) {
            saw_filter_structure_key = true;
        }
        if SCALAR_LITERAL_VALUE_KEYS.contains(&kl.as_str()) {
            if !is_scalar_or_flat_scalar_array(v) {
                return false;
            }
            saw_literal_key = true;
        } else if matches!(kl.as_str(), "mode" | "op" | "operator") {
            if !v.is_string() {
                return false;
            }
        } else if matches!(kl.as_str(), "case_sensitive" | "regex")
            && !(v.is_boolean() || v.is_null())
        {
            return false;
        }
    }
    saw_literal_key && saw_filter_structure_key
}

fn object_allows_literal_value_suppression(map: &serde_json::Map<String, Value>) -> bool {
    let mut saw_column_selector = false;
    for (k, v) in map {
        let kl = k.trim().to_ascii_lowercase();
        if !ALLOWED_PILL_OBJECT_KEYS.contains(&kl.as_str()) {
            return false;
        }
        if COLUMN_SELECTOR_KEYS.contains(&kl.as_str()) {
            let Some(s) = v.as_str() else {
                return false;
            };
            if !is_valid_column_selector_ident(s) {
                return false;
            }
            saw_column_selector = true;
        } else if SCALAR_LITERAL_VALUE_KEYS.contains(&kl.as_str()) {
            if !is_scalar_or_flat_scalar_array(v) {
                return false;
            }
        } else if matches!(kl.as_str(), "mode" | "op" | "operator") {
            if !v.is_string() {
                return false;
            }
        } else if matches!(kl.as_str(), "case_sensitive" | "regex")
            && !(v.is_boolean() || v.is_null())
        {
            return false;
        }
    }
    saw_column_selector
}

struct NoDupJson;

impl<'de> serde::de::Deserialize<'de> for NoDupJson {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        struct NoDupVisitor;

        impl<'de> serde::de::Visitor<'de> for NoDupVisitor {
            type Value = NoDupJson;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("valid JSON without duplicate or colliding object keys")
            }

            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_i128<E>(self, _: i128) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_u128<E>(self, _: u128) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_string<E>(self, _: String) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
            where
                D2: serde::de::Deserializer<'de>,
            {
                deserializer.deserialize_any(self)
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(NoDupJson)
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                while seq.next_element::<NoDupJson>()?.is_some() {}
                Ok(NoDupJson)
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut seen_exact = std::collections::BTreeSet::new();
                let mut seen_norm = std::collections::BTreeSet::new();
                while let Some(key) = map.next_key::<String>()? {
                    let norm = key.trim().to_ascii_lowercase();
                    if !seen_exact.insert(key) || !seen_norm.insert(norm) {
                        return Err(serde::de::Error::custom("duplicate or colliding JSON key"));
                    }
                    map.next_value::<NoDupJson>()?;
                }
                Ok(NoDupJson)
            }
        }

        deserializer.deserialize_any(NoDupVisitor)
    }
}

pub(crate) fn json_has_duplicate_keys(raw: &str) -> bool {
    serde_json::from_str::<NoDupJson>(raw).is_err()
}

fn column_filter_map_references_pii(
    child_map: &serde_json::Map<String, Value>,
    depth: usize,
) -> bool {
    if depth > MAX_JSON_DEPTH {
        return true;
    }
    child_map.iter().any(|(ck, cv)| {
        if is_pii_identifier(ck) || is_extra_column_ident(ck) {
            return true;
        }
        let ck_lower = ck.trim().to_ascii_lowercase();
        if SCALAR_LITERAL_VALUE_KEYS.contains(&ck_lower.as_str())
            && is_scalar_or_flat_scalar_array(cv)
        {
            value_references_pii(cv, FilterSlot::NonPiiLiteralValue, false, depth + 1)
        } else {
            value_references_pii(cv, FilterSlot::General, false, depth + 1)
        }
    })
}

fn value_references_pii(
    value: &Value,
    slot: FilterSlot,
    in_query_or_extras: bool,
    depth: usize,
) -> bool {
    if depth > MAX_JSON_DEPTH {
        return true;
    }
    match value {
        Value::Object(map) => {
            // Sticky monotone `in_query_or_extras`: once inside `_view_extras` or a query/SQL key,
            // no descendant can ever pass `false`, suppress literal scanning, or revert to General.
            let obj_in_query = in_query_or_extras || slot == FilterSlot::QueryOrExtras;
            let container_slot = if obj_in_query {
                FilterSlot::QueryOrExtras
            } else {
                FilterSlot::General
            };
            let suppress_literal_values = !obj_in_query
                && slot == FilterSlot::General
                && object_allows_literal_value_suppression(map);

            map.iter().any(|(k, v)| {
                if k.contains('\0') || is_pii_identifier(k) || is_extra_column_ident(k) {
                    return true;
                }
                let key_norm = trim_sql_ws(k).to_ascii_lowercase();
                let child_in_query = obj_in_query || is_query_or_extras_key(k);
                if child_in_query && is_query_or_extras_key(k) {
                    return value_references_pii(v, FilterSlot::QueryOrExtras, true, depth + 1);
                }
                if COLUMN_SELECTOR_KEYS.contains(&key_norm.as_str())
                    || AMBIGUOUS_SELECTOR_KEYS.contains(&key_norm.as_str())
                {
                    if v.is_string() {
                        return value_references_pii(
                            v,
                            FilterSlot::FieldSelector,
                            child_in_query,
                            depth + 1,
                        );
                    }
                    return value_references_pii(v, FilterSlot::QueryOrExtras, true, depth + 1);
                }
                if suppress_literal_values {
                    if SCALAR_LITERAL_VALUE_KEYS.contains(&key_norm.as_str())
                        && is_scalar_or_flat_scalar_array(v)
                    {
                        return value_references_pii(
                            v,
                            FilterSlot::NonPiiLiteralValue,
                            false,
                            depth + 1,
                        );
                    }
                    if key_norm == "id" && is_safe_pill_id(v) {
                        return value_references_pii(
                            v,
                            FilterSlot::NonPiiLiteralValue,
                            false,
                            depth + 1,
                        );
                    }
                }
                if !child_in_query && slot == FilterSlot::General && is_valid_column_map_key(k) {
                    if let Value::Object(child_map) = v {
                        if is_value_filter_map(child_map) {
                            return column_filter_map_references_pii(child_map, depth + 1);
                        }
                    }
                }
                value_references_pii(v, container_slot, child_in_query, depth + 1)
            })
        }
        Value::Array(items) => {
            let arr_in_query = in_query_or_extras || slot == FilterSlot::QueryOrExtras;
            items.iter().any(|item| {
                // Never allow nested Objects/Arrays inside a NonPiiLiteralValue array to inherit suppression,
                // and never drop sticky `arr_in_query`.
                let elem_slot = if arr_in_query {
                    FilterSlot::QueryOrExtras
                } else if slot == FilterSlot::NonPiiLiteralValue && !is_json_scalar(item) {
                    FilterSlot::General
                } else {
                    slot
                };
                value_references_pii(item, elem_slot, arr_in_query, depth + 1)
            })
        }
        Value::String(s) => {
            if s.contains('\0') {
                return true;
            }
            if slot == FilterSlot::FieldSelector
                && (is_pii_identifier(s) || is_extra_column_ident(s))
            {
                return true;
            }
            let t = trim_sql_ws(s);
            if t.len() > MAX_FILTERS_BYTES {
                return true;
            }
            let allow_literal_skip = !in_query_or_extras && slot == FilterSlot::NonPiiLiteralValue;
            if t.starts_with('{') || t.starts_with('[') {
                let nested_in_query = in_query_or_extras
                    || matches!(slot, FilterSlot::QueryOrExtras | FilterSlot::FieldSelector);
                let child_slot = if nested_in_query {
                    FilterSlot::QueryOrExtras
                } else {
                    FilterSlot::General
                };
                match serde_json::from_str::<Value>(t) {
                    Ok(nested) => {
                        if json_has_duplicate_keys(t) {
                            return true;
                        }
                        return value_references_pii(
                            &nested,
                            child_slot,
                            nested_in_query,
                            depth + 1,
                        );
                    }
                    Err(_) if !allow_literal_skip => {
                        let deep_brackets = t
                            .bytes()
                            .take_while(|b| {
                                matches!(*b, b'[' | b'{' | b' ' | b'\t' | b'\r' | b'\n')
                            })
                            .filter(|b| matches!(*b, b'[' | b'{'))
                            .count();
                        if t.starts_with('{')
                            || deep_brackets > MAX_JSON_DEPTH
                            || t.contains("\\u")
                            || t.contains("\\U")
                        {
                            return true;
                        }
                    }
                    Err(_) => {}
                }
            }
            if !allow_literal_skip && t.starts_with('"') && t.ends_with('"') && t.len() >= 2 {
                let (next_slot, next_in_query) = if slot == FilterSlot::FieldSelector {
                    (FilterSlot::FieldSelector, in_query_or_extras)
                } else {
                    (FilterSlot::QueryOrExtras, true)
                };
                if let Ok(inner) = serde_json::from_str::<String>(t) {
                    if value_references_pii(
                        &Value::String(inner),
                        next_slot,
                        next_in_query,
                        depth + 1,
                    ) {
                        return true;
                    }
                } else if !t[1..t.len() - 1].contains('"')
                    && (t.contains("\\u")
                        || t.contains("\\U")
                        || t.contains("\\x")
                        || value_references_pii(
                            &Value::String(t[1..t.len() - 1].to_owned()),
                            next_slot,
                            next_in_query,
                            depth + 1,
                        ))
                {
                    return true;
                }
            }
            if !in_query_or_extras && slot == FilterSlot::NonPiiLiteralValue {
                return false;
            }
            sql_or_filter_references_pii(t)
        }
        _ => false,
    }
}

pub fn filters_reference_pii(filters_json: &str) -> bool {
    if filters_json.len() > MAX_FILTERS_BYTES
        || filters_json.contains('\0')
        || json_has_duplicate_keys(filters_json)
    {
        return true;
    }
    let Ok(parsed) = serde_json::from_str::<Value>(filters_json) else {
        return true;
    };
    value_references_pii(&parsed, FilterSlot::General, false, 0)
}

fn page_key_references_pii(key: &str) -> bool {
    if key.is_empty() {
        return false;
    }
    if is_pii_identifier(key) || is_pii_key_exact(key) {
        return true;
    }
    let decoded = decode_pii_url_twice(&key.replace('+', " "));
    let trimmed = trim_sql_ws(&decoded);
    !trimmed.is_empty()
        && (is_extra_column_ident(trimmed)
            || trimmed.split(is_pii_split_outer).any(is_extra_column_ident))
}

fn page_value_references_pii(raw_val: &str) -> bool {
    let plus_decoded = raw_val.replace('+', " ");
    let decoded = decode_pii_url_twice(&plus_decoded);
    let trimmed = trim_sql_ws(&decoded);
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        return filters_reference_pii(trimmed);
    }
    is_pii_identifier(trimmed)
        || is_pii_key_exact(trimmed)
        || is_extra_column_ident(trimmed)
        || trimmed.split(is_pii_split_outer).any(is_extra_column_ident)
        || sql_or_filter_references_pii(trimmed)
}

fn page_segment_references_pii(segment: &str) -> bool {
    segment.split(['&', ';', '#', '?']).any(|pair| {
        if pair.is_empty() {
            return false;
        }
        if let Some((key, val)) = pair.split_once('=') {
            if page_key_references_pii(key) || page_value_references_pii(val) {
                return true;
            }
        } else {
            let plus_decoded = pair.replace('+', " ");
            let decoded = decode_pii_url_twice(&plus_decoded);
            if let Some((key, val)) = decoded.split_once('=') {
                if page_key_references_pii(key) || page_value_references_pii(val) {
                    return true;
                }
            }
            if page_key_references_pii(pair) || page_value_references_pii(pair) {
                return true;
            }
        }
        false
    })
}

pub(crate) fn page_references_pii(page: Option<&str>) -> bool {
    let Some(page) = page else {
        return false;
    };
    let (before_frag, frag) = match page.split_once('#') {
        Some((b, f)) => (b, Some(f)),
        None => (page, None),
    };
    if let Some((_, query)) = before_frag.split_once('?') {
        if page_segment_references_pii(query) {
            return true;
        }
    }
    if let Some(fragment) = frag {
        if page_segment_references_pii(fragment) {
            return true;
        }
    }
    false
}
