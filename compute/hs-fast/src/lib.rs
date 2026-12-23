//! Native high-scale ClickHouse RowBinary + zstd encoder for request_facts batches.

mod sha1;

use ahash::{AHashMap, AHashSet};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::slice;

#[derive(Deserialize)]
struct Config {
    service_id: String,
    batch_uuid_hex: String,
    event_ns_hex: String,
    promoted_keys: Vec<String>,
    presence_bits: Vec<(String, u32)>,
    insight_bits: Vec<(String, u32)>,
    core_keys: Vec<String>,
    waf_rule_fields: Vec<(String, u32)>,
    encoding_bit: u32,
    retrans_bit: u32,
    map_verified_bit: u32,
    ip_bit: u32,
    proxy_type_bit: u32,
    zstd_level: i32,
}

#[derive(Deserialize)]
struct RowMeta(
    String,                               // 0: event_id
    i64,                                  // 1: event_timestamp ms
    i64,                                  // 2: ingest_timestamp ms
    String,                               // 3: source_object_key
    String,                               // 4: source_object_version
    u64,                                  // 5: line_ordinal
    String,                               // 6: transform_version
    String,                               // 7: country
    String,                               // 8: client_ip
    String,                               // 9: url
    Option<Map<String, Value>>,           // 10: extra_overrides (non-raw fields)
    Option<Vec<(String, String)>>,        // 11: normalized cmcd map pairs
    bool,                                 // 12: has_retrans_in_row
    Option<String>,                       // 13: retrans_val_str (when verified from row)
);

#[inline]
fn write_varuint(out: &mut Vec<u8>, mut n: usize) {
    if n < 0x80 {
        out.push(n as u8);
        return;
    }
    while n >= 0x80 {
        out.push(((n & 0x7F) as u8) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

#[inline]
fn write_str(out: &mut Vec<u8>, s: &str) {
    write_varuint(out, s.len());
    out.extend_from_slice(s.as_bytes());
}

fn value_to_py_str<'a>(v: &'a Value) -> Result<Option<Cow<'a, str>>, &'static str> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(Cow::Borrowed(s.as_str()))),
        Value::Bool(b) => Ok(Some(Cow::Borrowed(if *b { "True" } else { "False" }))),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Some(Cow::Owned(i.to_string())))
            } else if let Some(u) = n.as_u64() {
                Ok(Some(Cow::Owned(u.to_string())))
            } else if let Some(f) = n.as_f64() {
                if !f.is_finite() {
                    return Err("non_finite");
                }
                if f == 0.0 {
                    return Ok(Some(Cow::Borrowed(if f.is_sign_negative() {
                        "-0.0"
                    } else {
                        "0.0"
                    })));
                }
                let s = f.to_string();
                if s.contains('.') || s.contains('e') || s.contains('E') {
                    Ok(Some(Cow::Owned(s)))
                } else {
                    Ok(Some(Cow::Owned(format!("{s}.0"))))
                }
            } else {
                Err("bad_num")
            }
        }
        _ => Err("non_scalar"),
    }
}

fn parse_retrans_counter_str(s: &str) -> Option<i64> {
    let trimmed = s.trim_matches(' ');
    if trimmed.is_empty() {
        return None;
    }
    let digits = if let Some(int_part) = trimmed.strip_suffix('0') {
        if let Some(dot_pos) = trimmed.find('.') {
            let frac = &trimmed[dot_pos + 1..];
            if frac.is_empty() || !frac.bytes().all(|b| b == b'0') {
                return None;
            }
            &trimmed[..dot_pos]
        } else {
            let _ = int_part;
            trimmed
        }
    } else if let Some(dot_pos) = trimmed.find('.') {
        let frac = &trimmed[dot_pos + 1..];
        if frac.is_empty() || !frac.bytes().all(|b| b == b'0') {
            return None;
        }
        &trimmed[..dot_pos]
    } else {
        trimmed
    };
    let digits = digits.trim_start_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    if digits.len() > 19 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let val: u64 = digits.parse().ok()?;
    if val < (1u64 << 63) {
        Some(val as i64)
    } else {
        None
    }
}

fn retrans_counter_from_value(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                (i >= 0).then_some(i)
            } else if let Some(u) = n.as_u64() {
                (u < (1u64 << 63)).then_some(u as i64)
            } else {
                // Reject fractional numbers via exact text representation check.
                parse_retrans_counter_str(&n.to_string())
            }
        }
        Value::String(s) => parse_retrans_counter_str(s),
        _ => None,
    }
}

fn verify_retrans_raw(raw_line: &str, obj: &Map<String, Value>, expected: i64) -> bool {
    let raw_val = obj.get("retrans").or_else(|| {
        obj.get("custom_fields")
            .and_then(|c| c.as_object())
            .and_then(|m| m.get("retrans"))
    });
    match raw_val {
        Some(v) => {
            if matches!(v, Value::Bool(_)) {
                return false;
            }
            // Match Python JSONDecoder(parse_float=str, parse_int=str): ensure no non-zero fractional digits
            if raw_line.contains("\"retrans\"") {
                if let Value::Number(n) = v {
                    let s = n.to_string();
                    if let Some(dot) = s.find('.') {
                        let frac = &s[dot + 1..];
                        if !frac.bytes().all(|b| b == b'0') {
                            return false;
                        }
                    }
                }
            }
            retrans_counter_from_value(v) == Some(expected)
        }
        None => false,
    }
}

fn encode_impl(cfg_bytes: &[u8], raw_lines: &[u8], meta_bytes: &[u8]) -> Result<Vec<u8>, &'static str> {
    let cfg: Config = serde_json::from_slice(cfg_bytes).map_err(|_| "bad_config")?;
    let metas: Vec<RowMeta> = serde_json::from_slice(meta_bytes).map_err(|_| "bad_meta")?;
    let batch_uuid_raw = sha1::hex_to_16(&cfg.batch_uuid_hex).ok_or("bad_batch_uuid")?;
    let batch_uuid_rb = sha1::uuid_bytes_to_rowbinary(&batch_uuid_raw);
    let event_ns = sha1::hex_to_16(&cfg.event_ns_hex).ok_or("bad_event_ns")?;

    let promoted_idx: AHashMap<&str, usize> = cfg
        .promoted_keys
        .iter()
        .enumerate()
        .map(|(i, k)| (k.as_str(), i))
        .collect();
    let core_set: AHashSet<&str> = cfg.core_keys.iter().map(String::as_str).collect();
    let waf_set: AHashSet<&str> = cfg.waf_rule_fields.iter().map(|(k, _)| k.as_str()).collect();
    let insight_bit_map: AHashMap<&str, u32> = cfg
        .insight_bits
        .iter()
        .map(|(k, b)| (k.as_str(), *b))
        .collect();

    let n_promoted = cfg.promoted_keys.len();
    let mut rb = Vec::with_capacity(metas.len() * 512);
    let mut lines_iter = raw_lines.split(|&b| b == b'\n');
    let mut compressor = zstd::bulk::Compressor::new(cfg.zstd_level).map_err(|_| "zstd_init_failed")?;
    let mut zstd_out = Vec::with_capacity(metas.len() * 64 + 1024);

    for meta in &metas {
        let raw_line_bytes = lines_iter.next().ok_or("line_count_mismatch")?;
        let raw_line = std::str::from_utf8(raw_line_bytes).map_err(|_| "bad_utf8")?;
        let parsed: Value = serde_json::from_slice(raw_line_bytes).map_err(|_| "bad_json")?;
        let raw_obj = parsed.as_object().ok_or("row_not_object")?;

        if meta.0.is_empty() {
            return Err("empty_event_id");
        }

        let extra_obj = meta.10.as_ref();
        // Match Python's row.get("custom_fields"): extra overrides nested custom_fields if present.
        let cf_top = extra_obj
            .and_then(|eo| eo.get("custom_fields"))
            .or_else(|| raw_obj.get("custom_fields"));
        let nested_obj = match cf_top {
            None | Some(Value::Null) => None,
            Some(Value::Object(m)) => Some(m),
            _ => return Err("bad_custom_fields"),
        };

        // Compute capture_masks matching backend/high_scale/capture.py exactly.
        let mut mask: u32 = 0;
        let has_key = |k: &str| -> bool {
            if let Some(eo) = extra_obj {
                if eo.contains_key(k) {
                    return true;
                }
            }
            if raw_obj.contains_key(k) {
                return true;
            }
            if let Some(no) = nested_obj {
                if no.contains_key(k) {
                    return true;
                }
            }
            false
        };
        for (name, bit) in &cfg.presence_bits {
            if has_key(name) {
                mask |= *bit;
            }
        }
        let mut insight_mask: u32 = 0;
        for (name, bit) in &cfg.insight_bits {
            if has_key(name) {
                insight_mask |= *bit;
            }
        }
        let p_type_val = match extra_obj.and_then(|eo| eo.get("p_type")) {
            Some(v) => Some(v),
            None => match raw_obj.get("p_type") {
                Some(v) => Some(v),
                None => nested_obj.and_then(|no| no.get("p_type")),
            },
        };
        if matches!(p_type_val, Some(Value::String(_))) {
            insight_mask |= cfg.proxy_type_bit;
        }
        if insight_mask != 0 {
            mask |= cfg.map_verified_bit;
        }
        for (name, bit) in &cfg.waf_rule_fields {
            let v = match extra_obj.and_then(|eo| eo.get(name)) {
                Some(v) => Some(v),
                None => match raw_obj.get(name) {
                    Some(v) => Some(v),
                    None => nested_obj.and_then(|no| no.get(name)),
                },
            };
            if let Some(val) = v {
                if !val.is_null() {
                    mask |= *bit;
                }
            }
        }
        if extra_obj.is_some_and(|eo| eo.contains_key("client_ip"))
            || raw_obj.contains_key("client_ip")
        {
            mask |= cfg.ip_bit;
        }
        if has_key("content_encoding") {
            mask |= cfg.encoding_bit;
        }
        if meta.12 {
            if let Some(ref rs) = meta.13 {
                if let Some(expected) = parse_retrans_counter_str(rs) {
                    if verify_retrans_raw(raw_line, raw_obj, expected) {
                        mask |= cfg.retrans_bit;
                    }
                }
            }
        }

        // Borrow keys/values with Cow to avoid per-field heap cloning.
        let mut promoted_vals: Vec<Option<Cow<'_, str>>> = vec![None; n_promoted];
        let mut unknown_map: AHashMap<&str, Cow<'_, str>> = AHashMap::new();
        macro_rules! put_field {
            ($k:expr, $v:expr) => {
                if let Some(&idx) = promoted_idx.get($k) {
                    promoted_vals[idx] = Some($v);
                } else {
                    unknown_map.insert($k, $v);
                }
            };
        }
        if let Some(no) = nested_obj {
            for (k, v) in no {
                let ks = k.as_str();
                if ks == "_fla_capture_v1"
                    || ks == "_fla_encoding_captured_v1"
                    || ks == "_fla_insight_capture_v1"
                {
                    continue;
                }
                match value_to_py_str(v)? {
                    None => {
                        if !waf_set.contains(ks) {
                            put_field!(ks, Cow::Borrowed(""));
                        }
                    }
                    Some(s) => {
                        put_field!(ks, s);
                    }
                }
            }
        }
        macro_rules! apply_top {
            ($map:expr) => {
                for (k, v) in $map {
                    let ks = k.as_str();
                    if core_set.contains(ks) || ks.starts_with('_') {
                        continue;
                    }
                    match value_to_py_str(v)? {
                        None => {
                            if !waf_set.contains(ks) {
                                if let Some(&ib) = insight_bit_map.get(ks) {
                                    if (insight_mask & ib) != 0 {
                                        put_field!(ks, Cow::Borrowed(""));
                                    }
                                }
                            }
                        }
                        Some(s) => {
                            put_field!(ks, s);
                        }
                    }
                }
            };
        }
        apply_top!(raw_obj);
        if let Some(eo) = extra_obj {
            apply_top!(eo);
        }

        let enc_idx = promoted_idx.get("resp_header_content_encoding").copied();
        let ce_idx = promoted_idx.get("content_encoding").copied();
        let need_alias = match enc_idx {
            Some(i) => promoted_vals[i].as_ref().is_none_or(|s| s.is_empty()),
            None => unknown_map
                .get("resp_header_content_encoding")
                .is_none_or(|s| s.is_empty()),
        };
        if need_alias {
            let alias = match ce_idx {
                Some(i) => promoted_vals[i].clone(),
                None => unknown_map.get("content_encoding").cloned(),
            };
            if let Some(a) = alias {
                if !a.is_empty() {
                    if let Some(i) = enc_idx {
                        promoted_vals[i] = Some(a);
                    } else {
                        unknown_map.insert("resp_header_content_encoding", a);
                    }
                }
            }
        }
        if (mask & cfg.encoding_bit) != 0 {
            if let Some(&i) = promoted_idx.get("_fla_encoding_captured_v1") {
                promoted_vals[i] = Some(Cow::Borrowed("1"));
            } else {
                unknown_map.insert("_fla_encoding_captured_v1", Cow::Borrowed("1"));
            }
        }
        if insight_mask != 0 {
            let mut present_insight: u32 = 0;
            for (name, bit) in &cfg.insight_bits {
                let present = match promoted_idx.get(name.as_str()) {
                    Some(&i) => promoted_vals[i].is_some(),
                    None => unknown_map.contains_key(name.as_str()),
                };
                if present {
                    present_insight |= *bit;
                }
            }
            let has_ptype = match promoted_idx.get("p_type") {
                Some(&i) => promoted_vals[i].is_some(),
                None => unknown_map.contains_key("p_type"),
            };
            if has_ptype {
                present_insight |= cfg.proxy_type_bit;
            }
            let stored = insight_mask & present_insight;
            if stored != 0 {
                let s = Cow::Owned(stored.to_string());
                if let Some(&i) = promoted_idx.get("_fla_insight_capture_v1") {
                    promoted_vals[i] = Some(s);
                } else {
                    unknown_map.insert("_fla_insight_capture_v1", s);
                }
            }
        }

        // Write ClickHouse RowBinary row (exact column order of request_facts + PROMOTED_CF_COLUMNS).
        write_str(&mut rb, &cfg.service_id);
        let event_uuid = sha1::uuid5_rowbinary(&event_ns, b"event_id:", meta.0.as_bytes());
        rb.extend_from_slice(&event_uuid);
        rb.extend_from_slice(&meta.1.to_le_bytes());
        rb.extend_from_slice(&meta.2.to_le_bytes());
        write_str(&mut rb, &meta.3);
        write_str(&mut rb, &meta.4);
        rb.extend_from_slice(&meta.5.to_le_bytes());
        write_str(&mut rb, &meta.6);
        rb.extend_from_slice(&batch_uuid_rb);
        rb.push(2u8); // publication_state = 'visible'
        rb.extend_from_slice(&mask.to_le_bytes());
        write_str(&mut rb, &meta.7);
        write_str(&mut rb, &meta.8);
        write_str(&mut rb, &meta.9);

        // custom_fields Map(String, String) — drop redundant cmcd_* copies (stored in dedicated `cmcd` Map)
        unknown_map.retain(|k, _| {
            let b = k.as_bytes();
            !(b.len() >= 5
                && b[..4].eq_ignore_ascii_case(b"cmcd")
                && matches!(b[4], b'_' | b'.' | b'-'))
        });
        write_varuint(&mut rb, unknown_map.len());
        if unknown_map.len() > 1 {
            let mut pairs: Vec<(&str, &str)> =
                unknown_map.iter().map(|(&k, v)| (k, v.as_ref())).collect();
            pairs.sort_unstable_by_key(|(k, _)| *k);
            for (k, v) in pairs {
                write_str(&mut rb, k);
                write_str(&mut rb, v);
            }
        } else {
            for (k, v) in &unknown_map {
                write_str(&mut rb, k);
                write_str(&mut rb, v.as_ref());
            }
        }

        // cmcd Map(String, String)
        if let Some(ref cmcd) = meta.11 {
            write_varuint(&mut rb, cmcd.len());
            for (k, v) in cmcd {
                write_str(&mut rb, k);
                write_str(&mut rb, v);
            }
        } else {
            rb.push(0u8);
        }

        // 79 promoted _cf_* String/LowCardinality(String) columns
        for slot in &promoted_vals {
            if let Some(s) = slot {
                write_str(&mut rb, s.as_ref());
            } else {
                rb.push(0u8);
            }
        }
    }

    zstd_out.clear();
    let max_bound = zstd::zstd_safe::compress_bound(rb.len());
    zstd_out.reserve(max_bound);
    compressor
        .compress_to_buffer(&rb, &mut zstd_out)
        .map_err(|_| "zstd_compress_failed")?;
    Ok(zstd_out)
}

#[no_mangle]
pub extern "C" fn hs_fast_version() -> u32 {
    1
}

/// Frees a buffer previously returned by `hs_fast_encode_request_facts_rb_zstd`.
///
/// # Safety
/// `ptr` and `len` must come from a successful call to an encoder function in this library.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() && len > 0 {
        let _ = Box::from_raw(slice::from_raw_parts_mut(ptr, len));
    }
}

/// Encodes a batch of request_facts rows from raw JSON lines + per-row metadata into
/// zstd-compressed ClickHouse RowBinary. Returns 0 on success, non-zero to fall back to Python.
///
/// # Safety
/// All input pointers must be valid for their given lengths for the duration of the call,
/// and `out_ptr`/`out_len` must be valid writable pointers.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_encode_request_facts_rb_zstd(
    cfg_ptr: *const u8,
    cfg_len: usize,
    raw_lines_ptr: *const u8,
    raw_lines_len: usize,
    meta_ptr: *const u8,
    meta_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if cfg_ptr.is_null() || meta_ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
        return 1;
    }
    let cfg = slice::from_raw_parts(cfg_ptr, cfg_len);
    let raw_lines = if raw_lines_ptr.is_null() || raw_lines_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(raw_lines_ptr, raw_lines_len)
    };
    let meta = slice::from_raw_parts(meta_ptr, meta_len);
    match encode_impl(cfg, raw_lines, meta) {
        Ok(compressed) => {
            let mut boxed = compressed.into_boxed_slice();
            *out_len = boxed.len();
            *out_ptr = boxed.as_mut_ptr();
            std::mem::forget(boxed);
            0
        }
        Err(_) => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_matches_rfc_6234_abc() {
        let d = sha1::sha1(b"abc");
        let expected = [
            0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e,
            0x25, 0x71, 0x78, 0x50, 0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d,
        ];
        assert_eq!(d, expected);
    }

    #[test]
    fn parse_retrans_matches_python_regex() {
        assert_eq!(parse_retrans_counter_str("0"), Some(0));
        assert_eq!(parse_retrans_counter_str("  0042.00 "), Some(42));
        assert_eq!(parse_retrans_counter_str("1.5"), None);
        assert_eq!(parse_retrans_counter_str("-1"), None);
        assert_eq!(parse_retrans_counter_str(""), None);
    }
}
