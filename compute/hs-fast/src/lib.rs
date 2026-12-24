//! Native high-scale ClickHouse RowBinary + zstd encoder for request_facts batches.

mod sha1;

use ahash::AHashMap;
use serde::Deserialize;
use serde_json::{Map, Value};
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
    String,                        // 0: event_id
    i64,                           // 1: event_timestamp ms
    i64,                           // 2: ingest_timestamp ms
    String,                        // 3: source_object_key
    String,                        // 4: source_object_version
    u64,                           // 5: line_ordinal
    String,                        // 6: transform_version
    String,                        // 7: country
    String,                        // 8: client_ip
    String,                        // 9: url
    Option<Map<String, Value>>,    // 10: extra_overrides (non-raw fields)
    Option<Vec<(String, String)>>, // 11: normalized cmcd map pairs
    bool,                          // 12: has_retrans_in_row
    Option<String>,                // 13: retrans_val_str (when verified from row)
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

#[derive(Clone)]
enum FieldVal<'a> {
    Borrowed(&'a str),
    Owned(String),
    Int(i64),
    Uint(u64),
}

impl FieldVal<'_> {
    #[inline]
    fn is_empty(&self) -> bool {
        match self {
            Self::Borrowed(s) => s.is_empty(),
            Self::Owned(s) => s.is_empty(),
            Self::Int(_) | Self::Uint(_) => false,
        }
    }
}

#[inline]
fn format_u64_stack(mut n: u64, buf: &mut [u8; 20]) -> &[u8] {
    if n == 0 {
        buf[19] = b'0';
        return &buf[19..];
    }
    let mut i = 20;
    while n > 0 {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    &buf[i..]
}

#[inline]
fn format_i64_stack(n: i64, buf: &mut [u8; 20]) -> &[u8] {
    if n >= 0 {
        return format_u64_stack(n as u64, buf);
    }
    let digits_len = format_u64_stack(n.unsigned_abs(), buf).len();
    let start = 20 - digits_len - 1;
    buf[start] = b'-';
    &buf[start..]
}

#[inline]
fn write_field_val(out: &mut Vec<u8>, v: &FieldVal<'_>) {
    match v {
        FieldVal::Borrowed(s) => write_str(out, s),
        FieldVal::Owned(s) => write_str(out, s),
        FieldVal::Int(i) => {
            let mut buf = [0u8; 20];
            let b = format_i64_stack(*i, &mut buf);
            out.push(b.len() as u8);
            out.extend_from_slice(b);
        }
        FieldVal::Uint(u) => {
            let mut buf = [0u8; 20];
            let b = format_u64_stack(*u, &mut buf);
            out.push(b.len() as u8);
            out.extend_from_slice(b);
        }
    }
}

fn value_to_field_val<'a>(v: &'a Value) -> Result<Option<FieldVal<'a>>, &'static str> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(FieldVal::Borrowed(s.as_str()))),
        Value::Bool(b) => Ok(Some(FieldVal::Borrowed(if *b { "True" } else { "False" }))),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Some(FieldVal::Int(i)))
            } else if let Some(u) = n.as_u64() {
                Ok(Some(FieldVal::Uint(u)))
            } else if let Some(f) = n.as_f64() {
                if !f.is_finite() {
                    return Err("non_finite");
                }
                if f == 0.0 {
                    return Ok(Some(FieldVal::Borrowed(if f.is_sign_negative() {
                        "-0.0"
                    } else {
                        "0.0"
                    })));
                }
                let s = f.to_string();
                if s.contains('.') || s.contains('e') || s.contains('E') {
                    Ok(Some(FieldVal::Owned(s)))
                } else {
                    Ok(Some(FieldVal::Owned(format!("{s}.0"))))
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

const NO_PROMOTED: u32 = u32::MAX;
const FLAG_CORE: u8 = 1 << 0;
const FLAG_WAF: u8 = 1 << 1;
const FLAG_IGNORE_NESTED: u8 = 1 << 2;
const FLAG_IS_PTYPE: u8 = 1 << 3;
const FLAG_IS_CLIENT_IP: u8 = 1 << 4;
const FLAG_IS_CONTENT_ENCODING: u8 = 1 << 5;

#[derive(Clone, Copy)]
struct KeyMeta {
    presence_bit: u32,
    insight_bit: u32,
    promoted_idx: u32,
    waf_idx: u8,
    flags: u8,
}

impl Default for KeyMeta {
    #[inline]
    fn default() -> Self {
        Self {
            presence_bit: 0,
            insight_bit: 0,
            promoted_idx: NO_PROMOTED,
            waf_idx: 0,
            flags: 0,
        }
    }
}

#[inline]
fn is_cmcd_key(k: &str) -> bool {
    let b = k.as_bytes();
    b.len() >= 5 && b[..4].eq_ignore_ascii_case(b"cmcd") && matches!(b[4], b'_' | b'.' | b'-')
}

fn build_key_meta_table(cfg: &Config) -> AHashMap<&str, KeyMeta> {
    let mut table: AHashMap<&str, KeyMeta> = AHashMap::with_capacity(
        cfg.promoted_keys.len()
            + cfg.presence_bits.len()
            + cfg.insight_bits.len()
            + cfg.core_keys.len()
            + 8,
    );
    for (i, k) in cfg.promoted_keys.iter().enumerate() {
        table.entry(k.as_str()).or_default().promoted_idx = i as u32;
    }
    for (k, bit) in &cfg.presence_bits {
        table.entry(k.as_str()).or_default().presence_bit |= *bit;
    }
    for (k, bit) in &cfg.insight_bits {
        table.entry(k.as_str()).or_default().insight_bit |= *bit;
    }
    for k in &cfg.core_keys {
        table.entry(k.as_str()).or_default().flags |= FLAG_CORE;
    }
    for (idx, (k, _)) in cfg.waf_rule_fields.iter().enumerate() {
        let entry = table.entry(k.as_str()).or_default();
        entry.flags |= FLAG_WAF;
        entry.waf_idx = idx as u8;
    }
    for ignored in [
        "_fla_capture_v1",
        "_fla_encoding_captured_v1",
        "_fla_insight_capture_v1",
    ] {
        table.entry(ignored).or_default().flags |= FLAG_IGNORE_NESTED;
    }
    table.entry("p_type").or_default().flags |= FLAG_IS_PTYPE;
    table.entry("client_ip").or_default().flags |= FLAG_IS_CLIENT_IP;
    table.entry("content_encoding").or_default().flags |= FLAG_IS_CONTENT_ENCODING;
    table
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn write_request_row<'a>(
    rb: &mut Vec<u8>,
    cfg: &Config,
    batch_uuid_rb: &[u8; 16],
    event_ns: &[u8; 16],
    meta: &RowMeta,
    mask: u32,
    insight_mask: u32,
    promoted_vals: &mut [Option<FieldVal<'a>>],
    unknown_map: &mut AHashMap<&'a str, FieldVal<'a>>,
    keys_buf: &mut Vec<&'a str>,
    insight_slots: &[(&str, Option<usize>, u32)],
    enc_idx: Option<usize>,
    ce_idx: Option<usize>,
    enc_captured_idx: Option<usize>,
    insight_captured_idx: Option<usize>,
    ptype_idx: Option<usize>,
) {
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
        if let Some(i) = enc_captured_idx {
            promoted_vals[i] = Some(FieldVal::Borrowed("1"));
        } else {
            unknown_map.insert("_fla_encoding_captured_v1", FieldVal::Borrowed("1"));
        }
    }
    if insight_mask != 0 {
        let mut present_insight: u32 = 0;
        for &(name, slot_idx, bit) in insight_slots {
            let present = match slot_idx {
                Some(i) => promoted_vals[i].is_some(),
                None => unknown_map.contains_key(name),
            };
            if present {
                present_insight |= bit;
            }
        }
        let has_ptype = match ptype_idx {
            Some(i) => promoted_vals[i].is_some(),
            None => unknown_map.contains_key("p_type"),
        };
        if has_ptype {
            present_insight |= cfg.proxy_type_bit;
        }
        let stored = insight_mask & present_insight;
        if stored != 0 {
            let s = FieldVal::Uint(stored as u64);
            if let Some(i) = insight_captured_idx {
                promoted_vals[i] = Some(s);
            } else {
                unknown_map.insert("_fla_insight_capture_v1", s);
            }
        }
    }

    write_str(rb, &cfg.service_id);
    let event_uuid = sha1::uuid5_rowbinary(event_ns, b"event_id:", meta.0.as_bytes());
    rb.extend_from_slice(&event_uuid);
    rb.extend_from_slice(&meta.1.to_le_bytes());
    rb.extend_from_slice(&meta.2.to_le_bytes());
    write_str(rb, &meta.3);
    write_str(rb, &meta.4);
    rb.extend_from_slice(&meta.5.to_le_bytes());
    write_str(rb, &meta.6);
    rb.extend_from_slice(batch_uuid_rb);
    rb.push(2u8); // publication_state = 'visible'
    rb.extend_from_slice(&mask.to_le_bytes());
    write_str(rb, &meta.7);
    write_str(rb, &meta.8);
    write_str(rb, &meta.9);

    write_varuint(rb, unknown_map.len());
    if unknown_map.len() > 1 {
        keys_buf.clear();
        keys_buf.extend(unknown_map.keys().copied());
        keys_buf.sort_unstable();
        for &k in keys_buf.iter() {
            write_str(rb, k);
            write_field_val(rb, &unknown_map[k]);
        }
    } else {
        for (&k, v) in unknown_map.iter() {
            write_str(rb, k);
            write_field_val(rb, v);
        }
    }

    if let Some(ref cmcd) = meta.11 {
        write_varuint(rb, cmcd.len());
        for (k, v) in cmcd {
            write_str(rb, k);
            write_str(rb, v);
        }
    } else {
        rb.push(0u8);
    }

    for slot in promoted_vals.iter() {
        if let Some(s) = slot {
            write_field_val(rb, s);
        } else {
            rb.push(0u8);
        }
    }
}

fn encode_impl(
    cfg_bytes: &[u8],
    raw_lines: &[u8],
    meta_bytes: &[u8],
) -> Result<Vec<u8>, &'static str> {
    let cfg: Config = serde_json::from_slice(cfg_bytes).map_err(|_| "bad_config")?;
    let metas: Vec<RowMeta> = serde_json::from_slice(meta_bytes).map_err(|_| "bad_meta")?;
    let batch_uuid_raw = sha1::hex_to_16(&cfg.batch_uuid_hex).ok_or("bad_batch_uuid")?;
    let batch_uuid_rb = sha1::uuid_bytes_to_rowbinary(&batch_uuid_raw);
    let event_ns = sha1::hex_to_16(&cfg.event_ns_hex).ok_or("bad_event_ns")?;

    let key_meta = build_key_meta_table(&cfg);
    let lookup_promoted = |k: &str| -> Option<usize> {
        let idx = key_meta.get(k)?.promoted_idx;
        (idx != NO_PROMOTED).then_some(idx as usize)
    };
    let enc_idx = lookup_promoted("resp_header_content_encoding");
    let ce_idx = lookup_promoted("content_encoding");
    let enc_captured_idx = lookup_promoted("_fla_encoding_captured_v1");
    let insight_captured_idx = lookup_promoted("_fla_insight_capture_v1");
    let ptype_idx = lookup_promoted("p_type");
    let insight_slots: Vec<(&str, Option<usize>, u32)> = cfg
        .insight_bits
        .iter()
        .map(|(name, bit)| (name.as_str(), lookup_promoted(name.as_str()), *bit))
        .collect();
    let n_promoted = cfg.promoted_keys.len();

    let mut rb = Vec::with_capacity(metas.len() * 640);
    let mut compressor =
        zstd::bulk::Compressor::new(cfg.zstd_level).map_err(|_| "zstd_init_failed")?;
    let mut zstd_out = Vec::with_capacity(metas.len() * 64 + 1024);

    if raw_lines.is_empty() {
        // Single-parse fast path: Python verified `retrans` and sent the row once in meta.10.
        let mut promoted_vals: Vec<Option<FieldVal<'_>>> = vec![None; n_promoted];
        let mut unknown_map: AHashMap<&str, FieldVal<'_>> = AHashMap::with_capacity(16);
        let mut keys_buf: Vec<&str> = Vec::with_capacity(16);
        for meta in &metas {
            if meta.0.is_empty() {
                return Err("empty_event_id");
            }
            let row_obj = meta.10.as_ref().ok_or("missing_row")?;
            let nested_obj = match row_obj.get("custom_fields") {
                None | Some(Value::Null) => None,
                Some(Value::Object(m)) => Some(m),
                _ => return Err("bad_custom_fields"),
            };

            promoted_vals.fill(None);
            unknown_map.clear();
            let mut mask: u32 = 0;
            let mut insight_mask: u32 = 0;
            let mut nested_ptype_str = false;
            let mut top_has_ptype = false;
            let mut top_ptype_str = false;
            let mut waf_nested_nonnull: u32 = 0;
            let mut waf_top_seen: u32 = 0;
            let mut waf_top_nonnull: u32 = 0;

            if let Some(no) = nested_obj {
                for (k, v) in no {
                    let ks = k.as_str();
                    let km = key_meta.get(ks).copied().unwrap_or_default();
                    mask |= km.presence_bit;
                    insight_mask |= km.insight_bit;
                    if km.flags & FLAG_IS_PTYPE != 0 && matches!(v, Value::String(_)) {
                        nested_ptype_str = true;
                    }
                    if km.flags & FLAG_WAF != 0 && !v.is_null() {
                        waf_nested_nonnull |= 1u32 << km.waf_idx;
                    }
                    if km.flags & FLAG_IS_CONTENT_ENCODING != 0 {
                        mask |= cfg.encoding_bit;
                    }
                    if km.flags & FLAG_IGNORE_NESTED != 0 {
                        continue;
                    }
                    match value_to_field_val(v)? {
                        None => {
                            if km.flags & FLAG_WAF == 0 {
                                if km.promoted_idx != NO_PROMOTED {
                                    promoted_vals[km.promoted_idx as usize] =
                                        Some(FieldVal::Borrowed(""));
                                } else if !is_cmcd_key(ks) {
                                    unknown_map.insert(ks, FieldVal::Borrowed(""));
                                }
                            }
                        }
                        Some(s) => {
                            if km.promoted_idx != NO_PROMOTED {
                                promoted_vals[km.promoted_idx as usize] = Some(s);
                            } else if !is_cmcd_key(ks) {
                                unknown_map.insert(ks, s);
                            }
                        }
                    }
                }
            }

            for (k, v) in row_obj {
                let ks = k.as_str();
                let km = key_meta.get(ks).copied().unwrap_or_default();
                mask |= km.presence_bit;
                insight_mask |= km.insight_bit;
                if km.flags & FLAG_IS_PTYPE != 0 {
                    top_has_ptype = true;
                    top_ptype_str = matches!(v, Value::String(_));
                }
                if km.flags & FLAG_WAF != 0 {
                    let wf = 1u32 << km.waf_idx;
                    waf_top_seen |= wf;
                    if !v.is_null() {
                        waf_top_nonnull |= wf;
                    }
                }
                if km.flags & FLAG_IS_CLIENT_IP != 0 {
                    mask |= cfg.ip_bit;
                }
                if km.flags & FLAG_IS_CONTENT_ENCODING != 0 {
                    mask |= cfg.encoding_bit;
                }
                if km.flags & FLAG_CORE != 0 || ks.starts_with('_') {
                    continue;
                }
                match value_to_field_val(v)? {
                    None => {
                        if km.flags & FLAG_WAF == 0 && km.insight_bit != 0 {
                            if km.promoted_idx != NO_PROMOTED {
                                promoted_vals[km.promoted_idx as usize] =
                                    Some(FieldVal::Borrowed(""));
                            } else if !is_cmcd_key(ks) {
                                unknown_map.insert(ks, FieldVal::Borrowed(""));
                            }
                        }
                    }
                    Some(s) => {
                        if km.promoted_idx != NO_PROMOTED {
                            promoted_vals[km.promoted_idx as usize] = Some(s);
                        } else if !is_cmcd_key(ks) {
                            unknown_map.insert(ks, s);
                        }
                    }
                }
            }

            if if top_has_ptype {
                top_ptype_str
            } else {
                nested_ptype_str
            } {
                insight_mask |= cfg.proxy_type_bit;
            }
            if insight_mask != 0 {
                mask |= cfg.map_verified_bit;
            }
            for (idx, &(_, bit)) in cfg.waf_rule_fields.iter().enumerate() {
                let wf = 1u32 << idx;
                let nonnull = if (waf_top_seen & wf) != 0 {
                    (waf_top_nonnull & wf) != 0
                } else {
                    (waf_nested_nonnull & wf) != 0
                };
                if nonnull {
                    mask |= bit;
                }
            }
            if meta.12 {
                mask |= cfg.retrans_bit;
            }

            write_request_row(
                &mut rb,
                &cfg,
                &batch_uuid_rb,
                &event_ns,
                meta,
                mask,
                insight_mask,
                &mut promoted_vals,
                &mut unknown_map,
                &mut keys_buf,
                &insight_slots,
                enc_idx,
                ce_idx,
                enc_captured_idx,
                insight_captured_idx,
                ptype_idx,
            );
        }
    } else {
        // Legacy path when raw JSON lines are supplied directly alongside optional extra_overrides.
        let mut lines_iter = raw_lines.split(|&b| b == b'\n');
        for meta in &metas {
            let raw_line_bytes = lines_iter.next().ok_or("line_count_mismatch")?;
            let raw_line = std::str::from_utf8(raw_line_bytes).map_err(|_| "bad_utf8")?;
            let parsed: Value = serde_json::from_slice(raw_line_bytes).map_err(|_| "bad_json")?;
            let raw_obj = parsed.as_object().ok_or("row_not_object")?;
            let mut keys_buf: Vec<&str> = Vec::with_capacity(16);

            if meta.0.is_empty() {
                return Err("empty_event_id");
            }

            let extra_obj = meta.10.as_ref();
            let cf_top = extra_obj
                .and_then(|eo| eo.get("custom_fields"))
                .or_else(|| raw_obj.get("custom_fields"));
            let nested_obj = match cf_top {
                None | Some(Value::Null) => None,
                Some(Value::Object(m)) => Some(m),
                _ => return Err("bad_custom_fields"),
            };

            let mut mask: u32 = 0;
            let has_key = |k: &str| -> bool {
                extra_obj.is_some_and(|eo| eo.contains_key(k))
                    || raw_obj.contains_key(k)
                    || nested_obj.is_some_and(|no| no.contains_key(k))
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

            let mut promoted_vals: Vec<Option<FieldVal<'_>>> = vec![None; n_promoted];
            let mut unknown_map: AHashMap<&str, FieldVal<'_>> = AHashMap::new();
            if let Some(no) = nested_obj {
                for (k, v) in no {
                    let ks = k.as_str();
                    let km = key_meta.get(ks).copied().unwrap_or_default();
                    if km.flags & FLAG_IGNORE_NESTED != 0 {
                        continue;
                    }
                    match value_to_field_val(v)? {
                        None => {
                            if km.flags & FLAG_WAF == 0 {
                                if km.promoted_idx != NO_PROMOTED {
                                    promoted_vals[km.promoted_idx as usize] =
                                        Some(FieldVal::Borrowed(""));
                                } else if !is_cmcd_key(ks) {
                                    unknown_map.insert(ks, FieldVal::Borrowed(""));
                                }
                            }
                        }
                        Some(s) => {
                            if km.promoted_idx != NO_PROMOTED {
                                promoted_vals[km.promoted_idx as usize] = Some(s);
                            } else if !is_cmcd_key(ks) {
                                unknown_map.insert(ks, s);
                            }
                        }
                    }
                }
            }
            macro_rules! apply_top {
                ($map:expr) => {
                    for (k, v) in $map {
                        let ks = k.as_str();
                        let km = key_meta.get(ks).copied().unwrap_or_default();
                        if km.flags & FLAG_CORE != 0 || ks.starts_with('_') {
                            continue;
                        }
                        match value_to_field_val(v)? {
                            None => {
                                if km.flags & FLAG_WAF == 0 && (insight_mask & km.insight_bit) != 0
                                {
                                    if km.promoted_idx != NO_PROMOTED {
                                        promoted_vals[km.promoted_idx as usize] =
                                            Some(FieldVal::Borrowed(""));
                                    } else if !is_cmcd_key(ks) {
                                        unknown_map.insert(ks, FieldVal::Borrowed(""));
                                    }
                                }
                            }
                            Some(s) => {
                                if km.promoted_idx != NO_PROMOTED {
                                    promoted_vals[km.promoted_idx as usize] = Some(s);
                                } else if !is_cmcd_key(ks) {
                                    unknown_map.insert(ks, s);
                                }
                            }
                        }
                    }
                };
            }
            apply_top!(raw_obj);
            if let Some(eo) = extra_obj {
                apply_top!(eo);
            }

            write_request_row(
                &mut rb,
                &cfg,
                &batch_uuid_rb,
                &event_ns,
                meta,
                mask,
                insight_mask,
                &mut promoted_vals,
                &mut unknown_map,
                &mut keys_buf,
                &insight_slots,
                enc_idx,
                ce_idx,
                enc_captured_idx,
                insight_captured_idx,
                ptype_idx,
            );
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
            0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50,
            0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d,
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

    #[test]
    fn stack_integer_formatters_match_std() {
        let mut buf = [0u8; 20];
        for n in [0u64, 1, 9, 10, 99, 100, 123_456_789, u64::MAX] {
            assert_eq!(format_u64_stack(n, &mut buf), n.to_string().as_bytes());
        }
        for n in [
            i64::MIN,
            i64::MIN + 1,
            -1_000_000,
            -10,
            -1,
            0,
            1,
            42,
            i64::MAX,
        ] {
            assert_eq!(format_i64_stack(n, &mut buf), n.to_string().as_bytes());
        }
    }

    #[test]
    fn write_field_val_encodes_int_and_uint_with_varuint_len() {
        let mut out = Vec::new();
        write_field_val(&mut out, &FieldVal::Int(i64::MIN));
        assert_eq!(out[0], 20);
        assert_eq!(&out[1..], i64::MIN.to_string().as_bytes());

        out.clear();
        write_field_val(&mut out, &FieldVal::Uint(u64::MAX));
        assert_eq!(out[0], 20);
        assert_eq!(&out[1..], u64::MAX.to_string().as_bytes());
    }
}
